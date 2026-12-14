//! 회원 흐름과 트랜잭션 경계.
//!
//! 상태를 바꾸는 흐름은 회원 행을 `for update` 로 잠근 트랜잭션 안에서 바꾸고, 같은 트랜잭션에 outbox 이벤트를 넣은 뒤
//! 커밋하고 릴레이를 깨운다. Supabase 호출(외부 HTTP)은 트랜잭션 밖, outbox 로 받은 이벤트 핸들러에서 한다.

use std::collections::HashSet;

use axum::http::StatusCode;
use chrono::{DateTime, Months, SubsecRound, TimeDelta, Utc};
use langlez_contracts::relationship::BlockChangedEvent;
use langlez_contracts::user::{
    UserFcmChangedEvent, UserRole, UserRoleChangedEvent, UserStatus, UserStatusChangedEvent,
};
use langlez_share::auth::Role;
use langlez_share::outbox::{self, Outbox};
use langlez_share::web::{AppError, AppResult, keys};
use serde_json::{Map, Value};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

use crate::error;
use crate::model::{
    self, ARCHIVE_AFTER_MONTHS, Agree, AgreementResult, LAST_SEEN_WRITE_INTERVAL, PRESENCE_MAX_IDS, PresenceResult,
    RELEASE_CHUNK, RegisterFcm, Status, Suspend, Suspension, UserResult, UserState, Withdraw, usable,
};
use crate::repo::{self, NewSuspension};
use crate::supabase::{self, SupabaseAdmin};

pub struct UserService {
    pool: PgPool,
    outbox: Outbox,
    supabase: SupabaseAdmin,
}

/// DB(timestamptz)와 같은 마이크로초 정밀도의 지금.
fn now() -> DateTime<Utc> {
    Utc::now().trunc_subsecs(6)
}

fn status_event(id: Uuid, status: Status) -> UserStatusChangedEvent {
    let status = match status {
        Status::Active => UserStatus::Active,
        Status::Withdrawn => UserStatus::Withdrawn,
        Status::Suspended => UserStatus::Suspended,
    };
    UserStatusChangedEvent { user_id: id, status }
}

fn not_found() -> AppError {
    AppError::not_found(error::NOT_FOUND)
}

impl UserService {
    pub fn new(pool: PgPool, outbox: Outbox, supabase: SupabaseAdmin) -> Self {
        Self { pool, outbox, supabase }
    }

    /// 첫 로그인이면 토큰의 email 로 회원을 만든다. 동시에 와도 하나만 생긴다(email 이 다른 회원과 겹치면 409).
    /// 정지·탈퇴 회원은 403 이다.
    pub async fn ensure(&self, id: Uuid, email: Option<&str>) -> AppResult<UserResult> {
        let user = match repo::find(&self.pool, id).await? {
            Some(user) => user,
            None => {
                let email = email.unwrap_or_default();
                if email.trim().is_empty() {
                    return Err(AppError::bad_request(error::EMAIL_REQUIRED));
                }
                repo::insert_if_absent(&self.pool, id, email, now()).await?;
                repo::find(&self.pool, id).await?.ok_or_else(|| AppError::conflict(keys::CONFLICT))?
            }
        };
        Ok(UserResult::new(&usable(Some(user))?, None))
    }

    /// 내 계정. 정지 회원도 볼 수 있고 정지가 끝나는 시각을 담는다. 탈퇴 회원은 403 이다.
    pub async fn get(&self, id: Uuid) -> AppResult<UserResult> {
        let user = repo::find(&self.pool, id).await?.ok_or_else(not_found)?;
        if user.status != Status::Suspended {
            return Ok(UserResult::new(&usable(Some(user))?, None));
        }
        let open = repo::find_open_suspensions(&self.pool, id).await?;
        Ok(UserResult::new(&user, model::suspended_until(&open, now())))
    }

    /// 푸시 토큰을 바꾼다. 같은 토큰이어도 이벤트를 낸다(사본을 다시 맞춘다).
    pub async fn register_fcm(&self, id: Uuid, request: RegisterFcm) -> AppResult<()> {
        self.change_fcm(id, Some(request)).await
    }

    pub async fn clear_fcm(&self, id: Uuid) -> AppResult<()> {
        self.change_fcm(id, None).await
    }

    async fn change_fcm(&self, id: Uuid, request: Option<RegisterFcm>) -> AppResult<()> {
        let mut transaction = self.pool.begin().await?;
        usable(repo::find_for_update(&mut transaction, id).await?)?;
        if let Some(request) = &request {
            request.validate()?;
        }
        let token = request.map(|request| request.token);
        repo::set_fcm(&mut transaction, id, token.as_deref()).await?;
        outbox::enqueue(&mut transaction, &UserFcmChangedEvent { user_id: id, token }).await?;
        self.commit(transaction).await
    }

    /// 탈퇴한다. 이미 탈퇴했으면 처음 시각·사유를 두고 성공한다. 토큰이 있었으면 지우는 이벤트도 낸다(상태 이벤트 뒤).
    pub async fn withdraw(&self, id: Uuid, request: Withdraw) -> AppResult<()> {
        let mut transaction = self.pool.begin().await?;
        let user = repo::find_for_update(&mut transaction, id).await?.ok_or_else(not_found)?;
        if user.status == Status::Withdrawn {
            return Ok(());
        }
        let user = usable(Some(user))?;
        request.validate()?;

        repo::withdraw(&mut transaction, id, now(), request.reason, request.detail.as_deref()).await?;
        outbox::enqueue(&mut transaction, &status_event(id, Status::Withdrawn)).await?;
        if user.fcm.is_some() {
            outbox::enqueue(&mut transaction, &UserFcmChangedEvent { user_id: id, token: None }).await?;
        }
        self.commit(transaction).await
    }

    /// 탈퇴를 취소한다. 살아 있는 정지가 있으면 SUSPENDED 로 돌아간다. 탈퇴 상태가 아니면 지금 상태를 준다.
    pub async fn cancel_withdraw(&self, id: Uuid) -> AppResult<UserResult> {
        let mut transaction = self.pool.begin().await?;
        let user = repo::find_for_update(&mut transaction, id).await?.ok_or_else(not_found)?;
        if user.status != Status::Withdrawn {
            transaction.rollback().await?;
            return self.get(id).await;
        }

        let status = if is_suspended(&mut transaction, id, now()).await? { Status::Suspended } else { Status::Active };
        repo::cancel_withdraw(&mut transaction, id, status).await?;
        outbox::enqueue(&mut transaction, &status_event(id, status)).await?;
        self.commit(transaction).await?;
        Ok(UserResult::new(&UserState { status, ..user }, None))
    }

    /// 정지 이력을 남긴다. ACTIVE 면 SUSPENDED 로 바꾸고, 탈퇴 회원은 상태를 그대로 둔다.
    pub async fn suspend(&self, actor_id: Uuid, id: Uuid, request: Suspend) -> AppResult<Suspension> {
        request.validate()?;
        if actor_id == id {
            return Err(AppError::bad_request(error::SELF_SUSPEND));
        }
        let mut transaction = self.pool.begin().await?;
        let user = repo::find_for_update(&mut transaction, id).await?.ok_or_else(not_found)?;
        if user.role == Role::Admin {
            return Err(AppError::new(StatusCode::FORBIDDEN, error::ADMIN_SUSPEND));
        }

        let started_at = now();
        let new = NewSuspension {
            user_id: id,
            reason: &request.reason,
            report_id: request.report_id,
            actor_id,
            started_at,
            ends_at: request.days.map(|days| started_at + TimeDelta::days(days)),
        };
        let suspension = repo::insert_suspension(&mut transaction, &new).await?;
        if user.status == Status::Active {
            repo::set_status(&mut transaction, id, Status::Suspended).await?;
            outbox::enqueue(&mut transaction, &status_event(id, Status::Suspended)).await?;
        }
        self.commit(transaction).await?;
        Ok(suspension)
    }

    /// 열린 정지를 모두 닫고 SUSPENDED 면 ACTIVE 로 돌린다. 정지 상태가 아니고 열린 정지도 없으면 아무것도 하지 않는다.
    pub async fn unsuspend(&self, actor_id: Uuid, id: Uuid) -> AppResult<()> {
        let mut transaction = self.pool.begin().await?;
        let user = repo::find_for_update(&mut transaction, id).await?;
        let suspended = user.as_ref().is_some_and(|user| user.status == Status::Suspended);
        let open = repo::find_open_suspensions(&mut *transaction, id).await?;
        if open.is_empty() && !suspended {
            return Ok(());
        }

        let ids: Vec<i64> = open.iter().map(|suspension| suspension.id).collect();
        repo::release_suspensions(&mut transaction, &ids, now(), Some(actor_id)).await?;
        if suspended {
            repo::set_status(&mut transaction, id, Status::Active).await?;
            outbox::enqueue(&mut transaction, &status_event(id, Status::Active)).await?;
        }
        self.commit(transaction).await
    }

    /// 정지 이력(최근 것부터). 보관된 회원의 이력도 준다.
    pub async fn suspensions(&self, id: Uuid) -> AppResult<Vec<Suspension>> {
        Ok(repo::find_suspensions(&self.pool, id).await?)
    }

    /// 끝난 정지를 최대 500건 닫고, 살아 있는 정지가 없는 SUSPENDED 회원을 ACTIVE 로 돌린다. 스케줄러가 매분 부른다.
    pub async fn release_expired_suspensions(&self, now: DateTime<Utc>) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin().await?;
        let expired = repo::find_expired_suspensions(&mut transaction, now, RELEASE_CHUNK).await?;
        if expired.is_empty() {
            return Ok(());
        }
        let ids: Vec<i64> = expired.iter().map(|suspension| suspension.id).collect();
        repo::release_suspensions(&mut transaction, &ids, now, None).await?;

        let mut seen = HashSet::new();
        for user_id in expired.iter().map(|suspension| suspension.user_id).filter(|id| seen.insert(*id)) {
            if is_suspended(&mut transaction, user_id, now).await? {
                continue;
            }
            let user = repo::find_for_update(&mut transaction, user_id).await?;
            if user.is_some_and(|user| user.status == Status::Suspended) {
                repo::set_status(&mut transaction, user_id, Status::Active).await?;
                outbox::enqueue(&mut transaction, &status_event(user_id, Status::Active)).await?;
            }
        }
        transaction.commit().await?;
        self.outbox.wake();
        Ok(())
    }

    /// `before` 전에 탈퇴한 회원을 이력으로 옮기고 지운 뒤 ARCHIVED 를 낸다. 스케줄러가 매일 부른다.
    pub async fn archive_withdrawn(&self, before: DateTime<Utc>) -> anyhow::Result<()> {
        for id in repo::find_withdrawn_before(&self.pool, before).await? {
            let mut transaction = self.pool.begin().await?;
            repo::find_for_update(&mut transaction, id).await?;
            if repo::archive(&mut transaction, id, before, now()).await? {
                outbox::enqueue(
                    &mut transaction,
                    &UserStatusChangedEvent { user_id: id, status: UserStatus::Archived },
                )
                .await?;
            }
            transaction.commit().await?;
        }
        self.outbox.wake();
        Ok(())
    }

    /// 지금부터 3달 전.
    pub fn archive_cutoff(now: DateTime<Utc>) -> DateTime<Utc> {
        now.checked_sub_months(Months::new(ARCHIVE_AFTER_MONTHS)).unwrap_or(now)
    }

    /// 동의 항목을 남긴다. 같은 `(type, version)` 은 한 번만 남는다. 동의한 순서대로 모두 준다.
    pub async fn agree(&self, id: Uuid, request: Agree) -> AppResult<Vec<AgreementResult>> {
        usable(repo::find(&self.pool, id).await?)?;
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        let agreed_at = now();
        for item in &request.agreements {
            repo::insert_agreement(&mut transaction, id, &item.kind, &item.version, agreed_at).await?;
        }
        transaction.commit().await?;
        Ok(repo::find_agreements(&self.pool, id).await?)
    }

    pub async fn agreements(&self, id: Uuid) -> AppResult<Vec<AgreementResult>> {
        usable(repo::find(&self.pool, id).await?)?;
        Ok(repo::find_agreements(&self.pool, id).await?)
    }

    /// 접속을 기록한다. 30초 안에 다시 오면 DB 에 쓰지 않는다.
    pub async fn heartbeat(&self, id: Uuid) -> AppResult<()> {
        usable(repo::find(&self.pool, id).await?)?;
        let now = now();
        repo::touch_last_seen(&self.pool, id, now, now - LAST_SEEN_WRITE_INTERVAL).await?;
        Ok(())
    }

    /// 접속 상태 숨기기. 켜기는 DB 롤이 프리미엄(PREMIUM·ADMIN)일 때만 된다. 이미 그 상태면 아무것도 하지 않는다.
    pub async fn change_hide_online(&self, id: Uuid, hide: bool) -> AppResult<()> {
        let user = usable(repo::find(&self.pool, id).await?)?;
        if hide && !user.role.is_premium() {
            return Err(AppError::new(StatusCode::FORBIDDEN, error::PREMIUM_REQUIRED));
        }
        if user.hide_online != hide {
            repo::set_hide_online(&self.pool, id, hide).await?;
        }
        Ok(())
    }

    /// 접속 상태를 요청 순서대로(중복 제거) 준다. 없는 회원은 접속 중이 아니고 시각이 없다.
    pub async fn presence(&self, viewer: Uuid, ids: Vec<Uuid>) -> AppResult<Vec<PresenceResult>> {
        if ids.len() > PRESENCE_MAX_IDS {
            return Err(AppError::bad_request(error::TOO_MANY_IDS).arg(PRESENCE_MAX_IDS));
        }
        let mut seen = HashSet::new();
        let ids: Vec<Uuid> = ids.into_iter().filter(|id| seen.insert(*id)).collect();
        let users = repo::find_many(&self.pool, &ids).await?;
        let others: Vec<Uuid> = ids.iter().copied().filter(|id| *id != viewer).collect();
        let blocked = repo::find_blocked_among(&self.pool, viewer, &others).await?;
        let now = now();
        Ok(ids
            .iter()
            .map(|id| {
                let user = users.iter().find(|user| user.id == *id);
                let hidden = blocked.contains(id) || user.is_some_and(|user| user.hide_online);
                PresenceResult::new(viewer, *id, user.and_then(|user| user.last_seen_at), hidden, now)
            })
            .collect())
    }

    /// 운영자가 프리미엄을 주거나 뺀다. 운영자 대상은 403, 이미 그 롤이면 아무것도 하지 않는다. 탈퇴·정지 회원에게도 된다.
    pub async fn change_role(&self, id: Uuid, role: UserRole) -> AppResult<()> {
        let mut transaction = self.pool.begin().await?;
        let user = repo::find_for_update(&mut transaction, id).await?.ok_or_else(not_found)?;
        if user.role == Role::Admin {
            return Err(AppError::new(StatusCode::FORBIDDEN, error::ADMIN_ROLE));
        }
        let next = match role {
            UserRole::Normal => Role::Normal,
            UserRole::Premium => Role::Premium,
        };
        if user.role == next {
            return Ok(());
        }
        repo::set_role(&mut transaction, id, next).await?;
        outbox::enqueue(&mut transaction, &UserRoleChangedEvent { user_id: id, role }).await?;
        self.commit(transaction).await
    }

    /// 차단 사본을 맞춘다. 같은 이벤트를 다시 받아도 결과가 같다.
    pub async fn apply_block(&self, event: &BlockChangedEvent) -> anyhow::Result<()> {
        if event.blocked {
            repo::add_block(&self.pool, event.blocker_id, event.blocked_id).await?;
        } else {
            repo::remove_block(&self.pool, event.blocker_id, event.blocked_id).await?;
        }
        Ok(())
    }

    /// Supabase `app_metadata.user_status` 를 기록한다. 보관되면 상태와 롤을 함께 지운다.
    pub async fn sync_auth_status(&self, event: &UserStatusChangedEvent) -> anyhow::Result<()> {
        let mut metadata = Map::new();
        let status = match event.status {
            UserStatus::Active => Some("ACTIVE"),
            UserStatus::Withdrawn => Some("WITHDRAWN"),
            UserStatus::Suspended => Some("SUSPENDED"),
            UserStatus::Archived => None,
        };
        metadata.insert(supabase::STATUS.into(), status.map_or(Value::Null, Value::from));
        if status.is_none() {
            metadata.insert(supabase::ROLE.into(), Value::Null);
        }
        self.supabase.update_app_metadata(event.user_id, metadata).await
    }

    /// Supabase `app_metadata.user_role` 을 기록한다.
    pub async fn sync_auth_role(&self, event: &UserRoleChangedEvent) -> anyhow::Result<()> {
        let role = match event.role {
            UserRole::Normal => Role::Normal,
            UserRole::Premium => Role::Premium,
        };
        let metadata = Map::from_iter([(supabase::ROLE.to_owned(), Value::from(role.as_str()))]);
        self.supabase.update_app_metadata(event.user_id, metadata).await
    }

    async fn commit(&self, transaction: sqlx::Transaction<'_, sqlx::Postgres>) -> AppResult<()> {
        transaction.commit().await?;
        self.outbox.wake();
        Ok(())
    }
}

/// 살아 있는 정지가 있는지.
async fn is_suspended(connection: &mut PgConnection, id: Uuid, now: DateTime<Utc>) -> sqlx::Result<bool> {
    Ok(repo::find_open_suspensions(connection, id).await?.iter().any(|suspension| suspension.is_living_at(now)))
}
