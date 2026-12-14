//! 스키마 `user` 접근. SQL 은 모두 여기 둔다.

use std::collections::HashSet;

use chrono::{DateTime, Utc};
use langlez_share::auth::Role;
use sqlx::{PgConnection, PgExecutor, PgPool};
use uuid::Uuid;

use crate::model::{AgreementResult, Status, Suspension, UserState, WithdrawReason};

/// [`UserState`] 가 읽는 열.
macro_rules! user_columns {
    () => {
        "id, email, role, status, fcm, hide_online, last_seen_at"
    };
}

pub async fn find(executor: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<Option<UserState>> {
    sqlx::query_as(concat!("select ", user_columns!(), " from users where id = $1"))
        .bind(id)
        .fetch_optional(executor)
        .await
}

/// 행을 잠그고 읽는다. 같은 회원의 상태 변경은 이 잠금으로 줄을 선다.
pub async fn find_for_update(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<Option<UserState>> {
    sqlx::query_as(concat!("select ", user_columns!(), " from users where id = $1 for update"))
        .bind(id)
        .fetch_optional(connection)
        .await
}

pub async fn find_many(pool: &PgPool, ids: &[Uuid]) -> sqlx::Result<Vec<UserState>> {
    sqlx::query_as(concat!("select ", user_columns!(), " from users where id = any($1)"))
        .bind(ids)
        .fetch_all(pool)
        .await
}

/// 없을 때만 ACTIVE·NORMAL 로 넣는다. 같은 id 나 같은 email 이 있으면 아무것도 하지 않는다.
pub async fn insert_if_absent(pool: &PgPool, id: Uuid, email: &str, now: DateTime<Utc>) -> sqlx::Result<()> {
    sqlx::query(
        "insert into users (id, email, role, status, created_at) values ($1, $2, $3, $4, $5)
         on conflict do nothing",
    )
    .bind(id)
    .bind(email)
    .bind(Role::Normal.as_str())
    .bind(Status::Active.as_str())
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn set_fcm(connection: &mut PgConnection, id: Uuid, fcm: Option<&str>) -> sqlx::Result<()> {
    sqlx::query("update users set fcm = $2 where id = $1").bind(id).bind(fcm).execute(connection).await?;
    Ok(())
}

/// 탈퇴로 바꾸고 푸시 토큰을 지운다.
pub async fn withdraw(
    connection: &mut PgConnection,
    id: Uuid,
    now: DateTime<Utc>,
    reason: Option<WithdrawReason>,
    detail: Option<&str>,
) -> sqlx::Result<()> {
    sqlx::query(
        "update users set status = $2, withdrawn_at = $3, withdraw_reason = $4, withdraw_detail = $5, fcm = null
         where id = $1",
    )
    .bind(id)
    .bind(Status::Withdrawn.as_str())
    .bind(now)
    .bind(reason.map(WithdrawReason::as_str))
    .bind(detail)
    .execute(connection)
    .await?;
    Ok(())
}

/// 탈퇴 기록을 지우고 `status` 로 돌린다.
pub async fn cancel_withdraw(connection: &mut PgConnection, id: Uuid, status: Status) -> sqlx::Result<()> {
    sqlx::query(
        "update users set status = $2, withdrawn_at = null, withdraw_reason = null, withdraw_detail = null
         where id = $1",
    )
    .bind(id)
    .bind(status.as_str())
    .execute(connection)
    .await?;
    Ok(())
}

pub async fn set_status(connection: &mut PgConnection, id: Uuid, status: Status) -> sqlx::Result<()> {
    sqlx::query("update users set status = $2 where id = $1")
        .bind(id)
        .bind(status.as_str())
        .execute(connection)
        .await?;
    Ok(())
}

/// 롤을 바꾼다. 프리미엄 혜택이 없는 롤이면 접속 상태 숨기기도 끈다.
pub async fn set_role(connection: &mut PgConnection, id: Uuid, role: Role) -> sqlx::Result<()> {
    sqlx::query("update users set role = $2, hide_online = hide_online and $3 where id = $1")
        .bind(id)
        .bind(role.as_str())
        .bind(role.is_premium())
        .execute(connection)
        .await?;
    Ok(())
}

pub async fn set_hide_online(pool: &PgPool, id: Uuid, hide: bool) -> sqlx::Result<()> {
    sqlx::query("update users set hide_online = $2 where id = $1").bind(id).bind(hide).execute(pool).await?;
    Ok(())
}

/// 마지막 접속 시각이 없거나 `written_before` 보다 이르면 `now` 로 쓴다.
pub async fn touch_last_seen(
    pool: &PgPool,
    id: Uuid,
    now: DateTime<Utc>,
    written_before: DateTime<Utc>,
) -> sqlx::Result<()> {
    sqlx::query("update users set last_seen_at = $2 where id = $1 and (last_seen_at is null or last_seen_at < $3)")
        .bind(id)
        .bind(now)
        .bind(written_before)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn find_withdrawn_before(pool: &PgPool, before: DateTime<Utc>) -> sqlx::Result<Vec<Uuid>> {
    sqlx::query_scalar("select id from users where status = $1 and withdrawn_at < $2 order by withdrawn_at")
        .bind(Status::Withdrawn.as_str())
        .bind(before)
        .fetch_all(pool)
        .await
}

/// 행을 잠근 뒤 부른다. 아직 `before` 전에 탈퇴한 상태면 이력으로 옮기고 회원 행과 차단 사본을 지운다. 옮겼으면 `true` 다.
pub async fn archive(
    connection: &mut PgConnection,
    id: Uuid,
    before: DateTime<Utc>,
    now: DateTime<Utc>,
) -> sqlx::Result<bool> {
    let moved = sqlx::query(
        "insert into user_histories
             (user_id, email, role, joined_at, withdrawn_at, withdraw_reason, withdraw_detail, archived_at)
         select id, email, role, created_at, withdrawn_at, withdraw_reason, withdraw_detail, $3
         from users where id = $1 and status = $2 and withdrawn_at < $4",
    )
    .bind(id)
    .bind(Status::Withdrawn.as_str())
    .bind(now)
    .bind(before)
    .execute(&mut *connection)
    .await?
    .rows_affected()
        > 0;
    if moved {
        sqlx::query("delete from users where id = $1").bind(id).execute(&mut *connection).await?;
        sqlx::query("delete from user_blocks where blocker_id = $1 or blocked_id = $1")
            .bind(id)
            .execute(&mut *connection)
            .await?;
    }
    Ok(moved)
}

// ---------------------------------------------------------------- 동의

/// `(user_id, type, version)` 이 없을 때만 넣는다.
pub async fn insert_agreement(
    connection: &mut PgConnection,
    user_id: Uuid,
    kind: &str,
    version: &str,
    now: DateTime<Utc>,
) -> sqlx::Result<()> {
    sqlx::query(
        "insert into user_agreements (user_id, type, version, agreed_at) values ($1, $2, $3, $4)
         on conflict do nothing",
    )
    .bind(user_id)
    .bind(kind)
    .bind(version)
    .bind(now)
    .execute(connection)
    .await?;
    Ok(())
}

/// 동의한 순서대로.
pub async fn find_agreements(executor: impl PgExecutor<'_>, user_id: Uuid) -> sqlx::Result<Vec<AgreementResult>> {
    sqlx::query_as("select type, version, agreed_at from user_agreements where user_id = $1 order by id")
        .bind(user_id)
        .fetch_all(executor)
        .await
}

// ---------------------------------------------------------------- 정지

/// [`Suspension`] 이 읽는 열.
macro_rules! suspension_columns {
    () => {
        "id, user_id, reason, report_id, actor_id, started_at, ends_at, released_at, release_actor_id"
    };
}

pub struct NewSuspension<'a> {
    pub user_id: Uuid,
    pub reason: &'a str,
    pub report_id: Option<Uuid>,
    pub actor_id: Uuid,
    pub started_at: DateTime<Utc>,
    pub ends_at: Option<DateTime<Utc>>,
}

pub async fn insert_suspension(connection: &mut PgConnection, new: &NewSuspension<'_>) -> sqlx::Result<Suspension> {
    sqlx::query_as(concat!(
        "insert into user_suspensions (user_id, reason, report_id, actor_id, started_at, ends_at)
         values ($1, $2, $3, $4, $5, $6) returning ",
        suspension_columns!()
    ))
    .bind(new.user_id)
    .bind(new.reason)
    .bind(new.report_id)
    .bind(new.actor_id)
    .bind(new.started_at)
    .bind(new.ends_at)
    .fetch_one(connection)
    .await
}

/// 최근 것부터.
pub async fn find_suspensions(pool: &PgPool, user_id: Uuid) -> sqlx::Result<Vec<Suspension>> {
    sqlx::query_as(concat!(
        "select ",
        suspension_columns!(),
        " from user_suspensions where user_id = $1 order by id desc"
    ))
    .bind(user_id)
    .fetch_all(pool)
    .await
}

/// 닫히지 않은 정지(끝난 시각이 지났어도 아직 닫지 않은 것 포함).
pub async fn find_open_suspensions(executor: impl PgExecutor<'_>, user_id: Uuid) -> sqlx::Result<Vec<Suspension>> {
    sqlx::query_as(concat!(
        "select ",
        suspension_columns!(),
        " from user_suspensions where user_id = $1 and released_at is null order by id"
    ))
    .bind(user_id)
    .fetch_all(executor)
    .await
}

/// 끝난 시각이 지났는데 닫히지 않은 정지를 오래된 순으로 `limit` 개 잠그고 읽는다.
pub async fn find_expired_suspensions(
    connection: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> sqlx::Result<Vec<Suspension>> {
    sqlx::query_as(concat!(
        "select ",
        suspension_columns!(),
        " from user_suspensions
         where released_at is null and ends_at <= $1 order by id limit $2 for update"
    ))
    .bind(now)
    .bind(limit)
    .fetch_all(connection)
    .await
}

/// 정지를 닫는다. 스케줄러가 닫으면 `actor_id` 가 없다.
pub async fn release_suspensions(
    connection: &mut PgConnection,
    ids: &[i64],
    now: DateTime<Utc>,
    actor_id: Option<Uuid>,
) -> sqlx::Result<()> {
    sqlx::query(
        "update user_suspensions set released_at = $2, release_actor_id = $3 where id = any($1) and released_at is null",
    )
    .bind(ids)
    .bind(now)
    .bind(actor_id)
    .execute(connection)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------- 차단 사본

pub async fn add_block(pool: &PgPool, blocker_id: Uuid, blocked_id: Uuid) -> sqlx::Result<()> {
    sqlx::query("insert into user_blocks (blocker_id, blocked_id) values ($1, $2) on conflict do nothing")
        .bind(blocker_id)
        .bind(blocked_id)
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn remove_block(pool: &PgPool, blocker_id: Uuid, blocked_id: Uuid) -> sqlx::Result<()> {
    sqlx::query("delete from user_blocks where blocker_id = $1 and blocked_id = $2")
        .bind(blocker_id)
        .bind(blocked_id)
        .execute(pool)
        .await?;
    Ok(())
}

/// `others` 중 `user_id` 와 어느 쪽으로든 차단 관계인 회원.
pub async fn find_blocked_among(pool: &PgPool, user_id: Uuid, others: &[Uuid]) -> sqlx::Result<HashSet<Uuid>> {
    if others.is_empty() {
        return Ok(HashSet::new());
    }
    let rows: Vec<Uuid> = sqlx::query_scalar(
        "select blocked_id from user_blocks where blocker_id = $1 and blocked_id = any($2)
         union
         select blocker_id from user_blocks where blocked_id = $1 and blocker_id = any($2)",
    )
    .bind(user_id)
    .bind(others)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().collect())
}
