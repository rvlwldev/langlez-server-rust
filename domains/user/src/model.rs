//! 회원 상태·요청·응답과 I/O 없는 규칙.

use axum::http::StatusCode;
use chrono::{DateTime, TimeDelta, Utc};
use langlez_share::auth::Role;
use langlez_share::web::{AppError, AppResult};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgRow;
use sqlx::{FromRow, Row};
use uuid::Uuid;

use crate::error;

pub const WITHDRAW_DETAIL_MAX_LENGTH: usize = 500;
pub const AGREEMENT_MAX_LENGTH: usize = 50;
pub const SUSPENSION_REASON_MAX_LENGTH: usize = 500;
pub const SUSPENSION_MAX_DAYS: i64 = 3650;
pub const PRESENCE_MAX_IDS: usize = 100;
/// 마지막 heartbeat 가 이 안이면 접속 중이다.
pub const ONLINE_WINDOW: TimeDelta = TimeDelta::minutes(2);
/// heartbeat 를 DB 에 다시 쓰는 최소 간격. 앱은 60초마다 보내므로 보통 매번 쓰고, 몰려 오는 요청만 거른다.
pub const LAST_SEEN_WRITE_INTERVAL: TimeDelta = TimeDelta::seconds(30);
/// 탈퇴하고 이만큼 지나면 보관한다.
pub const ARCHIVE_AFTER_MONTHS: u32 = 3;
/// 만료 정지를 한 번에 닫는 수.
pub const RELEASE_CHUNK: i64 = 500;

/// DB·응답에 쓰는 회원 상태. 보관(ARCHIVED)되면 행이 없다.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Status {
    Active,
    Withdrawn,
    Suspended,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Withdrawn => "WITHDRAWN",
            Self::Suspended => "SUSPENDED",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        [Self::Active, Self::Withdrawn, Self::Suspended].into_iter().find(|status| status.as_str() == value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WithdrawReason {
    NotUseful,
    NoPartner,
    Privacy,
    TooManyNotifications,
    NewAccount,
    Other,
}

impl WithdrawReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NotUseful => "NOT_USEFUL",
            Self::NoPartner => "NO_PARTNER",
            Self::Privacy => "PRIVACY",
            Self::TooManyNotifications => "TOO_MANY_NOTIFICATIONS",
            Self::NewAccount => "NEW_ACCOUNT",
            Self::Other => "OTHER",
        }
    }
}

/// `users` 한 행 중 흐름에 필요한 열.
#[derive(Debug, Clone, PartialEq)]
pub struct UserState {
    pub id: Uuid,
    pub email: String,
    pub role: Role,
    pub status: Status,
    pub fcm: Option<String>,
    pub hide_online: bool,
    pub last_seen_at: Option<DateTime<Utc>>,
}

impl FromRow<'_, PgRow> for UserState {
    fn from_row(row: &PgRow) -> sqlx::Result<Self> {
        let decode = |column: &str, value: String| sqlx::Error::ColumnDecode {
            index: column.to_owned(),
            source: format!("모르는 값 {value}").into(),
        };
        let role: String = row.try_get("role")?;
        let status: String = row.try_get("status")?;
        Ok(Self {
            id: row.try_get("id")?,
            email: row.try_get("email")?,
            role: Role::parse(&role).ok_or_else(|| decode("role", role.clone()))?,
            status: Status::parse(&status).ok_or_else(|| decode("status", status.clone()))?,
            fcm: row.try_get("fcm")?,
            hide_online: row.try_get("hide_online")?,
            last_seen_at: row.try_get("last_seen_at")?,
        })
    }
}

/// 활동 회원만 통과시킨다. 없으면 404, 탈퇴·정지면 403 이다.
pub fn usable(user: Option<UserState>) -> AppResult<UserState> {
    let user = user.ok_or_else(|| AppError::not_found(error::NOT_FOUND))?;
    match user.status {
        Status::Active => Ok(user),
        Status::Withdrawn => Err(AppError::new(StatusCode::FORBIDDEN, error::WITHDRAWN)),
        Status::Suspended => Err(AppError::new(StatusCode::FORBIDDEN, error::SUSPENDED)),
    }
}

// ---------------------------------------------------------------- 요청

#[derive(Debug, Deserialize)]
pub struct RegisterFcm {
    pub token: String,
}

impl RegisterFcm {
    pub fn validate(&self) -> AppResult<()> {
        if self.token.trim().is_empty() {
            return Err(AppError::bad_request(error::INVALID_FCM));
        }
        Ok(())
    }
}

/// 탈퇴 사유. 본문이 없어도 된다.
#[derive(Debug, Default, Deserialize)]
pub struct Withdraw {
    #[serde(default)]
    pub reason: Option<WithdrawReason>,
    #[serde(default)]
    pub detail: Option<String>,
}

impl Withdraw {
    pub fn validate(&self) -> AppResult<()> {
        if self.detail.as_ref().is_some_and(|detail| detail.chars().count() > WITHDRAW_DETAIL_MAX_LENGTH) {
            return Err(AppError::bad_request(error::INVALID_WITHDRAW_DETAIL).arg(WITHDRAW_DETAIL_MAX_LENGTH));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
pub struct Agree {
    pub agreements: Vec<AgreementItem>,
}

#[derive(Debug, Deserialize)]
pub struct AgreementItem {
    #[serde(rename = "type")]
    pub kind: String,
    pub version: String,
}

impl Agree {
    /// 항목이 하나 이상이고, 종류·버전이 비어 있지 않고 50자 이하여야 한다.
    pub fn validate(&self) -> AppResult<()> {
        let valid = |value: &str| !value.trim().is_empty() && value.chars().count() <= AGREEMENT_MAX_LENGTH;
        if self.agreements.is_empty() || !self.agreements.iter().all(|item| valid(&item.kind) && valid(&item.version)) {
            return Err(AppError::bad_request(error::INVALID_AGREEMENT));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Suspend {
    pub reason: String,
    /// 없으면 무기한이다.
    #[serde(default)]
    pub days: Option<i64>,
    #[serde(default)]
    pub report_id: Option<Uuid>,
}

impl Suspend {
    pub fn validate(&self) -> AppResult<()> {
        if self.reason.trim().is_empty() || self.reason.chars().count() > SUSPENSION_REASON_MAX_LENGTH {
            return Err(AppError::bad_request(error::INVALID_SUSPENSION_REASON).arg(SUSPENSION_REASON_MAX_LENGTH));
        }
        if self.days.is_some_and(|days| !(1..=SUSPENSION_MAX_DAYS).contains(&days)) {
            return Err(AppError::bad_request(error::INVALID_SUSPENSION_DAYS).arg(SUSPENSION_MAX_DAYS));
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- 응답

/// 내 계정. 정지면 `suspendedUntil`(무기한이면 없음)을 담는다.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UserResult {
    pub id: Uuid,
    pub email: String,
    pub status: Status,
    pub hide_online: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub suspended_until: Option<DateTime<Utc>>,
}

impl UserResult {
    pub fn new(user: &UserState, suspended_until: Option<DateTime<Utc>>) -> Self {
        Self {
            id: user.id,
            email: user.email.clone(),
            status: user.status,
            hide_online: user.hide_online,
            suspended_until,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct AgreementResult {
    #[serde(rename = "type")]
    #[sqlx(rename = "type")]
    pub kind: String,
    pub version: String,
    pub agreed_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PresenceResult {
    pub user_id: Uuid,
    pub online: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_seen_at: Option<DateTime<Utc>>,
}

impl PresenceResult {
    /// `hidden`(숨기기를 켰거나 차단 관계)이면 남에게 접속 중이 아니고 시각도 없는 것으로 보인다. 본인에게는 그대로 보인다.
    pub fn new(
        viewer: Uuid,
        user_id: Uuid,
        last_seen_at: Option<DateTime<Utc>>,
        hidden: bool,
        now: DateTime<Utc>,
    ) -> Self {
        let last_seen_at = last_seen_at.filter(|_| viewer == user_id || !hidden);
        Self { user_id, online: last_seen_at.is_some_and(|at| at > now - ONLINE_WINDOW), last_seen_at }
    }
}

/// 정지 이력 한 건. 응답에도 그대로 쓴다.
#[derive(Debug, Clone, PartialEq, Serialize, FromRow)]
#[serde(rename_all = "camelCase")]
pub struct Suspension {
    pub id: i64,
    pub user_id: Uuid,
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report_id: Option<Uuid>,
    pub actor_id: Uuid,
    pub started_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ends_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub released_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub release_actor_id: Option<Uuid>,
}

impl Suspension {
    /// 아직 닫히지 않았고 끝나지 않았다.
    pub fn is_living_at(&self, now: DateTime<Utc>) -> bool {
        self.released_at.is_none() && self.ends_at.is_none_or(|ends_at| ends_at > now)
    }
}

/// 살아 있는 정지가 끝나는 시각. 무기한이 하나라도 있거나 살아 있는 정지가 없으면 `None` 이다.
pub fn suspended_until(suspensions: &[Suspension], now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let living: Vec<&Suspension> = suspensions.iter().filter(|s| s.is_living_at(now)).collect();
    if living.iter().any(|s| s.ends_at.is_none()) {
        return None;
    }
    living.iter().filter_map(|s| s.ends_at).max()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn suspension(ends_at: Option<DateTime<Utc>>, released: bool) -> Suspension {
        let now = Utc::now();
        Suspension {
            id: 1,
            user_id: Uuid::nil(),
            reason: "사기".into(),
            report_id: None,
            actor_id: Uuid::nil(),
            started_at: now,
            ends_at,
            released_at: released.then_some(now),
            release_actor_id: None,
        }
    }

    #[test]
    fn suspension_lives_until_released_or_ended() {
        let now = Utc::now();
        assert!(suspension(None, false).is_living_at(now));
        assert!(suspension(Some(now + TimeDelta::days(1)), false).is_living_at(now));
        assert!(!suspension(Some(now), false).is_living_at(now));
        assert!(!suspension(None, true).is_living_at(now));
    }

    #[test]
    fn suspended_until_is_latest_end_unless_any_is_indefinite() {
        let now = Utc::now();
        let (one, three) = (now + TimeDelta::days(1), now + TimeDelta::days(3));
        let periods = [suspension(Some(one), false), suspension(Some(three), false), suspension(None, true)];

        assert_eq!(suspended_until(&periods, now), Some(three));
        assert_eq!(suspended_until(&[suspension(Some(one), false), suspension(None, false)], now), None);
        assert_eq!(suspended_until(&[], now), None);
    }

    #[test]
    fn hidden_presence_is_offline_without_time_except_for_self() {
        let (viewer, other, now) = (Uuid::new_v4(), Uuid::new_v4(), Utc::now());
        let recent = Some(now - TimeDelta::seconds(30));

        assert!(!PresenceResult::new(viewer, other, recent, true, now).online);
        assert_eq!(PresenceResult::new(viewer, other, recent, true, now).last_seen_at, None);
        assert!(PresenceResult::new(viewer, viewer, recent, true, now).online);
        assert!(PresenceResult::new(viewer, other, recent, false, now).online);
        assert!(!PresenceResult::new(viewer, other, Some(now - ONLINE_WINDOW), false, now).online);
    }

    #[test]
    fn requests_are_validated() {
        let agree = |kind: &str| Agree { agreements: vec![AgreementItem { kind: kind.into(), version: "1".into() }] };
        let suspend = |reason: &str, days| Suspend { reason: reason.into(), days, report_id: None };

        assert!(agree("TERMS").validate().is_ok());
        assert!(agree(" ").validate().is_err());
        assert!(agree(&"x".repeat(51)).validate().is_err());
        assert!(Agree { agreements: vec![] }.validate().is_err());
        assert!(suspend("사기", Some(3650)).validate().is_ok());
        assert!(suspend("사기", Some(0)).validate().is_err());
        assert!(suspend("사기", Some(3651)).validate().is_err());
        assert!(suspend(" ", None).validate().is_err());
        assert!(suspend(&"가".repeat(500), None).validate().is_ok());
        assert!(Withdraw { reason: None, detail: Some("가".repeat(501)) }.validate().is_err());
        assert!(RegisterFcm { token: "  ".into() }.validate().is_err());
    }
}
