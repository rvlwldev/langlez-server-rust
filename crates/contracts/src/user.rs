//! user 가 내는 이벤트. 키는 모두 회원 id 다.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Event;

/// 회원 상태가 바뀌었다. 받는 쪽은 자기 사본의 공개 여부를 맞추고, `ARCHIVED` 면 그 회원이 낀 사본을 지운다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserStatusChangedEvent {
    pub user_id: Uuid,
    pub status: UserStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UserStatus {
    Active,
    Withdrawn,
    Suspended,
    /// 탈퇴 3달 뒤 회원 행을 지웠다.
    Archived,
}

impl Event for UserStatusChangedEvent {
    const TOPIC: &'static str = "user.status-changed";

    fn key(&self) -> String {
        self.user_id.to_string()
    }
}

/// 프리미엄을 주거나 뺐다. 운영자 롤(ADMIN)은 이 이벤트로 바뀌지 않는다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserRoleChangedEvent {
    pub user_id: Uuid,
    pub role: UserRole,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum UserRole {
    Normal,
    Premium,
}

impl Event for UserRoleChangedEvent {
    const TOPIC: &'static str = "user.role-changed";

    fn key(&self) -> String {
        self.user_id.to_string()
    }
}

/// 푸시 토큰을 등록하거나 지웠다(같은 토큰이어도 부를 때마다 낸다). `token` 이 없으면 지운 것이다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserFcmChangedEvent {
    pub user_id: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

impl Event for UserFcmChangedEvent {
    const TOPIC: &'static str = "user.fcm-changed";

    fn key(&self) -> String {
        self.user_id.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_uses_camel_case_and_upper_case_values() {
        let event = UserStatusChangedEvent { user_id: Uuid::nil(), status: UserStatus::Archived };

        let json = serde_json::to_value(&event).unwrap();

        assert_eq!(json["userId"], "00000000-0000-0000-0000-000000000000");
        assert_eq!(json["status"], "ARCHIVED");
        assert_eq!(serde_json::from_value::<UserStatusChangedEvent>(json).unwrap(), event);
    }

    #[test]
    fn cleared_fcm_token_is_left_out_and_read_as_none() {
        let cleared = UserFcmChangedEvent { user_id: Uuid::nil(), token: None };

        let json = serde_json::to_string(&cleared).unwrap();

        assert!(!json.contains("token"));
        assert_eq!(serde_json::from_str::<UserFcmChangedEvent>(&json).unwrap(), cleared);
    }
}
