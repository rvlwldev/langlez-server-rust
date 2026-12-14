//! profile 이 내는 이벤트.

use chrono::NaiveDate;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Event;

/// 프로필의 매칭용 정보 전체. 생성·수정·공개 여부 변경·재발행 요청 때 낸다(사진만 바꾸면 내지 않는다).
/// 키는 회원 id 이고, 받는 쪽은 마지막 값으로 덮어쓴다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileSavedEvent {
    pub user_id: Uuid,
    pub visible: bool,
    /// 태그 순.
    #[serde(default)]
    pub languages: Vec<ProfileLanguage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    /// `MALE`·`FEMALE`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gender: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub birthday: Option<NaiveDate>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileLanguage {
    pub language: String,
    pub native: bool,
    /// 학습 언어 수준 1~4. 모국어는 없다.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub level: Option<i64>,
}

impl Event for ProfileSavedEvent {
    const TOPIC: &'static str = "profile.changed";

    fn key(&self) -> String {
        self.user_id.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn birthday_is_iso_date_and_native_level_is_left_out() {
        let event = ProfileSavedEvent {
            user_id: Uuid::nil(),
            visible: true,
            languages: vec![ProfileLanguage { language: "ko".into(), native: true, level: None }],
            country: Some("KR".into()),
            gender: Some("MALE".into()),
            birthday: NaiveDate::from_ymd_opt(2000, 1, 1),
        };

        let json = serde_json::to_value(&event).unwrap();

        assert_eq!(json["birthday"], "2000-01-01");
        assert_eq!(json["languages"][0], serde_json::json!({ "language": "ko", "native": true }));
        assert_eq!(serde_json::from_value::<ProfileSavedEvent>(json).unwrap(), event);
    }
}
