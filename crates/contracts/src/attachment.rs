//! attachment 가 받는 이벤트.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Event;

/// 다른 도메인이 업로드 완료된 첨부를 자기 대상(글, 프로필, 메시지)에 붙였다.
///
/// attachment 는 `uploader_id`·`source` 가 맞고 `UPLOADED` 인 첨부만 `LINKED` 로 바꾸고 `source_id` 를 남긴다.
/// 같은 이벤트를 다시 받아도 결과가 같다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentLinkedEvent {
    pub uploader_id: Uuid,
    /// 첨부를 붙인 도메인(`PROFILE`, `CHAT`, `FEED`). 대소문자는 attachment 가 맞춘다.
    pub source: String,
    /// 붙인 대상 id(글 id, 회원 id, `방id:seq` 등).
    pub source_id: String,
    /// 붙인 첨부의 공개 URL. objectKey 로 바꾸는 일은 attachment 가 한다.
    pub urls: Vec<String>,
}

impl Event for AttachmentLinkedEvent {
    const TOPIC: &'static str = "attachment.linked";

    fn key(&self) -> String {
        self.source_id.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_fields_are_camel_case() {
        let event = AttachmentLinkedEvent {
            uploader_id: Uuid::nil(),
            source: "CHAT".into(),
            source_id: "room:1".into(),
            urls: vec!["https://cdn/x.jpg".into()],
        };

        let json = serde_json::to_value(&event).unwrap();

        assert_eq!(json["uploaderId"], "00000000-0000-0000-0000-000000000000");
        assert_eq!(json["sourceId"], "room:1");
        assert_eq!(json["urls"][0], "https://cdn/x.jpg");
    }
}
