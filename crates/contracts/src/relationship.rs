//! relationship 이 내는 이벤트. relationship 은 아직 옮기지 않았고 받는 쪽(user)을 위해 먼저 둔다.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Event;

/// 차단하거나(`blocked = true`) 풀었다. 키는 차단한 회원 id 다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlockChangedEvent {
    pub blocker_id: Uuid,
    pub blocked_id: Uuid,
    pub blocked: bool,
}

impl Event for BlockChangedEvent {
    const TOPIC: &'static str = "relationship.block-changed";

    fn key(&self) -> String {
        self.blocker_id.to_string()
    }
}
