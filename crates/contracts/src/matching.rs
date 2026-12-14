//! matching 이 내는 이벤트. matching 은 아직 옮기지 않았고 받는 쪽(profile)을 위해 먼저 둔다.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Event;

/// matching 이 사본을 다시 맞추려고 그 회원의 [`ProfileSavedEvent`](crate::profile::ProfileSavedEvent) 를 다시 달라고 한다.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileSyncRequestedEvent {
    pub user_id: Uuid,
}

impl Event for ProfileSyncRequestedEvent {
    const TOPIC: &'static str = "matching.profile-sync-requested";

    fn key(&self) -> String {
        self.user_id.to_string()
    }
}
