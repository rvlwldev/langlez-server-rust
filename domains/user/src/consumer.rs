//! 이벤트 받기. 핸들러는 다시 받아도 결과가 같고, 실패하면 `Err` 로 보낸 쪽이 다시 보내게 한다.

use std::sync::Arc;

use langlez_contracts::relationship::BlockChangedEvent;
use langlez_contracts::user::{UserRoleChangedEvent, UserStatusChangedEvent};
use langlez_share::events::EventBus;

use crate::service::UserService;

pub fn subscribe(service: &Arc<UserService>, bus: &EventBus) {
    // 자기 outbox 로 낸 상태·롤 변경을 받아 Supabase 에 기록한다. 실패하면 outbox 가 다시 보낸다.
    let status = service.clone();
    bus.subscribe(move |event: UserStatusChangedEvent| {
        let service = status.clone();
        async move { service.sync_auth_status(&event).await }
    });
    let role = service.clone();
    bus.subscribe(move |event: UserRoleChangedEvent| {
        let service = role.clone();
        async move { service.sync_auth_role(&event).await }
    });
    let block = service.clone();
    bus.subscribe(move |event: BlockChangedEvent| {
        let service = block.clone();
        async move { service.apply_block(&event).await }
    });
}
