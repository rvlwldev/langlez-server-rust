//! 이벤트 받기. 핸들러는 다시 받아도 결과가 같고, 실패하면 `Err` 로 보낸 쪽이 다시 보내게 한다.

use std::sync::Arc;

use langlez_contracts::matching::ProfileSyncRequestedEvent;
use langlez_contracts::user::{UserRole, UserRoleChangedEvent, UserStatus, UserStatusChangedEvent};
use langlez_share::events::EventBus;

use crate::service::ProfileService;

pub fn subscribe(service: &Arc<ProfileService>, bus: &EventBus) {
    let status = service.clone();
    bus.subscribe(move |event: UserStatusChangedEvent| {
        let service = status.clone();
        async move {
            match event.status {
                UserStatus::Withdrawn => service.withdraw(event.user_id).await,
                UserStatus::Archived => service.delete(event.user_id).await,
                UserStatus::Active => service.change_visible(event.user_id, true).await,
                UserStatus::Suspended => service.change_visible(event.user_id, false).await,
            }
        }
    });
    let role = service.clone();
    bus.subscribe(move |event: UserRoleChangedEvent| {
        let service = role.clone();
        async move { service.change_premium(event.user_id, event.role == UserRole::Premium).await }
    });
    let sync = service.clone();
    bus.subscribe(move |event: ProfileSyncRequestedEvent| {
        let service = sync.clone();
        async move { service.republish(event.user_id).await }
    });
}
