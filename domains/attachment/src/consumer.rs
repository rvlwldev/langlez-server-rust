//! 다른 도메인의 이벤트 받기.

use std::sync::Arc;

use langlez_contracts::attachment::AttachmentLinkedEvent;
use langlez_share::events::EventBus;

use crate::service::AttachmentService;

/// 연결 이벤트 핸들러를 등록한다. 실패하면 `Err` 를 돌려 보낸 쪽(outbox 릴레이)이 다시 보내게 한다.
/// 다시 받아도 `UPLOADED` 인 첨부만 바꾸므로 결과가 같다.
pub fn subscribe(service: Arc<AttachmentService>, bus: &EventBus) {
    bus.subscribe(move |event: AttachmentLinkedEvent| {
        let service = service.clone();
        async move {
            service.link(&event).await?;
            Ok(())
        }
    });
}
