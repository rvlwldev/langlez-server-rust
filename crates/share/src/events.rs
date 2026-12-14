//! 앱 안 이벤트 버스.
//!
//! 이벤트는 [`langlez_contracts::Event`] 타입을 JSON 으로 바꿔 토픽별 핸들러에 넘긴다.
//! 핸들러는 같은 토픽의 계약 타입으로 다시 읽는다. 도메인끼리 타입을 직접 넘기지 않으므로
//! 나중에 버스만 Kafka 로 바꾸면 도메인 코드(핸들러)는 그대로다.
//!
//! - 구독은 기동할 때 한다. 핸들러가 없는 토픽은 버린다.
//! - [`EventBus::deliver`] 는 그 토픽의 핸들러를 차례로 모두 부르고 끝날 때까지 기다린다. 하나라도 실패하면 `Err` 다.
//!   상태 변경과 함께 꼭 나가야 하는 이벤트는 [`crate::outbox`] 로 내고, 릴레이가 `Err` 면 같은 메시지를 다시 보낸다.
//!   그래서 **핸들러는 같은 이벤트를 두 번 받아도 결과가 같아야 한다**.
//! - 읽을 수 없는 메시지는 경고만 남기고 성공으로 친다(다시 보내도 읽을 수 없다).

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use langlez_contracts::Event;

/// 버스로 오가는 메시지. Kafka 레코드와 같은 모양이다.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Message {
    pub topic: String,
    pub key: String,
    pub payload: String,
}

impl Message {
    pub fn of<E: Event>(event: &E) -> serde_json::Result<Self> {
        Ok(Self { topic: E::TOPIC.to_owned(), key: event.key(), payload: serde_json::to_string(event)? })
    }
}

type HandlerFuture = Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;
type Handler = Arc<dyn Fn(&Message) -> HandlerFuture + Send + Sync>;

#[derive(Default)]
pub struct EventBus {
    handlers: RwLock<HashMap<&'static str, Vec<Handler>>>,
}

impl EventBus {
    pub fn new() -> Self {
        Self::default()
    }

    /// `E` 토픽의 핸들러를 더한다. 실패(`Err`)하면 보낸 쪽이 같은 이벤트를 다시 보낼 수 있다.
    pub fn subscribe<E, F, Fut>(&self, handler: F)
    where
        E: Event,
        F: Fn(E) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let handler = Arc::new(handler);
        let wrapped: Handler = Arc::new(move |message: &Message| {
            let event = serde_json::from_str::<E>(&message.payload);
            let (handler, key) = (handler.clone(), message.key.clone());
            Box::pin(async move {
                match event {
                    Ok(event) => handler(event).await,
                    Err(error) => {
                        tracing::warn!(topic = E::TOPIC, key, %error, "이벤트를 읽을 수 없어 건너뛴다");
                        Ok(())
                    }
                }
            })
        });
        self.handlers.write().expect("이벤트 버스 잠금이 깨졌다").entry(E::TOPIC).or_default().push(wrapped);
    }

    /// `event` 를 바로 전달한다([`Self::deliver`]). 상태 변경과 함께 나가야 하는 이벤트는 outbox 로 낸다.
    pub async fn publish<E: Event>(&self, event: &E) -> anyhow::Result<()> {
        self.deliver(&Message::of(event)?).await
    }

    /// 그 토픽의 핸들러를 차례로 모두 부른다. 하나가 실패해도 나머지는 부르고, 첫 실패를 돌려준다.
    pub async fn deliver(&self, message: &Message) -> anyhow::Result<()> {
        let handlers: Vec<Handler> = self
            .handlers
            .read()
            .expect("이벤트 버스 잠금이 깨졌다")
            .get(message.topic.as_str())
            .cloned()
            .unwrap_or_default();
        let mut failure = None;
        for handler in handlers {
            if let Err(error) = handler(message).await {
                tracing::warn!(topic = message.topic, key = message.key, ?error, "이벤트 처리 실패");
                failure.get_or_insert(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use langlez_contracts::attachment::AttachmentLinkedEvent;
    use uuid::Uuid;

    use super::*;

    fn event() -> AttachmentLinkedEvent {
        AttachmentLinkedEvent {
            uploader_id: Uuid::new_v4(),
            source: "CHAT".into(),
            source_id: "room:1".into(),
            urls: vec!["https://cdn/a.jpg".into()],
        }
    }

    #[tokio::test]
    async fn every_handler_receives_published_event() {
        let bus = EventBus::new();
        let received = Arc::new(Mutex::new(Vec::new()));
        for _ in 0..2 {
            let received = received.clone();
            bus.subscribe(move |event: AttachmentLinkedEvent| {
                received.lock().unwrap().push(event);
                async { Ok(()) }
            });
        }
        let event = event();

        bus.publish(&event).await.unwrap();

        assert_eq!(*received.lock().unwrap(), [event.clone(), event]);
    }

    #[tokio::test]
    async fn failure_of_one_handler_still_calls_the_others_and_is_returned() {
        let bus = EventBus::new();
        let calls = Arc::new(AtomicUsize::new(0));
        bus.subscribe(|_: AttachmentLinkedEvent| async { Err(anyhow::anyhow!("실패")) });
        let counter = calls.clone();
        bus.subscribe(move |_: AttachmentLinkedEvent| {
            counter.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        });

        assert!(bus.publish(&event()).await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn unreadable_payload_and_topic_without_handlers_succeed() {
        let bus = EventBus::new();
        bus.subscribe(|_: AttachmentLinkedEvent| async { Err(anyhow::anyhow!("불리면 안 된다")) });
        let broken = Message { topic: "attachment.linked".into(), key: "k".into(), payload: "{".into() };
        let unknown = Message { topic: "nobody.listens".into(), key: "k".into(), payload: "{}".into() };

        assert!(bus.deliver(&broken).await.is_ok());
        assert!(bus.deliver(&unknown).await.is_ok());
    }
}
