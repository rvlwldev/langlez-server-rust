//! 도메인 사이 이벤트 계약.
//!
//! 도메인 크레이트는 서로 의존하지 않고 여기 있는 타입으로만 소통한다.
//! 타입과 직렬화 형식만 두고 실행 코드(버스, 런타임)는 두지 않는다.
//! 나중에 Kafka 로 나누면 같은 JSON 이 토픽 메시지 본문이 된다.
//!
//! 규칙
//! - 이벤트는 토픽 앞부분(`<도메인>.<사건>` 의 도메인)과 같은 이름의 모듈(`attachment`, `user` ...)에 둔다.
//!   아직 옮기지 않은 도메인의 이벤트도 받는 쪽이 있으면 미리 둔다(`relationship`, `matching`).
//! - JSON 필드 이름은 camelCase 다(Kotlin 서버와 같은 형식).
//! - 필드는 `Option` 이나 `#[serde(default)]` 인 것만 더하고, 이름을 바꾸거나 지우지 않는다.
//! - enum 값은 대문자 문자열(`"ACTIVE"`)이다. 값을 더하면 받는 쪽을 먼저 배포한다(모르는 값은 읽지 못한다).

use serde::Serialize;
use serde::de::DeserializeOwned;

pub mod attachment;
pub mod matching;
pub mod profile;
pub mod relationship;
pub mod user;

/// 버스로 오가는 이벤트. 토픽이 타입을 정하고 본문은 JSON 이다.
pub trait Event: Serialize + DeserializeOwned + Send + Sync + 'static {
    /// 토픽 이름. `<도메인>.<사건>` 형식이다.
    const TOPIC: &'static str;

    /// 같은 대상의 순서를 지킬 때 쓰는 키(대상 id).
    fn key(&self) -> String;
}
