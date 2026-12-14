//! 첨부 도메인.
//!
//! 앱이 배치를 발급받아 presigned PUT 으로 `staging/` 에 올리고, 완료 확인 때 검증된 파일만
//! 최종 key `<source 소문자>/<UTC 날짜>/<uuid>.<확장자>` 로 복사해 공개 URL 을 준다.
//! 다른 도메인이 [`AttachmentLinkedEvent`](langlez_contracts::attachment::AttachmentLinkedEvent) 를 내면 그 첨부를 LINKED 로 바꾼다.
//!
//! # 구조
//! 상태 규칙이 적고 DB·S3 를 차례로 부르는 흐름이 대부분이라 계층 폴더 없이 역할별 파일로 나눈다.
//! 구현이 하나뿐인 저장소에 trait 을 두지 않고, 테스트는 실제 Postgres·MinIO 컨테이너로 한다.
//!
//! - `http`: 라우터와 핸들러(입력 추출, 상태 코드)
//! - [`service`]: 흐름과 트랜잭션 경계, 응답 타입
//! - [`model`]·[`signature`]: I/O 없는 규칙(형식, 검증, 이름 자르기, 시그니처) — 단위 테스트 대상
//! - `repo`: SQL, [`storage`]: S3
//! - `consumer`: 이벤트 받기
//! - [`error`]: 메시지 키, `i18n/`: 문장 파일, `migrations/`: 스키마 `attachment` 의 마이그레이션

use std::sync::Arc;

use axum::Router;
use langlez_share::db::Migrator;
use langlez_share::events::EventBus;
use langlez_share::web::Messages;
use sqlx::PgPool;

pub mod config;
mod consumer;
pub mod error;
mod http;
pub mod model;
mod repo;
pub mod service;
pub mod signature;
pub mod storage;

pub use config::Config;

use crate::service::AttachmentService;
use crate::storage::Storage;

/// 이 도메인의 Postgres 스키마.
pub const SCHEMA: &str = "attachment";

/// 이 도메인의 문장.
pub const MESSAGES: Messages = langlez_share::messages!("i18n");

pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// 기동된 attachment 도메인.
pub struct Attachment {
    service: Arc<AttachmentService>,
}

impl Attachment {
    /// 마이그레이션을 적용하고 이벤트 핸들러를 등록한다. `pool` 은 [`SCHEMA`] 로 연 풀이다.
    pub async fn start(config: Config, pool: PgPool, bus: &EventBus) -> anyhow::Result<Self> {
        langlez_share::db::migrate(&pool, &MIGRATOR).await?;
        tracing::info!(?config, "attachment 시작");
        let service = Arc::new(AttachmentService::new(pool, Storage::new(&config), config));
        consumer::subscribe(service.clone(), bus);
        Ok(Self { service })
    }

    pub fn router(&self) -> Router {
        http::router(self.service.clone())
    }

    pub fn service(&self) -> &AttachmentService {
        &self.service
    }
}
