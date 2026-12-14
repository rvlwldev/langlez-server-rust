//! 프로필 도메인.
//!
//! 닉네임·핸들·국가·생년월일(만 18세 이상)·자기소개(글·음성)·사진(대표 포함 6장)·언어(모국어 1~2, 학습 1~3)를 맡는다.
//! user 의 상태·롤 이벤트를 받아 공개 여부·탈퇴 보관·삭제와 프리미엄 사본(`profile_premium_users`)을 맞추고,
//! 매칭 정보가 바뀌면 outbox 로 `ProfileSavedEvent`, 사진·음성 URL 을 저장하면 `AttachmentLinkedEvent` 를 낸다.
//!
//! # 구조
//! 입력 규칙이 많고(닉네임·핸들·나이·언어·사진·첨부 URL) 흐름은 "검증 → 행 잠금 → 바꾸기 → outbox" 로 단순해서,
//! I/O 없는 입력 규칙을 [`command`](요청 본문)·[`codes`](국가·언어 목록)로 모아 단위 테스트하고
//! 흐름은 [`service`], SQL 은 `repo` 에 둔다. 응답·행 모양은 [`model`].
//! 캐시(Kotlin 의 상세·요약 Redis 캐시)는 두지 않는다. 상세는 기본 키 조회 4번, 목록은 `any($1)` 조회 4번이라 DB 로 충분하고,
//! 캐시를 두면 숨김·보관 뒤 옛 값이 다시 들어가지 않게 하는 장치(지움 표시)가 함께 필요하다.

use std::sync::Arc;

use axum::Router;
use langlez_share::db::Migrator;
use langlez_share::events::EventBus;
use langlez_share::outbox::Outbox;
use langlez_share::web::Messages;
use sqlx::PgPool;

pub mod codes;
pub mod command;
pub mod config;
mod consumer;
pub mod error;
mod http;
pub mod model;
mod repo;
pub mod service;

pub use config::Config;

use crate::command::AttachmentUrls;
use crate::service::ProfileService;

/// 이 도메인의 Postgres 스키마.
pub const SCHEMA: &str = "profile";

/// 이 도메인의 문장.
pub const MESSAGES: Messages = langlez_share::messages!("i18n");

pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// 기동된 profile 도메인.
pub struct Profile {
    service: Arc<ProfileService>,
}

impl Profile {
    /// 마이그레이션을 적용하고 이벤트 핸들러·outbox 릴레이를 띄운다. `pool` 은 [`SCHEMA`] 로 연 풀이다.
    pub async fn start(config: Config, pool: PgPool, bus: &Arc<EventBus>) -> anyhow::Result<Self> {
        langlez_share::db::migrate(&pool, &MIGRATOR).await?;
        tracing::info!(?config, "profile 시작");
        let outbox = Outbox::start(pool.clone(), bus.clone(), SCHEMA);
        let service = Arc::new(ProfileService::new(pool, outbox, AttachmentUrls::new(&config.attachment_base_url)));
        consumer::subscribe(&service, bus);
        Ok(Self { service })
    }

    pub fn router(&self) -> Router {
        http::router(self.service.clone())
    }

    pub fn service(&self) -> &ProfileService {
        &self.service
    }
}
