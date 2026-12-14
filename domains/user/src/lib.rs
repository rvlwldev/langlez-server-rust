//! 회원 도메인(Kotlin `member` 를 `user` 로 이름을 바꿔 옮겼다).
//!
//! 계정(첫 로그인 때 생성), 탈퇴·탈퇴 취소, 탈퇴 3달 뒤 보관, 동의 기록, 접속 상태(heartbeat)·숨기기, 운영자 정지·프리미엄 지정을 맡는다.
//! 상태·롤·푸시 토큰이 바뀌면 outbox 로 [`langlez_contracts::user`] 이벤트를 내고, 상태·롤은 스스로 받아 Supabase `app_metadata` 에 기록한다.
//! relationship 의 `BlockChangedEvent` 를 받아 차단 사본(`user_blocks`)을 둔다.
//!
//! # 구조
//! 규칙이 회원 행 하나의 상태 전이(ACTIVE·WITHDRAWN·SUSPENDED)에 모여 있고 흐름은 "행 잠금 → 바꾸기 → outbox → 커밋" 으로 같아서
//! attachment 처럼 역할별 파일로 나눈다. 계층 폴더나 저장소 trait 을 두지 않는다.
//! 캐시는 두지 않는다. 조회가 모두 기본 키 조회라 DB 로 충분하고, 인스턴스가 여럿일 때 로컬 캐시는 정지 상태를 늦게 보이게 한다.
//! 접속 상태도 Redis 없이 `users.last_seen_at` 에 쓴다(30초 안의 heartbeat 는 거른다). DB 가 이미 인스턴스 사이에 공유된다.
//!
//! - `http`: 라우터와 핸들러, [`service`]: 흐름·트랜잭션·outbox, [`model`]: 상태·요청·응답과 I/O 없는 규칙(단위 테스트)
//! - `repo`: SQL, `supabase`: Admin API, `consumer`: 이벤트 받기, [`error`]: 메시지 키
//! - 주기 작업: 매분 끝난 정지 닫기, 매일 04:00 KST 탈퇴 3달 지난 회원 보관(advisory lock 으로 인스턴스 하나에서만)

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use chrono::Utc;
use langlez_share::db::Migrator;
use langlez_share::events::EventBus;
use langlez_share::outbox::Outbox;
use langlez_share::scheduler::{self, Every};
use langlez_share::web::Messages;
use sqlx::PgPool;

pub mod config;
mod consumer;
pub mod error;
mod http;
pub mod model;
mod repo;
pub mod service;
mod supabase;

pub use config::Config;

use crate::service::UserService;
use crate::supabase::SupabaseAdmin;

/// 이 도메인의 Postgres 스키마. `user` 는 예약어라 psql 에서는 `"user".users` 처럼 따옴표를 쓴다.
pub const SCHEMA: &str = "user";

/// 이 도메인의 문장.
pub const MESSAGES: Messages = langlez_share::messages!("i18n");

pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// 기동된 user 도메인.
pub struct User {
    service: Arc<UserService>,
}

impl User {
    /// 마이그레이션을 적용하고 이벤트 핸들러·outbox 릴레이·주기 작업을 띄운다. `pool` 은 [`SCHEMA`] 로 연 풀이다.
    pub async fn start(config: Config, pool: PgPool, bus: &Arc<EventBus>) -> anyhow::Result<Self> {
        langlez_share::db::migrate(&pool, &MIGRATOR).await?;
        tracing::info!(?config, "user 시작");
        let outbox = Outbox::start(pool.clone(), bus.clone(), SCHEMA);
        let service = Arc::new(UserService::new(pool.clone(), outbox, SupabaseAdmin::new(&config)));
        consumer::subscribe(&service, bus);

        let release = service.clone();
        scheduler::spawn(
            pool.clone(),
            "user.release-expired-suspensions",
            Every::period(Duration::from_secs(60)),
            move || {
                let service = release.clone();
                async move { service.release_expired_suspensions(Utc::now()).await }
            },
        );
        let archive = service.clone();
        scheduler::spawn(pool, "user.archive-withdrawn", Every::daily_at_utc(19, 0), move || {
            let service = archive.clone();
            async move { service.archive_withdrawn(UserService::archive_cutoff(Utc::now())).await }
        });
        Ok(Self { service })
    }

    pub fn router(&self) -> Router {
        http::router(self.service.clone())
    }

    pub fn service(&self) -> &UserService {
        &self.service
    }
}
