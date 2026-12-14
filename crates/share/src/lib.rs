//! 도메인이 함께 쓰는 기반.
//!
//! - [`web`]: 에러 응답 `{"error":true,"message":...}`, Accept-Language i18n, 요청 추출기, 라우터 마무리
//! - [`auth`]: Supabase JWT(JWKS) 검증과 회원·운영자 추출기
//! - [`db`]: 도메인별 Postgres 스키마 연결, 마이그레이션, advisory lock
//! - [`events`]: 앱 안 이벤트 버스
//! - [`outbox`]: transactional outbox 와 릴레이
//! - [`scheduler`]: 인스턴스 하나에서만 도는 주기 작업
//! - [`config`]: 환경변수 읽기
//!
//! 도메인을 옮기면서 필요한 만큼만 더한다.

pub mod auth;
pub mod config;
pub mod db;
pub mod events;
pub mod outbox;
pub mod scheduler;
pub mod web;
