use std::fmt;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use super::keys;

pub type AppResult<T> = Result<T, AppError>;

/// 응답으로 나가는 에러. 상태 코드와 메시지 키(+ 위치 인자 `{0}`, `{1}` ...)를 담는다.
///
/// 문장 번역은 [`super::finish`] 의 미들웨어가 요청 언어로 한다.
/// 5xx 는 원인(`source`)을 ERROR 로그로 남기고, 4xx 는 로그를 남기지 않는다.
pub struct AppError {
    status: StatusCode,
    key: &'static str,
    args: Vec<String>,
    source: Option<anyhow::Error>,
}

impl AppError {
    pub fn new(status: StatusCode, key: &'static str) -> Self {
        Self { status, key, args: Vec::new(), source: None }
    }

    pub fn bad_request(key: &'static str) -> Self {
        Self::new(StatusCode::BAD_REQUEST, key)
    }

    pub fn not_found(key: &'static str) -> Self {
        Self::new(StatusCode::NOT_FOUND, key)
    }

    pub fn conflict(key: &'static str) -> Self {
        Self::new(StatusCode::CONFLICT, key)
    }

    pub fn unauthorized() -> Self {
        Self::new(StatusCode::UNAUTHORIZED, keys::UNAUTHORIZED)
    }

    pub fn forbidden() -> Self {
        Self::new(StatusCode::FORBIDDEN, keys::FORBIDDEN)
    }

    /// 의도하지 않은 실패. 500 과 공통 문장으로 응답하고 원인은 로그로만 남긴다.
    pub fn internal(source: impl Into<anyhow::Error>) -> Self {
        Self { source: Some(source.into()), ..Self::new(StatusCode::INTERNAL_SERVER_ERROR, keys::UNEXPECTED) }
    }

    /// 문장의 다음 위치 인자(`{0}` 부터 차례로)를 더한다.
    pub fn arg(mut self, value: impl ToString) -> Self {
        self.args.push(value.to_string());
        self
    }

    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn key(&self) -> &'static str {
        self.key
    }
}

impl fmt::Debug for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppError")
            .field("status", &self.status.as_u16())
            .field("key", &self.key)
            .field("args", &self.args)
            .field("source", &self.source)
            .finish()
    }
}

impl fmt::Display for AppError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.status.as_u16(), self.key)
    }
}

impl std::error::Error for AppError {}

/// DB 제약 위반(유니크·외래 키 등)은 409, 그 밖은 500 이다.
impl From<sqlx::Error> for AppError {
    fn from(error: sqlx::Error) -> Self {
        let violated =
            matches!(&error, sqlx::Error::Database(db) if db.code().is_some_and(|code| code.starts_with("23")));
        if violated { Self::conflict(keys::CONFLICT) } else { Self::internal(error) }
    }
}

impl From<anyhow::Error> for AppError {
    fn from(error: anyhow::Error) -> Self {
        Self::internal(error)
    }
}

/// 번역 전 에러 내용. 응답 extension 으로 미들웨어에 넘긴다.
#[derive(Clone, Debug)]
pub(crate) struct ErrorMessage {
    pub key: &'static str,
    pub args: Vec<String>,
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        if self.status.is_server_error() {
            match &self.source {
                Some(source) => {
                    tracing::error!(status = self.status.as_u16(), key = self.key, error = ?source, "요청 처리 실패")
                }
                None => tracing::error!(status = self.status.as_u16(), key = self.key, "요청 처리 실패"),
            }
        }
        let mut response = self.status.into_response();
        response.extensions_mut().insert(ErrorMessage { key: self.key, args: self.args });
        response
    }
}
