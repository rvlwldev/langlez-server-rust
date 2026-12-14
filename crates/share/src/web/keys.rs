//! 공통 메시지 키. 문장은 `crates/share/i18n/messages_<언어>.properties` 에 있다.
//! 도메인 키는 도메인 크레이트의 `error` 모듈에 둔다.

pub const UNEXPECTED: &str = "error.unexpected";
pub const INVALID_ARGUMENT: &str = "common.invalid-argument";
pub const BAD_REQUEST: &str = "common.bad-request";
pub const NOT_FOUND: &str = "common.not-found";
pub const NOT_FOUND_ENDPOINT: &str = "common.not-found-endpoint";
pub const CONFLICT: &str = "common.conflict";
pub const OPTIMISTIC_LOCK_FAILURE: &str = "common.optimistic-lock-failure";
pub const LOCK_FAILURE: &str = "common.lock-failure";
pub const UNAUTHORIZED: &str = "common.unauthorized";
pub const FORBIDDEN: &str = "common.forbidden";
pub const METHOD_NOT_ALLOWED: &str = "common.method-not-allowed";
pub const UNSUPPORTED_MEDIA_TYPE: &str = "common.unsupported-media-type";

/// 키 없이 상태 코드만 있는 에러(라우터 405, 본문 크기 초과 등)에 쓰는 기본 문장 키.
pub fn for_status(status: u16) -> &'static str {
    match status {
        401 => UNAUTHORIZED,
        403 => FORBIDDEN,
        404 => NOT_FOUND,
        405 => METHOD_NOT_ALLOWED,
        409 => CONFLICT,
        415 => UNSUPPORTED_MEDIA_TYPE,
        400..=499 => BAD_REQUEST,
        _ => UNEXPECTED,
    }
}
