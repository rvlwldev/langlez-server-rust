use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::HeaderValue;
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::{Extension, Router};
use tower_http::catch_panic::CatchPanicLayer;
use tower_http::trace::TraceLayer;

use super::error::ErrorMessage;
use super::{AppError, Catalog, i18n, keys};
use crate::auth::Authenticator;

/// 도메인 라우터를 합친 `router` 에 공통 동작을 씌운다. 서버와 도메인 테스트가 같은 함수를 쓴다.
///
/// - 없는 경로는 404 `common.not-found-endpoint`
/// - 4xx·5xx 응답은 모두 `{"error":true,"message":...}` 로 바꾼다([`AppError`] 면 그 키, 아니면 상태 코드 기본 키)
/// - 핸들러 panic 은 500
/// - [`crate::auth`] 추출기들이 쓸 [`Authenticator`] 를 요청 extension 으로 넣는다
pub fn finish(router: Router, catalog: Arc<Catalog>, authenticator: Arc<Authenticator>) -> Router {
    router
        .fallback(|| async { AppError::not_found(keys::NOT_FOUND_ENDPOINT) })
        .layer(CatchPanicLayer::new())
        .layer(middleware::from_fn_with_state(catalog, render_errors))
        .layer(Extension(authenticator))
        .layer(TraceLayer::new_for_http())
}

async fn render_errors(State(catalog): State<Arc<Catalog>>, request: Request, next: Next) -> Response {
    let language = i18n::language_of(request.headers());
    let response = next.run(request).await;
    let status = response.status();
    if !status.is_client_error() && !status.is_server_error() {
        return response;
    }

    let (mut parts, _) = response.into_parts();
    let message = match parts.extensions.remove::<ErrorMessage>() {
        Some(error) => catalog.translate(language, error.key, &error.args),
        None => {
            if status.is_server_error() {
                tracing::error!(status = status.as_u16(), "처리되지 않은 서버 에러");
            }
            catalog.translate(language, keys::for_status(status.as_u16()), &[])
        }
    };
    let body = serde_json::json!({ "error": true, "message": message }).to_string();
    parts.headers.remove(CONTENT_LENGTH);
    parts.headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Response::from_parts(parts, Body::from(body))
}
