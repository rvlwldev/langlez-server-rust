//! axum 추출기 래퍼. 읽기 실패를 공통 에러 형식으로 바꾼다.
//!
//! axum 기본 추출기는 본문 형식 오류를 422·평문으로 주지만, 여기서는 Kotlin 서버처럼 400 `common.bad-request` 로 준다.
//! Content-Type 이 JSON 이 아니면 415 다.

use axum::extract::rejection::{JsonRejection, PathRejection};
use axum::extract::{FromRequest, FromRequestParts, Query, Request};
use axum::http::StatusCode;
use axum::http::request::Parts;
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;

use super::{AppError, keys};

/// JSON 본문 추출기이자 JSON 응답.
pub struct Json<T>(pub T);

impl<T, S> FromRequest<S> for Json<T>
where
    T: DeserializeOwned,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request(request: Request, state: &S) -> Result<Self, Self::Rejection> {
        match axum::Json::<T>::from_request(request, state).await {
            Ok(axum::Json(value)) => Ok(Self(value)),
            Err(JsonRejection::MissingJsonContentType(_)) => {
                Err(AppError::new(StatusCode::UNSUPPORTED_MEDIA_TYPE, keys::UNSUPPORTED_MEDIA_TYPE))
            }
            Err(rejection) => {
                tracing::debug!(%rejection, "JSON 본문을 읽을 수 없다");
                Err(AppError::bad_request(keys::BAD_REQUEST))
            }
        }
    }
}

impl<T: Serialize> IntoResponse for Json<T> {
    fn into_response(self) -> Response {
        axum::Json(self.0).into_response()
    }
}

/// 경로 변수 추출기. 형식이 맞지 않으면(UUID 가 아닌 id 등) 400 이다.
pub struct Path<T>(pub T);

impl<T, S> FromRequestParts<S> for Path<T>
where
    T: DeserializeOwned + Send,
    S: Send + Sync,
{
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        match axum::extract::Path::<T>::from_request_parts(parts, state).await {
            Ok(axum::extract::Path(value)) => Ok(Self(value)),
            Err(rejection @ PathRejection::FailedToDeserializePathParams(_)) => {
                tracing::debug!(%rejection, "경로 변수를 읽을 수 없다");
                Err(AppError::bad_request(keys::BAD_REQUEST))
            }
            Err(rejection) => Err(AppError::internal(anyhow::anyhow!("경로 변수 추출 실패: {rejection}"))),
        }
    }
}

/// 쿼리 `ids` 의 UUID 목록(요청 순서 그대로, 중복 포함). `ids=a,b` 와 `ids=a&ids=b` 를 모두 받는다.
/// `ids` 가 없거나 UUID 가 아닌 값이 있으면 400 이다. 빈 값(`ids=`)은 빈 목록이다.
pub struct Ids(pub Vec<Uuid>);

impl<S: Send + Sync> FromRequestParts<S> for Ids {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let Query(pairs) = Query::<Vec<(String, String)>>::from_request_parts(parts, state)
            .await
            .map_err(|_| AppError::bad_request(keys::BAD_REQUEST))?;
        let values: Vec<&str> =
            pairs.iter().filter(|(name, _)| name == "ids").map(|(_, value)| value.as_str()).collect();
        if values.is_empty() {
            return Err(AppError::bad_request(keys::BAD_REQUEST));
        }
        values
            .iter()
            .flat_map(|value| value.split(','))
            .filter(|id| !id.trim().is_empty())
            .map(|id| Uuid::parse_str(id.trim()).map_err(|_| AppError::bad_request(keys::BAD_REQUEST)))
            .collect::<Result<_, _>>()
            .map(Self)
    }
}

#[cfg(test)]
mod tests {
    use axum::http::Request;

    use super::*;

    async fn ids(query: &str) -> Result<Vec<Uuid>, u16> {
        let (mut parts, ()) = Request::get(format!("/x?{query}")).body(()).unwrap().into_parts();
        Ids::from_request_parts(&mut parts, &()).await.map(|Ids(ids)| ids).map_err(|error| error.status().as_u16())
    }

    #[tokio::test]
    async fn ids_are_read_from_comma_list_and_repeated_params() {
        let (a, b) = (Uuid::new_v4(), Uuid::new_v4());

        assert_eq!(ids(&format!("ids={a},{b},{a}")).await, Ok(vec![a, b, a]));
        assert_eq!(ids(&format!("ids={a}&ids={b}")).await, Ok(vec![a, b]));
        assert_eq!(ids(&format!("ids={a}%2C{b}")).await, Ok(vec![a, b]));
        assert_eq!(ids("ids=").await, Ok(vec![]));
    }

    #[tokio::test]
    async fn missing_or_invalid_ids_are_400() {
        assert_eq!(ids("other=1").await, Err(400));
        assert_eq!(ids("ids=not-a-uuid").await, Err(400));
    }
}
