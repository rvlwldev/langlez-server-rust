//! 앱용 HTTP. 모두 활동 회원([`auth::User`])만 부른다. 학습 언어 한도는 토큰의 롤로 정한다.

use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use langlez_share::auth;
use langlez_share::web::{AppResult, Ids, Json, Path};
use uuid::Uuid;

use crate::command::{CreateProfile, PutProfile, UpdateImages};
use crate::model::{DetailProfile, HandleAvailability, Profiles};
use crate::service::ProfileService;

type Service = State<Arc<ProfileService>>;

pub fn router(service: Arc<ProfileService>) -> Router {
    Router::new()
        .route("/profiles", post(create).get(list))
        .route("/profiles/me", get(mine).put(put_profile))
        .route("/profiles/me/images", put(update_images))
        .route("/profiles/handles/{handle}", get(handle_availability))
        .route("/profiles/{id}", get(profile))
        .with_state(service)
}

/// 새로 만들면 201, 이미 있으면 기존 상세와 200 이다.
async fn create(
    user: auth::User,
    State(service): Service,
    Json(request): Json<CreateProfile>,
) -> AppResult<(StatusCode, Json<DetailProfile>)> {
    let (created, detail) = service.create(user.id, user.role, request).await?;
    Ok((if created { StatusCode::CREATED } else { StatusCode::OK }, Json(detail)))
}

async fn mine(user: auth::User, State(service): Service) -> AppResult<Json<DetailProfile>> {
    Ok(Json(service.get_mine(user.id).await?))
}

async fn put_profile(
    user: auth::User,
    State(service): Service,
    Json(request): Json<PutProfile>,
) -> AppResult<Json<DetailProfile>> {
    Ok(Json(service.put(user.id, user.role, request).await?))
}

async fn update_images(
    user: auth::User,
    State(service): Service,
    Json(request): Json<UpdateImages>,
) -> AppResult<Json<DetailProfile>> {
    Ok(Json(service.update_images(user.id, request).await?))
}

async fn handle_availability(
    _: auth::User,
    State(service): Service,
    Path(handle): Path<String>,
) -> AppResult<Json<HandleAvailability>> {
    Ok(Json(service.handle_availability(&handle).await?))
}

async fn profile(_: auth::User, State(service): Service, Path(id): Path<Uuid>) -> AppResult<Json<DetailProfile>> {
    Ok(Json(service.get(id).await?))
}

async fn list(_: auth::User, State(service): Service, Ids(ids): Ids) -> AppResult<Json<Profiles>> {
    Ok(Json(service.list(ids).await?))
}
