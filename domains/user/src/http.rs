//! 앱용(`/users/**`)·운영자용(`/admin/users/**`) HTTP.
//!
//! `/users/**` 는 정지·탈퇴 회원도 부를 수 있게 [`auth::Authenticated`] 를 받고, 무엇을 허용할지는 서비스가 DB 상태로 정한다
//! (정지 회원은 `GET /users/me` 만, 탈퇴 회원은 탈퇴·탈퇴 취소만). 운영자 API 는 [`auth::Admin`] 을 받는다.

use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use langlez_contracts::user::UserRole;
use langlez_share::auth;
use langlez_share::web::{AppError, AppResult, Ids, Json, Path, keys};
use uuid::Uuid;

use crate::model::{Agree, AgreementResult, PresenceResult, RegisterFcm, Suspend, Suspension, UserResult, Withdraw};
use crate::service::UserService;

type Service = State<Arc<UserService>>;

pub fn router(service: Arc<UserService>) -> Router {
    Router::new()
        .route("/users", post(login))
        .route("/users/me", get(me).delete(withdraw))
        .route("/users/me/fcm", put(register_fcm).delete(clear_fcm))
        .route("/users/me/cancel-withdraw", post(cancel_withdraw))
        .route("/users/me/agreements", post(agree).get(agreements))
        .route("/users/me/presence", put(heartbeat))
        .route("/users/me/hide-online", put(hide_online).delete(show_online))
        .route("/users/presence", get(presence))
        .route("/admin/users/{id}/suspensions", post(suspend).delete(unsuspend).get(suspensions))
        .route("/admin/users/{id}/premium", put(grant_premium).delete(revoke_premium))
        .with_state(service)
}

async fn login(user: auth::Authenticated, State(service): Service) -> AppResult<Json<UserResult>> {
    Ok(Json(service.ensure(user.id, user.email.as_deref()).await?))
}

async fn me(user: auth::Authenticated, State(service): Service) -> AppResult<Json<UserResult>> {
    Ok(Json(service.get(user.id).await?))
}

async fn register_fcm(
    user: auth::Authenticated,
    State(service): Service,
    Json(request): Json<RegisterFcm>,
) -> AppResult<StatusCode> {
    service.register_fcm(user.id, request).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn clear_fcm(user: auth::Authenticated, State(service): Service) -> AppResult<StatusCode> {
    service.clear_fcm(user.id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// 본문(사유)은 없어도 된다.
async fn withdraw(user: auth::Authenticated, State(service): Service, body: Bytes) -> AppResult<StatusCode> {
    let request = if body.iter().all(u8::is_ascii_whitespace) {
        Withdraw::default()
    } else {
        serde_json::from_slice(&body).map_err(|_| AppError::bad_request(keys::BAD_REQUEST))?
    };
    service.withdraw(user.id, request).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn cancel_withdraw(user: auth::Authenticated, State(service): Service) -> AppResult<Json<UserResult>> {
    Ok(Json(service.cancel_withdraw(user.id).await?))
}

async fn agree(
    user: auth::Authenticated,
    State(service): Service,
    Json(request): Json<Agree>,
) -> AppResult<(StatusCode, Json<Vec<AgreementResult>>)> {
    Ok((StatusCode::CREATED, Json(service.agree(user.id, request).await?)))
}

async fn agreements(user: auth::Authenticated, State(service): Service) -> AppResult<Json<Vec<AgreementResult>>> {
    Ok(Json(service.agreements(user.id).await?))
}

async fn heartbeat(user: auth::Authenticated, State(service): Service) -> AppResult<StatusCode> {
    service.heartbeat(user.id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn hide_online(user: auth::Authenticated, State(service): Service) -> AppResult<StatusCode> {
    service.change_hide_online(user.id, true).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn show_online(user: auth::Authenticated, State(service): Service) -> AppResult<StatusCode> {
    service.change_hide_online(user.id, false).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn presence(
    user: auth::Authenticated,
    State(service): Service,
    Ids(ids): Ids,
) -> AppResult<Json<Vec<PresenceResult>>> {
    Ok(Json(service.presence(user.id, ids).await?))
}

async fn suspend(
    admin: auth::Admin,
    State(service): Service,
    Path(id): Path<Uuid>,
    Json(request): Json<Suspend>,
) -> AppResult<(StatusCode, Json<Suspension>)> {
    Ok((StatusCode::CREATED, Json(service.suspend(admin.id, id, request).await?)))
}

async fn unsuspend(admin: auth::Admin, State(service): Service, Path(id): Path<Uuid>) -> AppResult<StatusCode> {
    service.unsuspend(admin.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn suspensions(
    _: auth::Admin,
    State(service): Service,
    Path(id): Path<Uuid>,
) -> AppResult<Json<Vec<Suspension>>> {
    Ok(Json(service.suspensions(id).await?))
}

async fn grant_premium(_: auth::Admin, State(service): Service, Path(id): Path<Uuid>) -> AppResult<StatusCode> {
    service.change_role(id, UserRole::Premium).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn revoke_premium(_: auth::Admin, State(service): Service, Path(id): Path<Uuid>) -> AppResult<StatusCode> {
    service.change_role(id, UserRole::Normal).await?;
    Ok(StatusCode::NO_CONTENT)
}
