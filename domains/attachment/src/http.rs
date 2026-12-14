//! 앱용 HTTP.

use std::sync::Arc;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use langlez_share::auth::User;
use langlez_share::web::{AppResult, Json, Path};
use uuid::Uuid;

use crate::model::IssueBatch;
use crate::service::{AttachmentService, CompletedBatch, IssuedBatch};

pub fn router(service: Arc<AttachmentService>) -> Router {
    Router::new()
        .route("/attachments/batches", post(issue))
        .route("/attachments/batches/{batch_id}/complete", post(complete))
        .with_state(service)
}

async fn issue(
    user: User,
    State(service): State<Arc<AttachmentService>>,
    Json(request): Json<IssueBatch>,
) -> AppResult<(StatusCode, Json<IssuedBatch>)> {
    Ok((StatusCode::CREATED, Json(service.issue(user.id, request).await?)))
}

async fn complete(
    user: User,
    State(service): State<Arc<AttachmentService>>,
    Path(batch_id): Path<Uuid>,
) -> AppResult<Json<CompletedBatch>> {
    Ok(Json(service.complete(user.id, batch_id).await?))
}
