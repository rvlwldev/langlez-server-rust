//! `attachments` 테이블 접근. SQL 은 모두 여기 둔다.

use chrono::{DateTime, Utc};
use sqlx::{FromRow, PgConnection, PgPool};
use uuid::Uuid;

use crate::model::status;

/// 새로 넣을 행.
#[derive(Debug, Clone)]
pub struct NewAttachment {
    pub id: Uuid,
    pub uploader_id: Uuid,
    pub batch_id: Uuid,
    pub source: String,
    pub kind: &'static str,
    pub file_name: String,
    pub content_type: &'static str,
    pub size: i64,
    pub position: i32,
    pub object_key: String,
    pub created_at: DateTime<Utc>,
}

/// 저장된 배치 행 중 흐름에 필요한 열.
#[derive(Debug, Clone, FromRow)]
pub struct Attachment {
    pub id: Uuid,
    pub file_name: String,
    pub content_type: String,
    pub size: i64,
    pub object_key: String,
    pub status: String,
}

impl Attachment {
    pub fn stage_key(&self) -> String {
        stage_key(&self.object_key)
    }
}

/// 업로드를 받는 임시 key. 운영 R2 는 `staging/` 을 1일 뒤 지운다.
pub fn stage_key(object_key: &str) -> String {
    format!("staging/{object_key}")
}

/// `(batch_id, position)` 이 비어 있을 때만 넣는다. 넣었으면 `true` 다.
pub async fn insert_if_absent(connection: &mut PgConnection, row: &NewAttachment) -> sqlx::Result<bool> {
    let result = sqlx::query(
        "insert into attachments
             (id, uploader_id, batch_id, source, type, file_name, content_type, size, position, object_key, status, created_at)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         on conflict (batch_id, position) do nothing",
    )
    .bind(row.id)
    .bind(row.uploader_id)
    .bind(row.batch_id)
    .bind(&row.source)
    .bind(row.kind)
    .bind(&row.file_name)
    .bind(row.content_type)
    .bind(row.size)
    .bind(row.position)
    .bind(&row.object_key)
    .bind(status::PENDING)
    .bind(row.created_at)
    .execute(connection)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// 그 회원의 배치를 position 순으로.
pub async fn find_batch(
    executor: impl sqlx::PgExecutor<'_>,
    uploader_id: Uuid,
    batch_id: Uuid,
) -> sqlx::Result<Vec<Attachment>> {
    sqlx::query_as(
        "select id, file_name, content_type, size, object_key, status
         from attachments
         where uploader_id = $1 and batch_id = $2
         order by position",
    )
    .bind(uploader_id)
    .bind(batch_id)
    .fetch_all(executor)
    .await
}

/// 아직 PENDING 인 행만 UPLOADED 로 바꾼다.
pub async fn mark_uploaded(pool: &PgPool, ids: &[Uuid], uploaded_at: DateTime<Utc>) -> sqlx::Result<u64> {
    let result = sqlx::query(
        "update attachments set status = $1, uploaded_at = $2
         where id = any($3) and status = $4",
    )
    .bind(status::UPLOADED)
    .bind(uploaded_at)
    .bind(ids)
    .bind(status::PENDING)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// 업로더·source 가 맞고 UPLOADED 인 행만 LINKED 로 바꾸고 `source_id` 를 남긴다.
pub async fn link(
    pool: &PgPool,
    uploader_id: Uuid,
    source: &str,
    source_id: &str,
    object_keys: &[&str],
) -> sqlx::Result<u64> {
    let result = sqlx::query(
        "update attachments set status = $1, source_id = $2
         where uploader_id = $3 and source = $4 and object_key = any($5) and status = $6",
    )
    .bind(status::LINKED)
    .bind(source_id)
    .bind(uploader_id)
    .bind(source)
    .bind(object_keys)
    .bind(status::UPLOADED)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}
