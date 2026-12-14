//! 발급·완료 확인·연결 흐름. 트랜잭션 경계는 여기서 정하고, 트랜잭션 안에서 S3 를 부르지 않는다.

use chrono::Utc;
use langlez_contracts::attachment::AttachmentLinkedEvent;
use langlez_share::web::{AppError, AppResult, keys};
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::config::Config;
use crate::error;
use crate::model::{self, ContentFormat, IssueBatch, SOURCES, status};
use crate::repo::{self, NewAttachment};
use crate::storage::Storage;

/// 발급 응답.
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct IssuedBatch {
    pub batch_id: Uuid,
    pub uploads: Vec<Upload>,
}

/// 파일 하나의 업로드 정보. 앱은 `url` 에 `headers` 를 그대로 붙여 PUT 한다.
#[derive(Debug, Serialize)]
pub struct Upload {
    pub key: String,
    pub url: String,
    pub headers: UploadHeaders,
}

#[derive(Debug, Serialize)]
pub struct UploadHeaders {
    #[serde(rename = "Content-Type")]
    pub content_type: String,
    #[serde(rename = "Content-Length")]
    pub content_length: String,
}

/// 완료 확인 응답. 공개 URL 을 발급 순서대로 담는다.
#[derive(Debug, Serialize)]
pub struct CompletedBatch {
    pub urls: Vec<String>,
}

pub struct AttachmentService {
    pool: PgPool,
    storage: Storage,
    config: Config,
}

impl AttachmentService {
    pub fn new(pool: PgPool, storage: Storage, config: Config) -> Self {
        Self { pool, storage, config }
    }

    pub fn storage(&self) -> &Storage {
        &self.storage
    }

    /// 배치를 발급한다. 같은 회원이 같은 id 로 같은 파일들(이름·Content-Type·크기·순서)을 다시 보내면 처음 key 로 다시 준다.
    /// 내용이 다르거나 다른 회원의 id 면 409 다. 동시 요청은 `(batch_id, position)` 유니크가 막는다.
    pub async fn issue(&self, uploader_id: Uuid, request: IssueBatch) -> AppResult<IssuedBatch> {
        let formats = request.validate()?;
        if !SOURCES.contains(&request.source.as_str()) {
            return Err(AppError::bad_request(error::INVALID_SOURCE));
        }

        let now = Utc::now();
        let today = now.date_naive();
        let rows: Vec<NewAttachment> = request
            .files
            .iter()
            .zip(&formats)
            .zip(0..)
            .map(|((file, format), position)| NewAttachment {
                id: Uuid::now_v7(),
                uploader_id,
                batch_id: request.id,
                source: request.source.clone(),
                kind: request.kind.as_str(),
                file_name: model::fit_file_name(&file.name),
                content_type: format.content_type,
                size: file.size,
                position,
                object_key: format!(
                    "{}/{today}/{}.{}",
                    request.source.to_lowercase(),
                    Uuid::new_v4(),
                    format.extension
                ),
                created_at: now,
            })
            .collect();

        let mut transaction = self.pool.begin().await?;
        let mut inserted = true;
        for row in &rows {
            if !repo::insert_if_absent(&mut transaction, row).await? {
                inserted = false;
                break;
            }
        }
        let object_keys: Vec<String> = if inserted {
            rows.iter().map(|row| row.object_key.clone()).collect()
        } else {
            let existing = repo::find_batch(&mut *transaction, uploader_id, request.id).await?;
            let same = existing.len() == rows.len()
                && existing.iter().zip(&rows).all(|(saved, requested)| {
                    saved.file_name == requested.file_name
                        && saved.content_type == requested.content_type
                        && saved.size == requested.size
                });
            if !same {
                return Err(AppError::conflict(keys::CONFLICT));
            }
            existing.into_iter().map(|saved| saved.object_key).collect()
        };
        transaction.commit().await?;

        let duration = request.kind.presign_duration();
        let mut uploads = Vec::with_capacity(rows.len());
        for (row, object_key) in rows.iter().zip(object_keys) {
            let key = repo::stage_key(&object_key);
            let url = self.storage.presign_put(&key, row.content_type, row.size, duration).await?;
            uploads.push(Upload {
                key,
                url,
                headers: UploadHeaders {
                    content_type: row.content_type.to_owned(),
                    content_length: row.size.to_string(),
                },
            });
        }
        Ok(IssuedBatch { batch_id: request.id, uploads })
    }

    /// 올린 파일을 검증하고 최종 key 로 복사한 뒤 공개 URL 을 준다. 이미 끝난 배치는 같은 URL 을 다시 준다.
    ///
    /// 모든 staging 객체의 Content-Type·크기·시그니처를 먼저 본 뒤, 검증한 ETag 가 그대로일 때만 복사한다.
    pub async fn complete(&self, uploader_id: Uuid, batch_id: Uuid) -> AppResult<CompletedBatch> {
        let attachments = repo::find_batch(&self.pool, uploader_id, batch_id).await?;
        if attachments.is_empty() {
            return Err(AppError::not_found(error::BATCH_NOT_FOUND));
        }

        if attachments.iter().any(|attachment| attachment.status == status::PENDING) {
            let mut etags = Vec::with_capacity(attachments.len());
            for attachment in &attachments {
                let staged = self
                    .storage
                    .get(&attachment.stage_key())
                    .await?
                    .ok_or_else(|| AppError::not_found(error::NOT_UPLOADED))?;

                let content_type = staged.content_type.split(';').next().unwrap_or_default().trim();
                if !content_type.eq_ignore_ascii_case(&attachment.content_type) || staged.size != attachment.size {
                    return Err(AppError::bad_request(error::UPLOAD_MISMATCH));
                }
                let format = ContentFormat::find(&attachment.content_type).ok_or_else(|| {
                    AppError::internal(anyhow::anyhow!("저장된 Content-Type 을 모른다: {}", attachment.content_type))
                })?;
                if !format.signature.matches(&staged.head) {
                    return Err(AppError::bad_request(error::CONTENT_MISMATCH));
                }
                etags.push(staged.etag);
            }

            for (attachment, etag) in attachments.iter().zip(&etags) {
                self.storage.copy(&attachment.stage_key(), &attachment.object_key, etag).await?;
            }

            let ids: Vec<Uuid> = attachments.iter().map(|attachment| attachment.id).collect();
            repo::mark_uploaded(&self.pool, &ids, Utc::now()).await?;
        }

        Ok(CompletedBatch {
            urls: attachments.iter().map(|attachment| self.config.public_url(&attachment.object_key)).collect(),
        })
    }

    /// 다른 도메인이 붙인 첨부를 LINKED 로 바꾼다. 이 버킷 URL 이 아니거나 조건이 맞지 않는 첨부는 그대로 둔다.
    pub async fn link(&self, event: &AttachmentLinkedEvent) -> AppResult<u64> {
        let keys: Vec<&str> = event.urls.iter().filter_map(|url| self.config.object_key_of(url)).collect();
        if keys.is_empty() {
            return Ok(0);
        }
        let source = event.source.to_uppercase();
        Ok(repo::link(&self.pool, event.uploader_id, &source, &event.source_id, &keys).await?)
    }
}
