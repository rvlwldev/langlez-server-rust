//! S3 호환 스토리지(R2, MinIO) 접근.

use std::time::Duration;

use aws_sdk_s3::Client;
use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::presigning::PresigningConfig;
use langlez_share::web::{AppError, AppResult};

use crate::config::Config;
use crate::error;
use crate::signature::SIGNATURE_BYTES;

/// staging 객체를 앞부분만 읽은 결과.
#[derive(Debug, Clone)]
pub struct StagedObject {
    pub content_type: String,
    pub size: i64,
    pub etag: String,
    /// 앞 [`SIGNATURE_BYTES`] 바이트(파일이 더 짧으면 전부)
    pub head: Vec<u8>,
}

#[derive(Clone)]
pub struct Storage {
    client: Client,
    bucket: String,
}

impl Storage {
    pub fn new(config: &Config) -> Self {
        let s3 = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .endpoint_url(&config.endpoint)
            .region(Region::new(config.region.clone()))
            .credentials_provider(Credentials::new(&config.access_key, &config.secret_key, None, None, "langlez"))
            .force_path_style(config.path_style)
            // presigned URL 에 체크섬 파라미터가 붙으면 앱 업로드가 실패한다. 필요한 작업에만 쓴다.
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
            .build();
        Self { client: Client::from_conf(s3), bucket: config.bucket.clone() }
    }

    /// Content-Type·Content-Length 를 서명에 넣은 PUT URL. 다른 값으로 올리면 스토리지가 403 으로 거절한다.
    pub async fn presign_put(&self, key: &str, content_type: &str, size: i64, duration: Duration) -> AppResult<String> {
        let presigned = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type(content_type)
            .content_length(size)
            .presigned(PresigningConfig::expires_in(duration).map_err(AppError::internal)?)
            .await
            .map_err(AppError::internal)?;
        Ok(presigned.uri().to_owned())
    }

    /// 객체의 Content-Type·전체 크기·ETag·앞부분을 읽는다. 없으면 `None`, 빈 객체면 빈 값이다.
    pub async fn get(&self, key: &str) -> AppResult<Option<StagedObject>> {
        let result = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .range(format!("bytes=0-{}", SIGNATURE_BYTES - 1))
            .send()
            .await;
        let output = match result {
            Ok(output) => output,
            Err(error) => {
                return match error.raw_response().map(|response| response.status().as_u16()) {
                    Some(404) => Ok(None),
                    Some(416) => Ok(Some(StagedObject {
                        content_type: String::new(),
                        size: 0,
                        etag: String::new(),
                        head: Vec::new(),
                    })),
                    _ => Err(AppError::internal(error)),
                };
            }
        };

        let size = output
            .content_range()
            .and_then(|range| range.rsplit_once('/'))
            .and_then(|(_, total)| total.parse().ok())
            .or(output.content_length())
            .unwrap_or_default();
        let content_type = output.content_type().unwrap_or_default().to_owned();
        let etag = output.e_tag().unwrap_or_default().to_owned();
        let head = output.body.collect().await.map_err(AppError::internal)?.to_vec();
        Ok(Some(StagedObject { content_type, size, etag, head }))
    }

    /// `etag` 가 그대로일 때만 복사한다. 그새 바뀌었으면 409 `attachment.file-changed` 다.
    pub async fn copy(&self, source_key: &str, destination_key: &str, etag: &str) -> AppResult<()> {
        // key 는 서버가 만든 `<source>/<날짜>/<uuid>.<확장자>` 라 URL 인코딩할 글자가 없다
        let result = self
            .client
            .copy_object()
            .copy_source(format!("{}/{source_key}", self.bucket))
            .bucket(&self.bucket)
            .key(destination_key)
            .copy_source_if_match(etag)
            .send()
            .await;
        match result {
            Ok(_) => Ok(()),
            Err(error) if error.raw_response().is_some_and(|response| response.status().as_u16() == 412) => {
                Err(AppError::conflict(error::FILE_CHANGED))
            }
            Err(error) => Err(AppError::internal(error)),
        }
    }
}
