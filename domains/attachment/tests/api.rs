//! attachment HTTP·이벤트 통합 테스트. Kotlin `AttachmentTest` 의 Then 하나가 테스트 하나다.
//!
//! Postgres·MinIO 컨테이너와 앱 서버를 한 번 띄우고 모든 테스트가 함께 쓴다.
//! 테스트끼리는 회원 id·배치 id 를 새로 만들어 서로 겹치지 않는다.

use std::future::Future;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_s3::config::{BehaviorVersion, Credentials, Region};
use chrono::{DateTime, Utc};
use langlez_attachment::{Attachment, Config, MESSAGES, SCHEMA};
use langlez_contracts::attachment::AttachmentLinkedEvent;
use langlez_share::auth::Authenticator;
use langlez_share::events::EventBus;
use langlez_share::web::{self, Catalog};
use langlez_test_support::harness;
use langlez_test_support::postgres::Postgres;
use langlez_test_support::supabase::Supabase;
use serde_json::{Value, json};
use sqlx::{FromRow, PgPool};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::minio::MinIO;
use tokio::net::TcpListener;
use uuid::Uuid;

const MEGABYTE: i64 = 1024 * 1024;
const BUCKET: &str = "langlez-attachments-test";
/// 로컬 compose(`docker/minio.yml`)와 같은 이미지
const MINIO_DIGEST: &str = "sha256:c47b1779bfd12cdf5a4fcd3bd50671b8d66465fdae45271babc2fb467958b712";

fn main() -> ExitCode {
    harness::run(
        TestApp::start,
        langlez_test_support::trials![
            // 이미지 2개를 발급받아 둘 다 올렸을 때
            issue_returns_201_with_uploads_in_file_order,
            upload_key_is_staging_source_date_uuid_extension,
            issued_rows_have_file_name_pending_status_and_no_source_id,
            complete_returns_urls_in_order_with_uploaded_bytes,
            complete_stores_uploader_source_type_name_size_position_status_time,
            public_url_is_final_key_and_staging_object_remains,
            reupload_after_complete_keeps_public_content,
            complete_again_returns_same_urls_and_keeps_rows,
            // 같은 id 로 발급을 다시 보낼 때
            same_member_same_request_returns_same_keys_once,
            changed_file_name_conflicts,
            changed_content_type_conflicts,
            changed_size_conflicts,
            changed_file_count_conflicts,
            changed_file_order_conflicts,
            other_member_with_same_id_conflicts,
            concurrent_same_requests_both_succeed_with_one_batch,
            // 종류별 완료
            video_upload_completes,
            audio_upload_completes,
            chat_issues_image_video_audio_under_staging_chat,
            // 개수 규칙
            two_audios_are_rejected,
            eleven_images_are_rejected,
            ten_images_are_accepted,
            eleven_videos_are_rejected_and_ten_accepted,
            zero_files_are_rejected,
            // 종류·source·형식 규칙
            video_in_image_batch_is_rejected,
            unknown_content_types_are_rejected,
            unknown_source_is_rejected_with_translated_message,
            lowercase_source_is_rejected,
            unknown_type_is_rejected,
            missing_file_name_is_rejected,
            oversized_file_message_tells_limit_in_megabytes,
            non_positive_size_is_rejected,
            content_type_is_normalized,
            // 크기 상한 경계
            image_size_limit_is_10mb,
            video_size_limit_is_1000mb_without_grouping,
            audio_size_limit_is_10mb,
            // 완료 확인 실패
            complete_with_missing_upload_is_404_and_keeps_pending,
            upload_with_other_content_type_is_refused_by_storage,
            upload_with_other_size_is_refused_by_storage,
            png_bytes_declared_as_jpeg_fail_content_check,
            text_declared_as_jpeg_fails_content_check,
            audio_brand_declared_as_video_fails,
            completing_other_members_batch_is_404,
            completing_unknown_batch_is_404,
            copy_conflicts_when_staging_changed_after_check,
            // 연결 이벤트
            linked_event_marks_attachments_linked_with_source_id,
            same_linked_event_again_gives_same_result,
            linked_attachment_is_not_relinked_with_other_source_id,
            complete_after_linked_returns_same_urls,
            lowercase_source_in_event_is_matched,
            only_uploaded_attachments_get_linked,
            pending_attachment_completes_after_link_event,
            event_of_other_member_changes_nothing,
            event_of_other_source_changes_nothing,
            staging_url_is_not_linked_but_final_url_is,
            // 255자를 넘는 파일 이름
            file_name_of_255_chars_is_kept,
            long_korean_name_keeps_extension,
            emoji_counts_as_one_char,
            name_without_extension_keeps_first_255,
            extension_longer_than_255_keeps_first_255,
            same_long_name_again_returns_same_key,
            // 인증
            non_uuid_subject_is_401,
            missing_token_is_401,
        ],
    )
}

// ---------------------------------------------------------------- 준비

struct TestApp {
    base_url: String,
    minio_url: String,
    http: reqwest::Client,
    supabase: Supabase,
    pool: PgPool,
    bus: EventBus,
    attachment: Attachment,
    _postgres: Postgres,
    _minio: ContainerAsync<MinIO>,
}

impl TestApp {
    async fn start() -> Self {
        let (postgres, minio, supabase) =
            tokio::join!(Postgres::start(), MinIO::default().with_digest(MINIO_DIGEST).start(), Supabase::start());
        let (postgres, minio, supabase) = (postgres.unwrap(), minio.unwrap(), supabase.unwrap());
        let minio_url = format!("http://127.0.0.1:{}", minio.get_host_port_ipv4(9000).await.unwrap());
        create_public_bucket(&minio_url).await;

        let config = Config {
            endpoint: minio_url.clone(),
            region: "us-east-1".into(),
            bucket: BUCKET.into(),
            access_key: "minioadmin".into(),
            secret_key: "minioadmin".into(),
            public_base_url: format!("{minio_url}/{BUCKET}"),
            path_style: true,
        };
        let pool = langlez_share::db::connect(&postgres.url, SCHEMA, 20).await.unwrap();
        let bus = EventBus::new();
        let attachment = Attachment::start(config, pool.clone(), &bus).await.unwrap();

        let app = web::finish(
            attachment.router(),
            Arc::new(Catalog::new(&[MESSAGES])),
            Arc::new(Authenticator::new(&supabase.url)),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });

        Self {
            base_url,
            minio_url,
            http: reqwest::Client::new(),
            supabase,
            pool,
            bus,
            attachment,
            _postgres: postgres,
            _minio: minio,
        }
    }

    fn token(&self, member: Uuid) -> String {
        self.supabase.token(member)
    }

    /// 새 회원과 그 토큰.
    fn member(&self) -> (Uuid, String) {
        let id = Uuid::new_v4();
        (id, self.token(id))
    }

    async fn post(&self, path: &str, token: Option<&str>, body: Option<String>) -> Res {
        let mut request = self.http.post(format!("{}{path}", self.base_url)).header("Content-Type", "application/json");
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(body) = body {
            request = request.body(body);
        }
        let response = request.send().await.unwrap();
        Res { status: response.status().as_u16(), body: response.text().await.unwrap() }
    }

    async fn issue_with_id(&self, token: Option<&str>, source: &str, kind: &str, files: &[File], id: Uuid) -> Res {
        let files: Vec<Value> =
            files.iter().map(|f| json!({ "name": f.name, "contentType": f.content_type, "size": f.size })).collect();
        let body = json!({ "id": id, "source": source, "type": kind, "files": files });
        self.post("/attachments/batches", token, Some(body.to_string())).await
    }

    async fn issue(&self, token: &str, source: &str, kind: &str, files: &[File]) -> Res {
        self.issue_with_id(Some(token), source, kind, files, Uuid::new_v4()).await
    }

    async fn complete(&self, token: Option<&str>, batch_id: &str) -> Res {
        self.post(&format!("/attachments/batches/{batch_id}/complete"), token, None).await
    }

    /// 발급받은 업로드 정보대로 PUT 한다. `content_type` 을 주면 그 값으로 바꿔 보낸다.
    async fn upload(&self, ticket: &Value, body: Vec<u8>, content_type: Option<&str>) -> u16 {
        let mut request = self.http.put(ticket["url"].as_str().unwrap());
        for (name, value) in ticket["headers"].as_object().unwrap() {
            if name.eq_ignore_ascii_case("Content-Length") {
                continue;
            }
            let value = match content_type {
                Some(changed) if name.eq_ignore_ascii_case("Content-Type") => changed,
                _ => value.as_str().unwrap(),
            };
            request = request.header(name, value);
        }
        request.body(body).send().await.unwrap().status().as_u16()
    }

    async fn download(&self, url: &str) -> Vec<u8> {
        self.http.get(url).send().await.unwrap().bytes().await.unwrap().to_vec()
    }

    fn object_url(&self, key: &str) -> String {
        format!("{}/{BUCKET}/{key}", self.minio_url)
    }

    async fn rows(&self, batch_id: &str) -> Vec<Row> {
        sqlx::query_as("select * from attachments where batch_id = $1::uuid order by position")
            .bind(batch_id)
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn statuses(&self, batch_id: &str) -> Vec<String> {
        self.rows(batch_id).await.into_iter().map(|row| row.status).collect()
    }

    async fn source_ids(&self, batch_id: &str) -> Vec<Option<String>> {
        self.rows(batch_id).await.into_iter().map(|row| row.source_id).collect()
    }

    /// JPEG 들을 발급·업로드·완료 확인한다.
    async fn upload_all(&self, token: &str, source: &str, images: &[Vec<u8>]) -> Value {
        let files: Vec<File> = images.iter().map(|bytes| file("image/jpeg", len(bytes))).collect();
        let issued = self.issue(token, source, "IMAGE", &files).await.json();
        for (index, bytes) in images.iter().enumerate() {
            assert_eq!(self.upload(&issued["uploads"][index], bytes.clone(), None).await, 200);
        }
        assert_eq!(self.complete(Some(token), batch_id(&issued)).await.status, 200);
        issued
    }

    fn link_event(&self, uploader: Uuid, source: &str, source_id: &str, keys: &[String]) -> AttachmentLinkedEvent {
        AttachmentLinkedEvent {
            uploader_id: uploader,
            source: source.into(),
            source_id: source_id.into(),
            urls: keys.iter().map(|key| self.object_url(key)).collect(),
        }
    }
}

async fn create_public_bucket(endpoint: &str) {
    let config = aws_sdk_s3::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new("minioadmin", "minioadmin", None, None, "test"))
        .force_path_style(true)
        .build();
    let s3 = aws_sdk_s3::Client::from_conf(config);
    s3.create_bucket().bucket(BUCKET).send().await.unwrap();
    let policy = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": { "AWS": ["*"] },
            "Action": ["s3:GetObject"],
            "Resource": [format!("arn:aws:s3:::{BUCKET}/*")],
        }],
    });
    s3.put_bucket_policy().bucket(BUCKET).policy(policy.to_string()).send().await.unwrap();
}

#[derive(Debug, FromRow)]
struct Row {
    uploader_id: Uuid,
    source: String,
    #[sqlx(rename = "type")]
    kind: String,
    file_name: String,
    content_type: String,
    size: i64,
    position: i32,
    object_key: String,
    status: String,
    source_id: Option<String>,
    uploaded_at: Option<DateTime<Utc>>,
}

struct Res {
    status: u16,
    body: String,
}

impl Res {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|_| panic!("JSON 이 아니다: {} {}", self.status, self.body))
    }
}

struct File {
    name: String,
    content_type: String,
    size: i64,
}

fn file(content_type: &str, size: i64) -> File {
    named(content_type, size, "file")
}

fn named(content_type: &str, size: i64, name: &str) -> File {
    File { name: name.into(), content_type: content_type.into(), size }
}

fn files(count: usize, content_type: &str, size: i64) -> Vec<File> {
    (0..count).map(|_| file(content_type, size)).collect()
}

fn len(bytes: &[u8]) -> i64 {
    i64::try_from(bytes.len()).unwrap()
}

fn batch_id(issued: &Value) -> &str {
    issued["batchId"].as_str().unwrap()
}

fn upload_keys(issued: &Value) -> Vec<String> {
    issued["uploads"].as_array().unwrap().iter().map(|u| u["key"].as_str().unwrap().to_owned()).collect()
}

/// 업로드 key 에서 `staging/` 을 뗀 최종 key.
fn object_keys(issued: &Value) -> Vec<String> {
    upload_keys(issued).into_iter().map(|key| key.strip_prefix("staging/").unwrap().to_owned()).collect()
}

fn strings(value: &Value) -> Vec<String> {
    value.as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_owned()).collect()
}

/// 앞부분을 `header` 로 채운 임의 바이트. 부를 때마다 내용이 다르다.
fn filler(size: usize, header: &[u8]) -> Vec<u8> {
    let mut state = Uuid::new_v4().as_u128() as u64 | 1;
    let mut bytes: Vec<u8> = (0..size)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect();
    bytes[..header.len()].copy_from_slice(header);
    bytes
}

fn jpeg(size: usize) -> Vec<u8> {
    filler(size, &[0xFF, 0xD8, 0xFF, 0xE0])
}

fn png(size: usize) -> Vec<u8> {
    filler(size, &[0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A])
}

fn iso_media(size: usize, brand: &[u8; 4]) -> Vec<u8> {
    filler(size, &[&[0, 0, 0, 0x18][..], b"ftyp", brand].concat())
}

fn mp3(size: usize) -> Vec<u8> {
    filler(size, &[b'I', b'D', b'3', 4, 0])
}

fn today() -> String {
    Utc::now().date_naive().to_string()
}

/// 15초 안에 `actual()` 이 `expected` 가 되기를 기다린다.
async fn eventually<T, F, Fut>(expected: T, mut actual: F)
where
    T: PartialEq + std::fmt::Debug,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let mut last = actual().await;
    for _ in 0..150 {
        if last == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        last = actual().await;
    }
    assert_eq!(last, expected);
}

// ---------------------------------------------------------------- 이미지 2개를 발급받아 둘 다 올렸을 때

struct TwoImages {
    token: String,
    uploader: Uuid,
    first: Vec<u8>,
    second: Vec<u8>,
    status: u16,
    issued: Value,
}

impl TwoImages {
    async fn issue(app: &TestApp) -> Self {
        let (uploader, token) = app.member();
        let (first, second) = (jpeg(2048), png(4096));
        let response = app
            .issue(
                &token,
                "PROFILE",
                "IMAGE",
                &[named("image/jpeg", len(&first), "얼굴 사진.jpg"), named("image/png", len(&second), "screen.png")],
            )
            .await;
        Self { token, uploader, first, second, status: response.status, issued: response.json() }
    }

    fn uploads(&self) -> &Value {
        &self.issued["uploads"]
    }

    fn batch_id(&self) -> &str {
        batch_id(&self.issued)
    }

    /// 둘 다 올리고 완료 확인한다. 공개 URL 목록을 돌려준다.
    async fn complete(&self, app: &TestApp) -> Vec<String> {
        assert_eq!(app.upload(&self.uploads()[0], self.first.clone(), None).await, 200);
        assert_eq!(app.upload(&self.uploads()[1], self.second.clone(), None).await, 200);
        let completed = app.complete(Some(&self.token), self.batch_id()).await;
        assert_eq!(completed.status, 200, "{}", completed.body);
        strings(&completed.json()["urls"])
    }
}

/// 발급은 201 이고 업로드 정보가 files 순서대로 온다
async fn issue_returns_201_with_uploads_in_file_order(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let uploads = batch.uploads();

    assert_eq!(batch.status, 201);
    assert_eq!(uploads.as_array().unwrap().len(), 2);
    assert!(uploads[0]["key"].as_str().unwrap().ends_with(".jpg"));
    assert!(uploads[1]["key"].as_str().unwrap().ends_with(".png"));
    assert_eq!(uploads[0]["headers"]["Content-Type"], "image/jpeg");
    assert_eq!(uploads[0]["headers"]["Content-Length"], batch.first.len().to_string());
}

/// 업로드 key 는 staging/source 소문자/UTC 날짜/UUID.확장자 이다
async fn upload_key_is_staging_source_date_uuid_extension(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let key = batch.uploads()[0]["key"].as_str().unwrap().to_owned();
    let prefix = format!("staging/profile/{}/", today());

    assert!(key.starts_with(&prefix), "{key}");
    assert!(Uuid::parse_str(key.strip_prefix(&prefix).unwrap().strip_suffix(".jpg").unwrap()).is_ok());
}

/// 발급 직후 DB 에 파일 이름이 저장되고 상태는 PENDING 이며 source_id 는 비어 있다
async fn issued_rows_have_file_name_pending_status_and_no_source_id(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let rows = app.rows(batch.batch_id()).await;

    assert_eq!(rows.iter().map(|r| r.file_name.as_str()).collect::<Vec<_>>(), ["얼굴 사진.jpg", "screen.png"]);
    assert_eq!(rows.iter().map(|r| r.status.as_str()).collect::<Vec<_>>(), ["PENDING", "PENDING"]);
    assert!(rows.iter().all(|r| r.source_id.is_none() && r.uploaded_at.is_none()));
}

/// URL 이 발급 순서대로 오고 각 URL 의 내용이 올린 바이트와 같다
async fn complete_returns_urls_in_order_with_uploaded_bytes(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let urls = batch.complete(&app).await;

    assert_eq!(urls.len(), 2);
    assert_eq!(urls[0], app.object_url(&object_keys(&batch.issued)[0]));
    assert_eq!(app.download(&urls[0]).await, batch.first);
    assert_eq!(app.download(&urls[1]).await, batch.second);
}

/// DB 에 업로더, source, type, 파일 이름, 크기, position, 상태, 업로드 시각이 남는다
async fn complete_stores_uploader_source_type_name_size_position_status_time(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    batch.complete(&app).await;
    let rows = app.rows(batch.batch_id()).await;
    let keys = object_keys(&batch.issued);

    assert_eq!(rows.len(), 2);
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row.uploader_id, batch.uploader);
        assert_eq!(row.source, "PROFILE");
        assert_eq!(row.kind, "IMAGE");
        assert_eq!(row.position, i32::try_from(index).unwrap());
        assert_eq!(row.status, "UPLOADED");
        assert!(row.uploaded_at.is_some());
        assert_eq!(row.object_key, keys[index]);
    }
    assert_eq!(rows[0].size, len(&batch.first));
    assert_eq!(rows[0].content_type, "image/jpeg");
    assert_eq!(rows[0].file_name, "얼굴 사진.jpg");
}

/// 공개 URL 은 staging 이 아닌 최종 key 이고 staging 객체도 남아 있다
async fn public_url_is_final_key_and_staging_object_remains(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let urls = batch.complete(&app).await;

    assert!(urls.iter().all(|url| !url.contains("staging/")));
    assert_eq!(app.download(&app.object_url(&upload_keys(&batch.issued)[0])).await, batch.first);
}

/// complete 뒤 같은 presigned URL 로 같은 크기의 다른 바이트를 올려도 공개 URL 내용은 그대로이다
async fn reupload_after_complete_keeps_public_content(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let urls = batch.complete(&app).await;

    assert_eq!(app.upload(&batch.uploads()[0], jpeg(batch.first.len()), None).await, 200);

    assert_eq!(app.download(&urls[0]).await, batch.first);
}

/// 다시 완료 확인해도 같은 URL 리스트이고 상태·업로드 시각이 바뀌지 않는다
async fn complete_again_returns_same_urls_and_keeps_rows(app: Arc<TestApp>) {
    let batch = TwoImages::issue(&app).await;
    let urls = batch.complete(&app).await;
    let uploaded_at: Vec<_> = app.rows(batch.batch_id()).await.into_iter().map(|r| r.uploaded_at).collect();

    let again = app.complete(Some(&batch.token), batch.batch_id()).await;

    assert_eq!(again.status, 200);
    assert_eq!(strings(&again.json()["urls"]), urls);
    assert_eq!(app.statuses(batch.batch_id()).await, ["UPLOADED", "UPLOADED"]);
    assert_eq!(app.rows(batch.batch_id()).await.into_iter().map(|r| r.uploaded_at).collect::<Vec<_>>(), uploaded_at);
}

// ---------------------------------------------------------------- 같은 id 로 발급을 다시 보낼 때

fn original_files() -> Vec<File> {
    vec![named("image/jpeg", 100, "a.jpg"), named("image/png", 200, "b.png")]
}

/// 같은 회원이 같은 내용으로 다시 보내면 둘 다 201 이고 같은 batchId·key 를 주며 행은 한 벌만 생긴다
async fn same_member_same_request_returns_same_keys_once(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let id = Uuid::new_v4();

    let first = app.issue_with_id(Some(&token), "CHAT", "IMAGE", &original_files(), id).await;
    let again = app.issue_with_id(Some(&token), "CHAT", "IMAGE", &original_files(), id).await;

    assert_eq!((first.status, again.status), (201, 201));
    assert_eq!(again.json()["batchId"], id.to_string());
    assert_eq!(upload_keys(&again.json()), upload_keys(&first.json()));
    assert_eq!(app.statuses(&id.to_string()).await, ["PENDING", "PENDING"]);
}

/// 같은 회원이 내용을 바꿔 다시 보내면 409 이고 처음 배치는 그대로다
async fn assert_changed_request_conflicts(app: &TestApp, changed: Vec<File>) {
    let (_, token) = app.member();
    let id = Uuid::new_v4();

    let first = app.issue_with_id(Some(&token), "CHAT", "IMAGE", &original_files(), id).await;
    let again = app.issue_with_id(Some(&token), "CHAT", "IMAGE", &changed, id).await;

    assert_eq!(first.status, 201);
    assert_eq!(again.status, 409);
    let rows = app.rows(&id.to_string()).await;
    assert_eq!(rows.iter().map(|r| r.file_name.as_str()).collect::<Vec<_>>(), ["a.jpg", "b.png"]);
    assert_eq!(rows.iter().map(|r| r.size).collect::<Vec<_>>(), [100, 200]);
}

async fn changed_file_name_conflicts(app: Arc<TestApp>) {
    assert_changed_request_conflicts(&app, vec![named("image/jpeg", 100, "c.jpg"), named("image/png", 200, "b.png")])
        .await;
}

async fn changed_content_type_conflicts(app: Arc<TestApp>) {
    assert_changed_request_conflicts(&app, vec![named("image/jpeg", 100, "a.jpg"), named("image/webp", 200, "b.png")])
        .await;
}

async fn changed_size_conflicts(app: Arc<TestApp>) {
    assert_changed_request_conflicts(&app, vec![named("image/jpeg", 101, "a.jpg"), named("image/png", 200, "b.png")])
        .await;
}

async fn changed_file_count_conflicts(app: Arc<TestApp>) {
    assert_changed_request_conflicts(&app, vec![named("image/jpeg", 100, "a.jpg")]).await;
}

async fn changed_file_order_conflicts(app: Arc<TestApp>) {
    assert_changed_request_conflicts(&app, vec![named("image/png", 200, "b.png"), named("image/jpeg", 100, "a.jpg")])
        .await;
}

/// 다른 회원이 같은 id 로 보내면 409 이고 원래 배치는 그대로다
async fn other_member_with_same_id_conflicts(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let (_, other) = app.member();
    let id = Uuid::new_v4();

    assert_eq!(app.issue_with_id(Some(&token), "CHAT", "IMAGE", &[file("image/jpeg", 100)], id).await.status, 201);
    let response = app.issue_with_id(Some(&other), "CHAT", "IMAGE", &[file("image/jpeg", 100)], id).await;

    assert_eq!(response.status, 409);
    let uploaders: i64 = sqlx::query_scalar("select count(distinct uploader_id) from attachments where batch_id = $1")
        .bind(id)
        .fetch_one(&app.pool)
        .await
        .unwrap();
    assert_eq!(uploaders, 1);
}

/// 같은 요청을 동시에 보내면 둘 다 201 이고 같은 key 를 주며 행은 한 벌만 생긴다
async fn concurrent_same_requests_both_succeed_with_one_batch(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let id = Uuid::new_v4();
    let files = original_files();

    let (first, second) = tokio::join!(
        app.issue_with_id(Some(&token), "CHAT", "IMAGE", &files, id),
        app.issue_with_id(Some(&token), "CHAT", "IMAGE", &files, id),
    );

    assert_eq!((first.status, second.status), (201, 201), "{} / {}", first.body, second.body);
    assert_eq!(upload_keys(&first.json()), upload_keys(&second.json()));
    assert_eq!(app.statuses(&id.to_string()).await.len(), 2);
}

// ---------------------------------------------------------------- 종류별 완료

async fn assert_single_upload_completes(app: &TestApp, kind: &str, content_type: &str, bytes: Vec<u8>) {
    let (_, token) = app.member();
    let issued = app.issue(&token, "PROFILE", kind, &[file(content_type, len(&bytes))]).await.json();
    assert_eq!(app.upload(&issued["uploads"][0], bytes.clone(), None).await, 200);

    let completed = app.complete(Some(&token), batch_id(&issued)).await;

    assert_eq!(completed.status, 200, "{}", completed.body);
    assert_eq!(app.download(completed.json()["urls"][0].as_str().unwrap()).await, bytes);
}

/// 영상 1개를 발급받아 올리고 완료 확인하면 URL 이 오고 내용이 같다
async fn video_upload_completes(app: Arc<TestApp>) {
    assert_single_upload_completes(&app, "VIDEO", "video/mp4", iso_media(5000, b"isom")).await;
}

/// 음성 1개를 발급받아 올리고 완료 확인하면 URL 이 오고 내용이 같다
async fn audio_upload_completes(app: Arc<TestApp>) {
    assert_single_upload_completes(&app, "AUDIO", "audio/mpeg", mp3(3000)).await;
}

/// 채팅 첨부는 사진·동영상·음성을 모두 발급받고 key 는 staging/chat/ 아래에 형식별 확장자로 생긴다
async fn chat_issues_image_video_audio_under_staging_chat(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let prefix = format!("staging/chat/{}/", today());

    for (kind, content_type, extension) in
        [("IMAGE", "image/webp", ".webp"), ("VIDEO", "video/quicktime", ".mov"), ("AUDIO", "audio/mp4", ".m4a")]
    {
        let issued = app.issue(&token, "CHAT", kind, &[file(content_type, 10)]).await;
        assert_eq!(issued.status, 201, "{kind}");
        let key = upload_keys(&issued.json()).remove(0);
        assert!(key.starts_with(&prefix) && key.ends_with(extension), "{key}");
    }
}

// ---------------------------------------------------------------- 개수 규칙을 어기는 발급 요청은

async fn two_audios_are_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "AUDIO", &files(2, "audio/mpeg", 10)).await.status, 400);
}

async fn eleven_images_are_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &files(11, "image/jpeg", 10)).await.status, 400);
}

async fn ten_images_are_accepted(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &files(10, "image/jpeg", 10)).await.status, 201);
}

async fn eleven_videos_are_rejected_and_ten_accepted(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "VIDEO", &files(11, "video/mp4", 10)).await.status, 400);
    assert_eq!(app.issue(&token, "PROFILE", "VIDEO", &files(10, "video/mp4", 10)).await.status, 201);
}

async fn zero_files_are_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[]).await.status, 400);
}

// ---------------------------------------------------------------- 종류·source·형식 규칙을 어기는 발급 요청은

async fn video_in_image_batch_is_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let files = [file("image/jpeg", 10), file("video/mp4", 10)];
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &files).await.status, 400);
}

async fn unknown_content_types_are_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[file("image/bmp", 10)]).await.status, 400);
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[file("application/pdf", 10)]).await.status, 400);
}

async fn unknown_source_is_rejected_with_translated_message(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let response = app.issue(&token, "ETC", "IMAGE", &[file("image/jpeg", 10)]).await;

    assert_eq!(response.status, 400);
    assert_eq!(response.json(), json!({ "error": true, "message": "This upload location is not allowed." }));
}

async fn lowercase_source_is_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "profile", "IMAGE", &[file("image/jpeg", 10)]).await.status, 400);
}

async fn unknown_type_is_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "DOCUMENT", &[file("image/jpeg", 10)]).await.status, 400);
}

async fn missing_file_name_is_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let body = json!({
        "id": Uuid::new_v4(),
        "source": "PROFILE",
        "type": "IMAGE",
        "files": [{ "contentType": "image/jpeg", "size": 10 }],
    });
    assert_eq!(app.post("/attachments/batches", Some(&token), Some(body.to_string())).await.status, 400);
}

async fn oversized_file_message_tells_limit_in_megabytes(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let response = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", 10 * MEGABYTE + 1)]).await;
    assert!(response.body.contains("Files must be 10MB or smaller."), "{}", response.body);
}

async fn non_positive_size_is_rejected(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", 0)]).await.status, 400);
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", -1)]).await.status, 400);
}

/// Content-Type 은 대소문자·공백을 정리해 저장한다
async fn content_type_is_normalized(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[file(" Image/JPEG ", 10)]).await;

    assert_eq!(issued.status, 201);
    assert_eq!(issued.json()["uploads"][0]["headers"]["Content-Type"], "image/jpeg");
    assert_eq!(app.rows(batch_id(&issued.json())).await[0].content_type, "image/jpeg");
}

// ---------------------------------------------------------------- 크기 상한 경계에서

async fn image_size_limit_is_10mb(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", 10 * MEGABYTE)]).await.status, 201);
    assert_eq!(app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", 10 * MEGABYTE + 1)]).await.status, 400);
}

/// 영상은 1000MB 정확히는 201, 1바이트 넘으면 400 이고 상한을 1000MB 로(쉼표 없이) 알려 준다
async fn video_size_limit_is_1000mb_without_grouping(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "VIDEO", &[file("video/mp4", 1000 * MEGABYTE)]).await.status, 201);

    let over = app.issue(&token, "PROFILE", "VIDEO", &[file("video/mp4", 1000 * MEGABYTE + 1)]).await;

    assert_eq!(over.status, 400);
    assert!(over.body.contains("Files must be 1000MB or smaller."), "{}", over.body);
}

async fn audio_size_limit_is_10mb(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.issue(&token, "PROFILE", "AUDIO", &[file("audio/mpeg", 10 * MEGABYTE)]).await.status, 201);
    assert_eq!(app.issue(&token, "PROFILE", "AUDIO", &[file("audio/mpeg", 10 * MEGABYTE + 1)]).await.status, 400);
}

// ---------------------------------------------------------------- 완료 확인 실패

/// 이미지 2개 중 하나만 올리고 완료 확인하면 404 이고 상태는 그대로 PENDING 이며 최종 key 로 복사되지 않는다
async fn complete_with_missing_upload_is_404_and_keeps_pending(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let first = jpeg(1000);
    let issued = app
        .issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", len(&first)), file("image/jpeg", 1000)])
        .await
        .json();
    assert_eq!(app.upload(&issued["uploads"][0], first, None).await, 200);

    let completed = app.complete(Some(&token), batch_id(&issued)).await;

    assert_eq!(completed.status, 404);
    assert_eq!(app.statuses(batch_id(&issued)).await, ["PENDING", "PENDING"]);
    assert!(app.rows(batch_id(&issued)).await.iter().all(|row| row.uploaded_at.is_none()));
    let storage = app.attachment.service().storage();
    assert!(storage.get(&object_keys(&issued)[0]).await.unwrap().is_none());
}

/// 발급 때와 다른 Content-Type 으로 올리면 스토리지가 403 으로 거절한다
async fn upload_with_other_content_type_is_refused_by_storage(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let bytes = jpeg(1000);
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", len(&bytes))]).await.json();

    assert_eq!(app.upload(&issued["uploads"][0], bytes, Some("image/png")).await, 403);
}

/// 발급 때와 다른 크기로 올리면 스토리지가 거절한다
async fn upload_with_other_size_is_refused_by_storage(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", 1000)]).await.json();

    assert_eq!(app.upload(&issued["uploads"][0], jpeg(999), None).await, 403);
}

/// image/jpeg 로 선언하고 다른 내용을 올려 완료 확인하면 400 이고 상태는 그대로 PENDING 이다
async fn assert_content_mismatch(app: &TestApp, bytes: Vec<u8>) {
    let (_, token) = app.member();
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", len(&bytes))]).await.json();
    assert_eq!(app.upload(&issued["uploads"][0], bytes, None).await, 200);

    let completed = app.complete(Some(&token), batch_id(&issued)).await;

    assert_eq!(completed.status, 400);
    assert!(completed.body.contains("The file content does not match its file type."), "{}", completed.body);
    assert_eq!(app.statuses(batch_id(&issued)).await, ["PENDING"]);
}

async fn png_bytes_declared_as_jpeg_fail_content_check(app: Arc<TestApp>) {
    assert_content_mismatch(&app, png(1000)).await;
}

async fn text_declared_as_jpeg_fails_content_check(app: Arc<TestApp>) {
    assert_content_mismatch(&app, b"hello, this is not an image".to_vec()).await;
}

/// 영상으로 선언하고 음성 브랜드의 ISO 파일을 올리면 완료 확인은 400 이다
async fn audio_brand_declared_as_video_fails(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let bytes = iso_media(1000, b"M4A ");
    let issued = app.issue(&token, "PROFILE", "VIDEO", &[file("video/mp4", len(&bytes))]).await.json();
    assert_eq!(app.upload(&issued["uploads"][0], bytes, None).await, 200);

    assert_eq!(app.complete(Some(&token), batch_id(&issued)).await.status, 400);
}

/// 다른 사용자가 만든 batch 를 내가 완료 확인하면 404 이고 상태는 그대로 PENDING 이다
async fn completing_other_members_batch_is_404(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let (_, other) = app.member();
    let bytes = jpeg(1000);
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", len(&bytes))]).await.json();
    assert_eq!(app.upload(&issued["uploads"][0], bytes, None).await, 200);

    assert_eq!(app.complete(Some(&other), batch_id(&issued)).await.status, 404);
    assert_eq!(app.statuses(batch_id(&issued)).await, ["PENDING"]);
}

async fn completing_unknown_batch_is_404(app: Arc<TestApp>) {
    let (_, token) = app.member();
    assert_eq!(app.complete(Some(&token), &Uuid::new_v4().to_string()).await.status, 404);
}

/// 검증한 뒤 staging 객체가 바뀌면 검증 때의 ETag 를 조건으로 한 복사는 409 로 실패하고 최종 key 는 만들어지지 않는다
async fn copy_conflicts_when_staging_changed_after_check(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let original = jpeg(1000);
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", len(&original))]).await.json();
    let ticket = &issued["uploads"][0];
    let staging_key = ticket["key"].as_str().unwrap();
    let final_key = staging_key.strip_prefix("staging/").unwrap();
    let storage = app.attachment.service().storage();

    assert_eq!(app.upload(ticket, original.clone(), None).await, 200);
    let verified_etag = storage.get(staging_key).await.unwrap().expect("staging 객체").etag;
    assert_eq!(app.upload(ticket, jpeg(original.len()), None).await, 200);

    let failure = storage.copy(staging_key, final_key, &verified_etag).await.unwrap_err();

    assert_eq!(failure.status().as_u16(), 409);
    assert!(storage.get(final_key).await.unwrap().is_none());
}

// ---------------------------------------------------------------- 연결 이벤트

/// 완료된 CHAT 첨부 2개를 만들고 연결 이벤트를 버스로 보낸 뒤 LINKED 가 될 때까지 기다린다.
async fn linked_chat_batch(app: &TestApp) -> (Uuid, String, Value) {
    let (uploader, token) = app.member();
    let issued = app.upload_all(&token, "CHAT", &[jpeg(500), jpeg(600)]).await;
    app.bus.publish(&app.link_event(uploader, "CHAT", "room-1:7", &object_keys(&issued))).await.unwrap();
    eventually(vec!["LINKED".to_owned(), "LINKED".to_owned()], || app.statuses(batch_id(&issued))).await;
    (uploader, token, issued)
}

/// 업로더·source 가 맞는 URL 로 이벤트가 오면 비동기로 모두 LINKED 가 되고 source_id 가 저장된다
async fn linked_event_marks_attachments_linked_with_source_id(app: Arc<TestApp>) {
    let (_, _, issued) = linked_chat_batch(&app).await;

    assert_eq!(app.source_ids(batch_id(&issued)).await, [Some("room-1:7".to_owned()), Some("room-1:7".to_owned())]);
}

/// 같은 이벤트를 다시 받아도 결과가 같다
async fn same_linked_event_again_gives_same_result(app: Arc<TestApp>) {
    let (uploader, _, issued) = linked_chat_batch(&app).await;

    app.attachment.service().link(&app.link_event(uploader, "CHAT", "room-1:7", &object_keys(&issued))).await.unwrap();

    assert_eq!(app.statuses(batch_id(&issued)).await, ["LINKED", "LINKED"]);
    assert_eq!(app.source_ids(batch_id(&issued)).await, [Some("room-1:7".to_owned()), Some("room-1:7".to_owned())]);
}

/// 이미 LINKED 인 첨부는 다른 sourceId 로 다시 붙지 않는다
async fn linked_attachment_is_not_relinked_with_other_source_id(app: Arc<TestApp>) {
    let (uploader, _, issued) = linked_chat_batch(&app).await;

    app.attachment.service().link(&app.link_event(uploader, "CHAT", "room-2:1", &object_keys(&issued))).await.unwrap();

    assert_eq!(app.source_ids(batch_id(&issued)).await, [Some("room-1:7".to_owned()), Some("room-1:7".to_owned())]);
}

/// LINKED 뒤에 완료 확인을 다시 해도 같은 URL 을 준다
async fn complete_after_linked_returns_same_urls(app: Arc<TestApp>) {
    let (_, token, issued) = linked_chat_batch(&app).await;

    let again = app.complete(Some(&token), batch_id(&issued)).await;

    assert_eq!(again.status, 200);
    let expected: Vec<String> = object_keys(&issued).iter().map(|key| app.object_url(key)).collect();
    assert_eq!(strings(&again.json()["urls"]), expected);
}

/// 연결 이벤트의 source 가 소문자이면 대문자로 맞춰 찾아 LINKED 가 된다
async fn lowercase_source_in_event_is_matched(app: Arc<TestApp>) {
    let (uploader, token) = app.member();
    let issued = app.upload_all(&token, "FEED", &[jpeg(500)]).await;

    app.bus.publish(&app.link_event(uploader, "feed", "post-1", &object_keys(&issued))).await.unwrap();

    eventually(vec!["LINKED".to_owned()], || app.statuses(batch_id(&issued))).await;
    assert_eq!(app.source_ids(batch_id(&issued)).await, [Some("post-1".to_owned())]);
}

/// 업로드 전 PENDING 첨부와 UPLOADED 첨부를 한 이벤트로 붙이면 UPLOADED 첨부만 LINKED 가 된다.
/// 돌려주는 값: (업로더 토큰, PENDING 배치 발급 응답, 그 바이트)
async fn link_pending_and_uploaded(app: &TestApp) -> (String, Value, Vec<u8>) {
    let (uploader, token) = app.member();
    let pending_bytes = jpeg(700);
    let pending = app.issue(&token, "PROFILE", "IMAGE", &[file("image/jpeg", len(&pending_bytes))]).await.json();
    let uploaded = app.upload_all(&token, "PROFILE", &[jpeg(500)]).await;
    let keys = [object_keys(&pending), object_keys(&uploaded)].concat();

    app.bus.publish(&app.link_event(uploader, "PROFILE", &uploader.to_string(), &keys)).await.unwrap();

    eventually(vec!["LINKED".to_owned()], || app.statuses(batch_id(&uploaded))).await;
    (token, pending, pending_bytes)
}

async fn only_uploaded_attachments_get_linked(app: Arc<TestApp>) {
    let (_, pending, _) = link_pending_and_uploaded(&app).await;

    assert_eq!(app.statuses(batch_id(&pending)).await, ["PENDING"]);
    assert_eq!(app.source_ids(batch_id(&pending)).await, [None]);
}

/// PENDING 이던 첨부는 나중에 올리고 완료 확인하면 최종 key 로 복사된다
async fn pending_attachment_completes_after_link_event(app: Arc<TestApp>) {
    let (token, pending, bytes) = link_pending_and_uploaded(&app).await;
    assert_eq!(app.upload(&pending["uploads"][0], bytes.clone(), None).await, 200);

    let completed = app.complete(Some(&token), batch_id(&pending)).await;

    assert_eq!(completed.status, 200);
    assert_eq!(app.statuses(batch_id(&pending)).await, ["UPLOADED"]);
    assert_eq!(app.download(completed.json()["urls"][0].as_str().unwrap()).await, bytes);
}

/// 연결 이벤트가 맞지 않는 첨부를 가리킬 때 쓰는 완료된 PROFILE 배치.
async fn uploaded_profile_batch(app: &TestApp) -> (Uuid, Value) {
    let (uploader, token) = app.member();
    (uploader, app.upload_all(&token, "PROFILE", &[jpeg(500), jpeg(600)]).await)
}

/// 다른 회원의 것이면 바뀌지 않는다
async fn event_of_other_member_changes_nothing(app: Arc<TestApp>) {
    let (_, issued) = uploaded_profile_batch(&app).await;

    app.attachment
        .service()
        .link(&app.link_event(Uuid::new_v4(), "PROFILE", "member-1", &object_keys(&issued)))
        .await
        .unwrap();

    assert_eq!(app.statuses(batch_id(&issued)).await, ["UPLOADED", "UPLOADED"]);
    assert_eq!(app.source_ids(batch_id(&issued)).await, [None, None]);
}

/// 다른 source 의 것이면 바뀌지 않는다
async fn event_of_other_source_changes_nothing(app: Arc<TestApp>) {
    let (uploader, issued) = uploaded_profile_batch(&app).await;

    app.attachment.service().link(&app.link_event(uploader, "FEED", "post-2", &object_keys(&issued))).await.unwrap();

    assert_eq!(app.statuses(batch_id(&issued)).await, ["UPLOADED", "UPLOADED"]);
}

/// 한 URL 은 staging key 로, 한 URL 은 최종 key 로 오면 최종 key 로 온 첨부만 LINKED 가 된다
async fn staging_url_is_not_linked_but_final_url_is(app: Arc<TestApp>) {
    let (uploader, issued) = uploaded_profile_batch(&app).await;
    let keys = object_keys(&issued);

    let event = app.link_event(uploader, "PROFILE", "member-1", &[format!("staging/{}", keys[0]), keys[1].clone()]);
    app.bus.publish(&event).await.unwrap();

    eventually(vec!["UPLOADED".to_owned(), "LINKED".to_owned()], || app.statuses(batch_id(&issued))).await;
}

// ---------------------------------------------------------------- 255자를 넘는 파일 이름은

async fn stored_name(app: &TestApp, name: &str) -> String {
    let (_, token) = app.member();
    let issued = app.issue(&token, "PROFILE", "IMAGE", &[named("image/jpeg", 10, name)]).await;
    assert_eq!(issued.status, 201, "{}", issued.body);
    app.rows(batch_id(&issued.json())).await.remove(0).file_name
}

async fn file_name_of_255_chars_is_kept(app: Arc<TestApp>) {
    let name = "a".repeat(251) + ".jpg";
    assert_eq!(stored_name(&app, &name).await, name);
}

async fn long_korean_name_keeps_extension(app: Arc<TestApp>) {
    assert_eq!(stored_name(&app, &("가".repeat(300) + ".jpg")).await, "가".repeat(251) + ".jpg");
}

/// 2바이트 문자(이모지)도 1자로 세어 자른다
async fn emoji_counts_as_one_char(app: Arc<TestApp>) {
    let stored = stored_name(&app, &("😀".repeat(300) + ".png")).await;

    assert_eq!(stored.chars().count(), 255);
    assert_eq!(stored, "😀".repeat(251) + ".png");
}

async fn name_without_extension_keeps_first_255(app: Arc<TestApp>) {
    assert_eq!(stored_name(&app, &"あ".repeat(300)).await, "あ".repeat(255));
}

async fn extension_longer_than_255_keeps_first_255(app: Arc<TestApp>) {
    let name = "a.".to_owned() + &"中".repeat(300);
    assert_eq!(stored_name(&app, &name).await, name.chars().take(255).collect::<String>());
}

/// 같은 id 로 같은 긴 이름을 다시 보내면 같은 결과를 준다
async fn same_long_name_again_returns_same_key(app: Arc<TestApp>) {
    let (_, token) = app.member();
    let id = Uuid::new_v4();
    let files = [named("image/jpeg", 10, &("가".repeat(300) + ".jpg"))];

    let first = app.issue_with_id(Some(&token), "PROFILE", "IMAGE", &files, id).await;
    let again = app.issue_with_id(Some(&token), "PROFILE", "IMAGE", &files, id).await;

    assert_eq!(again.status, 201);
    assert_eq!(upload_keys(&again.json()), upload_keys(&first.json()));
}

// ---------------------------------------------------------------- 인증

/// sub 가 UUID 가 아닌 토큰으로는 발급도 완료 확인도 401 이다
async fn non_uuid_subject_is_401(app: Arc<TestApp>) {
    let token = app.supabase.token("not-a-uuid");

    let issued = app.issue_with_id(Some(&token), "PROFILE", "IMAGE", &[file("image/jpeg", 10)], Uuid::new_v4()).await;

    assert_eq!(issued.status, 401);
    assert_eq!(app.complete(Some(&token), &Uuid::new_v4().to_string()).await.status, 401);
}

/// 토큰 없이는 발급도 완료 확인도 401 이다
async fn missing_token_is_401(app: Arc<TestApp>) {
    let issued = app.issue_with_id(None, "PROFILE", "IMAGE", &[file("image/jpeg", 10)], Uuid::new_v4()).await;

    assert_eq!(issued.status, 401);
    assert_eq!(app.complete(None, &Uuid::new_v4().to_string()).await.status, 401);
}
