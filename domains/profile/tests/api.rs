//! profile HTTP·이벤트 통합 테스트. Kotlin `ProfileApiTest` 의 Then 하나가 테스트 하나다.
//!
//! Postgres 컨테이너, 가짜 Supabase, 앱 서버를 한 번 띄우고 모든 테스트가 함께 쓴다. user 이벤트는 버스로 직접 보낸다.
//! 프로필 캐시를 두지 않아 Kotlin 의 캐시 전용 테스트 3개(빈 캐시 채우기, 숨김·보관 뒤 옛 값 채우기)는 옮기지 않았고,
//! 캐시를 확인하던 나머지는 같은 결과가 HTTP 로 보이는지 확인한다.

use std::process::ExitCode;
use std::sync::Arc;

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use langlez_contracts::matching::ProfileSyncRequestedEvent;
use langlez_contracts::profile::{ProfileLanguage, ProfileSavedEvent};
use langlez_contracts::user::{UserRole, UserRoleChangedEvent, UserStatus, UserStatusChangedEvent};
use langlez_profile::{Config, MESSAGES, Profile, SCHEMA};
use langlez_share::auth::Authenticator;
use langlez_share::events::EventBus;
use langlez_share::web::{self, Catalog};
use langlez_test_support::postgres::Postgres;
use langlez_test_support::supabase::Supabase;
use langlez_test_support::{eventually, harness};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::net::TcpListener;
use uuid::Uuid;

const BASE_URL: &str = "https://cdn.langlez.test/";

fn main() -> ExitCode {
    harness::run(
        TestApp::start,
        langlez_test_support::trials![
            // 프로필 생성
            create_saves_profile_languages_and_images_visible,
            create_when_profile_exists_returns_existing_with_200,
            invalid_nickname_country_or_language_tag_is_400,
            under_18_or_missing_birthday_is_400,
            turning_18_today_can_create,
            missing_or_two_represent_images_or_no_crop_is_400,
            too_many_images_duplicate_seq_or_wrong_urls_are_400,
            six_images_with_represent_are_accepted,
            wrong_learning_level_or_native_level_is_400,
            unknown_gender_is_400,
            wrong_native_or_learning_counts_or_duplicates_are_400,
            two_natives_are_saved,
            normal_user_two_learnings_is_400_but_premium_three_is_201,
            introduction_audio_must_be_profile_attachment,
            introduction_of_500_is_saved_and_501_is_400,
            create_without_token_is_401,
            // GET /profiles/me
            mine_without_profile_is_404,
            mine_returns_whole_profile,
            hidden_own_profile_is_visible_to_self,
            // 캐시 대신 DB
            created_profile_is_readable_at_once,
            failed_second_nickname_change_keeps_first_change,
            hidden_profile_disappears_from_detail,
            shown_again_profile_is_readable_again,
            // 닉네임 변경
            nickname_changed_twice_at_once_fails_second_time,
            nickname_changes_again_after_7_days,
            invalid_nickname_does_not_record_change_time,
            same_nickname_changes_other_values_only,
            // 핸들 변경
            invalid_or_taken_handle_is_400_or_409,
            same_handle_does_not_record_change_time,
            handle_changes_again_only_after_30_days,
            // 프로필 수정
            put_changes_country_introduction_voice_and_languages,
            put_without_voice_removes_it,
            put_with_any_invalid_value_changes_nothing,
            put_learning_limits_follow_role,
            put_without_profile_is_404,
            // 이미지 교체
            images_are_replaced_by_last_list,
            same_images_again_are_kept,
            images_change_raises_version,
            invalid_images_keep_previous,
            images_without_profile_is_404,
            // 핸들 사용 가능 확인
            handle_availability_is_true_false_or_400,
            // 프로필 저장 이벤트
            saved_events_hold_all_languages_country_gender_birthday,
            saved_events_are_published,
            hiding_twice_queues_one_hidden_event,
            changing_images_only_queues_no_saved_event,
            sync_request_republishes_existing_profile_only,
            saved_photos_and_voice_queue_attachment_link,
            // 여러 프로필 조회
            list_skips_hidden_and_missing_in_requested_order,
            list_holds_summary_only,
            detail_of_visible_profile_has_ordered_images_and_hidden_is_404,
            listing_over_100_is_400,
            // 음성 소개 길이
            voice_of_30_seconds_is_saved,
            wrong_voice_seconds_are_400,
            put_changes_or_removes_voice_seconds,
            // 닉네임·핸들 다음 변경 가능 시각
            never_changed_has_no_changeable_times,
            changed_nickname_and_handle_show_changeable_times_only_to_self,
            // 프리미엄 롤 이벤트
            premium_event_is_reflected_in_detail_summary_and_mine,
            same_role_event_twice_gives_same_result,
            premium_before_profile_makes_created_profile_premium,
            archived_premium_user_copy_is_deleted,
            // 학습 언어 순서
            learnings_keep_requested_order,
            normal_role_trims_learnings_once_with_saved_event,
            hidden_profile_learnings_are_trimmed_with_hidden_event,
            single_learning_normal_role_queues_no_event,
            // 회원 상태 변경 이벤트
            withdrawn_event_hides_and_archives_profile,
            active_after_withdrawn_shows_again,
            same_withdrawn_event_twice_changes_once,
            withdrawing_again_overwrites_archive,
            archived_event_deletes_profile_but_keeps_archive,
            event_of_user_without_profile_is_ignored,
        ],
    )
}

// ---------------------------------------------------------------- 준비

struct TestApp {
    base_url: String,
    http: reqwest::Client,
    supabase: Supabase,
    pool: PgPool,
    bus: Arc<EventBus>,
    profile: Profile,
    _postgres: Postgres,
}

impl TestApp {
    async fn start() -> Self {
        let (postgres, supabase) = tokio::join!(Postgres::start(), Supabase::start());
        let (postgres, supabase) = (postgres.unwrap(), supabase.unwrap());
        let pool = langlez_share::db::connect(&postgres.url, SCHEMA, 20).await.unwrap();
        let bus = Arc::new(EventBus::new());
        let config = Config { attachment_base_url: BASE_URL.into() };
        let profile = Profile::start(config, pool.clone(), &bus).await.unwrap();
        let app = web::finish(
            profile.router(),
            Arc::new(Catalog::new(&[MESSAGES])),
            Arc::new(Authenticator::new(&supabase.url)),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });
        Self { base_url, http: reqwest::Client::new(), supabase, pool, bus, profile, _postgres: postgres }
    }

    fn token(&self, id: Uuid, role: Option<&str>) -> String {
        let mut claims = self.supabase.claims(id);
        if let Some(role) = role {
            claims["app_metadata"] = json!({ "user_role": role });
        }
        self.supabase.sign(&claims)
    }

    async fn call(
        &self,
        method: &str,
        path: &str,
        id: Option<Uuid>,
        body: Option<&Value>,
        role: Option<&str>,
        language: Option<&str>,
    ) -> Res {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let mut request =
            self.http.request(method, format!("{}{path}", self.base_url)).header("Content-Type", "application/json");
        if let Some(id) = id {
            request = request.bearer_auth(self.token(id, role));
        }
        if let Some(language) = language {
            request = request.header("Accept-Language", language);
        }
        if let Some(body) = body {
            request = request.body(body.to_string());
        }
        let response = request.send().await.unwrap();
        Res { status: response.status().as_u16(), body: response.text().await.unwrap() }
    }

    async fn get(&self, path: &str, viewer: Uuid) -> Res {
        self.call("GET", path, Some(viewer), None, None, None).await
    }

    async fn create_as(&self, id: Uuid, body: &Value, role: Option<&str>, language: Option<&str>) -> Res {
        self.call("POST", "/profiles", Some(id), Some(body), role, language).await
    }

    async fn create(&self, id: Uuid, body: &Value) -> Res {
        self.create_as(id, body, None, None).await
    }

    /// 기본 값으로 만든 새 프로필.
    async fn new_profile(&self) -> Uuid {
        self.new_profile_with(&create_body(), None).await
    }

    async fn new_profile_with(&self, body: &Value, role: Option<&str>) -> Uuid {
        let id = Uuid::new_v4();
        let response = self.create_as(id, body, role, None).await;
        assert_eq!(response.status, 201, "{}", response.body);
        id
    }

    /// 지금 핸들과 `changes` 로 PUT /profiles/me 한다.
    async fn put_as(&self, id: Uuid, changes: Value, role: Option<&str>) -> Res {
        let handle = self.handle_of(id).await.unwrap_or_else(|| "missing.handle".into());
        let mut body = json!({
            "nickname": "닉네임",
            "handle": handle,
            "country": "KR",
            "languages": [native("ko"), learning("en", 1)],
        });
        merge(&mut body, changes);
        self.call("PUT", "/profiles/me", Some(id), Some(&body), role, None).await
    }

    async fn put(&self, id: Uuid, changes: Value) -> Res {
        self.put_as(id, changes, None).await
    }

    async fn update_images(&self, id: Uuid, images: Value) -> Res {
        self.call("PUT", "/profiles/me/images", Some(id), Some(&json!({ "images": images })), None, None).await
    }

    async fn handle_of(&self, id: Uuid) -> Option<String> {
        sqlx::query_scalar("select handle from profiles where id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .unwrap()
    }

    async fn column<T>(&self, id: Uuid, name: &str) -> T
    where
        T: for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send + Unpin,
    {
        sqlx::query_scalar(AssertSqlSafe(format!("select {name} from profiles where id = $1")))
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn exists(&self, id: Uuid) -> bool {
        self.handle_of(id).await.is_some()
    }

    /// (태그, 모국어인지) 태그 순.
    async fn languages_of(&self, id: Uuid) -> Vec<(String, bool)> {
        sqlx::query_as("select tag, native from profile_languages where user_id = $1 order by tag")
            .bind(id)
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn learning_seqs_of(&self, id: Uuid) -> Vec<(String, i32)> {
        sqlx::query_as("select tag, seq from profile_languages where user_id = $1 and not native order by seq")
            .bind(id)
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn images_of(&self, id: Uuid) -> Vec<String> {
        sqlx::query_scalar("select url from profile_images where user_id = $1 order by seq")
            .bind(id)
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    /// (닉네임, 사진 JSON, 언어 JSON).
    async fn archives_of(&self, id: Uuid) -> Vec<(String, String, String)> {
        sqlx::query_as("select nickname, images, languages from profile_archives where user_id = $1")
            .bind(id)
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn outbox_payloads(&self, id: Uuid, topic: &str) -> Vec<String> {
        sqlx::query_scalar("select payload from outboxes where message_key = $1 and topic = $2 order by id")
            .bind(id.to_string())
            .bind(topic)
            .fetch_all(&self.pool)
            .await
            .unwrap()
    }

    async fn saved_events(&self, id: Uuid) -> Vec<ProfileSavedEvent> {
        let payloads = self.outbox_payloads(id, "profile.changed").await;
        payloads.iter().map(|payload| serde_json::from_str(payload).unwrap()).collect()
    }

    async fn status(&self, id: Uuid, status: UserStatus) {
        self.bus.publish(&UserStatusChangedEvent { user_id: id, status }).await.unwrap();
    }

    async fn role(&self, id: Uuid, role: UserRole) {
        self.bus.publish(&UserRoleChangedEvent { user_id: id, role }).await.unwrap();
    }

    async fn hide(&self, id: Uuid) {
        self.profile.service().change_visible(id, false).await.unwrap();
    }

    /// 남의 상세, 요약, 내 상세의 premium.
    async fn premium_of(&self, viewer: Uuid, id: Uuid) -> [bool; 3] {
        [
            self.get(&format!("/profiles/{id}"), viewer).await.json()["premium"].as_bool().unwrap(),
            self.get(&format!("/profiles?ids={id}"), viewer).await.json()["profiles"][0]["premium"].as_bool().unwrap(),
            self.get("/profiles/me", id).await.json()["premium"].as_bool().unwrap(),
        ]
    }
}

struct Res {
    status: u16,
    body: String,
}

impl Res {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|_| panic!("JSON 이 아니다: {} {}", self.status, self.body))
    }

    fn message(&self) -> String {
        self.json()["message"].as_str().unwrap().to_owned()
    }

    fn learning_tags(&self) -> Vec<String> {
        self.json()["learnings"].as_array().unwrap().iter().map(|l| l["tag"].as_str().unwrap().to_owned()).collect()
    }
}

/// `profile/` 최종 key 모양의 첨부 URL. 이름마다 같은 uuid 다(FNV-1a 두 번으로 만든다).
fn profile_url(name: &str, extension: &str) -> String {
    let fnv = |seed: u64| name.bytes().fold(seed, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3));
    let uuid = Uuid::from_u64_pair(fnv(0xcbf2_9ce4_8422_2325), fnv(0x8422_2325_cbf2_9ce4));
    format!("{BASE_URL}profile/2026-11-22/{uuid}.{extension}")
}

fn main_image() -> String {
    profile_url("main", "jpg")
}

fn represent(url: &str, seq: i32) -> Value {
    json!({ "seq": seq, "url": url, "isRepresent": true, "cropX": 0.25, "cropY": 0.5, "cropSize": 0.75 })
}

fn extra(seq: i32) -> Value {
    json!({ "seq": seq, "url": profile_url(&seq.to_string(), "jpg") })
}

fn native(tag: &str) -> Value {
    json!({ "tag": tag, "native": true })
}

fn learning(tag: &str, level: i64) -> Value {
    json!({ "tag": tag, "native": false, "level": level })
}

fn create_body() -> Value {
    json!({
        "nickname": "닉네임",
        "gender": "MALE",
        "country": "KR",
        "birthday": "2000-01-01",
        "images": [represent(&main_image(), 0)],
        "languages": [native("ko"), learning("en", 1)],
    })
}

/// `changes` 의 키를 `body` 에 덮어쓴다. 값이 null 이면 키를 지운다.
fn merge(body: &mut Value, changes: Value) {
    let body = body.as_object_mut().unwrap();
    for (key, value) in changes.as_object().unwrap() {
        if value.is_null() {
            body.remove(key);
        } else {
            body.insert(key.clone(), value.clone());
        }
    }
}

fn with(changes: Value) -> Value {
    let mut body = create_body();
    merge(&mut body, changes);
    body
}

fn strings(value: &Value) -> Vec<String> {
    value.as_array().unwrap().iter().map(|v| v.as_str().unwrap().to_owned()).collect()
}

fn languages(pairs: &[(&str, bool)]) -> Vec<(String, bool)> {
    pairs.iter().map(|(tag, native)| ((*tag).to_owned(), *native)).collect()
}

fn today() -> NaiveDate {
    Utc::now().date_naive()
}

fn saved_language(tag: &str, native: bool, level: Option<i64>) -> ProfileLanguage {
    ProfileLanguage { language: tag.into(), native, level }
}

// ---------------------------------------------------------------- 프로필 생성

/// POST /profiles 를 올바른 값으로 호출하면 201 이고 프로필·언어·이미지가 한 번에 저장되며 보이는 상태다
async fn create_saves_profile_languages_and_images_visible(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let response = app.create(id, &with(json!({ "images": [represent(&main_image(), 0), extra(1)] }))).await;

    assert_eq!(response.status, 201);
    let body = response.json();
    let handle = body["handle"].as_str().unwrap();
    assert!(handle.len() == 20 && handle.chars().all(|c| c.is_ascii_alphanumeric() || "._".contains(c)), "{handle}");
    assert_eq!(body["nickname"], "닉네임");
    assert!(body.get("birthday").is_none() && body.get("gender").is_none());
    assert_eq!(body["natives"], json!(["ko"]));
    assert_eq!(body["learnings"], json!([{ "tag": "en", "level": 1 }]));
    assert_eq!(body["represent"]["url"], main_image());
    assert_eq!(body["represent"]["cropSize"], 0.75);
    assert_eq!(body["images"], json!([profile_url("1", "jpg")]));
    assert_eq!(app.languages_of(id).await, languages(&[("en", false), ("ko", true)]));
    assert_eq!(app.images_of(id).await, [main_image(), profile_url("1", "jpg")]);
    assert!(app.column::<bool>(id, "visible").await);
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "nickname_changed_at").await, None);
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "handle_changed_at").await, None);
}

/// 이미 프로필이 있으면 200 이고 기존 상세를 그대로 돌려준다
async fn create_when_profile_exists_returns_existing_with_200(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let response = app.create(id, &with(json!({ "nickname": "다른닉네임" }))).await;

    assert_eq!(response.status, 200);
    assert_eq!(response.json()["nickname"], "닉네임");
    assert_eq!(app.column::<String>(id, "nickname").await, "닉네임");
}

/// 닉네임, 국가, 언어 태그가 잘못되면 모두 400 이고 아무것도 만들어지지 않는다
async fn invalid_nickname_country_or_language_tag_is_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let responses = [
        app.create(id, &with(json!({ "nickname": " " }))).await,
        app.create(id, &with(json!({ "nickname": "x".repeat(21) }))).await,
        app.create(id, &with(json!({ "country": "XX" }))).await,
        app.create_as(id, &with(json!({ "languages": [native("korean"), learning("en", 1)] })), None, Some("ko")).await,
    ];

    assert_eq!(responses.iter().map(|r| r.status).collect::<Vec<_>>(), [400; 4]);
    assert_eq!(responses[3].message(), "올바르지 않은 언어입니다.");
    assert!(!app.exists(id).await);
    assert!(app.languages_of(id).await.is_empty());
    assert!(app.images_of(id).await.is_empty());
}

/// 만 18세가 안 됐거나 생년월일이 없으면 400 이고 프로필이 만들어지지 않는다
async fn under_18_or_missing_birthday_is_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let almost = today().checked_sub_months(chrono::Months::new(18 * 12)).unwrap() + TimeDelta::days(1);

    let young = app.create_as(id, &with(json!({ "birthday": almost.to_string() })), None, Some("ko")).await;
    let missing = app.create(id, &with(json!({ "birthday": null }))).await;

    assert_eq!([young.status, missing.status], [400, 400]);
    assert_eq!(young.message(), "만 18세 이상만 프로필을 만들 수 있습니다.");
    assert!(!app.exists(id).await);
}

/// 오늘 만 18세가 되면 만들어지고 생년월일이 저장된다
async fn turning_18_today_can_create(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let birthday = today().checked_sub_months(chrono::Months::new(18 * 12)).unwrap();

    let response = app.create(id, &with(json!({ "birthday": birthday.to_string() }))).await;

    assert_eq!(response.status, 201);
    assert_eq!(app.column::<NaiveDate>(id, "birthday").await, birthday);
}

/// 대표 이미지가 없거나 둘이거나 자르기 정보가 없으면 400 이고 아무것도 만들어지지 않는다
async fn missing_or_two_represent_images_or_no_crop_is_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let no_crop = json!({ "seq": 0, "url": main_image(), "isRepresent": true });

    let responses = [
        app.create_as(id, &with(json!({ "images": [] })), None, Some("ko")).await,
        app.create(id, &with(json!({ "images": [extra(1)] }))).await,
        app.create(id, &with(json!({ "images": [represent(&main_image(), 0), represent(&main_image(), 1)] }))).await,
        app.create_as(id, &with(json!({ "images": [no_crop] })), None, Some("ko")).await,
    ];

    assert_eq!(responses.iter().map(|r| r.status).collect::<Vec<_>>(), [400; 4]);
    assert_eq!(responses[0].message(), "대표 이미지를 1장 지정해 주세요.");
    assert_eq!(responses[3].message(), "대표 이미지의 자르기 정보가 올바르지 않습니다.");
    assert!(!app.exists(id).await);
}

/// 이미지가 대표 포함 6장을 넘거나, seq 가 겹치거나, 첨부파일 주소가 아니거나 검증 전·다른 용도의 첨부파일이면
/// 400 이고 아무것도 만들어지지 않는다
async fn too_many_images_duplicate_seq_or_wrong_urls_are_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let seven: Vec<Value> = std::iter::once(represent(&main_image(), 0)).chain((1..=6).map(extra)).collect();
    let only = |url: String| with(json!({ "images": [represent(&url, 0)] }));

    let responses = [
        app.create_as(id, &with(json!({ "images": seven })), None, Some("ko")).await,
        app.create(id, &with(json!({ "images": [represent(&main_image(), 0), extra(0)] }))).await,
        app.create(id, &only("https://evil.test/a.jpg".into())).await,
        app.create(id, &only(format!("{BASE_URL}staging/profile/a.jpg"))).await,
        app.create(id, &only(format!("{BASE_URL}chat/a.jpg"))).await,
        app.create(id, &only(format!("{BASE_URL}profile/../staging/a.jpg"))).await,
        app.create(id, &only(profile_url("voice", "m4a"))).await,
        app.create(id, &only(format!("{}?x=1", main_image()))).await,
    ];

    assert_eq!(responses.iter().map(|r| r.status).collect::<Vec<_>>(), [400; 8]);
    assert_eq!(responses[0].message(), "이미지는 6장까지 등록할 수 있습니다.");
    assert!(!app.exists(id).await);
}

/// 이미지를 대표 포함 6장 넣으면 만들어진다
async fn six_images_with_represent_are_accepted(app: Arc<TestApp>) {
    let six: Vec<Value> = std::iter::once(represent(&main_image(), 0)).chain((1..=5).map(extra)).collect();

    assert_eq!(app.create(Uuid::new_v4(), &with(json!({ "images": six }))).await.status, 201);
}

/// 학습 수준이 1~4 밖이거나 없거나, 모국어에 수준을 넣으면 400 이고 아무것도 만들어지지 않는다
async fn wrong_learning_level_or_native_level_is_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let langs = |languages: Value| with(json!({ "languages": languages }));

    let responses = [
        app.create_as(id, &langs(json!([native("ko"), learning("en", 5)])), None, Some("ko")).await,
        app.create(id, &langs(json!([native("ko"), learning("en", 0)]))).await,
        app.create(id, &langs(json!([native("ko"), { "tag": "en", "native": false }]))).await,
        app.create(id, &langs(json!([{ "tag": "ko", "native": true, "level": 1 }, learning("en", 1)]))).await,
    ];

    assert_eq!(responses.iter().map(|r| r.status).collect::<Vec<_>>(), [400; 4]);
    assert_eq!(responses[0].message(), "학습 수준이 올바르지 않습니다.");
    assert!(!app.exists(id).await);
}

/// 성별이 MALE·FEMALE 이 아니면 400 이다
async fn unknown_gender_is_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let response = app.create(id, &with(json!({ "nickname": "n", "gender": "SECRET" }))).await;

    assert_eq!(response.status, 400);
    assert!(!app.exists(id).await);
}

/// 모국어가 없거나 셋이거나, 학습 언어가 없거나, 같은 언어를 두 번 넣으면 400 이고 아무것도 만들어지지 않는다
async fn wrong_native_or_learning_counts_or_duplicates_are_400(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let langs = |languages: Value| with(json!({ "languages": languages }));

    let responses = [
        app.create_as(id, &langs(json!([learning("en", 1)])), None, Some("ko")).await,
        app.create(id, &langs(json!([native("ko"), native("ja"), native("fr"), learning("en", 1)]))).await,
        app.create_as(id, &langs(json!([native("ko")])), None, Some("ko")).await,
        app.create(id, &langs(json!([native("ko"), learning("ko", 1)]))).await,
    ];

    assert_eq!(responses.iter().map(|r| r.status).collect::<Vec<_>>(), [400; 4]);
    assert_eq!(responses[0].message(), "모국어를 1개 이상 선택해 주세요.");
    assert_eq!(responses[2].message(), "학습 언어를 1개 이상 선택해 주세요.");
    assert!(!app.exists(id).await);
}

/// 모국어를 둘 넣으면 둘 다 모국어로 저장된다
async fn two_natives_are_saved(app: Arc<TestApp>) {
    let body = with(json!({ "languages": [native("ko"), native("ja"), learning("en", 1)] }));

    let response = app.create(Uuid::new_v4(), &body).await;

    assert_eq!(response.status, 201);
    assert_eq!(response.json()["natives"], json!(["ja", "ko"]));
}

/// 일반 회원이 학습 언어를 둘, 프리미엄 회원이 셋을 넣으면 일반은 400, 프리미엄은 201 이다
async fn normal_user_two_learnings_is_400_but_premium_three_is_201(app: Arc<TestApp>) {
    let two = with(json!({ "languages": [native("ko"), learning("en", 1), learning("ja", 1)] }));
    let three = with(json!({ "languages": [native("ko"), learning("en", 1), learning("ja", 1), learning("fr", 1)] }));

    let normal = app.create(Uuid::new_v4(), &two).await;
    let premium = app.create_as(Uuid::new_v4(), &three, Some("PREMIUM"), None).await;

    assert_eq!(normal.status, 400);
    assert_eq!(normal.message(), "You can add up to 1 learning languages.");
    assert_eq!(premium.status, 201);
}

/// 자기소개 음성이 첨부파일 주소면 저장되고 아니면 400 이다
async fn introduction_audio_must_be_profile_attachment(app: Arc<TestApp>) {
    let (valid, invalid) = (Uuid::new_v4(), Uuid::new_v4());
    let voice = |url: &str| with(json!({ "introductionAudioUrl": url, "introductionAudioSeconds": 12 }));

    let saved = app.create(valid, &voice(&profile_url("intro", "m4a"))).await;
    let rejected = app.create_as(invalid, &voice("https://evil.test/intro.m4a"), None, Some("ko")).await;

    assert_eq!(saved.json()["introductionAudioUrl"], profile_url("intro", "m4a"));
    assert_eq!(rejected.status, 400);
    assert_eq!(rejected.message(), "올바르지 않은 음성 주소입니다.");
    assert!(!app.exists(invalid).await);
}

/// 자기소개가 500자면 저장되고 501자면 400 이고 만들어지지 않는다
async fn introduction_of_500_is_saved_and_501_is_400(app: Arc<TestApp>) {
    let (valid, invalid) = (Uuid::new_v4(), Uuid::new_v4());

    let saved = app.create(valid, &with(json!({ "introduction": "x".repeat(500) }))).await;
    let rejected = app.create_as(invalid, &with(json!({ "introduction": "x".repeat(501) })), None, Some("ko")).await;

    assert_eq!(saved.status, 201);
    assert_eq!(app.column::<Option<String>>(valid, "introduction").await, Some("x".repeat(500)));
    assert_eq!(rejected.status, 400);
    assert_eq!(rejected.message(), "자기소개는 500자 이하로 입력해 주세요.");
    assert!(!app.exists(invalid).await);
}

/// 토큰 없이 호출하면 401 이다
async fn create_without_token_is_401(app: Arc<TestApp>) {
    assert_eq!(app.call("POST", "/profiles", None, Some(&json!({})), None, None).await.status, 401);
}

// ---------------------------------------------------------------- GET /profiles/me

/// 프로필이 없으면 404 라서 앱이 온보딩으로 보낸다
async fn mine_without_profile_is_404(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    assert_eq!(app.get("/profiles/me", id).await.status, 404);
}

/// 프로필이 있으면 자기 프로필 전체를 돌려준다
async fn mine_returns_whole_profile(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let response = app.get("/profiles/me", id).await;

    assert_eq!(response.status, 200);
    assert_eq!(response.json()["id"], id.to_string());
    assert_eq!(response.json()["represent"]["url"], main_image());
}

/// 숨겨진 자기 프로필이면 본인에게는 보인다
async fn hidden_own_profile_is_visible_to_self(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.hide(id).await;

    assert_eq!(app.get("/profiles/me", id).await.status, 200);
}

// ---------------------------------------------------------------- 캐시 대신 DB

/// (Kotlin: 만들면 커밋 뒤 캐시에 들어간다) 만들면 바로 남의 상세로 보인다
async fn created_profile_is_readable_at_once(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.json()["nickname"], "닉네임");
}

/// (Kotlin: 캐시에는 성공한 값만 남는다) 닉네임을 바꾸고 바로 다시 바꾸다 실패하면 성공한 값이 보인다
async fn failed_second_nickname_change_keeps_first_change(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.put(id, json!({ "nickname": "첫변경" })).await;

    app.put(id, json!({ "nickname": "두번째" })).await;

    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.json()["nickname"], "첫변경");
}

/// (Kotlin: 숨겨지면 캐시에서 지워진다) 숨겨지면 남의 상세에서 404 다
async fn hidden_profile_disappears_from_detail(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.status, 200);

    app.hide(id).await;

    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.status, 404);
}

/// (Kotlin: 다시 보이게 하면 캐시에 다시 들어간다) 다시 보이게 하면 남의 상세로 다시 보인다
async fn shown_again_profile_is_readable_again(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.hide(id).await;

    app.profile.service().change_visible(id, true).await.unwrap();

    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.json()["id"], id.to_string());
}

// ---------------------------------------------------------------- 닉네임 변경

/// 바꾸고 바로 다시 바꾸면 처음은 200, 두 번째는 400 이고 내 프로필에 바뀐 닉네임이 보인다
async fn nickname_changed_twice_at_once_fails_second_time(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let first = app.put(id, json!({ "nickname": "첫변경" })).await;
    let second = app.put(id, json!({ "nickname": "두번째" })).await;

    assert_eq!([first.status, second.status], [200, 400]);
    assert_eq!(app.column::<String>(id, "nickname").await, "첫변경");
    assert_eq!(app.get("/profiles/me", id).await.json()["nickname"], "첫변경");
}

/// 마지막 변경이 7일 전이면 다시 바뀐다
async fn nickname_changes_again_after_7_days(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.put(id, json!({ "nickname": "첫변경" })).await;
    sqlx::query("update profiles set nickname_changed_at = $1 where id = $2")
        .bind(Utc::now() - TimeDelta::days(7) - TimeDelta::minutes(1))
        .bind(id)
        .execute(&app.pool)
        .await
        .unwrap();

    app.put(id, json!({ "nickname": "일주일뒤" })).await;

    assert_eq!(app.column::<String>(id, "nickname").await, "일주일뒤");
}

/// 잘못된 닉네임으로 바꾸면 400 이고 변경 시각이 기록되지 않는다
async fn invalid_nickname_does_not_record_change_time(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    assert_eq!(app.put(id, json!({ "nickname": "  " })).await.status, 400);
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "nickname_changed_at").await, None);
}

/// 지금과 같은 닉네임을 보내면 다른 값만 바뀌고 닉네임 변경 시각은 기록되지 않는다
async fn same_nickname_changes_other_values_only(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let response = app.put(id, json!({ "country": "JP" })).await;

    assert_eq!(response.status, 200);
    assert_eq!(app.column::<String>(id, "country").await, "JP");
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "nickname_changed_at").await, None);
}

// ---------------------------------------------------------------- 핸들 변경

/// 형식이 틀리거나 이미 쓰는 핸들이면 400, 409 이고 변경 시각이 기록되지 않는다
async fn invalid_or_taken_handle_is_400_or_409(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let taken = format!("taken.{}", &Uuid::new_v4().to_string()[..8]);
    assert_eq!(app.put(app.new_profile().await, json!({ "handle": taken })).await.status, 200);

    let statuses =
        [app.put(id, json!({ "handle": "a b" })).await.status, app.put(id, json!({ "handle": taken })).await.status];

    assert_eq!(statuses, [400, 409]);
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "handle_changed_at").await, None);
}

/// 지금과 같은 핸들을 보내면 200 이고 변경 시각이 기록되지 않는다
async fn same_handle_does_not_record_change_time(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    assert_eq!(app.put(id, json!({})).await.status, 200);
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "handle_changed_at").await, None);
}

/// 바꾸고 바로 다시 바꾸면 400 이고 30일 뒤에는 바뀐다
async fn handle_changes_again_only_after_30_days(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let short = &id.to_string()[..8];
    let later = format!("later.{short}");
    app.put(id, json!({ "handle": format!("first.{short}") })).await;

    let second = app.put(id, json!({ "handle": format!("second.{short}") })).await.status;
    sqlx::query("update profiles set handle_changed_at = $1 where id = $2")
        .bind(Utc::now() - TimeDelta::days(30) - TimeDelta::minutes(1))
        .bind(id)
        .execute(&app.pool)
        .await
        .unwrap();
    app.put(id, json!({ "handle": later })).await;

    assert_eq!(second, 400);
    assert_eq!(app.handle_of(id).await, Some(later));
}

// ---------------------------------------------------------------- 프로필 수정 (PUT /profiles/me)

/// 국적, 자기소개, 목소리 소개, 언어를 한 번에 바꾸면 모두 바뀐다
async fn put_changes_country_introduction_voice_and_languages(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let response = app
        .put(
            id,
            json!({
                "languages": [native("ko"), learning("ja", 3)],
                "country": "JP",
                "introduction": "x".repeat(500),
                "introductionAudioUrl": profile_url("intro", "m4a"),
                "introductionAudioSeconds": 12,
            }),
        )
        .await;

    assert_eq!(response.status, 200);
    assert_eq!(response.json()["country"], "JP");
    assert_eq!(response.json()["learnings"], json!([{ "tag": "ja", "level": 3 }]));
    assert_eq!(app.column::<Option<String>>(id, "introduction").await.unwrap().len(), 500);
    assert_eq!(app.column::<Option<String>>(id, "introduction_audio_url").await, Some(profile_url("intro", "m4a")));
    assert_eq!(app.languages_of(id).await, languages(&[("ja", false), ("ko", true)]));
}

/// 목소리 소개를 빼고 다시 보내면 지워진다
async fn put_without_voice_removes_it(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.put(id, json!({ "introductionAudioUrl": profile_url("intro", "m4a"), "introductionAudioSeconds": 12 })).await;

    app.put(id, json!({})).await;

    assert_eq!(app.column::<Option<String>>(id, "introduction_audio_url").await, None);
}

/// 국적, 자기소개, 목소리 소개, 언어 중 하나라도 잘못되면 모두 400 이고 아무것도 바뀌지 않는다
async fn put_with_any_invalid_value_changes_nothing(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let voice = |url: String| json!({ "introductionAudioUrl": url, "introductionAudioSeconds": 12 });

    let statuses = [
        app.put(id, json!({ "country": "kr" })).await.status,
        app.put(id, json!({ "introduction": "x".repeat(501) })).await.status,
        app.put(id, voice(format!("{BASE_URL}chat/a.m4a"))).await.status,
        app.put(id, voice(profile_url("photo", "jpg"))).await.status,
        app.put(id, json!({ "languages": [learning("en", 1)] })).await.status,
        app.put(id, json!({ "languages": [native("ko")] })).await.status,
    ];

    assert_eq!(statuses, [400; 6]);
    assert_eq!(app.column::<String>(id, "country").await, "KR");
    assert_eq!(app.column::<Option<String>>(id, "introduction").await, None);
    assert_eq!(app.languages_of(id).await, languages(&[("en", false), ("ko", true)]));
}

/// 일반 회원이 학습 언어를 둘 넣거나, 프리미엄 회원이 넷을 넣으면 둘 다 400 이고 프리미엄은 셋까지 된다
async fn put_learning_limits_follow_role(app: Arc<TestApp>) {
    let (normal, premium) = (app.new_profile().await, app.new_profile().await);
    let four = json!([native("ko"), learning("en", 1), learning("ja", 1), learning("fr", 1), learning("de", 1)]);

    let statuses = [
        app.put(normal, json!({ "languages": [native("ko"), learning("en", 1), learning("ja", 1)] })).await.status,
        app.put_as(premium, json!({ "languages": four }), Some("PREMIUM")).await.status,
    ];
    let three = app
        .put_as(
            premium,
            json!({ "languages": [native("ko"), learning("en", 1), learning("ja", 1), learning("fr", 1)] }),
            Some("PREMIUM"),
        )
        .await;

    assert_eq!(statuses, [400, 400]);
    assert_eq!(app.languages_of(normal).await, languages(&[("en", false), ("ko", true)]));
    assert_eq!(three.status, 200);
    assert_eq!(app.languages_of(premium).await.len(), 4);
}

/// 프로필이 없으면 404 이다
async fn put_without_profile_is_404(app: Arc<TestApp>) {
    assert_eq!(app.put(Uuid::new_v4(), json!({})).await.status, 404);
}

// ---------------------------------------------------------------- 이미지 교체

/// 다른 목록으로 바꾸면 마지막 목록만 남는다
async fn images_are_replaced_by_last_list(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let replaced = app.update_images(id, json!([extra(0), represent(&profile_url("new", "jpg"), 1), extra(2)])).await;

    assert_eq!(replaced.status, 200);
    assert_eq!(replaced.json()["represent"]["url"], profile_url("new", "jpg"));
    assert_eq!(strings(&replaced.json()["images"]), [profile_url("0", "jpg"), profile_url("2", "jpg")]);
    assert_eq!(app.images_of(id).await, [profile_url("0", "jpg"), profile_url("new", "jpg"), profile_url("2", "jpg")]);
}

/// 같은 목록으로 다시 바꾸면 그대로 저장된다
async fn same_images_again_are_kept(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let images = json!([represent(&main_image(), 0)]);

    let statuses = [app.update_images(id, images.clone()).await.status, app.update_images(id, images).await.status];

    assert_eq!(statuses, [200, 200]);
    assert_eq!(app.images_of(id).await, [main_image()]);
}

/// 사진만 바꾸면 프로필 version 이 올라간다
async fn images_change_raises_version(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let before = app.column::<i64>(id, "version").await;

    app.update_images(id, json!([represent(&profile_url("other", "jpg"), 0)])).await;

    assert!(app.column::<i64>(id, "version").await > before);
}

/// 대표 이미지가 없거나 첨부파일 주소가 아닌 것이 섞이면 400 이고 이미지가 그대로다
async fn invalid_images_keep_previous(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let statuses = [
        app.update_images(id, json!([extra(1)])).await.status,
        app.update_images(id, json!([represent(&main_image(), 0), { "seq": 1, "url": "ftp://x/b.jpg" }])).await.status,
    ];

    assert_eq!(statuses, [400, 400]);
    assert_eq!(app.images_of(id).await, [main_image()]);
}

/// 프로필이 없으면 404 이다
async fn images_without_profile_is_404(app: Arc<TestApp>) {
    assert_eq!(app.update_images(Uuid::new_v4(), json!([represent(&main_image(), 0)])).await.status, 404);
}

// ---------------------------------------------------------------- 핸들 사용 가능 확인

/// 쓰지 않는 핸들, 쓰는 핸들, 형식이 틀린 핸들을 확인하면 true, false, 400 이다
async fn handle_availability_is_true_false_or_400(app: Arc<TestApp>) {
    let taken = app.handle_of(app.new_profile().await).await.unwrap();
    let viewer = Uuid::new_v4();

    let free = app.get(&format!("/profiles/handles/free.{}", &Uuid::new_v4().to_string()[..8]), viewer).await;
    let used = app.get(&format!("/profiles/handles/{taken}"), viewer).await;
    let invalid = app.get("/profiles/handles/a!", viewer).await;

    assert_eq!(free.json()["available"], true);
    assert_eq!(used.json()["available"], false);
    assert_eq!(invalid.status, 400);
}

// ---------------------------------------------------------------- 프로필 저장 이벤트

/// 프로필을 만들고 언어와 국적을 바꾸면 바뀔 때마다 언어 전체와 국적, 성별, 생년월일이 담긴 이벤트가 쌓인다
async fn saved_events_hold_all_languages_country_gender_birthday(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let two_natives = json!([native("ko"), native("ja"), learning("en", 1)]);
    app.put(id, json!({ "languages": two_natives })).await;
    app.put(id, json!({ "languages": two_natives, "country": "JP" })).await;

    let event = |languages: Vec<ProfileLanguage>, country: &str| ProfileSavedEvent {
        user_id: id,
        visible: true,
        languages,
        country: Some(country.into()),
        gender: Some("MALE".into()),
        birthday: Some("2000-01-01".parse().unwrap()),
    };
    let first = vec![saved_language("en", false, Some(1)), saved_language("ko", true, None)];
    let second =
        vec![saved_language("en", false, Some(1)), saved_language("ja", true, None), saved_language("ko", true, None)];
    assert_eq!(app.saved_events(id).await, [event(first, "KR"), event(second.clone(), "KR"), event(second, "JP")]);
}

/// 저장 이벤트는 전달되고 발행 시각이 기록된다
async fn saved_events_are_published(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.put(id, json!({ "country": "JP" })).await;

    eventually(0, || async {
        sqlx::query_scalar::<_, i64>("select count(*) from outboxes where message_key = $1 and published_at is null")
            .bind(id.to_string())
            .fetch_one(&app.pool)
            .await
            .unwrap()
    })
    .await;
}

/// 숨겨지면 숨김 이벤트가 한 번만 쌓인다
async fn hiding_twice_queues_one_hidden_event(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    app.hide(id).await;
    app.hide(id).await;

    assert_eq!(app.saved_events(id).await.iter().map(|e| e.visible).collect::<Vec<_>>(), [true, false]);
}

/// 이미지만 바꾸면 저장 이벤트가 더 쌓이지 않는다
async fn changing_images_only_queues_no_saved_event(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    app.update_images(id, json!([represent(&main_image(), 0), extra(1)])).await;

    assert_eq!(app.saved_events(id).await.len(), 1);
}

/// 매칭이 프로필 재발행을 요청하면 프로필이 있으면 지금 정보로 이벤트를 다시 쌓고, 없으면 아무것도 하지 않는다
async fn sync_request_republishes_existing_profile_only(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let missing = Uuid::new_v4();

    for user_id in [id, missing] {
        app.bus.publish(&ProfileSyncRequestedEvent { user_id }).await.unwrap();
    }

    let events = app.saved_events(id).await;
    assert_eq!(events.len(), 2);
    assert_eq!(events[1], events[0]);
    assert!(app.saved_events(missing).await.is_empty());
}

/// (추가) 사진·음성 URL 을 저장하면 attachment 연결 이벤트가 쌓인다
async fn saved_photos_and_voice_queue_attachment_link(app: Arc<TestApp>) {
    let voice = json!({ "introductionAudioUrl": profile_url("intro", "m4a"), "introductionAudioSeconds": 12 });
    let id = app.new_profile_with(&with(voice), None).await;
    app.update_images(id, json!([represent(&profile_url("new", "jpg"), 0)])).await;
    app.put(id, json!({ "country": "JP" })).await;

    let events: Vec<Value> =
        app.outbox_payloads(id, "attachment.linked").await.iter().map(|p| serde_json::from_str(p).unwrap()).collect();

    let link =
        |urls: Vec<String>| json!({ "uploaderId": id, "source": "PROFILE", "sourceId": id.to_string(), "urls": urls });
    assert_eq!(events, [link(vec![main_image(), profile_url("intro", "m4a")]), link(vec![profile_url("new", "jpg")])]);
}

// ---------------------------------------------------------------- 여러 프로필 조회

/// 캐시에 있던 숨긴 프로필은 빠지고 보이는 프로필만 요청한 순서대로 나온다
async fn list_skips_hidden_and_missing_in_requested_order(app: Arc<TestApp>) {
    let viewer = Uuid::new_v4();
    let (first, second, hidden) = (app.new_profile().await, app.new_profile().await, app.new_profile().await);
    app.get(&format!("/profiles?ids={hidden}"), viewer).await;
    app.hide(hidden).await;

    let response =
        app.get(&format!("/profiles?ids={second},{hidden},{},{first},{second}", Uuid::new_v4()), viewer).await;

    assert_eq!(response.status, 200);
    let ids: Vec<String> =
        response.json()["profiles"].as_array().unwrap().iter().map(|p| p["id"].as_str().unwrap().to_owned()).collect();
    assert_eq!(ids, [second.to_string(), first.to_string()]);
    assert_eq!(response.json()["profiles"][0]["represent"]["url"], main_image());
}

/// 목록에는 요약만 담는다
async fn list_holds_summary_only(app: Arc<TestApp>) {
    let first = app.new_profile().await;

    let summary = app.get(&format!("/profiles?ids={first}"), Uuid::new_v4()).await.json()["profiles"][0].clone();

    let mut keys: Vec<&str> = summary.as_object().unwrap().keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, ["country", "handle", "id", "learnings", "natives", "nickname", "premium", "represent"]);
}

/// 보이는 프로필은 이미지를 순서대로 담은 상세가, 숨긴 프로필과 없는 id 는 404 다
async fn detail_of_visible_profile_has_ordered_images_and_hidden_is_404(app: Arc<TestApp>) {
    let viewer = Uuid::new_v4();
    let shown = app.new_profile().await;
    app.update_images(shown, json!([represent(&main_image(), 0), extra(2), extra(1)])).await;
    let hidden = app.new_profile().await;
    app.hide(hidden).await;

    let detail = app.get(&format!("/profiles/{shown}"), viewer).await;

    assert_eq!(detail.status, 200);
    assert_eq!(strings(&detail.json()["images"]), [profile_url("1", "jpg"), profile_url("2", "jpg")]);
    assert_eq!(app.get(&format!("/profiles/{hidden}"), viewer).await.status, 404);
    assert_eq!(app.get(&format!("/profiles/{}", Uuid::new_v4()), viewer).await.status, 404);
}

/// 100개를 넘게 조회하면 400 이다
async fn listing_over_100_is_400(app: Arc<TestApp>) {
    let ids: Vec<String> = (0..101).map(|_| Uuid::new_v4().to_string()).collect();

    let response = app
        .call("GET", &format!("/profiles?ids={}", ids.join(",")), Some(Uuid::new_v4()), None, None, Some("ko"))
        .await;

    assert_eq!(response.status, 400);
    assert_eq!(response.message(), "한 번에 프로필을 100개까지 조회할 수 있습니다.");
}

// ---------------------------------------------------------------- 음성 소개 길이

/// 음성과 함께 30초를 보내면 저장되고 상세에 길이가 담긴다
async fn voice_of_30_seconds_is_saved(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let response = app
        .create(
            id,
            &with(json!({ "introductionAudioUrl": profile_url("intro", "m4a"), "introductionAudioSeconds": 30 })),
        )
        .await;

    assert_eq!(response.status, 201);
    assert_eq!(response.json()["introductionAudioSeconds"], 30);
    assert_eq!(app.column::<Option<i32>>(id, "introduction_audio_seconds").await, Some(30));
    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.json()["introductionAudioSeconds"], 30);
}

/// 31초, 0초, 길이 없는 음성, 음성 없는 길이를 보내면 모두 400 이고 만들어지지 않는다
async fn wrong_voice_seconds_are_400(app: Arc<TestApp>) {
    let ids: Vec<Uuid> = (0..4).map(|_| Uuid::new_v4()).collect();
    let audio = profile_url("intro", "m4a");

    let responses = [
        app.create_as(
            ids[0],
            &with(json!({ "introductionAudioUrl": audio, "introductionAudioSeconds": 31 })),
            None,
            Some("ko"),
        )
        .await,
        app.create(ids[1], &with(json!({ "introductionAudioUrl": audio, "introductionAudioSeconds": 0 }))).await,
        app.create(ids[2], &with(json!({ "introductionAudioUrl": audio }))).await,
        app.create(ids[3], &with(json!({ "introductionAudioSeconds": 10 }))).await,
    ];

    assert_eq!(responses.iter().map(|r| r.status).collect::<Vec<_>>(), [400; 4]);
    assert_eq!(responses[0].message(), "음성 소개는 1초에서 30초 사이여야 합니다.");
    for id in ids {
        assert!(!app.exists(id).await);
    }
}

/// 수정에서 길이를 바꾸면 바뀌고, 음성을 빼면 길이도 지워진다
async fn put_changes_or_removes_voice_seconds(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let changed = app
        .put(id, json!({ "introductionAudioUrl": profile_url("intro", "m4a"), "introductionAudioSeconds": 7 }))
        .await;
    let removed = app.put(id, json!({})).await;

    assert_eq!(changed.json()["introductionAudioSeconds"], 7);
    assert_eq!(removed.status, 200);
    assert!(removed.json().get("introductionAudioSeconds").is_none());
    assert_eq!(app.column::<Option<i32>>(id, "introduction_audio_seconds").await, None);
}

// ---------------------------------------------------------------- 닉네임·핸들 다음 변경 가능 시각

/// 바꾼 적이 없으면 두 시각 모두 없다
async fn never_changed_has_no_changeable_times(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let mine = app.get("/profiles/me", id).await.json();

    assert!(mine.get("nicknameChangeableAt").is_none() && mine.get("handleChangeableAt").is_none());
}

/// 닉네임과 핸들을 바꾸면 내 프로필에는 7일·30일 뒤 시각이 있고 남의 상세에는 없다
async fn changed_nickname_and_handle_show_changeable_times_only_to_self(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    let put = app.put(id, json!({ "nickname": "새닉네임", "handle": format!("next.{}", &id.to_string()[..8]) })).await;
    let nickname_at = app.column::<DateTime<Utc>>(id, "nickname_changed_at").await;
    let handle_at = app.column::<DateTime<Utc>>(id, "handle_changed_at").await;

    let time = |value: &Value| value.as_str().unwrap().parse::<DateTime<Utc>>().unwrap();
    for mine in [put.json(), app.get("/profiles/me", id).await.json()] {
        assert_eq!(time(&mine["nicknameChangeableAt"]), nickname_at + TimeDelta::days(7));
        assert_eq!(time(&mine["handleChangeableAt"]), handle_at + TimeDelta::days(30));
    }
    let other = app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.json();
    assert!(other.get("nicknameChangeableAt").is_none() && other.get("handleChangeableAt").is_none());
}

// ---------------------------------------------------------------- 프리미엄 롤 이벤트

/// 프리미엄이 되면 상세·요약·내 프로필에 premium 이 바로 반영된다
async fn premium_event_is_reflected_in_detail_summary_and_mine(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let viewer = Uuid::new_v4();
    let before = app.premium_of(viewer, id).await;

    app.role(id, UserRole::Premium).await;

    assert_eq!(before, [false; 3]);
    assert_eq!(app.premium_of(viewer, id).await, [true; 3]);
}

/// 같은 이벤트를 두 번 받고 일반으로 돌아가면 결과가 같고 일반이 되면 다시 false 다
async fn same_role_event_twice_gives_same_result(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let viewer = Uuid::new_v4();
    app.role(id, UserRole::Premium).await;
    app.role(id, UserRole::Premium).await;
    let premium = app.premium_of(viewer, id).await;

    app.role(id, UserRole::Normal).await;
    app.role(id, UserRole::Normal).await;

    assert_eq!(premium, [true; 3]);
    assert_eq!(app.premium_of(viewer, id).await, [false; 3]);
}

/// 프로필을 만들기 전에 프리미엄이 되면 만든 프로필이 프리미엄이다
async fn premium_before_profile_makes_created_profile_premium(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    app.role(id, UserRole::Premium).await;

    assert_eq!(app.create(id, &create_body()).await.json()["premium"], true);
}

/// 프리미엄 회원이 보관되면 프리미엄 사본도 지워진다
async fn archived_premium_user_copy_is_deleted(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.role(id, UserRole::Premium).await;

    app.status(id, UserStatus::Archived).await;

    let count: i64 = sqlx::query_scalar("select count(*) from profile_premium_users where user_id = $1")
        .bind(id)
        .fetch_one(&app.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
}

// ---------------------------------------------------------------- 학습 언어 순서

/// 프리미엄 회원이 ja, en, fr 순서로 만들고 fr, ja 순서로 고치면 요청 순서대로 저장하고 상세·내 프로필·요약도 그 순서다
async fn learnings_keep_requested_order(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let body = with(json!({ "languages": [learning("ja", 1), native("ko"), learning("en", 2), learning("fr", 1)] }));

    let created = app.create_as(id, &body, Some("PREMIUM"), None).await;
    let created_seqs = app.learning_seqs_of(id).await;
    let put = app
        .put_as(id, json!({ "languages": [native("ko"), learning("fr", 3), learning("ja", 1)] }), Some("PREMIUM"))
        .await;

    assert_eq!(created.learning_tags(), ["ja", "en", "fr"]);
    assert_eq!(created_seqs, [("ja".into(), 0), ("en".into(), 1), ("fr".into(), 2)]);
    assert_eq!(put.learning_tags(), ["fr", "ja"]);
    assert_eq!(app.learning_seqs_of(id).await, [("fr".into(), 0), ("ja".into(), 1)]);
    assert_eq!(app.get("/profiles/me", id).await.learning_tags(), ["fr", "ja"]);
    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.learning_tags(), ["fr", "ja"]);
    let summary = app.get(&format!("/profiles?ids={id}"), Uuid::new_v4()).await.json()["profiles"][0].clone();
    let tags: Vec<&str> = summary["learnings"].as_array().unwrap().iter().map(|l| l["tag"].as_str().unwrap()).collect();
    assert_eq!(tags, ["fr", "ja"]);
}

/// 학습 언어가 셋인 프리미엄 회원이 일반이 되는 이벤트를 두 번 받으면 첫 번째만 남고 상세가 바뀌며 저장 이벤트가 한 번 더 나온다
async fn normal_role_trims_learnings_once_with_saved_event(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    app.role(id, UserRole::Premium).await;
    let body = with(json!({ "languages": [native("ko"), learning("ja", 2), learning("en", 1), learning("fr", 1)] }));
    assert_eq!(app.create_as(id, &body, Some("PREMIUM"), None).await.status, 201);
    let before = app.saved_events(id).await.len();

    app.role(id, UserRole::Normal).await;
    app.role(id, UserRole::Normal).await;

    assert_eq!(app.learning_seqs_of(id).await, [("ja".into(), 0)]);
    assert_eq!(
        app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.json()["learnings"],
        json!([{ "tag": "ja", "level": 2 }])
    );
    let events = app.saved_events(id).await;
    assert_eq!(events.len(), before + 1);
    assert_eq!(
        events.last().unwrap().languages,
        [saved_language("ja", false, Some(2)), saved_language("ko", true, None)]
    );
}

/// 숨겨진 프로필의 회원이 일반이 되면 학습 언어는 줄고 숨김 상태로 이벤트가 나간다
async fn hidden_profile_learnings_are_trimmed_with_hidden_event(app: Arc<TestApp>) {
    let body = with(json!({ "languages": [native("ko"), learning("ja", 1), learning("en", 1)] }));
    let id = app.new_profile_with(&body, Some("PREMIUM")).await;
    app.status(id, UserStatus::Suspended).await;

    app.role(id, UserRole::Normal).await;

    assert_eq!(app.learning_seqs_of(id).await, [("ja".into(), 0)]);
    let last = app.saved_events(id).await.pop().unwrap();
    assert!(!last.visible);
    assert_eq!(last.languages.iter().map(|l| l.language.as_str()).collect::<Vec<_>>(), ["ja", "ko"]);
    assert_eq!(app.get(&format!("/profiles/{id}"), Uuid::new_v4()).await.status, 404);
}

/// 학습 언어가 하나인 회원이 일반이 되면 저장 이벤트가 더 생기지 않는다
async fn single_learning_normal_role_queues_no_event(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    let before = app.saved_events(id).await.len();

    app.role(id, UserRole::Normal).await;

    assert_eq!(app.saved_events(id).await.len(), before);
}

// ---------------------------------------------------------------- 회원 상태 변경 이벤트

/// 탈퇴 이벤트를 받으면 프로필이 숨겨지고 그때의 프로필·이미지·언어가 보관된다
async fn withdrawn_event_hides_and_archives_profile(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.update_images(id, json!([represent(&main_image(), 0), extra(1)])).await;

    app.status(id, UserStatus::Withdrawn).await;

    assert!(!app.column::<bool>(id, "visible").await);
    let archives = app.archives_of(id).await;
    assert_eq!(archives.len(), 1);
    let (nickname, images, languages) = &archives[0];
    assert_eq!(nickname, "닉네임");
    let images: Value = serde_json::from_str(images).unwrap();
    let urls: Vec<&str> = images.as_array().unwrap().iter().map(|i| i["url"].as_str().unwrap()).collect();
    assert_eq!(urls, [main_image(), profile_url("1", "jpg")]);
    let languages: Value = serde_json::from_str(languages).unwrap();
    let pairs: Vec<(&str, bool)> = languages
        .as_array()
        .unwrap()
        .iter()
        .map(|l| (l["tag"].as_str().unwrap(), l["native"].as_bool().unwrap()))
        .collect();
    assert_eq!(pairs, [("en", false), ("ko", true)]);
}

/// 탈퇴 뒤 취소 이벤트를 받으면 다시 보인다
async fn active_after_withdrawn_shows_again(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    app.status(id, UserStatus::Withdrawn).await;
    app.status(id, UserStatus::Active).await;

    assert_eq!(app.column::<i64>(id, "version").await, 2);
    assert!(app.column::<bool>(id, "visible").await);
}

/// 같은 탈퇴 이벤트를 두 번 받으면 한 번만 바뀌고 보관 행은 하나다
async fn same_withdrawn_event_twice_changes_once(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    app.status(id, UserStatus::Withdrawn).await;
    app.status(id, UserStatus::Withdrawn).await;

    assert!(!app.column::<bool>(id, "visible").await);
    assert_eq!(app.column::<i64>(id, "version").await, 1);
    assert_eq!(app.archives_of(id).await.len(), 1);
}

/// 탈퇴 뒤 다시 바꿨다가 또 탈퇴하면 보관 행은 마지막 탈퇴 때 값 하나로 덮어쓴다
async fn withdrawing_again_overwrites_archive(app: Arc<TestApp>) {
    let id = app.new_profile().await;
    app.status(id, UserStatus::Withdrawn).await;
    app.status(id, UserStatus::Active).await;
    sqlx::query("update profiles set nickname = '바꾼닉네임' where id = $1").bind(id).execute(&app.pool).await.unwrap();

    app.status(id, UserStatus::Withdrawn).await;

    let nicknames: Vec<String> = app.archives_of(id).await.into_iter().map(|(nickname, _, _)| nickname).collect();
    assert_eq!(nicknames, ["바꾼닉네임"]);
}

/// 탈퇴 뒤 보관 이벤트를 받으면 프로필·이미지·언어는 지워지고 보관 행은 남는다
async fn archived_event_deletes_profile_but_keeps_archive(app: Arc<TestApp>) {
    let id = app.new_profile().await;

    app.status(id, UserStatus::Withdrawn).await;
    app.status(id, UserStatus::Archived).await;
    app.status(id, UserStatus::Archived).await;

    assert!(!app.exists(id).await);
    assert!(app.images_of(id).await.is_empty());
    assert!(app.languages_of(id).await.is_empty());
    assert_eq!(app.get("/profiles/me", id).await.status, 404);
    assert_eq!(app.archives_of(id).await.len(), 1);
}

/// 프로필이 없는 회원의 이벤트를 받으면 무시하고 다음 이벤트를 처리한다
async fn event_of_user_without_profile_is_ignored(app: Arc<TestApp>) {
    let missing = Uuid::new_v4();
    app.status(missing, UserStatus::Withdrawn).await;
    let marker = app.new_profile().await;

    app.status(marker, UserStatus::Withdrawn).await;

    assert!(!app.column::<bool>(marker, "visible").await);
    assert!(!app.exists(missing).await);
}
