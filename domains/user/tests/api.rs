//! user HTTP·이벤트 통합 테스트. Kotlin `MemberApiTest` 의 Then 하나가 테스트 하나다.
//!
//! Postgres 컨테이너, 가짜 Supabase(JWKS + Admin API 기록), 앱 서버를 한 번 띄우고 모든 테스트가 함께 쓴다.
//! 테스트끼리는 회원 id 를 새로 만들어 겹치지 않는다. 회원 캐시를 두지 않아 Kotlin 의 캐시 전용 테스트 2개
//! (롤백 뒤 캐시, 보관 뒤 옛 값 채우기)는 옮기지 않았고, 캐시를 확인하던 테스트는 DB 를 바로 읽는지 확인한다.

use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use chrono::{DateTime, TimeDelta, Utc};
use langlez_contracts::relationship::BlockChangedEvent;
use langlez_contracts::user::{UserRole, UserRoleChangedEvent, UserStatus, UserStatusChangedEvent};
use langlez_share::auth::Authenticator;
use langlez_share::events::EventBus;
use langlez_share::web::{self, Catalog};
use langlez_test_support::postgres::Postgres;
use langlez_test_support::supabase::Supabase;
use langlez_test_support::{eventually, harness};
use langlez_user::model::{Status, Withdraw, WithdrawReason};
use langlez_user::service::UserService;
use langlez_user::{Config, MESSAGES, SCHEMA, User};
use serde_json::{Value, json};
use sqlx::{AssertSqlSafe, PgPool};
use tokio::net::TcpListener;
use uuid::Uuid;

const SERVICE_ROLE_KEY: &str = "service-role-test";

fn main() -> ExitCode {
    harness::run(
        TestApp::start,
        langlez_test_support::trials![
            // 로그인
            first_login_creates_active_user_from_token,
            concurrent_first_logins_create_one_user,
            login_again_keeps_one_user,
            login_without_email_is_400_with_translated_message,
            same_user_logging_in_twice_at_once_creates_one_user,
            suspended_or_withdrawn_user_login_is_403,
            // 인증
            missing_token_is_401,
            non_uuid_subject_is_401_with_json_error,
            // GET /users/me
            unregistered_me_is_404_with_translated_message,
            registered_me_returns_own_account,
            // FCM 토큰
            registering_fcm_again_replaces_token,
            blank_fcm_is_400_and_not_saved,
            clearing_fcm_empties_it,
            withdrawing_with_fcm_queues_clear_event_after_status_event,
            every_fcm_change_queues_event_even_if_same,
            // 탈퇴
            withdraw_marks_withdrawn_with_time_and_clears_fcm,
            withdrawn_user_can_withdraw_again_but_not_read_or_register_fcm,
            cancel_withdraw_restores_active,
            withdraw_with_reason_keeps_reason,
            withdraw_detail_over_500_is_400_and_stays_active,
            cancel_withdraw_endpoint_restores_active_and_again_returns_same,
            cancel_withdraw_of_active_returns_current_and_missing_is_404,
            // 캐시 대신 DB
            me_reads_database_directly,
            fcm_changes_all_reach_database_and_keep_created_at,
            suspended_user_me_shows_suspended_at_once,
            // 탈퇴 후 3달이 지난 회원
            archive_moves_only_old_withdrawn_to_history_and_emits_archived,
            archived_user_logs_in_again_as_new_active_user,
            // 동의 기록
            agreements_are_kept_once_in_agreed_order,
            empty_or_blank_agreements_are_400,
            // 접속 상태
            heartbeat_user_is_online_and_persisted,
            heartbeat_within_interval_is_not_written_again,
            last_seen_five_minutes_ago_is_offline_with_that_time,
            presence_of_101_ids_is_400,
            // 차단 관계의 접속 상태
            blocked_pair_sees_each_other_offline_but_others_and_self_see_online,
            unblocking_shows_presence_again,
            archived_user_blocks_are_deleted,
            // 접속 상태 숨기기
            normal_user_cannot_hide_but_can_show,
            premium_user_hides_from_others_but_not_self,
            hiding_then_showing_twice_shows_again,
            losing_premium_turns_hiding_off_and_it_stays_off,
            hide_online_is_read_from_database,
            // Supabase 회원 상태 동기화
            status_changes_are_written_to_supabase_in_order_and_cleared_on_archive,
            failed_supabase_write_is_retried,
            // 회원 정지
            admin_suspends_for_7_days_with_history_event_and_supabase,
            suspended_user_sees_end_time_but_login_is_403,
            suspended_user_can_only_read_me,
            non_admin_or_inactive_admin_cannot_suspend,
            invalid_suspensions_are_rejected,
            overlapping_suspensions_keep_user_suspended_after_short_one_ends,
            expired_suspension_is_released_with_active_event,
            admin_unsuspend_closes_all_and_activates,
            suspending_withdrawn_user_returns_suspended_on_cancel,
            suspension_history_survives_archive,
            // 프리미엄 지정
            premium_given_and_removed_twice_emits_only_changes,
            premium_sets_role_in_database,
            premium_by_non_admin_or_for_admin_or_missing_is_rejected,
            archived_premium_user_clears_status_and_role_in_supabase,
            // 회원 상태 변경 outbox
            withdraw_and_cancel_publish_two_events_in_order,
            withdrawing_again_queues_no_more_status_events,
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
    user: User,
    admin: Uuid,
    statuses: Arc<Mutex<Vec<UserStatusChangedEvent>>>,
    roles: Arc<Mutex<Vec<UserRoleChangedEvent>>>,
    _postgres: Postgres,
}

impl TestApp {
    async fn start() -> Self {
        let (postgres, supabase) = tokio::join!(Postgres::start(), Supabase::start());
        let (postgres, supabase) = (postgres.unwrap(), supabase.unwrap());
        let pool = langlez_share::db::connect(&postgres.url, SCHEMA, 20).await.unwrap();
        let bus = Arc::new(EventBus::new());

        // 다른 도메인처럼 버스에서 받은 이벤트를 모은다
        let statuses = Arc::new(Mutex::new(Vec::new()));
        let roles = Arc::new(Mutex::new(Vec::new()));
        let log = statuses.clone();
        bus.subscribe(move |event: UserStatusChangedEvent| {
            log.lock().unwrap().push(event);
            async { Ok(()) }
        });
        let log = roles.clone();
        bus.subscribe(move |event: UserRoleChangedEvent| {
            log.lock().unwrap().push(event);
            async { Ok(()) }
        });

        let config = Config { supabase_url: supabase.url.clone(), service_role_key: SERVICE_ROLE_KEY.into() };
        let user = User::start(config, pool.clone(), &bus).await.unwrap();
        let app = web::finish(
            user.router(),
            Arc::new(Catalog::new(&[MESSAGES])),
            Arc::new(Authenticator::new(&supabase.url)),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await });

        Self {
            base_url,
            http: reqwest::Client::new(),
            supabase,
            pool,
            bus,
            user,
            admin: Uuid::new_v4(),
            statuses,
            roles,
            _postgres: postgres,
        }
    }

    /// `email`·롤·상태를 고른 토큰.
    fn token_with(&self, subject: &str, email: Option<&str>, role: Option<&str>, status: Option<&str>) -> String {
        let mut claims = self.supabase.claims(subject);
        if let Some(email) = email {
            claims["email"] = json!(email);
        }
        let mut metadata = serde_json::Map::new();
        if let Some(role) = role {
            metadata.insert("user_role".into(), json!(role));
        }
        if let Some(status) = status {
            metadata.insert("user_status".into(), json!(status));
        }
        if !metadata.is_empty() {
            claims["app_metadata"] = Value::Object(metadata);
        }
        self.supabase.sign(&claims)
    }

    /// `<id>@example.com` 활동 회원 토큰.
    fn token(&self, id: Uuid) -> String {
        self.token_with(&id.to_string(), Some(&format!("{id}@example.com")), None, None)
    }

    fn admin_token(&self, status: &str) -> String {
        self.token_with(&self.admin.to_string(), None, Some("ADMIN"), Some(status))
    }

    async fn call(&self, method: &str, path: &str, token: Option<&str>, body: Option<&str>) -> Res {
        self.call_in(method, path, token, body, None).await
    }

    async fn call_in(
        &self,
        method: &str,
        path: &str,
        token: Option<&str>,
        body: Option<&str>,
        language: Option<&str>,
    ) -> Res {
        let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
        let mut request =
            self.http.request(method, format!("{}{path}", self.base_url)).header("Content-Type", "application/json");
        if let Some(token) = token {
            request = request.bearer_auth(token);
        }
        if let Some(language) = language {
            request = request.header("Accept-Language", language);
        }
        if let Some(body) = body {
            request = request.body(body.to_owned());
        }
        let response = request.send().await.unwrap();
        let header = |name: &str| response.headers().get(name).map(|value| value.to_str().unwrap().to_owned());
        let (content_type, www_authenticate) = (header("content-type"), header("www-authenticate"));
        Res { status: response.status().as_u16(), content_type, www_authenticate, body: response.text().await.unwrap() }
    }

    /// 새 회원으로 로그인한다.
    async fn login(&self, id: Uuid) -> Res {
        self.call("POST", "/users", Some(&self.token(id)), None).await
    }

    /// 로그인한 새 회원.
    async fn member(&self) -> Uuid {
        let id = Uuid::new_v4();
        assert_eq!(self.login(id).await.status, 200);
        id
    }

    async fn me(&self, id: Uuid) -> Res {
        self.call("GET", "/users/me", Some(&self.token(id)), None).await
    }

    async fn put_fcm(&self, id: Uuid, token: &str) -> Res {
        self.call("PUT", "/users/me/fcm", Some(&self.token(id)), Some(&json!({ "token": token }).to_string())).await
    }

    async fn withdraw(&self, id: Uuid, body: Option<&str>) -> Res {
        self.call("DELETE", "/users/me", Some(&self.token(id)), body).await
    }

    async fn suspend(&self, id: Uuid, body: &str) -> Res {
        self.suspend_by(id, body, &self.admin_token("ACTIVE")).await
    }

    async fn suspend_by(&self, id: Uuid, body: &str, token: &str) -> Res {
        self.call("POST", &format!("/admin/users/{id}/suspensions"), Some(token), Some(body)).await
    }

    async fn premium(&self, id: Uuid, method: &str) -> Res {
        self.premium_by(id, method, &self.admin_token("ACTIVE")).await
    }

    async fn premium_by(&self, id: Uuid, method: &str, token: &str) -> Res {
        self.call(method, &format!("/admin/users/{id}/premium"), Some(token), None).await
    }

    async fn hide_online(&self, id: Uuid, method: &str) -> Res {
        self.call(method, "/users/me/hide-online", Some(&self.token(id)), None).await
    }

    async fn heartbeat(&self, id: Uuid) -> Res {
        self.call("PUT", "/users/me/presence", Some(&self.token(id)), None).await
    }

    async fn presence(&self, ids: &[Uuid], viewer: Uuid) -> Value {
        let ids: Vec<String> = ids.iter().map(Uuid::to_string).collect();
        let response =
            self.call("GET", &format!("/users/presence?ids={}", ids.join(",")), Some(&self.token(viewer)), None).await;
        assert_eq!(response.status, 200, "{}", response.body);
        response.json()
    }

    async fn presence_of(&self, id: Uuid, viewer: Uuid) -> Value {
        self.presence(&[id], viewer).await[0].clone()
    }

    async fn column<T>(&self, id: Uuid, name: &str) -> T
    where
        T: for<'r> sqlx::Decode<'r, sqlx::Postgres> + sqlx::Type<sqlx::Postgres> + Send + Unpin,
    {
        sqlx::query_scalar(AssertSqlSafe(format!("select {name} from users where id = $1")))
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }

    async fn count(&self, id: Uuid) -> i64 {
        sqlx::query_scalar("select count(*) from users where id = $1").bind(id).fetch_one(&self.pool).await.unwrap()
    }

    /// (사유, 끝 시각, 닫힌 시각, 닫은 운영자) id 순.
    async fn suspensions(&self, id: Uuid) -> Vec<SuspensionRow> {
        sqlx::query_as(
            "select reason, ends_at, released_at, release_actor_id from user_suspensions where user_id = $1 order by id",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }

    async fn expire_suspensions(&self, id: Uuid) {
        sqlx::query("update user_suspensions set ends_at = $1 where user_id = $2 and ends_at is not null")
            .bind(Utc::now() - TimeDelta::seconds(1))
            .bind(id)
            .execute(&self.pool)
            .await
            .unwrap();
    }

    async fn withdrawn_days_ago(&self, id: Uuid, days: i64) {
        sqlx::query("update users set withdrawn_at = $1 where id = $2")
            .bind(Utc::now() - TimeDelta::days(days))
            .bind(id)
            .execute(&self.pool)
            .await
            .unwrap();
    }

    async fn archive(&self) {
        self.user.service().archive_withdrawn(UserService::archive_cutoff(Utc::now())).await.unwrap();
    }

    /// (토픽, 본문, 발행했는지) id 순.
    async fn outboxes(&self, id: Uuid) -> Vec<(String, Value, bool)> {
        let rows: Vec<(String, String, Option<DateTime<Utc>>)> =
            sqlx::query_as("select topic, payload, published_at from outboxes where message_key = $1 order by id")
                .bind(id.to_string())
                .fetch_all(&self.pool)
                .await
                .unwrap();
        rows.into_iter()
            .map(|(topic, payload, published)| (topic, serde_json::from_str(&payload).unwrap(), published.is_some()))
            .collect()
    }

    async fn fcm_events(&self, id: Uuid) -> Vec<Option<String>> {
        self.outboxes(id)
            .await
            .into_iter()
            .filter(|(topic, _, _)| topic == "user.fcm-changed")
            .map(|(_, payload, _)| payload["token"].as_str().map(str::to_owned))
            .collect()
    }

    /// 버스로 받은 상태 이벤트.
    fn status_events(&self, id: Uuid) -> Vec<UserStatus> {
        self.statuses.lock().unwrap().iter().filter(|e| e.user_id == id).map(|e| e.status).collect()
    }

    fn role_events(&self, id: Uuid) -> Vec<UserRole> {
        self.roles.lock().unwrap().iter().filter(|e| e.user_id == id).map(|e| e.role).collect()
    }

    /// Supabase 에 기록한 `app_metadata` 들. service_role 키로 불렀는지도 본다.
    fn auth_metadata(&self, id: Uuid) -> Vec<Value> {
        self.supabase
            .admin_calls(id)
            .into_iter()
            .inspect(|call| {
                assert_eq!(call.api_key.as_deref(), Some(SERVICE_ROLE_KEY));
                assert_eq!(call.authorization.as_deref(), Some(format!("Bearer {SERVICE_ROLE_KEY}").as_str()));
            })
            .map(|call| call.body["app_metadata"].clone())
            .collect()
    }

    fn auth_values(&self, id: Uuid, key: &str) -> Vec<Option<String>> {
        self.auth_metadata(id)
            .into_iter()
            .filter_map(|metadata| metadata.get(key).map(|value| value.as_str().map(str::to_owned)))
            .collect()
    }

    async fn block(&self, blocker: Uuid, blocked: Uuid, on: bool) {
        self.bus.publish(&BlockChangedEvent { blocker_id: blocker, blocked_id: blocked, blocked: on }).await.unwrap();
    }

    async fn blocks_of(&self, id: Uuid) -> i64 {
        sqlx::query_scalar("select count(*) from user_blocks where blocker_id = $1 or blocked_id = $1")
            .bind(id)
            .fetch_one(&self.pool)
            .await
            .unwrap()
    }
}

#[derive(Debug, sqlx::FromRow)]
struct SuspensionRow {
    reason: String,
    ends_at: Option<DateTime<Utc>>,
    released_at: Option<DateTime<Utc>>,
    release_actor_id: Option<Uuid>,
}

struct Res {
    status: u16,
    content_type: Option<String>,
    www_authenticate: Option<String>,
    body: String,
}

impl Res {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or_else(|_| panic!("JSON 이 아니다: {} {}", self.status, self.body))
    }
}

fn strings(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|value| Some((*value).to_owned())).collect()
}

fn time(value: &Value) -> DateTime<Utc> {
    value.as_str().unwrap().parse().unwrap()
}

// ---------------------------------------------------------------- 로그인

/// 처음 POST /users 를 호출하면 200 과 함께 토큰의 sub·email 로 ACTIVE 회원이 만들어진다
async fn first_login_creates_active_user_from_token(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let response = app.login(id).await;

    assert_eq!(response.status, 200);
    assert_eq!(
        response.json(),
        json!({ "id": id, "email": format!("{id}@example.com"), "status": "ACTIVE", "hideOnline": false })
    );
    assert_eq!(app.count(id).await, 1);
}

/// 처음 로그인이 동시에 두 번 오면 둘 다 200 이고 같은 회원 하나만 생긴다
async fn concurrent_first_logins_create_one_user(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let (first, second) = tokio::join!(app.login(id), app.login(id));

    assert_eq!((first.status, second.status), (200, 200));
    assert_eq!(first.json(), second.json());
    assert_eq!(app.count(id).await, 1);
}

/// 다시 호출하면 200 이고 회원은 그대로 하나다
async fn login_again_keeps_one_user(app: Arc<TestApp>) {
    let id = app.member().await;

    assert_eq!(app.login(id).await.status, 200);
    assert_eq!(app.count(id).await, 1);
}

/// 토큰에 email 이 없으면 400 이고 번역된 메시지와 함께 회원이 만들어지지 않는다
async fn login_without_email_is_400_with_translated_message(app: Arc<TestApp>) {
    let id = Uuid::new_v4();
    let token = app.token_with(&id.to_string(), None, None, None);

    let response = app.call_in("POST", "/users", Some(&token), None, Some("ko")).await;

    assert_eq!(response.status, 400);
    assert_eq!(response.json(), json!({ "error": true, "message": "이메일이 없는 계정은 가입할 수 없습니다." }));
    assert_eq!(app.count(id).await, 0);
}

/// 같은 사용자가 동시에 두 번 로그인하면 회원은 하나만 만들어지고 늦은 쪽은 409 일 수 있다
async fn same_user_logging_in_twice_at_once_creates_one_user(app: Arc<TestApp>) {
    let id = Uuid::new_v4();

    let (first, second) = tokio::join!(
        tokio::spawn({
            let app = app.clone();
            async move { app.login(id).await.status }
        }),
        tokio::spawn({
            let app = app.clone();
            async move { app.login(id).await.status }
        }),
    );
    let statuses = [first.unwrap(), second.unwrap()];

    assert_eq!(app.count(id).await, 1);
    assert!(statuses.contains(&200));
    assert!(statuses.iter().all(|status| [200, 409].contains(status)), "{statuses:?}");
}

/// 정지되거나 탈퇴한 회원이 로그인하면 둘 다 403 이다
async fn suspended_or_withdrawn_user_login_is_403(app: Arc<TestApp>) {
    let suspended = app.member().await;
    sqlx::query("update users set status = 'SUSPENDED' where id = $1")
        .bind(suspended)
        .execute(&app.pool)
        .await
        .unwrap();
    let withdrawn = app.member().await;
    app.withdraw(withdrawn, None).await;

    assert_eq!([app.login(suspended).await.status, app.login(withdrawn).await.status], [403, 403]);
}

// ---------------------------------------------------------------- 인증

/// 토큰 없이 호출하면 401 이다
async fn missing_token_is_401(app: Arc<TestApp>) {
    assert_eq!(app.call("GET", "/users/me", None, None).await.status, 401);
}

/// sub 가 UUID 가 아니면 401 이고 다른 에러와 같은 JSON 으로 응답한다
async fn non_uuid_subject_is_401_with_json_error(app: Arc<TestApp>) {
    let token = app.token_with("not-a-uuid", Some("a@example.com"), None, None);

    let response = app.call_in("GET", "/users/me", Some(&token), None, Some("ko")).await;

    assert_eq!(response.status, 401);
    assert!(response.content_type.as_deref().unwrap().starts_with("application/json"));
    assert_eq!(response.www_authenticate, None);
    assert_eq!(response.json()["message"], "로그인이 필요합니다.");
}

// ---------------------------------------------------------------- GET /users/me

/// 가입하지 않은 사용자가 호출하면 404 와 요청 언어로 번역된 메시지다
async fn unregistered_me_is_404_with_translated_message(app: Arc<TestApp>) {
    let response = app.call_in("GET", "/users/me", Some(&app.token(Uuid::new_v4())), None, Some("en")).await;

    assert_eq!(response.status, 404);
    assert_eq!(response.json()["message"], "This account is not registered.");
}

/// 가입한 회원이 호출하면 자기 계정을 돌려준다
async fn registered_me_returns_own_account(app: Arc<TestApp>) {
    let id = app.member().await;

    let response = app.me(id).await;

    assert_eq!(response.status, 200);
    assert_eq!(response.json()["id"], id.to_string());
}

// ---------------------------------------------------------------- FCM 토큰

/// 등록하고 다시 등록하면 204 이고 새 토큰으로 바뀐다
async fn registering_fcm_again_replaces_token(app: Arc<TestApp>) {
    let id = app.member().await;

    let first = app.put_fcm(id, "fcm-1").await;
    app.put_fcm(id, "fcm-2").await;

    assert_eq!(first.status, 204);
    assert_eq!(app.column::<Option<String>>(id, "fcm").await.as_deref(), Some("fcm-2"));
}

/// 빈 토큰이면 400 이고 저장되지 않는다
async fn blank_fcm_is_400_and_not_saved(app: Arc<TestApp>) {
    let id = app.member().await;

    assert_eq!(app.put_fcm(id, "  ").await.status, 400);
    assert_eq!(app.column::<Option<String>>(id, "fcm").await, None);
}

/// 삭제하면 204 이고 비워진다
async fn clearing_fcm_empties_it(app: Arc<TestApp>) {
    let id = app.member().await;
    app.put_fcm(id, "fcm-1").await;

    let response = app.call("DELETE", "/users/me/fcm", Some(&app.token(id)), None).await;

    assert_eq!(response.status, 204);
    assert_eq!(app.column::<Option<String>>(id, "fcm").await, None);
}

/// 토큰이 있는 회원이 탈퇴하면 토큰을 지우는 이벤트가 상태 이벤트 뒤에 쌓인다
async fn withdrawing_with_fcm_queues_clear_event_after_status_event(app: Arc<TestApp>) {
    let id = app.member().await;
    app.put_fcm(id, "fcm-1").await;

    app.withdraw(id, None).await;

    let topics: Vec<String> = app.outboxes(id).await.into_iter().map(|(topic, _, _)| topic).collect();
    assert_eq!(topics[topics.len() - 2..], ["user.status-changed", "user.fcm-changed"]);
    assert_eq!(app.fcm_events(id).await, [Some("fcm-1".to_owned()), None]);
}

/// 토큰을 여러 번 등록하고 지우면 같은 토큰이어도 부를 때마다 토큰 이벤트가 쌓여 사본이 다시 맞춰진다
async fn every_fcm_change_queues_event_even_if_same(app: Arc<TestApp>) {
    let id = app.member().await;
    for token in ["fcm-1", "fcm-1", "fcm-2"] {
        app.put_fcm(id, token).await;
    }
    for _ in 0..2 {
        app.call("DELETE", "/users/me/fcm", Some(&app.token(id)), None).await;
    }

    let mut expected = strings(&["fcm-1", "fcm-1", "fcm-2"]);
    expected.extend([None, None]);
    assert_eq!(app.fcm_events(id).await, expected);
}

// ---------------------------------------------------------------- 탈퇴

/// DELETE /users/me 를 호출하면 204 이고 WITHDRAWN 이 되며 탈퇴 시각이 남고 FCM 토큰이 지워진다
async fn withdraw_marks_withdrawn_with_time_and_clears_fcm(app: Arc<TestApp>) {
    let id = app.member().await;
    app.put_fcm(id, "fcm-1").await;

    let response = app.withdraw(id, None).await;

    assert_eq!(response.status, 204);
    assert_eq!(app.column::<String>(id, "status").await, "WITHDRAWN");
    assert!(app.column::<Option<DateTime<Utc>>>(id, "withdrawn_at").await.is_some());
    assert_eq!(app.column::<Option<String>>(id, "fcm").await, None);
}

/// 탈퇴한 회원이 다시 탈퇴하면 204 이고 처음 시각·사유가 남으며, 조회와 FCM 등록은 403 이다
async fn withdrawn_user_can_withdraw_again_but_not_read_or_register_fcm(app: Arc<TestApp>) {
    let id = app.member().await;
    app.withdraw(id, Some(r#"{"reason":"NO_PARTNER","detail":"처음 사유"}"#)).await;
    let withdrawn_at = app.column::<Option<DateTime<Utc>>>(id, "withdrawn_at").await;

    let statuses = [
        app.withdraw(id, Some(r#"{"reason":"OTHER","detail":"다시 보낸 사유"}"#)).await.status,
        app.me(id).await.status,
        app.put_fcm(id, "fcm-1").await.status,
    ];

    assert_eq!(statuses, [204, 403, 403]);
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "withdrawn_at").await, withdrawn_at);
    assert_eq!(app.column::<Option<String>>(id, "withdraw_reason").await.as_deref(), Some("NO_PARTNER"));
    assert_eq!(app.column::<Option<String>>(id, "withdraw_detail").await.as_deref(), Some("처음 사유"));
}

/// 탈퇴를 취소하면 ACTIVE 로 돌아가고 다시 조회된다
async fn cancel_withdraw_restores_active(app: Arc<TestApp>) {
    let id = app.member().await;
    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();

    app.user.service().cancel_withdraw(id).await.unwrap();

    assert_eq!(app.column::<String>(id, "status").await, "ACTIVE");
    assert_eq!(app.me(id).await.status, 200);
}

/// 사유와 함께 탈퇴하면 사유가 남는다
async fn withdraw_with_reason_keeps_reason(app: Arc<TestApp>) {
    let id = app.member().await;

    let response = app.withdraw(id, Some(r#"{"reason":"NO_PARTNER","detail":"상대가 없어요"}"#)).await;

    assert_eq!(response.status, 204);
    assert_eq!(app.column::<Option<String>>(id, "withdraw_reason").await.as_deref(), Some("NO_PARTNER"));
    assert_eq!(app.column::<Option<String>>(id, "withdraw_detail").await.as_deref(), Some("상대가 없어요"));
}

/// 탈퇴 사유 설명이 500자를 넘으면 400 이고 탈퇴되지 않는다
async fn withdraw_detail_over_500_is_400_and_stays_active(app: Arc<TestApp>) {
    let id = app.member().await;

    let response = app.withdraw(id, Some(&json!({ "reason": "OTHER", "detail": "x".repeat(501) }).to_string())).await;

    assert_eq!(response.status, 400);
    assert_eq!(app.column::<String>(id, "status").await, "ACTIVE");
}

/// POST /users/me/cancel-withdraw 로 탈퇴를 취소하면 200 이고 ACTIVE 로 돌아가며 탈퇴 시각이 지워지고,
/// 다시 취소해도 200 으로 지금 상태를 준다
async fn cancel_withdraw_endpoint_restores_active_and_again_returns_same(app: Arc<TestApp>) {
    let id = app.member().await;
    app.withdraw(id, None).await;

    let response = app.call("POST", "/users/me/cancel-withdraw", Some(&app.token(id)), None).await;
    let again = app.call("POST", "/users/me/cancel-withdraw", Some(&app.token(id)), None).await;

    assert_eq!(response.status, 200);
    assert_eq!(response.json()["status"], "ACTIVE");
    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "withdrawn_at").await, None);
    assert_eq!(app.column::<Option<String>>(id, "withdraw_reason").await, None);
    assert_eq!(again.status, 200);
    assert_eq!(again.json(), response.json());
}

/// 탈퇴하지 않은 회원은 지금 상태를, 없는 회원은 404 를 준다
async fn cancel_withdraw_of_active_returns_current_and_missing_is_404(app: Arc<TestApp>) {
    let active = app.member().await;

    let current = app.user.service().cancel_withdraw(active).await.unwrap();
    let missing = app.user.service().cancel_withdraw(Uuid::new_v4()).await.unwrap_err();

    assert_eq!(current.status, Status::Active);
    assert_eq!(missing.status().as_u16(), 404);
}

// ---------------------------------------------------------------- 캐시 대신 DB

/// (Kotlin: 조회한 뒤 DB 를 직접 바꾸면 캐시된 값을 준다) 캐시가 없어 DB 에서 바꾼 값을 바로 준다
async fn me_reads_database_directly(app: Arc<TestApp>) {
    let id = app.member().await;
    app.me(id).await;
    sqlx::query("update users set email = $1 where id = $2")
        .bind(format!("direct-{id}@example.com"))
        .bind(id)
        .execute(&app.pool)
        .await
        .unwrap();

    assert_eq!(app.me(id).await.json()["email"], format!("direct-{id}@example.com"));
}

/// FCM 토큰을 여러 번 바꾸면 모두 DB 에 반영되고 생성 시각은 그대로다
async fn fcm_changes_all_reach_database_and_keep_created_at(app: Arc<TestApp>) {
    let id = app.member().await;
    let created_at = app.column::<DateTime<Utc>>(id, "created_at").await;

    let mut statuses = Vec::new();
    for token in ["fcm-1", "fcm-2", "fcm-3"] {
        statuses.push(app.put_fcm(id, token).await.status);
    }

    assert_eq!(statuses, [204, 204, 204]);
    assert_eq!(app.column::<Option<String>>(id, "fcm").await.as_deref(), Some("fcm-3"));
    assert_eq!(app.column::<DateTime<Utc>>(id, "created_at").await, created_at);
}

/// 조회한 회원을 정지하면 커밋 뒤 바로 정지 상태로 보인다
async fn suspended_user_me_shows_suspended_at_once(app: Arc<TestApp>) {
    let id = app.member().await;
    assert_eq!(app.me(id).await.json()["status"], "ACTIVE");

    app.suspend(id, r#"{"reason":"사기 신고 확인"}"#).await;

    assert_eq!(app.me(id).await.json()["status"], "SUSPENDED");
}

// ---------------------------------------------------------------- 탈퇴 후 3달이 지난 회원

/// 보관 스케줄러가 돌면 그 회원만 이력으로 옮겨지고 ARCHIVED 이벤트가 나간다
async fn archive_moves_only_old_withdrawn_to_history_and_emits_archived(app: Arc<TestApp>) {
    let old = app.member().await;
    let reason = Withdraw { reason: Some(WithdrawReason::Privacy), detail: Some("그냥".into()) };
    app.user.service().withdraw(old, reason).await.unwrap();
    app.withdrawn_days_ago(old, 100).await;
    let recent = app.member().await;
    app.user.service().withdraw(recent, Withdraw::default()).await.unwrap();
    app.withdrawn_days_ago(recent, 60).await;
    let active = app.member().await;

    app.archive().await;

    assert_eq!(app.count(old).await, 0);
    assert_eq!([app.count(recent).await, app.count(active).await], [1, 1]);
    let histories: Vec<(String, Option<String>, Option<String>)> =
        sqlx::query_as("select email, withdraw_reason, withdraw_detail from user_histories where user_id = $1")
            .bind(old)
            .fetch_all(&app.pool)
            .await
            .unwrap();
    assert_eq!(histories, [(format!("{old}@example.com"), Some("PRIVACY".into()), Some("그냥".into()))]);
    eventually(vec![UserStatus::Withdrawn, UserStatus::Archived], || async { app.status_events(old) }).await;
}

/// 같은 계정으로 다시 로그인하면 새 회원으로 시작한다
async fn archived_user_logs_in_again_as_new_active_user(app: Arc<TestApp>) {
    let old = app.member().await;
    app.user.service().withdraw(old, Withdraw::default()).await.unwrap();
    app.withdrawn_days_ago(old, 100).await;
    app.archive().await;

    let response = app.login(old).await;

    assert_eq!(response.status, 200);
    assert_eq!(response.json()["status"], "ACTIVE");
}

// ---------------------------------------------------------------- 동의 기록

/// 동의 항목들을 보내고 다시 보내면 201 이고 같은 항목은 한 번만, 동의한 순서대로 남는다
async fn agreements_are_kept_once_in_agreed_order(app: Arc<TestApp>) {
    let id = app.member().await;
    let token = app.token(id);
    let agree = |body: &'static str| app.call("POST", "/users/me/agreements", Some(&token), Some(body));

    let first =
        agree(r#"{"agreements":[{"type":"TERMS","version":"2026-11"},{"type":"PRIVACY","version":"2026-11"}]}"#).await;
    agree(r#"{"agreements":[{"type":"TERMS","version":"2027-01"}]}"#).await;
    agree(r#"{"agreements":[{"type":"TERMS","version":"2026-11"},{"type":"TERMS","version":"2027-01"}]}"#).await;
    let found = app.call("GET", "/users/me/agreements", Some(&token), None).await.json();

    assert_eq!(first.status, 201);
    let pairs: Vec<(&str, &str)> = found
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (a["type"].as_str().unwrap(), a["version"].as_str().unwrap()))
        .collect();
    assert_eq!(pairs, [("TERMS", "2026-11"), ("PRIVACY", "2026-11"), ("TERMS", "2027-01")]);
    assert!(found.as_array().unwrap().iter().all(|a| a.get("agreedAt").is_some()));
}

/// 항목이 없거나 비어 있으면 400 이고 저장되지 않는다
async fn empty_or_blank_agreements_are_400(app: Arc<TestApp>) {
    let id = app.member().await;
    let token = app.token(id);

    let statuses = [
        app.call("POST", "/users/me/agreements", Some(&token), Some(r#"{"agreements":[]}"#)).await.status,
        app.call("POST", "/users/me/agreements", Some(&token), Some(r#"{"agreements":[{"type":" ","version":"1"}]}"#))
            .await
            .status,
    ];

    assert_eq!(statuses, [400, 400]);
    assert_eq!(app.call("GET", "/users/me/agreements", Some(&token), None).await.json(), json!([]));
}

// ---------------------------------------------------------------- 접속 상태

/// heartbeat 를 보낸 회원만 온라인이고 최근 접속 시각이 DB 에도 남는다
async fn heartbeat_user_is_online_and_persisted(app: Arc<TestApp>) {
    let me = app.member().await;
    let other = app.member().await;

    let heartbeat = app.heartbeat(me).await;
    let presence = app.presence(&[me, other], other).await;

    assert_eq!(heartbeat.status, 204);
    assert_eq!(presence[0]["userId"], me.to_string());
    assert_eq!((presence[0]["online"].as_bool(), presence[1]["online"].as_bool()), (Some(true), Some(false)));
    assert_eq!(presence[1].get("lastSeenAt"), None);
    assert!(app.column::<Option<DateTime<Utc>>>(me, "last_seen_at").await.is_some());
}

/// (Kotlin: 10분 안, Redis) 30초 안에 heartbeat 를 다시 보내면 DB 에는 다시 쓰지 않는다
async fn heartbeat_within_interval_is_not_written_again(app: Arc<TestApp>) {
    let id = app.member().await;
    app.heartbeat(id).await;
    let written = app.column::<Option<DateTime<Utc>>>(id, "last_seen_at").await;

    app.heartbeat(id).await;

    assert_eq!(app.column::<Option<DateTime<Utc>>>(id, "last_seen_at").await, written);
}

/// DB 의 최근 접속이 5분 전이면 오프라인이고 DB 시각을 돌려준다
async fn last_seen_five_minutes_ago_is_offline_with_that_time(app: Arc<TestApp>) {
    let id = app.member().await;
    let five_minutes_ago =
        DateTime::from_timestamp_millis((Utc::now() - TimeDelta::minutes(5)).timestamp_millis()).unwrap();
    sqlx::query("update users set last_seen_at = $1 where id = $2")
        .bind(five_minutes_ago)
        .bind(id)
        .execute(&app.pool)
        .await
        .unwrap();

    let presence = app.presence_of(id, id).await;

    assert_eq!(presence["online"], false);
    assert_eq!(time(&presence["lastSeenAt"]), five_minutes_ago);
}

/// 101명을 한 번에 조회하면 400 이다
async fn presence_of_101_ids_is_400(app: Arc<TestApp>) {
    let ids: Vec<String> = (0..101).map(|_| Uuid::new_v4().to_string()).collect();

    let response = app
        .call("GET", &format!("/users/presence?ids={}", ids.join(",")), Some(&app.token(Uuid::new_v4())), None)
        .await;

    assert_eq!(response.status, 400);
}

// ---------------------------------------------------------------- 차단 관계의 접속 상태

async fn three_online_members(app: &TestApp) -> [Uuid; 3] {
    let mut ids = [Uuid::nil(); 3];
    for id in &mut ids {
        *id = app.member().await;
        app.heartbeat(*id).await;
    }
    ids
}

/// 어느 한쪽이 차단하면 서로에게 오프라인·시각 없음으로 보이고, 다른 회원과 본인에게는 그대로다
async fn blocked_pair_sees_each_other_offline_but_others_and_self_see_online(app: Arc<TestApp>) {
    let [blocker, blocked, stranger] = three_online_members(&app).await;
    app.block(blocker, blocked, true).await;
    app.block(blocker, blocked, true).await;

    for seen in [app.presence_of(blocker, blocked).await, app.presence_of(blocked, blocker).await] {
        assert_eq!(seen["online"], false);
        assert_eq!(seen.get("lastSeenAt"), None);
    }
    assert_eq!(app.presence_of(blocker, stranger).await["online"], true);
    assert_eq!(app.presence_of(blocked, blocked).await["online"], true);
    assert_eq!(app.blocks_of(blocker).await, 1);
}

/// 해제하면 다시 보인다
async fn unblocking_shows_presence_again(app: Arc<TestApp>) {
    let [blocker, blocked, _] = three_online_members(&app).await;
    app.block(blocker, blocked, true).await;

    app.block(blocker, blocked, false).await;

    let seen = app.presence_of(blocker, blocked).await;
    assert_eq!(seen["online"], true);
    assert!(seen.get("lastSeenAt").is_some());
}

/// 차단 관계인 회원이 보관되면 그 회원이 낀 차단 사본이 모두 지워진다
async fn archived_user_blocks_are_deleted(app: Arc<TestApp>) {
    let withdrawn = app.member().await;
    let (other, blocker) = (app.member().await, app.member().await);
    app.block(withdrawn, other, true).await;
    app.block(blocker, withdrawn, true).await;
    app.user.service().withdraw(withdrawn, Withdraw::default()).await.unwrap();
    app.withdrawn_days_ago(withdrawn, 100).await;

    app.archive().await;

    assert_eq!(app.blocks_of(withdrawn).await, 0);
}

// ---------------------------------------------------------------- 접속 상태 숨기기

/// 일반 회원이 켜면 403, 끄면 204 이며 꺼진 채로 남는다
async fn normal_user_cannot_hide_but_can_show(app: Arc<TestApp>) {
    let id = app.member().await;

    let statuses = [app.hide_online(id, "PUT").await.status, app.hide_online(id, "DELETE").await.status];

    assert_eq!(statuses, [403, 204]);
    assert_eq!(app.me(id).await.json()["hideOnline"], false);
}

/// 프리미엄 회원이 두 번 켜면 모두 204 이고 남에게는 오프라인·시각 없음으로, 본인에게는 그대로 보인다
async fn premium_user_hides_from_others_but_not_self(app: Arc<TestApp>) {
    let id = app.member().await;
    let other = app.member().await;
    app.premium(id, "PUT").await;

    let statuses = [app.hide_online(id, "PUT").await.status, app.hide_online(id, "PUT").await.status];
    app.heartbeat(id).await;

    assert_eq!(statuses, [204, 204]);
    assert_eq!(app.me(id).await.json()["hideOnline"], true);
    let seen = app.presence_of(id, other).await;
    assert_eq!((seen["online"].as_bool(), seen.get("lastSeenAt")), (Some(false), None));
    let own = app.presence_of(id, id).await;
    assert_eq!(own["online"], true);
    assert!(own.get("lastSeenAt").is_some());
}

/// 켰다가 두 번 끄면 모두 204 이고 남에게 다시 보인다
async fn hiding_then_showing_twice_shows_again(app: Arc<TestApp>) {
    let id = app.member().await;
    app.premium(id, "PUT").await;
    app.hide_online(id, "PUT").await;

    let statuses = [app.hide_online(id, "DELETE").await.status, app.hide_online(id, "DELETE").await.status];
    app.heartbeat(id).await;

    assert_eq!(statuses, [204, 204]);
    assert_eq!(app.presence_of(id, Uuid::new_v4()).await["online"], true);
}

/// 켜 둔 채로 프리미엄이 빠지면 꺼진 것으로 바뀌어 남에게 다시 보이고, 다시 프리미엄이 돼도 꺼져 있다
async fn losing_premium_turns_hiding_off_and_it_stays_off(app: Arc<TestApp>) {
    let id = app.member().await;
    app.premium(id, "PUT").await;
    app.hide_online(id, "PUT").await;

    app.premium(id, "DELETE").await;
    app.heartbeat(id).await;

    assert_eq!(app.me(id).await.json()["hideOnline"], false);
    assert_eq!(app.presence_of(id, Uuid::new_v4()).await["online"], true);
    app.premium(id, "PUT").await;
    assert_eq!(app.me(id).await.json()["hideOnline"], false);
}

/// (Kotlin: 캐시가 비어 있을 때) 켠 회원을 조회하면 DB 값으로 숨긴다
async fn hide_online_is_read_from_database(app: Arc<TestApp>) {
    let id = app.member().await;
    app.heartbeat(id).await;
    sqlx::query("update users set hide_online = true where id = $1").bind(id).execute(&app.pool).await.unwrap();

    let seen = app.presence_of(id, Uuid::new_v4()).await;

    assert_eq!((seen["online"].as_bool(), seen.get("lastSeenAt")), (Some(false), None));
}

// ---------------------------------------------------------------- Supabase 회원 상태 동기화

/// 탈퇴하고 취소한 뒤 보관되면 service_role 키로 app_metadata.user_status 를 순서대로 기록하고 보관되면 지운다
async fn status_changes_are_written_to_supabase_in_order_and_cleared_on_archive(app: Arc<TestApp>) {
    let id = app.member().await;
    app.withdraw(id, None).await;
    app.call("POST", "/users/me/cancel-withdraw", Some(&app.token(id)), None).await;
    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();
    app.withdrawn_days_ago(id, 100).await;

    app.archive().await;

    let mut expected = strings(&["WITHDRAWN", "ACTIVE", "WITHDRAWN"]);
    expected.push(None);
    eventually(expected, || async { app.auth_values(id, "user_status") }).await;
}

/// (추가) Supabase 기록이 실패하면 발행하지 않고 다음 주기에 다시 보낸다
async fn failed_supabase_write_is_retried(app: Arc<TestApp>) {
    let id = app.member().await;
    app.supabase.fail_admin_for(id, true);

    app.withdraw(id, None).await;
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let unpublished = app.outboxes(id).await.into_iter().filter(|(_, _, published)| !published).count();
    app.supabase.fail_admin_for(id, false);

    assert_eq!(unpublished, 1);
    eventually(strings(&["WITHDRAWN"]), || async { app.auth_values(id, "user_status") }).await;
    eventually(vec![true], || async { app.outboxes(id).await.into_iter().map(|(_, _, p)| p).collect::<Vec<_>>() })
        .await;
}

// ---------------------------------------------------------------- 회원 정지

/// 운영자가 7일 정지하면 201 이고 SUSPENDED 가 되며 이력과 상태 이벤트·Supabase 기록이 남는다
async fn admin_suspends_for_7_days_with_history_event_and_supabase(app: Arc<TestApp>) {
    let id = app.member().await;

    let response = app.suspend(id, r#"{"reason":"사기 신고 확인","days":7}"#).await;

    assert_eq!(response.status, 201);
    assert_eq!(response.json()["actorId"], app.admin.to_string());
    assert_eq!(response.json()["userId"], id.to_string());
    assert_eq!(app.column::<String>(id, "status").await, "SUSPENDED");
    let ends_at = app.suspensions(id).await[0].ends_at.unwrap();
    assert_eq!((ends_at - Utc::now()).num_days(), 6);
    eventually(vec![UserStatus::Suspended], || async { app.status_events(id) }).await;
    eventually(strings(&["SUSPENDED"]), || async { app.auth_values(id, "user_status") }).await;
}

/// 정지된 회원은 자기 정지 기간을 조회할 수 있지만 로그인은 403 이다
async fn suspended_user_sees_end_time_but_login_is_403(app: Arc<TestApp>) {
    let id = app.member().await;
    app.suspend(id, r#"{"reason":"사기 신고 확인","days":7}"#).await;

    let me = app.me(id).await;

    assert_eq!(me.status, 200);
    assert_eq!(me.json()["status"], "SUSPENDED");
    assert_eq!(time(&me.json()["suspendedUntil"]), app.suspensions(id).await[0].ends_at.unwrap());
    assert_eq!(app.login(id).await.status, 403);
}

/// (추가) 정지 회원은 GET /users/me 만 되고 다른 /users/** 는 403 이다(정지 토큰이어도 같다)
async fn suspended_user_can_only_read_me(app: Arc<TestApp>) {
    let id = app.member().await;
    app.suspend(id, r#"{"reason":"스팸"}"#).await;
    let token = app.token_with(&id.to_string(), None, None, Some("SUSPENDED"));

    let statuses = [
        app.call("GET", "/users/me", Some(&token), None).await.status,
        app.call("PUT", "/users/me/fcm", Some(&token), Some(r#"{"token":"fcm-1"}"#)).await.status,
        app.call("GET", "/users/me/agreements", Some(&token), None).await.status,
        app.call("PUT", "/users/me/presence", Some(&token), None).await.status,
        app.call("DELETE", "/users/me", Some(&token), None).await.status,
    ];

    assert_eq!(statuses, [200, 403, 403, 403, 403]);
}

/// 운영자가 아니거나 정지·탈퇴한 운영자가 정지하면 모두 403 이고 정지되지 않는다
async fn non_admin_or_inactive_admin_cannot_suspend(app: Arc<TestApp>) {
    let id = app.member().await;
    let body = r#"{"reason":"사기 신고 확인"}"#;
    let premium = app.token_with(&Uuid::new_v4().to_string(), None, Some("PREMIUM"), Some("ACTIVE"));

    let statuses = [
        app.suspend_by(id, body, &app.token(Uuid::new_v4())).await.status,
        app.suspend_by(id, body, &premium).await.status,
        app.suspend_by(id, body, &app.admin_token("SUSPENDED")).await.status,
        app.suspend_by(id, body, &app.admin_token("WITHDRAWN")).await.status,
        app.call("GET", &format!("/admin/users/{id}/suspensions"), Some(&app.admin_token("SUSPENDED")), None)
            .await
            .status,
    ];

    assert_eq!(statuses, [403, 403, 403, 403, 403]);
    assert_eq!(app.column::<String>(id, "status").await, "ACTIVE");
}

/// 자기 자신, 운영자, 없는 회원을 정지하거나 사유·기간이 잘못되면 400, 403, 404, 400, 400, 400 이다
async fn invalid_suspensions_are_rejected(app: Arc<TestApp>) {
    let target = app.member().await;
    let other_admin = app.member().await;
    sqlx::query("update users set role = 'ADMIN' where id = $1").bind(other_admin).execute(&app.pool).await.unwrap();
    let valid = r#"{"reason":"사기 신고 확인"}"#;

    let statuses = [
        app.suspend(app.admin, valid).await.status,
        app.suspend(other_admin, valid).await.status,
        app.suspend(Uuid::new_v4(), valid).await.status,
        app.suspend(target, r#"{"reason":" "}"#).await.status,
        app.suspend(target, &json!({ "reason": "x".repeat(501) }).to_string()).await.status,
        app.suspend(target, r#"{"reason":"사기","days":0}"#).await.status,
    ];

    assert_eq!(statuses, [400, 403, 404, 400, 400, 400]);
    assert!(app.suspensions(target).await.is_empty());
}

/// 짧은 정지 중에 무기한 정지가 겹치고 짧은 정지가 끝나면 이력은 둘이고 끝난 이력만 닫히며 회원은 계속 정지다
async fn overlapping_suspensions_keep_user_suspended_after_short_one_ends(app: Arc<TestApp>) {
    let id = app.member().await;
    app.suspend(id, r#"{"reason":"1차","days":1}"#).await;
    app.suspend(id, r#"{"reason":"2차"}"#).await;
    app.expire_suspensions(id).await;

    app.user.service().release_expired_suspensions(Utc::now()).await.unwrap();

    let suspensions = app.suspensions(id).await;
    assert_eq!(suspensions.iter().map(|s| s.reason.as_str()).collect::<Vec<_>>(), ["1차", "2차"]);
    assert_eq!(suspensions.iter().map(|s| s.released_at.is_some()).collect::<Vec<_>>(), [true, false]);
    assert_eq!(app.column::<String>(id, "status").await, "SUSPENDED");
    assert_eq!(app.me(id).await.json().get("suspendedUntil"), None);
}

/// 기간 정지가 끝나면 스케줄러가 해제하고 ACTIVE 이벤트를 낸다
async fn expired_suspension_is_released_with_active_event(app: Arc<TestApp>) {
    let id = app.member().await;
    app.suspend(id, r#"{"reason":"스팸","days":3}"#).await;
    app.expire_suspensions(id).await;

    app.user.service().release_expired_suspensions(Utc::now()).await.unwrap();

    assert_eq!(app.column::<String>(id, "status").await, "ACTIVE");
    let suspension = &app.suspensions(id).await[0];
    assert_eq!(suspension.release_actor_id, None);
    assert!(suspension.released_at.is_some());
    eventually(vec![UserStatus::Suspended, UserStatus::Active], || async { app.status_events(id) }).await;
    eventually(strings(&["SUSPENDED", "ACTIVE"]), || async { app.auth_values(id, "user_status") }).await;
}

/// 운영자가 해제하면 204 이고 열린 이력이 모두 닫히며 ACTIVE 가 되고, 다시 해제해도 204 다
async fn admin_unsuspend_closes_all_and_activates(app: Arc<TestApp>) {
    let id = app.member().await;
    app.suspend(id, r#"{"reason":"1차","days":30}"#).await;
    app.suspend(id, r#"{"reason":"2차"}"#).await;
    let token = app.admin_token("ACTIVE");
    let path = format!("/admin/users/{id}/suspensions");

    let response = app.call("DELETE", &path, Some(&token), None).await;
    let again = app.call("DELETE", &path, Some(&token), None).await;
    let history = app.call("GET", &path, Some(&token), None).await.json();

    assert_eq!((response.status, again.status), (204, 204));
    assert_eq!(app.column::<String>(id, "status").await, "ACTIVE");
    let actors: Vec<Option<Uuid>> = app.suspensions(id).await.iter().map(|s| s.release_actor_id).collect();
    assert_eq!(actors, [Some(app.admin), Some(app.admin)]);
    let reasons: Vec<&str> = history.as_array().unwrap().iter().map(|s| s["reason"].as_str().unwrap()).collect();
    assert_eq!(reasons, ["2차", "1차"]);
}

/// 탈퇴한 회원을 정지하고 탈퇴를 취소하면 정지 이력만 남고 탈퇴 상태를 유지하다가 취소하면 SUSPENDED 로 돌아간다
async fn suspending_withdrawn_user_returns_suspended_on_cancel(app: Arc<TestApp>) {
    let id = app.member().await;
    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();

    let response = app.suspend(id, r#"{"reason":"사기 신고 확인"}"#).await;
    let withdrawn_status = app.column::<String>(id, "status").await;
    let cancelled = app.call("POST", "/users/me/cancel-withdraw", Some(&app.token(id)), None).await;

    assert_eq!(response.status, 201);
    assert_eq!(withdrawn_status, "WITHDRAWN");
    assert_eq!(cancelled.json()["status"], "SUSPENDED");
    assert_eq!(app.column::<String>(id, "status").await, "SUSPENDED");
    eventually(vec![UserStatus::Withdrawn, UserStatus::Suspended], || async { app.status_events(id) }).await;
}

/// 정지 이력이 있는 탈퇴 회원이 보관되면 회원은 지워져도 정지 이력은 남는다
async fn suspension_history_survives_archive(app: Arc<TestApp>) {
    let id = app.member().await;
    let token = app.admin_token("ACTIVE");
    app.suspend(id, r#"{"reason":"사기","days":1}"#).await;
    app.call("DELETE", &format!("/admin/users/{id}/suspensions"), Some(&token), None).await;
    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();
    app.withdrawn_days_ago(id, 100).await;

    app.archive().await;

    assert_eq!(app.count(id).await, 0);
    assert_eq!(app.suspensions(id).await.len(), 1);
    let history = app.call("GET", &format!("/admin/users/{id}/suspensions"), Some(&token), None).await.json();
    assert_eq!(history.as_array().unwrap().len(), 1);
}

// ---------------------------------------------------------------- 프리미엄 지정

/// 운영자가 프리미엄을 두 번 주고 두 번 빼면 모두 204 이고 바뀔 때만 롤 이벤트와 Supabase user_role 기록이 남는다
async fn premium_given_and_removed_twice_emits_only_changes(app: Arc<TestApp>) {
    let id = app.member().await;

    let mut statuses = Vec::new();
    for method in ["PUT", "PUT", "DELETE", "DELETE"] {
        statuses.push(app.premium(id, method).await.status);
    }

    assert_eq!(statuses, [204, 204, 204, 204]);
    assert_eq!(app.column::<String>(id, "role").await, "NORMAL");
    eventually(vec![UserRole::Premium, UserRole::Normal], || async { app.role_events(id) }).await;
    eventually(strings(&["PREMIUM", "NORMAL"]), || async { app.auth_values(id, "user_role") }).await;
}

/// 프리미엄을 주면 DB 롤이 PREMIUM 이 된다
async fn premium_sets_role_in_database(app: Arc<TestApp>) {
    let id = app.member().await;

    app.premium(id, "PUT").await;

    assert_eq!(app.column::<String>(id, "role").await, "PREMIUM");
}

/// 운영자가 아니거나, 대상이 운영자이거나 없는 회원이면 403, 403, 403, 404 이고 롤은 그대로다
async fn premium_by_non_admin_or_for_admin_or_missing_is_rejected(app: Arc<TestApp>) {
    let id = app.member().await;
    let admin_target = app.member().await;
    sqlx::query("update users set role = 'ADMIN' where id = $1").bind(admin_target).execute(&app.pool).await.unwrap();

    let statuses = [
        app.premium_by(id, "PUT", &app.token(Uuid::new_v4())).await.status,
        app.premium(admin_target, "PUT").await.status,
        app.premium(admin_target, "DELETE").await.status,
        app.premium(Uuid::new_v4(), "PUT").await.status,
    ];

    assert_eq!(statuses, [403, 403, 403, 404]);
    assert_eq!(app.column::<String>(id, "role").await, "NORMAL");
    assert_eq!(app.column::<String>(admin_target, "role").await, "ADMIN");
    assert!(app.outboxes(admin_target).await.iter().all(|(topic, _, _)| topic != "user.role-changed"));
}

/// 프리미엄 회원이 탈퇴 뒤 보관되면 Supabase 의 user_status 와 user_role 을 함께 지운다
async fn archived_premium_user_clears_status_and_role_in_supabase(app: Arc<TestApp>) {
    let id = app.member().await;
    app.premium(id, "PUT").await;
    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();
    app.withdrawn_days_ago(id, 100).await;

    app.archive().await;

    let cleared = json!({ "user_status": null, "user_role": null });
    eventually(Some(cleared), || async { app.auth_metadata(id).last().cloned() }).await;
}

// ---------------------------------------------------------------- 회원 상태 변경 outbox

/// 탈퇴하고 다시 취소하면 두 이벤트가 같은 토픽에 회원 id 키로 순서대로 발행되고 발행 시각이 기록된다
async fn withdraw_and_cancel_publish_two_events_in_order(app: Arc<TestApp>) {
    let id = app.member().await;
    app.withdraw(id, None).await;

    app.user.service().cancel_withdraw(id).await.unwrap();

    eventually(vec![UserStatus::Withdrawn, UserStatus::Active], || async { app.status_events(id) }).await;
    let expected = vec![("user.status-changed".to_owned(), true), ("user.status-changed".to_owned(), true)];
    eventually(expected, || async {
        app.outboxes(id).await.into_iter().map(|(topic, _, published)| (topic, published)).collect::<Vec<_>>()
    })
    .await;
}

/// 이미 탈퇴한 회원이 다시 탈퇴하면 아무것도 바꾸지 않고 상태 outbox 는 처음 탈퇴의 한 건뿐이다
async fn withdrawing_again_queues_no_more_status_events(app: Arc<TestApp>) {
    let id = app.member().await;
    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();

    app.user.service().withdraw(id, Withdraw::default()).await.unwrap();

    assert_eq!(app.column::<String>(id, "status").await, "WITHDRAWN");
    let statuses = app.outboxes(id).await.into_iter().filter(|(topic, _, _)| topic == "user.status-changed").count();
    assert_eq!(statuses, 1);
}
