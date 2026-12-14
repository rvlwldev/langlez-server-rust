//! 가짜 Supabase.
//!
//! - `<url>/auth/v1/.well-known/jwks.json` 으로 공개 키를 주고 같은 키로 토큰을 만든다.
//! - Admin API `PUT <url>/auth/v1/admin/users/{id}` 를 받아 기록하고 200 을 준다([`Supabase::admin_calls`]).
//!   [`Supabase::fail_admin_for`] 로 정한 회원은 500 을 준다(재시도 확인용).

use std::collections::HashSet;
use std::fmt::Display;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, put};
use jsonwebtoken::jwk::{Jwk, JwkSet};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use serde_json::{Value, json};
use tokio::net::TcpListener;

/// 테스트 전용 ES256 키(P-256). 운영 키와 관계없다.
const PRIVATE_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgomZ9OGJfy6CO1/+K
ahCwxKJnMv5k2QmDcTiJyM22Q0KhRANCAASv19znjaOlh7zW0goycE0Bxqlv6RJT
a4RXyG2obA3wbko5kRROcSL1irIXdWZvYlT85BXHIvXzdouPB8WO7zFA
-----END PRIVATE KEY-----";
const KEY_ID: &str = "test-key";

pub struct Supabase {
    /// 서버 설정 `SUPABASE_URL` 에 넣을 값.
    pub url: String,
    key: EncodingKey,
    admin: Arc<Admin>,
}

/// Admin API 로 받은 요청 하나.
#[derive(Debug, Clone)]
pub struct AdminCall {
    /// 경로의 회원 id.
    pub user_id: String,
    /// `apikey` 헤더.
    pub api_key: Option<String>,
    /// `Authorization` 헤더.
    pub authorization: Option<String>,
    pub body: Value,
}

#[derive(Default)]
struct Admin {
    calls: Mutex<Vec<AdminCall>>,
    failing: Mutex<HashSet<String>>,
}

impl Supabase {
    /// JWKS 서버를 지금 런타임에 띄운다.
    pub async fn start() -> anyhow::Result<Self> {
        let key = EncodingKey::from_ec_pem(PRIVATE_KEY.as_bytes())?;
        let mut jwk = Jwk::from_encoding_key(&key, Algorithm::ES256)?;
        jwk.common.key_id = Some(KEY_ID.to_owned());
        let jwks = serde_json::to_value(JwkSet { keys: vec![jwk] })?;

        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let admin = Arc::new(Admin::default());
        let router = Router::new()
            .route("/auth/v1/.well-known/jwks.json", get(move || async move { axum::Json(jwks) }))
            .route("/auth/v1/admin/users/{id}", put(update_user))
            .with_state(admin.clone());
        tokio::spawn(async move { axum::serve(listener, router).await });
        Ok(Self { url, key, admin })
    }

    /// 그 회원에 대해 받은 Admin API 요청(성공한 것만, 받은 순서).
    pub fn admin_calls(&self, user_id: impl Display) -> Vec<AdminCall> {
        let user_id = user_id.to_string();
        let calls = self.admin.calls.lock().expect("기록 잠금");
        calls.iter().filter(|call| call.user_id == user_id).cloned().collect()
    }

    /// `fail` 이면 그 회원의 Admin API 요청에 500 을 준다(기록하지 않는다).
    pub fn fail_admin_for(&self, user_id: impl Display, fail: bool) {
        let mut failing = self.admin.failing.lock().expect("실패 목록 잠금");
        if fail {
            failing.insert(user_id.to_string());
        } else {
            failing.remove(&user_id.to_string());
        }
    }

    /// `sub` 가 `subject` 인 활동 회원 토큰(10분 유효).
    pub fn token(&self, subject: impl Display) -> String {
        self.sign(&self.claims(subject))
    }

    /// [`Self::token`] 의 기본 claim. 바꿔서 [`Self::sign`] 하면 잘못된 토큰을 만들 수 있다.
    pub fn claims(&self, subject: impl Display) -> Value {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("시계").as_secs();
        json!({
            "sub": subject.to_string(),
            "iss": format!("{}/auth/v1", self.url),
            "aud": "authenticated",
            "iat": now,
            "exp": now + 600,
        })
    }

    pub fn sign(&self, claims: &Value) -> String {
        let header = Header { kid: Some(KEY_ID.to_owned()), ..Header::new(Algorithm::ES256) };
        jsonwebtoken::encode(&header, claims, &self.key).expect("토큰 서명")
    }
}

async fn update_user(
    State(admin): State<Arc<Admin>>,
    Path(user_id): Path<String>,
    headers: HeaderMap,
    body: axum::Json<Value>,
) -> StatusCode {
    if admin.failing.lock().expect("실패 목록 잠금").contains(&user_id) {
        return StatusCode::INTERNAL_SERVER_ERROR;
    }
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok()).map(str::to_owned);
    let call = AdminCall { user_id, api_key: header("apikey"), authorization: header("authorization"), body: body.0 };
    admin.calls.lock().expect("기록 잠금").push(call);
    StatusCode::OK
}
