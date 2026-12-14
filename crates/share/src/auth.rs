//! Supabase JWT 인증.
//!
//! - 발급자는 `<SUPABASE_URL>/auth/v1`, 공개 키는 `<발급자>/.well-known/jwks.json` 이다.
//! - 서명은 ES256·RS256 만 받고 `iss`, `aud`(`authenticated`), `exp`·`nbf`(60초 여유)를 검증한다. `aud` 검증이 익명 키 토큰을 막는다.
//! - `sub` 가 회원 id(UUID)다. UUID 가 아니면 401 이다.
//! - `app_metadata.user_status` 가 없거나 `ACTIVE` 면 활동 회원이다. `app_metadata.user_role` 이 롤이다(없거나 모르는 값이면 `NORMAL`).
//!   두 값은 user 도메인이 Supabase Admin API 로 기록한다. 앱이 세션을 갱신해야 새 값이 토큰에 들어간다.
//!
//! 핸들러는 인자로 받는 추출기로 누가 부를 수 있는지 정한다(경로 규칙이 아니다). 인증이 필요 없는 핸들러는 받지 않는다.
//! - [`User`]: 활동 회원. 대부분의 API. 정지·탈퇴 토큰은 403 이다.
//! - [`Authenticated`]: 상태와 관계없이 토큰만 맞으면 된다. 정지·탈퇴 회원이 자기 상태를 보거나 탈퇴를 취소하는 `/users/**` 만 쓴다.
//!   그 안의 규칙(정지면 `GET /users/me` 만 등)은 user 도메인이 DB 상태로 정한다.
//! - [`Admin`]: 활동 회원이면서 롤이 `ADMIN`. `/admin/**` 이 쓴다. 아니면 403 이다.
//!
//! JWKS 는 처음 쓸 때 받아 5분 동안 두고, 모르는 `kid` 가 오면 30초에 한 번까지 다시 받는다.

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::FromRequestParts;
use axum::http::header::AUTHORIZATION;
use axum::http::request::Parts;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use serde::Deserialize;
use tokio::sync::{Mutex, RwLock};
use uuid::Uuid;

use crate::web::AppError;

const AUDIENCE: &str = "authenticated";
const ACTIVE: &str = "ACTIVE";
const CACHE_TTL: Duration = Duration::from_secs(5 * 60);
const REFRESH_COOLDOWN: Duration = Duration::from_secs(30);

/// 회원 롤. 토큰의 `app_metadata.user_role` 이자 user 도메인 `users.role` 값이다.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Role {
    #[default]
    Normal,
    Premium,
    Admin,
}

impl Role {
    /// 프리미엄 혜택을 받는지. 운영자도 받는다.
    pub fn is_premium(self) -> bool {
        self != Self::Normal
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "NORMAL",
            Self::Premium => "PREMIUM",
            Self::Admin => "ADMIN",
        }
    }

    /// 대문자 이름을 읽는다. 모르는 값은 `None` 이다.
    pub fn parse(value: &str) -> Option<Self> {
        [Self::Normal, Self::Premium, Self::Admin].into_iter().find(|role| role.as_str() == value)
    }
}

/// 토큰을 검증한 회원(상태와 관계없음).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authenticated {
    pub id: Uuid,
    pub role: Role,
    /// `user_status` 가 없거나 `ACTIVE` 다.
    pub active: bool,
    /// 토큰의 `email`. 첫 로그인 때 회원을 만들며 쓴다.
    pub email: Option<String>,
}

/// 인증된 활동 회원.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct User {
    pub id: Uuid,
    pub role: Role,
}

/// 인증된 활동 운영자.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Admin {
    pub id: Uuid,
}

impl TryFrom<Authenticated> for User {
    type Error = AppError;

    fn try_from(authenticated: Authenticated) -> Result<Self, AppError> {
        if !authenticated.active {
            return Err(AppError::forbidden());
        }
        Ok(Self { id: authenticated.id, role: authenticated.role })
    }
}

impl TryFrom<Authenticated> for Admin {
    type Error = AppError;

    fn try_from(authenticated: Authenticated) -> Result<Self, AppError> {
        if !authenticated.active || authenticated.role != Role::Admin {
            return Err(AppError::forbidden());
        }
        Ok(Self { id: authenticated.id })
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Authenticated {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let authenticator = parts.extensions.get::<Arc<Authenticator>>().cloned().ok_or_else(|| {
            AppError::internal(anyhow::anyhow!(
                "Authenticator extension 이 없다. web::finish 로 라우터를 감쌌는지 확인"
            ))
        })?;
        let token = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or_else(AppError::unauthorized)?;
        authenticator.authenticate(token.trim()).await
    }
}

impl<S: Send + Sync> FromRequestParts<S> for User {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Authenticated::from_request_parts(parts, state).await?.try_into()
    }
}

impl<S: Send + Sync> FromRequestParts<S> for Admin {
    type Rejection = AppError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        Authenticated::from_request_parts(parts, state).await?.try_into()
    }
}

#[derive(Deserialize)]
struct Claims {
    sub: String,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    app_metadata: AppMetadata,
}

#[derive(Deserialize, Default)]
struct AppMetadata {
    #[serde(default)]
    user_status: Option<String>,
    #[serde(default)]
    user_role: Option<String>,
}

struct CachedKeys {
    keys: Vec<(Option<String>, DecodingKey)>,
    fetched_at: Instant,
}

/// JWKS 로 Supabase 토큰을 검증한다. 앱에 하나만 두고 [`crate::web::finish`] 에 넘긴다.
pub struct Authenticator {
    issuer: String,
    jwks_url: String,
    http: reqwest::Client,
    cache: RwLock<Option<CachedKeys>>,
    refreshing: Mutex<()>,
}

impl Authenticator {
    pub fn new(supabase_url: &str) -> Self {
        let issuer = format!("{}/auth/v1", supabase_url.trim_end_matches('/'));
        Self {
            jwks_url: format!("{issuer}/.well-known/jwks.json"),
            issuer,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("HTTP 클라이언트를 만들 수 없다"),
            cache: RwLock::new(None),
            refreshing: Mutex::new(()),
        }
    }

    /// 토큰을 검증한다. 실패하면 401 이다. 상태·롤 확인은 [`User`]·[`Admin`] 이 한다.
    pub async fn authenticate(&self, token: &str) -> Result<Authenticated, AppError> {
        let header = jsonwebtoken::decode_header(token).map_err(|_| AppError::unauthorized())?;
        if !matches!(header.alg, Algorithm::ES256 | Algorithm::RS256) {
            return Err(AppError::unauthorized());
        }

        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&[AUDIENCE]);
        validation.set_required_spec_claims(&["exp", "sub"]);
        validation.validate_nbf = true;

        let keys = self.keys_for(header.kid.as_deref(), header.alg).await?;
        let claims = keys
            .iter()
            .find_map(|key| jsonwebtoken::decode::<Claims>(token, key, &validation).ok())
            .ok_or_else(AppError::unauthorized)?
            .claims;

        let id = Uuid::parse_str(&claims.sub).map_err(|_| AppError::unauthorized())?;
        Ok(Authenticated {
            id,
            role: claims.app_metadata.user_role.as_deref().and_then(Role::parse).unwrap_or_default(),
            active: matches!(claims.app_metadata.user_status.as_deref(), None | Some(ACTIVE)),
            email: claims.email,
        })
    }

    async fn keys_for(&self, kid: Option<&str>, alg: Algorithm) -> Result<Vec<DecodingKey>, AppError> {
        let stale = self.cache.read().await.as_ref().is_none_or(|c| c.fetched_at.elapsed() > CACHE_TTL);
        if stale {
            self.refresh(CACHE_TTL).await?;
        }
        let found = self.matching(kid, alg).await;
        if !found.is_empty() {
            return Ok(found);
        }
        self.refresh(REFRESH_COOLDOWN).await?;
        Ok(self.matching(kid, alg).await)
    }

    async fn matching(&self, kid: Option<&str>, alg: Algorithm) -> Vec<DecodingKey> {
        let cache = self.cache.read().await;
        cache
            .iter()
            .flat_map(|c| &c.keys)
            .filter(|(key_id, key)| key.family() == alg.family() && (kid.is_none() || key_id.as_deref() == kid))
            .map(|(_, key)| key.clone())
            .collect()
    }

    /// 받은 적이 없거나 받은 지 `min_age` 가 지났으면 JWKS 를 다시 받는다. 동시에 여러 요청이 와도 한 번만 받는다.
    async fn refresh(&self, min_age: Duration) -> Result<(), AppError> {
        let _guard = self.refreshing.lock().await;
        if self.cache.read().await.as_ref().is_some_and(|c| c.fetched_at.elapsed() < min_age) {
            return Ok(());
        }

        let set: JwkSet = async { self.http.get(&self.jwks_url).send().await?.error_for_status()?.json().await }
            .await
            .map_err(|error: reqwest::Error| AppError::internal(anyhow::anyhow!("JWKS 를 받을 수 없다: {error}")))?;
        let keys = set
            .keys
            .iter()
            .filter_map(|jwk| DecodingKey::from_jwk(jwk).ok().map(|key| (jwk.common.key_id.clone(), key)))
            .collect();
        *self.cache.write().await = Some(CachedKeys { keys, fetched_at: Instant::now() });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use langlez_test_support::supabase::Supabase;
    use serde_json::{Value, json};

    use super::*;

    async fn verify(supabase: &Supabase, token: &str) -> Result<Authenticated, u16> {
        Authenticator::new(&supabase.url).authenticate(token).await.map_err(|error| error.status().as_u16())
    }

    fn with_metadata(supabase: &Supabase, id: Uuid, metadata: Value) -> String {
        let mut claims = supabase.claims(id);
        claims["app_metadata"] = metadata;
        supabase.sign(&claims)
    }

    #[tokio::test]
    async fn valid_token_gives_active_normal_user() {
        let supabase = Supabase::start().await.unwrap();
        let id = Uuid::new_v4();

        let user = verify(&supabase, &supabase.token(id)).await.unwrap();

        assert_eq!(user, Authenticated { id, role: Role::Normal, active: true, email: None });
        assert_eq!(User::try_from(user).unwrap(), User { id, role: Role::Normal });
    }

    #[tokio::test]
    async fn wrong_audience_issuer_or_expired_token_is_401() {
        let supabase = Supabase::start().await.unwrap();
        let id = Uuid::new_v4();
        let mut anonymous = supabase.claims(id);
        anonymous["aud"] = json!("anon");
        let mut other_issuer = supabase.claims(id);
        other_issuer["iss"] = json!("http://other/auth/v1");
        let mut expired = supabase.claims(id);
        expired["exp"] = json!(1);

        for claims in [anonymous, other_issuer, expired] {
            assert_eq!(verify(&supabase, &supabase.sign(&claims)).await, Err(401), "{claims}");
        }
        assert_eq!(verify(&supabase, "not-a-jwt").await, Err(401));
    }

    #[tokio::test]
    async fn token_with_tampered_payload_is_401() {
        let supabase = Supabase::start().await.unwrap();
        let mine = supabase.token(Uuid::new_v4());
        let other = supabase.token(Uuid::new_v4());
        let (_, other_payload) = other.split_once('.').unwrap();
        let (header, rest) = mine.split_once('.').unwrap();
        let (_, signature) = rest.split_once('.').unwrap();
        let other_payload = other_payload.split_once('.').unwrap().0;

        let tampered = format!("{header}.{other_payload}.{signature}");

        assert_eq!(verify(&supabase, &tampered).await, Err(401));
    }

    #[tokio::test]
    async fn non_uuid_subject_is_401() {
        let supabase = Supabase::start().await.unwrap();

        assert_eq!(verify(&supabase, &supabase.token("not-a-uuid")).await, Err(401));
    }

    #[tokio::test]
    async fn user_status_other_than_active_is_403_for_user_but_passes_authentication() {
        let supabase = Supabase::start().await.unwrap();
        let id = Uuid::new_v4();
        let active = with_metadata(&supabase, id, json!({ "user_status": "ACTIVE" }));
        let suspended = with_metadata(&supabase, id, json!({ "user_status": "SUSPENDED" }));

        assert!(User::try_from(verify(&supabase, &active).await.unwrap()).is_ok());
        let suspended = verify(&supabase, &suspended).await.unwrap();
        assert!(!suspended.active);
        assert_eq!(User::try_from(suspended).unwrap_err().status().as_u16(), 403);
    }

    #[tokio::test]
    async fn role_and_email_are_read_and_unknown_role_is_normal() {
        let supabase = Supabase::start().await.unwrap();
        let id = Uuid::new_v4();
        let mut claims = supabase.claims(id);
        claims["email"] = json!("a@example.com");
        claims["app_metadata"] = json!({ "user_role": "PREMIUM" });

        let premium = verify(&supabase, &supabase.sign(&claims)).await.unwrap();
        let unknown = verify(&supabase, &with_metadata(&supabase, id, json!({ "user_role": "OWNER" }))).await.unwrap();

        assert_eq!((premium.role, premium.email.as_deref()), (Role::Premium, Some("a@example.com")));
        assert!(premium.role.is_premium());
        assert_eq!(unknown.role, Role::Normal);
    }

    #[tokio::test]
    async fn admin_needs_admin_role_and_active_status() {
        let supabase = Supabase::start().await.unwrap();
        let id = Uuid::new_v4();
        let admin = |metadata| async {
            Admin::try_from(verify(&supabase, &with_metadata(&supabase, id, metadata)).await.unwrap())
        };

        assert_eq!(admin(json!({ "user_role": "ADMIN" })).await.unwrap(), Admin { id });
        assert!(admin(json!({ "user_role": "ADMIN", "user_status": "ACTIVE" })).await.is_ok());
        for metadata in [
            json!({ "user_role": "PREMIUM" }),
            json!({}),
            json!({ "user_role": "ADMIN", "user_status": "SUSPENDED" }),
            json!({ "user_role": "ADMIN", "user_status": "WITHDRAWN" }),
        ] {
            assert_eq!(admin(metadata.clone()).await.unwrap_err().status().as_u16(), 403, "{metadata}");
        }
    }
}
