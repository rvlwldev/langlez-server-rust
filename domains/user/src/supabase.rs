//! Supabase Admin API. 회원 상태·롤을 `app_metadata` 에 기록해 다음 토큰부터 [`langlez_share::auth`] 가 읽게 한다.

use std::time::Duration;

use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::config::Config;

/// 토큰 `app_metadata` 의 상태 키.
pub const STATUS: &str = "user_status";
/// 토큰 `app_metadata` 의 롤 키.
pub const ROLE: &str = "user_role";

pub struct SupabaseAdmin {
    users_url: String,
    service_role_key: String,
    http: reqwest::Client,
}

impl SupabaseAdmin {
    pub fn new(config: &Config) -> Self {
        Self {
            users_url: format!("{}/auth/v1/admin/users", config.supabase_url.trim_end_matches('/')),
            service_role_key: config.service_role_key.clone(),
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .expect("HTTP 클라이언트를 만들 수 없다"),
        }
    }

    /// `app_metadata` 의 키들을 바꾼다. Supabase 가 키 단위로 합치므로 넘긴 키만 바뀐다(값이 null 이면 지운다).
    /// 없는 사용자(404)는 성공으로 친다. 그 밖의 실패는 `Err` 라 이벤트를 다시 받는다.
    pub async fn update_app_metadata(&self, user_id: Uuid, metadata: Map<String, Value>) -> anyhow::Result<()> {
        let response = self
            .http
            .put(format!("{}/{user_id}", self.users_url))
            .header("apikey", &self.service_role_key)
            .bearer_auth(&self.service_role_key)
            .json(&json!({ "app_metadata": metadata }))
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        response.error_for_status()?;
        Ok(())
    }
}
