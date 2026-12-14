use std::fmt;

use langlez_share::config;

/// user 설정. Supabase Admin API 로 `app_metadata` 를 기록하는 데 쓴다.
#[derive(Clone)]
pub struct Config {
    /// 서버 설정과 같은 `SUPABASE_URL`.
    pub supabase_url: String,
    /// Admin API 를 부르는 service_role 키. 로그에 찍지 않는다.
    pub service_role_key: String,
}

impl Config {
    /// `SUPABASE_URL`, `SUPABASE_SERVICE_ROLE_KEY`(둘 다 필수)에서 읽는다.
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            supabase_url: config::required("SUPABASE_URL")?,
            service_role_key: config::required("SUPABASE_SERVICE_ROLE_KEY")?,
        })
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config").field("supabase_url", &self.supabase_url).finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_hides_service_role_key() {
        let config = Config { supabase_url: "http://127.0.0.1:54321".into(), service_role_key: "secret-value".into() };

        let text = format!("{config:?}");

        assert!(text.contains("54321"));
        assert!(!text.contains("secret-value"));
    }
}
