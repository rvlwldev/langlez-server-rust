use std::fmt;

use langlez_share::config;

/// 스토리지 설정. 기본값은 로컬 MinIO(`docker/minio.yml`)이고 운영은 Cloudflare R2 다.
#[derive(Clone)]
pub struct Config {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub access_key: String,
    pub secret_key: String,
    /// 최종 key 앞에 붙여 공개 URL 을 만든다.
    pub public_base_url: String,
    pub path_style: bool,
}

impl Config {
    /// `ATTACHMENT_*` 환경변수에서 읽는다.
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            endpoint: config::or("ATTACHMENT_ENDPOINT", "http://localhost:9000"),
            region: config::or("ATTACHMENT_REGION", "us-east-1"),
            bucket: config::or("ATTACHMENT_BUCKET", "langlez-attachments"),
            access_key: config::or("ATTACHMENT_ACCESS_KEY", "langlez"),
            secret_key: config::or("ATTACHMENT_SECRET_KEY", "langlez-local"),
            public_base_url: config::or("ATTACHMENT_PUBLIC_BASE_URL", "http://localhost:9000/langlez-attachments"),
            path_style: config::parse_or("ATTACHMENT_PATH_STYLE", true)?,
        })
    }

    pub fn public_url(&self, object_key: &str) -> String {
        format!("{}/{object_key}", self.public_base_url.trim_end_matches('/'))
    }

    /// 공개 URL 을 objectKey 로 바꾼다. 이 버킷의 URL 이 아니면 `None` 이다.
    pub fn object_key_of<'a>(&self, url: &'a str) -> Option<&'a str> {
        url.strip_prefix(self.public_base_url.trim_end_matches('/'))?.strip_prefix('/').filter(|key| !key.is_empty())
    }
}

/// 접근 키와 비밀 키는 로그에 찍히지 않게 뺀다.
impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("endpoint", &self.endpoint)
            .field("region", &self.region)
            .field("bucket", &self.bucket)
            .field("public_base_url", &self.public_base_url)
            .field("path_style", &self.path_style)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Config {
        Config {
            endpoint: "https://storage.example.com".into(),
            region: "auto".into(),
            bucket: "attachments".into(),
            access_key: "access-key-value".into(),
            secret_key: "secret-key-value".into(),
            public_base_url: "https://cdn.example.com/".into(),
            path_style: false,
        }
    }

    #[test]
    fn debug_output_hides_keys_but_shows_the_rest() {
        let text = format!("{:?}", config());

        assert!(!text.contains("access-key-value"));
        assert!(!text.contains("secret-key-value"));
        assert!(text.contains("attachments"));
        assert!(text.contains("https://storage.example.com"));
    }

    #[test]
    fn public_url_trims_trailing_slash_of_base_url() {
        assert_eq!(config().public_url("profile/a.jpg"), "https://cdn.example.com/profile/a.jpg");
    }

    #[test]
    fn object_key_is_taken_only_from_this_bucket_url() {
        let config = config();

        assert_eq!(config.object_key_of("https://cdn.example.com/chat/a.jpg"), Some("chat/a.jpg"));
        assert_eq!(config.object_key_of("https://cdn.example.com/staging/chat/a.jpg"), Some("staging/chat/a.jpg"));
        assert_eq!(config.object_key_of("https://other.example.com/chat/a.jpg"), None);
        assert_eq!(config.object_key_of("https://cdn.example.comx/a.jpg"), None);
        assert_eq!(config.object_key_of("https://cdn.example.com/"), None);
    }
}
