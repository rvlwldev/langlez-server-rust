use langlez_share::config;

/// profile 설정.
#[derive(Debug, Clone)]
pub struct Config {
    /// 첨부 공개 URL 앞부분(attachment 의 `ATTACHMENT_PUBLIC_BASE_URL` 과 같은 값). 사진·음성 URL 이 `<이 값>/profile/` 로 시작해야 한다.
    pub attachment_base_url: String,
}

impl Config {
    /// `PROFILE_ATTACHMENT_BASE_URL`(기본 로컬 MinIO 버킷)에서 읽는다.
    pub fn from_env() -> Self {
        Self {
            attachment_base_url: config::or("PROFILE_ATTACHMENT_BASE_URL", "http://localhost:9000/langlez-attachments"),
        }
    }
}
