//! 첨부 규칙: 종류·상태·허용 형식, 발급 요청 검증, 파일 이름 자르기. I/O 가 없는 순수 코드다.

use std::time::Duration;

use langlez_share::web::{AppError, AppResult};
use serde::Deserialize;
use uuid::Uuid;

use crate::error;
use crate::signature::Signature;

const MEGABYTE: i64 = 1024 * 1024;
const MAX_FILE_NAME_LENGTH: usize = 255;

/// 첨부를 받는 도메인. 대문자로만 받는다.
pub const SOURCES: [&str; 3] = ["PROFILE", "CHAT", "FEED"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Kind {
    Image,
    Video,
    Audio,
}

impl Kind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Image => "IMAGE",
            Self::Video => "VIDEO",
            Self::Audio => "AUDIO",
        }
    }

    pub fn max_file_count(self) -> usize {
        match self {
            Self::Image | Self::Video => 10,
            Self::Audio => 1,
        }
    }

    pub fn max_size(self) -> i64 {
        match self {
            Self::Image | Self::Audio => 10 * MEGABYTE,
            Self::Video => 1000 * MEGABYTE,
        }
    }

    /// presigned PUT URL 유효 시간.
    pub fn presign_duration(self) -> Duration {
        match self {
            Self::Image | Self::Audio => Duration::from_secs(15 * 60),
            Self::Video => Duration::from_secs(60 * 60),
        }
    }
}

/// DB `status` 값.
pub mod status {
    pub const PENDING: &str = "PENDING";
    pub const UPLOADED: &str = "UPLOADED";
    pub const LINKED: &str = "LINKED";
}

/// 허용 형식. Content-Type 하나가 종류·확장자·시그니처 하나에 맞는다.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContentFormat {
    pub kind: Kind,
    pub content_type: &'static str,
    pub extension: &'static str,
    pub signature: Signature,
}

const fn format(
    kind: Kind,
    content_type: &'static str,
    extension: &'static str,
    signature: Signature,
) -> ContentFormat {
    ContentFormat { kind, content_type, extension, signature }
}

#[rustfmt::skip]
const FORMATS: [ContentFormat; 26] = [
    format(Kind::Image, "image/jpeg", "jpg", Signature::Jpeg),
    format(Kind::Image, "image/png", "png", Signature::Png),
    format(Kind::Image, "image/gif", "gif", Signature::Gif),
    format(Kind::Image, "image/webp", "webp", Signature::Webp),
    format(Kind::Image, "image/heic", "heic", Signature::IsoImage),
    format(Kind::Image, "image/heif", "heif", Signature::IsoImage),
    format(Kind::Image, "image/avif", "avif", Signature::IsoImage),

    format(Kind::Video, "video/mp4", "mp4", Signature::IsoVideo),
    format(Kind::Video, "video/quicktime", "mov", Signature::IsoVideo),
    format(Kind::Video, "video/3gpp", "3gp", Signature::IsoVideo),
    format(Kind::Video, "video/3gpp2", "3g2", Signature::IsoVideo),
    format(Kind::Video, "video/webm", "webm", Signature::Matroska),
    format(Kind::Video, "video/x-m4v", "m4v", Signature::IsoVideo),

    format(Kind::Audio, "audio/mp4", "m4a", Signature::IsoAudio),
    format(Kind::Audio, "audio/m4a", "m4a", Signature::IsoAudio),
    format(Kind::Audio, "audio/x-m4a", "m4a", Signature::IsoAudio),
    format(Kind::Audio, "audio/aac", "aac", Signature::AacAdts),
    format(Kind::Audio, "audio/mpeg", "mp3", Signature::Mp3),
    format(Kind::Audio, "audio/ogg", "ogg", Signature::Ogg),
    format(Kind::Audio, "audio/opus", "opus", Signature::Ogg),
    format(Kind::Audio, "audio/webm", "webm", Signature::Matroska),
    format(Kind::Audio, "audio/3gpp", "3gp", Signature::IsoAudio),
    format(Kind::Audio, "audio/amr", "amr", Signature::Amr),
    format(Kind::Audio, "audio/wav", "wav", Signature::Wav),
    format(Kind::Audio, "audio/x-wav", "wav", Signature::Wav),
    format(Kind::Audio, "audio/x-caf", "caf", Signature::Caf),
];

impl ContentFormat {
    /// 앞뒤 공백·대소문자를 무시하고 찾는다.
    pub fn find(content_type: &str) -> Option<&'static Self> {
        let normalized = content_type.trim().to_ascii_lowercase();
        FORMATS.iter().find(|format| format.content_type == normalized)
    }
}

/// `POST /attachments/batches` 본문. `id` 는 앱이 만든 배치 id 다.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IssueBatch {
    pub id: Uuid,
    pub source: String,
    #[serde(rename = "type")]
    pub kind: Kind,
    pub files: Vec<FileSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSpec {
    pub name: String,
    pub content_type: String,
    pub size: i64,
}

impl IssueBatch {
    /// 저장 전에 알 수 있는 규칙(개수, 형식, 크기)을 본다. 파일마다 맞는 형식을 순서대로 돌려준다.
    pub fn validate(&self) -> AppResult<Vec<&'static ContentFormat>> {
        let kind = self.kind;
        if !(1..=kind.max_file_count()).contains(&self.files.len()) {
            return Err(AppError::bad_request(error::INVALID_FILE_COUNT).arg(kind.max_file_count()));
        }
        self.files
            .iter()
            .map(|file| {
                let format = ContentFormat::find(&file.content_type)
                    .filter(|format| format.kind == kind)
                    .ok_or_else(|| AppError::bad_request(error::INVALID_CONTENT_TYPE))?;
                if !(1..=kind.max_size()).contains(&file.size) {
                    return Err(AppError::bad_request(error::INVALID_FILE_SIZE).arg(kind.max_size() / MEGABYTE));
                }
                Ok(format)
            })
            .collect()
    }
}

/// 255자(코드포인트)를 넘는 이름은 확장자를 남기고 앞부분을 자른다.
/// 확장자가 없거나 확장자만으로 255자 이상이면 앞 255자를 남긴다.
pub fn fit_file_name(name: &str) -> String {
    if name.chars().count() <= MAX_FILE_NAME_LENGTH {
        return name.to_owned();
    }
    let take = |text: &str, count: usize| text.chars().take(count).collect::<String>();

    let extension = match name.rfind('.') {
        Some(dot) if dot > 0 => &name[dot..],
        _ => "",
    };
    let extension_length = extension.chars().count();
    if extension.is_empty() || extension_length >= MAX_FILE_NAME_LENGTH {
        return take(name, MAX_FILE_NAME_LENGTH);
    }
    let stem = &name[..name.len() - extension.len()];
    take(stem, MAX_FILE_NAME_LENGTH - extension_length) + extension
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_name_keeps_extension_and_counts_code_points() {
        let exact = "a".repeat(251) + ".jpg";
        assert_eq!(fit_file_name(&exact), exact);
        assert_eq!(fit_file_name(&("가".repeat(300) + ".jpg")), "가".repeat(251) + ".jpg");
        assert_eq!(fit_file_name(&("😀".repeat(300) + ".png")), "😀".repeat(251) + ".png");
        assert_eq!(fit_file_name(&"あ".repeat(300)), "あ".repeat(255));
        let long_extension = "a.".to_owned() + &"中".repeat(300);
        assert_eq!(fit_file_name(&long_extension), long_extension.chars().take(255).collect::<String>());
    }

    #[test]
    fn content_type_is_found_ignoring_case_and_spaces() {
        assert_eq!(ContentFormat::find(" Image/JPEG ").map(|f| f.content_type), Some("image/jpeg"));
        assert!(ContentFormat::find("image/bmp").is_none());
    }
}
