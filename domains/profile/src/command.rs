//! 요청 본문과 I/O 없는 입력 규칙. 검증 순서는 Kotlin(항목 → 본문 → 목록)을 따른다.

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use langlez_share::auth::Role;
use langlez_share::web::{AppError, AppResult};
use serde::Deserialize;

use crate::codes;
use crate::error;

pub const NICKNAME_MAX_LENGTH: usize = 20;
pub const INTRODUCTION_MAX_LENGTH: usize = 500;
pub const INTRODUCTION_AUDIO_MAX_SECONDS: i32 = 30;
pub const MIN_AGE: u32 = 18;
pub const IMAGE_MAX_COUNT: usize = 6;
pub const MAX_NATIVE_COUNT: usize = 2;
pub const NORMAL_LEARNING_LIMIT: usize = 1;
pub const PREMIUM_LEARNING_LIMIT: usize = 3;
pub const MIN_LEVEL: i64 = 1;
pub const MAX_LEVEL: i64 = 4;
pub const NICKNAME_COOLDOWN_DAYS: i64 = 7;
pub const HANDLE_COOLDOWN_DAYS: i64 = 30;
pub const MAX_IDS: usize = 100;

const IMAGE_EXTENSIONS: [&str; 7] = ["jpg", "png", "gif", "webp", "heic", "heif", "avif"];
const AUDIO_EXTENSIONS: [&str; 10] = ["m4a", "aac", "mp3", "ogg", "opus", "webm", "3gp", "amr", "wav", "caf"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Gender {
    Male,
    Female,
}

impl Gender {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Male => "MALE",
            Self::Female => "FEMALE",
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageInput {
    pub seq: i32,
    pub url: String,
    #[serde(default)]
    pub is_represent: bool,
    #[serde(default)]
    pub crop_x: Option<f32>,
    #[serde(default)]
    pub crop_y: Option<f32>,
    #[serde(default)]
    pub crop_size: Option<f32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LanguageInput {
    pub tag: String,
    #[serde(default)]
    pub native: bool,
    #[serde(default)]
    pub level: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateProfile {
    pub nickname: String,
    pub gender: Gender,
    pub country: String,
    pub birthday: NaiveDate,
    #[serde(default)]
    pub introduction: Option<String>,
    #[serde(default)]
    pub introduction_audio_url: Option<String>,
    #[serde(default)]
    pub introduction_audio_seconds: Option<i32>,
    #[serde(default)]
    pub images: Vec<ImageInput>,
    #[serde(default)]
    pub languages: Vec<LanguageInput>,
}

/// 사진을 뺀 프로필 전체. 지금과 같은 닉네임·핸들은 바꾸지 않은 것으로 본다.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PutProfile {
    pub nickname: String,
    pub handle: String,
    pub country: String,
    #[serde(default)]
    pub introduction: Option<String>,
    #[serde(default)]
    pub introduction_audio_url: Option<String>,
    #[serde(default)]
    pub introduction_audio_seconds: Option<i32>,
    #[serde(default)]
    pub languages: Vec<LanguageInput>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UpdateImages {
    pub images: Vec<ImageInput>,
}

impl CreateProfile {
    pub fn validate(&self, today: NaiveDate) -> AppResult<()> {
        validate_image_items(&self.images)?;
        validate_language_items(&self.languages)?;
        validate_nickname(&self.nickname)?;
        validate_birthday(self.birthday, today)?;
        validate_introduction(self.introduction.as_deref())?;
        validate_audio_seconds(self.introduction_audio_url.as_deref(), self.introduction_audio_seconds)?;
        validate_images(&self.images)?;
        validate_languages(&self.languages)?;
        validate_country(&self.country)
    }
}

impl PutProfile {
    pub fn validate(&self) -> AppResult<()> {
        validate_language_items(&self.languages)?;
        validate_nickname(&self.nickname)?;
        validate_handle(&self.handle)?;
        validate_introduction(self.introduction.as_deref())?;
        validate_audio_seconds(self.introduction_audio_url.as_deref(), self.introduction_audio_seconds)?;
        validate_languages(&self.languages)?;
        validate_country(&self.country)
    }
}

impl UpdateImages {
    pub fn validate(&self) -> AppResult<()> {
        validate_image_items(&self.images)?;
        validate_images(&self.images)
    }
}

pub fn validate_nickname(nickname: &str) -> AppResult<()> {
    if nickname.trim().is_empty() || nickname.chars().count() > NICKNAME_MAX_LENGTH {
        return Err(AppError::bad_request(error::INVALID_NICKNAME).arg(NICKNAME_MAX_LENGTH));
    }
    Ok(())
}

/// 영문·숫자·`_`·`.` 3~20자.
pub fn validate_handle(handle: &str) -> AppResult<()> {
    let valid =
        (3..=20).contains(&handle.len()) && handle.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.');
    if !valid {
        return Err(AppError::bad_request(error::INVALID_HANDLE));
    }
    Ok(())
}

/// 오늘(UTC) 만 18세 이상이어야 한다.
pub fn validate_birthday(birthday: NaiveDate, today: NaiveDate) -> AppResult<()> {
    if today.years_since(birthday).is_none_or(|age| age < MIN_AGE) {
        return Err(AppError::bad_request(error::TOO_YOUNG).arg(MIN_AGE));
    }
    Ok(())
}

fn validate_introduction(introduction: Option<&str>) -> AppResult<()> {
    if introduction.is_some_and(|text| text.chars().count() > INTRODUCTION_MAX_LENGTH) {
        return Err(AppError::bad_request(error::INVALID_BIO).arg(INTRODUCTION_MAX_LENGTH));
    }
    Ok(())
}

/// 음성 URL 과 길이(1~30초)는 함께 오거나 함께 없어야 한다.
fn validate_audio_seconds(url: Option<&str>, seconds: Option<i32>) -> AppResult<()> {
    let valid = match url {
        None => seconds.is_none(),
        Some(_) => seconds.is_some_and(|seconds| (1..=INTRODUCTION_AUDIO_MAX_SECONDS).contains(&seconds)),
    };
    if !valid {
        return Err(AppError::bad_request(error::INVALID_AUDIO_SECONDS).arg(INTRODUCTION_AUDIO_MAX_SECONDS));
    }
    Ok(())
}

fn validate_country(country: &str) -> AppResult<()> {
    if !codes::is_country(country) {
        return Err(AppError::bad_request(error::INVALID_COUNTRY));
    }
    Ok(())
}

fn validate_image_items(images: &[ImageInput]) -> AppResult<()> {
    for image in images {
        if image.seq < 0 || image.url.trim().is_empty() {
            return Err(AppError::bad_request(error::INVALID_IMAGE));
        }
        if image.is_represent && (image.crop_x.is_none() || image.crop_y.is_none() || image.crop_size.is_none()) {
            return Err(AppError::bad_request(error::INVALID_IMAGE_CROP));
        }
    }
    Ok(())
}

/// 대표 1장, 대표 포함 6장까지, seq 가 겹치지 않아야 한다.
fn validate_images(images: &[ImageInput]) -> AppResult<()> {
    if images.iter().filter(|image| image.is_represent).count() != 1 {
        return Err(AppError::bad_request(error::REPRESENT_IMAGE_REQUIRED));
    }
    if images.len() > IMAGE_MAX_COUNT {
        return Err(AppError::bad_request(error::TOO_MANY_IMAGES).arg(IMAGE_MAX_COUNT));
    }
    let mut seqs: Vec<i32> = images.iter().map(|image| image.seq).collect();
    seqs.sort_unstable();
    seqs.dedup();
    if seqs.len() != images.len() {
        return Err(AppError::bad_request(error::INVALID_IMAGE));
    }
    Ok(())
}

fn validate_language_items(languages: &[LanguageInput]) -> AppResult<()> {
    for language in languages {
        if !codes::is_language_tag(&language.tag) {
            return Err(AppError::bad_request(error::INVALID_LANGUAGE));
        }
        let valid = if language.native {
            language.level.is_none()
        } else {
            language.level.is_some_and(|level| (MIN_LEVEL..=MAX_LEVEL).contains(&level))
        };
        if !valid {
            return Err(AppError::bad_request(error::INVALID_LANGUAGE_LEVEL));
        }
    }
    Ok(())
}

/// 태그가 겹치지 않고, 모국어 1~2개와 학습 언어 1개 이상.
fn validate_languages(languages: &[LanguageInput]) -> AppResult<()> {
    let mut tags: Vec<&str> = languages.iter().map(|language| language.tag.as_str()).collect();
    tags.sort_unstable();
    tags.dedup();
    if tags.len() != languages.len() {
        return Err(AppError::bad_request(error::INVALID_LEARNING_LANGUAGE));
    }
    let natives = languages.iter().filter(|language| language.native).count();
    if natives == 0 {
        return Err(AppError::bad_request(error::NATIVE_LANGUAGE_REQUIRED));
    }
    if natives > MAX_NATIVE_COUNT {
        return Err(AppError::bad_request(error::TOO_MANY_NATIVE_LANGUAGES).arg(MAX_NATIVE_COUNT));
    }
    if natives == languages.len() {
        return Err(AppError::bad_request(error::LEARNING_LANGUAGE_REQUIRED));
    }
    Ok(())
}

/// 롤(토큰)에 따른 학습 언어 수 제한. 프리미엄·운영자는 3개, 일반은 1개다.
pub fn validate_learning_limit(languages: &[LanguageInput], role: Role) -> AppResult<()> {
    let limit = if role.is_premium() { PREMIUM_LEARNING_LIMIT } else { NORMAL_LEARNING_LIMIT };
    if languages.iter().filter(|language| !language.native).count() > limit {
        return Err(AppError::bad_request(error::TOO_MANY_LANGUAGES).arg(limit));
    }
    Ok(())
}

/// 마지막 변경 + 쿨다운이 아직 안 지났으면 400 이다.
pub fn validate_cooldown(
    changed_at: Option<DateTime<Utc>>,
    days: i64,
    key: &'static str,
    now: DateTime<Utc>,
) -> AppResult<()> {
    if changed_at.is_some_and(|at| at + TimeDelta::days(days) > now) {
        return Err(AppError::bad_request(key).arg(days));
    }
    Ok(())
}

/// 첨부 공개 URL 규칙. attachment 가 완료 확인 뒤 주는 최종 key `profile/<yyyy-MM-dd>/<uuid>.<확장자>` 만 받아
/// `staging/` 이나 다른 용도(`chat/` 등)의 파일, 다른 호스트를 막는다.
#[derive(Debug, Clone)]
pub struct AttachmentUrls {
    prefix: String,
}

impl AttachmentUrls {
    pub fn new(base_url: &str) -> Self {
        Self { prefix: format!("{}/profile/", base_url.trim_end_matches('/')) }
    }

    pub fn validate_image(&self, url: &str) -> AppResult<()> {
        if !self.matches(url, &IMAGE_EXTENSIONS) {
            return Err(AppError::bad_request(error::INVALID_IMAGE));
        }
        Ok(())
    }

    pub fn validate_audio(&self, url: &str) -> AppResult<()> {
        if !self.matches(url, &AUDIO_EXTENSIONS) {
            return Err(AppError::bad_request(error::INVALID_AUDIO));
        }
        Ok(())
    }

    fn matches(&self, url: &str, extensions: &[&str]) -> bool {
        let Some(rest) = url.strip_prefix(&self.prefix) else { return false };
        let Some((date, file)) = rest.split_once('/') else { return false };
        let Some((uuid, extension)) = file.split_once('.') else { return false };
        let digits = |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit());
        let hex =
            |s: &str, n: usize| s.len() == n && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        let date: Vec<&str> = date.split('-').collect();
        let uuid: Vec<&str> = uuid.split('-').collect();
        date.len() == 3
            && digits(date[0], 4)
            && digits(date[1], 2)
            && digits(date[2], 2)
            && uuid.len() == 5
            && uuid.iter().zip([8, 4, 4, 4, 12]).all(|(part, n)| hex(part, n))
            && extensions.contains(&extension)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "https://cdn.langlez.test/";
    const FILE: &str = "2026-11-22/0f8fad5b-d9cb-469f-a165-70867728950e";

    fn date(text: &str) -> NaiveDate {
        text.parse().unwrap()
    }

    fn language(tag: &str, native: bool, level: Option<i64>) -> LanguageInput {
        LanguageInput { tag: tag.into(), native, level }
    }

    fn image(seq: i32, represent: bool) -> ImageInput {
        let crop = represent.then_some(0.5);
        ImageInput { seq, url: "u".into(), is_represent: represent, crop_x: crop, crop_y: crop, crop_size: crop }
    }

    fn key(result: AppResult<()>) -> &'static str {
        result.unwrap_err().key()
    }

    #[test]
    fn attachment_urls_accept_only_final_profile_keys() {
        let urls = AttachmentUrls::new(BASE);

        assert!(urls.validate_image(&format!("{BASE}profile/{FILE}.jpg")).is_ok());
        assert!(urls.validate_audio(&format!("{BASE}profile/{FILE}.m4a")).is_ok());
        for wrong in [
            "https://evil.test/a.jpg".to_owned(),
            format!("{BASE}staging/profile/{FILE}.jpg"),
            format!("{BASE}chat/{FILE}.jpg"),
            format!("{BASE}profile/../staging/a.jpg"),
            format!("{BASE}profile/{FILE}.m4a"),
            format!("{BASE}profile/{FILE}.jpg?x=1"),
            format!("{BASE}profile/{FILE}.JPG"),
            format!("{BASE}profile/{}.jpg", FILE.to_uppercase()),
            format!("{BASE}profile/2026-1-22/0f8fad5b-d9cb-469f-a165-70867728950e.jpg"),
        ] {
            assert!(urls.validate_image(&wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn birthday_needs_18_years_today() {
        let today = date("2026-12-14");

        assert!(validate_birthday(date("2008-12-14"), today).is_ok());
        assert_eq!(key(validate_birthday(date("2008-12-15"), today)), error::TOO_YOUNG);
        assert_eq!(key(validate_birthday(date("2030-01-01"), today)), error::TOO_YOUNG);
    }

    #[test]
    fn nickname_and_handle_rules() {
        assert!(validate_nickname(&"가".repeat(20)).is_ok());
        assert!(validate_nickname(&"가".repeat(21)).is_err());
        assert!(validate_nickname(" ").is_err());
        assert!(validate_handle("a.b_c9").is_ok());
        for wrong in ["ab", "a b", "a!", &"a".repeat(21), "한글핸들"] {
            assert!(validate_handle(wrong).is_err(), "{wrong}");
        }
    }

    #[test]
    fn language_rules() {
        let ko = language("ko", true, None);
        let en = language("en", false, Some(1));

        assert!(validate_languages(&[ko.clone(), en.clone()]).is_ok());
        assert_eq!(key(validate_languages(std::slice::from_ref(&en))), error::NATIVE_LANGUAGE_REQUIRED);
        assert_eq!(key(validate_languages(std::slice::from_ref(&ko))), error::LEARNING_LANGUAGE_REQUIRED);
        assert_eq!(
            key(validate_languages(&[ko.clone(), language("ko", false, Some(1))])),
            error::INVALID_LEARNING_LANGUAGE
        );
        let three_natives = [ko, language("ja", true, None), language("fr", true, None), en.clone()];
        assert_eq!(key(validate_languages(&three_natives)), error::TOO_MANY_NATIVE_LANGUAGES);
        for (native, level) in [(false, Some(0)), (false, Some(5)), (false, None), (true, Some(1))] {
            assert_eq!(key(validate_language_items(&[language("en", native, level)])), error::INVALID_LANGUAGE_LEVEL);
        }
        assert_eq!(key(validate_language_items(&[language("korean", true, None)])), error::INVALID_LANGUAGE);
        let two = [en.clone(), language("ja", false, Some(1))];
        assert_eq!(key(validate_learning_limit(&two, Role::Normal)), error::TOO_MANY_LANGUAGES);
        assert!(validate_learning_limit(&two, Role::Premium).is_ok());
        assert!(validate_learning_limit(&two, Role::Admin).is_ok());
    }

    #[test]
    fn image_rules() {
        assert!(validate_images(&[image(0, true), image(1, false)]).is_ok());
        assert_eq!(key(validate_images(&[image(1, false)])), error::REPRESENT_IMAGE_REQUIRED);
        assert_eq!(key(validate_images(&[image(0, true), image(1, true)])), error::REPRESENT_IMAGE_REQUIRED);
        let seven: Vec<ImageInput> = (0..7).map(|seq| image(seq, seq == 0)).collect();
        assert_eq!(key(validate_images(&seven)), error::TOO_MANY_IMAGES);
        assert_eq!(key(validate_images(&[image(0, true), image(0, false)])), error::INVALID_IMAGE);
        let mut no_crop = image(0, true);
        no_crop.crop_size = None;
        assert_eq!(key(validate_image_items(&[no_crop])), error::INVALID_IMAGE_CROP);
        assert_eq!(key(validate_image_items(&[image(-1, false)])), error::INVALID_IMAGE);
    }

    #[test]
    fn audio_url_and_seconds_go_together() {
        assert!(validate_audio_seconds(None, None).is_ok());
        assert!(validate_audio_seconds(Some("u"), Some(30)).is_ok());
        for (url, seconds) in [(Some("u"), Some(31)), (Some("u"), Some(0)), (Some("u"), None), (None, Some(10))] {
            assert_eq!(key(validate_audio_seconds(url, seconds)), error::INVALID_AUDIO_SECONDS);
        }
    }

    #[test]
    fn cooldown_blocks_until_days_pass() {
        let now = Utc::now();

        assert!(validate_cooldown(None, 7, error::NICKNAME_COOLDOWN, now).is_ok());
        assert!(validate_cooldown(Some(now - TimeDelta::days(6)), 7, error::NICKNAME_COOLDOWN, now).is_err());
        assert!(validate_cooldown(Some(now - TimeDelta::days(7)), 7, error::NICKNAME_COOLDOWN, now).is_ok());
    }
}
