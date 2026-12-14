//! 저장된 행과 응답 모양.

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use langlez_contracts::profile::{ProfileLanguage, ProfileSavedEvent};
use serde::Serialize;
use sqlx::FromRow;
use uuid::Uuid;

use crate::command::{HANDLE_COOLDOWN_DAYS, NICKNAME_COOLDOWN_DAYS};

#[derive(Debug, Clone, FromRow)]
pub struct Profile {
    pub id: Uuid,
    pub handle: String,
    pub nickname: String,
    pub gender: String,
    pub country: String,
    pub birthday: NaiveDate,
    pub introduction: Option<String>,
    pub introduction_audio_url: Option<String>,
    pub introduction_audio_seconds: Option<i32>,
    pub visible: bool,
    pub nickname_changed_at: Option<DateTime<Utc>>,
    pub handle_changed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, FromRow)]
pub struct Language {
    pub user_id: Uuid,
    pub tag: String,
    pub native: bool,
    pub level: Option<i64>,
    /// 학습 언어의 요청 순서. 모국어는 없다.
    pub seq: Option<i32>,
}

#[derive(Debug, Clone, FromRow, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Image {
    #[serde(skip)]
    pub user_id: Uuid,
    pub seq: i32,
    pub url: String,
    pub is_represent: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crop_x: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crop_y: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crop_size: Option<f32>,
}

/// 프로필 상세. 내 상세에만 닉네임·핸들 다음 변경 가능 시각을 넣는다.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DetailProfile {
    pub id: Uuid,
    pub handle: String,
    pub nickname: String,
    pub country: String,
    pub premium: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub introduction: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub introduction_audio_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub introduction_audio_seconds: Option<i32>,
    /// 모국어 태그 순.
    pub natives: Vec<String>,
    /// 학습 언어 요청 순.
    pub learnings: Vec<Learning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub represent: Option<Represent>,
    /// 대표를 뺀 사진 URL, seq 순.
    pub images: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub nickname_changeable_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub handle_changeable_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Learning {
    pub tag: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Represent {
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crop_x: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crop_y: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub crop_size: Option<f32>,
}

/// 목록용 요약.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SummaryProfile {
    pub id: Uuid,
    pub handle: String,
    pub nickname: String,
    pub country: String,
    pub premium: bool,
    pub natives: Vec<String>,
    pub learnings: Vec<Learning>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub represent: Option<Represent>,
}

#[derive(Debug, Serialize)]
pub struct Profiles {
    pub profiles: Vec<SummaryProfile>,
}

#[derive(Debug, Serialize)]
pub struct HandleAvailability {
    pub available: bool,
}

impl DetailProfile {
    /// `mine` 이면 다음 변경 가능 시각을 넣는다. `languages`·`images` 는 이 프로필의 것만 넘긴다.
    pub fn new(profile: &Profile, languages: &[Language], images: &[Image], premium: bool, mine: bool) -> Self {
        let mut natives: Vec<&Language> = languages.iter().filter(|l| l.native).collect();
        natives.sort_by(|a, b| a.tag.cmp(&b.tag));
        let mut learnings: Vec<&Language> = languages.iter().filter(|l| !l.native).collect();
        learnings.sort_by_key(|l| l.seq);
        let mut others: Vec<&Image> = images.iter().filter(|i| !i.is_represent).collect();
        others.sort_by_key(|i| i.seq);
        let changeable = |at: Option<DateTime<Utc>>, days| at.filter(|_| mine).map(|at| at + TimeDelta::days(days));
        Self {
            id: profile.id,
            handle: profile.handle.clone(),
            nickname: profile.nickname.clone(),
            country: profile.country.clone(),
            premium,
            introduction: profile.introduction.clone(),
            introduction_audio_url: profile.introduction_audio_url.clone(),
            introduction_audio_seconds: profile.introduction_audio_seconds,
            natives: natives.into_iter().map(|l| l.tag.clone()).collect(),
            learnings: learnings.into_iter().map(|l| Learning { tag: l.tag.clone(), level: l.level }).collect(),
            represent: images.iter().find(|i| i.is_represent).map(|i| Represent {
                url: i.url.clone(),
                crop_x: i.crop_x,
                crop_y: i.crop_y,
                crop_size: i.crop_size,
            }),
            images: others.into_iter().map(|i| i.url.clone()).collect(),
            nickname_changeable_at: changeable(profile.nickname_changed_at, NICKNAME_COOLDOWN_DAYS),
            handle_changeable_at: changeable(profile.handle_changed_at, HANDLE_COOLDOWN_DAYS),
        }
    }
}

impl From<DetailProfile> for SummaryProfile {
    fn from(detail: DetailProfile) -> Self {
        Self {
            id: detail.id,
            handle: detail.handle,
            nickname: detail.nickname,
            country: detail.country,
            premium: detail.premium,
            natives: detail.natives,
            learnings: detail.learnings,
            represent: detail.represent,
        }
    }
}

/// 매칭용 저장 이벤트. 언어는 태그 순이다.
pub fn saved_event(profile: &Profile, languages: &[Language]) -> ProfileSavedEvent {
    let mut languages: Vec<ProfileLanguage> = languages
        .iter()
        .map(|l| ProfileLanguage { language: l.tag.clone(), native: l.native, level: l.level })
        .collect();
    languages.sort_by(|a, b| a.language.cmp(&b.language));
    ProfileSavedEvent {
        user_id: profile.id,
        visible: profile.visible,
        languages,
        country: Some(profile.country.clone()),
        gender: Some(profile.gender.clone()),
        birthday: Some(profile.birthday),
    }
}

/// 탈퇴 보관용 언어 JSON 한 줄.
#[derive(Debug, Serialize)]
pub struct ArchivedLanguage<'a> {
    pub tag: &'a str,
    pub native: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub level: Option<i64>,
}
