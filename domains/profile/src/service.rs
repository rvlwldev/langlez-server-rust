//! 프로필 흐름과 트랜잭션 경계.
//!
//! 쓰기는 프로필 행을 `for update` 로 잠근 트랜잭션 안에서 하고, 같은 트랜잭션에 outbox 이벤트
//! (`ProfileSavedEvent`, 첨부 연결 `AttachmentLinkedEvent`)를 넣은 뒤 커밋하고 릴레이를 깨운다.

use std::collections::HashSet;

use chrono::{DateTime, SubsecRound, Utc};
use langlez_contracts::attachment::AttachmentLinkedEvent;
use langlez_share::auth::Role;
use langlez_share::outbox::{self, Outbox};
use langlez_share::web::{AppError, AppResult};
use sqlx::{PgConnection, PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::command::{
    self, AttachmentUrls, CreateProfile, HANDLE_COOLDOWN_DAYS, ImageInput, MAX_IDS, NICKNAME_COOLDOWN_DAYS,
    NORMAL_LEARNING_LIMIT, PutProfile, UpdateImages,
};
use crate::error;
use crate::model::{self, ArchivedLanguage, DetailProfile, HandleAvailability, Profile, Profiles, SummaryProfile};
use crate::repo::{self, NewProfile};

/// 첨부 연결 이벤트의 source.
const SOURCE: &str = "PROFILE";
const HANDLE_ALPHABET: &[u8; 64] = b"._ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

pub struct ProfileService {
    pool: PgPool,
    outbox: Outbox,
    urls: AttachmentUrls,
}

/// DB(timestamptz)와 같은 마이크로초 정밀도의 지금.
fn now() -> DateTime<Utc> {
    Utc::now().trunc_subsecs(6)
}

fn not_found() -> AppError {
    AppError::not_found(error::NOT_FOUND)
}

/// 20자 무작위 핸들(영문·숫자·`_`·`.`).
fn random_handle() -> String {
    let bytes = [Uuid::new_v4().into_bytes(), Uuid::new_v4().into_bytes()].concat();
    bytes.iter().take(20).map(|byte| HANDLE_ALPHABET[usize::from(byte % 64)] as char).collect()
}

impl ProfileService {
    pub fn new(pool: PgPool, outbox: Outbox, urls: AttachmentUrls) -> Self {
        Self { pool, outbox, urls }
    }

    /// 프로필을 만든다. 이미 있으면 만들지 않고 기존 내 상세를 `(false, 상세)` 로 준다.
    pub async fn create(&self, id: Uuid, role: Role, request: CreateProfile) -> AppResult<(bool, DetailProfile)> {
        request.validate(Utc::now().date_naive())?;
        if let Some(existing) = self.find_mine(id).await? {
            return Ok((false, existing));
        }
        if let Some(url) = &request.introduction_audio_url {
            self.urls.validate_audio(url)?;
        }
        command::validate_learning_limit(&request.languages, role)?;
        self.validate_images(&request.images)?;

        let mut transaction = self.pool.begin().await?;
        if repo::exists(&mut transaction, id).await? {
            return Err(AppError::conflict(error::EXISTS));
        }
        let handle = random_handle();
        let new = NewProfile {
            id,
            handle: &handle,
            nickname: &request.nickname,
            gender: request.gender.as_str(),
            country: &request.country,
            birthday: request.birthday,
            introduction: request.introduction.as_deref(),
            introduction_audio_url: request.introduction_audio_url.as_deref(),
            introduction_audio_seconds: request.introduction_audio_seconds,
        };
        repo::insert(&mut transaction, &new).await?;
        repo::replace_languages(&mut transaction, id, &request.languages).await?;
        repo::replace_images(&mut transaction, id, &request.images).await?;
        enqueue_saved(&mut transaction, id).await?;
        let urls = request.images.iter().map(|image| image.url.clone()).chain(request.introduction_audio_url);
        enqueue_linked(&mut transaction, id, urls.collect()).await?;
        self.commit(transaction).await?;
        Ok((true, self.get_mine(id).await?))
    }

    /// 내 상세(숨겨져 있어도 보인다). 없으면 404 라 앱이 온보딩으로 보낸다.
    pub async fn get_mine(&self, id: Uuid) -> AppResult<DetailProfile> {
        self.find_mine(id).await?.ok_or_else(not_found)
    }

    async fn find_mine(&self, id: Uuid) -> AppResult<Option<DetailProfile>> {
        let Some(profile) = repo::find(&self.pool, id).await? else { return Ok(None) };
        Ok(Some(self.detail(&profile, true).await?))
    }

    /// 남의 상세. 보이는 프로필만 있고, 다음 변경 가능 시각은 넣지 않는다.
    pub async fn get(&self, id: Uuid) -> AppResult<DetailProfile> {
        let profile = repo::find(&self.pool, id).await?.filter(|profile| profile.visible).ok_or_else(not_found)?;
        self.detail(&profile, false).await
    }

    /// 보이는 프로필의 요약을 요청 순서대로(중복·없는 id 제외) 준다. 100개까지다.
    pub async fn list(&self, ids: Vec<Uuid>) -> AppResult<Profiles> {
        if ids.len() > MAX_IDS {
            return Err(AppError::bad_request(error::TOO_MANY_IDS).arg(MAX_IDS));
        }
        let mut seen = HashSet::new();
        let ids: Vec<Uuid> = ids.into_iter().filter(|id| seen.insert(*id)).collect();
        let profiles = repo::find_visible(&self.pool, &ids).await?;
        let found: Vec<Uuid> = profiles.iter().map(|profile| profile.id).collect();
        let languages = repo::find_languages_of(&self.pool, &found).await?;
        let images = repo::find_images_of(&self.pool, &found).await?;
        let premiums = repo::find_premium_ids(&self.pool, &found).await?;

        let summaries = ids
            .iter()
            .filter_map(|id| profiles.iter().find(|profile| profile.id == *id))
            .map(|profile| {
                let languages: Vec<_> = languages.iter().filter(|l| l.user_id == profile.id).cloned().collect();
                let images: Vec<_> = images.iter().filter(|i| i.user_id == profile.id).cloned().collect();
                let premium = premiums.contains(&profile.id);
                SummaryProfile::from(DetailProfile::new(profile, &languages, &images, premium, false))
            })
            .collect();
        Ok(Profiles { profiles: summaries })
    }

    pub async fn handle_availability(&self, handle: &str) -> AppResult<HandleAvailability> {
        command::validate_handle(handle)?;
        Ok(HandleAvailability { available: !repo::exists_handle(&self.pool, handle, None).await? })
    }

    /// 사진을 뺀 프로필 전체를 바꾼다. 같은 닉네임·핸들이면 쿨다운을 다시 시작하지 않는다.
    /// 바뀐 값이 없어도 저장 이벤트를 낸다.
    pub async fn put(&self, id: Uuid, role: Role, request: PutProfile) -> AppResult<DetailProfile> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        let mut profile = repo::find_for_update(&mut transaction, id).await?.ok_or_else(not_found)?;
        if let Some(url) = &request.introduction_audio_url {
            self.urls.validate_audio(url)?;
        }
        let now = now();
        if request.nickname != profile.nickname {
            command::validate_cooldown(
                profile.nickname_changed_at,
                NICKNAME_COOLDOWN_DAYS,
                error::NICKNAME_COOLDOWN,
                now,
            )?;
            profile.nickname = request.nickname;
            profile.nickname_changed_at = Some(now);
        }
        if request.handle != profile.handle {
            if repo::exists_handle(&mut *transaction, &request.handle, Some(id)).await? {
                return Err(AppError::conflict(error::HANDLE_TAKEN));
            }
            command::validate_cooldown(profile.handle_changed_at, HANDLE_COOLDOWN_DAYS, error::HANDLE_COOLDOWN, now)?;
            profile.handle = request.handle;
            profile.handle_changed_at = Some(now);
        }
        command::validate_learning_limit(&request.languages, role)?;
        profile.country = request.country;
        profile.introduction = request.introduction;
        profile.introduction_audio_url = request.introduction_audio_url;
        profile.introduction_audio_seconds = request.introduction_audio_seconds;

        repo::update(&mut transaction, &profile).await?;
        repo::replace_languages(&mut transaction, id, &request.languages).await?;
        enqueue_saved(&mut transaction, id).await?;
        enqueue_linked(&mut transaction, id, profile.introduction_audio_url.iter().cloned().collect()).await?;
        self.commit(transaction).await?;
        self.get_mine(id).await
    }

    /// 사진을 모두 바꾼다. 매칭 정보가 아니라 저장 이벤트는 내지 않는다.
    pub async fn update_images(&self, id: Uuid, request: UpdateImages) -> AppResult<DetailProfile> {
        request.validate()?;
        let mut transaction = self.pool.begin().await?;
        repo::find_for_update(&mut transaction, id).await?.ok_or_else(not_found)?;
        self.validate_images(&request.images)?;
        repo::replace_images(&mut transaction, id, &request.images).await?;
        repo::touch(&mut transaction, id).await?;
        enqueue_linked(&mut transaction, id, request.images.iter().map(|image| image.url.clone()).collect()).await?;
        self.commit(transaction).await?;
        self.get_mine(id).await
    }

    /// 공개 여부를 바꾸고 저장 이벤트를 낸다. 프로필이 없거나 이미 그 상태면 아무것도 하지 않는다.
    pub async fn change_visible(&self, id: Uuid, visible: bool) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin().await?;
        if set_visible(&mut transaction, id, visible).await? {
            self.commit(transaction).await?;
        }
        Ok(())
    }

    /// 프리미엄 사본을 맞춘다(프로필이 없어도 둔다). 일반이 되면 첫 학습 언어만 남기고, 줄였으면 저장 이벤트를 낸다.
    pub async fn change_premium(&self, id: Uuid, premium: bool) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin().await?;
        if premium {
            repo::insert_premium(&mut transaction, id).await?;
        } else {
            repo::delete_premium(&mut transaction, id).await?;
            if repo::find_for_update(&mut transaction, id).await?.is_some()
                && trim_learnings(&mut transaction, id).await?
            {
                repo::touch(&mut transaction, id).await?;
                enqueue_saved(&mut transaction, id).await?;
            }
        }
        self.commit(transaction).await?;
        Ok(())
    }

    /// matching 이 요청하면 지금 정보로 저장 이벤트를 다시 낸다. 프로필이 없으면 아무것도 하지 않는다.
    pub async fn republish(&self, id: Uuid) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin().await?;
        if repo::find(&mut *transaction, id).await?.is_some() {
            enqueue_saved(&mut transaction, id).await?;
            self.commit(transaction).await?;
        }
        Ok(())
    }

    /// 탈퇴: 그때의 프로필·사진·언어를 보관(회원당 한 행 덮어쓰기)하고 숨긴다.
    pub async fn withdraw(&self, id: Uuid) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin().await?;
        let Some(profile) = repo::find_for_update(&mut transaction, id).await? else { return Ok(()) };
        let images = repo::find_images(&mut *transaction, id).await?;
        let languages = repo::find_languages(&mut *transaction, id).await?;
        let languages: Vec<ArchivedLanguage> =
            languages.iter().map(|l| ArchivedLanguage { tag: &l.tag, native: l.native, level: l.level }).collect();
        let (images, languages) = (serde_json::to_string(&images)?, serde_json::to_string(&languages)?);
        repo::upsert_archive(&mut transaction, &profile, &images, &languages, now()).await?;
        set_visible(&mut transaction, id, false).await?;
        self.commit(transaction).await?;
        Ok(())
    }

    /// 보관: 프로필(사진·언어 포함)과 프리미엄 사본을 지운다. 탈퇴 보관 행은 남긴다.
    pub async fn delete(&self, id: Uuid) -> anyhow::Result<()> {
        let mut transaction = self.pool.begin().await?;
        repo::delete(&mut transaction, id).await?;
        repo::delete_premium(&mut transaction, id).await?;
        transaction.commit().await?;
        Ok(())
    }

    fn validate_images(&self, images: &[ImageInput]) -> AppResult<()> {
        images.iter().try_for_each(|image| self.urls.validate_image(&image.url))
    }

    async fn detail(&self, profile: &Profile, mine: bool) -> AppResult<DetailProfile> {
        let languages = repo::find_languages(&self.pool, profile.id).await?;
        let images = repo::find_images(&self.pool, profile.id).await?;
        let premium = repo::is_premium(&self.pool, profile.id).await?;
        Ok(DetailProfile::new(profile, &languages, &images, premium, mine))
    }

    async fn commit(&self, transaction: Transaction<'_, Postgres>) -> sqlx::Result<()> {
        transaction.commit().await?;
        self.outbox.wake();
        Ok(())
    }
}

/// 바꿨으면 `true`. 저장 이벤트도 넣는다.
async fn set_visible(connection: &mut PgConnection, id: Uuid, visible: bool) -> anyhow::Result<bool> {
    let Some(profile) = repo::find_for_update(connection, id).await? else { return Ok(false) };
    if profile.visible == visible {
        return Ok(false);
    }
    repo::set_visible(connection, id, visible).await?;
    enqueue_saved(connection, id).await?;
    Ok(true)
}

/// 일반 회원 한도를 넘는 학습 언어를 요청 순서 뒤에서부터 지운다. 지웠으면 `true`.
async fn trim_learnings(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<bool> {
    let mut learnings: Vec<_> =
        repo::find_languages(&mut *connection, id).await?.into_iter().filter(|l| !l.native).collect();
    learnings.sort_by_key(|l| l.seq);
    let extra: Vec<String> = learnings.into_iter().skip(NORMAL_LEARNING_LIMIT).map(|l| l.tag).collect();
    if extra.is_empty() {
        return Ok(false);
    }
    repo::delete_languages(connection, id, &extra).await?;
    Ok(true)
}

/// 지금 프로필·언어로 저장 이벤트를 넣는다.
async fn enqueue_saved(connection: &mut PgConnection, id: Uuid) -> anyhow::Result<()> {
    let profile = repo::find(&mut *connection, id).await?.ok_or_else(|| anyhow::anyhow!("프로필 {id} 가 없다"))?;
    let languages = repo::find_languages(&mut *connection, id).await?;
    outbox::enqueue(connection, &model::saved_event(&profile, &languages)).await
}

/// 저장한 사진·음성 URL 을 attachment 가 LINKED 로 바꾸게 한다. 이미 연결된 URL 은 attachment 가 그대로 둔다.
async fn enqueue_linked(connection: &mut PgConnection, id: Uuid, urls: Vec<String>) -> anyhow::Result<()> {
    if urls.is_empty() {
        return Ok(());
    }
    let event = AttachmentLinkedEvent { uploader_id: id, source: SOURCE.into(), source_id: id.to_string(), urls };
    outbox::enqueue(connection, &event).await
}
