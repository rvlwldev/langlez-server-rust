//! 스키마 `profile` 접근. SQL 은 모두 여기 둔다.

use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, Utc};
use sqlx::{PgConnection, PgExecutor, PgPool};
use uuid::Uuid;

use crate::command::{ImageInput, LanguageInput};
use crate::model::{Image, Language, Profile};

/// [`Profile`] 이 읽는 열.
macro_rules! profile_columns {
    () => {
        "id, handle, nickname, gender, country, birthday, introduction, introduction_audio_url,
         introduction_audio_seconds, visible, nickname_changed_at, handle_changed_at"
    };
}

pub async fn find(executor: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<Option<Profile>> {
    sqlx::query_as(concat!("select ", profile_columns!(), " from profiles where id = $1"))
        .bind(id)
        .fetch_optional(executor)
        .await
}

/// 행을 잠그고 읽는다. 같은 프로필의 수정은 이 잠금으로 줄을 선다.
pub async fn find_for_update(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<Option<Profile>> {
    sqlx::query_as(concat!("select ", profile_columns!(), " from profiles where id = $1 for update"))
        .bind(id)
        .fetch_optional(connection)
        .await
}

pub async fn find_visible(pool: &PgPool, ids: &[Uuid]) -> sqlx::Result<Vec<Profile>> {
    sqlx::query_as(concat!("select ", profile_columns!(), " from profiles where id = any($1) and visible = true"))
        .bind(ids)
        .fetch_all(pool)
        .await
}

pub async fn exists(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<bool> {
    sqlx::query_scalar("select exists(select 1 from profiles where id = $1)").bind(id).fetch_one(connection).await
}

/// `except` 가 아닌 프로필이 그 핸들을 쓰는지.
pub async fn exists_handle(executor: impl PgExecutor<'_>, handle: &str, except: Option<Uuid>) -> sqlx::Result<bool> {
    sqlx::query_scalar("select exists(select 1 from profiles where handle = $1 and id is distinct from $2)")
        .bind(handle)
        .bind(except)
        .fetch_one(executor)
        .await
}

pub struct NewProfile<'a> {
    pub id: Uuid,
    pub handle: &'a str,
    pub nickname: &'a str,
    pub gender: &'a str,
    pub country: &'a str,
    pub birthday: NaiveDate,
    pub introduction: Option<&'a str>,
    pub introduction_audio_url: Option<&'a str>,
    pub introduction_audio_seconds: Option<i32>,
}

/// 보이는 상태, version 0 으로 넣는다. 같은 id 가 있으면 409(기본 키)다.
pub async fn insert(connection: &mut PgConnection, new: &NewProfile<'_>) -> sqlx::Result<()> {
    sqlx::query(
        "insert into profiles (id, handle, nickname, gender, country, birthday, introduction,
             introduction_audio_url, introduction_audio_seconds, visible)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, true)",
    )
    .bind(new.id)
    .bind(new.handle)
    .bind(new.nickname)
    .bind(new.gender)
    .bind(new.country)
    .bind(new.birthday)
    .bind(new.introduction)
    .bind(new.introduction_audio_url)
    .bind(new.introduction_audio_seconds)
    .execute(connection)
    .await?;
    Ok(())
}

/// 고칠 수 있는 열을 `profile` 값으로 쓰고 version 을 올린다.
pub async fn update(connection: &mut PgConnection, profile: &Profile) -> sqlx::Result<()> {
    sqlx::query(
        "update profiles set handle = $2, nickname = $3, country = $4, introduction = $5, introduction_audio_url = $6,
             introduction_audio_seconds = $7, nickname_changed_at = $8, handle_changed_at = $9, version = version + 1
         where id = $1",
    )
    .bind(profile.id)
    .bind(&profile.handle)
    .bind(&profile.nickname)
    .bind(&profile.country)
    .bind(&profile.introduction)
    .bind(&profile.introduction_audio_url)
    .bind(profile.introduction_audio_seconds)
    .bind(profile.nickname_changed_at)
    .bind(profile.handle_changed_at)
    .execute(connection)
    .await?;
    Ok(())
}

pub async fn set_visible(connection: &mut PgConnection, id: Uuid, visible: bool) -> sqlx::Result<()> {
    sqlx::query("update profiles set visible = $2, version = version + 1 where id = $1")
        .bind(id)
        .bind(visible)
        .execute(connection)
        .await?;
    Ok(())
}

/// 자식 테이블(사진·언어)만 바꿨을 때 version 을 올린다.
pub async fn touch(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<()> {
    sqlx::query("update profiles set version = version + 1 where id = $1").bind(id).execute(connection).await?;
    Ok(())
}

/// 프로필을 지운다. 사진·언어는 외래 키로 함께 지워진다.
pub async fn delete(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<()> {
    sqlx::query("delete from profiles where id = $1").bind(id).execute(connection).await?;
    Ok(())
}

// ---------------------------------------------------------------- 언어

/// 태그 순.
pub async fn find_languages(executor: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<Vec<Language>> {
    sqlx::query_as("select user_id, tag, native, level, seq from profile_languages where user_id = $1 order by tag")
        .bind(id)
        .fetch_all(executor)
        .await
}

pub async fn find_languages_of(pool: &PgPool, ids: &[Uuid]) -> sqlx::Result<Vec<Language>> {
    sqlx::query_as(
        "select user_id, tag, native, level, seq from profile_languages where user_id = any($1) order by tag",
    )
    .bind(ids)
    .fetch_all(pool)
    .await
}

/// 언어를 모두 바꾼다. 학습 언어는 요청 순서를 seq(0부터)로 남긴다.
pub async fn replace_languages(
    connection: &mut PgConnection,
    id: Uuid,
    languages: &[LanguageInput],
) -> sqlx::Result<()> {
    sqlx::query("delete from profile_languages where user_id = $1").bind(id).execute(&mut *connection).await?;
    let mut learning_seq = 0;
    for language in languages {
        let seq = (!language.native).then(|| {
            learning_seq += 1;
            learning_seq - 1
        });
        sqlx::query("insert into profile_languages (user_id, tag, native, level, seq) values ($1, $2, $3, $4, $5)")
            .bind(id)
            .bind(&language.tag)
            .bind(language.native)
            .bind(language.level)
            .bind(seq)
            .execute(&mut *connection)
            .await?;
    }
    Ok(())
}

pub async fn delete_languages(connection: &mut PgConnection, id: Uuid, tags: &[String]) -> sqlx::Result<()> {
    sqlx::query("delete from profile_languages where user_id = $1 and tag = any($2)")
        .bind(id)
        .bind(tags)
        .execute(connection)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------- 사진

/// seq 순.
pub async fn find_images(executor: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<Vec<Image>> {
    sqlx::query_as(
        "select user_id, seq, url, is_represent, crop_x, crop_y, crop_size from profile_images
         where user_id = $1 order by seq",
    )
    .bind(id)
    .fetch_all(executor)
    .await
}

pub async fn find_images_of(pool: &PgPool, ids: &[Uuid]) -> sqlx::Result<Vec<Image>> {
    sqlx::query_as(
        "select user_id, seq, url, is_represent, crop_x, crop_y, crop_size from profile_images
         where user_id = any($1) order by seq",
    )
    .bind(ids)
    .fetch_all(pool)
    .await
}

/// 사진을 모두 바꾼다.
pub async fn replace_images(connection: &mut PgConnection, id: Uuid, images: &[ImageInput]) -> sqlx::Result<()> {
    sqlx::query("delete from profile_images where user_id = $1").bind(id).execute(&mut *connection).await?;
    for image in images {
        sqlx::query(
            "insert into profile_images (user_id, seq, url, is_represent, crop_x, crop_y, crop_size)
             values ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(id)
        .bind(image.seq)
        .bind(&image.url)
        .bind(image.is_represent)
        .bind(image.crop_x)
        .bind(image.crop_y)
        .bind(image.crop_size)
        .execute(&mut *connection)
        .await?;
    }
    Ok(())
}

// ---------------------------------------------------------------- 프리미엄 사본

pub async fn is_premium(executor: impl PgExecutor<'_>, id: Uuid) -> sqlx::Result<bool> {
    sqlx::query_scalar("select exists(select 1 from profile_premium_users where user_id = $1)")
        .bind(id)
        .fetch_one(executor)
        .await
}

pub async fn find_premium_ids(pool: &PgPool, ids: &[Uuid]) -> sqlx::Result<HashSet<Uuid>> {
    let rows: Vec<Uuid> = sqlx::query_scalar("select user_id from profile_premium_users where user_id = any($1)")
        .bind(ids)
        .fetch_all(pool)
        .await?;
    Ok(rows.into_iter().collect())
}

/// 넣었으면 `true`(이미 있으면 `false`).
pub async fn insert_premium(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<bool> {
    let result = sqlx::query("insert into profile_premium_users (user_id) values ($1) on conflict do nothing")
        .bind(id)
        .execute(connection)
        .await?;
    Ok(result.rows_affected() > 0)
}

/// 지웠으면 `true`.
pub async fn delete_premium(connection: &mut PgConnection, id: Uuid) -> sqlx::Result<bool> {
    let result =
        sqlx::query("delete from profile_premium_users where user_id = $1").bind(id).execute(connection).await?;
    Ok(result.rows_affected() > 0)
}

// ---------------------------------------------------------------- 탈퇴 보관

/// 회원당 한 행으로 덮어쓴다. `images`·`languages` 는 JSON 이다.
pub async fn upsert_archive(
    connection: &mut PgConnection,
    profile: &Profile,
    images: &str,
    languages: &str,
    now: DateTime<Utc>,
) -> sqlx::Result<()> {
    sqlx::query(
        "insert into profile_archives (user_id, handle, nickname, gender, country, birthday, introduction,
             introduction_audio_url, introduction_audio_seconds, images, languages, archived_at)
         values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
         on conflict (user_id) do update set
             handle = excluded.handle, nickname = excluded.nickname, gender = excluded.gender,
             country = excluded.country, birthday = excluded.birthday, introduction = excluded.introduction,
             introduction_audio_url = excluded.introduction_audio_url,
             introduction_audio_seconds = excluded.introduction_audio_seconds,
             images = excluded.images, languages = excluded.languages, archived_at = excluded.archived_at",
    )
    .bind(profile.id)
    .bind(&profile.handle)
    .bind(&profile.nickname)
    .bind(&profile.gender)
    .bind(&profile.country)
    .bind(profile.birthday)
    .bind(&profile.introduction)
    .bind(&profile.introduction_audio_url)
    .bind(profile.introduction_audio_seconds)
    .bind(images)
    .bind(languages)
    .bind(now)
    .execute(connection)
    .await?;
    Ok(())
}
