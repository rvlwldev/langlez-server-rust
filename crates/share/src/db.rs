//! Postgres 연결. 도메인마다 자기 스키마와 커넥션 풀을 쓴다.
//!
//! 풀의 `search_path` 를 도메인 스키마로 두어 도메인 SQL 은 스키마 이름 없이 쓴다.
//! sqlx 마이그레이션 기록(`_sqlx_migrations`)도 그 스키마 안에 생겨 도메인끼리 섞이지 않는다.
//! 서비스를 나누면 그 도메인의 풀만 다른 DB URL 로 바꾸면 된다.

use std::time::Duration;

use anyhow::Context;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Postgres, Transaction};

pub use sqlx::migrate::Migrator;

/// `schema` 를 만들고(이미 있으면 그대로) 그 스키마를 `search_path` 로 쓰는 풀을 연다.
pub async fn connect(url: &str, schema: &str, max_connections: u32) -> anyhow::Result<PgPool> {
    let options: PgConnectOptions = url.parse().context("DATABASE_URL 을 읽을 수 없다")?;

    let mut connection = PgConnection::connect_with(&options)
        .await
        .with_context(|| format!("Postgres 에 연결할 수 없다 (스키마 {schema})"))?;
    // 스키마 이름은 도메인 크레이트의 상수이고 따옴표로 감싸 넣는다
    let create = format!("create schema if not exists {}", quote_identifier(schema));
    sqlx::query(AssertSqlSafe(create))
        .execute(&mut connection)
        .await
        .with_context(|| format!("스키마 {schema} 를 만들 수 없다"))?;
    connection.close().await?;

    PgPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options.options([("search_path", schema)]))
        .await
        .with_context(|| format!("스키마 {schema} 풀을 열 수 없다"))
}

/// 도메인 마이그레이션을 적용한다. 기록은 그 도메인 스키마의 `_sqlx_migrations` 에 남는다.
pub async fn migrate(pool: &PgPool, migrator: &Migrator) -> anyhow::Result<()> {
    migrator.run(pool).await.context("마이그레이션에 실패했다")
}

/// 이름으로 Postgres advisory lock 을 잡는다(트랜잭션 단위). 다른 연결이 쥐고 있으면 기다리지 않고 `None` 이다.
///
/// 돌려준 트랜잭션을 커밋하거나 버리면 풀린다. 연결이 끊겨도 풀린다. 락은 DB 전체에 걸리므로 이름에 도메인을 넣는다
/// (`user.outbox`). 인스턴스가 여럿일 때 주기 작업·outbox 릴레이가 한 곳에서만 돌게 한다.
pub async fn try_lock(pool: &PgPool, name: &str) -> sqlx::Result<Option<Transaction<'static, Postgres>>> {
    let mut transaction = pool.begin().await?;
    let locked: bool = sqlx::query_scalar("select pg_try_advisory_xact_lock($1)")
        .bind(lock_key(name))
        .fetch_one(&mut *transaction)
        .await?;
    Ok(locked.then_some(transaction))
}

/// 이름을 advisory lock 키(bigint)로 바꾼다. FNV-1a 64 라 버전·플랫폼과 관계없이 같다.
fn lock_key(name: &str) -> i64 {
    let hash = name
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3));
    i64::from_ne_bytes(hash.to_ne_bytes())
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lock_key_is_stable_and_differs_by_name() {
        assert_eq!(lock_key("user.outbox"), lock_key("user.outbox"));
        assert_ne!(lock_key("user.outbox"), lock_key("profile.outbox"));
        // FNV-1a 64 의 알려진 값
        assert_eq!(lock_key(""), 0xcbf2_9ce4_8422_2325_u64 as i64);
    }
}
