//! 환경변수 읽기. 설정은 모두 환경변수로 받는다.

use std::env;
use std::str::FromStr;

use anyhow::{Context, anyhow};

/// 꼭 있어야 하는 값. 없으면 기동에 실패한다.
pub fn required(name: &str) -> anyhow::Result<String> {
    env::var(name).map_err(|_| anyhow!("환경변수 {name} 가 없다"))
}

/// 없으면 `default` 를 쓴다(기본값은 로컬 docker compose 에 맞춘다).
pub fn or(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_owned())
}

/// 없으면 `default`, 있으면 `T` 로 읽는다. 읽지 못하면 기동에 실패한다.
pub fn parse_or<T>(name: &str, default: T) -> anyhow::Result<T>
where
    T: FromStr,
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("환경변수 {name} 값 {value:?} 를 읽을 수 없다")),
        Err(_) => Ok(default),
    }
}
