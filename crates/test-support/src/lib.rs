//! 도메인 통합 테스트 도구.
//!
//! - [`harness`]: 컨테이너를 한 번만 띄우고 모든 테스트가 함께 쓰는 하네스(libtest-mimic)
//! - [`postgres`]: Postgres 컨테이너
//! - [`supabase`]: 가짜 Supabase(JWKS, 토큰 발급, Admin API 기록)
//! - [`eventually`]: 비동기 결과 기다리기

pub mod harness;
pub mod postgres;
pub mod supabase;

use std::fmt::Debug;
use std::future::Future;
use std::time::Duration;

/// `actual` 이 `expected` 가 될 때까지 0.1초마다 다시 본다. 15초 안에 안 되면 마지막 값으로 실패한다.
pub async fn eventually<T, F, Fut>(expected: T, mut actual: F)
where
    T: PartialEq + Debug,
    F: FnMut() -> Fut,
    Fut: Future<Output = T>,
{
    let mut last = actual().await;
    for _ in 0..150 {
        if last == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        last = actual().await;
    }
    assert_eq!(last, expected);
}
