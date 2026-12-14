//! 주기 작업.
//!
//! - 시각은 Unix 시각 기준 `period` 의 배수 + `offset` 이다(매분 0초, 매시 0분, 매일 04:00 KST 등). 인스턴스가 여럿이어도 같은 시각에 깨어난다.
//! - 깨어나면 Postgres advisory lock(작업 이름)을 잡은 한 곳만 돈다. 못 잡으면 그 회차는 건너뛴다.
//!   시계가 어긋나면 드물게 두 인스턴스가 차례로 돌 수 있으니 작업은 다시 돌아도 결과가 같아야 한다.
//! - 회차가 늦어지면 놓친 시각은 건너뛴다. 작업이 실패하거나 panic 해도 다음 회차는 돈다.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::PgPool;

/// 언제 돌지.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Every {
    period: Duration,
    offset: Duration,
}

impl Every {
    /// `period` 마다(Unix 시각 기준 배수).
    pub const fn period(period: Duration) -> Self {
        Self { period, offset: Duration::ZERO }
    }

    /// 매일 UTC `hour` 시 `minute` 분. KST 04:00 은 UTC 19:00 이다.
    pub const fn daily_at_utc(hour: u64, minute: u64) -> Self {
        Self { period: Duration::from_secs(24 * 60 * 60), offset: Duration::from_secs(hour * 60 * 60 + minute * 60) }
    }

    /// `now`(Unix 시각) 뒤 처음 돌 시각까지 남은 시간.
    fn until_next(&self, now: Duration) -> Duration {
        let (period, offset, now) = (self.period.as_millis(), self.offset.as_millis(), now.as_millis());
        let next = if now < offset { offset } else { ((now - offset) / period + 1) * period + offset };
        Duration::from_millis(u64::try_from(next - now).unwrap_or(u64::MAX))
    }
}

/// `name` 작업을 `every` 마다 돌린다. 락 이름이 DB 전체에서 같으므로 도메인을 앞에 붙인다(`user.archive-withdrawn`).
pub fn spawn<F, Fut>(pool: PgPool, name: impl Into<String>, every: Every, job: F)
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    let name = name.into();
    tokio::spawn(async move {
        loop {
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
            tokio::time::sleep(every.until_next(now)).await;
            let lock = match crate::db::try_lock(&pool, &name).await {
                Ok(Some(lock)) => lock,
                Ok(None) => continue,
                Err(error) => {
                    tracing::warn!(job = name, %error, "작업 락을 잡을 수 없다");
                    continue;
                }
            };
            match tokio::spawn(job()).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::error!(job = name, ?error, "주기 작업 실패"),
                Err(error) => tracing::error!(job = name, %error, "주기 작업이 중단됐다"),
            }
            if let Err(error) = lock.commit().await {
                tracing::warn!(job = name, %error, "작업 락을 풀 수 없다(연결이 끊기면 풀린다)");
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: Duration = Duration::from_secs(60);

    #[test]
    fn next_run_is_next_multiple_of_period() {
        let every = Every::period(MINUTE);

        assert_eq!(every.until_next(Duration::from_secs(120)), MINUTE);
        assert_eq!(every.until_next(Duration::from_secs(121)), Duration::from_secs(59));
        assert_eq!(every.until_next(Duration::from_millis(179_999)), Duration::from_millis(1));
    }

    #[test]
    fn daily_runs_at_offset_of_the_day() {
        let every = Every::daily_at_utc(19, 0);
        let day = 24 * 60 * 60;

        assert_eq!(every.until_next(Duration::from_secs(10 * day + 18 * 3600)), Duration::from_secs(3600));
        assert_eq!(every.until_next(Duration::from_secs(10 * day + 19 * 3600)), Duration::from_secs(day));
        assert_eq!(every.until_next(Duration::from_secs(10 * day + 20 * 3600)), Duration::from_secs(23 * 3600));
        assert_eq!(every.until_next(Duration::ZERO), Duration::from_secs(19 * 3600));
    }
}
