//! 통합 테스트 하네스.
//!
//! `#[tokio::test]` 는 테스트마다 런타임이 따로라 컨테이너·커넥션 풀·서버를 함께 쓸 수 없다.
//! 여기서는 런타임 하나에 공용 컨텍스트(컨테이너, 앱 서버)를 처음 쓰는 테스트가 만들고,
//! 모든 테스트가 끝나면 그 런타임 안에서 지워 컨테이너도 함께 정리한다.
//! 필터·`--list`·`--test-threads` 등 `cargo test` 인자는 그대로 쓴다.
//!
//! ```ignore
//! // Cargo.toml: [[test]] name = "api", harness = false
//! fn main() -> ExitCode {
//!     harness::run(TestApp::start, langlez_test_support::trials![issue_returns_201, ...])
//! }
//!
//! async fn issue_returns_201(app: Arc<TestApp>) { ... }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::process::ExitCode;
use std::sync::Arc;

use libtest_mimic::{Arguments, Trial};
use tokio::sync::OnceCell;

/// 테스트 함수 하나. 공용 컨텍스트를 받아 실패하면 panic 한다.
pub type TestFn<C> = fn(Arc<C>) -> Pin<Box<dyn Future<Output = ()> + Send>>;

/// `async fn 이름(ctx: Arc<C>)` 들을 (이름, 함수) 목록으로 만든다.
#[macro_export]
macro_rules! trials {
    ($($name:ident),* $(,)?) => {
        vec![$((
            stringify!($name),
            (|ctx| ::std::boxed::Box::pin($name(ctx))) as $crate::harness::TestFn<_>,
        )),*]
    };
}

/// `setup` 으로 공용 컨텍스트를 한 번 만들고 `trials` 를 병렬로 돌린다.
pub fn run<C, S, F>(setup: S, trials: Vec<(&'static str, TestFn<C>)>) -> ExitCode
where
    C: Send + Sync + 'static,
    S: Fn() -> F + Send + Sync + 'static,
    F: Future<Output = C> + Send,
{
    let arguments = Arguments::from_args();
    let runtime = Arc::new(tokio::runtime::Builder::new_multi_thread().enable_all().build().expect("테스트 런타임"));
    let context: Arc<OnceCell<Arc<C>>> = Arc::new(OnceCell::new());
    let setup = Arc::new(setup);

    let tests = trials
        .into_iter()
        .map(|(name, test)| {
            let (runtime, context, setup) = (runtime.clone(), context.clone(), setup.clone());
            Trial::test(name, move || {
                runtime.block_on(async {
                    let ctx = context.get_or_init(|| async { Arc::new(setup().await) }).await.clone();
                    test(ctx).await;
                });
                Ok(())
            })
        })
        .collect();
    let conclusion = libtest_mimic::run(&arguments, tests);

    // 컨테이너는 drop 때 런타임 안에서 지워진다
    runtime.block_on(async move { drop(context) });
    conclusion.exit_code()
}
