//! Langlez 서버. 모든 도메인을 한 프로세스로 띄운다(모듈러 모놀리스).
//!
//! 도메인마다 자기 스키마 풀을 열고 `start` 한 뒤 라우터를 합친다.
//! 서비스를 나눌 때는 이 파일처럼 도메인 하나만 조립하는 바이너리를 만들면 된다.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Context;
use axum::Router;
use langlez_attachment::Attachment;
use langlez_profile::Profile;
use langlez_share::auth::Authenticator;
use langlez_share::events::EventBus;
use langlez_share::web::Catalog;
use langlez_share::{config, db, web};
use langlez_user::User;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

struct Settings {
    bind: SocketAddr,
    database_url: String,
    db_max_connections: u32,
    supabase_url: String,
}

impl Settings {
    fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            bind: config::parse_or("BIND_ADDR", SocketAddr::from(([0, 0, 0, 0], 8080)))?,
            database_url: config::or("DATABASE_URL", "postgres://admin:admin@localhost:5432/langlez_db"),
            db_max_connections: config::parse_or("DB_MAX_CONNECTIONS", 10)?,
            supabase_url: config::required("SUPABASE_URL")?,
        })
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info,tower_http=info")))
        .init();

    let settings = Settings::from_env()?;
    let bus = Arc::new(EventBus::new());
    let connect = |schema| db::connect(&settings.database_url, schema, settings.db_max_connections);

    let attachment =
        Attachment::start(langlez_attachment::Config::from_env()?, connect(langlez_attachment::SCHEMA).await?, &bus)
            .await?;
    let user = User::start(langlez_user::Config::from_env()?, connect(langlez_user::SCHEMA).await?, &bus).await?;
    let profile =
        Profile::start(langlez_profile::Config::from_env(), connect(langlez_profile::SCHEMA).await?, &bus).await?;

    let catalog =
        Arc::new(Catalog::new(&[langlez_attachment::MESSAGES, langlez_user::MESSAGES, langlez_profile::MESSAGES]));
    let authenticator = Arc::new(Authenticator::new(&settings.supabase_url));
    let router = Router::new().merge(attachment.router()).merge(user.router()).merge(profile.router());
    let app = web::finish(router, catalog, authenticator);

    let listener =
        TcpListener::bind(settings.bind).await.with_context(|| format!("{} 에 바인드할 수 없다", settings.bind))?;
    tracing::info!(addr = %settings.bind, "서버 시작");
    axum::serve(listener, app).with_graceful_shutdown(shutdown_signal()).await?;
    tracing::info!("서버 종료");
    Ok(())
}

/// Ctrl+C 나 SIGTERM 을 받으면 새 연결을 받지 않고 처리 중인 요청을 마친 뒤 끝낸다.
async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.expect("Ctrl+C 핸들러를 걸 수 없다");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM 핸들러를 걸 수 없다")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    tracing::info!("종료 신호를 받았다");
}
