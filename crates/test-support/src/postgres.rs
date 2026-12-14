use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt};
use testcontainers_modules::postgres::Postgres as PostgresImage;

/// 로컬 compose 와 같은 `postgres:16` 컨테이너. drop 하면 지워진다.
pub struct Postgres {
    pub url: String,
    _container: ContainerAsync<PostgresImage>,
}

impl Postgres {
    pub async fn start() -> anyhow::Result<Self> {
        let container = PostgresImage::default().with_tag("16").start().await?;
        let port = container.get_host_port_ipv4(5432).await?;
        Ok(Self { url: format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres"), _container: container })
    }
}
