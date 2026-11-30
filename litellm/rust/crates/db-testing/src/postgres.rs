use std::{path::Path, time::Duration};

use sqlx::PgPool;
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{ContainerAsync, ImageExt, runners::AsyncRunner},
};

use crate::{Error, PRISMA_MIGRATIONS_DIR};

const POSTGRES_TAG: &str =
    "16@sha256:e17e86066e5ef83e0952a9347f5c792b7ece00972e2aa787a6986f471b3dd3d5";

pub struct MigratedPostgres {
    _container: ContainerAsync<Postgres>,
    url: String,
    pool: PgPool,
}

impl MigratedPostgres {
    pub async fn start() -> Result<Self, Error> {
        let container = Postgres::default().with_tag(POSTGRES_TAG).start().await?;
        let url = format!(
            "postgres://postgres:postgres@{}:{}/postgres",
            container.get_host().await?,
            container.get_host_port_ipv4(5432).await?,
        );
        let pool = PgPool::connect(&url).await?;
        let migration_url = url.clone();
        tokio::task::spawn_blocking(move || {
            litellm_db_migrate::deploy(
                &migration_url,
                "public",
                Path::new(PRISMA_MIGRATIONS_DIR),
                Duration::from_secs(600),
                Duration::from_secs(30),
            )
        })
        .await??;
        Ok(Self {
            _container: container,
            url,
            pool,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}
