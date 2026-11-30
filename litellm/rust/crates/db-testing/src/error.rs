use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("starting the Postgres container")]
    Container(#[from] testcontainers_modules::testcontainers::TestcontainersError),
    #[error("connecting to the Postgres container")]
    Connect(#[from] sqlx::Error),
    #[error("running the migration task")]
    Worker(#[from] tokio::task::JoinError),
    #[error("applying the packaged SQL migrations")]
    Migrate(#[from] litellm_db_migrate::Error),
    #[error("running cargo sqlx prepare")]
    Prepare(#[source] io::Error),
}
