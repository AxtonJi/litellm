mod error;
mod postgres;

pub use error::Error;
pub const PRISMA_MIGRATIONS_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../proxy-extras/litellm_proxy_extras/migrations"
);
pub use postgres::MigratedPostgres;
