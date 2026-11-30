use std::{
    env,
    process::{Command, ExitCode},
};

use litellm_db_testing::{Error, MigratedPostgres};

#[tokio::main]
async fn main() -> Result<ExitCode, Error> {
    let postgres = MigratedPostgres::start().await?;
    for package in ["repositories", "db-migrate"] {
        let status = Command::new(env::var("CARGO").unwrap_or_else(|_| "cargo".to_owned()))
            .args(["sqlx", "prepare"])
            .args(env::args().skip(1))
            .args(["--", "--all-targets", "--all-features"])
            .current_dir(
                std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("..")
                    .join(package),
            )
            .env("DATABASE_URL", postgres.url())
            .env("SQLX_OFFLINE", "false")
            .status()
            .map_err(Error::Prepare)?;

        if !status.success() {
            return Ok(ExitCode::FAILURE);
        }
    }
    Ok(ExitCode::SUCCESS)
}
