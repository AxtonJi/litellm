//! Independent Rust process for the cross-host migration tests.
use std::{env, error::Error, path::Path, time::Duration};

const TIMEOUT: Duration = Duration::from_secs(45);

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let [schema, directory]: [String; 2] = env::args()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| "expected schema and migration directory")?;
    litellm_db_migrate::deploy(
        &env::var("DATABASE_URL")?,
        &schema,
        Path::new(&directory),
        TIMEOUT,
        TIMEOUT,
    )
    .await?;
    Ok(())
}
