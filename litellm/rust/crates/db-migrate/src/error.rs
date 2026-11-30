//! Migration failures surfaced to the proxy and the migration job.

use std::path::PathBuf;

/// Separates retryable connection failures, operator actions, and failures tied to a migration.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("Database schema {0} is not empty and has no migration history")]
    ExistingSchema(String),
    #[error("{0}")]
    InvalidMigrationHistory(String),
    #[error("Migration {name} started at {started_at} has no completion record. {logs}")]
    UnfinishedMigration {
        name: String,
        started_at: String,
        logs: String,
    },
    #[error("Migration {name} failed ({sqlstate:?}): {detail}")]
    MigrationFailed {
        name: String,
        sqlstate: Option<String>,
        detail: String,
    },
    #[error("{0}")]
    Connection(String),
    #[error("Database {0} does not exist")]
    MissingDatabase(String),
    #[error("SQL migration deploy timed out")]
    Timeout,
    #[error("Missing migration SQL file: {0}")]
    MissingFile(PathBuf),
    #[error("Invalid migration directory name")]
    InvalidName,
    #[error("{0}")]
    History(String),
    #[error("Could not read the migration directory")]
    Io(#[from] std::io::Error),
}
