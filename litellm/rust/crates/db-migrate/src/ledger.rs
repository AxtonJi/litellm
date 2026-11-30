//! Full migration names and durable attempt records shared with existing Prisma installations.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use uuid::Uuid;

use crate::{Error, UNCONFIRMED_LOG, connection, db_error, identifier, policy, raw};

pub(crate) struct Script {
    pub name: String,
    pub checksum: String,
    pub text: String,
}

impl Script {
    pub fn read(name: String, path: &Path) -> Result<Self, Error> {
        let bytes = fs::read(path).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                Error::MissingFile(path.to_owned())
            } else {
                Error::Io(e)
            }
        })?;
        let checksum = hex::encode(Sha256::digest(&bytes));
        let text =
            String::from_utf8(bytes).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(Self {
            name,
            checksum,
            text,
        })
    }
}

/// The qualified history table; dynamic SQL uses only its quoted identifiers.
pub(crate) struct Ledger<'a> {
    pub table: String,
    pub schema: &'a str,
}

impl<'a> Ledger<'a> {
    pub fn new(schema: &'a str) -> Self {
        Self {
            table: format!("{}.\"_prisma_migrations\"", identifier(schema)),
            schema,
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the history table uses the configured schema"
    )]
    async fn ensure(
        &self,
        conn: &mut PgConnection,
        url: &str,
        baseline: bool,
    ) -> Result<(), Error> {
        raw(conn, "SET LOCAL row_security = off")
            .await
            .map_err(|e| db_error(url, &e))?;
        let exists: bool = sqlx::query_scalar!(
            r#"SELECT to_regclass($1) IS NOT NULL AS "exists!""#,
            self.table
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| db_error(url, &e))?;
        let populated = exists
            && sqlx::query_scalar::<_, bool>(AssertSqlSafe(format!(
                "SELECT EXISTS(SELECT FROM {})",
                self.table
            )))
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| db_error(url, &e))?;
        if populated {
            return Ok(());
        }
        if !baseline && sqlx::query_scalar!(
            r#"SELECT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND c.relname <> '_prisma_migrations'
             AND lower(c.relname) NOT IN ('spatial_ref_sys','geometry_columns','geography_columns','raster_columns','raster_overviews')) AS "exists!""#, self.schema
        ).fetch_one(&mut *conn).await.map_err(|e| db_error(url, &e))? {
            return Err(Error::ExistingSchema(self.schema.to_owned()));
        }
        if !exists {
            let namespace: bool = sqlx::query_scalar!(
                r#"SELECT EXISTS(SELECT FROM pg_namespace WHERE nspname = $1) AS "exists!""#,
                self.schema
            )
            .fetch_one(&mut *conn)
            .await
            .map_err(|e| db_error(url, &e))?;
            if !namespace {
                raw(conn, format!("CREATE SCHEMA {}", identifier(self.schema)))
                    .await
                    .map_err(|e| db_error(url, &e))?;
            }
            raw(conn, format!("CREATE TABLE {} (id varchar(36) PRIMARY KEY NOT NULL, checksum varchar(64) NOT NULL, \
                finished_at timestamptz, migration_name varchar(255) NOT NULL, logs text, rolled_back_at timestamptz, \
                started_at timestamptz NOT NULL DEFAULT now(), applied_steps_count integer NOT NULL DEFAULT 0)", self.table))
                .await.map_err(|e| db_error(url, &e))?;
        }
        Ok(())
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the history table uses the configured schema"
    )]
    pub async fn pending(
        &self,
        conn: &mut PgConnection,
        url: &str,
        directory: &Path,
    ) -> Result<Vec<Script>, Error> {
        let mut tx = conn.begin().await.map_err(|e| db_error(url, &e))?;
        self.ensure(&mut tx, url, false).await?;
        let failed: Option<(String, String, String)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT migration_name, started_at::text, coalesce(logs, '') FROM {} WHERE finished_at IS NULL AND rolled_back_at IS NULL ORDER BY started_at LIMIT 1",
            self.table
        ))).fetch_optional(&mut *tx).await.map_err(|e| db_error(url, &e))?;
        if let Some((name, started_at, logs)) = failed {
            return Err(Error::UnfinishedMigration {
                name,
                started_at,
                logs: connection::redact(url, &logs),
            });
        }
        let finished: Vec<(String,String)> = sqlx::query_as(AssertSqlSafe(format!(
            "SELECT migration_name, checksum FROM {} WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL", self.table
        ))).fetch_all(&mut *tx).await.map_err(|e| db_error(url, &e))?;
        let mut scripts = BTreeMap::new();
        for entry in fs::read_dir(directory)? {
            let path = entry?.path();
            if path.is_dir() {
                let name = path
                    .file_name()
                    .and_then(|v| v.to_str())
                    .ok_or(Error::InvalidName)?
                    .to_owned();
                let script = path.join("migration.sql");
                if !script.is_file() {
                    return Err(Error::MissingFile(script));
                }
                scripts.insert(name, script);
            }
        }
        for (name, checksum) in &finished {
            if let Some(path) = scripts.get(name) {
                let bytes = fs::read(path)?;
                if !policy::matches_migration_checksum(name, &bytes, checksum) {
                    return Err(Error::InvalidMigrationHistory(format!(
                        "Migration {name} has an unrecognized checksum. History records {checksum}, but {} has SHA-256 {:x}. Verify the applied SQL and restore the matching migration file before retrying.",
                        path.display(),
                        Sha256::digest(&bytes)
                    )));
                }
            }
        }
        let names: Vec<_> = scripts.keys().cloned().collect();
        let applied: Vec<_> = finished.into_iter().map(|(name, _)| name).collect();
        let pending = policy::pending_names(&names, &applied)
            .into_iter()
            .map(|name| {
                let path = scripts
                    .get(&name)
                    .ok_or_else(|| Error::MissingFile(PathBuf::from(&name)))?;
                Script::read(name, path)
            })
            .collect::<Result<_, _>>()?;
        tx.commit().await.map_err(|e| db_error(url, &e))?;
        Ok(pending)
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the history table uses the configured schema"
    )]
    pub async fn resolve(
        &self,
        conn: &mut PgConnection,
        url: &str,
        directory: &Path,
        name: &str,
        applied: bool,
        started: Option<&str>,
    ) -> Result<(), Error> {
        raw(conn, "SET LOCAL row_security = off")
            .await
            .map_err(|e| db_error(url, &e))?;
        if applied {
            if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
                return Err(Error::InvalidName);
            }
            self.ensure(conn, url, true).await?;
            let done: bool = sqlx::query_scalar(AssertSqlSafe(format!("SELECT EXISTS (SELECT FROM {} WHERE migration_name = $1 AND finished_at IS NOT NULL AND rolled_back_at IS NULL)", self.table)))
                .bind(name).fetch_one(&mut *conn).await.map_err(|e| db_error(url, &e))?;
            if done {
                return Ok(());
            }
        }
        let updated = sqlx::query(AssertSqlSafe(format!("UPDATE {} SET rolled_back_at = now() WHERE migration_name = $1 AND finished_at IS NULL AND rolled_back_at IS NULL \
            AND ($2::text::timestamptz IS NULL OR (started_at = $2::text::timestamptz AND applied_steps_count = 0 AND NOT starts_with(coalesce(logs, ''), $3)))", self.table)))
            .bind(name).bind(started).bind(UNCONFIRMED_LOG).execute(&mut *conn).await.map_err(|e| db_error(url, &e))?;
        if applied {
            let script =
                Script::read(name.to_owned(), &directory.join(name).join("migration.sql"))?;
            let insert = sqlx::query(AssertSqlSafe(format!("INSERT INTO {} (id, checksum, migration_name, finished_at) VALUES ($1, $2, $3, now())", self.table)))
                .bind(Uuid::new_v4().to_string()).bind(script.checksum).bind(name).execute(conn).await.map_err(|e| db_error(url, &e))?;
            if insert.rows_affected() != 1 {
                return Err(Error::History(format!(
                    "Could not record migration {name} in migration history"
                )));
            }
        } else if updated.rows_affected() == 0 && started.is_none() {
            return Err(Error::History(format!(
                "Migration {name} has no unfinished record to roll back"
            )));
        }
        Ok(())
    }
}
