//! Full migration names and durable attempt records shared with existing Prisma installations.

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
};

use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    Error, UNCONFIRMED_LOG,
    connection::{self, Session},
    db_error, identifier, policy,
};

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

    fn ensure(&self, conn: &mut Session, url: &str, baseline: bool) -> Result<(), Error> {
        let db = |e| db_error(url, &e);
        conn.exec("SET LOCAL row_security = off", &[]).map_err(db)?;
        let exists = !conn
            .exec(
                "SELECT 1 WHERE to_regclass($1) IS NOT NULL",
                &[Some(&self.table)],
            )
            .map_err(db)?
            .rows
            .is_empty();
        if exists
            && !conn
                .exec(&format!("SELECT 1 FROM {} LIMIT 1", self.table), &[])
                .map_err(db)?
                .rows
                .is_empty()
        {
            return Ok(());
        }
        let user_tables = "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relkind IN ('r', 'p') AND c.relname <> '_prisma_migrations'
            AND lower(c.relname) NOT IN ('spatial_ref_sys','geometry_columns','geography_columns','raster_columns','raster_overviews') LIMIT 1";
        if !baseline
            && !conn
                .exec(user_tables, &[Some(self.schema)])
                .map_err(db)?
                .rows
                .is_empty()
        {
            return Err(Error::ExistingSchema(self.schema.to_owned()));
        }
        if !exists {
            if conn
                .exec(
                    "SELECT 1 FROM pg_namespace WHERE nspname = $1",
                    &[Some(self.schema)],
                )
                .map_err(db)?
                .rows
                .is_empty()
            {
                conn.exec(&format!("CREATE SCHEMA {}", identifier(self.schema)), &[])
                    .map_err(db)?;
            }
            conn.exec(&format!("CREATE TABLE {} (
                id varchar(36) PRIMARY KEY NOT NULL, checksum varchar(64) NOT NULL, finished_at timestamptz,
                migration_name varchar(255) NOT NULL, logs text, rolled_back_at timestamptz,
                started_at timestamptz NOT NULL DEFAULT now(), applied_steps_count integer NOT NULL DEFAULT 0)", self.table), &[]).map_err(db)?;
        }
        Ok(())
    }

    pub fn pending(
        &self,
        conn: &mut Session,
        url: &str,
        directory: &Path,
    ) -> Result<Vec<Script>, Error> {
        let db = |e| db_error(url, &e);
        conn.exec("BEGIN", &[]).map_err(db)?;
        self.ensure(conn, url, false)?;
        let failed = conn
            .exec(
                &format!(
                    "SELECT migration_name,
                     to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') || '+00:00',
                     coalesce(logs, '') FROM {} WHERE finished_at IS NULL AND rolled_back_at IS NULL
                     ORDER BY started_at LIMIT 1",
                    self.table
                ),
                &[],
            )
            .map_err(db)?;
        if let Some(row) = failed.rows.into_iter().next() {
            let [name, started_at, logs] = fields(row)?;
            return Err(Error::UnfinishedMigration {
                name,
                started_at,
                logs: connection::redact(url, &logs),
            });
        }
        let finished = conn
            .exec(
                &format!(
                    "SELECT migration_name, checksum FROM {}
            WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL",
                    self.table
                ),
                &[],
            )
            .map_err(db)?
            .rows
            .into_iter()
            .map(fields::<2>)
            .collect::<Result<Vec<_>, _>>()?;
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
        for [name, checksum] in &finished {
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
        let applied: Vec<_> = finished.into_iter().map(|[name, _]| name).collect();
        let pending = policy::pending_names(&names, &applied)
            .into_iter()
            .map(|name| {
                let path = scripts
                    .get(&name)
                    .ok_or_else(|| Error::MissingFile(PathBuf::from(&name)))?;
                Script::read(name, path)
            })
            .collect::<Result<_, _>>()?;
        conn.exec("COMMIT", &[]).map_err(db)?;
        Ok(pending)
    }

    pub fn resolve(
        &self,
        conn: &mut Session,
        url: &str,
        directory: &Path,
        name: &str,
        applied: bool,
        started: Option<&str>,
    ) -> Result<(), Error> {
        let db = |e| db_error(url, &e);
        conn.exec("SET LOCAL row_security = off", &[]).map_err(db)?;
        if applied {
            if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\']) {
                return Err(Error::InvalidName);
            }
            self.ensure(conn, url, true)?;
            let done = conn
                .exec(
                    &format!(
                        "SELECT 1 FROM {} WHERE migration_name = $1 AND finished_at IS NOT NULL
                AND rolled_back_at IS NULL LIMIT 1",
                        self.table
                    ),
                    &[Some(name)],
                )
                .map_err(db)?;
            if !done.rows.is_empty() {
                return Ok(());
            }
        }
        let updated = conn.exec(&format!("UPDATE {} SET rolled_back_at = now() WHERE migration_name = $1
            AND finished_at IS NULL AND rolled_back_at IS NULL AND ($2::text::timestamptz IS NULL OR
            (started_at = $2::text::timestamptz AND applied_steps_count = 0 AND NOT starts_with(coalesce(logs, ''), $3)))", self.table),
            &[Some(name), started, Some(UNCONFIRMED_LOG)]).map_err(db)?;
        if applied {
            let script =
                Script::read(name.to_owned(), &directory.join(name).join("migration.sql"))?;
            let insert = conn.exec(&format!("INSERT INTO {} (id, checksum, migration_name, finished_at) VALUES ($1, $2, $3, now())", self.table),
                &[Some(&Uuid::new_v4().to_string()), Some(&script.checksum), Some(name)]).map_err(db)?;
            if insert.affected != 1 {
                return Err(Error::History(format!(
                    "Could not record migration {name} in migration history"
                )));
            }
        } else if updated.affected == 0 && started.is_none() {
            return Err(Error::History(format!(
                "Migration {name} has no unfinished record to roll back"
            )));
        }
        Ok(())
    }
}

pub(crate) fn fields<const N: usize>(row: Vec<Option<String>>) -> Result<[String; N], Error> {
    row.into_iter()
        .collect::<Option<Vec<_>>>()
        .and_then(|values| values.try_into().ok())
        .ok_or_else(|| Error::History("Invalid record in migration history".into()))
}
