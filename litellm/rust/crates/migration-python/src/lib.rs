//! Python bindings for the shared PostgreSQL migration engine.

use std::{path::PathBuf, time::Duration};

use litellm_db_migrate::{Error, policy};
use litellm_tracing::{Level, Logger, Metadata, Record, Sink};
use pyo3::{
    create_exception,
    exceptions::{PyFileNotFoundError, PyRuntimeError, PyTimeoutError, PyValueError},
    prelude::*,
};

create_exception!(_migration_engine, ExistingSchemaError, PyRuntimeError);
create_exception!(_migration_engine, InvalidHistoryError, PyRuntimeError);
create_exception!(_migration_engine, UnfinishedError, PyRuntimeError);
create_exception!(_migration_engine, FailedError, PyRuntimeError);
create_exception!(_migration_engine, ConnectionError, PyRuntimeError);
create_exception!(_migration_engine, MissingDatabaseError, PyRuntimeError);

/// Forwards migration progress to the same handler the proxy uses during startup.
struct Progress(Py<PyAny>);

impl Sink for Progress {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("litellm_db_migrate") && *metadata.level() <= Level::INFO
    }

    fn emit(&self, record: &Record) {
        let level = match *record.metadata.level() {
            Level::ERROR => 40,
            Level::WARN => 30,
            _ => 20,
        };
        Python::attach(|py| {
            if let Err(error) = self.0.call_method1(py, "log", (level, &record.message)) {
                error.write_unraisable(py, Some(self.0.bind(py)));
            }
        });
    }
}

fn translate(error: Error) -> PyErr {
    match error {
        Error::ExistingSchema(_) => ExistingSchemaError::new_err(error.to_string()),
        Error::InvalidMigrationHistory(text) => InvalidHistoryError::new_err(text),
        Error::UnfinishedMigration {
            name,
            started_at,
            logs,
        } => UnfinishedError::new_err((name, started_at, logs)),
        Error::MigrationFailed {
            name,
            sqlstate,
            detail,
        } => FailedError::new_err((name, sqlstate, detail)),
        Error::Connection(text) => ConnectionError::new_err(text),
        Error::MissingDatabase(name) => MissingDatabaseError::new_err(name),
        Error::Timeout => PyTimeoutError::new_err(error.to_string()),
        Error::MissingFile(path) => {
            PyFileNotFoundError::new_err(format!("Missing migration SQL file: {}", path.display()))
        }
        Error::InvalidName => PyValueError::new_err(error.to_string()),
        Error::History(text) => PyRuntimeError::new_err(text),
        Error::Io(error) => error.into(),
    }
}

#[pyfunction]
fn libpq_version(py: Python<'_>) -> PyResult<i32> {
    let path = py
        .import("litellm_proxy_extras.migration_connection")?
        .getattr("_libpq_library")?
        .call0()?
        .extract::<PathBuf>()?;
    // psycopg has already imported its libpq from this distribution.
    unsafe { litellm_db_migrate::initialize_libpq(&path) }.map_err(translate)
}

fn run<T: Send>(operation: impl FnOnce() -> Result<T, Error> + Send) -> PyResult<T> {
    Python::attach(|py| {
        libpq_version(py)?;
        let logger = py
            .import("litellm_proxy_extras._logging")?
            .getattr("logger")?
            .unbind();
        let progress = Logger::new(Progress(logger));
        py.detach(|| progress.scope(operation)).map_err(translate)
    })
}

fn duration(seconds: f64) -> PyResult<Duration> {
    Duration::try_from_secs_f64(seconds)
        .map_err(|_| PyValueError::new_err("Migration timeout must be finite and nonnegative"))
}

#[pyfunction]
fn deploy(
    database_url: String,
    schema: String,
    migrations_dir: PathBuf,
    timeout: f64,
    lock_timeout: f64,
) -> PyResult<usize> {
    let timeout = duration(timeout)?;
    let lock_timeout = duration(lock_timeout)?;
    run(|| {
        litellm_db_migrate::deploy(
            &database_url,
            &schema,
            &migrations_dir,
            timeout,
            lock_timeout,
        )
    })
}

#[pyfunction]
#[pyo3(signature = (database_url, schema, migrations_dir, name, applied, expected_started_at, lock_timeout))]
fn resolve(
    database_url: String,
    schema: String,
    migrations_dir: PathBuf,
    name: String,
    applied: bool,
    expected_started_at: Option<String>,
    lock_timeout: f64,
) -> PyResult<()> {
    let lock_timeout = duration(lock_timeout)?;
    run(|| {
        litellm_db_migrate::resolve(
            &database_url,
            &schema,
            &migrations_dir,
            &name,
            applied,
            expected_started_at.as_deref(),
            lock_timeout,
        )
    })
}

#[pyfunction]
#[pyo3(signature = (database_url, schema, migrations_dir, name, started_at, legacy, lock_timeout))]
fn recover(
    database_url: String,
    schema: String,
    migrations_dir: PathBuf,
    name: String,
    started_at: Option<String>,
    legacy: bool,
    lock_timeout: f64,
) -> PyResult<bool> {
    let lock_timeout = duration(lock_timeout)?;
    run(|| {
        litellm_db_migrate::recover(
            &database_url,
            &schema,
            &migrations_dir,
            &name,
            started_at.as_deref(),
            legacy,
            lock_timeout,
        )
    })
}

#[pyfunction]
fn is_inert_migration(script: String) -> bool {
    litellm_db_migrate::is_inert_migration(&script)
}

#[pyfunction]
fn matches_migration_checksum(name: String, source: &[u8], checksum: String) -> bool {
    policy::matches_migration_checksum(&name, source, &checksum)
}

#[pyfunction]
fn pending_names(bundled: Vec<String>, finished: Vec<String>) -> Vec<String> {
    policy::pending_names(&bundled, &finished)
}

#[pyfunction]
fn unrecognized_history(bundled: Vec<String>, active: Vec<String>) -> Vec<String> {
    policy::unrecognized_history(&bundled, &active)
}

#[pyfunction]
fn newer_than_build(bundled: Vec<String>, finished: Vec<String>) -> Vec<String> {
    policy::newer_than_build(&bundled, &finished)
}

#[pymodule(gil_used = true)]
fn _migration_engine(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add("ExistingSchemaError", py.get_type::<ExistingSchemaError>())?;
    m.add("InvalidHistoryError", py.get_type::<InvalidHistoryError>())?;
    m.add("UnfinishedError", py.get_type::<UnfinishedError>())?;
    m.add("FailedError", py.get_type::<FailedError>())?;
    m.add("ConnectionError", py.get_type::<ConnectionError>())?;
    m.add(
        "MissingDatabaseError",
        py.get_type::<MissingDatabaseError>(),
    )?;
    m.add_function(wrap_pyfunction!(libpq_version, m)?)?;
    m.add_function(wrap_pyfunction!(deploy, m)?)?;
    m.add_function(wrap_pyfunction!(resolve, m)?)?;
    m.add_function(wrap_pyfunction!(recover, m)?)?;
    m.add_function(wrap_pyfunction!(pending_names, m)?)?;
    m.add_function(wrap_pyfunction!(unrecognized_history, m)?)?;
    m.add_function(wrap_pyfunction!(newer_than_build, m)?)?;
    m.add_function(wrap_pyfunction!(matches_migration_checksum, m)?)?;
    m.add_function(wrap_pyfunction!(is_inert_migration, m)?)
}
