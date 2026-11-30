"""Deploy PostgreSQL migration.sql files using the existing Prisma migration history."""

from __future__ import annotations

import hashlib
import re
import time
from codecs import BOM_UTF8
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Timer
from typing import TYPE_CHECKING, Final
from uuid import uuid4

from litellm_proxy_extras._logging import logger
from litellm_proxy_extras._redaction import _redact_credentials
from litellm_proxy_extras.migration_lock import (
    PRISMA_LOCK,
    MigrationConnectionError,
    MigrationCoordinator,
    migration_lock,
)

if TYPE_CHECKING:
    import psycopg


UNCONFIRMED_LOG: Final = "SQL migration may have committed independently. Verify its effects before resolving."
_RETRYABLE: Final = frozenset({"40P01", "55P03", "57014"})


class ExistingSchema(RuntimeError):
    pass


class UnfinishedMigration(RuntimeError):
    def __init__(self, name: str, started_at: str, logs: str) -> None:
        super().__init__(f"Migration {name} started at {started_at} has no completion record. {logs}")
        self.name = name
        self.started_at = started_at
        self.logs = logs


class MigrationFailed(RuntimeError):
    def __init__(self, name: str, sqlstate: str | None, detail: str) -> None:
        super().__init__(f"Migration {name} failed ({sqlstate}): {detail}")
        self.name = name
        self.sqlstate = sqlstate
        self.detail = detail


def create_ledger(connection: psycopg.Connection[tuple[object, ...]], schema: str) -> None:
    from psycopg import sql

    connection.execute(
        sql.SQL(
            "CREATE TABLE {} (id varchar(36) PRIMARY KEY NOT NULL, checksum varchar(64) NOT NULL, "
            "finished_at timestamptz, migration_name varchar(255) NOT NULL, logs text, rolled_back_at timestamptz, "
            "started_at timestamptz NOT NULL DEFAULT now(), applied_steps_count integer NOT NULL DEFAULT 0)"
        ).format(sql.Identifier(schema, "_prisma_migrations"))
    )


def _ensure_ledger(connection: psycopg.Connection[tuple[object, ...]], schema: str, *, baseline: bool) -> None:
    from psycopg import sql

    ledger: Final = sql.Identifier(schema, "_prisma_migrations")
    exists: Final = connection.execute("SELECT to_regclass(%s)", (ledger.as_string(connection),)).fetchone()
    if exists is not None and exists[0] is not None:
        return
    tables: Final = connection.execute(
        "SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE n.nspname = %s AND c.relkind = 'r' "
        "AND lower(c.relname) NOT IN ('spatial_ref_sys', 'geometry_columns', 'geography_columns', "
        "'raster_columns', 'raster_overviews') LIMIT 1",
        (schema,),
    ).fetchone()
    if tables and not baseline:
        raise ExistingSchema(f"Database schema {schema} is not empty and has no migration history")
    namespace: Final = connection.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (schema,)).fetchone()
    if namespace is None:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    create_ledger(connection, schema)


@contextmanager
def _writer(database_url: str) -> Iterator[tuple[psycopg.Connection[tuple[object, ...]], MigrationCoordinator]]:
    with migration_lock(database_url, PRISMA_LOCK) as coordinator:
        import psycopg

        coordinator.release_statement_snapshot()
        try:
            with psycopg.connect(
                database_url, connect_timeout=10, autocommit=True, client_encoding="utf8", prepare_threshold=None
            ) as connection:
                yield connection, coordinator
        except psycopg.OperationalError as exc:
            raise MigrationConnectionError(_redact_credentials(str(exc))) from None
        except psycopg.Error as exc:
            raise RuntimeError(_redact_credentials(str(exc))) from None


@contextmanager
def _deadline(connection: psycopg.Connection[tuple[object, ...]], deadline: float) -> Iterator[Callable[[], None]]:
    import psycopg

    remaining: Final = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("SQL migration deploy timed out")
    done: Final = Event()

    def cancel() -> None:
        # A cancel arriving between statements can miss the query that needs to stop.
        while not done.is_set():
            connection.cancel_safe()
            done.wait(0.1)

    timer: Final = Timer(remaining, cancel)

    def stop() -> None:
        done.set()
        timer.cancel()
        timer.join()

    timer.start()
    try:
        yield stop
    except psycopg.errors.QueryCanceled:
        if time.monotonic() >= deadline:
            raise TimeoutError("SQL migration deploy timed out") from None
        raise
    finally:
        stop()


@contextmanager
def _standalone_writer(database_url: str, schema: str) -> Iterator[psycopg.Connection[tuple[object, ...]]]:
    import psycopg
    from psycopg import sql
    from psycopg.conninfo import conninfo_to_dict

    # PgBouncer can discard startup options. A fresh sentinel distinguishes an honored
    # search_path from a coincidental match on whichever backend served the check.
    sentinel: Final = f"litellm_{uuid4().hex}"
    search_path: Final = sql.SQL("{}, {}").format(sql.Identifier(schema), sql.Identifier(sentinel)).as_string()
    argument: Final = re.sub(r"([\\\s])", r"\\\1", search_path)
    options: Final = f"{conninfo_to_dict(database_url).get('options', '')} -csearch_path={argument}"
    hint: Final = "Set DIRECT_URL to the PostgreSQL writer to run a standalone migration in the configured schema."

    def connect() -> psycopg.Connection[tuple[object, ...]]:
        try:
            return psycopg.connect(
                database_url, connect_timeout=10, autocommit=True, client_encoding="utf8", options=options
            )
        except psycopg.Error as exc:
            if schema != "public":
                raise MigrationConnectionError(f"{hint} {_redact_credentials(str(exc))}") from None
            return psycopg.connect(database_url, connect_timeout=10, autocommit=True, client_encoding="utf8")

    with connect() as writer:
        routed: Final = writer.execute(
            "SELECT current_setting('search_path') = %s OR (%s AND "
            "current_schemas(true) = ARRAY['pg_catalog', 'public']::name[])",
            (search_path, schema == "public"),
        ).fetchone()
        if routed != (True,):
            raise MigrationConnectionError(hint)
        yield writer


def _execute_script(
    connection: psycopg.Connection[tuple[object, ...]],
    coordinator: MigrationCoordinator,
    database_url: str,
    schema: str,
    source: bytes,
    record: str,
    deadline: float,
) -> None:
    import psycopg
    from psycopg import sql

    ledger: Final = sql.Identifier(schema, "_prisma_migrations")
    checkpoint: Final = sql.SQL(
        "UPDATE {} SET applied_steps_count = 1, logs = NULL WHERE id = %s "
        "AND rolled_back_at IS NULL AND finished_at IS NULL"
    ).format(ledger)

    def claim() -> None:
        result: Final = connection.execute(
            sql.SQL("UPDATE {} SET logs = %s WHERE id = %s AND rolled_back_at IS NULL AND finished_at IS NULL").format(
                ledger
            ),
            (UNCONFIRMED_LOG, record),
        )
        if result.rowcount != 1:
            raise RuntimeError("Migration history changed before its SQL could be applied")
        coordinator.check_connection()

    try:
        with connection.transaction():
            claim()
            current: Final = connection.execute("SHOW search_path").fetchone()
            previous: Final = str(current[0]) if current else ""
            connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            # Restore the borrowed backend's path in the same query, including files with an explicit COMMIT.
            connection.execute(
                source
                + sql.SQL("\n; SELECT set_config('search_path', {}, false)")
                .format(sql.Literal(previous))
                .as_bytes(connection),
                prepare=False,
            )
            coordinator.check_connection()
            connection.execute(checkpoint, (record,))
    except psycopg.errors.ActiveSqlTransaction:
        # PostgreSQL requires commands such as CREATE INDEX CONCURRENTLY to run alone.
        # The extended protocol rejects a multi-statement file before executing it.
        with _standalone_writer(database_url, schema) as writer:
            claim()
            with connection.transaction():
                claim()
                connection.execute("SELECT 1", prepare=False)
                with _deadline(writer, deadline):
                    writer.execute(source, prepare=True)
                connection.execute(checkpoint, (record,))


def _is_replayable_index(path: Path, source: bytes) -> bool:
    statement: Final = b"\n".join(line for line in source.splitlines() if not line.lstrip().startswith(b"--"))
    body: Final = statement.strip().removesuffix(b";")
    if b";" in body or not re.match(rb"CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY\s+IF\s+NOT\s+EXISTS\s+", body, re.I):
        return False
    packaged: Final = Path(__file__).with_name("migrations") / path.parent.name / "migration.sql"
    return packaged.is_file() and packaged.read_bytes() == source


def _apply(
    connection: psycopg.Connection[tuple[object, ...]],
    coordinator: MigrationCoordinator,
    database_url: str,
    schema: str,
    path: Path,
    deadline: float,
    stop_timer: Callable[[], None],
) -> None:
    import psycopg
    from psycopg import sql

    name: Final = path.parent.name
    script: Final = path.read_bytes()
    source: Final = script.removeprefix(BOM_UTF8)
    ledger: Final = sql.Identifier(schema, "_prisma_migrations")
    record: Final = str(uuid4())
    if time.monotonic() >= deadline:
        raise TimeoutError("SQL migration deploy timed out before applying " + name)
    connection.execute(
        sql.SQL("INSERT INTO {} (id, checksum, migration_name) VALUES (%s, %s, %s)").format(ledger),
        (record, hashlib.sha256(script).hexdigest(), name),
    )
    logger.info("Applying migration %s", name)
    try:
        _execute_script(connection, coordinator, database_url, schema, source, record, deadline)
    except (TimeoutError, MigrationConnectionError) as exc:
        replayable: Final = isinstance(exc, TimeoutError) and _is_replayable_index(path, script)
        stop_timer()
        with _deadline(connection, time.monotonic() + 5):
            connection.execute(
                sql.SQL(
                    "UPDATE {} SET rolled_back_at = now() WHERE id = %s AND (logs IS NULL OR (%s AND logs = %s)) "
                    "AND applied_steps_count = 0 AND rolled_back_at IS NULL AND finished_at IS NULL"
                ).format(ledger),
                (record, replayable, UNCONFIRMED_LOG),
            )
        raise
    except psycopg.Error as exc:
        if connection.broken or connection.closed:
            raise MigrationConnectionError(_redact_credentials(str(exc))) from None
        detail: Final = _redact_credentials(str(exc))
        retryable: Final = exc.sqlstate in _RETRYABLE
        stop_timer()
        with _deadline(connection, time.monotonic() + 5):
            connection.execute(
                sql.SQL(
                    "UPDATE {} SET logs = %s, rolled_back_at = CASE WHEN %s THEN now() END "
                    "WHERE id = %s AND (logs IS NULL OR (%s AND logs = %s)) AND applied_steps_count = 0 "
                    "AND rolled_back_at IS NULL AND finished_at IS NULL"
                ).format(ledger),
                (detail, retryable, record, retryable and _is_replayable_index(path, script), UNCONFIRMED_LOG),
            )
        raise MigrationFailed(name, exc.sqlstate, detail) from None
    connection.execute(
        sql.SQL(
            "UPDATE {} SET finished_at = now() WHERE id = %s AND rolled_back_at IS NULL "
            "AND finished_at IS NULL AND applied_steps_count = 1"
        ).format(ledger),
        (record,),
    )


def deploy(database_url: str, schema: str, migrations_dir: Path, timeout: float) -> int:
    with _writer(database_url) as (connection, coordinator):
        deadline: Final = time.monotonic() + timeout
        with _deadline(connection, deadline) as stop_timer:
            pending: Final = _pending(connection, schema, migrations_dir)
            for migration in pending:
                _apply(connection, coordinator, database_url, schema, migration, deadline, stop_timer)
            return len(pending)


def _pending(connection: psycopg.Connection[tuple[object, ...]], schema: str, migrations_dir: Path) -> tuple[Path, ...]:
    from psycopg import sql

    ledger: Final = sql.Identifier(schema, "_prisma_migrations")
    with connection.transaction():
        _ensure_ledger(connection, schema, baseline=False)
        failed: Final = connection.execute(
            sql.SQL(
                "SELECT migration_name, started_at::text, coalesce(logs, '') FROM {} "
                "WHERE finished_at IS NULL AND rolled_back_at IS NULL ORDER BY started_at LIMIT 1"
            ).format(ledger)
        ).fetchone()
        if failed:
            raise UnfinishedMigration(str(failed[0]), str(failed[1]), _redact_credentials(str(failed[2])))
        applied: Final = connection.execute(
            sql.SQL("SELECT migration_name FROM {} WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL").format(
                ledger
            )
        ).fetchall()
    finished: Final = frozenset(str(row[0]) for row in applied)
    folders: Final = sorted(path for path in migrations_dir.iterdir() if path.is_dir())
    return tuple(path / "migration.sql" for path in folders if path.name not in finished)


def resolve(
    database_url: str,
    schema: str,
    migrations_dir: Path,
    name: str,
    *,
    applied: bool,
    expected_started_at: str | None = None,
) -> None:
    with _writer(database_url) as (connection, _), connection.transaction():
        from psycopg import sql

        ledger: Final = sql.Identifier(schema, "_prisma_migrations")
        if applied:
            if name in ("", ".", "..") or Path(name).name != name or "\\" in name:
                raise ValueError("Invalid migration directory name")
            _ensure_ledger(connection, schema, baseline=True)
            existing: Final = connection.execute(
                sql.SQL(
                    "SELECT 1 FROM {} WHERE migration_name = %s AND finished_at IS NOT NULL AND rolled_back_at IS NULL"
                ).format(ledger),
                (name,),
            ).fetchone()
            if existing:
                return
        updated: Final = connection.execute(
            sql.SQL(
                "UPDATE {} SET rolled_back_at = now() WHERE migration_name = %s AND finished_at IS NULL "
                "AND rolled_back_at IS NULL AND (%s::timestamptz IS NULL OR (started_at = %s::timestamptz "
                "AND applied_steps_count = 0 AND logs IS DISTINCT FROM %s))"
            ).format(ledger),
            (name, expected_started_at, expected_started_at, UNCONFIRMED_LOG),
        )
        if applied:
            script: Final = (migrations_dir / name / "migration.sql").read_bytes()
            connection.execute(
                sql.SQL("INSERT INTO {} (id, checksum, migration_name, finished_at) VALUES (%s, %s, %s, now())").format(
                    ledger
                ),
                (str(uuid4()), hashlib.sha256(script).hexdigest(), name),
            )
        elif updated.rowcount == 0 and expected_started_at is None:
            raise RuntimeError(f"Migration {name} has no unfinished record to roll back")
