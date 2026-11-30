import hashlib
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Final

import psycopg
import pytest
from litellm_proxy_extras import sql_migrations
from litellm_proxy_extras.migration_lock import PRISMA_ADVISORY_LOCK_KEY
from psycopg.conninfo import make_conninfo

from tests.integration._support.client import eventually


def _migration(directory: Path, name: str, script: str) -> Path:
    path: Final = directory / name / "migration.sql"
    path.parent.mkdir()
    path.write_text(script, encoding="utf-8")
    return path


def test_concurrent_deploys_apply_each_script_once_in_the_configured_schema(tmp_path: Path) -> None:
    database_url: Final = os.environ["DATABASE_URL"]
    schema: Final = 'tenant "one"'
    first: Final = _migration(tmp_path, "001_init", "CREATE TABLE events (value text);")
    second: Final = _migration(tmp_path, "002_insert", "INSERT INTO events VALUES ('a;b');")
    index: Final = _migration(tmp_path, "003_index", "CREATE INDEX CONCURRENTLY by_value ON events(value);")
    with ThreadPoolExecutor(max_workers=2) as workers:
        runs: Final = tuple(workers.submit(sql_migrations.deploy, database_url, schema, tmp_path, 60) for _ in range(2))
        assert sorted(run.result() for run in runs) == [0, 3]

    with psycopg.connect(database_url) as connection:
        assert connection.execute("SELECT to_regclass('public.events')").fetchone() == (None,)
        connection.execute(psycopg.sql.SQL("SET search_path TO {}").format(psycopg.sql.Identifier(schema)))
        assert connection.execute("SELECT value FROM events").fetchall() == [("a;b",)]
        assert connection.execute(
            "SELECT indisvalid FROM pg_index WHERE indexrelid = 'by_value'::regclass"
        ).fetchone() == (True,)
        assert connection.execute(
            'SELECT migration_name, checksum, applied_steps_count FROM "_prisma_migrations" '
            "WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL ORDER BY migration_name"
        ).fetchall() == [
            (path.parent.name, hashlib.sha256(path.read_bytes()).hexdigest(), 1) for path in (first, second, index)
        ]


def test_failed_migration_rolls_back_ddl_and_blocks_later_scripts_until_resolved(tmp_path: Path) -> None:
    database_url: Final = os.environ["DATABASE_URL"]
    _migration(tmp_path, "001_init", "CREATE TABLE journal (id integer);")
    failed: Final = _migration(tmp_path, "002_column", "ALTER TABLE journal ADD note text; SELECT 1 / 0;")
    _migration(tmp_path, "003_write", "INSERT INTO journal (id, note) VALUES (1, 'done');")

    with pytest.raises(sql_migrations.MigrationFailed, match="002_column"):
        sql_migrations.deploy(database_url, "public", tmp_path, 60)

    with psycopg.connect(database_url) as connection:
        assert connection.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'journal' ORDER BY ordinal_position"
        ).fetchall() == [("id",)]
        assert connection.execute(
            'SELECT migration_name, finished_at IS NOT NULL, rolled_back_at IS NOT NULL FROM "_prisma_migrations" '
            "ORDER BY migration_name"
        ).fetchall() == [("001_init", True, False), ("002_column", False, False)]

    failed.write_text("ALTER TABLE journal ADD note text;", encoding="utf-8")
    with pytest.raises(sql_migrations.UnfinishedMigration, match="002_column"):
        sql_migrations.deploy(database_url, "public", tmp_path, 60)
    sql_migrations.resolve(database_url, "public", tmp_path, "002_column", applied=False)
    assert sql_migrations.deploy(database_url, "public", tmp_path, 60) == 2
    with psycopg.connect(database_url) as connection:
        assert connection.execute("SELECT * FROM journal").fetchall() == [(1, "done")]


def test_deploy_timeout_cancels_the_migration_and_allows_an_operator_to_retry(tmp_path: Path) -> None:
    database_url: Final = os.environ["DATABASE_URL"]
    blocked: Final = _migration(tmp_path, "001_slow", "CREATE TABLE journal (id int); SELECT pg_sleep(60);")
    with pytest.raises((sql_migrations.MigrationFailed, TimeoutError)):
        sql_migrations.deploy(database_url, "public", tmp_path, 1)
    with psycopg.connect(database_url) as connection:
        assert connection.execute("SELECT to_regclass('journal')").fetchone() == (None,)
    blocked.write_text("CREATE TABLE journal (id int);", encoding="utf-8")
    assert sql_migrations.deploy(database_url, "public", tmp_path, 60) == 1


def test_legacy_resolver_records_a_baseline_only_after_all_schema_changes_succeed(tmp_path: Path) -> None:
    from litellm_proxy_extras.utils import ProxyExtrasDBManager

    database_url: Final = os.environ["DATABASE_URL"]
    migrations: Final = tmp_path / "migrations"
    migrations.mkdir()
    _migration(migrations, "001_journal", "CREATE TABLE journal (id integer PRIMARY KEY, note text NOT NULL);")
    schema: Final = tmp_path / "schema.prisma"
    schema.write_text(
        'datasource db {\n  provider = "postgresql"\n  url = env("DATABASE_URL")\n}\n'
        "model journal {\n  id Int @id\n  note String\n}\n",
        encoding="utf-8",
    )
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute("CREATE TABLE journal (id integer PRIMARY KEY)")
        connection.execute("INSERT INTO journal VALUES (1)")
        with pytest.raises(RuntimeError, match="null"):
            ProxyExtrasDBManager._resolve_all_migrations(str(tmp_path), str(schema))
        assert connection.execute("SELECT to_regclass('_prisma_migrations')").fetchone() == (None,)
        assert connection.execute("SELECT * FROM journal").fetchall() == [(1,)]

        connection.execute("DELETE FROM journal")
        ProxyExtrasDBManager._resolve_all_migrations(str(tmp_path), str(schema))
        connection.execute("INSERT INTO journal VALUES (1, 'migrated')")
        assert connection.execute("SELECT * FROM journal").fetchall() == [(1, "migrated")]
        assert connection.execute(
            "SELECT migration_name FROM _prisma_migrations WHERE finished_at IS NOT NULL AND rolled_back_at IS NULL"
        ).fetchall() == [("001_journal",)]


@pytest.mark.parametrize(
    "previous_logs", ("ERROR: deadlock detected", "ERROR: canceling statement due to lock timeout")
)
def test_resolver_retries_an_unfinished_prisma_lock_failure(tmp_path: Path, previous_logs: str) -> None:
    from litellm_proxy_extras.utils import ProxyExtrasDBManager

    database_url: Final = os.environ["DATABASE_URL"]
    migrations: Final = tmp_path / "migrations"
    migrations.mkdir()
    _migration(migrations, "001_init", "CREATE TABLE events (value text);")
    assert sql_migrations.deploy(database_url, "public", migrations, 60) == 1
    _migration(migrations, "002_write", "INSERT INTO events VALUES ('recovered');")
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(
            "INSERT INTO _prisma_migrations (id, migration_name, checksum, logs) "
            "VALUES ('failed', '002_write', '', %s)",
            (previous_logs,),
        )
        assert ProxyExtrasDBManager._run_database_v2(True, directory=str(tmp_path))
        assert connection.execute("SELECT * FROM events").fetchall() == [("recovered",)]
        assert connection.execute(
            "SELECT finished_at IS NOT NULL, rolled_back_at IS NOT NULL FROM _prisma_migrations "
            "WHERE migration_name = '002_write' ORDER BY started_at"
        ).fetchall() == [(False, True), (True, False)]


def test_first_deploy_preserves_existing_views(tmp_path: Path) -> None:
    database_url: Final = os.environ["DATABASE_URL"]
    _migration(tmp_path, "001_note", "CREATE TABLE note AS SELECT message FROM previous_status;")
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute("CREATE VIEW previous_status AS SELECT 'upgrading' AS message")
        assert sql_migrations.deploy(database_url, "public", tmp_path, 60) == 1
        assert connection.execute("SELECT message FROM note").fetchall() == [("upgrading",)]


def test_first_deploy_requires_a_baseline_before_changing_existing_tables(tmp_path: Path) -> None:
    database_url: Final = os.environ["DATABASE_URL"]
    _migration(tmp_path, "001_reset", "TRUNCATE note")
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute("CREATE TABLE note AS SELECT 'keep' AS message")
        with pytest.raises(sql_migrations.ExistingSchema):
            sql_migrations.deploy(database_url, "public", tmp_path, 60)
        assert connection.execute("SELECT message FROM note").fetchall() == [("keep",)]
        assert connection.execute("SELECT to_regclass('_prisma_migrations')").fetchone() == (None,)


@pytest.mark.parametrize("use_v2_resolver", (False, True), ids=("legacy", "v2"))
def test_restart_recovers_committed_sql_when_the_writer_dies_before_recording_completion(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_v2_resolver: bool
) -> None:
    from litellm_proxy_extras.utils import ProxyExtrasDBManager

    database_url: Final = os.environ["DATABASE_URL"]
    monkeypatch.setenv("LITELLM_MIGRATION_DIR", str(tmp_path))
    assert ProxyExtrasDBManager.setup_database(use_migrate=True, use_v2_resolver=True)
    name: Final = "99999999999999_receipt"
    _migration(tmp_path / "migrations", name, "CREATE TABLE receipt AS SELECT 1 AS id;")
    history: Final = (
        "SELECT id, applied_steps_count, finished_at IS NOT NULL FROM _prisma_migrations WHERE migration_name = %s"
    )
    with psycopg.connect(database_url, autocommit=True) as connection:
        connection.execute(
            "CREATE FUNCTION interrupt_finish() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            "PERFORM pg_terminate_backend(pg_backend_pid()); RETURN NEW; END $$; "
            "CREATE TRIGGER interrupt_finish BEFORE UPDATE ON _prisma_migrations FOR EACH ROW "
            "WHEN (NEW.finished_at IS NOT NULL) EXECUTE FUNCTION interrupt_finish()"
        )
        with pytest.raises(RuntimeError):
            ProxyExtrasDBManager.setup_database(use_migrate=True, use_v2_resolver=True)
        assert connection.execute("SELECT id FROM receipt").fetchall() == [(1,)]
        (interrupted,) = connection.execute(history, (name,)).fetchall()
        assert interrupted[1:] == (1, False)

        connection.execute("DROP TRIGGER interrupt_finish ON _prisma_migrations")
        assert ProxyExtrasDBManager.setup_database(use_migrate=True, use_v2_resolver=use_v2_resolver)
        assert connection.execute(history, (name,)).fetchall() == [(interrupted[0], 1, True)]
        assert connection.execute("SELECT id FROM receipt").fetchall() == [(1,)]


def test_recovery_cannot_replay_sql_while_a_writer_that_lost_its_lock_is_still_running(tmp_path: Path) -> None:
    database_url: Final = os.environ["DATABASE_URL"]
    retry_url: Final = make_conninfo(database_url, application_name="retrying_migration")
    _migration(tmp_path, "001_init", "CREATE TABLE events (value int);")
    assert sql_migrations.deploy(database_url, "public", tmp_path, 30) == 1
    name: Final = "002_write"
    _migration(tmp_path, name, "SELECT pg_advisory_xact_lock(812321); INSERT INTO events VALUES (7);")

    def recover(started_at: str) -> int:
        sql_migrations.resolve(retry_url, "public", tmp_path, name, applied=False, expected_started_at=started_at)
        return sql_migrations.deploy(retry_url, "public", tmp_path, 30)

    with psycopg.connect(database_url, autocommit=True) as admin, ThreadPoolExecutor(max_workers=2) as workers:
        admin.execute("SELECT pg_advisory_lock(812321)")
        owner: Final = workers.submit(sql_migrations.deploy, database_url, "public", tmp_path, 30)
        try:
            eventually(
                lambda: admin.execute(
                    "SELECT 1 FROM pg_locks WHERE database = "
                    "(SELECT oid FROM pg_database WHERE datname = current_database()) "
                    "AND locktype = 'advisory' AND objid = 812321 AND NOT granted"
                ).fetchone(),
                bool,
            )
            started: Final = admin.execute(
                "SELECT started_at::text FROM _prisma_migrations WHERE migration_name = %s", (name,)
            ).fetchone()
            assert admin.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_locks WHERE locktype = 'advisory' AND objid = %s "
                "AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND granted",
                (PRISMA_ADVISORY_LOCK_KEY,),
            ).fetchall() == [(True,)]
            assert started is not None and isinstance(started[0], str)
            retry: Final = workers.submit(recover, started[0])
            eventually(
                lambda: (
                    owner.done()
                    or bool(
                        admin.execute(
                            "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
                            "AND application_name = 'retrying_migration' AND wait_event_type = 'Lock'"
                        ).fetchone()
                    )
                ),
                bool,
            )
        finally:
            admin.execute("SELECT pg_advisory_unlock(812321)")
        with pytest.raises(RuntimeError):
            owner.result()
        assert retry.result() == 1
        assert admin.execute("SELECT value FROM events").fetchall() == [(7,)]
        assert admin.execute(
            "SELECT rolled_back_at IS NOT NULL, finished_at IS NOT NULL FROM _prisma_migrations "
            "WHERE migration_name = %s ORDER BY started_at",
            (name,),
        ).fetchall() == [(True, False), (False, True)]


@pytest.mark.parametrize("interruption", ("server_timeout", "deploy_timeout", "custom_index"))
def test_interrupted_packaged_index_build_can_retry_and_repair_the_index(tmp_path: Path, interruption: str) -> None:
    from litellm_proxy_extras.utils import ProxyExtrasDBManager

    database_url: Final = os.environ["DATABASE_URL"]
    name: Final = "20261008000100_lens_due_at_index"
    packaged: Final = Path(sql_migrations.__file__).with_name("migrations") / name / "migration.sql"
    source: Final = packaged.read_text(encoding="utf-8")
    _migration(tmp_path, "001_init", 'CREATE TABLE "LiteLLM_Lens" (due_at timestamptz)')
    assert sql_migrations.deploy(database_url, "public", tmp_path, 30) == 1
    _migration(
        tmp_path, name, source.replace('"due_at"', '"due_at" DESC') if interruption == "custom_index" else source
    )
    url: Final = (
        database_url
        if interruption == "deploy_timeout"
        else make_conninfo(database_url, options="-cstatement_timeout=1000")
    )
    with psycopg.connect(database_url) as reader:
        reader.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        reader.execute('SELECT * FROM "LiteLLM_Lens"')
        with pytest.raises((TimeoutError, sql_migrations.MigrationFailed)):
            sql_migrations.deploy(url, "public", tmp_path, 1 if interruption == "deploy_timeout" else 30)

    with psycopg.connect(database_url, autocommit=True) as admin:

        def valid_index() -> bool:
            return admin.execute(
                """SELECT indisvalid FROM pg_index WHERE indexrelid = '"LiteLLM_Lens_due_at_idx"'::regclass"""
            ).fetchone() == (True,)

        assert not valid_index()
        if interruption == "custom_index":
            with pytest.raises(sql_migrations.UnfinishedMigration, match=name):
                sql_migrations.deploy(database_url, "public", tmp_path, 30)
            return
        assert sql_migrations.deploy(database_url, "public", tmp_path, 30) == 1
        assert ProxyExtrasDBManager.repair_invalid_indexes()
        assert valid_index()
        assert admin.execute(
            "SELECT rolled_back_at IS NOT NULL, finished_at IS NOT NULL FROM _prisma_migrations "
            "WHERE migration_name = %s ORDER BY started_at",
            (name,),
        ).fetchall() == [(True, False), (False, True)]
