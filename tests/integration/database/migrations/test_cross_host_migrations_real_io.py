import os
import subprocess
import sys
from pathlib import Path
from typing import Final, Literal

import psycopg
import pytest
from litellm_proxy_extras import sql_migrations
from pydantic import BaseModel, ConfigDict

from tests.integration._support.client import eventually

_WORKSPACE: Final = Path(__file__).resolve().parents[4] / "litellm" / "rust"
_PYTHON_HOST: Final = (
    "import os, sys; from pathlib import Path; from litellm_proxy_extras import sql_migrations; "
    "sql_migrations.deploy(os.environ['DATABASE_URL'], sys.argv[1], Path(sys.argv[2]), 45)"
)


class _CargoArtifact(BaseModel):
    model_config = ConfigDict(frozen=True)

    executable: Path | None = None


@pytest.fixture(scope="session")
def rust_migration_host() -> Path:
    build: Final = subprocess.run(
        [
            "cargo",
            "build",
            "--locked",
            "-p",
            "litellm-db-testing",
            "--example",
            "migration_host",
            "--message-format=json",
        ],
        cwd=_WORKSPACE,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
    )
    return next(
        executable
        for line in build.stdout.splitlines()
        if (executable := _CargoArtifact.model_validate_json(line).executable) is not None
        and executable.name == "migration_host"
    )


def _script(directory: Path, name: str, source: str) -> None:
    file: Final = directory / name / "migration.sql"
    file.parent.mkdir(parents=True)
    file.write_text(source, encoding="utf-8")


def _command(host: Literal["rust", "python"], executable: Path, directory: Path) -> tuple[str, ...]:
    command: Final = (str(executable),) if host == "rust" else (sys.executable, "-c", _PYTHON_HOST)
    return (*command, "public", str(directory))


@pytest.mark.parametrize("initial_host,upgrade_host", (("rust", "python"), ("python", "rust")))
def test_a_backport_and_two_migrations_with_one_timestamp_survive_a_host_change(
    tmp_path: Path,
    rust_migration_host: Path,
    initial_host: Literal["rust", "python"],
    upgrade_host: Literal["rust", "python"],
) -> None:
    first: Final = "20260101000000_initial"
    after: Final = "20260109000000_after"
    backport: Final = "20260104000000_backport"
    sibling: Final = "20260104000000_sibling"
    old: Final = tmp_path / "old"
    new: Final = tmp_path / "new"
    for directory in (old, new):
        _script(directory, first, "CREATE TABLE receipts (id integer GENERATED ALWAYS AS IDENTITY, slot text UNIQUE);")
        _script(directory, after, "INSERT INTO receipts(slot) VALUES ('existing');")
    _script(new, sibling, "INSERT INTO receipts(slot) VALUES ('sibling');")
    _script(new, backport, "INSERT INTO receipts(slot) VALUES ('backport');")

    subprocess.run(_command(initial_host, rust_migration_host, old), check=True)
    subprocess.run(_command(upgrade_host, rust_migration_host, new), check=True)
    subprocess.run(_command(initial_host, rust_migration_host, old), check=True)

    with psycopg.connect(os.environ["DATABASE_URL"]) as db:
        assert db.execute("SELECT slot FROM receipts ORDER BY id").fetchall() == [
            ("existing",),
            ("backport",),
            ("sibling",),
        ]
        assert db.execute(
            "SELECT migration_name, applied_steps_count FROM _prisma_migrations WHERE finished_at IS NOT NULL ORDER BY migration_name"
        ).fetchall() == [(first, 1), (backport, 1), (sibling, 1), (after, 1)]


def test_a_rust_host_observes_the_interrupted_python_transaction_until_it_is_resolved(
    tmp_path: Path, rust_migration_host: Path
) -> None:
    url: Final = os.environ["DATABASE_URL"]
    _script(tmp_path, "001_init", "CREATE TABLE receipts (slot text UNIQUE);")
    subprocess.run(_command("rust", rust_migration_host, tmp_path), check=True)
    _script(tmp_path, "002_pending", "INSERT INTO receipts VALUES ('once'); SELECT pg_advisory_xact_lock(98123);")

    with psycopg.connect(url, autocommit=True) as gate:
        gate.execute("SELECT pg_advisory_lock(98123)")
        with subprocess.Popen(_command("python", rust_migration_host, tmp_path)) as owner:
            try:
                eventually(
                    lambda: gate.execute(
                        "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 98123 AND NOT granted "
                        "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())"
                    ).fetchone(),
                    lambda row: row == (1,),
                    seconds=30,
                )
            finally:
                owner.kill()  # test-quality-ok: crash the standalone migration process before its transaction commits
                owner.wait()
                gate.execute("SELECT pg_advisory_unlock(98123)")

        attempt: Final = subprocess.run(_command("rust", rust_migration_host, tmp_path), capture_output=True)
        assert attempt.returncode != 0 and b"002_pending" in attempt.stderr
        assert gate.execute("SELECT slot FROM receipts").fetchall() == []
        assert gate.execute(
            "SELECT applied_steps_count, finished_at, rolled_back_at FROM _prisma_migrations WHERE migration_name = '002_pending'"
        ).fetchall() == [(0, None, None)]

    sql_migrations.resolve(url, "public", tmp_path, "002_pending", applied=False)
    subprocess.run(_command("rust", rust_migration_host, tmp_path), check=True)
    with psycopg.connect(url) as db:
        assert db.execute("SELECT slot FROM receipts").fetchall() == [("once",)]
        assert db.execute(
            "SELECT count(*) FROM _prisma_migrations WHERE migration_name = '002_pending' AND finished_at IS NOT NULL"
        ).fetchone() == (1,)


def test_old_and_new_hosts_serialize_shared_work_while_a_backport_is_running(
    tmp_path: Path, rust_migration_host: Path
) -> None:
    from contextlib import ExitStack

    url: Final = os.environ["DATABASE_URL"]
    old: Final = tmp_path / "old"
    new: Final = tmp_path / "new"
    for directory in (old, new):
        _script(directory, "001_base", "CREATE TABLE receipts (id serial PRIMARY KEY, slot text UNIQUE);")
    sql_migrations.deploy(url, "public", old, 45)
    for directory in (old, new):
        _script(directory, "003_shared", "INSERT INTO receipts(slot) VALUES ('shared');")
    _script(new, "002_backport", "SELECT pg_advisory_xact_lock(87123); INSERT INTO receipts(slot) VALUES ('backport');")

    with psycopg.connect(url, autocommit=True) as db, psycopg.connect(url) as gate, ExitStack() as processes:
        with gate.transaction():
            gate.execute("SELECT pg_advisory_xact_lock(87123)")
            newer: Final = processes.enter_context(subprocess.Popen(_command("rust", rust_migration_host, new)))
            eventually(
                lambda: db.execute(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = 87123 "
                    "AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database()))"
                ).fetchone(),
                lambda row: row == (True,),
                seconds=30,
            )
            sessions: Final = "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()"
            initial_sessions: Final = db.execute(sessions).fetchone()
            older: Final = processes.enter_context(subprocess.Popen(_command("python", rust_migration_host, old)))
            eventually(
                lambda: db.execute(sessions).fetchone(),
                lambda row: (
                    older.poll() is not None
                    or (row is not None and initial_sessions is not None and row > initial_sessions)
                ),
                seconds=30,
            )
        assert newer.wait(timeout=60) == 0 and older.wait(timeout=60) == 0
        assert db.execute("SELECT slot FROM receipts ORDER BY id").fetchall() == [("backport",), ("shared",)]
        assert db.execute(
            "SELECT count(*), count(*) FILTER (WHERE finished_at IS NULL) FROM _prisma_migrations"
        ).fetchone() == (3, 0)
