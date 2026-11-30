import os
import subprocess
import sys
from collections.abc import Iterator
from contextlib import ExitStack
from pathlib import Path
from typing import Final, Literal
from urllib.parse import urlencode
from uuid import uuid4

import psycopg
import pytest
from litellm_proxy_extras import sql_migrations
from psycopg import sql
from pydantic import BaseModel, ConfigDict

from tests.integration._support.client import eventually
from tests.integration._support.tls import write_self_signed_cert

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


def _command(
    host: Literal["rust", "python"], executable: Path, directory: Path, schema: str = "public"
) -> tuple[str, ...]:
    command: Final = (str(executable),) if host == "rust" else (sys.executable, "-c", _PYTHON_HOST)
    return (*command, schema, str(directory))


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

        attempt: Final = subprocess.run(
            _command("rust", rust_migration_host, tmp_path),
            env={**os.environ, "PGTZ": "Pacific/Honolulu"},
            capture_output=True,
        )
        assert attempt.returncode != 0 and b"002_pending" in attempt.stderr
        started: Final = gate.execute(
            "SELECT to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS') FROM _prisma_migrations "
            "WHERE migration_name = '002_pending'"
        ).fetchone()
        assert started is not None and started[0].encode() in attempt.stderr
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


@pytest.fixture(scope="module")
def tls_postgres(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[str, Path]]:
    directory: Final = tmp_path_factory.mktemp("migration-postgres-tls")
    certificate, _ = write_self_signed_cert(directory)
    (directory / "pg_hba.conf").write_text(
        "local all all trust\nhost all trust_user all trust\nhost all all all scram-sha-256\n", encoding="utf-8"
    )
    startup: Final = (
        "install -m 0600 -o postgres /fixture/key.pem /tmp/server.key && "
        "cp /fixture/cert.pem /fixture/pg_hba.conf /tmp && "
        "exec docker-entrypoint.sh postgres -c hba_file=/tmp/pg_hba.conf -c ssl=on "
        "-c ssl_cert_file=/tmp/cert.pem -c ssl_key_file=/tmp/server.key"
    )
    image: Final = "postgres:16@sha256:e17e86066e5ef83e0952a9347f5c792b7ece00972e2aa787a6986f471b3dd3d5"
    container: Final = subprocess.check_output(
        (
            "docker",
            "run",
            "--rm",
            "-d",
            "-p",
            "127.0.0.1::5432",
            "-v",
            f"{directory}:/fixture:ro",
            "-e",
            "POSTGRES_PASSWORD=channel-test",
            image,
            "sh",
            "-c",
            startup,
        ),
        text=True,
    ).strip()
    try:
        address: Final = subprocess.check_output(("docker", "port", container, "5432/tcp"), text=True).strip()
        uri: Final = f"postgresql://postgres:channel-test@{address}/postgres"
        eventually(
            lambda: psycopg.pq.PGconn.ping(uri.encode()), lambda result: result == psycopg.pq.Ping.OK, seconds=60
        )
        with psycopg.connect(uri, autocommit=True) as admin:
            admin.execute("CREATE ROLE trust_user LOGIN")
            admin.execute("GRANT CREATE ON DATABASE postgres TO trust_user")
        yield address, certificate
    finally:
        subprocess.run(("docker", "rm", "-f", container), check=True, stdout=subprocess.DEVNULL)


def test_required_scram_channel_binding_allows_both_hosts_to_share_completed_history(
    tls_postgres: tuple[str, Path], rust_migration_host: Path, tmp_path: Path
) -> None:
    address, certificate = tls_postgres
    parameters: Final = urlencode(
        {
            "sslmode": "verify-full",
            "sslrootcert": str(certificate),
            "channel_binding": "require",
            "require_auth": "scram-sha-256",
            "gssencmode": "disable",
        }
    )
    url: Final = f"postgresql://postgres:channel-test@{address}/postgres?{parameters}"
    _script(tmp_path, "001_first", "CREATE TABLE receipts (id int PRIMARY KEY);")
    subprocess.run(_command("rust", rust_migration_host, tmp_path), env={**os.environ, "DATABASE_URL": url}, check=True)
    _script(tmp_path, "002_second", "INSERT INTO receipts VALUES (1);")
    assert sql_migrations.deploy(url, "public", tmp_path, 45) == 1
    subprocess.run(_command("rust", rust_migration_host, tmp_path), env={**os.environ, "DATABASE_URL": url}, check=True)
    with psycopg.connect(url) as db:
        assert db.execute("SELECT id FROM receipts").fetchall() == [(1,)]
        assert db.execute(
            "SELECT migration_name FROM _prisma_migrations WHERE finished_at IS NOT NULL ORDER BY 1"
        ).fetchall() == [("001_first",), ("002_second",)]


@pytest.mark.parametrize(
    ("role", "profile", "diagnostic"),
    (
        ("postgres:channel-test", "sslmode=disable&channel_binding=require&gssencmode=disable", "channel binding"),
        ("trust_user", "sslmode=require&channel_binding=require&gssencmode=disable", "channel binding"),
        ("trust_user", "require_auth=scram-sha-256&gssencmode=disable", "authentication"),
        ("postgres:channel-test", "gssencmode=require", "gss"),
    ),
)
def test_a_transport_requirement_stops_both_hosts_before_creating_history(
    tls_postgres: tuple[str, Path],
    rust_migration_host: Path,
    tmp_path: Path,
    role: str,
    profile: str,
    diagnostic: str,
) -> None:
    address, _ = tls_postgres
    url: Final = f"postgresql://{role}@{address}/postgres?{profile}"
    _script(tmp_path, "001_write", "CREATE TABLE unexpected_write(id integer);")
    for host in ("rust", "python"):
        outcome: Final = subprocess.run(
            _command(host, rust_migration_host, tmp_path, "denied"),
            env={**os.environ, "DATABASE_URL": url, "KRB5CCNAME": f"FILE:{tmp_path / 'missing-credentials'}"},
            capture_output=True,
            text=True,
        )
        assert outcome.returncode != 0 and diagnostic in outcome.stderr.lower()
        assert "channel-test" not in outcome.stderr
    with psycopg.connect(f"postgresql://postgres:channel-test@{address}/postgres") as admin:
        assert admin.execute("SELECT to_regnamespace('denied')").fetchone() == (None,)


def test_kerberos_authenticates_and_encrypts_both_migration_writers(rust_migration_host: Path, tmp_path: Path) -> None:
    url: Final = os.getenv("LITELLM_MIGRATION_TEST_GSS_URL")
    if not url:
        pytest.skip("Set LITELLM_MIGRATION_TEST_GSS_URL to a PostgreSQL test database with GSS authentication")
    schema: Final = f"migration_gss_{uuid4().hex}"
    env: Final = {**os.environ, "DATABASE_URL": url, "PGGSSENCMODE": "require"}
    observed: Final = "gss_authenticated, encrypted, principal FROM pg_stat_gssapi WHERE pid = pg_backend_pid();"
    _script(
        tmp_path,
        "001_rust",
        "CREATE TABLE sessions (writer text PRIMARY KEY, authenticated bool, encrypted bool, principal text); "
        f"INSERT INTO sessions SELECT 'rust', {observed}",
    )
    with psycopg.connect(url, autocommit=True, gssencmode="require") as db:
        principal: Final = db.execute("SELECT principal FROM pg_stat_gssapi WHERE pid = pg_backend_pid()").fetchone()
        assert principal is not None and principal[0]
        try:
            subprocess.run(_command("rust", rust_migration_host, tmp_path, schema), env=env, check=True)
            _script(tmp_path, "002_python", f"INSERT INTO sessions SELECT 'python', {observed}")
            subprocess.run(_command("python", rust_migration_host, tmp_path, schema), env=env, check=True)
            subprocess.run(_command("rust", rust_migration_host, tmp_path, schema), env=env, check=True)
            assert db.execute(
                sql.SQL("SELECT writer, authenticated, encrypted, principal FROM {} ORDER BY writer").format(
                    sql.Identifier(schema, "sessions")
                )
            ).fetchall() == [("python", True, True, principal[0]), ("rust", True, True, principal[0])]
        finally:
            db.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
