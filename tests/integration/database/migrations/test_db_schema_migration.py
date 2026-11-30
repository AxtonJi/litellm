import os
import subprocess
from pathlib import Path
from typing import Final

import pytest
from litellm_proxy_extras import sql_migrations
from litellm_proxy_extras.prisma_toolchain import prisma_migrate_deploy_timeout
from litellm_proxy_extras.request_log_indexes import filter_request_log_index_diff


@pytest.mark.skipif(
    "DATABASE_URL" not in os.environ,
    reason="requires a postgres database (DATABASE_URL)",
)
def test_schema_migration_in_sync():
    """Fail if schema.prisma has changes not captured by the committed migrations.

    Applies every committed migration to an empty database, then diffs the result
    against schema.prisma. A non-empty diff means the schema was changed without a
    matching migration being generated. The request-log indexes the migration job
    builds are declared in the schema and deliberately absent from the migrations,
    so those statements are filtered out before the diff is judged.
    """
    db_url: Final = os.environ["DATABASE_URL"]
    migrations: Final = Path("litellm/proxy-extras/litellm_proxy_extras/migrations")
    schema_path: Final = Path("litellm/schema.prisma")
    assert sql_migrations.deploy(db_url, "public", migrations, prisma_migrate_deploy_timeout()) > 0

    diff = subprocess.run(
        [
            "prisma",
            "migrate",
            "diff",
            "--from-url",
            db_url,
            "--to-schema-datamodel",
            str(schema_path),
            "--script",
            "--exit-code",
        ],
        capture_output=True,
        text=True,
    )

    if diff.returncode == 2:
        drift = filter_request_log_index_diff(diff.stdout)
        if drift.strip():
            pytest.fail(
                "Schema changes detected that no migration captures. Run "
                "`python litellm/scripts/ci_cd/run_migration.py <migration_name>`.\n\n"
                + drift
            )
    else:
        assert diff.returncode == 0, f"prisma migrate diff errored: {diff.stderr}"
