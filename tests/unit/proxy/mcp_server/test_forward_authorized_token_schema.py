"""Unit tests for internal forward_authorized_token schema, Prisma sync, and DB loading."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Final

import pytest

from litellm.proxy.mcp_server.mcp_server_manager import MCPServerManager
from litellm.types.mcp import MCPAuth, MCPTransport
from litellm.types.mcp_server.mcp_server_manager import MCPServer

_REPO_ROOT: Final = Path(__file__).resolve().parents[4]


def test_mcp_server_internal_defaults_preserve_existing_behavior() -> None:
    server: Final = MCPServer(
        server_id="srv-1",
        name="billing",
        url="https://billing.internal/mcp",
        transport=MCPTransport.http,
        spec_version="2025-03-26",
        auth_type=MCPAuth.oauth_delegate,
    )
    assert server.forward_authorized_token is False
    assert server.accepted_audiences is None
    assert server.required_scopes is None
    assert server.scopes_jwt_field == "scp"


@pytest.mark.asyncio
async def test_add_mcp_server_from_db_reads_forward_authorized_token_columns() -> None:
    manager: Final = MCPServerManager()
    row: Final = SimpleNamespace(
        server_id="srv-db-1",
        server_name="billing",
        alias="billing",
        description="Billing MCP",
        transport="http",
        spec_version="2025-03-26",
        auth_type="oauth_delegate",
        url="https://billing.internal/mcp",
        issuer=None,
        authorization_url=None,
        token_url=None,
        registration_url=None,
        oauth2_flow=None,
        token_exchange_endpoint=None,
        audience=None,
        resource=None,
        mcp_info=None,
        static_headers=None,
        extra_headers=None,
        credentials=None,
        command=None,
        args=[],
        env=None,
        mcp_access_groups=None,
        allowed_tools=None,
        disallowed_tools=None,
        allow_all_keys=False,
        available_on_public_internet=False,
        delegate_auth_to_upstream=False,
        oauth_passthrough=False,
        dcr_bridge=None,
        forward_authorized_token=True,
        accepted_audiences=["api://att-billing-mcp"],
        required_scopes=["Mcp.Invoke"],
        scopes_jwt_field="roles",
        per_server_oauth_discovery=False,
        created_at=None,
        updated_at=None,
        tool_name_to_display_name=None,
        tool_name_to_description=None,
        pinned_tools=None,
        is_byok=False,
        byok_description=[],
        byok_api_key_help_url=None,
        source_url=None,
        instructions=None,
        subject_token_type=None,
        token_exchange_profile=None,
        rpm=None,
        mcp_server_cost_info=None,
    )
    server: Final = await manager.build_mcp_server_from_table(
        row,  # type: ignore[arg-type]
        credentials_are_encrypted=False,
        register_oauth_discovery=False,
    )
    assert server.forward_authorized_token is True
    assert server.accepted_audiences == ["api://att-billing-mcp"]
    assert server.required_scopes == ["Mcp.Invoke"]
    assert server.scopes_jwt_field == "roles"


def test_prisma_schemas_and_migration_stay_in_sync() -> None:
    schema_paths: Final = (
        _REPO_ROOT / "litellm/schema.prisma",
        _REPO_ROOT / "litellm/proxy/schema.prisma",
        _REPO_ROOT / "litellm/proxy-extras/litellm_proxy_extras/schema.prisma",
    )
    for path in schema_paths:
        text = path.read_text(encoding="utf-8")
        assert "forward_authorized_token Boolean @default(false)" in text
        assert "accepted_audiences String[] @default([])" in text
        assert "required_scopes String[] @default([])" in text
        assert 'scopes_jwt_field String @default("scp")' in text

    migration: Final = (
        _REPO_ROOT
        / "litellm/proxy-extras/litellm_proxy_extras/migrations"
        / "20261130000000_add_forward_authorized_token_to_mcp_servers/migration.sql"
    ).read_text(encoding="utf-8")
    assert "SET LOCAL lock_timeout = '10s';" in migration
    assert 'ADD COLUMN IF NOT EXISTS "forward_authorized_token"' in migration
    assert 'ADD COLUMN IF NOT EXISTS "accepted_audiences"' in migration
    assert 'ADD COLUMN IF NOT EXISTS "required_scopes"' in migration
    assert 'ADD COLUMN IF NOT EXISTS "scopes_jwt_field"' in migration
