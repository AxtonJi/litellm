"""Unit tests for shared /mcp audience filtering in forward_authorized_token."""

from __future__ import annotations

import base64
import json
from typing import Final
from unittest.mock import AsyncMock, patch

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from litellm.proxy.mcp_server.auth.user_api_key_auth_mcp import MCPRequestHandler
from litellm.proxy.mcp_server.mcp_server_manager import MCPServerManager
from litellm.types.mcp import MCPAuth, MCPTransport
from litellm.types.mcp_server.mcp_server_manager import MCPServer
from litellm.types.proxy.auth.user_api_key_auth import UserAPIKeyAuth


def _fake_jwt(payload: dict[str, object]) -> str:
    header: Final = base64.urlsafe_b64encode(json.dumps({"alg": "RS256", "typ": "JWT"}).encode()).rstrip(b"=").decode()
    body: Final = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    return f"{header}.{body}.signature"


def _make_server(
    *,
    server_id: str,
    alias: str,
    forward_authorized_token: bool = True,
    accepted_audiences: list[str] | None = None,
) -> MCPServer:
    return MCPServer(
        server_id=server_id,
        name=alias,
        alias=alias,
        url=f"https://{alias}.internal/mcp",
        transport=MCPTransport.http,
        auth_type=MCPAuth.oauth_delegate,
        forward_authorized_token=forward_authorized_token,
        accepted_audiences=accepted_audiences,
        required_scopes=None,
        scopes_jwt_field="scp",
    )


class TestSharedMcpAudienceFiltering:
    def test_shared_mcp_selects_only_servers_matching_token_audience(self) -> None:
        billing: Final = _make_server(
            server_id="srv-billing",
            alias="billing",
            accepted_audiences=["api://att-billing-mcp"],
        )
        erp: Final = _make_server(
            server_id="srv-erp",
            alias="erp",
            accepted_audiences=["api://att-erp-mcp"],
        )
        disabled: Final = _make_server(
            server_id="srv-disabled",
            alias="disabled",
            forward_authorized_token=False,
            accepted_audiences=["api://att-billing-mcp"],
        )
        token: Final = _fake_jwt({"aud": "api://att-billing-mcp", "sub": "agent-1"})

        with patch(
            "litellm.proxy.mcp_server.mcp_server_manager.global_mcp_server_manager.get_registry",
            return_value={
                billing.server_id: billing,
                erp.server_id: erp,
                disabled.server_id: disabled,
            },
        ):
            targets: Final = MCPRequestHandler._forward_authorized_token_targets(
                path="/mcp",
                mcp_servers=None,
                client_ip=None,
                authorization_value=f"Bearer {token}",
            )

        assert [s.server_id for s in targets] == ["srv-billing"]

    def test_shared_mcp_returns_empty_for_virtual_key_or_unmatched_audience(self) -> None:
        billing: Final = _make_server(
            server_id="srv-billing",
            alias="billing",
            accepted_audiences=["api://att-billing-mcp"],
        )
        other_token: Final = _fake_jwt({"aud": "api://unrelated-api", "sub": "agent-1"})

        with patch(
            "litellm.proxy.mcp_server.mcp_server_manager.global_mcp_server_manager.get_registry",
            return_value={billing.server_id: billing},
        ):
            assert (
                MCPRequestHandler._forward_authorized_token_targets(
                    path="/mcp",
                    mcp_servers=None,
                    client_ip=None,
                    authorization_value="Bearer sk-test-fake-key",
                )
                == ()
            )
            assert (
                MCPRequestHandler._forward_authorized_token_targets(
                    path="/mcp",
                    mcp_servers=None,
                    client_ip=None,
                    authorization_value=f"Bearer {other_token}",
                )
                == ()
            )

    @pytest.mark.asyncio
    async def test_get_allowed_mcp_servers_filters_to_authorized_forward_server_ids(self) -> None:
        manager: Final = MCPServerManager()
        billing: Final = _make_server(
            server_id="srv-billing",
            alias="billing",
            accepted_audiences=["api://att-billing-mcp"],
        )
        erp: Final = _make_server(
            server_id="srv-erp",
            alias="erp",
            accepted_audiences=["api://att-erp-mcp"],
        )
        manager.registry = {billing.server_id: billing, erp.server_id: erp}
        auth: Final = UserAPIKeyAuth(user_id="agent-1", user_role="proxy_admin").model_copy(
            update={
                "mcp_forwards_caller_authorization": True,
                "mcp_authorized_forward_server_ids": ("srv-billing",),
            }
        )

        allowed: Final = await manager.get_allowed_mcp_servers(auth, general_settings={})
        assert allowed == ["srv-billing"]

    @pytest.mark.asyncio
    async def test_shared_mcp_multi_audience_jwt_admits_both_matching_servers(self) -> None:
        billing: Final = _make_server(
            server_id="srv-billing",
            alias="billing",
            accepted_audiences=["api://att-billing-mcp"],
        )
        erp: Final = _make_server(
            server_id="srv-erp",
            alias="erp",
            accepted_audiences=["api://att-erp-mcp"],
        )
        request: Final = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/mcp",
                "headers": [(b"authorization", b"Bearer fake.jwt.token")],
            }
        )
        captured_audiences: Final[list[list[str] | None]] = []

        async def _fake_authorize(
            _settings: object,
            _token: str,
            _route: str,
            _method: str,
            *,
            headers: object = None,
            provisioning: bool = False,
            audience: list[str] | None = None,
        ) -> dict[str, object]:
            del headers, provisioning
            captured_audiences.append(audience)
            return {
                "jwt_claims": {
                    "sub": "agent-1",
                    "aud": ["api://att-billing-mcp", "api://att-erp-mcp"],
                }
            }

        with (
            patch("litellm.proxy.auth.jwt.authorize", new=_fake_authorize),
            patch("litellm.proxy.auth.jwt.auth_from_result", return_value=UserAPIKeyAuth(user_id="agent-1")),
            patch("litellm.proxy.auth.route_checks.RouteChecks.should_call_route"),
            patch("litellm.proxy.auth.user_api_key_auth.run_centralized_common_checks", new=AsyncMock()),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body", new=AsyncMock(return_value={})
            ),
        ):
            admitted: Final = await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(billing, erp),
                request=request,
                route="/mcp",
                shared_route=True,
            )

        assert captured_audiences == [["api://att-billing-mcp", "api://att-erp-mcp"]]
        assert admitted.mcp_authorized_forward_server_ids == ("srv-billing", "srv-erp")

    @pytest.mark.asyncio
    async def test_shared_mcp_inaccessible_scope_server_does_not_block_accessible_server(self) -> None:
        admin_srv: Final = _make_server(
            server_id="srv-admin",
            alias="admin",
            accepted_audiences=["api://shared-mcp"],
        ).model_copy(update={"required_scopes": ["Mcp.Admin"], "scopes_jwt_field": "roles"})
        read_srv: Final = _make_server(
            server_id="srv-read",
            alias="reader",
            accepted_audiences=["api://shared-mcp"],
        ).model_copy(update={"required_scopes": ["Mcp.Read"], "scopes_jwt_field": "roles"})
        request: Final = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/mcp",
                "headers": [(b"authorization", b"Bearer fake.jwt.token")],
            }
        )

        with (
            patch(
                "litellm.proxy.auth.jwt.authorize",
                new=AsyncMock(
                    return_value={"jwt_claims": {"sub": "agent-1", "aud": "api://shared-mcp", "roles": ["Mcp.Read"]}}
                ),
            ),
            patch("litellm.proxy.auth.jwt.auth_from_result", return_value=UserAPIKeyAuth(user_id="agent-1")),
            patch("litellm.proxy.auth.route_checks.RouteChecks.should_call_route"),
            patch("litellm.proxy.auth.user_api_key_auth.run_centralized_common_checks", new=AsyncMock()),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body", new=AsyncMock(return_value={})
            ),
        ):
            admitted: Final = await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(admin_srv, read_srv),
                request=request,
                route="/mcp",
                shared_route=True,
            )

        assert admitted.mcp_authorized_forward_server_ids == ("srv-read",)

    @pytest.mark.asyncio
    async def test_admit_enforces_route_checks_shutdown_gate(self) -> None:
        billing: Final = _make_server(
            server_id="srv-billing",
            alias="billing",
            accepted_audiences=["api://att-billing-mcp"],
        )
        request: Final = Request(
            {
                "type": "http",
                "method": "POST",
                "path": "/mcp/billing",
                "headers": [(b"authorization", b"Bearer fake.jwt.token")],
            }
        )

        with (
            patch(
                "litellm.proxy.auth.jwt.authorize",
                new=AsyncMock(return_value={"jwt_claims": {"sub": "agent-1", "aud": "api://att-billing-mcp"}}),
            ),
            patch("litellm.proxy.auth.jwt.auth_from_result", return_value=UserAPIKeyAuth(user_id="agent-1")),
            patch(
                "litellm.proxy.auth.route_checks.RouteChecks.should_call_route",
                side_effect=HTTPException(status_code=403, detail="LLM API endpoints are disabled"),
            ),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body", new=AsyncMock(return_value={})
            ),
            pytest.raises(HTTPException) as exc_info,
        ):
            await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(billing,),
                request=request,
                route="/mcp/billing",
            )

        assert exc_info.value.status_code == 403

    def test_shared_targets_filter_by_client_ip_and_strip_audience_whitespace(self) -> None:
        internal_srv: Final = _make_server(
            server_id="srv-internal",
            alias="internal",
            accepted_audiences=["  api://shared-mcp  "],
        )
        public_srv: Final = _make_server(
            server_id="srv-public",
            alias="public",
            accepted_audiences=[" api://shared-mcp "],
        )
        registry: Final = {internal_srv.server_id: internal_srv, public_srv.server_id: public_srv}
        token: Final = _fake_jwt({"aud": "api://shared-mcp"})
        with (
            patch(
                "litellm.proxy.mcp_server.mcp_server_manager.global_mcp_server_manager.get_registry",
                return_value=registry,
            ),
            patch(
                "litellm.proxy.mcp_server.mcp_server_manager.global_mcp_server_manager.is_server_accessible_from_ip",
                side_effect=lambda server, client_ip: server.server_id != "srv-internal" or client_ip == "10.0.0.5",
            ),
        ):
            external_targets: Final = MCPRequestHandler._forward_authorized_token_targets(
                path="/mcp",
                mcp_servers=None,
                client_ip="203.0.113.10",
                authorization_value=f"Bearer {token}",
            )
            internal_targets: Final = MCPRequestHandler._forward_authorized_token_targets(
                path="/mcp",
                mcp_servers=None,
                client_ip="10.0.0.5",
                authorization_value=f"Bearer {token}",
            )
        assert [s.server_id for s in external_targets] == ["srv-public"]
        assert {s.server_id for s in internal_targets} == {"srv-internal", "srv-public"}

    @pytest.mark.asyncio
    async def test_get_allowed_mcp_servers_applies_forward_scope_to_managed_agent(self) -> None:
        manager: Final = MCPServerManager()
        auth: Final = UserAPIKeyAuth(user_id="agent-1").model_copy(
            update={
                "mcp_forwards_caller_authorization": True,
                "mcp_authorized_forward_server_ids": ("srv-billing",),
            }
        )
        with (
            patch(
                "litellm.proxy.mcp_server.mcp_server_manager.managed_agent_policy",
                return_value=object(),
            ),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.MCPRequestHandler.get_allowed_mcp_servers",
                new=AsyncMock(return_value=["srv-billing", "srv-erp"]),
            ),
        ):
            allowed: Final = await manager.get_allowed_mcp_servers(user_api_key_auth=auth)
        assert allowed == ["srv-billing"]
