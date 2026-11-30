from __future__ import annotations

from typing import Final
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastapi import HTTPException
from starlette.requests import Request

from litellm.proxy._types import UserAPIKeyAuth
from litellm.proxy.mcp_server.auth.user_api_key_auth_mcp import MCPRequestHandler
from litellm.proxy.mcp_server.mcp_server_manager import (
    is_forward_authorized_token_server,
    should_strip_caller_authorization,
)
from litellm.types.mcp import MCPAuth, MCPTransport
from litellm.types.mcp_server.mcp_server_manager import MCPServer


def _make_server(
    *,
    server_id: str = "srv-billing",
    name: str = "billing",
    auth_type: MCPAuth = MCPAuth.oauth_delegate,
    forward_authorized_token: bool = True,
    accepted_audiences: list[str] | None = None,
    required_scopes: list[str] | None = None,
    scopes_jwt_field: str = "scp",
    delegate_auth_to_upstream: bool = False,
) -> MCPServer:
    return MCPServer(
        server_id=server_id,
        name=name,
        alias=name,
        url="https://billing-mcp.example.com/mcp",
        transport=MCPTransport.http,
        auth_type=auth_type,
        forward_authorized_token=forward_authorized_token,
        accepted_audiences=accepted_audiences,
        required_scopes=required_scopes,
        scopes_jwt_field=scopes_jwt_field,
        delegate_auth_to_upstream=delegate_auth_to_upstream,
    )


def _make_request(
    *,
    path: str = "/mcp/billing",
    headers: dict[str, str] | None = None,
    body: bytes = b"{}",
) -> Request:
    raw_headers = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]

    async def receive() -> dict[str, object]:
        return {"type": "http.request", "body": body, "more_body": False}

    scope = {
        "type": "http",
        "method": "POST",
        "path": path,
        "headers": raw_headers,
        "query_string": b"",
        "client": ("127.0.0.1", 12345),
        "scheme": "http",
        "server": ("testserver", 80),
    }
    return Request(scope, receive)


class TestForwardAuthorizedTokenHelpers:
    def test_is_forward_authorized_token_server_requires_oauth_delegate_and_true(self) -> None:
        assert is_forward_authorized_token_server(_make_server()) is True
        assert is_forward_authorized_token_server(_make_server(forward_authorized_token=False)) is False
        assert (
            is_forward_authorized_token_server(
                _make_server(auth_type=MCPAuth.true_passthrough, forward_authorized_token=True)
            )
            is False
        )

    @pytest.mark.parametrize(
        ("claims", "field", "expected"),
        [
            ({"scp": "Mcp.Read Mcp.Invoke"}, "scp", frozenset({"Mcp.Read", "Mcp.Invoke"})),
            ({"roles": ["Mcp.Invoke", "Mcp.Admin"]}, "roles", frozenset({"Mcp.Invoke", "Mcp.Admin"})),
            ({"realm_access": {"roles": ["Mcp.Invoke"]}}, "realm_access.roles", frozenset({"Mcp.Invoke"})),
            ({"scp": ""}, "scp", frozenset()),
            ({}, "roles", frozenset()),
            ({"roles": [123, "  Mcp.Invoke  "]}, "roles", frozenset({"Mcp.Invoke"})),
        ],
    )
    def test_extract_jwt_scopes(
        self,
        claims: dict[str, object],
        field: str,
        expected: frozenset[str],
    ) -> None:
        assert MCPRequestHandler._extract_jwt_scopes(claims, field) == expected

    def test_enforce_required_scopes_passes_when_present(self) -> None:
        server = _make_server(required_scopes=["Mcp.Invoke"], scopes_jwt_field="roles")
        assert MCPRequestHandler._enforce_required_scopes(server, {"roles": ["Mcp.Invoke", "Other"]}) is None

    def test_enforce_required_scopes_raises_403_insufficient_scope(self) -> None:
        server = _make_server(required_scopes=["Mcp.Read", "Mcp.Invoke"], scopes_jwt_field="roles")
        with pytest.raises(HTTPException) as exc_info:
            MCPRequestHandler._enforce_required_scopes(server, {"roles": ["Mcp.Read"]})

        assert exc_info.value.status_code == 403
        assert exc_info.value.detail["error"] == "insufficient_scope"
        assert "Mcp.Invoke" in exc_info.value.detail["error_description"]

    def test_resolve_audiences_unions_configured_targets(self) -> None:
        s1 = _make_server(server_id="s1", accepted_audiences=["api://shared", "api://s1"])
        s2 = _make_server(server_id="s2", accepted_audiences=["api://shared", "api://s2"])
        s3 = _make_server(server_id="s3", accepted_audiences=["api://other"])
        s_none = _make_server(server_id="s4", accepted_audiences=None)

        assert MCPRequestHandler._resolve_forward_authorized_token_audiences([s_none]) is None
        assert MCPRequestHandler._resolve_forward_authorized_token_audiences([s1]) == ["api://shared", "api://s1"]
        assert MCPRequestHandler._resolve_forward_authorized_token_audiences([s1, s2]) == [
            "api://shared",
            "api://s1",
            "api://s2",
        ]
        assert MCPRequestHandler._resolve_forward_authorized_token_audiences([s1, s3]) == [
            "api://shared",
            "api://s1",
            "api://other",
        ]

    def test_enforce_target_audiences_accepts_multi_aud_and_rejects_partial(self) -> None:
        s1 = _make_server(server_id="s1", accepted_audiences=["api://a"])
        s2 = _make_server(server_id="s2", accepted_audiences=["api://b"])
        assert MCPRequestHandler._enforce_target_audiences([s1, s2], {"aud": ["api://a", "api://b"]}) is None
        with pytest.raises(HTTPException) as exc_info:
            MCPRequestHandler._enforce_target_audiences([s1, s2], {"aud": ["api://a"]})
        assert exc_info.value.status_code == 401


class TestForwardAuthorizedTokenAdmission:
    @pytest.mark.asyncio
    async def test_valid_jwt_admits_checks_scopes_and_marks_forwarding(self) -> None:
        server = _make_server(
            accepted_audiences=["api://att-billing-mcp"],
            required_scopes=["Mcp.Invoke"],
            scopes_jwt_field="roles",
        )
        jwt_token = "fake.jwt.token"
        request = _make_request(headers={"Authorization": f"Bearer {jwt_token}", "x-litellm-team-id": "billing-team"})
        fake_auth = UserAPIKeyAuth(user_id="agent-1", team_id="billing-team")
        fake_result = {"jwt_claims": {"sub": "agent-1", "aud": "api://att-billing-mcp", "roles": ["Mcp.Invoke"]}}

        mock_authorize = AsyncMock(return_value=fake_result)
        mock_common_checks = AsyncMock()
        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch("litellm.proxy.auth.core.proxy_settings", return_value=MagicMock()),
            patch("litellm.proxy.auth.jwt.authorize", mock_authorize),
            patch("litellm.proxy.auth.jwt.auth_from_result", return_value=fake_auth),
            patch("litellm.proxy.auth.user_api_key_auth.run_centralized_common_checks", mock_common_checks),
        ):
            admitted = await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value=f"Bearer {jwt_token}",
                litellm_api_key=f"Bearer {jwt_token}",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )

        assert admitted.user_id == "agent-1"
        assert admitted.team_id == "billing-team"
        assert admitted.mcp_forwards_caller_authorization is True
        assert mock_authorize.await_args.kwargs["audience"] == ["api://att-billing-mcp"]
        assert mock_authorize.await_args.kwargs["headers"]["x-litellm-team-id"] == "billing-team"
        mock_common_checks.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_opaque_token_fails_closed_401_without_calling_authorize(self) -> None:
        server = _make_server(accepted_audiences=["api://att-billing-mcp"])
        request = _make_request(headers={"Authorization": "Bearer opaque-non-jwt-token"})
        mock_authorize = AsyncMock()

        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=False),
            patch("litellm.proxy.auth.jwt.authorize", mock_authorize),
        ):
            with pytest.raises(HTTPException) as exc_info:
                await MCPRequestHandler.admit_forward_authorized_token_bearer(
                    authorization_value="Bearer opaque-non-jwt-token",
                    litellm_api_key="Bearer opaque-non-jwt-token",
                    targets=(server,),
                    request=request,
                    route="/mcp/billing",
                )

        assert exc_info.value.status_code == 401
        mock_authorize.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_virtual_key_uses_normal_admission_and_never_marks_forwarding(self) -> None:
        server = _make_server(accepted_audiences=["api://att-billing-mcp"])
        request = _make_request(headers={"Authorization": "Bearer sk-virtual-1234"})
        vk_auth = UserAPIKeyAuth(api_key="sk-virtual-1234", user_id="user-1")
        mock_user_auth = AsyncMock(return_value=vk_auth)

        with patch("litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.user_api_key_auth", mock_user_auth):
            admitted = await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer sk-virtual-1234",
                litellm_api_key="Bearer sk-virtual-1234",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )

        assert admitted.mcp_forwards_caller_authorization is False
        mock_user_auth.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_missing_scope_raises_403_after_verification(self) -> None:
        server = _make_server(
            accepted_audiences=["api://att-billing-mcp"],
            required_scopes=["Mcp.Invoke"],
            scopes_jwt_field="roles",
        )
        jwt_token = "fake.jwt.token"
        request = _make_request(headers={"Authorization": f"Bearer {jwt_token}"})
        fake_auth = UserAPIKeyAuth(user_id="agent-1")
        fake_result = {"jwt_claims": {"sub": "agent-1", "aud": "api://att-billing-mcp", "roles": ["Mcp.Read"]}}

        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch("litellm.proxy.auth.core.proxy_settings", return_value=MagicMock()),
            patch("litellm.proxy.auth.jwt.authorize", AsyncMock(return_value=fake_result)),
            patch("litellm.proxy.auth.jwt.auth_from_result", return_value=fake_auth),
            patch("litellm.proxy.auth.user_api_key_auth.run_centralized_common_checks", AsyncMock()),
        ):
            with pytest.raises(HTTPException) as exc_info:
                await MCPRequestHandler.admit_forward_authorized_token_bearer(
                    authorization_value=f"Bearer {jwt_token}",
                    litellm_api_key=f"Bearer {jwt_token}",
                    targets=(server,),
                    request=request,
                    route="/mcp/billing",
                )

        assert exc_info.value.status_code == 403
        assert exc_info.value.detail["error"] == "insufficient_scope"


class TestShouldStripCallerAuthorization:
    def test_forwards_verified_jwt_when_flag_enabled(self) -> None:
        server = _make_server(forward_authorized_token=True)
        auth = UserAPIKeyAuth(user_id="agent-1").model_copy(
            update={
                "mcp_forwards_caller_authorization": True,
                "mcp_authorized_forward_server_ids": (server.server_id,),
            }
        )
        assert (
            should_strip_caller_authorization(
                server,
                {"authorization": "Bearer fake.jwt.token"},
                auth,
            )
            is False
        )

    def test_strips_for_unverified_server_even_with_extra_headers_authorization(self) -> None:
        server = _make_server(forward_authorized_token=True)
        server.extra_headers = ["Authorization"]
        auth = UserAPIKeyAuth(user_id="agent-1").model_copy(
            update={
                "mcp_forwards_caller_authorization": True,
                "mcp_authorized_forward_server_ids": ("other-server",),
            }
        )
        assert (
            should_strip_caller_authorization(
                server,
                {"authorization": "Bearer fake.jwt.token"},
                auth,
            )
            is True
        )

    @pytest.mark.asyncio
    async def test_custom_auth_denial_blocks_single_token_admission(self) -> None:
        server = _make_server(accepted_audiences=["api://att-billing-mcp"])
        jwt_token = "fake.jwt.token"
        request = _make_request(headers={"Authorization": f"Bearer {jwt_token}"})

        async def _deny_custom_auth(*, request: object, api_key: str) -> object:
            raise HTTPException(status_code=403, detail="denied by custom auth")

        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch("litellm.proxy.proxy_server.user_custom_auth", _deny_custom_auth),
            patch("litellm.proxy.auth.user_api_key_auth.enterprise_custom_auth", None),
        ):
            with pytest.raises(HTTPException) as exc_info:
                await MCPRequestHandler.admit_forward_authorized_token_bearer(
                    authorization_value=f"Bearer {jwt_token}",
                    litellm_api_key=f"Bearer {jwt_token}",
                    targets=(server,),
                    request=request,
                    route="/mcp/billing",
                )

        assert exc_info.value.status_code == 403

    def test_multi_server_listing_keeps_bearer_for_authorized_forward_targets(self) -> None:
        from litellm.proxy.mcp_server.operations import _prepare_mcp_server_headers

        s1 = _make_server(server_id="srv-1", accepted_audiences=["api://shared"])
        s2 = _make_server(server_id="srv-2", accepted_audiences=["api://shared"])
        jwt_hdr = "Bearer fake.jwt.token"
        auth = UserAPIKeyAuth(user_id="agent-1").model_copy(
            update={
                "mcp_forwards_caller_authorization": True,
                "mcp_authorized_forward_server_ids": ("srv-1", "srv-2"),
            }
        )
        _server_auth, extra_headers = _prepare_mcp_server_headers(
            server=s1,
            mcp_auth_header=None,
            mcp_server_auth_headers=None,
            oauth2_headers={"Authorization": jwt_hdr},
            raw_headers={"authorization": jwt_hdr},
            user_api_key_auth=auth,
            scope_servers=(s1, s2),
        )
        assert extra_headers is not None
        assert extra_headers.get("Authorization") == jwt_hdr

    def test_never_forwards_virtual_key_even_if_flag_and_marker_set(self) -> None:
        server = _make_server(forward_authorized_token=True)
        auth = UserAPIKeyAuth(user_id="user-1").model_copy(update={"mcp_forwards_caller_authorization": True})
        assert (
            should_strip_caller_authorization(
                server,
                {"authorization": "Bearer sk-test-fake-key"},
                auth,
            )
            is True
        )

    def test_strips_single_header_when_flag_disabled(self) -> None:
        server = _make_server(forward_authorized_token=False)
        auth = UserAPIKeyAuth(user_id="agent-1")
        assert (
            should_strip_caller_authorization(
                server,
                {"authorization": "Bearer fake.jwt.token"},
                auth,
            )
            is True
        )

    def test_preserves_two_header_oauth_delegate_forwarding(self) -> None:
        server = _make_server(forward_authorized_token=False)
        auth = UserAPIKeyAuth(api_key="sk-litellm-1234", user_id="user-1")
        assert (
            should_strip_caller_authorization(
                server,
                {
                    "x-litellm-api-key": "Bearer sk-litellm-1234",
                    "authorization": "Bearer upstream-oauth-token",
                },
                auth,
            )
            is False
        )


class TestRestEndpointsForwardAuthorizedToken:
    def test_extract_mcp_headers_preserves_authorization_when_forwarding_marked(self) -> None:
        from litellm.proxy.mcp_server.rest_endpoints import _extract_mcp_headers_from_request

        jwt_token = "fake.jwt.token"
        request = _make_request(
            path="/mcp-rest/tools/call",
            headers={"Authorization": f"Bearer {jwt_token}"},
        )
        auth = UserAPIKeyAuth(user_id="agent-1").model_copy(update={"mcp_forwards_caller_authorization": True})
        _, _, raw_headers, oauth2_headers = _extract_mcp_headers_from_request(request, auth)
        assert oauth2_headers == {"Authorization": f"Bearer {jwt_token}"}
        assert raw_headers["authorization"] == f"Bearer {jwt_token}"

    @pytest.mark.asyncio
    async def test_rest_call_tool_auth_routes_single_token_to_forward_authorized_bearer(self) -> None:
        from litellm.proxy.mcp_server.rest_endpoints import _rest_call_tool_auth

        server = _make_server(
            server_id="srv-billing",
            name="billing",
            accepted_audiences=["api://att-billing-mcp"],
        )
        jwt_token = "fake.jwt.token"
        request = _make_request(
            path="/mcp-rest/tools/call",
            headers={"Authorization": f"Bearer {jwt_token}"},
            body=b'{"server_id": "billing", "name": "get_invoice", "arguments": {}}',
        )
        expected_auth = UserAPIKeyAuth(user_id="agent-1").model_copy(update={"mcp_forwards_caller_authorization": True})
        mock_admit = AsyncMock(return_value=expected_auth)

        with (
            patch(
                "litellm.proxy.mcp_server.rest_endpoints.global_mcp_server_manager.get_mcp_server_by_id",
                return_value=None,
            ),
            patch(
                "litellm.proxy.mcp_server.rest_endpoints.global_mcp_server_manager.get_mcp_server_by_name",
                return_value=server,
            ),
            patch.object(MCPRequestHandler, "admit_forward_authorized_token_bearer", mock_admit),
        ):
            admitted = await _rest_call_tool_auth(
                request=request,
                api_key=f"Bearer {jwt_token}",
                azure_api_key=None,
                anthropic_api_key=None,
                google_ai_studio_api_key=None,
                azure_apim_key=None,
                custom_litellm_key=None,
            )

        assert admitted is expected_auth
        mock_admit.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_custom_auth_proxy_exception_preserves_status_and_headers(self) -> None:
        from litellm.proxy._types import ProxyException

        server = _make_server(
            forward_authorized_token=True,
            accepted_audiences=["api://att-billing-mcp"],
        )
        request = _make_request(headers={"Authorization": "Bearer fake.jwt.token"})
        proxy_exc = ProxyException(
            message="invalid token",
            type="auth_error",
            param=None,
            code=403,
            headers={"WWW-Authenticate": 'Bearer error="insufficient_scope"'},
        )
        with (
            patch("litellm.proxy.auth.user_api_key_auth.enterprise_custom_auth", object()),
            patch(
                "litellm.proxy.auth.user_api_key_auth.custom_auth",
                new=AsyncMock(side_effect=proxy_exc),
            ),
            pytest.raises(ProxyException) as exc_info,
        ):
            await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )
        assert exc_info.value is proxy_exc

    @pytest.mark.asyncio
    async def test_common_checks_receives_request_body_and_converts_budget_error(self) -> None:
        import litellm

        server = _make_server(
            forward_authorized_token=True,
            accepted_audiences=["api://att-billing-mcp"],
        )
        request = _make_request(headers={"Authorization": "Bearer fake.jwt.token"})
        fake_auth = UserAPIKeyAuth(user_id="agent-1", team_id="billing-team")
        fake_result = {"jwt_claims": {"sub": "agent-1", "aud": "api://att-billing-mcp"}}
        captured: dict[str, object] = {}

        async def _fake_common_checks(auth: object, req: object, data: dict[str, object], route: str) -> None:
            captured["data"] = data
            raise litellm.BudgetExceededError(current_cost=10.0, max_budget=5.0)

        with (
            patch("litellm.proxy.auth.jwt.authorize", new=AsyncMock(return_value=fake_result)),
            patch("litellm.proxy.auth.jwt.auth_from_result", return_value=fake_auth),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body",
                new=AsyncMock(return_value={"method": "initialize"}),
            ),
            patch(
                "litellm.proxy.auth.user_api_key_auth.run_centralized_common_checks",
                new=_fake_common_checks,
            ),
            pytest.raises(HTTPException) as exc_info,
        ):
            await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )
        assert captured["data"] == {"method": "initialize"}
        assert exc_info.value.status_code == 422

    @pytest.mark.asyncio
    async def test_pre_db_read_auth_checks_enforced_before_jwt_admission(self) -> None:
        server = _make_server(forward_authorized_token=True, accepted_audiences=["api://att-billing-mcp"])
        request = _make_request(headers={"Authorization": "Bearer fake.jwt.token"})
        mock_authorize = AsyncMock()
        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body",
                new=AsyncMock(return_value={}),
            ),
            patch(
                "litellm.proxy.auth.user_api_key_auth.pre_db_read_auth_checks",
                new=AsyncMock(side_effect=HTTPException(status_code=403, detail="IP not allowed")),
            ),
            patch("litellm.proxy.auth.jwt.authorize", new=mock_authorize),
            pytest.raises(HTTPException) as exc_info,
        ):
            await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )
        assert exc_info.value.status_code == 403
        assert mock_authorize.await_count == 0

    @pytest.mark.asyncio
    async def test_custom_auth_string_key_substitution_delegates_without_forwarding(self) -> None:
        server = _make_server(forward_authorized_token=True, accepted_audiences=["api://att-billing-mcp"])
        request = _make_request(headers={"Authorization": "Bearer fake.jwt.token"})
        substituted_auth = UserAPIKeyAuth(api_key="sk-test-substituted", user_id="u1")
        mock_key_auth = AsyncMock(return_value=substituted_auth)
        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body",
                new=AsyncMock(return_value={}),
            ),
            patch("litellm.proxy.auth.user_api_key_auth.pre_db_read_auth_checks", new=AsyncMock()),
            patch(
                "litellm.proxy.auth.user_api_key_auth.custom_auth",
                new=AsyncMock(return_value="sk-test-substituted"),
            ),
            patch("litellm.proxy.proxy_server.user_custom_auth", AsyncMock()),
            patch("litellm.proxy.auth.user_api_key_auth.authenticate_custom_auth_replacement_key", new=mock_key_auth),
        ):
            auth = await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )
        assert auth is substituted_auth
        assert auth.mcp_forwards_caller_authorization is False
        mock_key_auth.assert_awaited_once_with(
            request=request,
            api_key="sk-test-substituted",
            request_data={},
            route="/mcp/billing",
        )

    @pytest.mark.asyncio
    async def test_virtual_key_claim_field_rejected_with_accepted_audiences(self) -> None:
        from litellm.proxy._types import LiteLLM_JWTAuth

        server = _make_server(forward_authorized_token=True, accepted_audiences=["api://att-billing-mcp"])
        request = _make_request(headers={"Authorization": "Bearer fake.jwt.token"})
        fake_result = {"jwt_claims": {"sub": "agent-1", "aud": "api://att-billing-mcp", "azp": "client-1"}}
        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body",
                new=AsyncMock(return_value={}),
            ),
            patch("litellm.proxy.auth.user_api_key_auth.pre_db_read_auth_checks", new=AsyncMock()),
            patch("litellm.proxy.auth.jwt.authorize", new=AsyncMock(return_value=fake_result)),
            patch(
                "litellm.proxy.proxy_server.litellm_jwtauth",
                LiteLLM_JWTAuth(virtual_key_claim_field="azp"),
            ),
            pytest.raises(HTTPException) as exc_info,
        ):
            await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(server,),
                request=request,
                route="/mcp/billing",
            )
        assert exc_info.value.status_code == 403

    def test_legacy_delegate_preserves_sk_prefixed_upstream_token(self) -> None:
        legacy_server = MCPServer(
            server_id="legacy-1",
            name="legacy",
            url="https://legacy.example/mcp",
            transport=MCPTransport.http,
            auth_type=MCPAuth.oauth2,
            oauth2_flow="authorization_code",
            delegate_auth_to_upstream=True,
        )
        auth = UserAPIKeyAuth().model_copy(update={"mcp_forwards_caller_authorization": True})
        assert (
            should_strip_caller_authorization(
                mcp_server=legacy_server,
                raw_headers={"authorization": "Bearer sk-upstream-third-party"},
                user_api_key_auth=auth,
            )
            is False
        )

    @pytest.mark.asyncio
    async def test_jwt_plain_denial_exception_returns_401(self) -> None:
        server: Final = _make_server(forward_authorized_token=True, accepted_audiences=["api://att-hr-mcp"])
        request: Final = _make_request(headers={"Authorization": "Bearer fake.jwt.token"})
        with (
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp._bearer_is_litellm_credential",
                AsyncMock(return_value=False),
            ),
            patch("litellm.proxy.auth.jwt.is_jwt", return_value=True),
            patch(
                "litellm.proxy.mcp_server.auth.user_api_key_auth_mcp.read_request_body",
                new=AsyncMock(return_value={}),
            ),
            patch("litellm.proxy.auth.user_api_key_auth.pre_db_read_auth_checks", new=AsyncMock()),
            patch(
                "litellm.proxy.auth.jwt.authorize",
                new=AsyncMock(side_effect=Exception("Validation fails: Audience doesn't match")),
            ),
            pytest.raises(HTTPException) as exc_info,
        ):
            await MCPRequestHandler.admit_forward_authorized_token_bearer(
                authorization_value="Bearer fake.jwt.token",
                litellm_api_key="",
                targets=(server,),
                request=request,
                route="/mcp/hr",
            )
        assert exc_info.value.status_code == 401
        assert "Audience doesn't match" in str(exc_info.value.detail)

    @pytest.mark.asyncio
    async def test_preemptive_401_skipped_only_when_authorized_for_server(self) -> None:
        from litellm.proxy.mcp_server import server as mcp_server_module

        server: Final = _make_server(forward_authorized_token=True, accepted_audiences=["api://att-billing-mcp"])
        scope: Final = {
            "type": "http",
            "method": "POST",
            "path": "/mcp/billing",
            "headers": [(b"authorization", b"Bearer fake.jwt.token"), (b"host", b"proxy.local")],
        }
        admitted: Final = UserAPIKeyAuth().model_copy(
            update={
                "mcp_forwards_caller_authorization": True,
                "mcp_authorized_forward_server_ids": (server.server_id,),
            }
        )
        not_admitted: Final = UserAPIKeyAuth()
        with patch(
            "litellm.proxy.mcp_server.operations.global_mcp_server_manager.get_mcp_server_by_name",
            return_value=server,
        ):
            await mcp_server_module._raise_preemptive_401_for_unauthenticated_servers(
                scope=scope,
                mcp_servers=["billing"],
                oauth2_headers={"authorization": "Bearer fake.jwt.token"},
                mcp_server_auth_headers=None,
                user_api_key_auth=admitted,
                client_ip="127.0.0.1",
            )
            with pytest.raises(HTTPException) as exc_info:
                await mcp_server_module._raise_preemptive_401_for_unauthenticated_servers(
                    scope=scope,
                    mcp_servers=["billing"],
                    oauth2_headers={"authorization": "Bearer fake.jwt.token"},
                    mcp_server_auth_headers=None,
                    user_api_key_auth=not_admitted,
                    client_ip="127.0.0.1",
                )
        assert exc_info.value.status_code == 401
