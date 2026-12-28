"""MCP low-level Server wiring for stdio and streamable HTTP transports (M8.1, M9.1–M9.3, D25, D30–D32)."""

from __future__ import annotations

import functools
import threading
from collections.abc import Mapping, Sequence
from typing import Any

import anyio
import mcp.types as mcp_types
from mcp.server.lowlevel import Server
from mcp.server.stdio import stdio_server
from retcon.catalog import Catalog
from retcon.client import Client
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from retcon_mcp.auth import (
    AUTH_MODE_CLOUD_RUN,
    AUTH_MODE_NONE,
    AuthPolicy,
    UnauthenticatedError,
)
from retcon_mcp.queries import NamedQuerySpec, load_named_queries
from retcon_mcp.tools import (
    EscrowPolicyInfo,
    ToolRegistry,
    error_result,
    load_escrow_policies,
    load_table_policies,
)
from retcon_mcp.turns import (
    DEFAULT_TURN_TTL_SECONDS,
    SpannerTurnStore,
    TurnStore,
)


class RetconMCPServer:
    """MCP server wrapping a Retcon SDK Client with dynamic schema-driven tools."""

    def __init__(
        self,
        client: Client,
        *,
        name: str = "retcon-mcp",
        version: str = "0.1.0",
        catalog: Catalog | None = None,
        table_policies: Mapping[str, str] | None = None,
        escrow_policies: Mapping[str, EscrowPolicyInfo] | None = None,
        named_queries: Sequence[NamedQuerySpec] | None = None,
        turn_store: TurnStore | None = None,
        turn_ttl_seconds: int = DEFAULT_TURN_TTL_SECONDS,
        auth: AuthPolicy | None = None,
    ) -> None:
        self._client = client
        self._turns: TurnStore = (
            turn_store
            if turn_store is not None
            else SpannerTurnStore(client, ttl_seconds=turn_ttl_seconds)
        )
        self._auth = auth if auth is not None else AuthPolicy(mode=AUTH_MODE_NONE)
        self._registry_lock = threading.Lock()
        self._explicit_table_policies = table_policies is not None
        self._explicit_escrow_policies = escrow_policies is not None
        self._explicit_named_queries = named_queries is not None
        self._initial_named_queries = tuple(named_queries) if named_queries is not None else ()

        resolved_catalog = catalog if catalog is not None else client.catalog
        resolved_table_policies = (
            dict(table_policies)
            if table_policies is not None
            else load_table_policies(client.database, resolved_catalog)
        )
        resolved_escrow_policies = (
            dict(escrow_policies)
            if escrow_policies is not None
            else load_escrow_policies(client.database)
        )
        resolved_named_queries: Sequence[NamedQuerySpec] = (
            self._initial_named_queries
            if self._explicit_named_queries
            else load_named_queries(client.database)
        )

        self._registry = ToolRegistry(
            client=client,
            turns=self._turns,
            catalog=resolved_catalog,
            table_policies=resolved_table_policies,
            escrow_policies=resolved_escrow_policies,
            named_queries=resolved_named_queries,
            auth=self._auth,
        )

        self._server: Server[Any] = Server(
            name=name,
            version=version,
            instructions=(
                "Retcon Spanner MCP server. Call begin_turn first to obtain a turn_id, "
                "pass turn_id to all read/write/handoff/action tools, and finish with "
                "commit_turn (or abort_turn). If any tool returns error='QUARANTINED' with "
                "stop=true, stop immediately and do not retry the turn."
            ),
            on_list_tools=self._on_list_tools,
            on_call_tool=self._on_call_tool,
        )

    @property
    def mcp_server(self) -> Server[Any]:
        return self._server

    @property
    def turns(self) -> TurnStore:
        return self._turns

    @property
    def auth(self) -> AuthPolicy:
        return self._auth

    @property
    def registry(self) -> ToolRegistry:
        with self._registry_lock:
            return self._registry

    def refresh(self) -> ToolRegistry:
        """Reload catalog, policies, and retcon.NamedQueries from Spanner."""
        catalog = self._client.refresh_catalog()
        table_policies = load_table_policies(self._client.database, catalog)
        escrow_policies = load_escrow_policies(self._client.database)
        named_queries: Sequence[NamedQuerySpec] = (
            self._initial_named_queries
            if self._explicit_named_queries
            else load_named_queries(self._client.database)
        )
        new_registry = ToolRegistry(
            client=self._client,
            turns=self._turns,
            catalog=catalog,
            table_policies=table_policies,
            escrow_policies=escrow_policies,
            named_queries=named_queries,
            auth=self._auth,
        )
        with self._registry_lock:
            self._registry = new_registry
        return new_registry

    async def _on_list_tools(
        self,
        _ctx: Any,
        _params: mcp_types.PaginatedRequestParams | None,
    ) -> mcp_types.ListToolsResult:
        with self._registry_lock:
            tools = self._registry.list_tools()
        return mcp_types.ListToolsResult(tools=tools)

    async def _on_call_tool(
        self,
        ctx: Any,
        params: mcp_types.CallToolRequestParams,
    ) -> mcp_types.CallToolResult:
        request = getattr(ctx, "request", None)
        headers = request.headers if request is not None else None
        try:
            principal = self._auth.authenticate(headers)
        except UnauthenticatedError as exc:
            return error_result(
                code="UNAUTHENTICATED",
                message=str(exc),
                retryable=False,
                stop=True,
            )
        with self._registry_lock:
            registry = self._registry
        return await anyio.to_thread.run_sync(
            functools.partial(
                registry.call_tool,
                params.name,
                params.arguments,
                principal=principal,
            )
        )

    def streamable_http_app(
        self,
        *,
        host: str = "0.0.0.0",
        streamable_http_path: str = "/mcp",
        stateless_http: bool = True,
        json_response: bool = False,
    ) -> Starlette:
        """Build the Starlette ASGI app serving streamable HTTP at /mcp and GET /health."""

        async def _health(_request: Request) -> JSONResponse:
            return JSONResponse({"status": "ok"})

        return self._server.streamable_http_app(
            streamable_http_path=streamable_http_path,
            host=host,
            stateless_http=stateless_http,
            json_response=json_response,
            custom_starlette_routes=[Route("/health", _health, methods=["GET"])],
        )

    async def run_stdio(self) -> None:
        """Serve MCP over stdio until EOF."""
        async with stdio_server() as (read_stream, write_stream):
            await self._server.run(
                read_stream,
                write_stream,
                self._server.create_initialization_options(),
            )


def create_http_app(
    *,
    project: str,
    instance: str,
    database: str,
    host: str = "0.0.0.0",
    turn_ttl_seconds: int = DEFAULT_TURN_TTL_SECONDS,
    auth: AuthPolicy | None = None,
) -> tuple[RetconMCPServer, Starlette]:
    """Construct a RetconMCPServer backed by Cloud Spanner and return (server, Starlette app)."""
    resolved_auth = auth if auth is not None else AuthPolicy(mode=AUTH_MODE_CLOUD_RUN)
    client = Client(project, instance, database)
    mcp_srv = RetconMCPServer(client, turn_ttl_seconds=turn_ttl_seconds, auth=resolved_auth)
    return mcp_srv, mcp_srv.streamable_http_app(host=host)
