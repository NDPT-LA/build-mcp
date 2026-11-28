import asyncio
from collections.abc import Callable, Mapping
from contextvars import ContextVar

from mcp.server.context import CallNext, HandlerResult, ServerRequestContext
from mcp.server.subscriptions import ResourceUpdated, ServerEvent, SubscriptionBus
from mcp.shared.exceptions import MCPError
from mcp.types import SubscriptionsListenRequestParams

from access import AccessDenied, AccessStore, Permission, token_digest
from channel_resource import channel_from_uri
from database import DB_UNAVAILABLE_ERRORS

CHANNEL_FORBIDDEN = -32003
WATCH_PERMISSIONS = Permission.READ | Permission.WATCH


class ChannelAccess:
    def __init__(self, store: AccessStore, stdio_token: str | None) -> None:
        self.store = store
        self._stdio_digest = token_digest(stdio_token) if stdio_token else None
        self.subscription: ContextVar[tuple[str | None, frozenset[str]] | None] = ContextVar(
            "channel_subscription", default=None
        )

    def digest(self, headers: Mapping[str, str] | None) -> str | None:
        if headers is None:
            return self._stdio_digest
        parts = headers.get("authorization", "").split()
        if len(parts) == 2 and parts[0].lower() == "bearer":
            return token_digest(parts[1])
        return None

    async def require(self, headers: Mapping[str, str] | None, channel: str, permissions: Permission) -> str:
        return await asyncio.to_thread(self.store.require, self.digest(headers), channel, permissions)

    async def gate_request(self, ctx: ServerRequestContext, call_next: CallNext) -> HandlerResult:
        if ctx.method == "resources/subscribe":
            raise MCPError(CHANNEL_FORBIDDEN, "Use subscriptions/listen for channel updates.")
        if ctx.method == "resources/read":
            uri = (ctx.params or {}).get("uri")
            if not isinstance(uri, str):
                raise MCPError(-32602, "Expected a channel resource URI.")
            try:
                await self.require(getattr(ctx.request, "headers", None), channel_from_uri(uri), Permission.READ)
            except (AccessDenied, ValueError) as error:
                raise MCPError(CHANNEL_FORBIDDEN, str(error)) from error
            return await call_next(ctx)

        if ctx.method != "subscriptions/listen":
            return await call_next(ctx)

        headers = getattr(ctx.request, "headers", None)
        digest = self.digest(headers)
        params = SubscriptionsListenRequestParams.model_validate(ctx.params or {}, by_name=False)
        uris = frozenset(params.notifications.resource_subscriptions or ())
        try:
            if not uris:
                await asyncio.to_thread(self.store.require, digest)
            for uri in uris:
                channel = channel_from_uri(uri)
                await asyncio.to_thread(self.store.require, digest, channel, WATCH_PERMISSIONS)
        except (AccessDenied, ValueError) as error:
            raise MCPError(CHANNEL_FORBIDDEN, str(error)) from error

        binding = self.subscription.set((digest, uris))
        try:
            return await call_next(ctx)
        finally:
            self.subscription.reset(binding)


class AuthorizedSubscriptionBus:
    def __init__(self, bus: SubscriptionBus, access: ChannelAccess) -> None:
        self._bus = bus
        self._access = access

    async def publish(self, event: ServerEvent) -> None:
        await self._bus.publish(event)

    def subscribe(self, listener: Callable[[ServerEvent], None]) -> Callable[[], None]:
        binding = self._access.subscription.get()
        if binding is None:
            return lambda: None
        digest, uris = binding

        pending: dict[str, asyncio.Task[None]] = {}

        async def forward_update(event: ResourceUpdated) -> None:
            try:
                channel = channel_from_uri(event.uri)
                await asyncio.to_thread(
                    self._access.store.require, digest, channel, WATCH_PERMISSIONS
                )
            except (AccessDenied, ValueError, *DB_UNAVAILABLE_ERRORS):
                return
            finally:
                pending.pop(event.uri, None)
            listener(event)

        def authorized_listener(event: ServerEvent) -> None:
            if isinstance(event, ResourceUpdated):
                if event.uri in uris and event.uri not in pending:
                    # Recheck grants off the event loop, including over a network database.
                    pending[event.uri] = asyncio.create_task(forward_update(event))
            else:
                listener(event)

        unsubscribe = self._bus.subscribe(authorized_listener)

        def close_listener() -> None:
            unsubscribe()
            for task in pending.values():
                task.cancel()

        return close_listener
