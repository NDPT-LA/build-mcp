import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from hashlib import sha256
from pathlib import Path

from mcp.server.mcpserver import MCPServer
from mcp.server.subscriptions import InMemorySubscriptionBus, ResourceUpdated, ServerEvent
from redis.asyncio import Redis
from redis.exceptions import RedisError

logger = logging.getLogger(__name__)


class NotificationUnavailable(RuntimeError):
    """A resource update could not be published to Redis."""


class RedisSubscriptionBus(InMemorySubscriptionBus):
    def __init__(self, url: str, db_path: Path) -> None:
        super().__init__()
        namespace = sha256(str(db_path.resolve()).encode("utf-8")).hexdigest()
        self._stream = f"build-mcp:updates:{namespace}"
        self._redis = Redis.from_url(
            url, decode_responses=True, protocol=2, socket_connect_timeout=5, socket_timeout=None
        )

    async def publish(self, event: ServerEvent) -> None:
        if not isinstance(event, ResourceUpdated):
            await super().publish(event)
            return

        try:
            async with asyncio.timeout(5):
                await self._redis.xadd(self._stream, {"uri": event.uri}, maxlen=4096)
        except (RedisError, TimeoutError) as error:
            raise NotificationUnavailable("Redis could not accept the resource update.") from error

    @asynccontextmanager
    async def lifespan(self, _server: MCPServer) -> AsyncIterator[None]:
        async with self._redis:
            # Capture the tail once, before accepting MCP clients.
            async with asyncio.timeout(5):
                latest = await self._redis.xrevrange(self._stream, count=1)
            cursor = latest[0][0] if latest else "0-0"
            reader = asyncio.create_task(self._forward_updates(cursor))
            try:
                yield
            finally:
                reader.cancel()
                with suppress(asyncio.CancelledError):
                    await reader

    async def _forward_updates(self, cursor: str) -> None:
        while True:
            try:
                # Each replica reads its own cursor, so all replicas see each update.
                updates = await self._redis.xread({self._stream: cursor}, count=128, block=0)
            except RedisError:
                logger.warning("Redis notification stream disconnected. Reconnecting.")
                await asyncio.sleep(1)
                continue

            for _, entries in updates:
                for entry_id, fields in entries:
                    if uri := fields.get("uri"):
                        await super().publish(ResourceUpdated(uri=uri))
                    cursor = entry_id
