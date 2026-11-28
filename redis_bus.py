import asyncio
import logging
import sqlite3
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from hashlib import sha256

from mcp.server.mcpserver import MCPServer
from mcp.server.subscriptions import InMemorySubscriptionBus, ResourceUpdated, ServerEvent
from redis.asyncio import Redis
from redis.exceptions import RedisError

from channel_resource import channel_uri
from storage import MessageStore

logger = logging.getLogger(__name__)

RETRY_SECONDS = 1
PUBLISH_TIMEOUT = 5
LEASE_SECONDS = 15


class NotificationUnavailable(RuntimeError):
    """A resource update could not be published to Redis."""


class RedisSubscriptionBus(InMemorySubscriptionBus):
    def __init__(self, url: str, store: MessageStore) -> None:
        super().__init__()
        self._store = store
        self._outbox_ready = asyncio.Event()
        namespace = sha256(str(store.db_path.resolve()).encode("utf-8")).hexdigest()
        self._stream = f"build-mcp:updates:{namespace}"
        self._redis = Redis.from_url(
            url, decode_responses=True, protocol=2, socket_connect_timeout=5, socket_timeout=None
        )

    async def publish(self, event: ServerEvent) -> None:
        if not isinstance(event, ResourceUpdated):
            await super().publish(event)
            return

        try:
            async with asyncio.timeout(PUBLISH_TIMEOUT):
                await self._redis.xadd(self._stream, {"uri": event.uri}, maxlen=4096)
        except (RedisError, TimeoutError) as error:
            raise NotificationUnavailable("Redis could not accept the resource update.") from error

    def wake_outbox(self) -> None:
        self._outbox_ready.set()

    @asynccontextmanager
    async def lifespan(self, _server: MCPServer) -> AsyncIterator[None]:
        async with self._redis, asyncio.TaskGroup() as tasks:
            # Replay retained hints on startup so serving clients does not depend on Redis being up.
            reader = tasks.create_task(self._forward_updates("0-0"))
            relay = tasks.create_task(self._deliver_pending())
            try:
                yield
            finally:
                reader.cancel()
                relay.cancel()

    async def _deliver_pending(self) -> None:
        while True:
            self._outbox_ready.clear()
            try:
                entry = await asyncio.to_thread(self._store.claim_notification, LEASE_SECONDS)
                if entry is None:
                    # Also pick up writes left by other server processes.
                    try:
                        await asyncio.wait_for(self._outbox_ready.wait(), timeout=RETRY_SECONDS)
                    except TimeoutError:
                        pass
                    continue

                try:
                    await self.publish(ResourceUpdated(uri=channel_uri(entry.channel)))
                except NotificationUnavailable:
                    await asyncio.to_thread(self._store.retry_notification, entry, RETRY_SECONDS)
                    await asyncio.sleep(RETRY_SECONDS)
                else:
                    await asyncio.to_thread(self._store.acknowledge_notification, entry)
            except sqlite3.OperationalError:
                logger.warning("SQLite notification outbox unavailable. Retrying.")
                await asyncio.sleep(RETRY_SECONDS)

    async def _forward_updates(self, cursor: str) -> None:
        while True:
            try:
                # Each replica reads its own cursor, so all replicas see each update.
                updates = await self._redis.xread({self._stream: cursor}, count=128, block=0)
            except RedisError:
                logger.warning("Redis notification stream disconnected. Reconnecting.")
                await asyncio.sleep(RETRY_SECONDS)
                continue

            for _, entries in updates:
                for entry_id, fields in entries:
                    if uri := fields.get("uri"):
                        await super().publish(ResourceUpdated(uri=uri))
                    cursor = entry_id
