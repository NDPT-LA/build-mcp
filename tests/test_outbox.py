import asyncio
import sqlite3
import unittest
from contextlib import closing, suppress
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import call, patch

from mcp.server.subscriptions import ResourceUpdated

from channel_resource import channel_uri
from redis_bus import NotificationUnavailable, RedisSubscriptionBus
from storage import MessageStore


class OutboxTests(unittest.TestCase):
    def setUp(self):
        self.db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"
        self.store = MessageStore(self.db_path)

    def test_message_rolls_back_if_outbox_insert_fails(self):
        with closing(sqlite3.connect(self.db_path)) as db:
            db.execute("""
                CREATE TRIGGER reject_outbox BEFORE INSERT ON notification_outbox
                BEGIN SELECT RAISE(ABORT, 'outbox write failed'); END
            """)

        with self.assertRaisesRegex(sqlite3.IntegrityError, "outbox write failed"):
            self.store.append("alpha", "writer", "Draft", notify_via_redis=True)

        self.assertEqual(self.store.last_position("alpha"), 0)
        self.assertIsNone(self.store.claim_notification(15))

    def test_expired_claim_is_recovered_and_stale_ack_does_not_delete_it(self):
        self.store.append("alpha", "writer", "Draft", notify_via_redis=True)
        other = MessageStore(self.db_path)

        with patch("storage.time", return_value=100):
            first_claim = self.store.claim_notification(15)
            self.assertIsNotNone(first_claim)
            self.assertIsNone(other.claim_notification(15))

        with patch("storage.time", return_value=116):
            second_claim = other.claim_notification(15)
            self.assertEqual(first_claim.id, second_claim.id)
            self.assertNotEqual(first_claim.claim_token, second_claim.claim_token)

            self.store.acknowledge_notification(first_claim)
            with closing(sqlite3.connect(self.db_path)) as db:
                claim = db.execute("SELECT claim_token FROM notification_outbox").fetchone()
            self.assertEqual(claim, (second_claim.claim_token,))
            other.acknowledge_notification(second_claim)
            self.assertIsNone(other.claim_notification(15))

    def test_failed_publish_remains_pending_until_retry_time(self):
        self.store.append("alpha", "writer", "Draft", notify_via_redis=True)

        with patch("storage.time", return_value=100):
            first_claim = self.store.claim_notification(15)
            self.store.retry_notification(first_claim, 1)
            self.assertIsNone(self.store.claim_notification(15))

        with patch("storage.time", return_value=101):
            retry = MessageStore(self.db_path).claim_notification(15)
            self.assertEqual(retry.id, first_claim.id)
            self.assertNotEqual(retry.claim_token, first_claim.claim_token)


class OutboxRelayTests(unittest.IsolatedAsyncioTestCase):
    async def test_relay_automatically_retries_then_removes_the_entry(self):
        db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"
        store = MessageStore(db_path)
        store.append("alpha", "writer", "Draft", notify_via_redis=True)
        bus = RedisSubscriptionBus("redis://127.0.0.1:6379/0", store)

        acknowledged = asyncio.Event()
        loop = asyncio.get_running_loop()
        acknowledge = store.acknowledge_notification

        def record_acknowledgement(entry):
            acknowledge(entry)
            loop.call_soon_threadsafe(acknowledged.set)

        with (
            patch("redis_bus.RETRY_SECONDS", 0.02),
            patch.object(store, "acknowledge_notification", side_effect=record_acknowledgement),
            patch.object(bus, "publish", side_effect=[NotificationUnavailable(), None]) as publish,
        ):
            relay = asyncio.create_task(bus._deliver_pending())
            try:
                async with asyncio.timeout(3):
                    await acknowledged.wait()
            finally:
                relay.cancel()
                with suppress(asyncio.CancelledError):
                    await relay

        event = ResourceUpdated(uri=channel_uri("alpha"))
        self.assertEqual(publish.await_args_list, [call(event), call(event)])
        with closing(sqlite3.connect(db_path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM notification_outbox").fetchone(), (0,))


class IdempotentOutboxTests(unittest.TestCase):
    def test_retry_creates_no_second_outbox_entry(self):
        db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"
        store = MessageStore(db_path)
        arguments = {"request_id": "step-1", "notify_via_redis": True}
        first = store.append("alpha", "writer", "Draft", **arguments)
        retry = store.append("alpha", "writer", "Draft", **arguments)
        self.assertTrue(first.created)
        self.assertFalse(retry.created)
        self.assertEqual(first.position, retry.position)
        with closing(sqlite3.connect(db_path)) as db:
            pending = db.execute("SELECT channel, position FROM notification_outbox").fetchall()
        self.assertEqual(pending, [("alpha", 1)])
