import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from access import AccessDenied, AccessStore, Permission, token_digest


class AccessStoreTests(unittest.TestCase):
    def setUp(self):
        self.db_path = Path(self.enterContext(TemporaryDirectory())) / "history.sqlite3"
        self.store = AccessStore(self.db_path)

    def test_hash_storage_and_expiration(self):
        with patch("access.time", return_value=100):
            credential = self.store.issue("alice", "user", ttl_seconds=10)
            self.store.grant(credential.id, "alpha", Permission.READ)
            self.assertEqual(self.store.require(token_digest(credential.token), "alpha", Permission.READ), "alice")
        with closing(sqlite3.connect(self.db_path)) as db:
            stored, = db.execute("SELECT token_digest FROM access_credentials").fetchone()
        self.assertEqual(stored, token_digest(credential.token))
        self.assertNotEqual(stored, credential.token)
        self.assertNotIn(credential.token, repr(credential))
        with patch("access.time", return_value=110), self.assertRaises(AccessDenied):
            self.store.require(stored, "alpha", Permission.READ)

    def test_grants_start_empty_and_revoking_token_removes_grants(self):
        credential = self.store.issue("writer", "agent")
        digest = token_digest(credential.token)
        with self.assertRaisesRegex(AccessDenied, "Permission denied"):
            self.store.require(digest, "alpha", Permission.POST)
        self.store.grant(credential.id, "alpha", Permission.POST)
        self.store.grant(credential.id, "alpha", Permission.READ)
        self.assertEqual(self.store.require(digest, "alpha", Permission.POST | Permission.READ), "writer")
        self.store.revoke_token(credential.id)
        with self.assertRaisesRegex(AccessDenied, "valid Build MCP token"):
            self.store.require(digest, "alpha", Permission.POST)
        with closing(sqlite3.connect(self.db_path)) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM channel_grants").fetchone(), (0,))
