"""Shared leases and rate limiting: SQLite locally, Firestore transactions in GCP."""
from __future__ import annotations

import os
import sqlite3
import time
import uuid
from contextlib import contextmanager
from pathlib import Path


class Busy(RuntimeError):
    pass


class Coordinator:
    def __init__(self):
        self.local = os.getenv("LOCAL_ROOT")
        if self.local:
            Path(self.local).mkdir(parents=True, exist_ok=True)
            self.db_path = str(Path(self.local) / "coordination.sqlite")
            with self.connection() as db:
                db.execute("CREATE TABLE IF NOT EXISTS coordination (key TEXT PRIMARY KEY, value TEXT, expires REAL)")
        else:
            from google.cloud import firestore
            self.db = firestore.Client()

    @contextmanager
    def connection(self):
        db = sqlite3.connect(self.db_path, timeout=30)
        try:
            with db:
                yield db
        finally:
            db.close()

    def claim(self, key: str, owner: str, ttl: float, now=None):
        now = time.time() if now is None else now
        if self.local:
            with self.connection() as db:
                db.execute("BEGIN IMMEDIATE")
                row = db.execute("SELECT value, expires FROM coordination WHERE key=?", (key,)).fetchone()
                if row and row[1] > now and row[0] != owner:
                    return False
                db.execute("INSERT OR REPLACE INTO coordination VALUES(?,?,?)", (key, owner, now + ttl))
                return True
        from google.cloud import firestore
        ref = self.db.collection("coordination").document(key)

        @firestore.transactional
        def update(transaction):
            row = ref.get(transaction=transaction).to_dict()
            if row and row["expires"] > now and row["value"] != owner:
                return False
            from datetime import datetime, timezone
            transaction.set(ref, {"value": owner, "expires": now + ttl,
                                  "ttl": datetime.fromtimestamp(now + ttl + 86400, timezone.utc)})
            return True
        return update(self.db.transaction())

    def release(self, key, owner):
        if self.local:
            with self.connection() as db:
                db.execute("DELETE FROM coordination WHERE key=? AND value=?", (key, owner))
        else:
            from google.cloud import firestore
            ref = self.db.collection("coordination").document(key)

            @firestore.transactional
            def remove(transaction):
                row = ref.get(transaction=transaction).to_dict()
                if row and row["value"] == owner:
                    transaction.delete(ref)
            remove(self.db.transaction())

    @contextmanager
    def lease(self, key, ttl=7200):
        owner = uuid.uuid4().hex
        if not self.claim(key, owner, ttl):
            raise Busy(f"another run owns {key}")
        try:
            yield owner
        finally:
            self.release(key, owner)

    def permit(self, namespace, limit=5, now=None):
        """One of N fixed-window slots, shared across every instance and backfill."""
        now = time.time() if now is None else now
        tick = int(now)
        for slot in range(limit):
            if self.claim(f"rate-{namespace}-{tick}-{slot}", uuid.uuid4().hex, 3, now):
                return True
        return False
