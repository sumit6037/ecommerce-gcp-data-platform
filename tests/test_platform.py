import io
import json
import os
import tempfile
import shutil
import uuid
import unittest
import urllib.error
from pathlib import Path
from datetime import datetime, timedelta
from unittest.mock import patch

from commerce.core import canonical, customer_token, digest, enforce_schema, latest, reconcile, timestamp, window
from commerce.coordination import Coordinator
from commerce.extractor import extract, request_page, retry_after
from commerce.storage import Conflict, LocalStore, committed, publish, store


class PlatformTests(unittest.TestCase):
    def test_item_repair_restores_source_totals_and_supersedes_correction(self):
        import csv
        from commerce.sources import generate_files, seed_orders, order
        with patch.dict(os.environ, {"ITEMS_DELAY_HOURS": "0"}):
            seed_orders(10, 1, "2026-12-23T00:00:00Z")
            generate_files("2026-12-23", "items", correction=True, malformed_rate=0)
            generate_files("2026-12-23", "items", malformed_rate=0, repair=True)
        landing = store("landing")
        keys = [k for k in landing.list("items/") if k.endswith(".csv")]
        self.assertEqual(len(keys), 2)
        repaired = next(k for k in keys if "repaired-v1" in k)
        from decimal import Decimal
        for row in csv.DictReader(io.StringIO(landing.get(repaired).decode())):
            original = order(int(row["order_id"].split("-")[1]), 10, 1, "2026-12-23T00:00:00Z")
            self.assertEqual(Decimal(row["quantity"]) * Decimal(row["unit_price"]), Decimal(original["order_total"]))
            self.assertGreater(timestamp(row["updated_at"]), timestamp(original["updated_at"]) + timedelta(days=1))

    def setUp(self):
        Path(".local/tests").mkdir(parents=True, exist_ok=True)
        self.test_root = Path(".local/tests").resolve() / uuid.uuid4().hex
        self.test_root.mkdir()
        self.env = patch.dict(os.environ, {"LOCAL_ROOT": str(self.test_root), "TOKEN_KEY": "test-key-012345678901234567890123456789", "API_TOKEN": "test-only"})
        self.env.start()

    def tearDown(self):
        self.env.stop()
        assert self.test_root.is_relative_to(Path(".local/tests").resolve())
        shutil.rmtree(self.test_root)

    def test_logical_window_has_exclusive_end(self):
        self.assertEqual(window("2026-12-01T23:00:00Z"), ("2026-12-01T23:00:00Z", "2026-12-02T00:00:00Z"))

    def test_offset_window_normalized_to_utc(self):
        self.assertEqual(window("2026-12-01T05:30:00+05:30")[0], "2026-12-01T00:00:00Z")

    def test_stable_keyed_tokens(self):
        self.assertEqual(customer_token("CUST-1", "x" * 32), customer_token("CUST-1", "x" * 32))
        self.assertNotEqual(customer_token("CUST-1", "x" * 32), customer_token("CUST-1", "y" * 32))

    def test_timestamp_ties_deterministic(self):
        rows = [{"id": "1", "updated_at": "2026-12-01", "value": v} for v in (1, 2)]
        self.assertEqual(latest(rows, ("id",)), latest(rows[::-1], ("id",)))

    def test_old_update_cannot_replace_new(self):
        rows = [{"id": "1", "updated_at": d} for d in ("2026-12-02", "2026-12-01")]
        self.assertEqual(latest(rows, ("id",))[0]["updated_at"], "2026-12-02")

    def test_additive_and_breaking_contract(self):
        contract = {"required_columns": ["unit_price"], "allow_additive": True}
        enforce_schema("items", ["unit_price", "extra"], contract)
        with self.assertRaisesRegex(ValueError, "source=items missing_columns=unit_price"):
            enforce_schema("items", ["price"], contract)

    def test_success_requires_all_checksums(self):
        storage = store("raw")
        storage.put("x/data", b"hello")
        with self.assertRaises(ValueError):
            publish(storage, "x", [{"key": "x/data", "sha256": "incorrect"}], {})
        self.assertIsNone(committed(storage, "x"))

    def test_commit_is_create_only(self):
        storage = store("raw")
        storage.put("x/data", b"hello")
        publish(storage, "x", [{"key": "x/data", "sha256": digest(b"hello")}], {})
        with self.assertRaises(Conflict):
            publish(storage, "x", [{"key": "x/data", "sha256": digest(b"hello")}], {})

    def test_corruption_after_commit_detected(self):
        storage = store("raw")
        storage.put("x/data", b"hello")
        publish(storage, "x", [{"key": "x/data", "sha256": digest(b"hello")}], {})
        storage.put("x/data", b"changed")
        with self.assertRaises(ValueError):
            committed(storage, "x")

    def test_storage_path_traversal_rejected(self):
        with self.assertRaises(ValueError):
            store("raw").put("../../escape", b"bad")

    def test_rate_limit_shared_between_instances(self):
        one, two = Coordinator(), Coordinator()
        self.assertTrue(all(one.permit("token", 5, now=100) for _ in range(3)))
        self.assertTrue(all(two.permit("token", 5, now=100) for _ in range(2)))
        self.assertFalse(one.permit("token", 5, now=100))
        self.assertTrue(two.permit("token", 5, now=101))

    def test_lease_owner_cannot_be_stolen_or_released(self):
        one, two = Coordinator(), Coordinator()
        self.assertTrue(one.claim("run", "a", 60, now=100))
        self.assertFalse(two.claim("run", "b", 60, now=110))
        two.release("run", "b")
        self.assertFalse(two.claim("run", "b", 60, now=120))
        self.assertTrue(two.claim("run", "b", 60, now=161))

    def test_kill_page_50_of_75_then_rerun(self):
        def fetch(url):
            from urllib.parse import parse_qs, urlsplit
            query = parse_qs(urlsplit(url).query)
            page = int(query.get("page_token", ["0"])[0])
            return {"data": [{"order_id": str(page)}], "next_page_token": str(page + 1) if page < 74 else None}
        with self.assertRaisesRegex(RuntimeError, "page 50"):
            extract("2026-12-01T00:00:00Z", fetch=fetch, kill_after=50)
        self.assertFalse(any(k.endswith("/_SUCCESS") for k in store("raw").list()))
        result = extract("2026-12-01T00:00:00Z", fetch=fetch)
        self.assertEqual(result["pages"], 75)
        records = [json.loads(store("raw").get(obj["key"]))["data"][0]["order_id"] for obj in result["objects"]]
        self.assertEqual(records, list(map(str, range(75))))
        self.assertEqual(result, extract("2026-12-01T00:00:00Z", fetch=lambda url: self.fail("rerun fetched committed run")))

    def test_pagination_loop_rejected(self):
        with self.assertRaisesRegex(ValueError, "pagination loop"):
            extract("2026-12-01", fetch=lambda url: {"data": [], "next_page_token": "same"})

    def test_401_is_not_retried(self):
        class Limiter:
            def permit(self, *args, **kwargs):
                return True
        calls = []
        def opener(*args, **kwargs):
            calls.append(1)
            raise urllib.error.HTTPError("https://example.invalid", 401, "unauthorized", {}, None)
        with self.assertRaises(urllib.error.HTTPError):
            request_page("https://example.invalid", "token", Limiter(), opener=opener)
        self.assertEqual(len(calls), 1)

    def test_retry_after_honored_and_retries_bounded(self):
        class Limiter:
            def permit(self, *args, **kwargs):
                return True
        sleeps, calls = [], []
        def opener(*args, **kwargs):
            calls.append(1)
            raise urllib.error.HTTPError("https://example.invalid", 429, "limit", {"Retry-After": "12"}, None)
        with self.assertRaisesRegex(RuntimeError, "budget exhausted"):
            request_page("https://example.invalid", "token", Limiter(), attempts=3, sleep=sleeps.append, opener=opener)
        self.assertEqual(len(calls), 3)
        self.assertEqual(sleeps, [12, 12])

    def test_retry_after_http_date(self):
        self.assertEqual(retry_after("Tue, 01 Dec 2026 00:00:12 GMT", timestamp("2026-12-01")), 12)

    def test_reconciliation_missing_and_mismatch(self):
        order = {"created_at": "2026-12-01T00:00:00Z", "order_total": "10"}
        now = timestamp("2026-12-02")
        self.assertEqual(reconcile(order, [], now)["reconciliation_status"], "items_pending")
        item = {"quantity": "2", "unit_price": "6", "updated_at": "2026-12-01"}
        self.assertEqual(reconcile(order, [item], now)["reconciliation_status"], "mismatch")
        self.assertEqual(reconcile(None, [item], now)["reconciliation_status"], "order_pending")

    def test_local_end_to_end_and_replay(self):
        from commerce.local import demo, process
        result = demo()
        self.assertEqual(result["orders"], 1000)
        self.assertEqual(result, process("2026-12-02"))
        pointer = json.loads(store("processed").get("current.json"))
        records = json.loads(store("processed").get(pointer["path"]))
        self.assertTrue(all("customer_id" not in r for r in records))
        self.assertTrue(all("@" not in canonical(r).decode() for r in records))

    def test_deletion_evidence_and_no_resurrection_on_replay(self):
        from commerce.local import demo, process
        from commerce.privacy import delete_customer
        demo()
        evidence = delete_customer("CUST-1")
        self.assertIn("completed_at", evidence)
        process("2026-12-02")
        token = customer_token("CUST-1", os.environ["TOKEN_KEY"])
        pointer = json.loads(store("processed").get("current.json"))
        self.assertNotIn(token, store("processed").get(pointer["path"]).decode())
        self.assertFalse(store("vault").exists(f"customers/{token}.json"))

    def test_source_regeneration_observes_deletion_tombstone(self):
        from commerce.local import demo, read_source
        from commerce.privacy import delete_customer
        from commerce.sources import generate_files
        from commerce.ingestion import ingest_files
        demo()
        delete_customer("CUST-1")
        generate_files("2026-12-03", "customers", malformed_rate=0)
        ingest_files("2026-12-03", "customers")
        self.assertTrue(all(r["customer_id"] != "CUST-1" for r in read_source("customers")))

    def test_late_file_is_invisible_until_due_and_checksum_verified(self):
        from commerce.sources import generate_files, release_pending, seed_orders
        with patch.dict(os.environ, {"CUSTOMER_COUNT": "200", "PRODUCT_COUNT": "50", "ITEMS_DELAY_HOURS": "5"}):
            seed_orders(10, 1, "2030-01-01T00:00:00Z")
            generate_files("2030-01-01", "items", malformed_rate=0)
            landing = store("landing")
            self.assertFalse(any(k.endswith("/_SUCCESS") for k in landing.list("items/")))
            self.assertEqual(release_pending("2030-01-02T06:59:59Z"), [])
            self.assertEqual(len(release_pending("2030-01-02T07:00:00Z")), 1)
            self.assertTrue(any(k.endswith("/_SUCCESS") for k in landing.list("items/")))

    def test_api_snapshot_freezes_pagination(self):
        from commerce.api import snapshot
        from commerce.sources import write_batch
        source = store("source")
        rows = [{"order_id": str(n), "updated_at": "2026-12-01T00:10:00Z"} for n in range(3)]
        write_batch(source, "orders/hour=2026-12-01T00/original", rows, "orders")
        identity, manifest = snapshot("2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z", 2, "same-run")
        write_batch(source, "orders/hour=2026-12-01T00/late", [{"order_id": "4", "updated_at": "2026-12-01T00:20:00Z"}], "orders")
        self.assertEqual((identity, manifest), snapshot("2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z", 2, "same-run"))
        self.assertEqual(sum(o["rows"] for o in manifest["objects"]), 3)

    def test_signed_page_token_rejects_tampering(self):
        from commerce.api import signed, unsigned
        token = signed({"page": 1, "snapshot": "test"})
        self.assertEqual(unsigned(token)["page"], 1)
        with self.assertRaises(ValueError):
            unsigned(token.rsplit(".", 1)[0] + "." + "0" * 64)

    def test_high_bad_fraction_does_not_replace_committed_output(self):
        from commerce.local import demo, process
        from commerce.sources import write_batch
        from commerce.ingestion import ingest_files
        demo()
        previous = store("processed").get("current.json")
        records = [{"order_id": "ORD-1", "item_id": str(n), "product_id": "P1", "quantity": "bad" if n < 5 else "1",
                    "unit_price": "1", "updated_at": "2026-12-02T00:00:00Z"} for n in range(100)]
        write_batch(store("landing"), "items/date=2026-12-02/high-error", records, "items", {"date": "2026-12-02"}, "csv")
        ingest_files("2026-12-02", "items")
        with self.assertRaisesRegex(ValueError, "DQ_GATE_FAILED"):
            process("2026-12-02", threshold=.01)
        self.assertEqual(store("processed").get("current.json"), previous)


if __name__ == "__main__":
    unittest.main()
