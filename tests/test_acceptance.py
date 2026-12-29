import json
import logging
import os
import tempfile
import shutil
import uuid
import unittest
from datetime import timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit
from types import SimpleNamespace

from commerce.acceptance import Blocked, CASES, Suite, chaos, check, content_summary, outcome, restore_chaos
from commerce.core import RUN_CONTEXT, JsonFormatter, canonical, digest, timestamp, window, run_key
from commerce.coordination import Coordinator
from commerce.extractor import extract
from commerce.storage import store


class AcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.directory = Path(".local/tests").resolve() / uuid.uuid4().hex
        self.directory.mkdir(parents=True)
        self.env = patch.dict(os.environ, {"LOCAL_ROOT": str(self.directory), "TOKEN_KEY": "test-key-012345678901234567890123456789", "API_TOKEN": "test-api"})
        self.env.start()
        self.suite = Suite("assessment-test", "unittest", "2026-12-01")
        # Keep test checkpoints away from the real evidence tree.
        self.suite.root = self.directory / "public"
        self.suite.private = self.directory / "private"
        self.suite.root.mkdir()
        self.suite.private.mkdir()

    def tearDown(self):
        self.env.stop()
        assert self.directory.is_relative_to(Path(".local/tests").resolve())
        shutil.rmtree(self.directory)

    def test_twelve_scenarios_and_explicit_checkpoints(self):
        self.assertEqual(set(CASES), set(range(1, 13)))
        self.assertEqual(CASES[4][1], ("prepare", "refund", "verify"))
        self.assertIn("inferred", CASES[6][1])
        self.assertIn("accepted", CASES[8][1])

    def test_no_checks_cannot_pass(self):
        self.assertEqual(outcome([]), "INCOMPLETE")
        self.assertEqual(outcome([check("n", 1, 2)]), "FAILED")
        self.assertEqual(outcome([check("n", 1, 1)]), "PASSED")

    def test_saved_decimal_observations_compare_without_type_artifacts(self):
        self.assertTrue(check("fingerprint", [{"n": Decimal("123")}], [{"n": "123"}])["passed"])
        self.assertTrue(check("money", Decimal("100.0000"), Decimal("100"))["passed"])

    def test_namespace_cannot_escape_evidence_directory(self):
        for session in ("../escape", "bad/name", "UPPER", "x" * 26):
            with self.assertRaises(ValueError):
                Suite("assessment-test", session, "2026-12-01")

    def test_checkpoint_cannot_be_reused_for_another_day(self):
        self.suite.save_state(6, {})
        self.suite.day += timedelta(days=1)
        with self.assertRaises(Blocked):
            self.suite.state(6)

    def test_resolve_requires_successful_inferred_checkpoint(self):
        self.suite.save_state(6, {})
        with patch.object(self.suite, "dimensions") as dimensions:
            with self.assertRaises(Blocked):
                self.suite.case6("resolve")
        dimensions.assert_not_called()

    def test_high_malformed_phase_cannot_mutate_before_low_rate_passes(self):
        self.suite.save_state(8, {})
        with patch.object(self.suite, "batch") as batch:
            with self.assertRaises(Blocked):
                self.suite.case8("reject")
        batch.assert_not_called()

    def test_shortened_chaos_run_is_blocked(self):
        self.suite.options["duration"] = 10
        with self.assertRaises(Blocked):
            self.suite.case2("run")

    def test_chaos_settings_restored_when_test_raises(self):
        source = store("source")
        original = canonical({"rate_429": .1})
        source.put("control/chaos.json", original)
        with self.assertRaises(RuntimeError):
            with chaos({"rate_429": .3}):
                raise RuntimeError("test stopped")
        self.assertEqual(source.get("control/chaos.json"), original)

    def test_interrupted_chaos_can_be_restored_from_private_checkpoint(self):
        source = store("source")
        original = canonical({"rate_429": .1})
        source.put("control/chaos.json", canonical({"rate_429": .3}))
        coordinator = Coordinator()
        self.assertTrue(coordinator.claim("acceptance-chaos", "old-owner", 7200))
        backup = self.suite.private / "chaos-backup.json"
        backup.write_text(json.dumps({"present": True, "payload_hex": original.hex(), "owner": "old-owner"}))
        restore_chaos(backup)
        self.assertEqual(source.get("control/chaos.json"), original)
        self.assertFalse(backup.exists())
        self.assertTrue(coordinator.claim("acceptance-chaos", "new-owner", 7200))

    def test_parallel_extractor_logs_keep_independent_run_contexts(self):
        from concurrent.futures import ThreadPoolExecutor
        original = RUN_CONTEXT.get()
        def render(identity):
            token = RUN_CONTEXT.set(identity)
            try:
                record = logging.LogRecord("test", logging.INFO, "", 0, "event", (), None)
                return json.loads(JsonFormatter().format(record))["run_id"]
            finally:
                RUN_CONTEXT.reset(token)
        with ThreadPoolExecutor(max_workers=4) as workers:
            self.assertEqual(list(workers.map(render, ["r1", "r2", "r3", "r4"])), ["r1", "r2", "r3", "r4"])
        self.assertEqual(RUN_CONTEXT.get(), original)

    def test_report_cannot_leak_provider_exception_text(self):
        with patch.object(self.suite, "case1", side_effect=RuntimeError("Bearer PRIVATE-CONTACT")):
            report, path = self.suite.run(1, "run")
        self.assertEqual(report["status"], "ERROR")
        self.assertEqual(report["kind"], "local-acceptance-test")
        self.assertNotIn("PRIVATE-CONTACT", path.read_text())
        self.assertEqual(report["observations"]["exception_type"], "RuntimeError")
        self.assertIn("PRIVATE-CONTACT", Path(report["observations"]["private_diagnostics"]).read_text())

    def test_doctor_retains_details_privately_without_starting_a_scenario(self):
        from commerce.acceptance_diagnostics import diagnose
        def unavailable():
            raise RuntimeError("nested provider cause: PRIVATE-CONTACT")
        report = diagnose(self.suite, {"adc": lambda: {"credential_module": "test"}, "firestore": unavailable})
        self.assertEqual(report["checks"][1]["status"], "ERROR")
        self.assertNotIn("PRIVATE-CONTACT", json.dumps(report))
        self.assertIn("PRIVATE-CONTACT", Path(report["checks"][1]["private_diagnostics"]).read_text())

    def test_doctor_does_not_probe_resources_after_adc_failure(self):
        from commerce.acceptance_diagnostics import diagnose
        def unavailable():
            raise RuntimeError("ADC unavailable")
        with patch.object(self.suite, "case1") as scenario:
            report = diagnose(self.suite, {"adc": unavailable, "gcs": lambda: self.fail("resource should not be probed")})
        self.assertEqual(report["checks"][1]["status"], "SKIPPED")
        scenario.assert_not_called()

    def test_blocked_report_is_not_a_cloud_pass(self):
        report, _ = self.suite.run(6, "resolve")
        self.assertEqual(report["status"], "BLOCKED")

    def test_failed_cloud_deletion_evidence_insert_cannot_be_silently_successful(self):
        from commerce.privacy import delete_customer
        warehouse = SimpleNamespace(local=False, project="assessment-test", execute=lambda *a, **k: [],
            bq=SimpleNamespace(list_tables=lambda *a: [], insert_rows_json=lambda *a, **k: [{"errors": ["injected"]}]))
        with patch("commerce.privacy.Warehouse", return_value=warehouse):
            with self.assertRaisesRegex(RuntimeError, "evidence write failed"):
                delete_customer("CUST-900000000012")

    def test_fixture_retirement_requires_verified_rejection(self):
        self.suite.save_state(9, {"rejected_prefix": "items/date=2026-12-01/scenario-unittest-breaking"})
        with self.assertRaises(Blocked):
            self.suite.retire(9)

    def test_retirement_preserves_evidence_and_prevents_rediscovery(self):
        prefix = "items/date=2026-12-01/scenario-unittest-breaking"
        for layer in ("raw", "landing"):
            store(layer).put(prefix + "/manifest.json", b"{}")
            store(layer).put(prefix + "/_SUCCESS", b"{}")
        self.suite.save_state(9, {"rejected_prefix": prefix, "rejection_verified": True})
        self.suite.retire(9)
        for layer in ("raw", "landing"):
            self.assertFalse(store(layer).exists(prefix + "/_SUCCESS"))
            self.assertTrue(store(layer).exists("scenario-archive/unittest/9/_SUCCESS"))

    def test_content_comparison_ignores_pagination_cursors_and_deduplicates(self):
        row = {"order_id": "o1", "updated_at": "2026-12-01T01:00:00Z"}
        store("raw").put("a.json", canonical({"data": [row, row], "next_page_token": "a"}))
        store("raw").put("b.json", canonical({"data": [row], "next_page_token": "b"}))
        a = content_summary({"objects": [{"key": "a.json", "sha256": digest(store("raw").get("a.json"))}], "pages": 1})
        b = content_summary({"objects": [{"key": "b.json", "sha256": digest(store("raw").get("b.json"))}], "pages": 1})
        self.assertEqual(a, b)
        self.assertEqual(a["distinct_orders"], 1)

    def test_raw_page_verification_cannot_skip_a_checksum_failure(self):
        store("raw").put("bad.json", canonical({"data": []}))
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            content_summary({"objects": [{"key": "bad.json", "sha256": "incorrect"}], "pages": 1})

    def test_verified_summary_is_resumable_without_persisting_raw_rows(self):
        from commerce.acceptance_cloud import summarize_extraction
        body = canonical({"data": [{"order_id": "o1", "customer_id": "CUST-PRIVATE", "updated_at": "2026-12-01T01:00:00Z"}]})
        manifest = {"objects": [{"key": "page.json", "sha256": digest(body)}], "pages": 1}
        self.suite.options["download_transport"] = "gcloud"
        with patch("commerce.acceptance_cloud.subprocess.run", return_value=SimpleNamespace(stdout=body)) as download:
            first = summarize_extraction(self.suite, manifest, "recovered")
            second = summarize_extraction(self.suite, manifest, "recovered")
        self.assertEqual(first, second)
        self.assertEqual(download.call_count, 1)
        self.assertNotIn("CUST-PRIVATE", (self.suite.private / "scenario-01.json").read_text())

    def test_cloud_extraction_reuses_a_committed_run_without_executing_job(self):
        from commerce.acceptance_cloud import cloud_extraction
        manifest = {"objects": [], "pages": 75}
        with patch("commerce.storage.committed", return_value=manifest) as commit, \
             patch("commerce.acceptance_cloud.subprocess.run") as execute:
            result = cloud_extraction(self.suite, "2026-12-01T00:00:00Z", "revision")
        self.assertEqual(result, manifest)
        self.assertFalse(commit.call_args.kwargs["verify_objects"])
        execute.assert_not_called()

    def test_resume_cannot_invent_missing_crash_evidence(self):
        from commerce.acceptance_cloud import resume_extraction_evidence
        with patch("commerce.acceptance_cloud.command_json", return_value=[]):
            with self.assertRaisesRegex(Blocked, "No saved partial checkpoint"):
                resume_extraction_evidence(self.suite, "2026-12-01T00:00:00Z", "revision")

    def test_resume_rejects_marker_created_before_the_failure(self):
        from commerce.acceptance_cloud import resume_extraction_evidence
        blob = SimpleNamespace(reload=lambda **kwargs: None, time_created=timestamp("2026-12-29T12:00:00Z"))
        raw = SimpleNamespace(bucket=SimpleNamespace(blob=lambda key: blob))
        with patch("commerce.acceptance_cloud.command_json", return_value=[{"timestamp": "2026-12-29T12:01:00Z"}]), \
             patch("commerce.acceptance_cloud.store", return_value=raw):
            with self.assertRaisesRegex(Blocked, "Cannot prove"):
                resume_extraction_evidence(self.suite, "2026-12-01T00:00:00Z", "revision")

    def test_resume_uses_real_failure_timestamp_and_later_marker(self):
        from commerce.acceptance_cloud import resume_extraction_evidence
        blob = SimpleNamespace(reload=lambda **kwargs: None, time_created=timestamp("2026-12-29T12:02:00Z"))
        raw = SimpleNamespace(bucket=SimpleNamespace(blob=lambda key: blob))
        summary = {"distinct_orders": 16667, "sha256": "same-content", "pages": 75}
        with patch("commerce.acceptance_cloud.command_json", return_value=[{"timestamp": "2026-12-29T12:01:00Z"}]), \
             patch("commerce.acceptance_cloud.store", return_value=raw), \
             patch("commerce.acceptance_cloud.cloud_extraction", return_value={}), \
             patch("commerce.acceptance_cloud.summarize_extraction", return_value=summary):
            checks, observations = resume_extraction_evidence(self.suite, "2026-12-01T00:00:00Z", "revision")
        self.assertEqual(outcome(checks), "PASSED")
        self.assertIn("page-50 failure log", observations["partial_evidence"]["provenance"])

    def test_crash_recovery_exercises_75_real_extractor_pages(self):
        rows = [{"order_id": f"ORD-{n:06}", "updated_at": "2026-12-01T01:00:00Z"} for n in range(16667)]
        def fetch(url):
            query = parse_qs(urlsplit(url).query)
            size = int(query["page_size"][0])
            page = int(query.get("page_token", ["0"])[0])
            data = rows[page * size:(page + 1) * size]
            if page:
                data = [rows[page * size - 1], *data]
            return {"data": data, "next_page_token": str(page + 1) if (page + 1) * size < len(rows) else None}
        def extractor(*args, **kwargs):
            return extract(*args, **kwargs, fetch=fetch)
        with patch("commerce.acceptance.extract", side_effect=extractor):
            checks, observations = self.suite.case1("run")
        self.assertEqual(outcome(checks), "PASSED")
        self.assertEqual(observations["recovered"]["pages"], 75)
        self.assertEqual(observations["recovered"]["distinct_orders"], 16667)


if __name__ == "__main__":
    unittest.main()
