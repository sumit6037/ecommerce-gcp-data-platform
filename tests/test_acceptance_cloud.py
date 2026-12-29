import unittest
from types import SimpleNamespace
from unittest.mock import patch

from commerce.acceptance import Blocked
from commerce.acceptance_cloud import finish, persona_checks, process, require_quiet_sources


class AcceptanceCloudAdapterTests(unittest.TestCase):
    def suite(self):
        return SimpleNamespace(project="assessment-test", region="us-central1", day="2026-12-27", options={})

    def test_submission_is_async_and_stays_within_twelve_cpus(self):
        with patch("commerce.acceptance_cloud.subprocess.run") as execute:
            process(self.suite(), "scn-test-01", stop_airflow=True)
        calls = [c.args[0] for c in execute.call_args_list]
        self.assertEqual(calls[0][:4], ["gcloud", "compute", "instances", "stop"])
        self.assertIn("--async", calls[1])
        properties = next(a for a in calls[1] if a.startswith("--properties="))
        self.assertIn("spark.dynamicAllocation.enabled=false", properties)
        self.assertNotIn("spark.pyspark.python=", properties)

    def test_active_batch_cannot_restart_vm_or_publish(self):
        with patch("commerce.acceptance_cloud.command_json", return_value={"state": "RUNNING"}), \
             patch("commerce.acceptance_cloud.subprocess.run") as execute:
            with self.assertRaises(Blocked):
                finish(self.suite(), "scn-test-01", restart_airflow=True)
        execute.assert_not_called()

    def test_failed_batch_restarts_airflow_without_publication(self):
        with patch("commerce.acceptance_cloud.command_json", return_value={"state": "FAILED"}), \
             patch("commerce.acceptance_cloud.subprocess.run") as execute:
            self.assertEqual(finish(self.suite(), "scn-test-01", restart_airflow=True), "FAILED")
        self.assertEqual(execute.call_count, 1)
        self.assertEqual(execute.call_args.args[0][:4], ["gcloud", "compute", "instances", "start"])

    def test_successful_batch_publishes_exact_completed_run(self):
        with patch("commerce.acceptance_cloud.command_json", return_value={"state": "SUCCEEDED"}), \
             patch("commerce.acceptance_cloud.subprocess.run") as execute:
            finish(self.suite(), "scn-test-01")
        self.assertIn("--args=publish,--run-id,scn-test-01,--date,2026-12-27", execute.call_args.args[0])

    def test_same_persona_is_blocked_before_credentials_are_used(self):
        suite = self.suite()
        suite.options = {"analyst_sa": "same@example.com", "support_sa": "same@example.com"}
        with self.assertRaises(Blocked):
            persona_checks(suite)

    def test_deletion_is_blocked_while_source_scheduler_is_enabled(self):
        with patch("commerce.acceptance_cloud.command_json", return_value=[{"name": "projects/p/locations/r/jobs/commerce-items", "state": "ENABLED"}]):
            with self.assertRaises(Blocked):
                require_quiet_sources(self.suite())

    def test_deletion_is_blocked_while_manual_spark_batch_is_running(self):
        responses = [[{"name": "projects/p/locations/r/jobs/commerce-items", "state": "PAUSED"}],
                     {"enabled": 0, "active": 0}, [{"state": "RUNNING"}]]
        with patch("commerce.acceptance_cloud.command_json", side_effect=responses):
            with self.assertRaisesRegex(Blocked, "active Spark"):
                require_quiet_sources(self.suite())

    def test_invalid_batch_cannot_be_used_as_publisher_arguments(self):
        with patch("commerce.acceptance_cloud.subprocess.run") as execute:
            with self.assertRaises(ValueError):
                process(self.suite(), "bad,--date,2020-01-01")
        execute.assert_not_called()
