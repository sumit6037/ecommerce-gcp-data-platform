import unittest
import subprocess
from pathlib import Path
from unittest.mock import patch

from scripts import manage


class DeploymentTests(unittest.TestCase):
    def test_extraction_only_backfill_does_not_unpause_or_queue_processing(self):
        with patch("sys.argv", ["manage.py", "backfill", "--start", "2026-10-29", "--end", "2026-12-26", "--extract-only"]), \
             patch.object(manage, "airflow_command") as execute, patch("builtins.print"):
            manage.main()
        self.assertEqual(execute.call_count, 1)
        self.assertEqual(execute.call_args.args[0], "dags backfill commerce_orders --start-date 2026-10-29 --end-date 2026-12-26T23:00:00 --rerun-failed-tasks")

    def test_backfill_extracts_inclusive_day_before_unpausing_and_processing(self):
        with patch("sys.argv", ["manage.py", "backfill", "--start", "2026-12-27", "--end", "2026-12-27"]), \
             patch.object(manage, "airflow_command") as execute, patch("builtins.print"):
            manage.main()
        commands = [call.args[0] for call in execute.call_args_list]
        self.assertEqual(commands[0], "dags backfill commerce_orders --start-date 2026-12-27 --end-date 2026-12-27T23:00:00 --rerun-failed-tasks")
        self.assertEqual(commands[1], "dags unpause commerce_process")
        self.assertTrue(commands[2].startswith("dags trigger commerce_process --conf "))
        self.assertIn('"backfill_start": "2026-12-27"', commands[2])

    def test_failed_extraction_does_not_trigger_processing(self):
        with patch("sys.argv", ["manage.py", "backfill", "--start", "2026-12-27", "--end", "2026-12-27"]), \
             patch.object(manage, "airflow_command", side_effect=subprocess.CalledProcessError(1, "airflow")) as execute:
            with self.assertRaises(subprocess.CalledProcessError):
                manage.main()
        self.assertEqual(execute.call_count, 1)

    def commands(self, apply, skip_budget):
        configuration = {"project_id": "test-commerce", "region": "us-central1", "image_tag": "v1"}
        with patch.object(manage, "settings", return_value=configuration), \
             patch.object(manage, "schemas"), \
             patch.object(manage, "package", return_value=Path(".local/package")), \
             patch("builtins.print"), \
             patch.object(manage, "run") as execute:
            manage.deploy(apply, skip_budget=skip_budget)
            return [call.args for call in execute.call_args_list]

    def test_deferred_budget_preview_does_not_apply_or_build(self):
        commands = self.commands(apply=False, skip_budget=True)
        plans = [c for c in commands if c[:3] == ("terraform", "-chdir=infra", "plan")]
        self.assertEqual(len(plans), 1)
        self.assertIn("-var=enable_budget=false", plans[0])
        self.assertFalse(any("apply" in c or "gcloud" in c for c in commands))

    def test_every_apply_keeps_budget_disabled_through_final_publication(self):
        commands = self.commands(apply=True, skip_budget=True)
        applies = [c for c in commands if c[:3] == ("terraform", "-chdir=infra", "apply")]
        self.assertEqual(len(applies), 2)
        self.assertTrue(all("-var=enable_budget=false" in c for c in applies))
        self.assertFalse(any("-target=google_billing_budget.platform" in c for c in commands))
        self.assertTrue(any(c[:3] == ("gcloud", "builds", "submit") for c in commands))

    def test_default_deployment_still_creates_budget_before_compute(self):
        commands = self.commands(apply=True, skip_budget=False)
        applies = [c for c in commands if c[:3] == ("terraform", "-chdir=infra", "apply")]
        self.assertIn("-target=google_billing_budget.platform", applies[0])
        self.assertFalse(any("-var=enable_budget=false" in c for c in commands))

    def test_cloud_shell_stub_with_zero_exit_code_stops_before_init(self):
        stub = subprocess.CompletedProcess([], 0, stdout="Follow the instructions to install terraform", stderr="")
        with patch.object(manage, "terraform_candidates", return_value=["/stub/terraform"]), \
             patch.object(manage.subprocess, "run", return_value=stub) as execute:
            with self.assertRaisesRegex(SystemExit, "scripts/install_terraform.py"):
                manage.run("terraform", "-chdir=infra", "init")
            self.assertEqual(execute.call_count, 1)
            self.assertEqual(execute.call_args.args[0], ["/stub/terraform", "version", "-json"])

    def test_real_binary_is_selected_after_a_stub(self):
        stub = subprocess.CompletedProcess([], 0, stdout="Install Terraform", stderr="")
        real = subprocess.CompletedProcess([], 0, stdout='{"terraform_version":"1.17.3"}', stderr="")
        with patch.object(manage, "terraform_candidates", return_value=["/stub", "/real"]), \
             patch.object(manage.subprocess, "run", side_effect=[stub, real]):
            self.assertEqual(manage.find_terraform(), "/real")

    def test_unsupported_old_terraform_is_rejected(self):
        old = subprocess.CompletedProcess([], 0, stdout='{"terraform_version":"1.5.7"}', stderr="")
        with patch.object(manage, "terraform_candidates", return_value=["/old"]), \
             patch.object(manage.subprocess, "run", return_value=old):
            with self.assertRaisesRegex(SystemExit, "working Terraform >=1.6"):
                manage.find_terraform()

    def test_personal_email_is_rejected_as_a_group_before_any_deployment(self):
        config = {"analyst_group": "operator@gmail.com"}
        with patch.object(manage, "settings", return_value=config), patch.object(manage, "run") as execute:
            with self.assertRaisesRegex(SystemExit, "analyst_group contains a personal Gmail"):
                manage.deploy(apply=True, skip_budget=True)
            execute.assert_not_called()

    def test_explicit_user_setup_accepts_personal_email(self):
        manage.validate_personas({"persona_identity_type": "user", "analyst_group": "operator@gmail.com",
                                  "support_group": "operator@gmail.com", "engineer_group": "operator@gmail.com"})
