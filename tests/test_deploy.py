import unittest
from pathlib import Path
from unittest.mock import patch

from scripts import manage


class DeploymentTests(unittest.TestCase):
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
