import unittest

from commerce.warehouse import staging_suffix


class PublicationIdentityTests(unittest.TestCase):
    def test_named_manual_run_has_safe_stable_staging_suffix(self):
        suffix = staging_suffix("trial-20261227-03")
        self.assertRegex(suffix, r"^[a-f0-9]{24}$")
        self.assertEqual(suffix, staging_suffix("trial-20261227-03"))
        self.assertNotEqual(staging_suffix("trial-a"), staging_suffix("trial_a"))

    def test_existing_airflow_identity_is_preserved(self):
        identity = "fe6e6462a2dbd78b8e559f68"
        self.assertEqual(staging_suffix(identity), identity)

    def test_unsafe_identities_are_rejected(self):
        for identity in ("", None, "../run", "x'; SELECT 1;--", "x`", "a" * 65, "a\nb"):
            with self.subTest(identity=identity), self.assertRaises(ValueError):
                staging_suffix(identity)
