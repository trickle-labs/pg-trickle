"""Unit checks for the real pgvector upgrade witness's fail-closed orchestration."""

import importlib.util
import unittest
from pathlib import Path
from unittest.mock import call, patch


path = Path(__file__).resolve().parents[1] / "tests/fixtures/pgvector_upgrade.py"
spec = importlib.util.spec_from_file_location("pgvector_upgrade", path)
upgrade = importlib.util.module_from_spec(spec)
spec.loader.exec_module(upgrade)


def notification(entered, exited):
    return (
        'Asynchronous notification "pgvector_upgrade_crossing" with payload '
        f'"{{"entered": {entered}, "exited": {exited}}}" received from server process with PID 12.'
    )


class PgvectorUpgradeTests(unittest.TestCase):
    def test_notifications_reject_missing_extra_or_wrong_counts(self):
        good = "\n".join([notification(1, 0), notification(0, 1), notification(0, 1)])
        upgrade.verify_notifications(good)
        for bad in ("", good + "\n" + notification(1, 0), good.replace('"entered": 1', '"entered": 2')):
            with self.subTest(bad=bad), self.assertRaises(AssertionError):
                upgrade.verify_notifications(bad)

    def test_real_restart_order_and_volume_cleanup(self):
        def docker(*args, **kwargs):
            if args[:2] == ("volume", "create"):
                return "volume-id"
            if args[:2] == ("image", "inspect"):
                return "image-id"
            return ""

        with patch.object(upgrade, "docker", side_effect=docker) as d, \
             patch.object(upgrade, "start", side_effect=["old", "new"]) as start, \
             patch.object(upgrade, "wait_ready"), \
             patch.object(upgrade, "identity", side_effect=[
                 ("18.7", "old-vector", "candidate", "start-1"),
                 ("18.7", "new-vector", "candidate", "start-2"),
             ]), patch.object(upgrade, "run_fixture", side_effect=[
                 "", "\n".join([notification(1, 0), notification(0, 1), notification(0, 1)]),
             ]) as run:
            upgrade.main()
        self.assertEqual(start.call_args_list, [call(upgrade.SOURCE, "volume-id"), call(upgrade.TARGET, "volume-id")])
        self.assertEqual(run.call_args_list, [
            call("old", "pgvector_upgrade_before.sql"), call("new", "pgvector_upgrade_after.sql"),
        ])
        self.assertIn(call("stop", "--time", "30", "old"), d.call_args_list)
        self.assertIn(call("rm", "old"), d.call_args_list)
        self.assertEqual(d.call_args_list[-2:], [call("rm", "-f", "new", check=False), call("volume", "rm", "volume-id", check=False)])

    def test_same_vector_binary_cannot_pass_upgrade(self):
        def docker(*args, **kwargs):
            return "volume-id" if args[:2] == ("volume", "create") else ""

        with patch.object(upgrade, "docker", side_effect=docker) as d, \
             patch.object(upgrade, "start", side_effect=["old", "new"]), \
             patch.object(upgrade, "wait_ready"), \
             patch.object(upgrade, "identity", side_effect=[
                 ("18.7", "same", "candidate", "start-1"),
                 ("18.7", "same", "candidate", "start-2"),
             ]), patch.object(upgrade, "run_fixture") as run:
            with self.assertRaises(AssertionError):
                upgrade.main()
        run.assert_called_once_with("old", "pgvector_upgrade_before.sql")
        self.assertEqual(d.call_args_list[-2:], [call("rm", "-f", "new", check=False), call("volume", "rm", "volume-id", check=False)])


if __name__ == "__main__":
    unittest.main()
