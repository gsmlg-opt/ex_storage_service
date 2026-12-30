"""The Mirror acceptance profile must exercise the requested runtime on both peers."""

import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import run_mirror_acceptance as mirror


class MirrorAcceptanceTest(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.root = Path(root.name)

    def test_default_is_isolated_and_non_map_catalogs_require_checkpoints(self):
        with patch.dict(os.environ, ESS_MIRROR_CATALOG_BACKEND="disk",
                        ESS_MIRROR_CHECKPOINT_ENABLED="true"):
            pair = mirror.MirrorPair(self.root, 3)
            self.assertNotIn("ESS_MIRROR_CATALOG_BACKEND", pair.env)
            self.assertNotIn("ESS_MIRROR_CHECKPOINT_ENABLED", pair.env)
        for backend in ("ordered", "disk"):
            with self.subTest(backend=backend), self.assertRaisesRegex(AssertionError, "checkpoints"):
                mirror.MirrorPair(self.root, 3, catalog_backend=backend)

    def test_catalog_selection_survives_restart_and_is_verified_on_both_nodes(self):
        pair = mirror.MirrorPair(self.root, 3, checkpoints=True, catalog_backend="disk")
        pair.event = Mock()
        with patch.object(mirror.subprocess, "Popen") as launch:
            launch.return_value.poll.return_value = 0
            for bootstrap in (True, False):
                for node in mirror.NODE_IDS:
                    pair.start(node, bootstrap=bootstrap)
                    env = launch.call_args.kwargs["env"]
                    self.assertEqual(env["ESS_CLUSTER_BOOTSTRAP"], str(bootstrap).lower())
                    self.assertEqual(env["ESS_CONCORD_COMMAND_VERSION"], "1")
                    self.assertEqual(env["ESS_MIRROR_CHECKPOINT_ENABLED"], "true")
                    self.assertEqual(env["ESS_MIRROR_CATALOG_BACKEND"], "disk")
                    self.assertEqual(env["ESS_SCRUB_ENABLED"], "true")
                    pair.stop(node)
        pair.wait_state = Mock()
        pair.catalog = Mock(side_effect=[{"backend": "disk"}, {"backend": "maps"}])
        with self.assertRaisesRegex(AssertionError, "b has the wrong catalog"):
            pair.wait_mirrored()

    def test_memory_receipts_reject_wrong_limits_and_oom(self):
        group = self.root
        (group / "memory.max").write_text("805306368")
        (group / "memory.swap.max").write_text("0")
        (group / "memory.peak").write_text("1024")
        (group / "memory.events").write_text("oom 1\noom_kill 1\n")
        pair = mirror.MirrorPair(self.root, 3)
        pair.event = Mock()
        pair.groups["a"] = group
        (group / "cgroup.procs").write_text("")
        with patch.object(Path, "rmdir"), self.assertRaisesRegex(AssertionError, "OOM"):
            pair.close()
        pair.event.assert_called_once_with("memory", node="a", memory_max=805306368,
                                           swap_max=0, peak=1024, oom=1, oom_kill=1)
        for file, value in (("memory.max", "max"), ("memory.swap.max", "1")):
            original = (group / file).read_text()
            (group / file).write_text(value)
            with self.subTest(file=file), self.assertRaisesRegex(AssertionError, "768 MiB"):
                mirror.memory_limits(group)
            (group / file).write_text(original)
