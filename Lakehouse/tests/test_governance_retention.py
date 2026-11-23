import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch


JOBS_DIR = Path(__file__).resolve().parents[1] / "spark" / "jobs"
sys.path.insert(0, str(JOBS_DIR))

import governance


class LandingRetentionTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.landing = self.root / "landing"
        self.landing.mkdir()
        self.watermark = self.root / "bronze_watermark.json"
        self.settings = (
            patch.object(governance, "LANDING_DIR", str(self.landing)),
            patch.object(governance, "WATERMARK_FILE", str(self.watermark)),
        )
        for setting in self.settings:
            setting.start()
            self.addCleanup(setting.stop)

    def tearDown(self):
        self.temp_dir.cleanup()

    def create_old_file(self, name):
        path = self.landing / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text('{"event_id":"test"}\n', encoding="utf-8")
        old_time = time.time() - 48 * 60 * 60
        os.utime(path, (old_time, old_time))
        return path

    def test_only_checkpointed_files_are_pruned(self):
        processed = self.create_old_file("processed.ndjson")
        unprocessed = self.create_old_file("unprocessed.ndjson")
        self.watermark.write_text(
            json.dumps({str(processed): processed.stat().st_mtime}),
            encoding="utf-8",
        )

        governance.prune_landing_zone()

        self.assertFalse(processed.exists())
        self.assertTrue(unprocessed.exists())
        self.assertEqual(json.loads(self.watermark.read_text(encoding="utf-8")), {})

    def test_changed_file_is_not_pruned_using_old_checkpoint(self):
        changed = self.create_old_file("changed.ndjson")
        old_mtime = changed.stat().st_mtime - 60
        self.watermark.write_text(json.dumps({str(changed): old_mtime}), encoding="utf-8")

        governance.prune_landing_zone()

        self.assertTrue(changed.exists())

    def test_unavailable_checkpoint_disables_pruning(self):
        untracked = self.create_old_file("untracked.ndjson")

        governance.prune_landing_zone()

        self.assertTrue(untracked.exists())


if __name__ == "__main__":
    unittest.main()
