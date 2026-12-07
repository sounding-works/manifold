#!/usr/bin/env python3
"""1.1GB uncompressed JSONL seed is large enough to force runtime wire splits."""

from __future__ import annotations

import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPTS_DIR = Path(__file__).resolve().parent
MODULE_PATH = SCRIPTS_DIR / "seed_large_object_r2.py"
SPEC = importlib.util.spec_from_file_location("seed_large_object_r2", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
seed = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = seed
SPEC.loader.exec_module(seed)

WIRE_CAP = 256 * 1024 * 1024
BATCH_CAP = 192 * 1024 * 1024


class SeedLargeObjectR2Tests(unittest.TestCase):
    def test_object_is_over_the_runtime_wire_cap(self) -> None:
        self.assertEqual(seed.BUCKET, "manifold-e2e-sample-data")
        self.assertEqual(seed.OBJECT_KEY, "large-object/events.jsonl")
        self.assertEqual(seed.ROW_COUNT, 10_000)
        self.assertEqual(seed.TARGET_BYTES, 1_100_000_000)
        self.assertGreater(seed.TARGET_BYTES, WIRE_CAP)
        self.assertGreater(seed.TARGET_BYTES, BATCH_CAP * 5)
        self.assertNotIn("mfd-e2e", seed.BUCKET)

    def test_pad_len_meets_target(self) -> None:
        pad = seed.pad_len_for(seed.ROW_COUNT, seed.TARGET_BYTES)
        sample = seed.line_for_index(seed.ROW_COUNT, pad)
        self.assertGreaterEqual(len(sample.encode("utf-8")) * seed.ROW_COUNT, seed.TARGET_BYTES)
        parsed = json.loads(sample)
        self.assertEqual(parsed["id"], seed.ROW_COUNT)
        self.assertEqual(parsed["event_type"], "large_object")
        self.assertEqual(len(parsed["pad"]), pad)

    def test_write_jsonl_round_trips_small_object(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.jsonl"
            written = seed.write_jsonl(path, 4, 2_000)
            lines = path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 4)
            self.assertGreaterEqual(written, 2_000)
            self.assertEqual(json.loads(lines[0])["id"], 1)
            self.assertEqual(json.loads(lines[-1])["id"], 4)

    def test_write_jsonl_meets_target_when_ids_have_different_widths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.jsonl"
            written = seed.write_jsonl(path, 100, 50_000)
            self.assertGreaterEqual(written, 50_000)
            lines = path.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(lines), 100)
            self.assertEqual(json.loads(lines[0])["id"], 1)
            self.assertEqual(json.loads(lines[-1])["id"], 100)

    def test_seed_does_not_shell_out_to_aws_cli(self) -> None:
        source = MODULE_PATH.read_text(encoding="utf-8")
        self.assertNotIn('"aws"', source)
        self.assertNotIn("'aws'", source)
        self.assertIn("boto3.client", source)


if __name__ == "__main__":
    unittest.main()
