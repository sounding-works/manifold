#!/usr/bin/env python3
from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

HARNESS_DIR = Path(__file__).resolve().parent
REPO_ROOT = HARNESS_DIR.parents[1]
sys.path.insert(0, str(HARNESS_DIR))

from analyze import (  # noqa: E402
    analyze_artifacts,
    fold_perf_script,
    parse_folded,
    rust_module_needles,
    symbols_from_diff,
)
from download import artifact_names_from_pages, download_argv  # noqa: E402


PERF_SCRIPT = """\
mfd  1001 [002]  10.001:   4000000 cycles:ppp:
\tffffffff mfd::helpers::perf::emit_hot_path (/opt/mfd)
\tffffffee mfd::sync::run (/opt/mfd)

mfd  1001 [002]  10.002:   4000000 cycles:ppp:
\tffffffff mfd::helpers::perf::emit_hot_path (/opt/mfd)
\tffffffee mfd::sync::run (/opt/mfd)

mfd  1001 [002]  10.003:   4000000 cycles:ppp:
\tffffffff core::ptr::drop_in_place (/opt/mfd)
\tffffffee mfd::sync::run (/opt/mfd)
"""

DIFF = """\
diff --git a/src/helpers/perf.rs b/src/helpers/perf.rs
index 111..222 100644
--- a/src/helpers/perf.rs
+++ b/src/helpers/perf.rs
@@ -1,4 +1,8 @@
+pub fn emit_hot_path() {
+    let _ = 1;
+}
 fn existing() {}
"""


class FoldPerfScriptTests(unittest.TestCase):
    def test_unknown_frame_keeps_dso_basename(self) -> None:
        text = """\
mfd  1 [000]  1.0:   1 cycles:ppp:
\tffffffff [unknown] (/opt/mfd)
\tffffffee mfd::sync::run (/opt/mfd)
"""
        folded = fold_perf_script(text)
        self.assertEqual(folded, {"mfd::sync::run;mfd": 1})

    def test_collapses_root_first_stacks_with_counts(self) -> None:
        folded = fold_perf_script(PERF_SCRIPT)
        self.assertEqual(
            folded,
            {
                "mfd::sync::run;mfd::helpers::perf::emit_hot_path": 2,
                "mfd::sync::run;core::ptr::drop_in_place": 1,
            },
        )


class ParseFoldedTests(unittest.TestCase):
    def test_parses_inferno_folded_lines(self) -> None:
        text = (
            "mfd::sync::run;mfd::helpers::perf::emit_hot_path 2\n"
            "mfd::sync::run;core::ptr::drop_in_place 1\n"
        )
        stacks = parse_folded(text)
        self.assertEqual(stacks["mfd::sync::run;mfd::helpers::perf::emit_hot_path"], 2)
        self.assertEqual(sum(stacks.values()), 3)


class DiffNeedlesTests(unittest.TestCase):
    def test_src_rs_maps_to_mfd_module(self) -> None:
        self.assertEqual(
            rust_module_needles("src/helpers/perf.rs"),
            ["mfd::helpers::perf"],
        )
        self.assertEqual(rust_module_needles("src/helpers/mod.rs"), ["mfd::helpers"])
        self.assertEqual(rust_module_needles("src/main.rs"), ["mfd"])
        self.assertEqual(
            rust_module_needles("crates/mfd-wal-catalog/src/apply.rs"),
            ["mfd_wal_catalog::apply"],
        )

    def test_diff_collects_changed_file_and_added_fn(self) -> None:
        files, functions = symbols_from_diff(DIFF)
        self.assertEqual(files, ["src/helpers/perf.rs"])
        self.assertIn("emit_hot_path", functions)


class BottleneckTests(unittest.TestCase):
    def test_flags_hot_leaves_in_new_code(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cell = root / "perf-ingest-a-duckdb-linux-flamegraph"
            cell.mkdir()
            (cell / "perf.folded").write_text(
                fold_perf_script(PERF_SCRIPT)
                and "\n".join(
                    f"{stack} {count}"
                    for stack, count in fold_perf_script(PERF_SCRIPT).items()
                )
                + "\n",
                encoding="utf-8",
            )
            (cell / "perf-report.json").write_text(
                json.dumps(
                    {
                        "scenario": "ingest-a-duckdb",
                        "perf_events": [{"phase": "sync", "elapsed_ms": 40}],
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            report = analyze_artifacts(root, DIFF, base="origin/main")
            self.assertEqual(report["base"], "origin/main")
            self.assertEqual(report["changed_files"], ["src/helpers/perf.rs"])
            self.assertIn("emit_hot_path", report["changed_functions"])
            hottest = report["summary"]["hottest_new_code"][0]
            self.assertIn("emit_hot_path", hottest["symbol"])
            self.assertGreaterEqual(hottest["pct"], 60.0)
            self.assertEqual(len(report["profiles"]), 1)
            self.assertTrue(report["profiles"][0]["hot_leaves"][0]["in_new_code"])
            self.assertEqual(report["reports"][0]["scenario"], "ingest-a-duckdb")

    def test_short_fn_names_do_not_flag_libc_leaves(self) -> None:
        from analyze import rank_leaves

        leaves = rank_leaves(
            {"libc;write": 10},
            ["README.md"],
            ["write", "new", "get"],
        )
        self.assertFalse(leaves[0]["in_new_code"])

    def test_overall_hot_without_matching_diff_is_not_new_code(self) -> None:
        empty_diff = "diff --git a/README.md b/README.md\n"
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cell = root / "cell"
            cell.mkdir()
            (cell / "perf.folded").write_text(
                "mfd::sync::run;core::ptr::drop_in_place 9\n",
                encoding="utf-8",
            )
            report = analyze_artifacts(root, empty_diff, base="HEAD")
            self.assertEqual(report["summary"]["hottest_new_code"], [])
            self.assertFalse(report["profiles"][0]["hot_leaves"][0]["in_new_code"])

    def test_missing_folded_lists_what_was_downloaded(self) -> None:
        from analyze import missing_folded_message

        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            cell = root / "perf-copy-b-json-json-linux"
            cell.mkdir()
            (cell / "perf-report.json").write_text("{}\n", encoding="utf-8")
            message = missing_folded_message(root)
        self.assertIn("no perf.folded", message)
        self.assertIn("perf-copy-b-json-json-linux/perf-report.json", message)


class DownloadArgvTests(unittest.TestCase):
    def test_paginated_artifact_json_is_one_name_list(self) -> None:
        pages = (
            json.dumps({"artifacts": [{"name": "regression-a"}, {"name": ""}]})
            + json.dumps({"artifacts": [{"name": "heaptrack-b"}]})
        )
        self.assertEqual(
            artifact_names_from_pages(pages),
            ["regression-a", "heaptrack-b"],
        )

    def test_downloads_named_perf_artifacts_only(self) -> None:
        argv = download_argv(
            "99",
            Path("/tmp/out"),
            repo="sounding-works/manifold",
            names=[
                "regression-ingest-a-duckdb-linux-flamegraph",
                "mfd-regression-bottlenecks",
                "perf-ingest-a-duckdb-linux-flamegraph",
                "mfd-linux_x86",
            ],
        )
        self.assertEqual(
            argv[:6],
            ["gh", "run", "download", "99", "-D", "/tmp/out"],
        )
        self.assertIn("-R", argv)
        self.assertIn("sounding-works/manifold", argv)
        self.assertIn("-n", argv)
        self.assertIn("regression-ingest-a-duckdb-linux-flamegraph", argv)
        self.assertIn("mfd-regression-bottlenecks", argv)
        self.assertNotIn("perf-ingest-a-duckdb-linux-flamegraph", argv)
        self.assertNotIn("mfd-linux_x86", argv)


if __name__ == "__main__":
    unittest.main()
