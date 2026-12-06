#!/usr/bin/env python3
"""Host boundary check must allow shared plugin macros, not connector plugins."""

from __future__ import annotations

import importlib.util
import unittest
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent
MODULE_PATH = SCRIPTS_DIR / "check_host_dependency_boundaries.py"
SPEC = importlib.util.spec_from_file_location("check_host_dependency_boundaries", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
check_host = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check_host)


class HostDependencyBoundaryTests(unittest.TestCase):
    def test_plugin_macros_are_host_shared_not_connectors(self) -> None:
        self.assertIn("mfd-plugin-macros", check_host.ALLOWED_HOST_PLUGIN_PREFIX_PACKAGES)
        self.assertTrue("mfd-plugin-data-sink-postgres".startswith("mfd-plugin-"))
        self.assertNotIn(
            "mfd-plugin-data-sink-postgres",
            check_host.ALLOWED_HOST_PLUGIN_PREFIX_PACKAGES,
        )

    def test_plugin_crates_do_not_call_mfd_cdc_without_the_crate(self) -> None:
        self.assertEqual(check_host.collect_unlinked_mfd_cdc_violations(), [])

    def test_file_sink_path_include_pulls_shared_cdc_encode(self) -> None:
        crate = check_host.REPO_ROOT / "plugins" / "data_sink" / "file"
        sources = {path.resolve() for path in check_host.collect_plugin_compile_sources(crate)}
        encode = (check_host.REPO_ROOT / "plugins" / "shared" / "cdc_encode.rs").resolve()
        self.assertIn(encode, sources)


if __name__ == "__main__":
    unittest.main()
