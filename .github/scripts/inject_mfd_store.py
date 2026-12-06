#!/usr/bin/env python3
"""Insert a Manifold Store YAML block under mfd without swallowing the next key.

Bash ``$(printf ...)`` strips trailing newlines, which glued ``pipelines:`` onto
the store URI and made ``local_runtime_plugins.py`` see an empty pipeline list.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

NEEDLE = "  mfd_el_storage_mode: local\n"


def inject_store_block(text: str, block: str, needle: str = NEEDLE) -> str:
    if needle not in text:
        raise SystemExit("mfd.yml missing mfd_el_storage_mode to inject store")
    if not block.endswith("\n"):
        block += "\n"
    return text.replace(needle, needle + block, 1)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", help="Path to the generated mfd.yml")
    args = parser.parse_args(argv)
    path = Path(args.config)
    path.write_text(inject_store_block(path.read_text(encoding="utf-8"), sys.stdin.read()), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
