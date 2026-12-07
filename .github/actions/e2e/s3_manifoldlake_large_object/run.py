#!/usr/bin/env python3
"""S3 → ManifoldLake ingest of the 1.1GB uncompressed JSONL object."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]
sys.path.insert(0, str(ROOT / "tests"))
sys.path.insert(0, str(ROOT / ".github" / "scripts"))
from e2e_support import dynamodb_local as ddb_local  # noqa: E402
import seed_large_object_r2 as seed  # noqa: E402

PIPELINE = "large_object"
STORE_TABLE = "mfd-large-object-catalog"
DDB_PORT = 18018
DDB_CONTAINER = "mfd-large-object-ddb"
WAREHOUSE_NS = "bronze"


class HarnessError(RuntimeError):
    pass


def log(message: str) -> None:
    print(f"[large-object-e2e] {message}", flush=True)


def run(cmd: list[str], env: dict[str, str] | None = None) -> None:
    log(" ".join(cmd))
    subprocess.run(cmd, check=True, env=env)


def process_env(work: Path) -> dict[str, str]:
    env = os.environ.copy()
    env["DATA_DIR"] = str(work / "data")
    env["DATA_DIR_MIN_FREE_BYTES"] = "0"
    env["DATA_DIR_HIGH_WATERMARK_PCT"] = "0"
    env["AWS_ACCESS_KEY_ID"] = os.environ["R2_ACCESS_KEY_ID"]
    env["AWS_SECRET_ACCESS_KEY"] = os.environ["R2_SECRET_ACCESS_KEY"]
    env["AWS_DEFAULT_REGION"] = "auto"
    env["AWS_EC2_METADATA_DISABLED"] = "true"
    env["AWS_ENDPOINT_URL_DYNAMODB"] = f"http://127.0.0.1:{DDB_PORT}"
    return env


def duckdb_count(scan: Path) -> int:
    duckdb = shutil.which("duckdb")
    if duckdb is None:
        raise HarnessError("duckdb CLI missing")
    result = subprocess.run(
        [
            duckdb,
            "-csv",
            "-c",
            "SET unsafe_enable_version_guessing=true; INSTALL iceberg; LOAD iceberg; "
            f"SELECT count(*) FROM iceberg_scan('{scan}');",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        raise HarnessError(f"empty duckdb count stdout: {result.stdout!r}")
    return int(lines[-1])


def mfd_query_count(mfd: Path, config: Path, env: dict[str, str]) -> int:
    result = subprocess.run(
        [
            str(mfd),
            "--config",
            str(config),
            "query",
            "--plain",
            "--sql",
            f"SELECT count(*) FROM {PIPELINE}.{PIPELINE}",
        ],
        capture_output=True,
        text=True,
        env=env,
    )
    if result.returncode != 0:
        raise HarnessError(
            "mfd query failed "
            f"rc={result.returncode} stdout={result.stdout[-1500:]!r} "
            f"stderr={result.stderr[-1500:]!r}"
        )
    for line in reversed(result.stdout.splitlines()):
        stripped = line.strip()
        if stripped.startswith("{") and '"rows"' in stripped:
            payload = json.loads(stripped)
            return int(payload["rows"][0][0])
    raise HarnessError(f"mfd query did not return rows: {result.stdout[-500:]!r}")


def main() -> int:
    mfd = Path(os.environ["MFD_PATH"]).resolve()
    if not mfd.is_file():
        raise HarnessError(f"MFD_PATH is not a file: {mfd}")
    work = Path(os.environ.get("COPY_WORK") or "/tmp/mfd-s3-large-object")
    warehouse = work / "warehouse"
    data = work / "data"
    warehouse.mkdir(parents=True, exist_ok=True)
    data.mkdir(parents=True, exist_ok=True)
    account = os.environ["R2_ACCOUNT_ID"]
    endpoint = f"https://{account}.r2.cloudflarestorage.com"
    seed.main(["--ensure"])
    ddb_local.start(port=DDB_PORT, tables=[STORE_TABLE], container=DDB_CONTAINER)
    config = work / "mfd.yml"
    template = (Path(__file__).resolve().parent / "mfd.yml").read_text(encoding="utf-8")
    config.write_text(
        template.replace("LAKE_WAREHOUSE_PLACEHOLDER", f"file://{warehouse}").replace(
            "R2_S3_ENDPOINT_PLACEHOLDER", endpoint
        ),
        encoding="utf-8",
    )
    env = process_env(work)
    run(
        [
            str(mfd),
            "--config",
            str(config),
            "sync",
            "--log",
            "--pipeline",
            PIPELINE,
            "--once",
        ],
        env=env,
    )
    scan = warehouse / WAREHOUSE_NS / PIPELINE
    lake_count = duckdb_count(scan)
    query_count = mfd_query_count(mfd, config, env)
    log(f"duckdb count={lake_count} mfd query count={query_count} expected={seed.ROW_COUNT}")
    if lake_count != seed.ROW_COUNT:
        raise HarnessError(f"duckdb count {lake_count} != {seed.ROW_COUNT}")
    if query_count != seed.ROW_COUNT:
        raise HarnessError(f"mfd query count {query_count} != {seed.ROW_COUNT}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (HarnessError, seed.SeedError, subprocess.CalledProcessError) as err:
        print(f"large object e2e failed: {err}", file=sys.stderr)
        raise SystemExit(1)
    finally:
        ddb_local.stop(port=DDB_PORT, container=DDB_CONTAINER)
