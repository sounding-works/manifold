#!/usr/bin/env python3
"""ManifoldLake north-star: sync bronze → serve → dbt → gold → optional sde ask.

Lake identity is Iceberg namespace.table. Serve starts before any Flight probe.
Sibling bins are env-gated: MFD_BIN, DBT_BIN, SDE_BIN.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

HARNESS_DIR = Path(__file__).resolve().parent
REPO_ROOT = HARNESS_DIR.parents[1]
sys.path.insert(0, str(HARNESS_DIR.parent))
from e2e_support import dynamodb_local as ddb_local
from e2e_support import flight_sql

PIPELINE = "shop"
INGEST_NS = "bronze"
STORE_TABLE = "mfd-lake-e2e"
DDB_PORT = 18010
DDB_CONTAINER = "mfd-lake-e2e-ddb"
TOKEN = "manifoldlake-e2e-token"
QUERY_TABLE = "shop.shop"
FLIGHT_TABLE = "bronze.shop"
EXPECTED = json.loads((HARNESS_DIR / "expected.json").read_text(encoding="utf-8"))
DAY_PARTITIONS = (
    {
        "year": 2026,
        "month": 11,
        "day": 7,
        "count_key": "day_2026_11_07",
        "event_ts": "2026-11-07T15:04:05Z",
    },
    {
        "year": 2026,
        "month": 11,
        "day": 8,
        "count_key": "day_2026_11_08",
        "event_ts": "2026-11-08T09:00:00Z",
    },
)
MISSING_DAY = {
    "year": 2026,
    "month": 11,
    "day": 9,
    "count_key": "day_missing",
}


class HarnessError(RuntimeError):
    pass


def log(message: str) -> None:
    print(f"[manifoldlake-e2e] {message}", flush=True)


def mfd_bin() -> Path:
    raw = os.environ.get("MFD_BIN", "").strip()
    if raw:
        path = Path(raw)
        if not path.is_file():
            raise HarnessError(f"MFD_BIN is not a file: {path}")
        return path
    built = REPO_ROOT / "target" / "debug" / "mfd"
    if built.is_file():
        return built
    raise HarnessError("MFD_BIN unset and target/debug/mfd missing")


def dbt_bin() -> Path | None:
    raw = os.environ.get("DBT_BIN", "").strip()
    if not raw:
        sibling = REPO_ROOT.parent / "dbt-manifoldlake" / ".venv" / "bin" / "dbt"
        if sibling.is_file():
            return sibling
        return None
    path = Path(raw)
    if not path.is_file():
        raise HarnessError(f"DBT_BIN is not a file: {path}")
    return path


def sde_bin() -> Path | None:
    raw = os.environ.get("SDE_BIN", "").strip()
    if not raw:
        return None
    path = Path(raw)
    if not path.is_file():
        raise HarnessError(f"SDE_BIN is not a file: {path}")
    return path


def event_ts_for_id(row_id: int) -> str:
    return DAY_PARTITIONS[0]["event_ts"] if row_id <= 6 else DAY_PARTITIONS[1]["event_ts"]


def write_source(source_dir: Path) -> None:
    source_dir.mkdir(parents=True, exist_ok=True)
    for i in range(1, 13):
        (source_dir / f"event_{i:02d}.json").write_text(
            json.dumps(
                {
                    "id": i,
                    "name": f"user_{i}",
                    "amount": i * 10,
                    "event_ts": event_ts_for_id(i),
                }
            )
            + "\n",
            encoding="utf-8",
        )


def identity_date_columns_enabled() -> bool:
    return os.environ.get("SKIPPRLAKE_IDENTITY_DATE_COLUMNS", "").strip().lower() in {
        "1",
        "true",
        "yes",
    }


def write_mfd_yml(
    path: Path,
    source_dir: Path,
    warehouse: Path,
    *,
    identity_date_columns: bool = False,
) -> None:
    warehouse_uri = f"file://{warehouse}"
    identity_yaml = (
        "      identity_date_columns: true\n" if identity_date_columns else ""
    )
    path.write_text(
        f"""mfd:
  workspace: smoke
  tenant: smoke
  mfd_el_storage_mode: local

pipelines:
  {PIPELINE}:
    auto_approve: yes
    env: test
    data_source: data_sources.orders
    data_sink: data_sinks.lake
    transform:
      batch_time_fields: event_ts
      batch_time_unit: day
{identity_yaml}
    output:
      compute:
        - name: shop.name_totals
          type: sql
          value: |
            CREATE TABLE shop.name_totals AS
            SELECT name, SUM(amount) AS amount_total
            FROM shop.shop
            GROUP BY name
        - name: shop.all_shop
          type: sql
          value: |
            CREATE VIEW shop.all_shop AS SELECT * FROM shop.shop
        - name: shop.positive
          type: sql
          value: |
            CREATE VIEW shop.positive AS SELECT * FROM shop.shop WHERE amount > 50
        - name: shop.doubled
          type: sql
          value: |
            CREATE VIEW shop.doubled AS SELECT *, amount * 2 AS doubled FROM shop.shop
        - name: shop.positive_doubled
          type: sql
          value: |
            CREATE VIEW shop.positive_doubled AS SELECT *, amount * 2 AS doubled FROM shop.shop WHERE amount > 50
        - name: shop.two_derives
          type: sql
          value: |
            CREATE VIEW shop.two_derives AS SELECT *, amount * 2 AS doubled, amount + 1 AS bumped FROM shop.shop
        - name: shop.positive_two
          type: sql
          value: |
            CREATE VIEW shop.positive_two AS SELECT *, amount * 2 AS doubled, amount + 1 AS bumped FROM shop.shop WHERE amount > 50

data_sources:
  orders:
    File:
      path: {source_dir}
      format: json
      batch_size_bytes: 1024

data_sinks:
  lake:
    ManifoldLake:
      warehouse: {warehouse_uri}
      catalog_table: {STORE_TABLE}
      region: us-east-1
      table_namespace: {INGEST_NS}
      object_store:
        type: file
""",
        encoding="utf-8",
    )


def use_published_plugins() -> bool:
    return os.environ.get("USE_PUBLISHED_PLUGINS", "").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }


PUBLISHED_FILE_LAKE_PLUGIN_PATTERNS = (
    "mfd-plugin-data-source-file*",
    "mfd-plugin-data-sink-manifoldlake*",
)


def assert_published_file_lake_plugins(plugin_dir: str) -> None:
    names = [path.name for path in Path(plugin_dir).rglob("*") if path.is_file()]
    missing = [
        pattern
        for pattern in PUBLISHED_FILE_LAKE_PLUGIN_PATTERNS
        if not any(fnmatch.fnmatch(name, pattern) for name in names)
    ]
    if missing:
        raise HarnessError(
            "expected downloaded plugins matching "
            f"{missing} in {plugin_dir}; found {names}"
        )


def apply_plugin_pins(config_path: Path) -> None:
    pins = os.environ.get("SKIPPR_PLUGIN_PINS", "").strip()
    if not pins:
        return
    subprocess.run(
        [
            sys.executable,
            str(REPO_ROOT / ".github" / "scripts" / "previous_protocol_compatible_release.py"),
            "--pin-config",
            str(config_path),
            "--pins",
            pins,
        ],
        cwd=REPO_ROOT,
        check=True,
    )


def lake_env(config_path: Path, data_dir: Path, manifests: str | None) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "AWS_ENDPOINT_URL_DYNAMODB": f"http://127.0.0.1:{DDB_PORT}",
            "AWS_ENDPOINT_URL": f"http://127.0.0.1:{DDB_PORT}",
            "AWS_ACCESS_KEY_ID": "local",
            "AWS_SECRET_ACCESS_KEY": "local",
            "AWS_REGION": "us-east-1",
            "AWS_DEFAULT_REGION": "us-east-1",
            "AWS_EC2_METADATA_DISABLED": "true",
            "SKIPPR_CONFIG_FILE": str(config_path),
            "MFD_EL_STORAGE_MODE": "local",
            "DATA_DIR": str(data_dir),
            "DATA_DIR_MIN_FREE_BYTES": "0",
            "DATA_DIR_HIGH_WATERMARK_PCT": "0",
            "SKIPPRLAKE_TOKEN": TOKEN,
            "RUST_LOG": "info",
        }
    )
    if use_published_plugins():
        env.pop("USE_LOCAL_PLUGIN_CODE", None)
        env.pop("SKIPPR_LOCAL_RUNTIME_PLUGIN_MANIFEST_DIR", None)
        plugin_dir = os.environ.get("SKIPPR_RUNTIME_PLUGIN_DIR", "").strip()
        if not plugin_dir:
            plugin_dir = str(data_dir / "runtime-plugins")
        Path(plugin_dir).mkdir(parents=True, exist_ok=True)
        env["SKIPPR_RUNTIME_PLUGIN_DIR"] = plugin_dir
    else:
        env["USE_LOCAL_PLUGIN_CODE"] = "1"
        env["SKIPPR_LOCAL_RUNTIME_PLUGIN_MANIFEST_DIR"] = manifests or ""
    return env


def build_mfd() -> Path:
    pinned = os.environ.get("MFD_BIN", "").strip()
    if pinned:
        log(f"using MFD_BIN={pinned}")
        return mfd_bin()
    log("building mfd --features iceberg-catalog-dynamodb")
    subprocess.run(
        ["cargo", "build", "-p", "mfd", "--features", "iceberg-catalog-dynamodb"],
        cwd=REPO_ROOT,
        check=True,
    )
    return mfd_bin()


def stage_plugins(config_path: Path) -> str:
    cmd = [
        sys.executable,
        str(REPO_ROOT / ".github" / "scripts" / "local_runtime_plugins.py"),
        "--config",
        str(config_path),
        "--pipeline",
        PIPELINE,
    ]
    if os.environ.get("SKIP_CARGO_BUILD", "").strip() in {"1", "true", "yes"}:
        cmd.extend(["--skip-cargo-build", "--release"])
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if result.stdout:
        sys.stdout.write(result.stdout)
    if result.returncode != 0:
        sys.stderr.write(result.stderr or "")
        raise HarnessError(
            f"local_runtime_plugins.py failed ({result.returncode}): "
            f"{(result.stderr or result.stdout or '').strip()}"
        )
    lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
    if not lines:
        raise HarnessError("local_runtime_plugins.py printed no manifest dir")
    return lines[-1]


def date_partition_sql(
    table: str, year: int, month: int, day: int, *, identity: bool = False
) -> str:
    if identity:
        return (
            f"SELECT count(*) FROM {table} "
            f"WHERE year = {year} AND month = {month} AND day = {day}"
        )
    start = f"{year:04d}-{month:02d}-{day:02d} 00:00:00"
    nxt = _next_day(year, month, day)
    end = f"{nxt[0]:04d}-{nxt[1]:02d}-{nxt[2]:02d} 00:00:00"
    return (
        f"SELECT count(*) FROM {table} "
        f"WHERE event_ts >= TIMESTAMP '{start}' AND event_ts < TIMESTAMP '{end}'"
    )


def _next_day(year: int, month: int, day: int) -> tuple[int, int, int]:
    from datetime import date, timedelta

    nxt = date(year, month, day) + timedelta(days=1)
    return nxt.year, nxt.month, nxt.day


def parse_query_plain_count(stdout: str) -> int | None:
    for line in reversed(stdout.splitlines()):
        stripped = line.strip()
        if stripped.startswith("{") and '"rows"' in stripped:
            return int(float(json.loads(stripped)["rows"][0][0]))
    return None


def mfd_query_count(
    mfd: Path, config_path: Path, env: dict[str, str], sql: str
) -> int:
    result = subprocess.run(
        [
            str(mfd),
            "--config",
            str(config_path),
            "query",
            "--plain",
            "--sql",
            sql,
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise HarnessError(
            f"mfd query failed rc={result.returncode} sql={sql!r}:\n"
            f"stdout={result.stdout!r}\nstderr={result.stderr!r}"
        )
    count = parse_query_plain_count(result.stdout)
    if count is None:
        raise HarnessError(f"mfd query {sql!r} printed no count JSON:\n{result.stdout!r}")
    return count


def assert_iceberg_date_partitions(
    count_sql, table: str, *, identity: bool = False
) -> None:
    kind = (
        "Iceberg identity year/month/day columns"
        if identity
        else "Iceberg day(event_ts) hidden partitions"
    )
    for part in (*DAY_PARTITIONS, MISSING_DAY):
        sql = date_partition_sql(
            table, part["year"], part["month"], part["day"], identity=identity
        )
        got = count_sql(sql)
        expected = EXPECTED[part["count_key"]]
        if got != expected:
            raise HarnessError(f"{table} {sql} count {got} != {expected} ({kind})")


def amount_sum_sql(table: str) -> str:
    return f"SELECT sum(amount) FROM {table}"


def assert_iceberg_amount_sum(count_sql, table: str) -> None:
    sql = amount_sum_sql(table)
    got = count_sql(sql)
    expected = EXPECTED["amount_sum"]
    if got != expected:
        raise HarnessError(
            f"{table} {sql} {got} != {expected} "
            "(Iceberg date partitions must not scramble amount)"
        )


def run_sync(mfd: Path, config_path: Path, env: dict[str, str]) -> None:
    log("stage sync")
    result = subprocess.run(
        [
            str(mfd),
            "--config",
            str(config_path),
            "sync",
            "--log",
            "--pipeline",
            PIPELINE,
            "--once",
            "--output",
            "text",
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise HarnessError(
            f"sync failed rc={result.returncode}:\nstdout={result.stdout!r}\nstderr={result.stderr!r}"
        )


def start_serve(
    mfd: Path, config_path: Path, env: dict[str, str], workdir: Path
) -> tuple[subprocess.Popen[str], dict[str, str]]:
    ready = workdir / "serve.ready"
    if ready.exists():
        ready.unlink()
    log_path = workdir / "serve.log"
    log_file = log_path.open("w", encoding="utf-8")
    child = subprocess.Popen(
        [
            str(mfd),
            "--config",
            str(config_path),
            "serve",
            "--rest-bind",
            "127.0.0.1:0",
            "--flight-bind",
            "127.0.0.1:0",
            "--ready-file",
            str(ready),
        ],
        cwd=REPO_ROOT,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        if child.poll() is not None:
            raise HarnessError(f"serve exited:\n{log_path.read_text(encoding='utf-8')}")
        if ready.is_file() and ready.stat().st_size > 0:
            endpoints = json.loads(ready.read_text(encoding="utf-8"))
            if endpoints.get("rest") and endpoints.get("flight"):
                return child, endpoints
        time.sleep(0.1)
    raise HarnessError("serve ready file not written")


def write_profiles(path: Path, rest: str, flight: str) -> None:
    path.write_text(
        f"""shop:
  target: manifoldlake
  outputs:
    manifoldlake:
      type: manifoldlake
      catalog_uri: {rest}
      query_uri: {flight}
      token: "{{{{ env_var('SKIPPRLAKE_TOKEN') }}}}"
      schema: analytics
      threads: 1
""",
        encoding="utf-8",
    )


def run_dbt(dbt: Path, project: Path, profiles: Path, env: dict[str, str]) -> None:
    result = subprocess.run(
        [
            str(dbt),
            "build",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(profiles.parent),
        ],
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise HarnessError(f"dbt build failed:\n{result.stdout}\n{result.stderr}")


def assert_gold(flight: str) -> None:
    count = flight_sql.query_flight_count(
        flight, f"SELECT COUNT(*) FROM {FLIGHT_TABLE}", token=TOKEN
    )
    if count != EXPECTED["bronze_count"]:
        raise HarnessError(f"bronze.shop count {count} != {EXPECTED['bronze_count']}")
    table = flight_sql.query_flight_table(
        flight,
        "SELECT record_count, distinct_shop_count, amount_sum FROM shop_gold.agg_shop_summary",
        token=TOKEN,
    )
    row = table.to_pydict()
    got = {
        "record_count": int(row["record_count"][0]),
        "distinct_shop_count": int(row["distinct_shop_count"][0]),
        "amount_sum": int(row["amount_sum"][0]),
    }
    for key in ("record_count", "distinct_shop_count", "amount_sum"):
        if got[key] != EXPECTED[key]:
            raise HarnessError(f"gold {key} {got[key]} != {EXPECTED[key]}")


def atomic_replace(flight: str, dbt: Path, project: Path, profiles: Path, env: dict[str, str]) -> None:
    errors: list[str] = []
    stop = threading.Event()

    def poll() -> None:
        while not stop.is_set():
            try:
                flight_sql.query_flight_count(
                    flight, "SELECT COUNT(*) FROM shop_gold.fct_shop", token=TOKEN
                )
            except Exception as err:
                text = str(err)
                if "not found" in text.lower() or "does not exist" in text.lower():
                    errors.append(text)
            time.sleep(0.05)

    reader = threading.Thread(target=poll, daemon=True)
    reader.start()
    try:
        run_dbt(dbt, project, profiles, env)
    finally:
        stop.set()
        reader.join(timeout=5)
    if errors:
        raise HarnessError(f"atomic replace lost table: {errors[0]}")
    assert_gold(flight)


def run_functional(env: dict[str, str], rest: str, flight: str) -> None:
    adapter = REPO_ROOT.parent / "dbt-manifoldlake"
    pytest = adapter / ".venv" / "bin" / "pytest"
    tests = adapter / "tests" / "functional"
    if not pytest.is_file() or not tests.is_dir():
        log("stage functional SKIP (dbt-manifoldlake functional suite not installed)")
        return
    func_env = env.copy()
    func_env["SKIPPRLAKE_TEST_CATALOG_URI"] = rest
    func_env["SKIPPRLAKE_TEST_QUERY_URI"] = flight
    func_env["SKIPPRLAKE_TEST_TOKEN"] = TOKEN
    result = subprocess.run(
        [str(pytest), str(tests)],
        cwd=adapter,
        env=func_env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise HarnessError(f"functional pytest failed:\n{result.stdout}\n{result.stderr}")


def run_live(sde: Path, workdir: Path, config_path: Path, env: dict[str, str]) -> None:
    if not os.environ.get("OPENAI_API_KEY") and not os.environ.get("ANTHROPIC_API_KEY"):
        log("stage live SKIP (no LLM key)")
        return
    project = workdir / "sde-project"
    if project.exists():
        shutil.rmtree(project)
    result = subprocess.run(
        [str(sde), "model", "--pipeline", PIPELINE, "--no-resume"],
        cwd=workdir,
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise HarnessError(f"sde model failed:\n{result.stdout}\n{result.stderr}")
    ask = subprocess.run(
        [
            str(sde),
            "ask",
            "--pipeline",
            PIPELINE,
            "--question",
            "What is the total order amount?",
            "--output",
            "json",
        ],
        cwd=workdir,
        env=env,
        capture_output=True,
        text=True,
    )
    if ask.returncode != 0:
        raise HarnessError(f"sde ask failed:\n{ask.stdout}\n{ask.stderr}")
    if str(EXPECTED["amount_sum"]) not in ask.stdout:
        raise HarnessError(f"sde ask did not contain gold sum {EXPECTED['amount_sum']}: {ask.stdout}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    workdir = Path(tempfile.mkdtemp(prefix="manifoldlake-e2e-"))
    serve: subprocess.Popen[str] | None = None
    try:
        log(f"workdir {workdir}")
        source = workdir / "source"
        warehouse = workdir / "warehouse"
        data_dir = workdir / "data"
        write_source(source)
        config = workdir / "mfd.yml"
        identity = identity_date_columns_enabled()
        write_mfd_yml(config, source, warehouse, identity_date_columns=identity)
        apply_plugin_pins(config)
        ddb_local.start(port=DDB_PORT, tables=[STORE_TABLE], container=DDB_CONTAINER)
        mfd = build_mfd()
        manifests = None if use_published_plugins() else stage_plugins(config)
        env = lake_env(config, data_dir, manifests)
        run_sync(mfd, config, env)
        log("stage mfd query bronze count")
        query_count = mfd_query_count(
            mfd, config, env, f"SELECT count(*) FROM {QUERY_TABLE}"
        )
        if query_count != EXPECTED["bronze_count"]:
            raise HarnessError(
                f"mfd query {QUERY_TABLE} count {query_count} != {EXPECTED['bronze_count']}"
            )
        log("stage mfd query Iceberg date partitions")
        assert_iceberg_date_partitions(
            lambda sql: mfd_query_count(mfd, config, env, sql),
            QUERY_TABLE,
            identity=identity,
        )
        log("stage mfd query Iceberg amount sum")
        assert_iceberg_amount_sum(
            lambda sql: mfd_query_count(mfd, config, env, sql),
            QUERY_TABLE,
        )
        log("stage mfd STREAM WAL snapshot")
        mfd_query_count(mfd, config, env, "STREAM count(*) FROM shop")
        log("stage mfd query keyed compute")
        totals = mfd_query_count(
            mfd, config, env, "SELECT sum(amount_total) FROM shop.name_totals"
        )
        if totals != EXPECTED["amount_sum"]:
            raise HarnessError(
                f"mfd query shop.name_totals sum {totals} != {EXPECTED['amount_sum']}"
            )
        log("stage mfd query declared views")
        all_shop = mfd_query_count(
            mfd, config, env, "SELECT count(*) FROM shop.all_shop"
        )
        if all_shop != EXPECTED["all_shop_count"]:
            raise HarnessError(
                f"mfd query shop.all_shop count {all_shop} != {EXPECTED['all_shop_count']}"
            )
        positive = mfd_query_count(
            mfd, config, env, "SELECT count(*) FROM shop.positive"
        )
        if positive != EXPECTED["positive_count"]:
            raise HarnessError(
                f"mfd query shop.positive count {positive} != {EXPECTED['positive_count']}"
            )
        doubled = mfd_query_count(
            mfd, config, env, "SELECT count(*) FROM shop.doubled"
        )
        if doubled != EXPECTED["doubled_count"]:
            raise HarnessError(
                f"mfd query shop.doubled count {doubled} != {EXPECTED['doubled_count']}"
            )
        doubled_sum = mfd_query_count(
            mfd, config, env, "SELECT sum(doubled) FROM shop.doubled"
        )
        if doubled_sum != EXPECTED["doubled_sum"]:
            raise HarnessError(
                f"mfd query shop.doubled sum {doubled_sum} != {EXPECTED['doubled_sum']}"
            )
        positive_doubled = mfd_query_count(
            mfd, config, env, "SELECT count(*) FROM shop.positive_doubled"
        )
        if positive_doubled != EXPECTED["positive_count"]:
            raise HarnessError(
                f"mfd query shop.positive_doubled count {positive_doubled} != {EXPECTED['positive_count']}"
            )
        two_derives = mfd_query_count(
            mfd, config, env, "SELECT count(*) FROM shop.two_derives"
        )
        if two_derives != EXPECTED["doubled_count"]:
            raise HarnessError(
                f"mfd query shop.two_derives count {two_derives} != {EXPECTED['doubled_count']}"
            )
        positive_two = mfd_query_count(
            mfd, config, env, "SELECT count(*) FROM shop.positive_two"
        )
        if positive_two != EXPECTED["positive_count"]:
            raise HarnessError(
                f"mfd query shop.positive_two count {positive_two} != {EXPECTED['positive_count']}"
            )
        positive_doubled_sum = mfd_query_count(
            mfd, config, env, "SELECT sum(doubled) FROM shop.positive_doubled"
        )
        if positive_doubled_sum != EXPECTED["positive_doubled_sum"]:
            raise HarnessError(
                f"mfd query shop.positive_doubled sum {positive_doubled_sum} != {EXPECTED['positive_doubled_sum']}"
            )
        if use_published_plugins():
            assert_published_file_lake_plugins(env["SKIPPR_RUNTIME_PLUGIN_DIR"])
        serve, endpoints = start_serve(mfd, config, env, workdir)
        log("stage bronze count")
        bronze = flight_sql.query_flight_count(
            endpoints["flight"], f"SELECT COUNT(*) FROM {FLIGHT_TABLE}", token=TOKEN
        )
        if bronze != EXPECTED["bronze_count"]:
            raise HarnessError(f"{FLIGHT_TABLE} count {bronze} != {EXPECTED['bronze_count']}")
        log("stage Flight Iceberg date partitions")
        assert_iceberg_date_partitions(
            lambda sql: flight_sql.query_flight_count(
                endpoints["flight"], sql, token=TOKEN
            ),
            FLIGHT_TABLE,
            identity=identity,
        )
        log("stage Flight Iceberg amount sum")
        assert_iceberg_amount_sum(
            lambda sql: flight_sql.query_flight_count(
                endpoints["flight"], sql, token=TOKEN
            ),
            FLIGHT_TABLE,
        )
        dbt = dbt_bin()
        if dbt is None:
            log("stage dbt SKIP (DBT_BIN unset and sibling dbt-manifoldlake missing)")
            return 0
        project = workdir / "dbt"
        shutil.copytree(HARNESS_DIR / "testdata" / "dbt", project)
        profiles = workdir / "profiles" / "profiles.yml"
        profiles.parent.mkdir(parents=True, exist_ok=True)
        write_profiles(profiles, endpoints["rest"], endpoints["flight"])
        log("stage dbt build")
        run_dbt(dbt, project, profiles, env)
        log("stage gold")
        assert_gold(endpoints["flight"])
        log("stage atomic replace")
        atomic_replace(endpoints["flight"], dbt, project, profiles, env)
        log("stage functional")
        run_functional(env, endpoints["rest"], endpoints["flight"])
        sde = sde_bin()
        if sde is None:
            log("stage live SKIP (SDE_BIN unset)")
        else:
            log("stage live")
            run_live(sde, workdir, config, env)
        log("ok")
        return 0
    except HarnessError as err:
        log(f"FAIL {err}")
        return 1
    finally:
        if serve is not None and serve.poll() is None:
            serve.terminate()
            try:
                serve.wait(timeout=10)
            except subprocess.TimeoutExpired:
                serve.kill()
        ddb_local.stop(port=DDB_PORT, container=DDB_CONTAINER)
        if not args.keep:
            shutil.rmtree(workdir, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
