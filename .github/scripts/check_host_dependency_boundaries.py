#!/usr/bin/env python3

import os
import re
import subprocess
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[2]
PLUGIN_MANIFESTS = sorted(REPO_ROOT.glob("plugins/**/Cargo.toml"))
PLUGIN_SOURCE_FILES = sorted(
    path
    for path in REPO_ROOT.glob("plugins/**/*")
    if path.is_file() and path.suffix in {".rs", ".toml"}
)

# Connector plugin packages must not leak back into the host dependency
# closure for the root `mfd` crate, including test-only edges.
# `mfd-plugin-macros` is a shared proc-macro used by the host catalog and
# runtime SDK as well as plugins; it is not a connector.
ALLOWED_HOST_PLUGIN_PREFIX_PACKAGES = {
    "mfd-plugin-macros",
}

FORBIDDEN_PACKAGES = {
    "aws-sdk-athena",
    "aws-sdk-dynamodb",
    "aws-sdk-dynamodbstreams",
    "aws-sdk-eventbridge",
    "aws-sdk-kinesis",
    "aws-sdk-redshiftdata",
    "aws-sdk-sns",
    "aws-sdk-sqs",
    "bb8",
    "bb8-tiberius",
    "clickhouse",
    "deltalake",
    "jsonwebtoken",
    "lapin",
    "mongodb",
    "mysql_async",
    "native-tls",
    "pgwire-replication",
    "postgres-native-tls",
    "rdkafka",
    "rsa",
    "rumqttc",
    "mfd-cloud",
    "ssh2",
    "tiberius",
    "tokio-postgres",
    "tokio-tungstenite",
    "tungstenite",
}

EDGE_KINDS = "normal,build,dev"

# Widest routine host build for CI (not `cargo tree --all-features`). Release-only
# features such as `iceberg-catalog-dynamodb` intentionally pull connector SDKs and
# are enabled only in published mfd binaries.
HOST_WIDEST_FEATURES = ["stats_integration"]


def cargo_cmd() -> list[str]:
    override = os.environ.get("CARGO")
    if override:
        return override.split()
    return ["cargo"]


def collect_leaked_host_packages(*, widest_features: bool) -> set[str]:
    command = cargo_cmd() + ["tree", "-p", "mfd", "-e", EDGE_KINDS, "--prefix", "none"]
    if widest_features and HOST_WIDEST_FEATURES:
        command.extend(["--features", ",".join(HOST_WIDEST_FEATURES)])
    result = subprocess.run(
        command,
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stdout)
        sys.stderr.write(result.stderr)
        raise SystemExit(result.returncode)

    leaked = set()
    for line in result.stdout.splitlines():
        match = re.match(r"^([A-Za-z0-9_.-]+) v", line.strip())
        if not match:
            continue
        package_name = match.group(1)
        if package_name in ALLOWED_HOST_PLUGIN_PREFIX_PACKAGES:
            continue
        if package_name in FORBIDDEN_PACKAGES or package_name.startswith("mfd-plugin-"):
            leaked.add(package_name)
    return leaked


def collect_plugin_manifest_violations() -> list[str]:
    violations = []
    for manifest_path in PLUGIN_MANIFESTS:
        text = manifest_path.read_text(encoding="utf-8")
        if re.search(r"(?m)^\s*mfd\s*=", text):
            violations.append(str(manifest_path.relative_to(REPO_ROOT)))
        if re.search(r"(?m)^\s*mfd-core(?:\.workspace|\s*=)", text):
            violations.append(str(manifest_path.relative_to(REPO_ROOT)))
    return violations


FORBIDDEN_PLUGIN_PATTERNS = {
    "direct mfd_core import": re.compile(r"\bmfd_core::"),
    "core ingest import": re.compile(r"\b(?:crate::|mfd_runtime_sdk::)ingest_work\b"),
    "core metadata singleton import": re.compile(
        r"\b(?:crate::|mfd_runtime_sdk::)(?:METADATA|PIPELINE_SCHEMA_VERSION)\b"
    ),
    "core buffer module import": re.compile(r"\b(?:crate::|mfd_runtime_sdk::)buffer\b"),
    "core compactor module import": re.compile(r"\b(?:crate::|mfd_runtime_sdk::)engine\b"),
    "core runtime host import": re.compile(r"\b(?:crate::|mfd_runtime_sdk::)runtime_plugins::host\b"),
    "offset writer API import": re.compile(
        r"\b(?:crate::|mfd_runtime_sdk::)helpers::offsets::.*\bOffsets\b"
    ),
    "source checkpoint write": re.compile(r"\.store_checkpoint_(?:payload|envelope)\s*\("),
    "source offset write": re.compile(r"\boffsets\s*\.\s*set\s*\("),
    "plugin ingest_file": re.compile(r"\.ingest_file\s*\("),
    "runtime ingest relay": re.compile(r"\bRuntimeIngestRelay\b"),
    "relay raw ingest": re.compile(r"\brelay_raw_ingest_tasks\b"),
}


def collect_plugin_source_violations() -> list[str]:
    violations = []
    for source_path in PLUGIN_SOURCE_FILES:
        relative = source_path.relative_to(REPO_ROOT)
        text = source_path.read_text(encoding="utf-8", errors="ignore")
        for label, pattern in FORBIDDEN_PLUGIN_PATTERNS.items():
            if pattern.search(text):
                violations.append(f"{relative}: {label}")
    return violations


PATH_INCLUDE = re.compile(r"#\[path\s*=\s*\"([^\"]+)\"\]")


def collect_plugin_compile_sources(crate_dir: Path) -> list[Path]:
    sources = list(crate_dir.rglob("*.rs"))
    seen = {path.resolve() for path in sources}
    for source_path in list(sources):
        text = source_path.read_text(encoding="utf-8", errors="ignore")
        for rel in PATH_INCLUDE.findall(text):
            included = (source_path.parent / rel).resolve()
            if included.is_file() and included not in seen:
                seen.add(included)
                sources.append(included)
    return sources


def collect_unlinked_mfd_cdc_violations() -> list[str]:
    """Plugin crates that mention `mfd_cdc::` must declare `mfd-cdc` in Cargo.toml.

    CDC sources take `OrderToken` from `mfd_runtime_sdk::plugins::cdc`. A
    `mfd_cdc::` path without the crate is an unlinked compile (CI regression
    plugin subset). Shared `#[path]` includes (`plugins/shared`) count as
    that crate's sources.
    """
    violations = []
    for manifest_path in PLUGIN_MANIFESTS:
        text = manifest_path.read_text(encoding="utf-8")
        if "[package]" not in text:
            continue
        if re.search(r"(?m)^\s*mfd-cdc(?:\.workspace|\s*=)", text):
            continue
        for source_path in collect_plugin_compile_sources(manifest_path.parent):
            src = source_path.read_text(encoding="utf-8", errors="ignore")
            if "mfd_cdc::" in src:
                violations.append(
                    f"{manifest_path.relative_to(REPO_ROOT)} -> {source_path.relative_to(REPO_ROOT)}"
                )
    return violations


def main() -> int:
    leaked_default = collect_leaked_host_packages(widest_features=False)
    leaked_widest = collect_leaked_host_packages(widest_features=True)
    manifest_violations = collect_plugin_manifest_violations()
    source_violations = collect_plugin_source_violations()
    unlinked_cdc = collect_unlinked_mfd_cdc_violations()

    if leaked_default or leaked_widest or manifest_violations or source_violations or unlinked_cdc:
        print(
            "host/plugin dependency boundary violated:",
            file=sys.stderr,
        )
        if leaked_default:
            print(
                f"  root `mfd` leaked forbidden packages (edges: {EDGE_KINDS}):",
                file=sys.stderr,
            )
            for name in sorted(leaked_default):
                print(f"    - {name}", file=sys.stderr)
        if leaked_widest:
            print(
                f"  root `mfd` leaked forbidden packages under widest host features {HOST_WIDEST_FEATURES} (edges: {EDGE_KINDS}):",
                file=sys.stderr,
            )
            for name in sorted(leaked_widest):
                print(f"    - {name}", file=sys.stderr)
        if manifest_violations:
            print(
                "  plugin manifests must depend only on the narrow runtime SDK, never root `mfd` or `mfd-core`:",
                file=sys.stderr,
            )
            for path in manifest_violations:
                print(f"    - {path}", file=sys.stderr)
        if source_violations:
            print(
                "  plugin sources must not import host/core internals:",
                file=sys.stderr,
            )
            for violation in source_violations:
                print(f"    - {violation}", file=sys.stderr)
        if unlinked_cdc:
            print(
                "  plugin sources that mention `mfd_cdc::` must depend on `mfd-cdc` (else use `mfd_runtime_sdk::plugins::cdc`):",
                file=sys.stderr,
            )
            for path in unlinked_cdc:
                print(f"    - {path}", file=sys.stderr)
        return 1

    print(
        "host/plugin dependency boundary check passed "
        f"(edges: {EDGE_KINDS}, plus plugin manifest scan and widest host features)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
