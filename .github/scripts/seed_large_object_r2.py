#!/usr/bin/env python3
"""Create a 1.1GB uncompressed JSONL object and upload it to R2."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path


BUCKET = "manifold-e2e-sample-data"
PREFIX = "large-object/"
OBJECT_NAME = "events.jsonl"
OBJECT_KEY = f"{PREFIX}{OBJECT_NAME}"
ROW_COUNT = 10_000
TARGET_BYTES = 1_100_000_000
EVENT_TYPE = "large_object"


class SeedError(RuntimeError):
    pass


def line_overhead(row_count: int = ROW_COUNT) -> int:
    # Size against the shortest id. Longer ids only add bytes, so the object
    # stays at or above TARGET_BYTES instead of undershooting on 1..9999.
    del row_count
    return len(
        json.dumps(
            {"id": 1, "event_type": EVENT_TYPE, "pad": ""},
            separators=(",", ":"),
        )
        + "\n"
    )


def pad_len_for(row_count: int, target_bytes: int) -> int:
    overhead = line_overhead(row_count)
    per_line = max(overhead + 1, (target_bytes + row_count - 1) // row_count)
    return max(1, per_line - overhead)


def line_for_index(index: int, pad_len: int) -> str:
    return (
        json.dumps(
            {"id": index, "event_type": EVENT_TYPE, "pad": "x" * pad_len},
            separators=(",", ":"),
        )
        + "\n"
    )


def write_jsonl(path: Path, row_count: int, target_bytes: int) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    pad_len = pad_len_for(row_count, target_bytes)
    written = 0
    with path.open("w", encoding="utf-8") as handle:
        for index in range(1, row_count + 1):
            line = line_for_index(index, pad_len)
            handle.write(line)
            written += len(line.encode("utf-8"))
    if written < target_bytes:
        raise SeedError(f"wrote {written} bytes, expected at least {target_bytes}")
    return written


def r2_env() -> tuple[str, dict[str, str]]:
    account = os.environ.get("R2_ACCOUNT_ID") or os.environ.get("CLOUDFLARE_ACCOUNT_ID") or ""
    access = (
        os.environ.get("R2_ACCESS_KEY_ID") or os.environ.get("OBJECTS_ACCESS_KEY_ID") or ""
    )
    secret = (
        os.environ.get("R2_SECRET_ACCESS_KEY")
        or os.environ.get("OBJECTS_SECRET_ACCESS_KEY")
        or ""
    )
    endpoint = os.environ.get("OBJECTS_S3_ENDPOINT") or (
        f"https://{account}.r2.cloudflarestorage.com" if account else ""
    )
    if not (endpoint and access and secret):
        raise SeedError(
            "set R2_ACCOUNT_ID (or CLOUDFLARE_ACCOUNT_ID), R2_ACCESS_KEY_ID, and "
            "R2_SECRET_ACCESS_KEY (or OBJECTS_* equivalents)"
        )
    env = os.environ.copy()
    env["AWS_ACCESS_KEY_ID"] = access
    env["AWS_SECRET_ACCESS_KEY"] = secret
    env.pop("AWS_SESSION_TOKEN", None)
    env["AWS_DEFAULT_REGION"] = os.environ.get("OBJECTS_S3_REGION") or "auto"
    return endpoint, env


def r2_client(endpoint: str, env: dict[str, str]):
    # Self-hosted runners do not ship the AWS CLI. The e2e action already
    # installs boto3; keep this path on boto3 so --ensure does not FileNotFound.
    import boto3
    from botocore.config import Config as BotoConfig

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=env.get("AWS_DEFAULT_REGION") or "auto",
        aws_access_key_id=env["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=env["AWS_SECRET_ACCESS_KEY"],
        config=BotoConfig(retries={"max_attempts": 8}),
    )


def object_size(endpoint: str, env: dict[str, str]) -> int | None:
    from botocore.exceptions import ClientError

    client = r2_client(endpoint, env)
    try:
        head = client.head_object(Bucket=BUCKET, Key=OBJECT_KEY)
    except ClientError as err:
        code = str(err.response.get("Error", {}).get("Code", ""))
        status = err.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if status == 404 or code in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise SeedError(str(err)) from err
    return int(head["ContentLength"])


def upload(path: Path, endpoint: str, env: dict[str, str]) -> None:
    client = r2_client(endpoint, env)
    client.upload_file(
        str(path),
        BUCKET,
        OBJECT_KEY,
        ExtraArgs={"ContentType": "application/x-ndjson"},
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-upload", action="store_true")
    parser.add_argument(
        "--ensure",
        action="store_true",
        help="upload only when the R2 object is missing or smaller than TARGET_BYTES",
    )
    parser.add_argument("--work-dir", default="/tmp/mfd-large-object-r2")
    args = parser.parse_args(argv)
    work = Path(args.work_dir)
    local = work / OBJECT_NAME
    if args.ensure and not args.skip_upload:
        endpoint, env = r2_env()
        existing = object_size(endpoint, env)
        if existing is not None and existing >= TARGET_BYTES:
            print(
                f"s3://{BUCKET}/{OBJECT_KEY} already {existing} bytes",
                file=sys.stderr,
            )
            return 0
    written = write_jsonl(local, ROW_COUNT, TARGET_BYTES)
    print(f"wrote {ROW_COUNT} rows, {written} bytes to {local}", file=sys.stderr)
    if args.skip_upload:
        return 0
    endpoint, env = r2_env()
    upload(local, endpoint, env)
    print(f"uploaded s3://{BUCKET}/{OBJECT_KEY}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except SeedError as err:
        print(f"seed failed: {err}", file=sys.stderr)
        raise SystemExit(1)
