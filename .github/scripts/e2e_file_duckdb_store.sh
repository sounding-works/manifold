#!/usr/bin/env bash
# File → Duckdb Iceberg e2e with a chosen Manifold Store engine.
# STORE_KIND=fjall (default, unused here) | slatedb-file | slatedb-r2
set -euo pipefail

MFD_BIN="${MFD_BIN:?}"
STORE_KIND="${STORE_KIND:?}"
chmod +x "${MFD_BIN}"
mkdir -p target/release
if [[ -n "${PLUGIN_BINARIES_DIR:-}" ]]; then
  cp "${PLUGIN_BINARIES_DIR}"/* target/release/
  chmod +x target/release/mfd-plugin-*
fi
if ! command -v duckdb >/dev/null 2>&1; then
  curl -fsSL https://install.duckdb.org | sh
  export PATH="${HOME}/.duckdb/cli/latest:${PATH}"
fi
export PATH="${HOME}/.duckdb/cli/latest:${PATH}"
export AWS_EC2_METADATA_DISABLED=true

work="${RUNNER_TEMP:-/tmp}/mfd-file-duckdb-${STORE_KIND}"
mkdir -p "${work}/source" "${work}/warehouse" "${work}/data" "${work}/manifests" "${work}/slatedb"
cp tests/fixtures/formats/people.csv "${work}/source/people.csv"
warehouse_uri="file://${work}/warehouse"

store_yaml=""
case "${STORE_KIND}" in
  slatedb-file)
    store_yaml="$(printf '  store:\n    type: slatedb\n    uri: file://%s/slatedb\n' "${work}")"
    ;;
  slatedb-r2)
    : "${R2_ACCOUNT_ID:?}" "${R2_ACCESS_KEY_ID:?}" "${R2_SECRET_ACCESS_KEY:?}"
    run_id="${GITHUB_RUN_ID:-local}-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
    uri="s3://manifold-e2e-sample-data-output/mfd-store/${run_id}"
    endpoint="https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com"
    store_yaml="$(printf '  store:\n    type: slatedb\n    uri: %s\n    endpoint: %s\n    region: auto\n    path_style: true\n' "${uri}" "${endpoint}")"
    export AWS_ACCESS_KEY_ID="${R2_ACCESS_KEY_ID}"
    export AWS_SECRET_ACCESS_KEY="${R2_SECRET_ACCESS_KEY}"
    export AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-auto}"
    ;;
  *)
    echo "unknown STORE_KIND=${STORE_KIND}" >&2
    exit 1
    ;;
esac

sed \
  -e "s|SOURCE_DIR|${work}/source|" \
  -e "s|WAREHOUSE_URI|${warehouse_uri}|" \
  .github/actions/e2e/file_duckdb_append/mfd.yml \
  > "${work}/mfd.yml"
if [[ -n "${store_yaml}" ]]; then
  python3 - "${work}/mfd.yml" "${store_yaml}" <<'PY'
from pathlib import Path
import sys
path = Path(sys.argv[1])
block = sys.argv[2]
text = path.read_text()
needle = "  mfd_el_storage_mode: local\n"
if needle not in text:
    raise SystemExit("mfd.yml missing mfd_el_storage_mode to inject store")
path.write_text(text.replace(needle, needle + block, 1))
PY
fi

python3 .github/scripts/local_runtime_plugins.py \
  --config "${work}/mfd.yml" \
  --pipeline file_duckdb_append \
  --output-dir "${work}/manifests" \
  --release \
  --skip-cargo-build

export USE_LOCAL_PLUGIN_CODE=1
export SKIPPR_LOCAL_RUNTIME_PLUGIN_MANIFEST_DIR="${work}/manifests"

run_mfd() {
  DATA_DIR="${work}/data" DATA_DIR_MIN_FREE_BYTES=0 DATA_DIR_HIGH_WATERMARK_PCT=0 \
    "${MFD_BIN}" --config "${work}/mfd.yml" "$@"
}

run_mfd sync --log --pipeline file_duckdb_append --once
count="$(duckdb -csv -c "SET unsafe_enable_version_guessing=true; INSTALL iceberg; LOAD iceberg; SELECT count(*) FROM iceberg_scan('${work}/warehouse/bronze/file_duckdb_append');")"
echo "${count}"
echo "${count}" | tail -n 1 | grep -qx '2'

query_count() {
  run_mfd query --plain --sql "SELECT count(*) FROM file_duckdb_append.file_duckdb_append" \
  | python3 -c 'import json,sys; d=next(json.loads(l) for l in reversed(sys.stdin.read().splitlines()) if l.strip().startswith("{") and "\"rows\"" in l); print(d["rows"][0][0])'
}
echo "mfd query count=$(query_count)"
test "$(query_count)" = "2"
printf '%s\n' 'id,name,category' '3,Alan Turing,gamma' > "${work}/source/people_overlap.csv"
echo hold_before_compaction_sink > "${work}/data/test_file_duckdb_append/failpoint"
run_mfd sync --log --pipeline file_duckdb_append --once &
sync_pid=$!
overlap=""
for _ in $(seq 1 60); do
  overlap="$(query_count || true)"
  echo "mfd overlap count=${overlap}"
  if [ "${overlap}" = "3" ]; then
    break
  fi
  sleep 1
done
test "${overlap}" = "3"
ids="$(run_mfd query --plain --sql "SELECT id FROM file_duckdb_append.file_duckdb_append" \
  | python3 -c 'import json,sys; d=next(json.loads(l) for l in reversed(sys.stdin.read().splitlines()) if l.strip().startswith("{") and "\"rows\"" in l); print(len({r[0] for r in d["rows"]}))')"
test "${ids}" = "3"
rm -f "${work}/data/test_file_duckdb_append/failpoint"
wait "${sync_pid}" || true
test "$(query_count)" = "3"
