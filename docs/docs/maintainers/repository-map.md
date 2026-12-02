# Repository Map

This repository is a Cargo workspace with a single host binary and many separately versioned runtime plugin crates.

## Workspace layout

| Path | Responsibility |
|---|---|
| `python/` | PyO3 `mfd` module. Maturin crate wrapping `Session`. Wheel version is the engine git tag (CI stamps `pyproject.toml` / `python/Cargo.toml`; committed files stay a dummy). CI always builds and tests the wheel via `scripts/test-python.sh`. PyPI publish is GitHub OIDC on the same unprefixed engine tags as `publish_mfd`. |
| `crates/mfd-core/` | Shared core logic used by the host and plugin crates. |
| `crates/mfd-query-plan/` | `FlightSqlExec` physical node and ManifoldPhysicalCodec for datafusion-distributed. |
| `src/query_flight/` | Arrow Flight SQL 59.2, live WAL selector, in-process QueryRuntime. |
| `src/sqlrt/` | Local Iceberg∪WAL query planner, Iceberg lake catalog, ManifoldLake REST. |
| `plugins/data_source/*/` | Runtime source plugin crates. Each crate owns its connector implementation and Cargo metadata. |
| `plugins/data_sink/*/` | Runtime sink plugin crates. Each crate owns its connector implementation and Cargo metadata. |
| `plugins/shared/` | Small connector-agnostic helper modules reused by multiple plugin crates. These helpers do not replace direct crate dependencies in the consuming plugins. |
| `tests/` | Host integration tests plus runtime plugin guard tests. |
| `.github/scripts/` | CI and release scripts, including runtime plugin catalog generation, release planning, publishing, and the runtime e2e harness. |
| `.github/actions/e2e/` | Scenario configs and wrappers used by the runtime e2e jobs. |
| `soda/` | Soda assertions used by full runtime e2e validations. |
| `docs/` | MkDocs config, source markdown, and generated site output. |

## Host vs plugin boundary

The important architectural split is:

- `mfd` owns orchestration, WAL indexing, schema state, and Manifold Store (lock: [manifold-store-kv.md](manifold-store-kv.md)).
- Runtime plugins are child processes discovered from published manifests or explicit local manifest overrides.
- Runtime plugins talk to the host over TCP control/data channels, and runtime source plugins never open Manifold Store directly.
- Plugin crates own connector-specific code; the host must not take direct dependencies on connector implementation crates.

## Current plugin source of truth

The plugin catalog is Cargo-driven:

- each runtime plugin crate defines `[package.metadata.mfd-plugin]` in its own `Cargo.toml`
- `.github/scripts/runtime_plugin_catalog.py` reads Cargo metadata and computes per-plugin build checksums from the plugin crate plus `plugins/shared/`
- generated manifests and binaries are published under versioned paths on `install.manifold.soundingworks.uk`

There are no committed runtime manifest templates, and there is no aggregate `mfd-plugin-runtime-link` crate anymore.

## Useful guard rails

When working on architecture boundaries, the highest-value checks are:

- `python3 .github/scripts/check_host_dependency_boundaries.py`
- `cargo test -p mfd --test runtime_plugin_global_guards -- --nocapture`
- `cargo test -p mfd --test runtime_source_plugin_guards -- --nocapture`
- `cargo test -p mfd --test runtime_host_contracts -- --nocapture`
- `cargo check --workspace --exclude mfd-python`
- `python3 .github/scripts/test_python_bindings_ci.py`
- `./scripts/test-python.sh`

These catch most regressions around host/plugin coupling, deleted legacy paths, and source-plugin protocol usage.
