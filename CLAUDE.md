# Longbow

Lua-scripted API sync engine. Rust + mlua + reqwest + arrow/parquet.

## Structure

- `src/pipeline.rs` — Core: `Pipeline`, `Endpoint`, `execute()`, `load_connector()`, `load_connector_from_source()`, `RunResult`/`EndpointResult`
- `src/strategy.rs` — Strategy enum (BuiltIn/Custom), `OutputConfig`, pagination/retry/rate-limit types
- `src/runtime.rs` — Lua runtime setup, registers built-in strategy modules as globals (`auth`, `paginate`, `rate_limit`, `retry`, `output`)
- `src/context.rs` — Request context passed through the pipeline
- `src/http.rs` — HTTP client wrapper
- `src/parquet.rs` — JSON-to-Parquet writer
- `src/config.rs` — TOML config loader with `${ENV_VAR}` substitution
- `src/main.rs` — CLI (`longbow sync`)
- `connectors/` — Example Lua connectors
- `config/` — Example configs

## Commands

```bash
cargo check
cargo fmt --check
cargo clippy
cargo test
cargo build --release
```

## Design

Every built-in strategy can be replaced by a Lua function with the same contract. `execute()` is a pure function: pipeline in, `RunResult` out. The caller decides what to do with the results.
