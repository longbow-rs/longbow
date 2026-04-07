# Longbow

A Lua-scripted API sync engine. Fetch data from REST APIs with built-in handling for authentication, pagination, rate limiting, and retries — then write to Parquet or JSONL.

Every built-in strategy can be replaced by a custom Lua function with the same contract. `execute()` is a pure function: config + script in, Parquet files + structured metadata out.

## Two ways to use Longbow

### As a CLI

```bash
cargo install longbow

longbow sync connector.lua --config config.toml
longbow sync connector.lua --config config.toml --dry-run
longbow sync connector.lua --config config.toml --only repos,users
```

Output goes to the configured path: one Parquet (or JSONL) file per endpoint, plus a `result.toml` with sync metadata (row counts, cursors, durations).

### As a library

```rust
use longbow::{config, runtime, pipeline, http};

let lua = runtime::create_lua_runtime()?;
let config = serde_json::json!({
    "token": token,
    "output_path": "./data/",
});

// Load from a Lua string — no temp files needed
let pipeline = pipeline::load_connector_from_source(&lua, lua_source, config)?;

// Or from a file
let pipeline = pipeline::load_connector(&lua, "connector.lua", config)?;

let http = http::HttpClient::new();
let result = pipeline::execute(&pipeline, &lua, &http).await?;

for ep in &result.endpoints {
    println!("{}: {} rows, cursor={:?}", ep.name, ep.rows, ep.cursor_value);
}
```

`execute()` returns a `RunResult` with per-endpoint metadata: row counts, output paths, primary keys, cursor fields, cursor values, and durations. The caller decides what to do with them.

## Writing a connector

A connector is a Lua function that receives a pipeline object `p` and configures it:

```lua
return function(p)
    p.base_url("https://api.github.com")

    p.auth(auth.bearer(p.config.token))
    p.paginate(paginate.link_header())
    p.rate_limit(rate_limit.header({
        remaining = "x-ratelimit-remaining",
        reset = "x-ratelimit-reset",
    }))
    p.retry(retry.exponential({ max_attempts = 3 }))
    p.output(output.parquet({ path = p.config.output_path }))

    p.endpoint("repos", {
        path = "/user/repos",
        params = { per_page = 100 },
        primary_key = {"id"},
        cursor_field = "updated_at",
        map = function(r)
            return { id = r.id, name = r.full_name, stars = r.stargazers_count }
        end,
    })
end
```

Config is a TOML file with `${ENV_VAR}` substitution:

```toml
token = "${GITHUB_TOKEN}"
output_path = "./data/github/"
```

### Endpoints

Each `p.endpoint(name, config)` declares an API endpoint to sync:

```lua
p.endpoint("issues", {
    path = "/repos/owner/repo/issues",
    params = { state = "all", per_page = 100 },
    headers = { ["X-Custom"] = "value" },
    records_path = "items",          -- extract from nested JSON (dot notation)
    primary_key = {"id"},            -- for dedup/merge (default: {"id"})
    cursor_field = "updated_at",     -- track incremental sync position
    map = function(r)                -- transform each record
        return { id = r.id, title = r.title }
    end,
})
```

### Built-in strategies

Every strategy slot accepts either a built-in or a custom Lua function.

**Auth** — `p.auth(strategy)`
- `auth.bearer(token)` — `Authorization: Bearer <token>`
- `auth.basic(user, pass)` — `Authorization: Basic <base64>`
- `auth.header(name, value)` — arbitrary header
- `function(ctx)` — set `ctx.headers` directly

**Pagination** — `p.paginate(strategy)`
- `paginate.link_header()` — follow `Link: <url>; rel="next"` headers
- `paginate.cursor({ path = "meta.next" })` — extract cursor from response JSON
- `paginate.offset({ param = "page" })` — increment a page parameter
- `function(ctx)` — return `{ url = "..." }`, `{ params = {...} }`, or `nil` to stop

**Rate limiting** — `p.rate_limit(strategy)`
- `rate_limit.header({ remaining = "X-RateLimit-Remaining", reset = "X-RateLimit-Reset" })`
- `rate_limit.fixed({ delay = 100 })` — fixed delay between requests
- `function(ctx)` — return `{ wait = ms }`

**Retry** — `p.retry(strategy)`
- `retry.exponential({ max_attempts = 3, base_delay = 1000, max_delay = 30000 })`
- `retry.fixed({ max_attempts = 3, delay = 1000 })`
- `function(ctx, attempt)` — return `{ retry = bool, wait = ms }`

**Output** — `p.output(strategy)`
- `output.parquet({ path = "./data/" })` — Apache Parquet with Snappy compression
- `output.jsonl({ path = "./data/" })` — newline-delimited JSON

## License

MIT
