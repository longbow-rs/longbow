# Avon v1 Specification

## Philosophy

**Code is the escape hatch.**

Every built-in strategy is a convenience. When it doesn't fit, you write a function. The function has the same shape as what the built-in produces. You never hit a wall.

```lua
-- Built-in
p.auth(auth.bearer(token))

-- Custom (same result)
p.auth(function(ctx)
    ctx.headers["Authorization"] = "Bearer " .. token
end)
```

## Core Concepts

### Strategies vs Middleware

| Type | Purpose | Example |
|------|---------|---------|
| **Strategies** | Configure sync behavior | Auth, pagination, rate limiting |
| **Middleware** | Per-request hooks | Logging, metrics, custom headers |

Strategies are **what** to do. Middleware is **also** doing something on every request.

### Execution Model

```
for each endpoint:
    apply auth strategy (once at start, or per-request)
    loop:
        build request
        run middleware chain (before)
        fetch
        run middleware chain (after)
        extract records
        apply map function
        emit to output
        check pagination → continue or break
        apply rate limit strategy (wait if needed)
```

---

## Lua API

### The Pipeline Object

Every connector is a function that receives a pipeline object:

```lua
return function(p)
    -- configure strategies
    -- define endpoints
end
```

### Strategies

#### `p.auth(strategy | function)`

How to authenticate requests.

```lua
-- Built-in: Bearer token
p.auth(auth.bearer(p.config.token))

-- Built-in: Basic auth
p.auth(auth.basic(p.config.username, p.config.password))

-- Custom: Apply auth however you want
p.auth(function(ctx)
    ctx.headers["Authorization"] = "token " .. p.config.token
    ctx.headers["X-Custom-Header"] = "value"
end)
```

**Contract:** Function receives `ctx`, mutates `ctx.headers` or `ctx.params`.

---

#### `p.paginate(strategy | function)`

How to get the next page.

```lua
-- Built-in: Link header (GitHub style)
p.paginate(paginate.link_header())

-- Built-in: Cursor in response body
p.paginate(paginate.cursor({ path = "meta.next_cursor" }))

-- Built-in: Offset
p.paginate(paginate.offset({ param = "page", start = 1 }))

-- Custom: Parse however you want
p.paginate(function(ctx)
    local next_url = ctx.response.headers["Link"]:match('<([^>]+)>; rel="next"')
    if next_url then
        return { url = next_url }
    end
    return nil  -- nil means stop
end)
```

**Contract:** Function receives `ctx` after response, returns `{ url = "..." }` or `{ params = { ... } }` for next page, or `nil` to stop.

---

#### `p.rate_limit(strategy | function)`

How to handle rate limits.

```lua
-- Built-in: Read from response headers
p.rate_limit(rate_limit.header({
    remaining = "X-RateLimit-Remaining",
    reset = "X-RateLimit-Reset",
}))

-- Built-in: Fixed delay
p.rate_limit(rate_limit.fixed({ delay = 100 }))  -- ms between requests

-- Custom
p.rate_limit(function(ctx)
    local remaining = tonumber(ctx.response.headers["X-RateLimit-Remaining"])
    local reset = tonumber(ctx.response.headers["X-RateLimit-Reset"])
    
    if remaining < 10 then
        local wait = reset - os.time()
        return { wait = wait * 1000 }  -- ms
    end
    return { wait = 0 }
end)
```

**Contract:** Function receives `ctx` after response, returns `{ wait = ms }`.

---

#### `p.output(strategy)`

Where to write records.

```lua
-- Parquet files
p.output(output.parquet({
    path = p.config.output_path,
}))

-- JSON lines (for debugging)
p.output(output.jsonl({
    path = "./debug/",
}))
```

For v1, output strategies are built-in only (Parquet requires Rust implementation).

---

### Endpoints

#### `p.endpoint(name, config)`

What to fetch.

```lua
p.endpoint("repos", {
    path = "/user/repos",
    params = {
        per_page = 100,
        sort = "updated",
    },
    map = function(repo)
        return {
            id = repo.id,
            name = repo.full_name,
            stars = repo.stargazers_count,
            updated_at = repo.updated_at,
        }
    end,
})
```

**Config fields:**

| Field | Type | Description |
|-------|------|-------------|
| `path` | string | URL path (appended to base_url) |
| `params` | table | Query parameters |
| `headers` | table | Additional headers for this endpoint |
| `map` | function | Transform each record |
| `records_path` | string | JSON path to array of records (default: root) |

---

### Middleware

#### `p.use(function)`

Per-request hooks. Runs in order, wrapping the fetch.

```lua
p.use(function(ctx, next)
    print("Fetching: " .. ctx.url)
    local start = os.clock()
    
    next(ctx)  -- do the fetch
    
    print("Done in " .. (os.clock() - start) .. "s")
end)
```

**Contract:** Function receives `ctx` and `next`. Must call `next(ctx)` to continue.

---

### Configuration

#### `p.config`

Accessed via `p.config`. Values come from the YAML config file.

```lua
p.auth(auth.bearer(p.config.token))
p.endpoint("repos", {
    path = "/users/" .. p.config.username .. "/repos",
})
```

#### `p.base_url`

Set the base URL for all requests.

```lua
p.base_url("https://api.github.com")
```

---

## Context Object

The `ctx` object flows through the pipeline:

```lua
ctx = {
    -- Request (mutable before fetch)
    url = "https://api.github.com/user/repos",
    method = "GET",
    headers = {},
    params = {},
    
    -- Response (available after fetch)
    response = {
        status = 200,
        headers = {},
        body = {},  -- parsed JSON
    },
    
    -- Config (read-only)
    config = {},
    
    -- Current endpoint info
    endpoint = {
        name = "repos",
        path = "/user/repos",
    },
}
```

---

## State (v1: Simple)

For v1, state is file-based and manual:

```lua
p.state({
    path = "./state/" .. p.config.state_file,
})
```

State is a Lua table, loaded at start, saved after each endpoint completes:

```lua
p.endpoint("repos", {
    path = "/user/repos",
    params = {
        since = p.state.repos_last_updated or "2020-01-01",
    },
    on_complete = function(ctx, records)
        if #records > 0 then
            p.state.repos_last_updated = records[#records].updated_at
        end
    end,
})
```

---

## GitHub Connector Example

```lua
-- connectors/github.lua

return function(p)
    p.base_url("https://api.github.com")
    
    -- Auth: GitHub expects "token xxx" not "Bearer xxx"
    p.auth(function(ctx)
        ctx.headers["Authorization"] = "token " .. p.config.token
        ctx.headers["Accept"] = "application/vnd.github.v3+json"
    end)
    
    -- Pagination: GitHub uses Link headers
    p.paginate(paginate.link_header())
    
    -- Rate limiting: GitHub returns these headers
    p.rate_limit(rate_limit.header({
        remaining = "X-RateLimit-Remaining",
        reset = "X-RateLimit-Reset",
        threshold = 10,  -- start waiting when remaining < 10
    }))
    
    -- Output
    p.output(output.parquet({
        path = p.config.output_path,
    }))
    
    -- Endpoints
    p.endpoint("repos", {
        path = "/user/repos",
        params = {
            per_page = 100,
            type = "all",
        },
        map = function(r)
            return {
                id = r.id,
                name = r.full_name,
                description = r.description,
                stars = r.stargazers_count,
                forks = r.forks_count,
                language = r.language,
                created_at = r.created_at,
                updated_at = r.updated_at,
            }
        end,
    })
    
    p.endpoint("starred", {
        path = "/user/starred",
        params = { per_page = 100 },
        map = function(r)
            return {
                id = r.id,
                name = r.full_name,
                description = r.description,
                stars = r.stargazers_count,
            }
        end,
    })
end
```

**Config file:**

```yaml
# config/github.yaml
token: ${GITHUB_TOKEN}
output_path: ./data/github/
```

**Run:**

```bash
avon sync ./connectors/github.lua --config ./config/github.yaml
```

---

## Built-in Strategies (v1)

### Auth

| Name | Usage |
|------|-------|
| `auth.bearer(token)` | `Authorization: Bearer {token}` |
| `auth.basic(user, pass)` | `Authorization: Basic {base64}` |
| `auth.header(name, value)` | Custom header |

### Pagination

| Name | Usage |
|------|-------|
| `paginate.link_header()` | Parse `Link` header for `rel="next"` |
| `paginate.cursor({ path })` | Extract cursor from response body |
| `paginate.offset({ param, start })` | Increment a page/offset param |

### Rate Limit

| Name | Usage |
|------|-------|
| `rate_limit.header({ remaining, reset })` | Read from response headers |
| `rate_limit.fixed({ delay })` | Fixed delay between requests |

### Output

| Name | Usage |
|------|-------|
| `output.parquet({ path })` | Write Parquet files |
| `output.jsonl({ path })` | Write JSON lines |

---

## Rust Implementation

### Crates

```toml
[dependencies]
mlua = { version = "0.9", features = ["lua54", "async", "send"] }
tokio = { version = "1", features = ["full"] }
reqwest = { version = "0.11", features = ["json"] }
serde_json = "1"
parquet = "50"
arrow = "50"
clap = { version = "4", features = ["derive"] }
```

### Architecture

```
src/
├── main.rs           # CLI entry point
├── runtime.rs        # Lua VM setup, strategy registration
├── context.rs        # Context object
├── pipeline.rs       # Execution loop
├── strategies/
│   ├── mod.rs
│   ├── auth.rs       # Built-in auth strategies
│   ├── paginate.rs   # Built-in pagination strategies
│   ├── rate_limit.rs # Built-in rate limit strategies
│   └── output.rs     # Output writers
└── http.rs           # HTTP client wrapper
```

### Key Implementation Notes

1. **Lua VM**: Use `mlua` with async support. Register built-in strategies as Lua globals.

2. **Strategy Execution**: Each strategy slot holds either a Lua function reference or a marker indicating a built-in with params.

3. **Pagination Loop**:

```rust
loop {
    let response = fetch(&ctx).await?;
    ctx.response = response;
    
    let records = extract_records(&ctx, &endpoint.records_path)?;
    let mapped = apply_map(&lua, &endpoint.map_fn, records)?;
    output.write(mapped)?;
    
    let next_page = call_paginate_strategy(&lua, &ctx)?;
    match next_page {
        Some(page) => update_ctx_for_next_page(&mut ctx, page),
        None => break,
    }
    
    let wait = call_rate_limit_strategy(&lua, &ctx)?;
    if wait > 0 {
        tokio::time::sleep(Duration::from_millis(wait)).await;
    }
}
```

4. **Parquet Output**: Buffer records, infer schema from first batch, write row groups.

---

## CLI

```bash
# Run a sync
avon sync <connector.lua> --config <config.yaml>

# Run specific endpoints only
avon sync <connector.lua> --config <config.yaml> --only repos,starred

# Dry run (no output, just print what would be fetched)
avon sync <connector.lua> --config <config.yaml> --dry-run
```

---

## What v1 Does NOT Include

- OAuth2 flows (use pre-fetched tokens)
- Retry strategies (fail fast for now)
- Parent-child resource relationships
- Schema evolution / migration
- Merge / upsert write modes
- Metrics / observability
- Discovery mode
- Parallel endpoint execution

These all matter. But they don't matter if the core loop doesn't feel right.

---

## Success Criteria for v1

1. **GitHub connector works end-to-end**: Token auth → paginated fetch → Parquet output
2. **Escape hatches feel natural**: Custom auth function is obvious, not a workaround
3. **Connector file is readable**: Someone can understand what it does in 30 seconds
4. **Adding an endpoint is one block**: No ceremony, no boilerplate
5. **Single binary, no deps**: `./avon sync` just works