# Longbow

A Lua-scripted API sync engine. Fetch data from REST APIs with built-in handling for authentication, pagination, rate limiting, and retries — then write to Parquet or JSONL.

## Philosophy

"Code is the escape hatch" — every built-in strategy (auth, pagination, rate limiting, retry) can be replaced by a custom Lua function with the same contract.

## Quick Start

Create a connector (`connector.lua`):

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
    p.output(output.jsonl({ path = p.config.output_path }))

    p.endpoint("repos", {
        path = "/user/repos",
        params = { per_page = 100 },
        map = function(r)
            return { id = r.id, name = r.full_name, stars = r.stargazers_count }
        end,
    })
end
```

Create a config (`config.yaml`):

```yaml
token: ${GITHUB_TOKEN}
output_path: ./data/github/
```

Run it:

```bash
longbow sync connector.lua --config config.yaml
```

## Features

- **Built-in strategies**: Bearer/Basic/header auth, Link header/cursor/offset pagination, header-based/fixed rate limiting, exponential/fixed retry
- **Custom strategies**: Replace any built-in with a Lua function
- **Output formats**: Parquet (Snappy compression) and JSONL
- **Record mapping**: Transform API responses with Lua functions
- **Env var substitution**: Use `${ENV_VAR}` in YAML configs
- **Middleware**: Add request/response hooks via `p.use(fn)`
- **Dry run**: Preview the pipeline without fetching data

## License

MIT
