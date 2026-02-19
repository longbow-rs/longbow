use crate::context::{json_to_lua, lua_to_json, Context};
use crate::error::{LongbowError, Result};
use crate::http::HttpClient;
use crate::strategy::{NextPage, OutputConfig, RateLimitResult, RetryDecision, Strategy};
use mlua::{Function, Lua, RegistryKey, Table, Value};
use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Duration;

/// Endpoint configuration
#[derive(Debug)]
#[non_exhaustive]
pub struct Endpoint {
    pub name: String,
    pub path: String,
    pub params: HashMap<String, serde_json::Value>,
    pub headers: HashMap<String, String>,
    pub map_fn: Option<RegistryKey>,
    pub records_path: Option<String>,
    pub on_complete: Option<RegistryKey>,
}

/// Pipeline configuration built from Lua connector
#[derive(Debug)]
#[non_exhaustive]
pub struct Pipeline {
    pub base_url: Option<String>,
    pub auth: Option<Strategy>,
    pub paginate: Option<Strategy>,
    pub rate_limit: Option<Strategy>,
    pub retry: Option<Strategy>,
    pub output: Option<OutputConfig>,
    pub endpoints: Vec<Endpoint>,
    pub config: serde_json::Value,
    pub state: serde_json::Value,
    pub middleware: Vec<RegistryKey>,
}

impl Pipeline {
    pub fn new(config: serde_json::Value) -> Self {
        Self {
            base_url: None,
            auth: None,
            paginate: None,
            rate_limit: None,
            retry: None,
            output: None,
            endpoints: Vec::new(),
            config,
            state: serde_json::json!({}),
            middleware: Vec::new(),
        }
    }
}

/// Internal storage for pipeline data in Lua registry
const PIPELINE_REGISTRY_KEY: &str = "__longbow_pipeline";

/// Create the pipeline object that gets passed to Lua connectors
pub(crate) fn create_pipeline_userdata(
    lua: &Lua,
    config: serde_json::Value,
) -> mlua::Result<Table> {
    // Create internal storage table in registry
    let storage = lua.create_table()?;
    storage.set("base_url", Value::Nil)?;
    storage.set("auth", Value::Nil)?;
    storage.set("paginate", Value::Nil)?;
    storage.set("rate_limit", Value::Nil)?;
    storage.set("retry", Value::Nil)?;
    storage.set("output", Value::Nil)?;
    storage.set("endpoints", lua.create_table()?)?;
    storage.set("middleware", lua.create_table()?)?;

    lua.set_named_registry_value(PIPELINE_REGISTRY_KEY, storage)?;

    let p = lua.create_table()?;

    // p.base_url(url)
    p.set(
        "base_url",
        lua.create_function(|lua, url: String| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            storage.set("base_url", url)?;
            Ok(())
        })?,
    )?;

    // p.auth(strategy)
    p.set(
        "auth",
        lua.create_function(|lua, value: Value| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            storage.set("auth", value)?;
            Ok(())
        })?,
    )?;

    // p.paginate(strategy)
    p.set(
        "paginate",
        lua.create_function(|lua, value: Value| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            storage.set("paginate", value)?;
            Ok(())
        })?,
    )?;

    // p.rate_limit(strategy)
    p.set(
        "rate_limit",
        lua.create_function(|lua, value: Value| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            storage.set("rate_limit", value)?;
            Ok(())
        })?,
    )?;

    // p.retry(strategy)
    p.set(
        "retry",
        lua.create_function(|lua, value: Value| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            storage.set("retry", value)?;
            Ok(())
        })?,
    )?;

    // p.output(strategy)
    p.set(
        "output",
        lua.create_function(|lua, value: Value| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            storage.set("output", value)?;
            Ok(())
        })?,
    )?;

    // p.use(middleware_fn)
    p.set(
        "use",
        lua.create_function(|lua, func: Function| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            let middleware: Table = storage.get("middleware")?;
            let len = middleware.raw_len();
            middleware.set(len + 1, func)?;
            Ok(())
        })?,
    )?;

    // p.endpoint(name, config)
    p.set(
        "endpoint",
        lua.create_function(|lua, (name, config): (String, Table)| {
            let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;
            let endpoints: Table = storage.get("endpoints")?;
            let len = endpoints.raw_len();

            // Store endpoint config as-is, we'll parse it later
            let endpoint = lua.create_table()?;
            endpoint.set("name", name)?;
            endpoint.set("path", config.get::<String>("path")?)?;
            endpoint.set(
                "params",
                config.get::<Value>("params").unwrap_or(Value::Nil),
            )?;
            endpoint.set(
                "headers",
                config.get::<Value>("headers").unwrap_or(Value::Nil),
            )?;
            endpoint.set("map", config.get::<Value>("map").unwrap_or(Value::Nil))?;
            endpoint.set(
                "records_path",
                config.get::<Value>("records_path").unwrap_or(Value::Nil),
            )?;
            endpoint.set(
                "on_complete",
                config.get::<Value>("on_complete").unwrap_or(Value::Nil),
            )?;

            endpoints.set(len + 1, endpoint)?;
            Ok(())
        })?,
    )?;

    // p.config (read-only table)
    let config_table = json_value_to_table(lua, &config)?;
    p.set("config", config_table)?;

    // p.state (read-write table)
    let state_table = lua.create_table()?;
    p.set("state", state_table)?;

    Ok(p)
}

/// Convert JSON to Lua table (for config)
fn json_value_to_table(lua: &Lua, value: &serde_json::Value) -> mlua::Result<Table> {
    let table = lua.create_table()?;
    if let serde_json::Value::Object(obj) = value {
        for (k, v) in obj {
            let lua_val = json_to_lua(lua, v)?;
            table.set(k.as_str(), lua_val)?;
        }
    }
    Ok(table)
}

/// Extract pipeline from Lua registry storage
fn extract_pipeline(lua: &Lua, config: serde_json::Value) -> Result<Pipeline> {
    let storage: Table = lua.named_registry_value(PIPELINE_REGISTRY_KEY)?;

    let mut pipeline = Pipeline::new(config);

    // Extract base_url
    if let Ok(url) = storage.get::<String>("base_url") {
        pipeline.base_url = Some(url);
    }

    // Extract strategies
    if let Ok(value) = storage.get::<Value>("auth") {
        if value != Value::Nil {
            pipeline.auth = Some(Strategy::from_lua_value(lua, value)?);
        }
    }

    if let Ok(value) = storage.get::<Value>("paginate") {
        if value != Value::Nil {
            pipeline.paginate = Some(Strategy::from_lua_value(lua, value)?);
        }
    }

    if let Ok(value) = storage.get::<Value>("rate_limit") {
        if value != Value::Nil {
            pipeline.rate_limit = Some(Strategy::from_lua_value(lua, value)?);
        }
    }

    if let Ok(value) = storage.get::<Value>("retry") {
        if value != Value::Nil {
            pipeline.retry = Some(Strategy::from_lua_value(lua, value)?);
        }
    }

    if let Ok(value) = storage.get::<Value>("output") {
        if value != Value::Nil {
            let strategy = Strategy::from_lua_value(lua, value)?;
            pipeline.output = OutputConfig::from_strategy(&strategy);
        }
    }

    // Extract endpoints
    let endpoints: Table = storage.get("endpoints")?;
    for pair in endpoints.pairs::<i64, Table>() {
        let (_, ep_table) = pair?;

        let name: String = ep_table.get("name")?;
        let path: String = ep_table.get("path")?;

        // Parse params
        let mut params = HashMap::new();
        if let Ok(params_table) = ep_table.get::<Table>("params") {
            for pair in params_table.pairs::<String, Value>() {
                let (k, v) = pair?;
                let json_val = lua_to_json(lua, v)?;
                params.insert(k, json_val);
            }
        }

        // Parse headers
        let mut headers = HashMap::new();
        if let Ok(headers_table) = ep_table.get::<Table>("headers") {
            for pair in headers_table.pairs::<String, String>() {
                let (k, v) = pair?;
                headers.insert(k, v);
            }
        }

        // Store map function
        let map_fn = if let Ok(f) = ep_table.get::<Function>("map") {
            Some(lua.create_registry_value(f)?)
        } else {
            None
        };

        // Records path
        let records_path: Option<String> = ep_table.get("records_path").ok();

        // on_complete
        let on_complete = if let Ok(f) = ep_table.get::<Function>("on_complete") {
            Some(lua.create_registry_value(f)?)
        } else {
            None
        };

        pipeline.endpoints.push(Endpoint {
            name,
            path,
            params,
            headers,
            map_fn,
            records_path,
            on_complete,
        });
    }

    // Extract middleware
    let middleware: Table = storage.get("middleware")?;
    for pair in middleware.pairs::<i64, Function>() {
        let (_, f) = pair?;
        pipeline.middleware.push(lua.create_registry_value(f)?);
    }

    Ok(pipeline)
}

/// Load and execute a connector file, returning the built pipeline
pub fn load_connector(lua: &Lua, path: &str, config: serde_json::Value) -> Result<Pipeline> {
    let p = create_pipeline_userdata(lua, config.clone())?;

    // Load and execute the connector file
    let code = std::fs::read_to_string(path)?;
    let connector_fn: Function = lua.load(&code).eval()?;

    // Call the connector function with the pipeline object
    connector_fn.call::<()>(p)?;

    // Extract the built pipeline from registry
    extract_pipeline(lua, config)
}

/// Execute the pipeline
pub async fn execute(pipeline: &Pipeline, lua: &Lua, http: &HttpClient) -> Result<()> {
    let base_url = pipeline.base_url.as_ref().ok_or(LongbowError::NoBaseUrl)?;

    let output_config = pipeline.output.as_ref().ok_or(LongbowError::NoOutput)?;

    // Create output directory if needed
    std::fs::create_dir_all(&output_config.path)?;

    for endpoint in &pipeline.endpoints {
        println!("Syncing endpoint: {}", endpoint.name);

        let mut ctx = Context::new(
            base_url,
            &endpoint.name,
            &endpoint.path,
            pipeline.config.clone(),
        );

        // Add endpoint params
        for (k, v) in &endpoint.params {
            ctx.params.insert(k.clone(), v.clone());
        }

        // Add endpoint headers
        for (k, v) in &endpoint.headers {
            ctx.headers.insert(k.clone(), v.clone());
        }

        // Apply auth strategy
        apply_auth(lua, &pipeline.auth, &mut ctx)?;

        // Collect all records for this endpoint
        let mut all_records: Vec<serde_json::Value> = Vec::new();
        let mut page_count = 0;

        loop {
            page_count += 1;
            println!("  Fetching page {}...", page_count);

            // Fetch with retry
            fetch_with_retry(http, &mut ctx, &pipeline.retry, lua).await?;

            // Extract records
            let records = extract_records(&ctx, &endpoint.records_path)?;
            println!("    Got {} records", records.len());

            // Apply map function if present
            let mapped = if let Some(map_key) = &endpoint.map_fn {
                apply_map(lua, map_key, records)?
            } else {
                records
            };

            all_records.extend(mapped);

            // Check pagination
            let next_page = call_paginate_strategy(lua, &pipeline.paginate, &ctx)?;
            match next_page {
                NextPage::Url(url) => {
                    ctx.url = url;
                    ctx.params.clear(); // URL includes params
                }
                NextPage::Params(params) => {
                    for (k, v) in params {
                        ctx.params.insert(k, v);
                    }
                }
                NextPage::Stop => break,
            }

            // Apply rate limiting
            let rate_limit_result = call_rate_limit_strategy(lua, &pipeline.rate_limit, &ctx)?;
            if rate_limit_result.wait_ms > 0 {
                println!("    Rate limit: waiting {}ms", rate_limit_result.wait_ms);
                tokio::time::sleep(Duration::from_millis(rate_limit_result.wait_ms)).await;
            }
        }

        println!(
            "  Endpoint {} complete: {} total records",
            endpoint.name,
            all_records.len()
        );

        // Write output
        write_output(output_config, &endpoint.name, &all_records)?;
    }

    Ok(())
}

/// Apply authentication strategy
fn apply_auth(lua: &Lua, auth: &Option<Strategy>, ctx: &mut Context) -> Result<()> {
    let Some(strategy) = auth else {
        return Ok(());
    };

    match strategy {
        Strategy::BuiltIn { name, params } => match name.as_str() {
            "auth.bearer" => {
                let token = params
                    .get("token")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        LongbowError::StrategyError("bearer: missing token".to_string())
                    })?;
                ctx.headers
                    .insert("Authorization".to_string(), format!("Bearer {}", token));
            }
            "auth.basic" => {
                let user = params.get("user").and_then(|v| v.as_str()).ok_or_else(|| {
                    LongbowError::StrategyError("basic: missing user".to_string())
                })?;
                let pass = params.get("pass").and_then(|v| v.as_str()).ok_or_else(|| {
                    LongbowError::StrategyError("basic: missing pass".to_string())
                })?;
                let encoded = base64::Engine::encode(
                    &base64::engine::general_purpose::STANDARD,
                    format!("{}:{}", user, pass),
                );
                ctx.headers
                    .insert("Authorization".to_string(), format!("Basic {}", encoded));
            }
            "auth.header" => {
                let name = params.get("name").and_then(|v| v.as_str()).ok_or_else(|| {
                    LongbowError::StrategyError("header: missing name".to_string())
                })?;
                let value = params
                    .get("value")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        LongbowError::StrategyError("header: missing value".to_string())
                    })?;
                ctx.headers.insert(name.to_string(), value.to_string());
            }
            _ => {
                return Err(LongbowError::StrategyError(format!(
                    "Unknown auth strategy: {}",
                    name
                )))
            }
        },
        Strategy::Custom(key) => {
            let func: Function = lua.registry_value(key)?;
            // Create a Lua context table for the function
            let ctx_table = create_ctx_table(lua, ctx)?;
            func.call::<()>(ctx_table.clone())?;
            // Read back any mutations
            read_ctx_mutations(lua, &ctx_table, ctx)?;
        }
    }

    Ok(())
}

/// Fetch with retry logic
async fn fetch_with_retry(
    http: &HttpClient,
    ctx: &mut Context,
    retry: &Option<Strategy>,
    lua: &Lua,
) -> Result<()> {
    let mut attempt = 1u32;

    loop {
        let result = http.fetch(ctx).await;

        // Check if successful
        let success = match &result {
            Ok(()) => {
                let status = ctx.response.as_ref().map(|r| r.status).unwrap_or(0);
                status < 400
            }
            Err(_) => false,
        };

        if success {
            return Ok(());
        }

        // Get retry decision
        let decision = call_retry_strategy(lua, retry, ctx, attempt)?;

        if decision.retry {
            println!(
                "    Retry attempt {} after {}ms",
                attempt + 1,
                decision.wait_ms
            );
            tokio::time::sleep(Duration::from_millis(decision.wait_ms)).await;
            attempt += 1;
        } else {
            // Return the error
            return match result {
                Err(e) => Err(e),
                Ok(()) => {
                    let status = ctx.response.as_ref().map(|r| r.status).unwrap_or(0);
                    Err(LongbowError::HttpError {
                        status,
                        endpoint: ctx.endpoint_name.clone(),
                        attempt,
                    })
                }
            };
        }
    }
}

/// Call retry strategy
fn call_retry_strategy(
    lua: &Lua,
    retry: &Option<Strategy>,
    ctx: &Context,
    attempt: u32,
) -> Result<RetryDecision> {
    let Some(strategy) = retry else {
        // No retry strategy = don't retry
        return Ok(RetryDecision::default());
    };

    match strategy {
        Strategy::BuiltIn { name, params } => {
            let max_attempts = params
                .get("max_attempts")
                .and_then(|v| v.as_i64())
                .unwrap_or(3) as u32;

            if attempt >= max_attempts {
                return Ok(RetryDecision::default());
            }

            match name.as_str() {
                "retry.exponential" => {
                    let base_delay = params
                        .get("base_delay")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(1000) as u64;
                    let max_delay = params
                        .get("max_delay")
                        .and_then(|v| v.as_i64())
                        .unwrap_or(30000) as u64;

                    let wait_ms = (base_delay * 2u64.pow(attempt - 1)).min(max_delay);
                    Ok(RetryDecision {
                        retry: true,
                        wait_ms,
                    })
                }
                "retry.fixed" => {
                    let delay = params.get("delay").and_then(|v| v.as_i64()).unwrap_or(1000) as u64;
                    Ok(RetryDecision {
                        retry: true,
                        wait_ms: delay,
                    })
                }
                _ => Ok(RetryDecision::default()),
            }
        }
        Strategy::Custom(key) => {
            let func: Function = lua.registry_value(key)?;
            let ctx_table = create_ctx_table(lua, ctx)?;
            let result: Table = func.call((ctx_table, attempt))?;

            let retry = result.get::<bool>("retry").unwrap_or(false);
            let wait_ms = result.get::<u64>("wait").unwrap_or(0);

            Ok(RetryDecision { retry, wait_ms })
        }
    }
}

/// Call pagination strategy
fn call_paginate_strategy(
    lua: &Lua,
    paginate: &Option<Strategy>,
    ctx: &Context,
) -> Result<NextPage> {
    let Some(strategy) = paginate else {
        return Ok(NextPage::Stop);
    };

    match strategy {
        Strategy::BuiltIn { name, params } => match name.as_str() {
            "paginate.link_header" => {
                // Parse Link header for rel="next"
                if let Some(response) = &ctx.response {
                    if let Some(link) = response
                        .headers
                        .get("link")
                        .or(response.headers.get("Link"))
                    {
                        // Parse: <url>; rel="next"
                        static RE: LazyLock<regex::Regex> = LazyLock::new(|| {
                            regex::Regex::new(r#"<([^>]+)>;\s*rel="next""#).unwrap()
                        });
                        if let Some(caps) = RE.captures(link) {
                            if let Some(url) = caps.get(1) {
                                return Ok(NextPage::Url(url.as_str().to_string()));
                            }
                        }
                    }
                }
                Ok(NextPage::Stop)
            }
            "paginate.cursor" => {
                let path = params.get("path").and_then(|v| v.as_str()).ok_or_else(|| {
                    LongbowError::StrategyError("cursor: missing path".to_string())
                })?;
                let param_name = params
                    .get("param")
                    .and_then(|v| v.as_str())
                    .unwrap_or("cursor");

                if let Some(response) = &ctx.response {
                    if let Some(cursor) = get_json_path(&response.body, path) {
                        if let Some(cursor_str) = cursor.as_str() {
                            if !cursor_str.is_empty() {
                                let mut params = serde_json::Map::new();
                                params.insert(
                                    param_name.to_string(),
                                    serde_json::Value::String(cursor_str.to_string()),
                                );
                                return Ok(NextPage::Params(params));
                            }
                        }
                    }
                }
                Ok(NextPage::Stop)
            }
            "paginate.offset" => {
                let param = params
                    .get("param")
                    .and_then(|v| v.as_str())
                    .unwrap_or("page");

                // Get current page from ctx.params
                let current_page = ctx.params.get(param).and_then(|v| v.as_i64()).unwrap_or(1);

                // Check if we got any records (if not, stop)
                if let Some(response) = &ctx.response {
                    if let serde_json::Value::Array(arr) = &response.body {
                        if arr.is_empty() {
                            return Ok(NextPage::Stop);
                        }
                    }
                }

                let mut params = serde_json::Map::new();
                params.insert(
                    param.to_string(),
                    serde_json::Value::Number((current_page + 1).into()),
                );
                Ok(NextPage::Params(params))
            }
            _ => Ok(NextPage::Stop),
        },
        Strategy::Custom(key) => {
            let func: Function = lua.registry_value(key)?;
            let ctx_table = create_ctx_table(lua, ctx)?;
            let result: Value = func.call(ctx_table)?;

            match result {
                Value::Nil => Ok(NextPage::Stop),
                Value::Table(t) => {
                    if let Ok(url) = t.get::<String>("url") {
                        Ok(NextPage::Url(url))
                    } else if let Ok(params_table) = t.get::<Table>("params") {
                        let mut params = serde_json::Map::new();
                        for pair in params_table.pairs::<String, Value>() {
                            let (k, v) = pair?;
                            params.insert(k, lua_to_json(lua, v)?);
                        }
                        Ok(NextPage::Params(params))
                    } else {
                        Ok(NextPage::Stop)
                    }
                }
                _ => Ok(NextPage::Stop),
            }
        }
    }
}

/// Call rate limit strategy
fn call_rate_limit_strategy(
    lua: &Lua,
    rate_limit: &Option<Strategy>,
    ctx: &Context,
) -> Result<RateLimitResult> {
    let Some(strategy) = rate_limit else {
        return Ok(RateLimitResult::default());
    };

    match strategy {
        Strategy::BuiltIn { name, params } => match name.as_str() {
            "rate_limit.header" => {
                let remaining_header = params
                    .get("remaining")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| {
                        LongbowError::StrategyError(
                            "rate_limit.header: missing remaining".to_string(),
                        )
                    })?;
                let reset_header =
                    params
                        .get("reset")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| {
                            LongbowError::StrategyError(
                                "rate_limit.header: missing reset".to_string(),
                            )
                        })?;
                let threshold = params
                    .get("threshold")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(10);

                if let Some(response) = &ctx.response {
                    let remaining: i64 = response
                        .headers
                        .get(remaining_header)
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(100);
                    let reset: i64 = response
                        .headers
                        .get(reset_header)
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);

                    if remaining < threshold {
                        let now = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_secs() as i64;
                        let wait_secs = (reset - now).max(0);
                        return Ok(RateLimitResult {
                            wait_ms: (wait_secs * 1000) as u64,
                        });
                    }
                }
                Ok(RateLimitResult::default())
            }
            "rate_limit.fixed" => {
                let delay = params.get("delay").and_then(|v| v.as_i64()).unwrap_or(100) as u64;
                Ok(RateLimitResult { wait_ms: delay })
            }
            _ => Ok(RateLimitResult::default()),
        },
        Strategy::Custom(key) => {
            let func: Function = lua.registry_value(key)?;
            let ctx_table = create_ctx_table(lua, ctx)?;
            let result: Table = func.call(ctx_table)?;
            let wait_ms = result.get::<u64>("wait").unwrap_or(0);
            Ok(RateLimitResult { wait_ms })
        }
    }
}

/// Extract records from response body
fn extract_records(ctx: &Context, path: &Option<String>) -> Result<Vec<serde_json::Value>> {
    let body = ctx
        .response
        .as_ref()
        .map(|r| &r.body)
        .ok_or_else(|| LongbowError::StrategyError("No response body".to_string()))?;

    let target = match path {
        Some(p) => get_json_path(body, p).ok_or_else(|| LongbowError::PathNotFound(p.clone()))?,
        None => body,
    };

    match target {
        serde_json::Value::Array(arr) => Ok(arr.clone()),
        other => Ok(vec![other.clone()]),
    }
}

/// Apply map function to records
fn apply_map(
    lua: &Lua,
    map_key: &RegistryKey,
    records: Vec<serde_json::Value>,
) -> Result<Vec<serde_json::Value>> {
    let func: Function = lua.registry_value(map_key)?;
    let mut mapped = Vec::new();

    for record in records {
        let lua_record = json_to_lua(lua, &record)?;
        let result: Value = func.call(lua_record)?;
        let json_result = lua_to_json(lua, result)?;
        mapped.push(json_result);
    }

    Ok(mapped)
}

/// Write output to file
fn write_output(
    config: &OutputConfig,
    endpoint_name: &str,
    records: &[serde_json::Value],
) -> Result<()> {
    use crate::strategy::OutputFormat;
    use std::io::Write;

    match config.format {
        OutputFormat::Jsonl => {
            let path = format!("{}/{}.jsonl", config.path, endpoint_name);
            let mut file = std::fs::File::create(&path)?;
            for record in records {
                writeln!(file, "{}", serde_json::to_string(record)?)?;
            }
            println!("  Wrote {} records to {}", records.len(), path);
        }
        OutputFormat::Parquet => {
            let path = format!("{}/{}.parquet", config.path, endpoint_name);
            crate::parquet::write_parquet(&path, records)?;
            println!("  Wrote {} records to {}", records.len(), path);
        }
    }

    Ok(())
}

/// Get a value from JSON using dot notation path
fn get_json_path<'a>(value: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let mut current = value;
    for segment in path.split('.') {
        current = current.get(segment)?;
    }
    Some(current)
}

/// Create a Lua table representing the context for custom strategy functions
fn create_ctx_table(lua: &Lua, ctx: &Context) -> mlua::Result<Table> {
    let table = lua.create_table()?;

    table.set("url", ctx.url.clone())?;
    table.set("method", ctx.method.clone())?;
    table.set("endpoint_name", ctx.endpoint_name.clone())?;
    table.set("endpoint_path", ctx.endpoint_path.clone())?;

    // Headers table
    let headers = lua.create_table()?;
    for (k, v) in &ctx.headers {
        headers.set(k.as_str(), v.as_str())?;
    }
    table.set("headers", headers)?;

    // Params table
    let params = lua.create_table()?;
    for (k, v) in &ctx.params {
        params.set(k.as_str(), json_to_lua(lua, v)?)?;
    }
    table.set("params", params)?;

    // Response (if available)
    if let Some(response) = &ctx.response {
        let resp_table = lua.create_table()?;
        resp_table.set("status", response.status)?;

        let resp_headers = lua.create_table()?;
        for (k, v) in &response.headers {
            resp_headers.set(k.as_str(), v.as_str())?;
        }
        resp_table.set("headers", resp_headers)?;

        resp_table.set("body", json_to_lua(lua, &response.body)?)?;
        table.set("response", resp_table)?;
    }

    // Config
    table.set("config", json_to_lua(lua, &ctx.config)?)?;

    Ok(table)
}

/// Read back mutations from ctx table to Context struct
fn read_ctx_mutations(lua: &Lua, table: &Table, ctx: &mut Context) -> mlua::Result<()> {
    // Read headers
    if let Ok(headers) = table.get::<Table>("headers") {
        ctx.headers.clear();
        for pair in headers.pairs::<String, String>() {
            let (k, v) = pair?;
            ctx.headers.insert(k, v);
        }
    }

    // Read params
    if let Ok(params) = table.get::<Table>("params") {
        ctx.params.clear();
        for pair in params.pairs::<String, Value>() {
            let (k, v) = pair?;
            ctx.params.insert(k, lua_to_json(lua, v)?);
        }
    }

    Ok(())
}
