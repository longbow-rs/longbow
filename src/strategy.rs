use mlua::{Function, Lua, RegistryKey, Result as LuaResult, Table, Value};

/// Represents either a built-in strategy or a custom Lua function
#[derive(Debug)]
#[non_exhaustive]
pub enum Strategy {
    /// Built-in strategy with name and parameters
    BuiltIn {
        name: String,
        params: serde_json::Value,
    },
    /// Custom Lua function stored in registry
    Custom(RegistryKey),
}

impl Strategy {
    /// Try to parse a Lua value as a strategy
    /// Returns BuiltIn if it's a table with __strategy key, Custom if it's a function
    pub fn from_lua_value(lua: &Lua, value: Value) -> LuaResult<Self> {
        match value {
            Value::Table(t) => {
                // Check for __strategy marker
                if let Ok(name) = t.get::<String>("__strategy") {
                    // It's a built-in strategy marker
                    let params = table_to_json(lua, &t)?;
                    Ok(Strategy::BuiltIn { name, params })
                } else {
                    Err(mlua::Error::runtime(
                        "Strategy table must have __strategy field or be a function",
                    ))
                }
            }
            Value::Function(f) => {
                // Store function in registry for later use
                let key = lua.create_registry_value(f)?;
                Ok(Strategy::Custom(key))
            }
            _ => Err(mlua::Error::runtime(
                "Strategy must be a table (built-in) or function (custom)",
            )),
        }
    }

    /// Check if this is a specific built-in strategy
    pub fn is_builtin(&self, name: &str) -> bool {
        matches!(self, Strategy::BuiltIn { name: n, .. } if n == name)
    }

    /// Get the function from registry (for custom strategies)
    pub fn get_function(&self, lua: &Lua) -> LuaResult<Option<Function>> {
        match self {
            Strategy::Custom(key) => {
                let f: Function = lua.registry_value(key)?;
                Ok(Some(f))
            }
            Strategy::BuiltIn { .. } => Ok(None),
        }
    }

    /// Get built-in params
    pub fn get_builtin_params(&self) -> Option<&serde_json::Value> {
        match self {
            Strategy::BuiltIn { params, .. } => Some(params),
            Strategy::Custom(_) => None,
        }
    }

    /// Get built-in name
    pub fn get_builtin_name(&self) -> Option<&str> {
        match self {
            Strategy::BuiltIn { name, .. } => Some(name),
            Strategy::Custom(_) => None,
        }
    }
}

/// Convert a Lua table to JSON (for strategy params)
fn table_to_json(lua: &Lua, table: &Table) -> LuaResult<serde_json::Value> {
    let mut obj = serde_json::Map::new();
    for pair in table.pairs::<String, Value>() {
        let (k, v) = pair?;
        if k == "__strategy" {
            continue; // Skip the marker
        }
        let json_val = value_to_json(lua, v)?;
        obj.insert(k, json_val);
    }
    Ok(serde_json::Value::Object(obj))
}

fn value_to_json(lua: &Lua, value: Value) -> LuaResult<serde_json::Value> {
    match value {
        Value::Nil => Ok(serde_json::Value::Null),
        Value::Boolean(b) => Ok(serde_json::Value::Bool(b)),
        Value::Integer(i) => Ok(serde_json::Value::Number(i.into())),
        Value::Number(f) => Ok(serde_json::json!(f)),
        Value::String(s) => Ok(serde_json::Value::String(s.to_str()?.to_string())),
        Value::Table(t) => table_to_json(lua, &t),
        _ => Ok(serde_json::Value::Null),
    }
}

/// Output configuration (special case - always built-in for v1)
#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct OutputConfig {
    pub format: OutputFormat,
    pub path: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub enum OutputFormat {
    Parquet,
    Jsonl,
}

impl OutputConfig {
    pub fn from_strategy(strategy: &Strategy) -> Option<Self> {
        match strategy {
            Strategy::BuiltIn { name, params } => {
                let path = params.get("path")?.as_str()?.to_string();
                let format = if name == "output.parquet" {
                    OutputFormat::Parquet
                } else if name == "output.jsonl" {
                    OutputFormat::Jsonl
                } else {
                    return None;
                };
                Some(OutputConfig { format, path })
            }
            Strategy::Custom(_) => None,
        }
    }
}

/// Pagination result from strategy
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum NextPage {
    /// Continue with a new URL
    Url(String),
    /// Continue with updated params
    Params(serde_json::Map<String, serde_json::Value>),
    /// Stop pagination
    Stop,
}

/// Retry decision from strategy
#[derive(Debug, Clone, Default)]
pub struct RetryDecision {
    pub retry: bool,
    pub wait_ms: u64,
}

/// Rate limit result from strategy
#[derive(Debug, Clone, Default)]
pub struct RateLimitResult {
    pub wait_ms: u64,
}
