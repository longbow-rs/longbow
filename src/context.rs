use mlua::{Lua, Result as LuaResult, UserData, UserDataFields, UserDataMethods, Value};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// HTTP Response data
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Response {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: serde_json::Value,
}

/// Context object that flows through the pipeline
#[derive(Debug, Clone)]
pub struct Context {
    // Request (mutable before fetch)
    pub url: String,
    pub method: String,
    pub headers: HashMap<String, String>,
    pub params: HashMap<String, serde_json::Value>,

    // Response (available after fetch)
    pub response: Option<Response>,

    // Metadata
    pub endpoint_name: String,
    pub endpoint_path: String,
    pub config: serde_json::Value,
}

impl Context {
    pub fn new(
        base_url: &str,
        endpoint_name: &str,
        endpoint_path: &str,
        config: serde_json::Value,
    ) -> Self {
        Self {
            url: format!("{}{}", base_url, endpoint_path),
            method: "GET".to_string(),
            headers: HashMap::new(),
            params: HashMap::new(),
            response: None,
            endpoint_name: endpoint_name.to_string(),
            endpoint_path: endpoint_path.to_string(),
            config,
        }
    }
}

impl UserData for Context {
    fn add_fields<F: UserDataFields<Self>>(fields: &mut F) {
        fields.add_field_method_get("url", |_, this| Ok(this.url.clone()));
        fields.add_field_method_set("url", |_, this, val: String| {
            this.url = val;
            Ok(())
        });

        fields.add_field_method_get("method", |_, this| Ok(this.method.clone()));
        fields.add_field_method_set("method", |_, this, val: String| {
            this.method = val;
            Ok(())
        });

        fields.add_field_method_get("endpoint_name", |_, this| Ok(this.endpoint_name.clone()));
        fields.add_field_method_get("endpoint_path", |_, this| Ok(this.endpoint_path.clone()));
    }

    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        // Headers access
        methods.add_method("get_header", |_, this, key: String| {
            Ok(this.headers.get(&key).cloned())
        });

        methods.add_method_mut("set_header", |_, this, (key, value): (String, String)| {
            this.headers.insert(key, value);
            Ok(())
        });

        // Params access
        methods.add_method("get_param", |lua, this, key: String| {
            match this.params.get(&key) {
                Some(v) => json_to_lua(lua, v),
                None => Ok(Value::Nil),
            }
        });

        methods.add_method_mut("set_param", |lua, this, (key, value): (String, Value)| {
            let json_val = lua_to_json(lua, value)?;
            this.params.insert(key, json_val);
            Ok(())
        });

        // Response access (read-only)
        methods.add_method("response_status", |_, this, ()| {
            Ok(this.response.as_ref().map(|r| r.status))
        });

        methods.add_method("response_header", |_, this, key: String| {
            Ok(this
                .response
                .as_ref()
                .and_then(|r| r.headers.get(&key).cloned()))
        });

        methods.add_method("response_body", |lua, this, ()| match &this.response {
            Some(r) => json_to_lua(lua, &r.body),
            None => Ok(Value::Nil),
        });

        // Config access (read-only)
        methods.add_method("get_config", |lua, this, key: String| {
            match this.config.get(&key) {
                Some(v) => json_to_lua(lua, v),
                None => Ok(Value::Nil),
            }
        });
    }
}

/// Wrapper for Response to expose to Lua
pub struct LuaResponse(pub Response);

impl UserData for LuaResponse {
    fn add_fields<F: UserDataFields<Self>>(fields: &mut F) {
        fields.add_field_method_get("status", |_, this| Ok(this.0.status));
    }

    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_method("header", |_, this, key: String| {
            Ok(this.0.headers.get(&key).cloned())
        });

        methods.add_method("body", |lua, this, ()| json_to_lua(lua, &this.0.body));
    }
}

/// Convert JSON value to Lua value
pub(crate) fn json_to_lua(lua: &Lua, value: &serde_json::Value) -> LuaResult<Value> {
    match value {
        serde_json::Value::Null => Ok(Value::Nil),
        serde_json::Value::Bool(b) => Ok(Value::Boolean(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::Integer(i))
            } else if let Some(f) = n.as_f64() {
                Ok(Value::Number(f))
            } else {
                Ok(Value::Nil)
            }
        }
        serde_json::Value::String(s) => Ok(Value::String(lua.create_string(s)?)),
        serde_json::Value::Array(arr) => {
            let table = lua.create_table()?;
            for (i, v) in arr.iter().enumerate() {
                table.set(i + 1, json_to_lua(lua, v)?)?;
            }
            Ok(Value::Table(table))
        }
        serde_json::Value::Object(obj) => {
            let table = lua.create_table()?;
            for (k, v) in obj {
                table.set(k.as_str(), json_to_lua(lua, v)?)?;
            }
            Ok(Value::Table(table))
        }
    }
}

/// Convert Lua value to JSON value
#[allow(clippy::only_used_in_recursion)]
pub(crate) fn lua_to_json(lua: &Lua, value: Value) -> LuaResult<serde_json::Value> {
    match value {
        Value::Nil => Ok(serde_json::Value::Null),
        Value::Boolean(b) => Ok(serde_json::Value::Bool(b)),
        Value::Integer(i) => Ok(serde_json::Value::Number(i.into())),
        Value::Number(f) => Ok(serde_json::json!(f)),
        Value::String(s) => Ok(serde_json::Value::String(s.to_str()?.to_string())),
        Value::Table(t) => {
            // Check if it's an array (sequential integer keys starting at 1)
            let len = t.raw_len();
            if len > 0 {
                // Assume array
                let mut arr = Vec::new();
                for i in 1..=len {
                    let v: Value = t.get(i)?;
                    arr.push(lua_to_json(lua, v)?);
                }
                Ok(serde_json::Value::Array(arr))
            } else {
                // Object
                let mut obj = serde_json::Map::new();
                for pair in t.pairs::<String, Value>() {
                    let (k, v) = pair?;
                    obj.insert(k, lua_to_json(lua, v)?);
                }
                Ok(serde_json::Value::Object(obj))
            }
        }
        _ => Ok(serde_json::Value::Null),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_context_creation() {
        let ctx = Context::new(
            "https://api.example.com",
            "users",
            "/users",
            serde_json::json!({"token": "abc123"}),
        );
        assert_eq!(ctx.url, "https://api.example.com/users");
        assert_eq!(ctx.method, "GET");
        assert_eq!(ctx.endpoint_name, "users");
    }
}
