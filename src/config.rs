use crate::error::Result;
use regex::Regex;
use std::env;

/// Load a TOML config file with environment variable substitution.
pub fn load_config(path: &str) -> Result<serde_json::Value> {
    let content = std::fs::read_to_string(path)?;

    // Substitute ${ENV_VAR} patterns
    let substituted = substitute_env_vars(&content);

    let toml_val: toml::Value = toml::from_str(&substituted)?;
    Ok(toml_to_json(toml_val))
}

/// Accept a pre-built JSON config directly (for library usage — no file I/O).
/// Brightflow passes config from SQLite as `serde_json::Value`, so this is a passthrough.
pub fn load_config_from_value(value: serde_json::Value) -> Result<serde_json::Value> {
    Ok(value)
}

/// Substitute ${ENV_VAR} patterns with environment variable values
fn substitute_env_vars(content: &str) -> String {
    let re = Regex::new(r"\$\{([^}]+)\}").unwrap();

    re.replace_all(content, |caps: &regex::Captures| {
        let var_name = &caps[1];
        env::var(var_name).unwrap_or_else(|_| format!("${{{}}}", var_name))
    })
    .to_string()
}

/// Convert TOML value to JSON value
fn toml_to_json(toml_val: toml::Value) -> serde_json::Value {
    match toml_val {
        toml::Value::String(s) => serde_json::Value::String(s),
        toml::Value::Integer(i) => serde_json::Value::Number(i.into()),
        toml::Value::Float(f) => serde_json::json!(f),
        toml::Value::Boolean(b) => serde_json::Value::Bool(b),
        toml::Value::Datetime(dt) => serde_json::Value::String(dt.to_string()),
        toml::Value::Array(arr) => {
            serde_json::Value::Array(arr.into_iter().map(toml_to_json).collect())
        }
        toml::Value::Table(table) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in table {
                obj.insert(k, toml_to_json(v));
            }
            serde_json::Value::Object(obj)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_env_substitution() {
        // SAFETY: Test is single-threaded and env var is cleaned up after use
        unsafe { env::set_var("TEST_TOKEN", "secret123") };
        let content = "token = \"${TEST_TOKEN}\"\nother = \"value\"";
        let result = substitute_env_vars(content);
        assert_eq!(result, "token = \"secret123\"\nother = \"value\"");
        unsafe { env::remove_var("TEST_TOKEN") };
    }

    #[test]
    fn test_missing_env_var() {
        let content = "token = \"${NONEXISTENT_VAR}\"";
        let result = substitute_env_vars(content);
        assert_eq!(result, "token = \"${NONEXISTENT_VAR}\"");
    }

    #[test]
    fn test_load_config_from_value() {
        let val = serde_json::json!({"token": "abc", "owner": "test"});
        let result = load_config_from_value(val.clone()).unwrap();
        assert_eq!(result, val);
    }

    #[test]
    fn test_toml_to_json() {
        let toml_val: toml::Value = toml::from_str(
            r#"
token = "secret"
count = 42
enabled = true
"#,
        )
        .unwrap();
        let json = toml_to_json(toml_val);
        assert_eq!(json["token"], "secret");
        assert_eq!(json["count"], 42);
        assert_eq!(json["enabled"], true);
    }
}
