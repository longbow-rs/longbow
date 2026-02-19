use crate::error::Result;
use regex::Regex;
use std::env;

/// Load a YAML config file with environment variable substitution
pub fn load_config(path: &str) -> Result<serde_json::Value> {
    let content = std::fs::read_to_string(path)?;

    // Substitute ${ENV_VAR} patterns
    let substituted = substitute_env_vars(&content);

    // Parse YAML to JSON value
    let yaml: serde_yaml::Value = serde_yaml::from_str(&substituted)?;
    let json = yaml_to_json(yaml);

    Ok(json)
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

/// Convert YAML value to JSON value
fn yaml_to_json(yaml: serde_yaml::Value) -> serde_json::Value {
    match yaml {
        serde_yaml::Value::Null => serde_json::Value::Null,
        serde_yaml::Value::Bool(b) => serde_json::Value::Bool(b),
        serde_yaml::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                serde_json::Value::Number(i.into())
            } else if let Some(f) = n.as_f64() {
                serde_json::json!(f)
            } else {
                serde_json::Value::Null
            }
        }
        serde_yaml::Value::String(s) => serde_json::Value::String(s),
        serde_yaml::Value::Sequence(seq) => {
            serde_json::Value::Array(seq.into_iter().map(yaml_to_json).collect())
        }
        serde_yaml::Value::Mapping(map) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in map {
                if let serde_yaml::Value::String(key) = k {
                    obj.insert(key, yaml_to_json(v));
                }
            }
            serde_json::Value::Object(obj)
        }
        serde_yaml::Value::Tagged(tagged) => yaml_to_json(tagged.value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_env_substitution() {
        // SAFETY: Test is single-threaded and env var is cleaned up after use
        unsafe { env::set_var("TEST_TOKEN", "secret123") };
        let content = "token: ${TEST_TOKEN}\nother: value";
        let result = substitute_env_vars(content);
        assert_eq!(result, "token: secret123\nother: value");
        unsafe { env::remove_var("TEST_TOKEN") };
    }

    #[test]
    fn test_missing_env_var() {
        let content = "token: ${NONEXISTENT_VAR}";
        let result = substitute_env_vars(content);
        assert_eq!(result, "token: ${NONEXISTENT_VAR}");
    }
}
