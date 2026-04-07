use thiserror::Error;

#[derive(Error, Debug)]
#[non_exhaustive]
pub enum LongbowError {
    #[error("HTTP error: status {status} on endpoint '{endpoint}' (attempt {attempt})")]
    HttpError {
        status: u16,
        endpoint: String,
        attempt: u32,
    },

    #[error("Network error: {0}")]
    NetworkError(#[from] reqwest::Error),

    #[error("JSON parse error: {0}")]
    JsonError(#[from] serde_json::Error),

    #[error("Lua error: {0}")]
    LuaError(#[from] mlua::Error),

    #[error("Config error: {0}")]
    ConfigError(String),

    #[error("Path not found in response: {0}")]
    PathNotFound(String),

    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),

    #[error("TOML parse error: {0}")]
    TomlError(#[from] toml::de::Error),

    #[error("TOML serialization error: {0}")]
    TomlSerError(#[from] toml::ser::Error),

    #[error("Arrow error: {0}")]
    ArrowError(#[from] arrow::error::ArrowError),

    #[error("Parquet error: {0}")]
    ParquetError(#[from] parquet::errors::ParquetError),

    #[error("No base URL configured")]
    NoBaseUrl,

    #[error("No output configured")]
    NoOutput,

    #[error("Strategy error: {0}")]
    StrategyError(String),
}

pub type Result<T> = std::result::Result<T, LongbowError>;
