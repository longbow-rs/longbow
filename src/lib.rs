//! Longbow - A Lua-scripted API sync engine
//!
//! Longbow fetches data from REST APIs, handles auth/pagination/rate-limits/retries,
//! transforms records, and writes to Parquet or JSONL.
//!
//! ## Philosophy
//!
//! "Code is the escape hatch" - every built-in strategy can be replaced by a
//! custom Lua function with the same contract.

pub mod config;
pub mod context;
pub mod error;
pub mod http;
pub mod parquet;
pub mod pipeline;
pub mod runtime;
pub mod strategy;

pub use error::{LongbowError, Result};
pub use pipeline::{ConnectorMeta, EndpointResult, RunResult};
