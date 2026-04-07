use clap::{Parser, Subcommand};
use std::path::PathBuf;

use longbow::error::Result;
use longbow::{config, http, pipeline, runtime};

#[derive(Parser)]
#[command(name = "longbow")]
#[command(about = "A Lua-scripted API sync engine")]
#[command(version)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Sync data from an API using a connector
    Sync {
        /// Path to connector Lua file
        connector: PathBuf,

        /// Path to config TOML file
        #[arg(long)]
        config: PathBuf,

        /// Only sync specific endpoints (comma-separated)
        #[arg(long)]
        only: Option<String>,

        /// Dry run (print requests, don't fetch)
        #[arg(long)]
        dry_run: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    match cli.command {
        Commands::Sync {
            connector,
            config,
            only,
            dry_run,
        } => {
            run_sync(&connector, &config, only.as_deref(), dry_run).await?;
        }
    }

    Ok(())
}

async fn run_sync(
    connector_path: &PathBuf,
    config_path: &PathBuf,
    only: Option<&str>,
    dry_run: bool,
) -> Result<()> {
    println!("Loading config from {:?}...", config_path);
    let config = config::load_config(config_path.to_str().unwrap())?;

    println!("Creating Lua runtime...");
    let lua = runtime::create_lua_runtime()?;

    println!("Loading connector from {:?}...", connector_path);
    let mut pipeline = pipeline::load_connector(&lua, connector_path.to_str().unwrap(), config)?;

    // Filter endpoints if --only specified
    if let Some(only_endpoints) = only {
        let names: Vec<&str> = only_endpoints.split(',').map(|s| s.trim()).collect();
        pipeline
            .endpoints
            .retain(|e| names.contains(&e.name.as_str()));
        println!("Filtering to endpoints: {:?}", names);
    }

    if dry_run {
        println!("\n=== DRY RUN ===");
        if let Some(name) = &pipeline.meta.name {
            print!("Connector: {name}");
            if let Some(version) = &pipeline.meta.version {
                print!(" v{version}");
            }
            println!();
        }
        if let Some(desc) = &pipeline.meta.description {
            println!("Description: {desc}");
        }
        println!("Source hash: {}", &pipeline.meta.source_hash[..12]);
        println!("Base URL: {:?}", pipeline.base_url);
        println!(
            "Auth: {:?}",
            pipeline.auth.as_ref().map(|a| a.get_builtin_name())
        );
        println!(
            "Pagination: {:?}",
            pipeline.paginate.as_ref().map(|p| p.get_builtin_name())
        );
        println!(
            "Rate Limit: {:?}",
            pipeline.rate_limit.as_ref().map(|r| r.get_builtin_name())
        );
        println!(
            "Retry: {:?}",
            pipeline.retry.as_ref().map(|r| r.get_builtin_name())
        );
        println!("Output: {:?}", pipeline.output);
        println!("\nEndpoints:");
        for ep in &pipeline.endpoints {
            println!("  - {} ({})", ep.name, ep.path);
            if !ep.params.is_empty() {
                println!("    params: {:?}", ep.params);
            }
            if !ep.primary_key.is_empty() {
                println!("    primary_key: {:?}", ep.primary_key);
            }
            if let Some(cf) = &ep.cursor_field {
                println!("    cursor_field: {cf}");
            }
        }
        return Ok(());
    }

    println!("\nStarting sync...\n");
    let http = http::HttpClient::new();
    let result = pipeline::execute(&pipeline, &lua, &http).await?;

    // Write result TOML alongside output
    if let Some(output) = &pipeline.output {
        let result_path = format!("{}/result.toml", output.path);
        let toml_str = toml::to_string_pretty(&result)?;
        std::fs::write(&result_path, toml_str)?;
        println!("\nResult written to {result_path}");
    }

    // Print summary
    println!("\nSync complete in {}ms", result.duration_ms);
    for ep in &result.endpoints {
        print!("  {} — {} rows", ep.name, ep.rows);
        if let Some(cv) = &ep.cursor_value {
            print!(" (cursor: {cv})");
        }
        println!();
    }

    Ok(())
}
