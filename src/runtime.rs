use mlua::{Lua, Result as LuaResult, Table};

/// Create and configure a new Lua runtime with built-in strategy modules
pub fn create_lua_runtime() -> LuaResult<Lua> {
    let lua = Lua::new();

    // Register built-in strategy modules as globals
    register_auth_module(&lua)?;
    register_paginate_module(&lua)?;
    register_rate_limit_module(&lua)?;
    register_retry_module(&lua)?;
    register_output_module(&lua)?;

    Ok(lua)
}

/// Register the `auth` module with built-in authentication strategies
fn register_auth_module(lua: &Lua) -> LuaResult<()> {
    let auth = lua.create_table()?;

    // auth.bearer(token)
    auth.set(
        "bearer",
        lua.create_function(|lua, token: String| {
            let t = lua.create_table()?;
            t.set("__strategy", "auth.bearer")?;
            t.set("token", token)?;
            Ok(t)
        })?,
    )?;

    // auth.basic(user, pass)
    auth.set(
        "basic",
        lua.create_function(|lua, (user, pass): (String, String)| {
            let t = lua.create_table()?;
            t.set("__strategy", "auth.basic")?;
            t.set("user", user)?;
            t.set("pass", pass)?;
            Ok(t)
        })?,
    )?;

    // auth.header(name, value)
    auth.set(
        "header",
        lua.create_function(|lua, (name, value): (String, String)| {
            let t = lua.create_table()?;
            t.set("__strategy", "auth.header")?;
            t.set("name", name)?;
            t.set("value", value)?;
            Ok(t)
        })?,
    )?;

    lua.globals().set("auth", auth)?;
    Ok(())
}

/// Register the `paginate` module with built-in pagination strategies
fn register_paginate_module(lua: &Lua) -> LuaResult<()> {
    let paginate = lua.create_table()?;

    // paginate.link_header()
    paginate.set(
        "link_header",
        lua.create_function(|lua, ()| {
            let t = lua.create_table()?;
            t.set("__strategy", "paginate.link_header")?;
            Ok(t)
        })?,
    )?;

    // paginate.cursor({ path = "..." })
    paginate.set(
        "cursor",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "paginate.cursor")?;
            let path: String = opts.get("path")?;
            t.set("path", path)?;
            // Optional param name for the cursor
            if let Ok(param) = opts.get::<String>("param") {
                t.set("param", param)?;
            }
            Ok(t)
        })?,
    )?;

    // paginate.offset({ param = "page", start = 1 })
    paginate.set(
        "offset",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "paginate.offset")?;
            let param: String = opts.get("param").unwrap_or_else(|_| "page".to_string());
            let start: i64 = opts.get("start").unwrap_or(1);
            t.set("param", param)?;
            t.set("start", start)?;
            Ok(t)
        })?,
    )?;

    lua.globals().set("paginate", paginate)?;
    Ok(())
}

/// Register the `rate_limit` module with built-in rate limiting strategies
fn register_rate_limit_module(lua: &Lua) -> LuaResult<()> {
    let rate_limit = lua.create_table()?;

    // rate_limit.header({ remaining = "X-RateLimit-Remaining", reset = "X-RateLimit-Reset" })
    rate_limit.set(
        "header",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "rate_limit.header")?;
            let remaining: String = opts.get("remaining")?;
            let reset: String = opts.get("reset")?;
            let threshold: i64 = opts.get("threshold").unwrap_or(10);
            t.set("remaining", remaining)?;
            t.set("reset", reset)?;
            t.set("threshold", threshold)?;
            Ok(t)
        })?,
    )?;

    // rate_limit.fixed({ delay = 100 })
    rate_limit.set(
        "fixed",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "rate_limit.fixed")?;
            let delay: i64 = opts.get("delay")?;
            t.set("delay", delay)?;
            Ok(t)
        })?,
    )?;

    lua.globals().set("rate_limit", rate_limit)?;
    Ok(())
}

/// Register the `retry` module with built-in retry strategies
fn register_retry_module(lua: &Lua) -> LuaResult<()> {
    let retry = lua.create_table()?;

    // retry.exponential({ max_attempts = 3, base_delay = 1000, max_delay = 30000 })
    retry.set(
        "exponential",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "retry.exponential")?;
            let max_attempts: i64 = opts.get("max_attempts").unwrap_or(3);
            let base_delay: i64 = opts.get("base_delay").unwrap_or(1000);
            let max_delay: i64 = opts.get("max_delay").unwrap_or(30000);
            t.set("max_attempts", max_attempts)?;
            t.set("base_delay", base_delay)?;
            t.set("max_delay", max_delay)?;
            Ok(t)
        })?,
    )?;

    // retry.fixed({ max_attempts = 3, delay = 1000 })
    retry.set(
        "fixed",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "retry.fixed")?;
            let max_attempts: i64 = opts.get("max_attempts").unwrap_or(3);
            let delay: i64 = opts.get("delay").unwrap_or(1000);
            t.set("max_attempts", max_attempts)?;
            t.set("delay", delay)?;
            Ok(t)
        })?,
    )?;

    lua.globals().set("retry", retry)?;
    Ok(())
}

/// Register the `output` module with built-in output strategies
fn register_output_module(lua: &Lua) -> LuaResult<()> {
    let output = lua.create_table()?;

    // output.parquet({ path = "..." })
    output.set(
        "parquet",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "output.parquet")?;
            let path: String = opts.get("path")?;
            t.set("path", path)?;
            Ok(t)
        })?,
    )?;

    // output.jsonl({ path = "..." })
    output.set(
        "jsonl",
        lua.create_function(|lua, opts: Table| {
            let t = lua.create_table()?;
            t.set("__strategy", "output.jsonl")?;
            let path: String = opts.get("path")?;
            t.set("path", path)?;
            Ok(t)
        })?,
    )?;

    lua.globals().set("output", output)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_runtime() {
        let lua = create_lua_runtime().unwrap();

        // Verify auth module exists
        let auth: Table = lua.globals().get("auth").unwrap();
        assert!(auth.get::<mlua::Function>("bearer").is_ok());
        assert!(auth.get::<mlua::Function>("basic").is_ok());

        // Verify paginate module exists
        let paginate: Table = lua.globals().get("paginate").unwrap();
        assert!(paginate.get::<mlua::Function>("link_header").is_ok());
        assert!(paginate.get::<mlua::Function>("cursor").is_ok());

        // Verify output module exists
        let output: Table = lua.globals().get("output").unwrap();
        assert!(output.get::<mlua::Function>("parquet").is_ok());
        assert!(output.get::<mlua::Function>("jsonl").is_ok());
    }

    #[test]
    fn test_bearer_strategy() {
        let lua = create_lua_runtime().unwrap();

        let result: Table = lua.load("return auth.bearer('my-token')").eval().unwrap();

        assert_eq!(result.get::<String>("__strategy").unwrap(), "auth.bearer");
        assert_eq!(result.get::<String>("token").unwrap(), "my-token");
    }

    #[test]
    fn test_paginate_cursor_strategy() {
        let lua = create_lua_runtime().unwrap();

        let result: Table = lua
            .load("return paginate.cursor({ path = 'meta.next_cursor' })")
            .eval()
            .unwrap();

        assert_eq!(
            result.get::<String>("__strategy").unwrap(),
            "paginate.cursor"
        );
        assert_eq!(result.get::<String>("path").unwrap(), "meta.next_cursor");
    }
}
