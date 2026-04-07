--[[ @longbow
name = "httpbin"
version = "0.1.0"
description = "Test connector using httpbin.org"
]]

return function(p)
    p.base_url("https://httpbin.org")

    -- No auth needed for httpbin

    -- Fixed delay between requests
    p.rate_limit(rate_limit.fixed({ delay = 100 }))

    -- Retry on failure
    p.retry(retry.exponential({
        max_attempts = 3,
        base_delay = 1000,
    }))

    -- Output to JSONL
    p.output(output.jsonl({
        path = p.config.output_path,
    }))

    -- Test endpoint that returns JSON
    p.endpoint("uuid", {
        path = "/uuid",
        map = function(r)
            return {
                uuid = r.uuid,
                fetched_at = os.date("%Y-%m-%d %H:%M:%S"),
            }
        end,
    })

    -- Test endpoint with query params
    p.endpoint("get", {
        path = "/get",
        params = {
            foo = "bar",
            count = 42,
        },
        map = function(r)
            return {
                url = r.url,
                args = r.args,
                origin = r.origin,
            }
        end,
    })
end
