--[[ @longbow
name = "github"
version = "0.2.0"
description = "GitHub user repositories and starred repos"
]]

return function(p)
    p.base_url("https://api.github.com")

    -- Auth: GitHub expects "token xxx" not "Bearer xxx"
    p.auth(function(ctx)
        ctx.headers["Authorization"] = "token " .. p.config.token
        ctx.headers["Accept"] = "application/vnd.github.v3+json"
        ctx.headers["User-Agent"] = "Longbow/0.1.0"
    end)

    -- Pagination: GitHub uses Link headers
    p.paginate(paginate.link_header())

    -- Rate limiting: GitHub returns these headers
    p.rate_limit(rate_limit.header({
        remaining = "x-ratelimit-remaining",
        reset = "x-ratelimit-reset",
        threshold = 10,
    }))

    -- Retry on failure
    p.retry(retry.exponential({
        max_attempts = 3,
        base_delay = 1000,
    }))

    -- Output
    p.output(output.jsonl({
        path = p.config.output_path,
    }))

    -- Endpoints
    p.endpoint("repos", {
        path = "/user/repos",
        params = {
            per_page = 100,
            type = "all",
        },
        map = function(r)
            return {
                id = r.id,
                name = r.full_name,
                description = r.description,
                stars = r.stargazers_count,
                forks = r.forks_count,
                language = r.language,
                created_at = r.created_at,
                updated_at = r.updated_at,
                is_private = r.private,
            }
        end,
    })

    p.endpoint("starred", {
        path = "/user/starred",
        params = {
            per_page = 100,
        },
        map = function(r)
            return {
                id = r.id,
                name = r.full_name,
                description = r.description,
                stars = r.stargazers_count,
                language = r.language,
                url = r.html_url,
            }
        end,
    })
end
