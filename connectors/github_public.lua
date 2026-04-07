--[[ @longbow
name = "github_public"
version = "0.2.0"
description = "GitHub public repos for a given user (no auth required)"
]]

return function(p)
    p.base_url("https://api.github.com")

    -- No auth needed for public endpoints
    -- Just set required headers
    p.auth(function(ctx)
        ctx.headers["Accept"] = "application/vnd.github.v3+json"
        ctx.headers["User-Agent"] = "Longbow/0.1.0"
    end)

    -- Pagination: GitHub uses Link headers
    p.paginate(paginate.link_header())

    -- Rate limiting (be nice, we only get 60/hour unauthenticated)
    p.rate_limit(rate_limit.fixed({ delay = 500 }))

    -- Retry on failure
    p.retry(retry.exponential({
        max_attempts = 3,
        base_delay = 1000,
    }))

    -- Output to Parquet
    p.output(output.parquet({
        path = p.config.output_path,
    }))

    -- Fetch public repos for configured user
    p.endpoint("repos", {
        path = "/users/" .. p.config.username .. "/repos",
        params = {
            per_page = 30,
            sort = "updated",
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
            }
        end,
    })
end
