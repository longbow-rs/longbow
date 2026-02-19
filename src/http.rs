use crate::context::{Context, Response};
use crate::error::Result;
use reqwest::Client;
use std::collections::HashMap;

/// HTTP client wrapper
pub struct HttpClient {
    client: Client,
}

impl HttpClient {
    pub fn new() -> Self {
        Self {
            client: Client::new(),
        }
    }

    /// Fetch a URL and populate the context with the response
    pub async fn fetch(&self, ctx: &mut Context) -> Result<()> {
        // Build the URL with query params
        let mut url = reqwest::Url::parse(&ctx.url).map_err(|e| {
            crate::error::LongbowError::ConfigError(format!("Invalid URL '{}': {}", ctx.url, e))
        })?;

        // Add query parameters
        for (key, value) in &ctx.params {
            let value_str = match value {
                serde_json::Value::String(s) => s.clone(),
                serde_json::Value::Number(n) => n.to_string(),
                serde_json::Value::Bool(b) => b.to_string(),
                _ => value.to_string(),
            };
            url.query_pairs_mut().append_pair(key, &value_str);
        }

        // Build request
        let mut request = match ctx.method.to_uppercase().as_str() {
            "GET" => self.client.get(url),
            "POST" => self.client.post(url),
            "PUT" => self.client.put(url),
            "DELETE" => self.client.delete(url),
            "PATCH" => self.client.patch(url),
            _ => self.client.get(url),
        };

        // Add headers
        for (key, value) in &ctx.headers {
            request = request.header(key.as_str(), value.as_str());
        }

        // Execute request
        let response = request.send().await?;

        // Extract response data
        let status = response.status().as_u16();
        let mut headers = HashMap::new();
        for (key, value) in response.headers() {
            if let Ok(v) = value.to_str() {
                headers.insert(key.to_string(), v.to_string());
            }
        }

        // Parse body as JSON
        let body_text = response.text().await?;
        let body: serde_json::Value = if body_text.is_empty() {
            serde_json::Value::Null
        } else {
            match serde_json::from_str(&body_text) {
                Ok(json) => json,
                Err(_) => serde_json::Value::String(body_text),
            }
        };

        ctx.response = Some(Response {
            status,
            headers,
            body,
        });

        Ok(())
    }
}

impl Default for HttpClient {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_http_client_creation() {
        let _client = HttpClient::new();
    }
}
