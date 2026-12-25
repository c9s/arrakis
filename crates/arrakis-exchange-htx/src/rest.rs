//! Public REST requests (`GET https://api.huobi.pro/...`).
//!
//! HTX answers HTTP 200 with `{"status": "error", "err-code":
//! "invalid-parameter", "err-msg": "invalid symbol"}` on failure.

use arrakis_exchange::http::query_string;
use arrakis_exchange::{HttpClient, HttpResponse, Result};
use arrakis_exchange::{Limit, RateLimiter};
use arrakis_types::ExchangeError;
use serde::de::DeserializeOwned;
use std::time::Duration;

use crate::model::Envelope;

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
}

impl RestClient {
    pub(crate) fn new(base_url: &str) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
        })
    }

    /// The `data` of a public endpoint.
    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let url = if params.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            format!("{}{path}?{}", self.base_url, query_string(params))
        };
        let response = self.http.send(self.http.client().get(url)).await?;
        decode(&response)
    }
}

fn decode<T: DeserializeOwned>(response: &HttpResponse) -> Result<T> {
    if let Some(error) = response.transport_error() {
        return Err(error);
    }
    let envelope: Envelope<T> = match response.json() {
        Ok(e) => e,
        Err(_) if !response.status.is_success() => return Err(response.status_error()),
        Err(e) => return Err(e),
    };
    if envelope.status.as_deref() != Some("ok") {
        return Err(map_error(
            envelope.err_code.as_deref().unwrap_or_default(),
            envelope.err_msg.as_deref().unwrap_or("unknown error"),
        ));
    }
    envelope
        .data
        .ok_or_else(|| ExchangeError::Other("HTX answered without data".into()))
}

/// Rate limits and service trouble are retryable; the rest are rejections.
pub(crate) fn map_error(code: &str, message: &str) -> ExchangeError {
    if code.contains("too-many") || code.contains("limit-exceeded") || code == "429" {
        return ExchangeError::RateLimited { retry_after: None };
    }
    if code.contains("system") || code.contains("busy") || code.contains("timeout") {
        return ExchangeError::Network(format!("HTX: {code}: {message}"));
    }
    ExchangeError::Rejected {
        code: None,
        message: format!("{code}: {message}"),
    }
}

/// HTX's current public limit per IP is not published; its last notice set
/// 100 per 10 s for the market endpoints, half of which is kept here.
fn rate_limits() -> RateLimiter {
    let ten = Duration::from_secs(10);
    RateLimiter::new(vec![
        Limit::new("market", 50, ten).path("/market/"),
        Limit::new("common", 50, ten).path("/v1/common/"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors() {
        assert!(matches!(
            map_error("too-many-request", "slow down"),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            map_error("base-system-error", "oops"),
            ExchangeError::Network(_)
        ));
        assert_eq!(
            map_error("invalid-parameter", "invalid symbol"),
            ExchangeError::Rejected {
                code: None,
                message: "invalid-parameter: invalid symbol".into()
            }
        );
    }
}
