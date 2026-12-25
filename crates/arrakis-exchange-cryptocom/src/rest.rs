//! Public REST requests (`GET /exchange/v1/public/...`).
//!
//! Errors come as `{"code": 40004, "message": "Invalid instrument_name"}`,
//! with HTTP 400 for bad requests.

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

    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let url = if params.is_empty() {
            format!("{}/{method}", self.base_url)
        } else {
            format!("{}/{method}?{}", self.base_url, query_string(params))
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
    if envelope.code != 0 {
        return Err(map_error(
            envelope.code,
            envelope.message.as_deref().unwrap_or_default(),
        ));
    }
    envelope
        .result
        .ok_or_else(|| ExchangeError::Other("Crypto.com answered without a result".into()))
}

/// Rate limits and system errors are retryable; the rest are rejections.
pub(crate) fn map_error(code: i64, message: &str) -> ExchangeError {
    match code {
        10006 | 42901 => ExchangeError::RateLimited { retry_after: None },
        10001 => ExchangeError::Network(format!("Crypto.com {code}: {message}")),
        10002 | 10003 | 40101 | 40102 => ExchangeError::Auth(format!("{code}: {message}")),
        _ => ExchangeError::Rejected {
            code: Some(code),
            message: message.to_owned(),
        },
    }
}

/// Crypto.com allows 100 public requests per second per method per IP;
/// half of that for all of them together.
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![Limit::new("public", 50, Duration::from_secs(1))])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors() {
        assert!(matches!(
            map_error(10006, "TOO_MANY_REQUESTS"),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            map_error(10001, "SYS_ERROR"),
            ExchangeError::Network(_)
        ));
        assert_eq!(
            map_error(40004, "Invalid instrument_name"),
            ExchangeError::Rejected {
                code: Some(40004),
                message: "Invalid instrument_name".into()
            }
        );
    }
}
