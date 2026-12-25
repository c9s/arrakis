//! Public REST requests (`GET /0/public/...`).
//!
//! Kraken answers HTTP 200 with `{"error": ["EQuery:Unknown asset pair"],
//! "result": ...}`; the error strings are `<category>:<message>`.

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
    if let Some(first) = envelope.error.first() {
        return Err(map_error(first));
    }
    envelope
        .result
        .ok_or_else(|| ExchangeError::Other("Kraken answered without a result".into()))
}

/// Rate limits and service trouble are retryable; the rest are rejections.
pub(crate) fn map_error(error: &str) -> ExchangeError {
    if error.contains("Rate limit") || error.contains("Too many requests") {
        return ExchangeError::RateLimited { retry_after: None };
    }
    if error.starts_with("EService:") || error.contains("Internal error") {
        return ExchangeError::Network(format!("Kraken: {error}"));
    }
    if error.starts_with("EAPI:Invalid key") || error.starts_with("EAPI:Invalid signature") {
        return ExchangeError::Auth(error.to_owned());
    }
    ExchangeError::Rejected {
        code: None,
        message: error.to_owned(),
    }
}

/// Kraken documents no public limit per IP (its counter is per API key:
/// 15 to 20 calls, decaying 0.33 to 1 per second); one call a second with
/// a few at once stays well under it.
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![Limit::new("all", 5, Duration::from_secs(5))])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors() {
        assert!(matches!(
            map_error("EAPI:Rate limit exceeded"),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            map_error("EService:Unavailable"),
            ExchangeError::Network(_)
        ));
        assert_eq!(
            map_error("EQuery:Unknown asset pair"),
            ExchangeError::Rejected {
                code: None,
                message: "EQuery:Unknown asset pair".into()
            }
        );
    }
}
