//! Public REST requests (`GET /api/v4/public/...`, `GET /api/v1/public/kline`).
//!
//! The endpoints do not share one error shape: `markets` answers a bare
//! array and fails only at the gateway (429, 503, 500); `kline` answers
//! HTTP 200 with `{"success": false, "message": {"<field>": ["..."]}}`;
//! other market endpoints answer 422 with a bare `{"<field>": ["..."]}`.

use arrakis_exchange::http::{query_string, truncate};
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

    async fn get(&self, path: &str, params: &[(&str, String)]) -> Result<HttpResponse> {
        let url = if params.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            format!("{}{path}?{}", self.base_url, query_string(params))
        };
        let response = self.http.send(self.http.client().get(url)).await?;
        if let Some(error) = response.transport_error() {
            return Err(error);
        }
        Ok(response)
    }

    /// A v4 endpoint answering its result bare.
    pub(crate) async fn bare<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let response = self.get(path, params).await?;
        if !response.status.is_success() {
            return Err(rejection(&response.body).unwrap_or_else(|| response.status_error()));
        }
        response.json()
    }

    /// A v1 endpoint answering `{"success", "message", "result"}`.
    pub(crate) async fn wrapped<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let response = self.get(path, params).await?;
        decode_wrapped(&response)
    }
}

fn decode_wrapped<T: DeserializeOwned>(response: &HttpResponse) -> Result<T> {
    let envelope: Envelope<T> = match response.json() {
        Ok(e) => e,
        Err(_) if !response.status.is_success() => return Err(response.status_error()),
        Err(e) => return Err(e),
    };
    if !envelope.success {
        let message = envelope
            .message
            .as_ref()
            .map_or_else(|| "unknown error".to_owned(), message_text);
        return Err(ExchangeError::Rejected {
            code: None,
            message,
        });
    }
    envelope
        .result
        .ok_or_else(|| ExchangeError::Other("WhiteBIT answered without a result".into()))
}

/// A validation bag (`{"market": ["Market is not available."]}`) as one
/// line; `None` when the body is not one.
fn rejection(body: &str) -> Option<ExchangeError> {
    let value: serde_json::Value = serde_json::from_str(body).ok()?;
    value.as_object()?;
    Some(ExchangeError::Rejected {
        code: None,
        message: message_text(&value),
    })
}

/// `{"end": ["End field must ..."]}` -> `end: End field must ...`.
pub(crate) fn message_text(message: &serde_json::Value) -> String {
    match message {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Object(fields) => fields
            .iter()
            .map(|(field, v)| {
                let text = match v {
                    serde_json::Value::Array(items) => items
                        .iter()
                        .map(|i| i.as_str().map_or_else(|| i.to_string(), str::to_owned))
                        .collect::<Vec<_>>()
                        .join(" "),
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                format!("{field}: {text}")
            })
            .collect::<Vec<_>>()
            .join("; "),
        other => truncate(&other.to_string(), 200).to_owned(),
    }
}

/// Half of WhiteBIT's limits per IP: klines 1000 and markets 2000 per 10 s,
/// 10000 per 10 s by default.
fn rate_limits() -> RateLimiter {
    let ten = Duration::from_secs(10);
    RateLimiter::new(vec![
        Limit::new("ip", 5000, ten),
        Limit::new("kline", 500, ten).path("/api/v1/public/kline"),
        Limit::new("markets", 1000, ten).path("/api/v4/public/markets"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn messages() {
        assert_eq!(
            message_text(&json!({"market": ["Market is not available."]})),
            "market: Market is not available."
        );
        assert_eq!(message_text(&json!("nope")), "nope");
        assert!(matches!(
            rejection(r#"{"market":["Market is not available."]}"#),
            Some(ExchangeError::Rejected { .. })
        ));
        assert!(rejection("<html>").is_none());
    }
}
