//! Public REST requests (`GET /api/v4/spot/...`).
//!
//! Gate answers errors with an HTTP 4xx and `{"label": "INVALID_PARAM_VALUE",
//! "message": "..."}`.

use arrakis_exchange::http::query_string;
use arrakis_exchange::{HttpClient, HttpResponse, Result};
use arrakis_exchange::{Limit, RateLimiter};
use arrakis_types::ExchangeError;
use serde::de::DeserializeOwned;
use std::time::Duration;

use crate::model::ErrorBody;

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
    if !response.status.is_success() {
        return Err(match response.json::<ErrorBody>() {
            Ok(body) => map_error(&body),
            Err(_) => response.status_error(),
        });
    }
    response.json()
}

/// Gate's error labels: rate limits and server trouble are retryable, the
/// rest are rejections.
pub(crate) fn map_error(body: &ErrorBody) -> ExchangeError {
    match body.label.as_str() {
        "TOO_MANY_REQUESTS" => ExchangeError::RateLimited { retry_after: None },
        "SERVER_ERROR" | "TOO_BUSY" => {
            ExchangeError::Network(format!("Gate {}: {}", body.label, body.message))
        }
        "INVALID_KEY" | "INVALID_SIGNATURE" | "FORBIDDEN" => {
            ExchangeError::Auth(format!("{}: {}", body.label, body.message))
        }
        _ => ExchangeError::Rejected {
            code: None,
            message: format!("{}: {}", body.label, body.message),
        },
    }
}

/// Half of Gate's 200 requests per 10 s per public endpoint per IP.
fn rate_limits() -> RateLimiter {
    let ten = Duration::from_secs(10);
    RateLimiter::new(vec![
        Limit::new("candlesticks", 100, ten).path("/api/v4/spot/candlesticks"),
        Limit::new("order book", 100, ten).path("/api/v4/spot/order_book"),
        Limit::new("pairs", 100, ten).path("/api/v4/spot/currency_pairs"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(text: &str) -> ErrorBody {
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn errors() {
        assert!(matches!(
            map_error(&body(
                r#"{"label":"TOO_MANY_REQUESTS","message":"slow down"}"#
            )),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            map_error(&body(r#"{"label":"SERVER_ERROR","message":"oops"}"#)),
            ExchangeError::Network(_)
        ));
        assert_eq!(
            map_error(&body(
                r#"{"label":"INVALID_CURRENCY_PAIR","message":"Invalid currency pair NOPE_USDT"}"#
            )),
            ExchangeError::Rejected {
                code: None,
                message: "INVALID_CURRENCY_PAIR: Invalid currency pair NOPE_USDT".into()
            }
        );
    }
}
