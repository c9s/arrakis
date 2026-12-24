//! Public REST requests (`GET /trading-api/v1/...`).
//!
//! Errors come with an HTTP 4xx and `{"message", "errorCode",
//! "errorCodeName"}` (`28004 INVALID_SYMBOL`), or `{"type":
//! "HttpInvalidParameterException", "message"}` for a bad parameter.
//! The docs give unauthenticated clients 50 requests a second (500 per
//! 10 s) per IP, a 429 blocking the IP for 60 s; a transport error here.
//! In practice the limit is far lower: distinct candle requests back to
//! back were refused after 50 in 7.6 s, and at 3.5 a second after 64 in
//! 18.5 s; repeated blocks then lasted several minutes. A kline warmup
//! pages through 10 candle requests per topic, so requests here are spaced
//! [`SPACING`] apart: 2 a second at most.

use std::time::Duration;

use arrakis_exchange::http::query_string;
use arrakis_exchange::{HttpClient, HttpResponse, Result};
use arrakis_types::ExchangeError;
use serde::de::DeserializeOwned;
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::model::ErrorBody;

/// The least time between two requests.
pub(crate) const SPACING: Duration = Duration::from_millis(500);

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    /// When the next request may go.
    next: Mutex<Instant>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?,
            base_url: base_url.trim_end_matches('/').to_owned(),
            next: Mutex::new(Instant::now()),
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
        self.pace().await;
        let response = self.http.send(self.http.client().get(url)).await?;
        decode(&response)
    }

    /// Waits for this request's turn, [`SPACING`] after the previous one.
    async fn pace(&self) {
        let mut next = self.next.lock().await;
        let at = (*next).max(Instant::now());
        *next = at + SPACING;
        drop(next);
        tokio::time::sleep_until(at).await;
    }
}

fn decode<T: DeserializeOwned>(response: &HttpResponse) -> Result<T> {
    if let Some(error) = response.transport_error() {
        return Err(error);
    }
    if !response.status.is_success() {
        return Err(match response.json::<ErrorBody>() {
            Ok(body) if !body.message.is_empty() => map_error(&body),
            _ => response.status_error(),
        });
    }
    response.json()
}

/// Every error Bullish answers a public request with is a rejection of the
/// request itself (bad symbol, bad parameter); rate limits and server
/// errors are caught by status first.
pub(crate) fn map_error(body: &ErrorBody) -> ExchangeError {
    let name = body
        .error_code_name
        .as_deref()
        .or(body.kind.as_deref())
        .unwrap_or("error");
    ExchangeError::Rejected {
        code: body.error_code,
        message: format!("{name}: {}", body.message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn body(text: &str) -> ErrorBody {
        serde_json::from_str(text).unwrap()
    }

    #[test]
    fn errors() {
        assert_eq!(
            map_error(&body(
                r#"{"message":"Invalid symbol provided","errorCode":28004,"errorCodeName":"INVALID_SYMBOL"}"#
            )),
            ExchangeError::Rejected {
                code: Some(28004),
                message: "INVALID_SYMBOL: Invalid symbol provided".into()
            }
        );
        assert_eq!(
            map_error(&body(
                r#"{"type":"HttpInvalidParameterException","message":"HTTP_INVALID_PARAMETER: '3m' is not a valid time bucket"}"#
            )),
            ExchangeError::Rejected {
                code: None,
                message: "HttpInvalidParameterException: HTTP_INVALID_PARAMETER: '3m' is not a valid time bucket".into()
            }
        );
    }
}
