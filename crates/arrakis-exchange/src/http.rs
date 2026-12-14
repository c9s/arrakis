//! The HTTP plumbing every REST adapter shares. Adapters sign requests and
//! map their own error codes; this module sends, reads and classifies.

use std::time::Duration;

use arrakis_types::ExchangeError;
use reqwest::header::{HeaderMap, RETRY_AFTER};
use reqwest::{RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;

use crate::Result;

const TIMEOUT: Duration = Duration::from_secs(10);

/// A shared `reqwest` client with arrakis' timeout and user agent.
#[derive(Debug, Clone)]
pub struct HttpClient {
    inner: reqwest::Client,
}

impl HttpClient {
    pub fn new() -> Result<Self> {
        let inner = reqwest::Client::builder()
            .timeout(TIMEOUT)
            .user_agent(concat!("arrakis/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| ExchangeError::Other(format!("http client: {e}")))?;
        Ok(Self { inner })
    }

    /// The underlying client, to build requests with.
    pub fn client(&self) -> &reqwest::Client {
        &self.inner
    }

    /// Sends `request` and reads the whole body. Only transport failures
    /// are errors here; inspect the status with [`HttpResponse`].
    pub async fn send(&self, request: RequestBuilder) -> Result<HttpResponse> {
        let response = request
            .send()
            .await
            .map_err(|e| ExchangeError::Network(e.to_string()))?;
        let status = response.status();
        let headers = response.headers().clone();
        let body = response
            .text()
            .await
            .map_err(|e| ExchangeError::Network(e.to_string()))?;
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

#[derive(Debug, Clone)]
pub struct HttpResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: String,
}

impl HttpResponse {
    /// Decodes the body. An empty body decodes as JSON `null`, so `()` and
    /// `Option<T>` work for endpoints that return nothing.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        decode_json(&self.body)
    }

    /// The error every exchange shares for this status, if any: rate
    /// limiting (429, and Binance's 418 ban), server errors (the outcome is
    /// unknown, so they are retryable network errors), and authentication.
    /// Adapters check this first, then parse their own error body.
    pub fn transport_error(&self) -> Option<ExchangeError> {
        let status = self.status;
        if status == StatusCode::TOO_MANY_REQUESTS || status.as_u16() == 418 {
            let retry_after = self
                .headers
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.trim().parse::<u64>().ok())
                .map(Duration::from_secs);
            return Some(ExchangeError::RateLimited { retry_after });
        }
        if status.is_server_error() {
            return Some(ExchangeError::Network(format!(
                "HTTP {status}: {}",
                truncate(&self.body, 300)
            )));
        }
        None
    }

    /// Fallback for a failed response the adapter could not classify.
    pub fn status_error(&self) -> ExchangeError {
        if let Some(error) = self.transport_error() {
            return error;
        }
        let message = format!("HTTP {}: {}", self.status, truncate(&self.body, 300));
        match self.status {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => ExchangeError::Auth(message),
            _ => ExchangeError::Rejected {
                code: None,
                message,
            },
        }
    }
}

pub fn decode_json<T: DeserializeOwned>(body: &str) -> Result<T> {
    let body = if body.trim().is_empty() { "null" } else { body };
    serde_json::from_str(body)
        .map_err(|e| ExchangeError::Other(format!("decode response: {e}: {}", truncate(body, 300))))
}

/// URL-encodes `params` as a query string, in order.
pub fn query_string<K: AsRef<str>, V: AsRef<str>>(params: &[(K, V)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params.iter().map(|(k, v)| (k.as_ref(), v.as_ref())))
        .finish()
}

/// At most `max` bytes of `s`, cut at a character boundary.
pub fn truncate(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response(status: u16, headers: &[(&str, &str)], body: &str) -> HttpResponse {
        let mut map = HeaderMap::new();
        for (k, v) in headers {
            map.insert(
                reqwest::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                v.parse().unwrap(),
            );
        }
        HttpResponse {
            status: StatusCode::from_u16(status).unwrap(),
            headers: map,
            body: body.into(),
        }
    }

    #[test]
    fn classifies_shared_failures() {
        assert_eq!(
            response(429, &[("retry-after", "3")], "").transport_error(),
            Some(ExchangeError::RateLimited {
                retry_after: Some(Duration::from_secs(3))
            })
        );
        assert!(matches!(
            response(503, &[], "down").transport_error(),
            Some(ExchangeError::Network(_))
        ));
        assert_eq!(response(400, &[], "bad").transport_error(), None);
        assert!(matches!(
            response(401, &[], "no").status_error(),
            ExchangeError::Auth(_)
        ));
        assert!(matches!(
            response(400, &[], "bad").status_error(),
            ExchangeError::Rejected { code: None, .. }
        ));
    }

    #[test]
    fn empty_body_is_null_and_bad_json_shows_the_body() {
        let unit: () = decode_json("").unwrap();
        assert_eq!(unit, ());
        let err = decode_json::<u32>("<html>").unwrap_err().to_string();
        assert!(err.contains("<html>"), "{err}");
    }

    #[test]
    fn helpers() {
        assert_eq!(query_string(&[("a", "1 2"), ("b", "x&y")]), "a=1+2&b=x%26y");
        assert_eq!(truncate("héllo", 2), "h");
    }
}
