//! REST requests to Bitfinex API v2.
//!
//! Authenticated endpoints are all `POST /v2/auth/...` with a JSON body and
//! three headers: `bfx-apikey`, `bfx-nonce` (strictly increasing per API
//! key) and `bfx-signature`, the hex HMAC-SHA384 of
//! `"/api" + path + nonce + body`. Errors come back as
//! `["error", CODE, MESSAGE]`, usually with HTTP 500.

use arrakis_exchange::{Limit, RateLimiter};
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use arrakis_exchange::auth::hmac_sha384;
use arrakis_exchange::http::query_string;
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_types::{ExchangeError, Timestamp};
use serde_json::Value;

use crate::model::error_body;

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    credentials: Option<Credentials>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, credentials: Option<Credentials>) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            credentials,
        })
    }

    pub(crate) fn credentials(&self) -> Option<&Credentials> {
        self.credentials.as_ref()
    }

    pub(crate) async fn public(&self, path: &str, params: &[(&str, String)]) -> Result<Value> {
        let url = if params.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            format!("{}{path}?{}", self.base_url, query_string(params))
        };
        let response = self.http.send(self.http.client().get(url)).await?;
        decode(&response)
    }

    /// `POST` to an authenticated endpoint (`/v2/auth/...`).
    pub(crate) async fn auth(&self, path: &str, body: &Value) -> Result<Value> {
        let credentials = self
            .credentials
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no API credentials configured".into()))?;
        let body = body.to_string();
        let nonce = next_nonce().to_string();
        let signature = sign(credentials, &format!("/api{path}{nonce}{body}"));
        tracing::debug!(path, "signed Bitfinex request");
        let request = self
            .http
            .client()
            .post(format!("{}{path}", self.base_url))
            .header("Content-Type", "application/json")
            .header("bfx-apikey", &credentials.api_key)
            .header("bfx-nonce", nonce)
            .header("bfx-signature", signature)
            .body(body);
        let response = self.http.send(request).await?;
        decode(&response)
    }
}

pub(crate) fn sign(credentials: &Credentials, payload: &str) -> String {
    let mac = hmac_sha384(credentials.secret().as_bytes(), payload.as_bytes());
    mac.iter().map(|b| format!("{b:02x}")).collect()
}

/// Microseconds since the epoch, bumped so that it never repeats or goes
/// back within the process (REST and WebSocket share the key's nonce
/// sequence). Stays below 2^53, as Bitfinex requires.
pub(crate) fn next_nonce() -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    let now = Timestamp::now().as_millis() * 1000;
    let mut prev = LAST.load(Ordering::Relaxed);
    loop {
        let next = now.max(prev + 1);
        match LAST.compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(actual) => prev = actual,
        }
    }
}

fn decode(response: &HttpResponse) -> Result<Value> {
    if response.status.is_success() {
        if let Some((code, message)) = error_body(&response.body) {
            return Err(map_code(code, message));
        }
        return response.json();
    }
    Err(map_error(response))
}

pub(crate) fn map_error(response: &HttpResponse) -> ExchangeError {
    if let Some((code, message)) = error_body(&response.body) {
        return map_code(code, message);
    }
    response.status_error()
}

/// Bitfinex error codes: 10100-10113 are authentication failures (bad key,
/// payload, signature); 11010 is the rate limit. 10114 ("nonce: small")
/// stays a rejection: another client is using the same key.
fn map_code(code: i64, message: String) -> ExchangeError {
    match code {
        10100..=10113 => ExchangeError::Auth(format!("{code}: {message}")),
        11010 => ExchangeError::RateLimited { retry_after: None },
        _ => ExchangeError::Rejected {
            code: Some(code),
            message,
        },
    }
}

/// Half of Bitfinex's per-endpoint limits (per IP, per minute): candles 30,
/// conf 90, authenticated endpoints 90. Going over blocks the IP for 60 s.
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![
        Limit::new("candles", 15, Duration::from_secs(60)).path("/v2/candles/"),
        Limit::new("conf", 45, Duration::from_secs(60)).path("/v2/conf/"),
        Limit::new("auth", 45, Duration::from_secs(60)).path("/v2/auth/"),
    ])
    .cooldown(Duration::from_secs(60))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nonces_increase() {
        let a = next_nonce();
        let b = next_nonce();
        assert!(b > a);
        assert!(a < 1 << 53);
    }

    #[test]
    fn error_codes() {
        assert!(matches!(
            map_code(10100, "apikey: invalid".into()),
            ExchangeError::Auth(_)
        ));
        assert!(matches!(
            map_code(11010, "ratelimit".into()),
            ExchangeError::RateLimited { .. }
        ));
        assert_eq!(
            map_code(10114, "nonce: small".into()),
            ExchangeError::Rejected {
                code: Some(10114),
                message: "nonce: small".into()
            }
        );
    }

    #[test]
    fn signature_is_hex_sha384() {
        let sig = sign(&Credentials::new("k", "s"), "/api/v2/auth/r/wallets1{}");
        assert_eq!(sig.len(), 96);
        assert!(sig.bytes().all(|b| b.is_ascii_hexdigit()));
    }
}
