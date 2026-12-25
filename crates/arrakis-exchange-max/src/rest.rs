//! Signed REST requests to MAX API v3.
//!
//! Every private request carries a `nonce` (milliseconds, at one-second
//! resolution, within 30 s of the server clock, each used once per API
//! key). The signed payload is the JSON of the parameters plus `nonce` and
//! `path`, base64-encoded into `X-MAX-PAYLOAD`; `X-MAX-SIGNATURE` is its hex
//! HMAC-SHA256.

use arrakis_exchange::{Limit, RateLimiter};
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;
use std::time::Duration;

use arrakis_exchange::auth::{base64_encode, hmac_sha256_hex};
use arrakis_exchange::http::query_string;
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_types::{ExchangeError, Timestamp};
use reqwest::Method;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::OnceCell;

/// "The nonce has already been used" and "invalid nonce": refused before
/// the request reaches the matching engine, so resending is safe.
const NONCE_ERRORS: [i64; 2] = [2006, 2007];
const NONCE_ATTEMPTS: usize = 3;

pub(crate) type Params = Vec<(&'static str, String)>;

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    credentials: Option<Credentials>,
    /// Server clock minus ours, in seconds; measured on first use.
    clock_offset: OnceCell<i64>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, credentials: Option<Credentials>) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            credentials,
            clock_offset: OnceCell::new(),
        })
    }

    pub(crate) fn credentials(&self) -> Option<&Credentials> {
        self.credentials.as_ref()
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
        if !response.status.is_success() {
            return Err(map_error(&response));
        }
        response.json()
    }

    pub(crate) async fn signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        params: Params,
    ) -> Result<T> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let response = self.send_signed(method.clone(), path, &params).await?;
            if response.status.is_success() {
                return response.json();
            }
            let error = map_error(&response);
            match error {
                ExchangeError::Rejected {
                    code: Some(code), ..
                } if NONCE_ERRORS.contains(&code) && attempt < NONCE_ATTEMPTS => {
                    tracing::debug!(
                        code,
                        attempt,
                        "MAX nonce rejected, retrying with a fresh one"
                    );
                }
                error => return Err(error),
            }
        }
    }

    async fn send_signed(
        &self,
        method: Method,
        path: &str,
        params: &[(&'static str, String)],
    ) -> Result<HttpResponse> {
        let credentials = self
            .credentials
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no API credentials configured".into()))?;
        let nonce = next_nonce(&credentials.api_key, self.clock_offset().await);
        let signed = signed_payload(nonce, path, params);
        let payload = base64_encode(signed.to_string());
        let signature = hmac_sha256_hex(credentials.secret(), &payload);

        let mut query: Vec<(&str, String)> = vec![("nonce", nonce.to_string())];
        let request = if method == Method::GET {
            query.extend(params.iter().map(|(k, v)| (*k, v.clone())));
            self.http
                .client()
                .get(format!("{}{path}?{}", self.base_url, query_string(&query)))
        } else {
            let mut body: BTreeMap<&str, Value> = params
                .iter()
                .map(|(k, v)| (*k, Value::from(v.as_str())))
                .collect();
            body.insert("nonce", Value::from(nonce));
            self.http
                .client()
                .request(
                    method,
                    format!("{}{path}?{}", self.base_url, query_string(&query)),
                )
                .body(serde_json::to_string(&body).expect("serializable"))
        };
        tracing::debug!(path, nonce, "signed MAX request");
        self.http
            .send(
                request
                    .header("Content-Type", "application/json")
                    .header("X-MAX-ACCESSKEY", &credentials.api_key)
                    .header("X-MAX-PAYLOAD", payload)
                    .header("X-MAX-SIGNATURE", signature),
            )
            .await
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                #[derive(Deserialize)]
                struct ServerTime {
                    timestamp: i64,
                }
                match self.public::<ServerTime>("/api/v3/timestamp", &[]).await {
                    Ok(t) => t.timestamp - Timestamp::now().as_millis() / 1000,
                    Err(e) => {
                        tracing::warn!(error = %e, "could not read MAX server time; using the local clock");
                        0
                    }
                }
            })
            .await
    }
}

/// The JSON object MAX verifies: parameters, `nonce` and `path`, with
/// sorted keys.
pub(crate) fn signed_payload(nonce: i64, path: &str, params: &[(&str, String)]) -> Value {
    let mut map: BTreeMap<&str, Value> = params
        .iter()
        .map(|(k, v)| (*k, Value::from(v.as_str())))
        .collect();
    map.insert("nonce", Value::from(nonce));
    map.insert("path", Value::from(path));
    serde_json::to_value(map).expect("serializable")
}

/// Next nonce for `api_key`: server time in whole seconds, as milliseconds,
/// bumped above the last nonce any client in this process issued for the
/// key (a spot and a margin session may share one).
fn next_nonce(api_key: &str, clock_offset_secs: i64) -> i64 {
    static LAST: Mutex<Option<HashMap<String, i64>>> = Mutex::new(None);
    let now = (Timestamp::now().as_millis() / 1000 + clock_offset_secs) * 1000;
    let mut last = LAST.lock().unwrap_or_else(|p| p.into_inner());
    let map = last.get_or_insert_with(HashMap::new);
    let nonce = match map.get(api_key) {
        Some(&prev) if now <= prev => prev + 1,
        _ => now,
    };
    map.insert(api_key.to_owned(), nonce);
    nonce
}

#[derive(Deserialize)]
struct ErrorBody {
    error: ErrorField,
}

#[derive(Deserialize)]
struct ErrorField {
    code: i64,
    message: String,
}

pub(crate) fn map_error(response: &HttpResponse) -> ExchangeError {
    if let Some(error) = response.transport_error() {
        return error;
    }
    match serde_json::from_str::<ErrorBody>(&response.body) {
        Ok(ErrorBody { error }) if response.status.as_u16() == 401 => {
            ExchangeError::Auth(format!("{} (code {})", error.message, error.code))
        }
        Ok(ErrorBody { error }) => ExchangeError::Rejected {
            code: Some(error.code),
            message: error.message,
        },
        Err(_) => response.status_error(),
    }
}

/// Half of MAX's 1200 requests per minute (public per IP, private per user).
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![Limit::new("all", 600, Duration::from_secs(60))])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nonces_are_unique_per_key_and_whole_seconds() {
        let a = next_nonce("key-a", 0);
        let b = next_nonce("key-a", 0);
        assert!(b > a);
        let c = next_nonce("key-b", 0);
        assert_eq!(c % 1000, 0, "a fresh key starts on a second boundary");
    }

    #[test]
    fn signed_payload_has_sorted_keys_and_typed_nonce() {
        let p = signed_payload(
            1700000000000,
            "/api/v3/order",
            &[("market", "btcusdt".into()), ("id", "7".into())],
        );
        assert_eq!(
            p.to_string(),
            r#"{"id":"7","market":"btcusdt","nonce":1700000000000,"path":"/api/v3/order"}"#
        );
    }
}
