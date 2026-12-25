//! Signed REST requests to Backpack.
//!
//! Backpack signs with ED25519, not HMAC. The API secret is the base64
//! 32-byte seed of a key pair and the API key its base64 verifying key. A
//! private request is signed over
//!
//! ```text
//! instruction=<name>&<params sorted by key>&timestamp=<ms>&window=<ms>
//! ```
//!
//! where `instruction` names the endpoint (`orderExecute`, `balanceQuery`,
//! ...) and the params are the query of a GET or the fields of the JSON
//! body, rendered as plain text (`true`, `42`, `0.5`). The signature goes in
//! `X-Signature` (base64), next to `X-API-Key`, `X-Timestamp` and `X-Window`.
//! Errors are `{"code": "INVALID_ORDER", "message": ...}` with a 4xx/5xx.

use arrakis_exchange::{Limit, RateLimiter};
use std::fmt;
use std::time::Duration;

use arrakis_exchange::auth::{base64_decode, base64_encode};
use arrakis_exchange::http::{query_string, truncate};
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_types::{ExchangeError, Timestamp};
use ed25519_dalek::{Signer as _, SigningKey};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::sync::OnceCell;

use crate::model::ApiError;

/// How long a signed request stays valid after its timestamp (Backpack's
/// default; the maximum is 60 s).
pub(crate) const WINDOW_MS: u64 = 5000;

/// Request parameters: the query of a GET or the JSON body of anything
/// else. serde_json's map keeps keys sorted, which is the signing order.
pub(crate) type Params = Map<String, Value>;

/// An API key pair, checked when the adapter is created.
pub(crate) struct KeyPair {
    api_key: String,
    signing_key: SigningKey,
}

impl fmt::Debug for KeyPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyPair")
            .field("api_key", &self.api_key)
            .finish_non_exhaustive()
    }
}

impl KeyPair {
    pub(crate) fn new(credentials: &Credentials) -> Result<Self> {
        let auth = |m: &str| ExchangeError::Auth(format!("Backpack API secret: {m}"));
        let seed = base64_decode(credentials.secret().trim()).map_err(|_| auth("not base64"))?;
        let seed: [u8; 32] = seed.try_into().map_err(|s: Vec<u8>| {
            auth(&format!(
                "expected a 32-byte ED25519 seed, got {} bytes",
                s.len()
            ))
        })?;
        let signing_key = SigningKey::from_bytes(&seed);
        let api_key = credentials.api_key.trim().to_owned();
        // The key is the seed's public half; a mismatch means a key from
        // one pair and a secret from another, which would only surface as
        // signature rejections later.
        if base64_encode(signing_key.verifying_key().to_bytes()) != api_key {
            return Err(ExchangeError::Auth(
                "Backpack API key does not belong to the API secret".into(),
            ));
        }
        Ok(Self {
            api_key,
            signing_key,
        })
    }

    pub(crate) fn api_key(&self) -> &str {
        &self.api_key
    }

    /// Base64 ED25519 signature of `message`.
    pub(crate) fn sign(&self, message: &str) -> String {
        base64_encode(self.signing_key.sign(message.as_bytes()).to_bytes())
    }
}

/// A param as it appears in the signing string.
fn plain(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

pub(crate) fn signing_string(
    instruction: &str,
    params: &Params,
    timestamp: i64,
    window: u64,
) -> String {
    let mut s = format!("instruction={instruction}");
    for (key, value) in params {
        s.push('&');
        s.push_str(key);
        s.push('=');
        s.push_str(&plain(value));
    }
    s.push_str(&format!("&timestamp={timestamp}&window={window}"));
    s
}

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    keys: Option<KeyPair>,
    /// Server clock minus ours, in milliseconds; measured on first use.
    clock_offset: OnceCell<i64>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, credentials: Option<&Credentials>) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            keys: credentials.map(KeyPair::new).transpose()?,
            clock_offset: OnceCell::new(),
        })
    }

    pub(crate) fn has_credentials(&self) -> bool {
        self.keys.is_some()
    }

    fn keys(&self) -> Result<&KeyPair> {
        self.keys
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no API credentials configured".into()))
    }

    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let mut url = format!("{}{path}", self.base_url);
        if !params.is_empty() {
            url = format!("{url}?{}", query_string(params));
        }
        let response = self.http.send(self.http.client().get(url)).await?;
        decode(&response)
    }

    /// A private request for `instruction`.
    pub(crate) async fn signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        instruction: &str,
        params: Params,
    ) -> Result<T> {
        let keys = self.keys()?;
        let timestamp = self.now_ms().await;
        let signature = keys.sign(&signing_string(instruction, &params, timestamp, WINDOW_MS));
        let mut url = format!("{}{path}", self.base_url);
        let request = if method == Method::GET {
            if !params.is_empty() {
                let pairs: Vec<(&str, String)> =
                    params.iter().map(|(k, v)| (k.as_str(), plain(v))).collect();
                url = format!("{url}?{}", query_string(&pairs));
            }
            self.http.client().get(url)
        } else {
            self.http
                .client()
                .request(method, url)
                .body(Value::Object(params).to_string())
        };
        let response = self
            .http
            .send(
                request
                    .header("Content-Type", "application/json; charset=utf-8")
                    .header("X-API-Key", keys.api_key())
                    .header("X-Signature", signature)
                    .header("X-Timestamp", timestamp.to_string())
                    .header("X-Window", WINDOW_MS.to_string()),
            )
            .await?;
        decode(&response)
    }

    /// The signature block of a private stream subscription:
    /// `[api key, signature, timestamp, window]`.
    pub(crate) async fn stream_signature(&self) -> Result<[String; 4]> {
        let keys = self.keys()?;
        let timestamp = self.now_ms().await;
        let signature = keys.sign(&signing_string(
            "subscribe",
            &Params::new(),
            timestamp,
            WINDOW_MS,
        ));
        Ok([
            keys.api_key().to_owned(),
            signature,
            timestamp.to_string(),
            WINDOW_MS.to_string(),
        ])
    }

    async fn now_ms(&self) -> i64 {
        Timestamp::now().as_millis() + self.clock_offset().await
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                // `/api/v1/time` answers with bare milliseconds as text.
                let url = format!("{}/api/v1/time", self.base_url);
                let before = Timestamp::now().as_millis();
                let measured = match self.http.send(self.http.client().get(url)).await {
                    Ok(r) if r.status.is_success() => r.body.trim().parse::<i64>().ok(),
                    _ => None,
                };
                match measured {
                    Some(server) => {
                        let after = Timestamp::now().as_millis();
                        server - (before + after) / 2
                    }
                    None => {
                        tracing::warn!(
                            "Backpack server time unavailable; signing with the local clock"
                        );
                        0
                    }
                }
            })
            .await
    }
}

fn decode<T: DeserializeOwned>(response: &HttpResponse) -> Result<T> {
    if response.status.is_success() {
        return response.json();
    }
    if let Some(error) = response.transport_error() {
        return Err(error);
    }
    match serde_json::from_str::<ApiError>(&response.body) {
        Ok(error) => Err(map_error(&error)),
        Err(_) => Err(response.status_error()),
    }
}

pub(crate) fn map_error(error: &ApiError) -> ExchangeError {
    let message = format!("{}: {}", error.code, truncate(&error.message, 300));
    match error.code.as_str() {
        "UNAUTHORIZED" | "FORBIDDEN" | "INVALID_SIGNATURE" | "ACCOUNT_DEACTIVATED" => {
            ExchangeError::Auth(message)
        }
        "TOO_MANY_REQUESTS" => ExchangeError::RateLimited { retry_after: None },
        "SERVER_ERROR" | "MAINTENANCE" | "TIMEOUT" => ExchangeError::Network(message),
        _ => ExchangeError::Rejected {
            code: None,
            message,
        },
    }
}

/// Half of Backpack's 2000 requests per minute per IP and 1000 weight per
/// minute per account (weight 1 for what we call).
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![
        Limit::new("ip", 1000, Duration::from_secs(60)),
        Limit::new("account", 500, Duration::from_secs(60)).path("/api/v1/order"),
        Limit::new("capital", 500, Duration::from_secs(60)).path("/api/v1/capital"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signature, Verifier, VerifyingKey};
    use serde_json::json;

    /// A key pair as Backpack issues it, from a fixed seed.
    pub(crate) fn test_credentials(seed_byte: u8) -> Credentials {
        let key = SigningKey::from_bytes(&[seed_byte; 32]);
        Credentials::new(
            base64_encode(key.verifying_key().to_bytes()),
            base64_encode([seed_byte; 32]),
        )
    }

    fn params(value: Value) -> Params {
        value.as_object().unwrap().clone()
    }

    #[test]
    fn signing_strings_match_the_documented_examples() {
        // Backpack's documented orderCancel example.
        assert_eq!(
            signing_string(
                "orderCancel",
                &params(json!({"symbol": "BTC_USDT", "orderId": "28"})),
                1614550000000,
                5000
            ),
            "instruction=orderCancel&orderId=28&symbol=BTC_USDT&timestamp=1614550000000&window=5000"
        );
        assert_eq!(
            signing_string("balanceQuery", &Params::new(), 1614550000000, 5000),
            "instruction=balanceQuery&timestamp=1614550000000&window=5000"
        );
        // Booleans and numbers as plain text, keys sorted.
        assert_eq!(
            signing_string(
                "orderExecute",
                &params(json!({"quantity": "0.5", "postOnly": true, "clientId": 4294967295u32})),
                1,
                5000
            ),
            "instruction=orderExecute&clientId=4294967295&postOnly=true&quantity=0.5&timestamp=1&window=5000"
        );
    }

    #[test]
    fn rfc8032_test_vector() {
        // RFC 8032 section 7.1, test 1: the empty message.
        let seed: [u8; 32] =
            hex_bytes("9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60");
        let keys = KeyPair::new(&Credentials::new(
            base64_encode(hex_bytes::<32>(
                "d75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a",
            )),
            base64_encode(seed),
        ))
        .unwrap();
        let expected = hex_bytes::<64>(
            "e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e065224901555fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b",
        );
        assert_eq!(keys.sign(""), base64_encode(expected));
    }

    #[test]
    fn signatures_verify_against_the_api_key() {
        let credentials = test_credentials(1);
        let keys = KeyPair::new(&credentials).unwrap();
        let message = "instruction=balanceQuery&timestamp=1614550000000&window=5000";
        let public: [u8; 32] = base64_decode(&credentials.api_key)
            .unwrap()
            .try_into()
            .unwrap();
        let signature: [u8; 64] = base64_decode(&keys.sign(message))
            .unwrap()
            .try_into()
            .unwrap();
        VerifyingKey::from_bytes(&public)
            .unwrap()
            .verify(message.as_bytes(), &Signature::from_bytes(&signature))
            .expect("signature verifies");
    }

    #[test]
    fn bad_secrets_are_refused_up_front() {
        let good = test_credentials(1);
        let refused = |c: Credentials| matches!(KeyPair::new(&c), Err(ExchangeError::Auth(_)));
        assert!(refused(Credentials::new(
            good.api_key.clone(),
            "not base64!!"
        )));
        assert!(refused(Credentials::new(
            good.api_key.clone(),
            base64_encode(b"short")
        )));
        // A key from another pair.
        assert!(refused(Credentials::new(
            test_credentials(2).api_key,
            good.secret()
        )));
        // The key pair never shows its secret.
        assert!(!format!("{:?}", KeyPair::new(&good).unwrap()).contains(good.secret()));
    }

    #[test]
    fn error_codes() {
        let e = |code: &str| {
            map_error(&ApiError {
                code: code.into(),
                message: "m".into(),
            })
        };
        assert!(matches!(e("INVALID_SIGNATURE"), ExchangeError::Auth(_)));
        assert!(matches!(
            e("TOO_MANY_REQUESTS"),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(e("MAINTENANCE"), ExchangeError::Network(_)));
        assert_eq!(
            e("INSUFFICIENT_FUNDS"),
            ExchangeError::Rejected {
                code: None,
                message: "INSUFFICIENT_FUNDS: m".into()
            }
        );
    }

    fn hex_bytes<const N: usize>(hex: &str) -> [u8; N] {
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        bytes.try_into().unwrap()
    }
}
