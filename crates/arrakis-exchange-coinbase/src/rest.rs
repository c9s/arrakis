//! Signed REST requests to the Coinbase Exchange API.
//!
//! A private request carries `CB-ACCESS-KEY`, `CB-ACCESS-PASSPHRASE`,
//! `CB-ACCESS-TIMESTAMP` (seconds) and `CB-ACCESS-SIGN`: the base64
//! HMAC-SHA256, keyed with the base64-decoded secret, of
//! `timestamp + METHOD + path?query + body`. Coinbase refuses timestamps
//! more than 30 s from its clock, so ours is corrected by the offset to
//! `GET /time`, measured once.

use arrakis_exchange::auth::{base64_decode, base64_encode, hmac_sha256};
use arrakis_exchange::http::{query_string, truncate};
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_exchange::{Limit, RateLimiter};
use arrakis_types::{ExchangeError, Timestamp};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use std::time::Duration;
use tokio::sync::OnceCell;

use crate::model::{ErrorBody, ServerTime};

/// A key, its passphrase and its decoded secret.
pub(crate) struct Auth {
    pub credentials: Credentials,
    pub passphrase: String,
    secret: Vec<u8>,
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auth")
            .field("credentials", &self.credentials)
            .field("passphrase", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl Auth {
    pub(crate) fn new(credentials: Credentials, passphrase: String) -> Result<Self> {
        let secret = base64_decode(credentials.secret())
            .map_err(|_| ExchangeError::Auth("the Coinbase API secret is not base64".into()))?;
        Ok(Self {
            credentials,
            passphrase,
            secret,
        })
    }

    /// `CB-ACCESS-SIGN` for one request.
    pub(crate) fn sign(
        &self,
        timestamp: &str,
        method: &str,
        path_and_query: &str,
        body: &str,
    ) -> String {
        let message = format!("{timestamp}{method}{path_and_query}{body}");
        base64_encode(hmac_sha256(&self.secret, message.as_bytes()))
    }
}

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    auth: Option<Auth>,
    /// Server clock minus ours, in seconds; measured on first use.
    clock_offset: OnceCell<i64>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, auth: Option<Auth>) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            auth,
            clock_offset: OnceCell::new(),
        })
    }

    pub(crate) fn auth(&self) -> Option<&Auth> {
        self.auth.as_ref()
    }

    fn path_and_query(path: &str, params: &[(&str, String)]) -> String {
        if params.is_empty() {
            path.to_owned()
        } else {
            format!("{path}?{}", query_string(params))
        }
    }

    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let url = format!("{}{}", self.base_url, Self::path_and_query(path, params));
        let response = self.http.send(self.http.client().get(url)).await?;
        decode(&response)
    }

    /// A signed request; `body` is sent as JSON.
    pub(crate) async fn signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        params: &[(&str, String)],
        body: Option<&serde_json::Value>,
    ) -> Result<T> {
        let auth = self
            .auth
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no Coinbase API credentials configured".into()))?;
        let path_and_query = Self::path_and_query(path, params);
        let body = body.map(ToString::to_string).unwrap_or_default();
        let timestamp = self.timestamp().await.to_string();
        let signature = auth.sign(&timestamp, method.as_str(), &path_and_query, &body);
        let mut request = self
            .http
            .client()
            .request(method, format!("{}{path_and_query}", self.base_url))
            .header("Content-Type", "application/json")
            .header("CB-ACCESS-KEY", &auth.credentials.api_key)
            .header("CB-ACCESS-PASSPHRASE", &auth.passphrase)
            .header("CB-ACCESS-TIMESTAMP", &timestamp)
            .header("CB-ACCESS-SIGN", signature);
        if !body.is_empty() {
            request = request.body(body);
        }
        let response = self.http.send(request).await?;
        decode(&response)
    }

    /// Seconds on the server's clock, for signing (REST and WebSocket).
    pub(crate) async fn timestamp(&self) -> i64 {
        Timestamp::now().as_millis() / 1000 + self.clock_offset().await
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                match self.public::<ServerTime>("/time", &[]).await {
                    #[allow(clippy::cast_possible_truncation)]
                    Ok(time) => time.epoch as i64 - Timestamp::now().as_millis() / 1000,
                    Err(e) => {
                        tracing::warn!(error = %e, "Coinbase server time unavailable; signing with the local clock");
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
    Err(map_error(response))
}

pub(crate) fn map_error(response: &HttpResponse) -> ExchangeError {
    if let Some(error) = response.transport_error() {
        return error;
    }
    let message = serde_json::from_str::<ErrorBody>(&response.body)
        .map(|b| b.message)
        .unwrap_or_else(|_| truncate(&response.body, 300).to_owned());
    match response.status {
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => ExchangeError::Auth(message),
        status => ExchangeError::Rejected {
            code: Some(i64::from(status.as_u16())),
            message,
        },
    }
}

/// Half of Coinbase Exchange's limits: public 10 per second per IP (bursts
/// to 15), private 15 per second per profile (bursts to 30).
fn rate_limits() -> RateLimiter {
    let second = Duration::from_secs(1);
    RateLimiter::new(vec![
        Limit::new("products", 5, second).path("/products"),
        Limit::new("time", 5, second).path("/time"),
        Limit::new("orders", 7, second).path("/orders"),
        Limit::new("accounts", 7, second).path("/accounts"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_matches_coinbase_scheme() {
        // secret "c2VjcmV0" is base64 for "secret".
        let auth = Auth::new(Credentials::new("key", "c2VjcmV0"), "pass".into()).unwrap();
        let expected = base64_encode(hmac_sha256(b"secret", b"1700000000GET/orders?status=open"));
        assert_eq!(
            auth.sign("1700000000", "GET", "/orders?status=open", ""),
            expected
        );
        let body = r#"{"size":"1"}"#;
        let expected = base64_encode(hmac_sha256(
            b"secret",
            format!("1700000000POST/orders{body}").as_bytes(),
        ));
        assert_eq!(auth.sign("1700000000", "POST", "/orders", body), expected);
        assert!(
            !format!("{auth:?}").contains("pass\""),
            "passphrase never printed"
        );
    }

    #[test]
    fn secret_must_be_base64() {
        let err = Auth::new(Credentials::new("key", "not base64!"), "pass".into()).unwrap_err();
        assert!(matches!(err, ExchangeError::Auth(_)), "{err:?}");
    }

    fn response(status: u16, body: &str) -> HttpResponse {
        HttpResponse {
            status: StatusCode::from_u16(status).unwrap(),
            headers: Default::default(),
            body: body.into(),
        }
    }

    #[test]
    fn errors() {
        assert!(
            matches!(map_error(&response(401, r#"{"message":"invalid signature"}"#)), ExchangeError::Auth(m) if m == "invalid signature")
        );
        assert_eq!(
            map_error(&response(400, r#"{"message":"Insufficient funds"}"#)),
            ExchangeError::Rejected {
                code: Some(400),
                message: "Insufficient funds".into()
            }
        );
        assert!(matches!(
            map_error(&response(429, "{}")),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            map_error(&response(503, "down")),
            ExchangeError::Network(_)
        ));
    }
}
