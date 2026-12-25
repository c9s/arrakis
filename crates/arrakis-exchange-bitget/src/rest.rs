//! Signed REST requests to Bitget API v2.
//!
//! A private request carries `ACCESS-KEY`, `ACCESS-PASSPHRASE`,
//! `ACCESS-TIMESTAMP` (milliseconds, within 30 s of the server clock) and
//! `ACCESS-SIGN`: the base64 HMAC-SHA256 of
//! `timestamp + METHOD + path [+ "?" + query] + body`.
//! Every response is a `{code, msg, data}` envelope; `code` is `"00000"` on
//! success, and errors come with an HTTP 4xx status and the same envelope.

use arrakis_exchange::auth::hmac_sha256_base64;
use arrakis_exchange::http::query_string;
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_exchange::{Limit, RateLimiter};
use arrakis_types::{ExchangeError, Timestamp};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::time::Duration;
use tokio::sync::OnceCell;

use crate::model::{Envelope, SUCCESS, ServerTime};

/// Codes that mean the key, passphrase, signature or permissions are wrong.
const AUTH_ERRORS: [i64; 13] = [
    40001, 40002, 40003, 40004, 40005, 40006, 40009, 40011, 40012, 40013, 40014, 40018, 40037,
];

/// What a signed request sends: query parameters or a JSON body.
pub(crate) enum Payload {
    Query(Vec<(&'static str, String)>),
    Json(Value),
}

/// API key, secret and the passphrase chosen when the key was created.
#[derive(Clone)]
pub(crate) struct Signer {
    pub(crate) credentials: Credentials,
    pub(crate) passphrase: String,
}

impl std::fmt::Debug for Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signer")
            .field("credentials", &self.credentials)
            .field("passphrase", &"<redacted>")
            .finish()
    }
}

impl Signer {
    /// `ACCESS-SIGN` over the already-encoded request.
    pub(crate) fn sign(
        &self,
        timestamp: i64,
        method: &str,
        path_and_query: &str,
        body: &str,
    ) -> String {
        hmac_sha256_base64(
            self.credentials.secret(),
            &format!("{timestamp}{method}{path_and_query}{body}"),
        )
    }
}

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    signer: Option<Signer>,
    /// Server clock minus ours, in milliseconds; measured on first use.
    clock_offset: OnceCell<i64>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, signer: Option<Signer>) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            signer,
            clock_offset: OnceCell::new(),
        })
    }

    pub(crate) fn signer(&self) -> Option<&Signer> {
        self.signer.as_ref()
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

    pub(crate) async fn signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        payload: Payload,
    ) -> Result<T> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no API credentials configured".into()))?;
        let (path_and_query, body) = match &payload {
            Payload::Query(params) if params.is_empty() => (path.to_owned(), String::new()),
            Payload::Query(params) => (format!("{path}?{}", query_string(params)), String::new()),
            Payload::Json(value) => (path.to_owned(), value.to_string()),
        };
        let timestamp = Timestamp::now().as_millis() + self.clock_offset().await;
        let signature = signer.sign(timestamp, method.as_str(), &path_and_query, &body);
        let mut request = self
            .http
            .client()
            .request(method, format!("{}{path_and_query}", self.base_url))
            .header("Content-Type", "application/json")
            .header("locale", "en-US")
            .header("ACCESS-KEY", &signer.credentials.api_key)
            .header("ACCESS-PASSPHRASE", &signer.passphrase)
            .header("ACCESS-TIMESTAMP", timestamp.to_string())
            .header("ACCESS-SIGN", signature);
        if !body.is_empty() {
            request = request.body(body);
        }
        tracing::debug!(path, timestamp, "signed Bitget request");
        let response = self.http.send(request).await?;
        decode(&response)
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                match self.public::<ServerTime>("/api/v2/public/time", &[]).await {
                    Ok(t) => t.server_time - Timestamp::now().as_millis(),
                    Err(e) => {
                        tracing::warn!(error = %e, "could not read Bitget server time; using the local clock");
                        0
                    }
                }
            })
            .await
    }
}

/// The envelope's `data`, or the error the response stands for.
pub(crate) fn decode<T: DeserializeOwned>(response: &HttpResponse) -> Result<T> {
    if let Some(error) = response.transport_error() {
        return Err(error);
    }
    let envelope: Envelope = match response.json() {
        Ok(envelope) => envelope,
        Err(_) if !response.status.is_success() => return Err(response.status_error()),
        Err(e) => return Err(e),
    };
    if envelope.code != SUCCESS {
        return Err(envelope_error(&envelope));
    }
    serde_json::from_value(envelope.data)
        .map_err(|e| ExchangeError::Other(format!("decode Bitget data: {e}")))
}

fn envelope_error(envelope: &Envelope) -> ExchangeError {
    let code = envelope.code.parse::<i64>().ok();
    match code {
        Some(429) => ExchangeError::RateLimited { retry_after: None },
        Some(c) if AUTH_ERRORS.contains(&c) => {
            ExchangeError::Auth(format!("{} (code {c})", envelope.msg))
        }
        _ => ExchangeError::Rejected {
            code,
            message: envelope.msg.clone(),
        },
    }
}

/// Half of Bitget's limits: 20 per second per endpoint for market data
/// (per IP), 10 per second for orders (per account), 8000 per minute per IP
/// overall.
fn rate_limits() -> RateLimiter {
    let second = Duration::from_secs(1);
    RateLimiter::new(vec![
        Limit::new("ip", 4000, Duration::from_secs(60)),
        Limit::new("candles", 10, second).path("/api/v2/spot/market/candles"),
        Limit::new("symbols", 10, second).path("/api/v2/spot/public/symbols"),
        Limit::new("time", 10, second).path("/api/v2/public/time"),
        Limit::new("orders", 5, second).path("/api/v2/spot/trade/"),
        Limit::new("assets", 5, second).path("/api/v2/spot/account/"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_exchange::auth::base64_encode;

    #[test]
    fn signature_matches_bitget_documentation_layout() {
        let signer = Signer {
            credentials: Credentials::new("key", "secret"),
            passphrase: "pass".into(),
        };
        let sig = signer.sign(
            1700000000000,
            "GET",
            "/api/v2/spot/account/assets?assetType=hold_only",
            "",
        );
        let expected = base64_encode(arrakis_exchange::auth::hmac_sha256(
            b"secret",
            b"1700000000000GET/api/v2/spot/account/assets?assetType=hold_only",
        ));
        assert_eq!(sig, expected);
        assert!(!format!("{signer:?}").contains("pass\""));
    }

    #[test]
    fn envelope_errors() {
        let e = |code: &str| {
            envelope_error(&Envelope {
                code: code.into(),
                msg: "m".into(),
                data: Value::Null,
            })
        };
        assert!(matches!(e("40018"), ExchangeError::Auth(_)));
        assert!(matches!(e("429"), ExchangeError::RateLimited { .. }));
        assert!(matches!(
            e("43025"),
            ExchangeError::Rejected {
                code: Some(43025),
                ..
            }
        ));
    }
}
