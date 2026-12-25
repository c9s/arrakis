//! Signed REST requests to OKX API v5.
//!
//! A private request carries `OK-ACCESS-KEY`, `OK-ACCESS-PASSPHRASE`,
//! `OK-ACCESS-TIMESTAMP` (ISO 8601 UTC with milliseconds, within 30 s of
//! the server clock) and `OK-ACCESS-SIGN`: the base64 HMAC-SHA256 of
//! `timestamp + METHOD + path?query + body`.

use arrakis_exchange::{Limit, RateLimiter};
use std::fmt;
use std::time::Duration;

use arrakis_exchange::auth::hmac_sha256_base64;
use arrakis_exchange::http::query_string;
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_types::{ExchangeError, Timestamp};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::sync::OnceCell;

use crate::model::{Envelope, ServerTime};

/// API key, secret and the passphrase chosen when the key was created.
#[derive(Clone)]
pub(crate) struct Keys {
    pub credentials: Credentials,
    pub passphrase: String,
}

impl fmt::Debug for Keys {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Keys")
            .field("credentials", &self.credentials)
            .field("passphrase", &"<redacted>")
            .finish()
    }
}

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    keys: Option<Keys>,
    /// Sends `x-simulated-trading: 1`, for OKX demo trading keys.
    demo_trading: bool,
    /// Server clock minus ours, in milliseconds; measured on first use.
    clock_offset: OnceCell<i64>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, keys: Option<Keys>, demo_trading: bool) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
            base_url: base_url.trim_end_matches('/').to_owned(),
            keys,
            demo_trading,
            clock_offset: OnceCell::new(),
        })
    }

    pub(crate) fn keys(&self) -> Option<&Keys> {
        self.keys.as_ref()
    }

    /// Server time, for signing: local time plus the measured offset.
    pub(crate) async fn server_now(&self) -> Timestamp {
        Timestamp::from_millis(Timestamp::now().as_millis() + self.clock_offset().await)
    }

    fn url(&self, path: &str, query: &str) -> String {
        if query.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            format!("{}{path}?{query}", self.base_url)
        }
    }

    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let mut request = self
            .http
            .client()
            .get(self.url(path, &query_string(params)));
        if self.demo_trading {
            request = request.header("x-simulated-trading", "1");
        }
        envelope(&self.http.send(request).await?)?.into_data()
    }

    /// A signed request; `query` for GET, `body` (JSON) for POST.
    pub(crate) async fn signed(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<Envelope> {
        let keys = self
            .keys
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no OKX API credentials configured".into()))?;
        let query = query_string(query);
        let request_path = if query.is_empty() {
            path.to_owned()
        } else {
            format!("{path}?{query}")
        };
        let body = body.map(Value::to_string).unwrap_or_default();
        let timestamp = iso_timestamp(self.server_now().await);
        let signature = sign(
            keys.credentials.secret(),
            &timestamp,
            method.as_str(),
            &request_path,
            &body,
        );
        let mut request = self
            .http
            .client()
            .request(method, self.url(path, &query))
            .header("Content-Type", "application/json")
            .header("OK-ACCESS-KEY", &keys.credentials.api_key)
            .header("OK-ACCESS-PASSPHRASE", &keys.passphrase)
            .header("OK-ACCESS-TIMESTAMP", timestamp)
            .header("OK-ACCESS-SIGN", signature);
        if !body.is_empty() {
            request = request.body(body);
        }
        if self.demo_trading {
            request = request.header("x-simulated-trading", "1");
        }
        tracing::debug!(path, "signed OKX request");
        envelope(&self.http.send(request).await?)
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                match self.public::<Vec<ServerTime>>("/api/v5/public/time", &[]).await {
                    Ok(t) if !t.is_empty() => t[0].ts - Timestamp::now().as_millis(),
                    Ok(_) => 0,
                    Err(e) => {
                        tracing::warn!(error = %e, "could not read OKX server time; using the local clock");
                        0
                    }
                }
            })
            .await
    }
}

/// `2020-12-08T09:08:57.715Z`.
pub(crate) fn iso_timestamp(t: Timestamp) -> String {
    t.to_string()
}

/// Base64 HMAC-SHA256 of `timestamp + method + request_path + body`; the
/// WebSocket login signs `timestamp + "GET/users/self/verify"`.
pub(crate) fn sign(
    secret: &str,
    timestamp: &str,
    method: &str,
    request_path: &str,
    body: &str,
) -> String {
    hmac_sha256_base64(secret, &format!("{timestamp}{method}{request_path}{body}"))
}

/// The response envelope, after HTTP-level errors.
fn envelope(response: &HttpResponse) -> Result<Envelope> {
    if let Some(error) = response.transport_error() {
        return Err(error);
    }
    match serde_json::from_str::<Envelope>(&response.body) {
        Ok(env) if response.status.is_success() || env.code != "0" => Ok(env),
        _ => Err(response.status_error()),
    }
}

impl Envelope {
    /// `data` of a successful response; any other code is an error.
    pub(crate) fn into_data<T: DeserializeOwned>(self) -> Result<T> {
        if self.code != "0" {
            return Err(self.error());
        }
        decode(self.data)
    }

    /// Per-item results of an order operation: OKX answers code `1` (all
    /// failed) or `2` (some failed) with an `sCode` per item, which the
    /// caller reads. Other codes fail the whole request.
    pub(crate) fn into_items<T: DeserializeOwned>(self) -> Result<Vec<T>> {
        match self.code.as_str() {
            "0" | "1" | "2" if self.data.is_array() => decode(self.data),
            _ => Err(self.error()),
        }
    }

    fn error(&self) -> ExchangeError {
        // An order operation that failed names the reason per item.
        let item = self.data.get(0);
        let s_code = item.and_then(|i| i.get("sCode")).and_then(Value::as_str);
        let s_msg = item.and_then(|i| i.get("sMsg")).and_then(Value::as_str);
        match (s_code, s_msg) {
            (Some(code), Some(msg)) if code != "0" => error_for(code, msg),
            _ => error_for(&self.code, &self.msg),
        }
    }
}

fn decode<T: DeserializeOwned>(data: Value) -> Result<T> {
    serde_json::from_value(data).map_err(|e| ExchangeError::Other(format!("bad OKX response: {e}")))
}

/// OKX error codes: 50011 / 50061 rate limits, 501xx authentication,
/// a few "busy" codes that are worth a retry, everything else a refusal.
pub(crate) fn error_for(code: &str, msg: &str) -> ExchangeError {
    let number = code.parse::<i64>().ok();
    match number {
        Some(50011 | 50061) => ExchangeError::RateLimited { retry_after: None },
        Some(50100..=50119) => ExchangeError::Auth(format!("{msg} (code {code})")),
        Some(50001 | 50004 | 50013 | 50026) => {
            ExchangeError::Network(format!("{msg} (code {code})"))
        }
        _ => ExchangeError::Rejected {
            code: number,
            message: msg.to_owned(),
        },
    }
}

/// Half of OKX's per-endpoint limits (public per IP, private per user, per
/// 2 s): candles 40, history candles 20, instruments 20, orders 60.
fn rate_limits() -> RateLimiter {
    let two = Duration::from_secs(2);
    RateLimiter::new(vec![
        Limit::new("candles", 20, two).path("/api/v5/market/candles"),
        Limit::new("history candles", 10, two).path("/api/v5/market/history-candles"),
        Limit::new("instruments", 10, two).path("/api/v5/public/instruments"),
        Limit::new("time", 5, two).path("/api/v5/public/time"),
        Limit::new("orders", 30, two).path("/api/v5/trade/"),
        Limit::new("account", 5, two).path("/api/v5/account/"),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_have_milliseconds() {
        assert_eq!(
            iso_timestamp(Timestamp::from_millis(1_607_418_537_715)),
            "2020-12-08T09:08:57.715Z"
        );
        assert_eq!(
            iso_timestamp(Timestamp::from_millis(1_607_418_537_000)),
            "2020-12-08T09:08:57.000Z"
        );
    }

    #[test]
    fn signature_matches_the_documented_scheme() {
        // Computed independently: printf '%s' '2020-12-08T09:08:57.715ZGET/api/v5/account/balance?ccy=BTC'
        //   | openssl dgst -sha256 -hmac secret -binary | base64
        assert_eq!(
            sign(
                "secret",
                "2020-12-08T09:08:57.715Z",
                "GET",
                "/api/v5/account/balance?ccy=BTC",
                ""
            ),
            "wpDvCwYCprcMQsQkxWJiWy+YADoQE4ep+OEKKLimMoY="
        );
    }

    #[test]
    fn error_codes() {
        assert!(matches!(
            error_for("50011", "too many"),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            error_for("50113", "Invalid Sign"),
            ExchangeError::Auth(_)
        ));
        assert!(matches!(
            error_for("50013", "busy"),
            ExchangeError::Network(_)
        ));
        assert!(matches!(
            error_for("51008", "Insufficient balance"),
            ExchangeError::Rejected {
                code: Some(51008),
                ..
            }
        ));
    }

    #[test]
    fn envelope_errors_prefer_the_item_reason() {
        let env: Envelope = serde_json::from_str(
            r#"{"code":"1","msg":"","data":[{"ordId":"","clOrdId":"","sCode":"51008","sMsg":"Insufficient balance"}]}"#,
        )
        .unwrap();
        let err = env.into_data::<Value>().unwrap_err();
        assert!(
            matches!(&err, ExchangeError::Rejected { code: Some(51008), message } if message == "Insufficient balance"),
            "{err:?}"
        );
    }
}
