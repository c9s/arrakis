//! Signed REST requests to Bybit API v5.
//!
//! A private request carries `X-BAPI-API-KEY`, `X-BAPI-TIMESTAMP` (ms),
//! `X-BAPI-RECV-WINDOW` and `X-BAPI-SIGN`: the hex HMAC-SHA256 of
//! `timestamp + api_key + recv_window + payload`, where the payload is the
//! query string of a GET exactly as sent, or the JSON body of a POST.
//! Every response is the `{retCode, retMsg, result, time}` envelope, with
//! HTTP 200 for business errors too.

use arrakis_exchange::auth::hmac_sha256_hex;
use arrakis_exchange::http::{query_string, truncate};
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use arrakis_exchange::{Limit, RateLimiter};
use arrakis_types::{ExchangeError, Timestamp};
use reqwest::Method;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::time::Duration;
use tokio::sync::OnceCell;

use crate::model::Envelope;

/// How long a signed request stays valid after its timestamp.
pub(crate) const RECV_WINDOW_MS: u32 = 5000;

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    credentials: Option<Credentials>,
    /// Server clock minus ours, in milliseconds; measured on first use.
    clock_offset: OnceCell<i64>,
}

/// A decoded `result` and the server time of the response.
pub(crate) struct Response<T> {
    pub result: T,
    pub time: Timestamp,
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
        let url = format!("{}{path}?{}", self.base_url, query_string(params));
        let response = self.http.send(self.http.client().get(url)).await?;
        Ok(decode(&response)?.result)
    }

    pub(crate) async fn get<T: DeserializeOwned>(
        &self,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let query = query_string(params);
        let request = self
            .http
            .client()
            .get(format!("{}{path}?{query}", self.base_url));
        Ok(self.send_signed(request, &query).await?.result)
    }

    pub(crate) async fn post<T: DeserializeOwned>(
        &self,
        path: &str,
        body: &Value,
    ) -> Result<Response<T>> {
        let body = body.to_string();
        let request = self
            .http
            .client()
            .request(Method::POST, format!("{}{path}", self.base_url))
            .body(body.clone());
        self.send_signed(request, &body).await
    }

    async fn send_signed<T: DeserializeOwned>(
        &self,
        request: reqwest::RequestBuilder,
        payload: &str,
    ) -> Result<Response<T>> {
        let credentials = self
            .credentials
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no API credentials configured".into()))?;
        let timestamp = (Timestamp::now().as_millis() + self.clock_offset().await).to_string();
        let signature = sign(credentials, &timestamp, payload);
        let response = self
            .http
            .send(
                request
                    .header("Content-Type", "application/json")
                    .header("X-BAPI-API-KEY", &credentials.api_key)
                    .header("X-BAPI-TIMESTAMP", &timestamp)
                    .header("X-BAPI-RECV-WINDOW", RECV_WINDOW_MS.to_string())
                    .header("X-BAPI-SIGN", signature),
            )
            .await?;
        decode(&response)
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                let url = format!("{}/v5/market/time", self.base_url);
                let measured = async {
                    let response = self.http.send(self.http.client().get(url)).await?;
                    decode::<Value>(&response)
                };
                match measured.await {
                    Ok(r) if r.time.as_millis() > 0 => {
                        r.time.as_millis() - Timestamp::now().as_millis()
                    }
                    Ok(_) => 0,
                    Err(e) => {
                        tracing::warn!(error = %e, "could not read Bybit server time; using the local clock");
                        0
                    }
                }
            })
            .await
    }
}

/// `X-BAPI-SIGN` for a request signed at `timestamp`.
pub(crate) fn sign(credentials: &Credentials, timestamp: &str, payload: &str) -> String {
    hmac_sha256_hex(
        credentials.secret(),
        &format!(
            "{timestamp}{}{RECV_WINDOW_MS}{payload}",
            credentials.api_key
        ),
    )
}

fn decode<T: DeserializeOwned>(response: &HttpResponse) -> Result<Response<T>> {
    let envelope = serde_json::from_str::<Envelope>(&response.body);
    if !response.status.is_success() {
        if let Some(error) = response.transport_error() {
            return Err(error);
        }
        return Err(match envelope {
            Ok(e) if e.ret_code != 0 => map_code(e.ret_code, e.ret_msg),
            _ => response.status_error(),
        });
    }
    let envelope = envelope.map_err(|e| {
        ExchangeError::Other(format!(
            "bad Bybit response ({e}): {}",
            truncate(&response.body, 300)
        ))
    })?;
    if envelope.ret_code != 0 {
        return Err(map_code(envelope.ret_code, envelope.ret_msg));
    }
    let result = serde_json::from_value(envelope.result).map_err(|e| {
        ExchangeError::Other(format!(
            "unexpected Bybit result ({e}): {}",
            truncate(&response.body, 300)
        ))
    })?;
    Ok(Response {
        result,
        time: Timestamp::from_millis(envelope.time),
    })
}

/// `retCode` to an error. Codes from Bybit's v5 error table.
pub(crate) fn map_code(code: i64, message: String) -> ExchangeError {
    let message = format!("{message} (retCode {code})");
    match code {
        // Invalid key, bad signature, permission denied, authentication
        // failed, IP banned, IP not allowed, key expired.
        10003 | 10004 | 10005 | 10007 | 10009 | 10010 | 33004 => ExchangeError::Auth(message),
        // Too many visits; IP rate limit.
        10006 | 10018 => ExchangeError::RateLimited { retry_after: None },
        // Server error or timeout: the request may have been processed.
        10016 | 10019 => ExchangeError::Network(message),
        _ => ExchangeError::Rejected {
            code: Some(code),
            message,
        },
    }
}

/// Half of Bybit's 600 requests per 5 s per IP. Over it Bybit answers 403
/// ("access too frequent") and blocks the IP for at least 10 minutes.
/// Order endpoints: 10 per second per account.
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![
        Limit::new("ip", 300, Duration::from_secs(5)),
        Limit::new("orders", 5, Duration::from_secs(1)).path("/v5/order/"),
    ])
    .pause_on(403)
    .cooldown(Duration::from_secs(600))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_covers_timestamp_key_window_and_payload() {
        let creds = Credentials::new("key", "secret");
        assert_eq!(
            sign(&creds, "1700000000000", "category=spot"),
            hmac_sha256_hex("secret", "1700000000000key5000category=spot")
        );
    }

    #[test]
    fn ret_codes_map_to_error_kinds() {
        assert!(matches!(
            map_code(10004, "sign".into()),
            ExchangeError::Auth(_)
        ));
        assert!(matches!(
            map_code(10006, "slow down".into()),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            map_code(170131, "Insufficient balance.".into()),
            ExchangeError::Rejected {
                code: Some(170131),
                ..
            }
        ));
    }
}
