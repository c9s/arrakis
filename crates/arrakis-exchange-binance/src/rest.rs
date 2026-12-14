//! Signed and public REST requests, with Binance error codes mapped to
//! [`ExchangeError`].

use std::time::Duration;

use arrakis_exchange::{Credentials, Result};
use arrakis_types::{ExchangeError, Timestamp};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::{Method, StatusCode, header::HeaderMap};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use sha2::Sha256;

const RECV_WINDOW_MS: u64 = 5_000;

pub(crate) type Params = Vec<(&'static str, String)>;

#[derive(Debug, Clone)]
pub(crate) struct RestClient {
    http: reqwest::Client,
    base_url: String,
    credentials: Option<Credentials>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, credentials: Option<Credentials>) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| ExchangeError::Other(format!("http client: {e}")))?;
        Ok(Self {
            http,
            base_url: base_url.to_owned(),
            credentials,
        })
    }

    pub(crate) fn credentials(&self) -> Option<&Credentials> {
        self.credentials.as_ref()
    }

    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        path: &str,
        params: Params,
    ) -> Result<T> {
        let url = format!("{}{path}?{}", self.base_url, encode(&params));
        self.send(self.http.get(url)).await
    }

    pub(crate) async fn signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        mut params: Params,
    ) -> Result<T> {
        let creds = self.credentials.as_ref().ok_or_else(missing_credentials)?;
        params.push(("timestamp", Timestamp::now().as_millis().to_string()));
        params.push(("recvWindow", RECV_WINDOW_MS.to_string()));
        let query = encode(&params);
        // The API key travels in a header and the signature is appended
        // below, so the query itself carries no secret.
        tracing::debug!(%method, path, %query, "signed request");
        let signature = sign(creds.secret(), &query);
        let url = format!("{}{path}?{query}&signature={signature}", self.base_url);
        self.send(
            self.http
                .request(method, url)
                .header("X-MBX-APIKEY", &creds.api_key),
        )
        .await
    }

    async fn send<T: DeserializeOwned>(&self, request: reqwest::RequestBuilder) -> Result<T> {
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
        if !status.is_success() {
            return Err(map_error(status, &headers, &body));
        }
        // Some endpoints (listen key keepalive) answer with an empty body.
        let body = if body.trim().is_empty() {
            "null".to_owned()
        } else {
            body
        };
        serde_json::from_str(&body).map_err(|e| {
            ExchangeError::Other(format!("decode response: {e}: {}", truncate(&body, 300)))
        })
    }
}

pub(crate) fn missing_credentials() -> ExchangeError {
    ExchangeError::Auth("no API credentials configured".into())
}

pub(crate) fn encode(params: &[(&str, String)]) -> String {
    form_urlencoded::Serializer::new(String::new())
        .extend_pairs(params.iter().map(|(k, v)| (*k, v.as_str())))
        .finish()
}

/// Hex HMAC-SHA256 of `payload`, as Binance expects for `signature`.
pub(crate) fn sign(secret: &str, payload: &str) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(payload.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

#[derive(Deserialize)]
struct ApiError {
    code: i64,
    msg: String,
}

/// Binance error code for "Unknown order sent." (nothing to cancel).
pub(crate) const UNKNOWN_ORDER: i64 = -2011;

fn map_error(status: StatusCode, headers: &HeaderMap, body: &str) -> ExchangeError {
    // 429: over the rate limit. 418: IP banned for ignoring 429s.
    if status == StatusCode::TOO_MANY_REQUESTS || status.as_u16() == 418 {
        let retry_after = headers
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_secs);
        return ExchangeError::RateLimited { retry_after };
    }
    // 5xx: Binance says the execution status is unknown.
    if status.is_server_error() {
        return ExchangeError::Network(format!("HTTP {status}: {}", truncate(body, 300)));
    }
    match serde_json::from_str::<ApiError>(body) {
        // -1022 invalid signature, -2014 bad API key format, -2015 invalid key/IP/permissions.
        Ok(e) if matches!(e.code, -1022 | -2014 | -2015) => ExchangeError::Auth(e.msg),
        Ok(e) => ExchangeError::Rejected {
            code: Some(e.code),
            message: e.msg,
        },
        Err(_) => ExchangeError::Rejected {
            code: None,
            message: format!("HTTP {status}: {}", truncate(body, 300)),
        },
    }
}

fn truncate(s: &str, max: usize) -> &str {
    match s.char_indices().nth(max) {
        Some((i, _)) => &s[..i],
        None => s,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature_matches_binance_docs_example() {
        // Example from the Binance spot API docs (SIGNED endpoint security).
        let secret = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
        let payload = "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559";
        assert_eq!(
            sign(secret, payload),
            "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71"
        );
    }

    #[test]
    fn error_mapping() {
        let h = HeaderMap::new();
        let e = map_error(
            StatusCode::BAD_REQUEST,
            &h,
            r#"{"code":-2015,"msg":"Invalid API-key"}"#,
        );
        assert!(matches!(e, ExchangeError::Auth(_)));
        let e = map_error(
            StatusCode::BAD_REQUEST,
            &h,
            r#"{"code":-1013,"msg":"Filter failure"}"#,
        );
        assert_eq!(
            e,
            ExchangeError::Rejected {
                code: Some(-1013),
                message: "Filter failure".into()
            }
        );
        let mut h = HeaderMap::new();
        h.insert(reqwest::header::RETRY_AFTER, "7".parse().unwrap());
        let e = map_error(StatusCode::TOO_MANY_REQUESTS, &h, "");
        assert_eq!(
            e,
            ExchangeError::RateLimited {
                retry_after: Some(Duration::from_secs(7))
            }
        );
        assert!(map_error(StatusCode::BAD_GATEWAY, &h, "").is_retryable());
    }
}
