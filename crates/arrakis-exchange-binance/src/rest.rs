//! Signed and public REST requests, with Binance error codes mapped to
//! [`ExchangeError`].

use arrakis_exchange::auth::hmac_sha256_hex;
use arrakis_exchange::http::query_string;
use arrakis_exchange::{Credentials, HttpClient, HttpResponse, Result};
use std::time::Duration;

use arrakis_exchange::{Limit, RateLimiter};
use arrakis_types::{ExchangeError, Timestamp};
use reqwest::Method;
use serde::Deserialize;
use serde::de::DeserializeOwned;

const RECV_WINDOW_MS: u64 = 5_000;

pub(crate) type Params = Vec<(&'static str, String)>;

#[derive(Debug, Clone)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    credentials: Option<Credentials>,
}

impl RestClient {
    pub(crate) fn new(base_url: &str, credentials: Option<Credentials>) -> Result<Self> {
        Ok(Self {
            http: HttpClient::new()?.with_limits(rate_limits()),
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
        self.send(self.http.client().get(url)).await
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
                .client()
                .request(method, url)
                .header("X-MBX-APIKEY", &creds.api_key),
        )
        .await
    }

    /// A `USER_STREAM` request: API key header, no signature.
    pub(crate) async fn keyed<T: DeserializeOwned>(&self, method: Method, path: &str) -> Result<T> {
        let creds = self.credentials.as_ref().ok_or_else(missing_credentials)?;
        let url = format!("{}{path}", self.base_url);
        self.send(
            self.http
                .client()
                .request(method, url)
                .header("X-MBX-APIKEY", &creds.api_key),
        )
        .await
    }

    async fn send<T: DeserializeOwned>(&self, request: reqwest::RequestBuilder) -> Result<T> {
        let response = self.http.send(request).await?;
        if !response.status.is_success() {
            return Err(map_error(&response));
        }
        response.json()
    }
}

pub(crate) fn missing_credentials() -> ExchangeError {
    ExchangeError::Auth("no API credentials configured".into())
}

pub(crate) fn encode(params: &[(&str, String)]) -> String {
    query_string(params)
}

/// Hex HMAC-SHA256 of `payload`, as Binance expects for `signature`.
pub(crate) fn sign(secret: &str, payload: &str) -> String {
    hmac_sha256_hex(secret, payload)
}

#[derive(Deserialize)]
struct ApiError {
    code: i64,
    msg: String,
}

/// Binance error code for "Unknown order sent." (nothing to cancel).
pub(crate) const UNKNOWN_ORDER: i64 = -2011;

/// Futures: "Order's position side does not match user's setting."
const HEDGE_MODE: i64 = -4061;

fn map_error(response: &HttpResponse) -> ExchangeError {
    if let Some(error) = response.transport_error() {
        return error;
    }
    match serde_json::from_str::<ApiError>(&response.body) {
        // -1022 invalid signature, -2014 bad API key format, -2015 invalid key/IP/permissions.
        Ok(e) if matches!(e.code, -1022 | -2014 | -2015) => ExchangeError::Auth(e.msg),
        // Futures: the order's position side does not match the account,
        // i.e. the account is in hedge mode.
        Ok(e) if e.code == HEDGE_MODE => ExchangeError::Unsupported(format!(
            "binance futures hedge mode is not supported, switch the account to one-way mode ({})",
            e.msg
        )),
        Ok(e) => ExchangeError::Rejected {
            code: Some(e.code),
            message: e.msg,
        },
        Err(_) => response.status_error(),
    }
}

/// About half of Binance's limits (per IP, `exchangeInfo.rateLimits`):
/// spot 6000 weight/min, USDT-M futures 2400/min, orders 100/10 s spot and
/// 300/10 s futures. Weights per the endpoint docs; Binance answers 418
/// (an IP ban) to clients that go on after 429s.
fn rate_limits() -> RateLimiter {
    RateLimiter::new(vec![
        Limit::new("spot weight", 3000, Duration::from_secs(60))
            .path("/api/")
            .weigh(spot_weight),
        Limit::new("spot orders", 50, Duration::from_secs(10)).path("/api/v3/order"),
        Limit::new("margin weight", 3000, Duration::from_secs(60)).path("/sapi/"),
        Limit::new("futures weight", 1200, Duration::from_secs(60))
            .path("/fapi/")
            .weigh(futures_weight),
        Limit::new("futures orders", 150, Duration::from_secs(10)).path("/fapi/v1/order"),
    ])
}

fn query_limit(url: &reqwest::Url) -> Option<u32> {
    url.query_pairs()
        .find(|(k, _)| k == "limit")
        .and_then(|(_, v)| v.parse().ok())
}

fn spot_weight(url: &reqwest::Url) -> u32 {
    match url.path() {
        "/api/v3/klines" => 2,
        "/api/v3/exchangeInfo" => 20,
        "/api/v3/depth" => match query_limit(url).unwrap_or(100) {
            0..=100 => 5,
            101..=500 => 25,
            501..=1000 => 50,
            1001..=5000 => 250,
            _ => 500,
        },
        "/api/v3/account" | "/api/v3/openOrders" => 20,
        _ => 2,
    }
}

fn futures_weight(url: &reqwest::Url) -> u32 {
    match url.path() {
        "/fapi/v1/depth" => match query_limit(url).unwrap_or(500) {
            0..=50 => 2,
            51..=100 => 5,
            101..=500 => 10,
            _ => 20,
        },
        "/fapi/v1/klines" => match query_limit(url).unwrap_or(500) {
            0..=99 => 1,
            100..=499 => 2,
            500..=1000 => 5,
            _ => 10,
        },
        "/fapi/v1/exchangeInfo" | "/fapi/v2/balance" => 5,
        "/fapi/v1/openOrders" => 40,
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::StatusCode;
    use reqwest::header::HeaderMap;
    use std::time::Duration;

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
    fn error_mapping() {
        let e = map_error(&response(
            400,
            &[],
            r#"{"code":-2015,"msg":"Invalid API-key"}"#,
        ));
        assert!(matches!(e, ExchangeError::Auth(_)));
        let e = map_error(&response(
            400,
            &[],
            r#"{"code":-1013,"msg":"Filter failure"}"#,
        ));
        assert_eq!(
            e,
            ExchangeError::Rejected {
                code: Some(-1013),
                message: "Filter failure".into()
            }
        );
        let e = map_error(&response(429, &[("retry-after", "7")], ""));
        assert_eq!(
            e,
            ExchangeError::RateLimited {
                retry_after: Some(Duration::from_secs(7))
            }
        );
        assert!(map_error(&response(502, &[], "")).is_retryable());
        // 418: banned for ignoring 429s.
        assert!(matches!(
            map_error(&response(418, &[], "")),
            ExchangeError::RateLimited { .. }
        ));
    }
}
