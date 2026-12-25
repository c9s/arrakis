//! Signed REST requests to the KuCoin API.
//!
//! A private request carries `KC-API-SIGN`: the base64 HMAC-SHA256 of
//! `timestamp + METHOD + path?query + body`, with the timestamp (ms, within
//! 5 s of the server clock) in `KC-API-TIMESTAMP`. API key version 2 also
//! signs the passphrase: `KC-API-PASSPHRASE` is its base64 HMAC-SHA256.
//! Every response is wrapped in `{"code", "msg", "data"}`, and `code` is
//! `"200000"` on success, whatever the HTTP status says.

use arrakis_exchange::auth::hmac_sha256_base64;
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

const SUCCESS: &str = "200000";

/// Credentials with the passphrase they were created with.
#[derive(Clone)]
pub(crate) struct Auth {
    pub(crate) credentials: Credentials,
    passphrase: String,
}

impl std::fmt::Debug for Auth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Auth")
            .field("credentials", &self.credentials)
            .field("passphrase", &"<redacted>")
            .finish()
    }
}

impl Auth {
    pub(crate) fn new(credentials: Credentials, passphrase: String) -> Self {
        Self {
            credentials,
            passphrase,
        }
    }

    /// The `KC-API-*` headers for a request.
    pub(crate) fn headers(
        &self,
        timestamp: i64,
        method: &Method,
        path_and_query: &str,
        body: &str,
    ) -> [(&'static str, String); 5] {
        let secret = self.credentials.secret();
        let prehash = format!("{timestamp}{}{path_and_query}{body}", method.as_str());
        [
            ("KC-API-KEY", self.credentials.api_key.clone()),
            ("KC-API-SIGN", hmac_sha256_base64(secret, &prehash)),
            ("KC-API-TIMESTAMP", timestamp.to_string()),
            (
                "KC-API-PASSPHRASE",
                hmac_sha256_base64(secret, &self.passphrase),
            ),
            ("KC-API-KEY-VERSION", "2".into()),
        ]
    }
}

#[derive(Debug)]
pub(crate) struct RestClient {
    http: HttpClient,
    base_url: String,
    auth: Option<Auth>,
    /// Server clock minus ours, in milliseconds; measured on first use.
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

    pub(crate) fn has_auth(&self) -> bool {
        self.auth.is_some()
    }

    pub(crate) async fn public<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        params: &[(&str, String)],
    ) -> Result<T> {
        let url = if params.is_empty() {
            format!("{}{path}", self.base_url)
        } else {
            format!("{}{path}?{}", self.base_url, query_string(params))
        };
        let response = self
            .http
            .send(self.http.client().request(method, url))
            .await?;
        unwrap(&response)
    }

    /// A signed request; `body` is sent as JSON (POST), `query` in the URL.
    pub(crate) async fn signed<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
        body: Option<&Value>,
    ) -> Result<T> {
        let auth = self
            .auth
            .as_ref()
            .ok_or_else(|| ExchangeError::Auth("no KuCoin API credentials configured".into()))?;
        let path_and_query = if query.is_empty() {
            path.to_owned()
        } else {
            format!("{path}?{}", query_string(query))
        };
        let body = body.map(Value::to_string).unwrap_or_default();
        let timestamp = Timestamp::now().as_millis() + self.clock_offset().await;
        let mut request = self
            .http
            .client()
            .request(method.clone(), format!("{}{path_and_query}", self.base_url))
            .header("Content-Type", "application/json");
        for (name, value) in auth.headers(timestamp, &method, &path_and_query, &body) {
            request = request.header(name, value);
        }
        if !body.is_empty() {
            request = request.body(body);
        }
        tracing::debug!(%method, path, "signed KuCoin request");
        let response = self.http.send(request).await?;
        unwrap(&response)
    }

    async fn clock_offset(&self) -> i64 {
        *self
            .clock_offset
            .get_or_init(|| async {
                match self.public::<i64>(Method::GET, "/api/v1/timestamp", &[]).await {
                    Ok(server) => server - Timestamp::now().as_millis(),
                    Err(e) => {
                        tracing::warn!(error = %e, "could not read KuCoin server time; using the local clock");
                        0
                    }
                }
            })
            .await
    }
}

/// The `data` of a successful response, or the error the response carries.
pub(crate) fn unwrap<T: DeserializeOwned>(response: &HttpResponse) -> Result<T> {
    if let Some(error) = response.transport_error() {
        return Err(error);
    }
    let envelope: Envelope<Value> = match serde_json::from_str(&response.body) {
        Ok(envelope) => envelope,
        Err(_) if !response.status.is_success() => return Err(response.status_error()),
        Err(e) => {
            return Err(ExchangeError::Other(format!(
                "bad KuCoin response: {e}: {}",
                truncate(&response.body, 256)
            )));
        }
    };
    if envelope.code != SUCCESS {
        return Err(code_error(&envelope.code, envelope.msg.unwrap_or_default()));
    }
    serde_json::from_value(envelope.data.unwrap_or(Value::Null)).map_err(|e| {
        ExchangeError::Other(format!(
            "unexpected KuCoin data: {e}: {}",
            truncate(&response.body, 256)
        ))
    })
}

/// KuCoin error codes: `4000xx` are authentication failures, `429000` is
/// the rate limit; anything else is a rejection.
pub(crate) fn code_error(code: &str, message: String) -> ExchangeError {
    match code {
        "429000" => ExchangeError::RateLimited { retry_after: None },
        "400001" | "400002" | "400003" | "400004" | "400005" | "400006" | "400007" | "411100" => {
            ExchangeError::Auth(format!("{message} (code {code})"))
        }
        _ => ExchangeError::Rejected {
            code: code.parse().ok(),
            message,
        },
    }
}

/// Half of KuCoin's pools: public 2000 weight per 30 s per IP, spot 4000
/// per 30 s per account (the lowest VIP level). Weights per endpoint docs.
fn rate_limits() -> RateLimiter {
    let window = Duration::from_secs(30);
    RateLimiter::new(vec![
        Limit::new("public", 1000, window)
            .path("/api/v1/market/")
            .weigh(public_weight),
        Limit::new("symbols", 1000, window)
            .path("/api/v2/symbols")
            .weigh(|_| 4),
        Limit::new("bullet", 1000, window)
            .path("/api/v1/bullet-public")
            .weigh(|_| 10),
        Limit::new("spot", 2000, window)
            .path("/api/v1/orders")
            .weigh(|_| 2),
        Limit::new("accounts", 2000, window)
            .path("/api/v1/accounts")
            .weigh(|_| 5),
    ])
}

fn public_weight(url: &reqwest::Url) -> u32 {
    if url.path().starts_with("/api/v1/market/orderbook/level2") {
        2
    } else {
        3
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrakis_exchange::auth::hmac_sha256_base64;

    #[test]
    fn signs_timestamp_method_path_and_body() {
        let auth = Auth::new(Credentials::new("key", "secret"), "s3cr3t-pp".into());
        let headers = auth.headers(
            1_700_000_000_000,
            &Method::POST,
            "/api/v1/orders",
            r#"{"a":"1"}"#,
        );
        let get = |name: &str| {
            headers
                .iter()
                .find(|(n, _)| *n == name)
                .map(|(_, v)| v.as_str())
                .unwrap()
        };
        assert_eq!(get("KC-API-KEY"), "key");
        assert_eq!(get("KC-API-TIMESTAMP"), "1700000000000");
        assert_eq!(
            get("KC-API-SIGN"),
            hmac_sha256_base64("secret", r#"1700000000000POST/api/v1/orders{"a":"1"}"#)
        );
        assert_eq!(
            get("KC-API-PASSPHRASE"),
            hmac_sha256_base64("secret", "s3cr3t-pp")
        );
        assert_eq!(get("KC-API-KEY-VERSION"), "2");
        assert!(!format!("{auth:?}").contains("s3cr3t-pp"));
    }

    #[test]
    fn error_codes() {
        assert!(matches!(
            code_error("400005", "Invalid KC-API-SIGN".into()),
            ExchangeError::Auth(_)
        ));
        assert!(matches!(
            code_error("429000", "Too many requests".into()),
            ExchangeError::RateLimited { .. }
        ));
        assert!(matches!(
            code_error("200004", "Balance insufficient!".into()),
            ExchangeError::Rejected {
                code: Some(200004),
                ..
            }
        ));
    }
}
