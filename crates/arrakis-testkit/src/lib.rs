//! Replays recorded HTTP exchanges so adapters can be tested end to end
//! (request building, signing headers, response parsing) without the
//! network.
//!
//! Recordings use bbgo's format, so bbgo's testdata works as is: a JSON
//! array of `{"request": {"method", "url", ...}, "response": {"status_code",
//! "header", "body"}}`. Requests are matched by method and path, in
//! recorded order; query strings and bodies are not compared, because they
//! carry nonces and timestamps. Assert on what the adapter sent with
//! [`ReplayServer::requests`] instead.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use http_body_util::{BodyExt, Full};
use hyper::body::{Bytes, Incoming};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tokio::net::TcpListener;

/// One canned response for `method path`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recording {
    pub method: String,
    pub path: String,
    pub status: u16,
    pub content_type: String,
    pub body: String,
    /// Extra response headers, e.g. `Retry-After`.
    pub headers: Vec<(String, String)>,
}

impl Recording {
    /// A JSON response, for hand-written cases such as errors.
    pub fn json(method: &str, path: &str, status: u16, body: Value) -> Self {
        Self {
            method: method.to_owned(),
            path: path.to_owned(),
            status,
            content_type: "application/json".into(),
            body: body.to_string(),
            headers: Vec::new(),
        }
    }

    /// Adds a response header.
    pub fn with_header(mut self, name: &str, value: &str) -> Self {
        self.headers.push((name.to_owned(), value.to_owned()));
        self
    }
}

/// Parses a bbgo recording file's contents.
pub fn parse_bbgo(json: &str) -> Result<Vec<Recording>, String> {
    let entries: Vec<Value> = serde_json::from_str(json).map_err(|e| e.to_string())?;
    entries
        .iter()
        .map(|entry| {
            let request = &entry["request"];
            let response = &entry["response"];
            let method = request["method"].as_str().ok_or("request without method")?;
            let url = request["url"].as_str().ok_or("request without url")?;
            let path = path_of(url);
            let status = response["status_code"]
                .as_u64()
                .ok_or("response without status_code")?;
            let body = match &response["body"] {
                Value::String(s) => s.clone(),
                Value::Null => String::new(),
                other => other.to_string(),
            };
            let content_type = response["header"]["Content-Type"][0]
                .as_str()
                .unwrap_or("application/json")
                .to_owned();
            Ok(Recording {
                method: method.to_owned(),
                path: path.to_owned(),
                status: u16::try_from(status).map_err(|e| e.to_string())?,
                content_type,
                body,
                headers: Vec::new(),
            })
        })
        .collect()
}

fn path_of(url: &str) -> &str {
    let after_scheme = url.split_once("://").map_or(url, |(_, rest)| rest);
    let path = after_scheme.find('/').map_or("/", |i| &after_scheme[i..]);
    path.split('?').next().unwrap_or(path)
}

/// A request the adapter sent to the replay server.
#[derive(Debug, Clone)]
pub struct ReceivedRequest {
    pub method: String,
    pub path: String,
    /// Raw query string, without `?`.
    pub query: String,
    pub headers: Vec<(String, String)>,
    pub body: String,
}

impl ReceivedRequest {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// Value of a query parameter (not URL-decoded beyond `+` and `%XX`).
    pub fn query_param(&self, name: &str) -> Option<String> {
        self.query
            .split('&')
            .filter_map(|kv| kv.split_once('='))
            .find(|(k, _)| *k == name)
            .map(|(_, v)| {
                let v = v.replace('+', " ");
                percent_decode(&v)
            })
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(b) = u8::from_str_radix(&s[i + 1..i + 3], 16)
        {
            out.push(b);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[derive(Default)]
struct State {
    queue: VecDeque<Recording>,
    received: Vec<ReceivedRequest>,
}

/// A local HTTP server answering from recordings. Stops when dropped.
pub struct ReplayServer {
    base_url: String,
    state: Arc<Mutex<State>>,
    task: tokio::task::JoinHandle<()>,
}

impl ReplayServer {
    pub async fn start(recordings: Vec<Recording>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind replay server");
        let addr: SocketAddr = listener.local_addr().expect("local addr");
        let state = Arc::new(Mutex::new(State {
            queue: recordings.into(),
            received: Vec::new(),
        }));
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                let state = Arc::clone(&shared);
                tokio::spawn(async move {
                    let service = service_fn(move |req| handle(Arc::clone(&state), req));
                    let _ = http1::Builder::new()
                        .serve_connection(TokioIo::new(tcp), service)
                        .await;
                });
            }
        });
        Self {
            base_url: format!("http://{addr}"),
            state,
            task,
        }
    }

    /// Starts a server for a bbgo recording file's contents.
    pub async fn bbgo(json: &str) -> Self {
        Self::start(parse_bbgo(json).expect("valid bbgo recording")).await
    }

    /// `http://127.0.0.1:<port>`, without a trailing slash.
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn requests(&self) -> Vec<ReceivedRequest> {
        self.state.lock().unwrap().received.clone()
    }

    /// Recordings not requested yet.
    pub fn remaining(&self) -> Vec<Recording> {
        self.state.lock().unwrap().queue.iter().cloned().collect()
    }
}

impl Drop for ReplayServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn handle(
    state: Arc<Mutex<State>>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let method = request.method().as_str().to_owned();
    let path = request.uri().path().to_owned();
    let query = request.uri().query().unwrap_or_default().to_owned();
    let headers = request
        .headers()
        .iter()
        .map(|(k, v)| {
            (
                k.as_str().to_owned(),
                v.to_str().unwrap_or_default().to_owned(),
            )
        })
        .collect();
    let body = request
        .into_body()
        .collect()
        .await
        .map(|b| b.to_bytes())
        .unwrap_or_default();
    let body = String::from_utf8_lossy(&body).into_owned();

    let mut state = state.lock().unwrap();
    state.received.push(ReceivedRequest {
        method: method.clone(),
        path: path.clone(),
        query,
        headers,
        body,
    });
    let position = state
        .queue
        .iter()
        .position(|r| r.method == method && r.path == path);
    let response = match position.and_then(|i| state.queue.remove(i)) {
        Some(r) => {
            let mut builder = Response::builder()
                .status(r.status)
                .header("content-type", r.content_type);
            for (name, value) in r.headers {
                builder = builder.header(name, value);
            }
            builder.body(Full::new(Bytes::from(r.body)))
        }
        None => Response::builder()
            .status(StatusCode::NOT_IMPLEMENTED)
            .header("content-type", "text/plain")
            .body(Full::new(Bytes::from(format!(
                "no recording left for {method} {path}"
            )))),
    };
    Ok(response.expect("valid response"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECORDING: &str = r#"[
      {"request": {"method": "GET", "url": "https://api.example.com/api/v3/k?market=btcusdt&nonce=1"},
       "response": {"status_code": 200, "header": {"Content-Type": ["application/json"]}, "body": "[[1,2]]"}},
      {"request": {"method": "POST", "url": "https://api.example.com/api/v3/order"},
       "response": {"status_code": 201, "body": {"id": 7}}}
    ]"#;

    #[tokio::test]
    async fn replays_in_order_and_records_requests() {
        let server = ReplayServer::bbgo(RECORDING).await;
        let http = reqwest::Client::new();
        let base = server.base_url();

        let missing = http.get(format!("{base}/nope")).send().await.unwrap();
        assert_eq!(missing.status(), 501);

        let r = http
            .get(format!("{base}/api/v3/k?market=ethusdt&x=a%26b"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.text().await.unwrap(), "[[1,2]]");
        let r = http
            .post(format!("{base}/api/v3/order"))
            .header("X-Test", "1")
            .body("{\"a\":1}")
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 201);
        assert_eq!(r.text().await.unwrap(), r#"{"id":7}"#);
        assert!(server.remaining().is_empty());

        let sent = server.requests();
        assert_eq!(sent.len(), 3);
        assert_eq!(sent[1].query_param("market").as_deref(), Some("ethusdt"));
        assert_eq!(sent[1].query_param("x").as_deref(), Some("a&b"));
        assert_eq!(sent[2].header("x-test"), Some("1"));
        assert_eq!(sent[2].body, "{\"a\":1}");
    }
}
