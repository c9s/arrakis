//! The binary as a user runs it: what is registered here works through
//! every command, next to what arrakis brings.

use std::io::{BufRead, BufReader, Read};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(20);

fn arrakis(args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_arrakis-external"));
    command
        .args(args)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .env_remove("ARRAKIS_CONFIG")
        .env_remove("ARRAKIS_ENV_FILE")
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env("DEMO_API_KEY", "test")
        .env("DEMO_API_SECRET", "test");
    command
}

fn run(command: &mut Command) -> (bool, String) {
    let Output {
        status,
        stdout,
        stderr,
    } = command.output().unwrap();
    let text = String::from_utf8_lossy(&stdout).into_owned() + &String::from_utf8_lossy(&stderr);
    (status.success(), text)
}

/// A command that runs until this is dropped.
struct Running {
    child: Child,
    lines: mpsc::Receiver<String>,
}

impl Running {
    /// `stdout`: read what it prints, else what it logs.
    fn start(command: &mut Command, stdout: bool) -> Self {
        let (out, err) = if stdout {
            (Stdio::piped(), Stdio::null())
        } else {
            (Stdio::null(), Stdio::piped())
        };
        let mut child = command.stdout(out).stderr(err).spawn().unwrap();
        let read: Box<dyn Read + Send> = if stdout {
            Box::new(child.stdout.take().unwrap())
        } else {
            Box::new(child.stderr.take().unwrap())
        };
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(read).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    return;
                }
            }
        });
        Self { child, lines }
    }

    fn line_with(&self, what: &str) -> String {
        let mut seen = Vec::new();
        while let Ok(line) = self.lines.recv_timeout(WAIT) {
            if line.contains(what) {
                return line;
            }
            seen.push(line);
        }
        panic!("no line with {what:?} in: {seen:#?}");
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn registrations_are_listed_next_to_the_built_in_ones() {
    let (ok, exchanges) = run(&mut arrakis(&["exchanges"]));
    assert!(ok, "{exchanges}");
    let demo = exchanges.lines().find(|l| l.starts_with("demo ")).unwrap();
    assert!(demo.contains("trading") && demo.contains("needs API keys"));
    assert!(exchanges.contains("binance"));

    let (_, kinds) = run(&mut arrakis(&["feature", "kinds"]));
    assert!(kinds.contains("depth_ratio") && kinds.contains("microprice"));
    let (_, strategies) = run(&mut arrakis(&["strategies"]));
    assert!(strategies.contains("buy_once") && strategies.contains("emacross"));
}

#[test]
fn the_config_is_checked_online() {
    let (ok, text) = run(&mut arrakis(&["check", "--online"]));
    assert!(ok, "{text}");
    assert!(text.contains("demo:spot:depth:BTCUSDT"), "{text}");
    assert!(text.contains("all checks passed"), "{text}");
}

#[test]
fn mistakes_are_refused() {
    let config = |name: &str, from: &str, to: &str| {
        let text = std::fs::read_to_string("arrakis.toml").unwrap();
        assert!(text.contains(from));
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
        std::fs::write(&path, text.replace(from, to)).unwrap();
        path
    };
    let refused = |path: PathBuf| {
        let (ok, text) = run(&mut arrakis(&["check", "-c", path.to_str().unwrap()]));
        assert!(!ok, "{text}");
        text
    };
    let text = refused(config(
        "name.toml",
        "exchange = \"demo\"",
        "exchange = \"dmeo\"",
    ));
    assert!(text.contains("no exchange \"dmeo\""), "{text}");
    let text = refused(config("option.toml", "base_price", "bsae_price"));
    assert!(text.contains("[sessions.demo.options]") && text.contains("bsae_price"));

    // Its market data needs keys, and says so.
    let (ok, text) = run(
        arrakis(&["marketdata", "serve", "--listen", "127.0.0.1:0"]).env_remove("DEMO_API_KEY")
    );
    assert!(!ok && text.contains("set DEMO_API_KEY"), "{text}");
}

#[test]
fn market_data_is_served_and_features_computed_from_it() {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let listen = format!("127.0.0.1:{port}");
    let url = format!("http://{listen}");
    let server = Running::start(
        &mut arrakis(&["marketdata", "serve", "--listen", &listen]),
        false,
    );
    server.line_with("market data ready");

    // A topic of an exchange arrakis does not know, over the unchanged protocol.
    let tail = Running::start(
        &mut arrakis(&[
            "marketdata",
            "tail",
            "--server",
            &url,
            "demo:spot:kline:BTCUSDT:1m",
            "demo:spot:depth:BTCUSDT",
        ]),
        true,
    );
    tail.line_with("demo:spot:depth:BTCUSDT");

    let features = Running::start(
        &mut arrakis(&["feature", "run", "--server", &url, "features.toml"]),
        true,
    );
    loop {
        let line = features.line_with("feature:ratio:demo:spot:BTCUSDT");
        let update: serde_json::Value = serde_json::from_str(&line).unwrap();
        if update["status"] == "ready" {
            // Both sides of the demo book hold the same quantities.
            assert_eq!(update["value"], 1.0, "{line}");
            break;
        }
    }
    features.line_with("feature:spread:demo:spot:BTCUSDT");
}

#[test]
fn a_strategy_trades_on_it() {
    let engine = Running::start(&mut arrakis(&["run"]), false);
    let line = engine.line_with("bought");
    assert!(line.contains("position=0.01"), "{line}");
}
