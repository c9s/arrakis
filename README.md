<div align="center">

# arrakis

**A crypto trading framework, reforged in Rust.**

*The spice must flow — and so must the orders.*

[![CI](https://github.com/c9s/arrakis/actions/workflows/ci.yml/badge.svg)](https://github.com/c9s/arrakis/actions/workflows/ci.yml)
[![Rust 2024](https://img.shields.io/badge/Rust-2024_edition-orange?logo=rust)](https://doc.rust-lang.org/edition-guide/rust-2024/index.html)
[![MSRV 1.88](https://img.shields.io/badge/MSRV-1.88-orange?logo=rust)](https://blog.rust-lang.org/)
[![async: tokio](https://img.shields.io/badge/async-tokio-6f42c1?logo=rust)](https://tokio.rs)
[![numbers: rust_decimal](https://img.shields.io/badge/numbers-rust__decimal-2f7d95?logo=rust)](https://crates.io/crates/rust_decimal)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success?logo=rust)](https://github.com/rust-secure-code/safety-dance/)
[![linted: clippy](https://img.shields.io/badge/linted-clippy-yellow?logo=rust)](https://github.com/rust-lang/rust-clippy)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/c9s/arrakis?style=social)](https://github.com/c9s/arrakis/stargazers)

English · [日本語](README.ja.md) · [繁體中文](README.zh_TW.md)

</div>

---

On Arrakis, nothing is wasted: every drop of water is counted, every grain of
spice accounted for. A trading system should be held to the same discipline.
Every order tracked from request to final state. Every fill counted exactly
once. Every price on the tick, every quantity on the step, every decimal exact.

**arrakis** is a rewrite of [bbgo](https://github.com/c9s/bbgo), the Go trading
framework, in Rust. It keeps what years of live trading taught bbgo: exchange
quirks, order lifecycles, the ways a websocket fails at 3 a.m. Its structure
is rebuilt the way Rust prefers: ownership instead of locks, enums instead of
flags, and types that turn mistakes into compile errors.

## Why rewrite it

bbgo's core is callbacks and mutexes, and it has served well. A direct port to
Rust would give you `Arc<Mutex<…>>` on every line. arrakis takes a different
shape:

- **One owner for all state.** A single-threaded engine owns every session,
  balance, order, position and strategy, and handles one event at a time.
  Strategies mutate their state through `&mut self`, so there are no locks and
  no data races to reason about.
- **I/O at the edges.** tokio tasks run the websockets and REST calls, and
  hand the engine plain `Event`s through a channel. The engine never awaits
  the exchange. It emits `Command`s, and the answers come back as events.
- **Deterministic by construction.** The engine reads time from a clock and
  does no I/O, so a backtest can feed it history and get the same decisions it
  would make live.
- **Types that refuse nonsense.** `Price × Quantity = Amount`, and the
  compiler rejects every other combination. A limit order cannot lack a price
  and a market order cannot carry one. Money is never `f64`.

## Architecture

```
  tokio I/O tasks                       single-threaded Engine (owns all state)
 ┌────────────────────┐  Event (mpsc)  ┌───────────────────────────────────────┐
 │ market websocket   │ ─────────────▶ │ sessions: markets, balances, orders   │
 │ user-data websocket│                │ strategies (&mut self, no locks)      │
 │ REST responses     │                │ order tracking, positions, PnL        │
 └────────────────────┘ ◀───────────── └───────────────────────────────────────┘
                          Command (submit / cancel / query)
```

| Crate | What lives there |
|---|---|
| [`arrakis-types`](crates/arrakis-types) | Domain types: markets, orders, trades, klines, balances; the `Event` and `Command` messages |
| [`arrakis-exchange`](crates/arrakis-exchange) | Adapter traits, each optional: market data (REST), market streams, trading, the user stream (`ExchangeApi` = all; `PublicApi` = the public two), command execution, event sinks, reconnect with backoff, order books from diff streams and snapshots (`diff_book`, shared by Binance and Backpack) |
| [`arrakis-exchange-binance`](crates/arrakis-exchange-binance) | Binance spot, cross and isolated margin, USDT-M futures (perpetuals, one-way mode, reduce-only): signed REST, market streams (a new connection takes over before Binance's 24-hour limit, keeping order books in sync), user data streams (WebSocket API for spot, margin listen key V2 for margin, futures listen key on the `/private` host) |
| [`arrakis-exchange-max`](crates/arrakis-exchange-max) | MAX spot and M wallet (margin): API v3 with per-key nonces, public and authenticated WebSocket, order books checked by update id, 24h tickers |
| [`arrakis-exchange-bybit`](crates/arrakis-exchange-bybit) | Bybit spot (API v5, unified account): signed REST, public and private WebSocket; order books (1000 levels, u/seq) and 24h tickers |
| [`arrakis-exchange-kucoin`](crates/arrakis-exchange-kucoin) | KuCoin spot: signed REST (passphrase via `<PREFIX>_API_PASSPHRASE`), token-based public and private WebSocket; order books (level2 changes over public 100-level snapshots) and 24h tickers |
| [`arrakis-exchange-okx`](crates/arrakis-exchange-okx) | OKX spot and cross margin (API v5, demo trading via `testnet = true`); passphrase via `<PREFIX>_API_PASSPHRASE`; order books (400 levels, seqId) and 24h tickers |
| [`arrakis-exchange-bitget`](crates/arrakis-exchange-bitget) | Bitget spot (API v2); market buys refused (Bitget sizes them in quote); order books (500 levels, seq/pseq) and 24h tickers |
| [`arrakis-exchange-backpack`](crates/arrakis-exchange-backpack) | Backpack spot: ED25519-signed REST (`BACKPACK_API_SECRET` is the base64 seed), public and private WebSocket, order books by update id, 24h tickers |
| [`arrakis-exchange-bitfinex`](crates/arrakis-exchange-bitfinex) | Bitfinex spot (API v2, exchange wallet): HMAC-SHA384 REST, public and authenticated WebSocket; order books (250 levels, checksummed) and 24h tickers |
| [`arrakis-exchange-kraken`](crates/arrakis-exchange-kraken) | Kraken spot public market data (REST + WebSocket v2): klines, trades, checksum-verified order books, 24h tickers; no trading yet |
| [`arrakis-exchange-gate`](crates/arrakis-exchange-gate) | Gate spot public market data (API v4): klines, trades, 100-level order books (100 ms diff stream over REST snapshots by update id, `diff_book`), book tickers, 24h tickers; no trading |
| [`arrakis-exchange-htx`](crates/arrakis-exchange-htx) | HTX spot public market data: klines, trades, 400-level MBP order books (seqNum/prevSeqNum, gzip WebSocket), best bid/ask, 24h tickers; no trading |
| [`arrakis-exchange-cryptocom`](crates/arrakis-exchange-cryptocom) | Crypto.com Exchange spot public market data (API v1): klines, trades, 50-level order books (u/pu), 24h tickers; no trading |
| [`arrakis-exchange-whitebit`](crates/arrakis-exchange-whitebit) | WhiteBIT spot public market data: klines, trades, 100-level order books (update_id/past_update_id), book tickers, 24h market stats; no trading |
| [`arrakis-exchange-bullish`](crates/arrakis-exchange-bullish) | Bullish spot public market data: whole 200-level order books checked by sequence range, trades, klines built from trades (REST candles for history), 24h tickers, best bid/ask; no trading |
| [`arrakis-exchange-coinbase`](crates/arrakis-exchange-coinbase) | Coinbase Exchange spot (sandbox via `testnet = true`): signed REST, WebSocket feed; order books (best 1000 levels) and 24h tickers; klines built from trades |
| [`arrakis-testkit`](crates/arrakis-testkit) | Test-only: replays recorded HTTP exchanges (bbgo's testdata format) so adapters are tested end to end offline |
| [`arrakis-marketdata`](crates/arrakis-marketdata) | Market data core: venue-keyed topics, kline series kept in order with gap backfill, order books (Binance depth today); shared by the engine and the market data service |
| [`arrakis-marketdata-proto`](crates/arrakis-marketdata-proto) | The market data service's protobuf schema and gRPC stubs (compiled with protox: no `protoc` needed) |
| [`arrakis-marketdata-service`](crates/arrakis-marketdata-service) | Market data as a service: exchange streams in, gRPC and WebSocket pub/sub out on one port (snapshot then sequenced updates; slow subscribers are resynced, never waited for) |
| [`arrakis-indicator`](crates/arrakis-indicator) | Incremental indicators: SMA, EMA, RMA, ATR, crossover detection |
| [`arrakis-engine`](crates/arrakis-engine) | The engine, the `Strategy` trait, order tracking, positions, and the tokio `Runtime` |
| [`arrakis-config`](crates/arrakis-config) | The TOML config: sessions, strategy instances, runtime settings; validated on load |
| [`arrakis-strategy`](crates/arrakis-strategy) | The compile-time strategy registry and the built-in strategies (`emacross`) |
| [`arrakis-pricing`](crates/arrakis-pricing) | Pricing from order books, free of I/O: cross-venue median and index prices, mark prices, TWD conversion, the price of taking a notional (10,000 USD) from each side, liquidity within 1% of the mid, taker-fee-adjusted quotes |
| [`arrakis-pricing-service`](crates/arrakis-pricing-service) | Pricing as a service, in its own process: market data in, prices out per topic over gRPC (`arrakis.pricing.v1`) and WebSocket (snapshot then sequenced updates) |
| [`arrakis-feature`](crates/arrakis-feature) | Feature engine, free of I/O: a graph of incremental features over books, trades and klines, one symbol across venues, and features of features (31 kinds: book shape, depth, price impact, order flow imbalance, microprice; trade flow, VPIN, Kyle's lambda; RSI, MACD, Bollinger, stochastic, returns, range and realized volatility, VWAP; venue premium, cross-venue spread, lead/lag; rolling statistics, EWM, change, thresholds; formulas and correlations over several features, joined by symbol or venue, e.g. perpetual basis); values are numbers or records with a status; reconfigured without stopping (`arrakis feature run`, SIGHUP) |
| [`arrakis-feature-service`](crates/arrakis-feature-service) | Features as a service, in its own process: market data in, features out per topic over gRPC (`arrakis.feature.v1`) and WebSocket (snapshot, then numbered updates; topics follow a reload); recorded by a client (`arrakis feature record`) |
| [`arrakis`](crates/arrakis) | The command line, as a library and a binary, with the registry of exchanges (`register_exchange!`): `run`, `check`, `exchanges`, `strategies`, `marketdata serve`/`tail`/`topics`/`stats`, `pricing run`/`serve` |

## Writing a strategy

A strategy is a struct that implements `Strategy`. It declares the data it
needs, then reacts to it. The engine replays history to warm up its
indicators, then goes live with the same code:

```rust
use arrakis_engine::{Context, HookResult, Strategy};
use arrakis_indicator::{Cross, CrossDetector, Ema, Indicator, to_f64};
use arrakis_types::{Interval, KLine, Quantity, Side, SubmitOrder, Subscription, Symbol};

/// Buys when the fast EMA crosses above the slow one, sells when it crosses below.
pub struct EmaCross {
    symbol: Symbol,
    quantity: Quantity,
    fast: Ema,
    slow: Ema,
    cross: CrossDetector,
}

impl Strategy for EmaCross {
    fn id(&self) -> &str {
        "emacross"
    }

    fn subscriptions(&self) -> Vec<Subscription> {
        vec![Subscription::KLine { symbol: self.symbol.clone(), interval: Interval::M15 }]
    }

    fn kline_warmup(&self) -> usize {
        100 // replayed before going live, so the EMAs are ready on the first live candle
    }

    fn on_kline_closed(&mut self, ctx: &mut Context<'_>, kline: &KLine) -> HookResult {
        let close = to_f64(kline.close);
        let (Some(fast), Some(slow)) = (self.fast.update(close), self.slow.update(close)) else {
            return Ok(());
        };
        let side = match self.cross.update(fast, slow) {
            Some(Cross::Over) => Side::Buy,
            Some(Cross::Under) => Side::Sell,
            None => return Ok(()),
        };
        if ctx.is_live() {
            // Rounded to the market's tick/step and checked against its rules before it is sent.
            ctx.submit_order(SubmitOrder::market(self.symbol.clone(), side, self.quantity))?;
        }
        Ok(())
    }
}
```

The engine does the bookkeeping. It assigns client order ids, deduplicates
fills, and keeps the position with its average cost and realized PnL. It sends
a cancel that was asked for before the exchange acknowledged the order, and it
resyncs the account when the user stream reconnects. Strategies read gap-free
kline history with `ctx.klines()` and in-sync order books with
`ctx.order_book()`. Other hooks: `on_order_update`, `on_trade`,
`on_order_rejected`, `on_book_ticker`, `on_market_trade`, `on_ticker`, `on_order_book`,
`on_start` and `on_shutdown`.

To make a strategy available to the config file, give it a serde config type
and register it. Registration happens at compile time with
[`inventory`](https://crates.io/crates/inventory): no global mutable state and
no dynamic loading, and a strategy in your own crate registers the same way:

```rust
impl StrategyFactory for EmaCross {
    const NAME: &'static str = "emacross";
    const DESCRIPTION: &'static str = "EMA crossover";
    type Config = EmaCrossConfig; // #[derive(Deserialize)], unknown keys rejected

    fn from_config(id: String, config: EmaCrossConfig) -> Result<Self, BoxError> {
        // reject settings that parse but make no sense, e.g. fast >= slow
    }
}

arrakis_strategy::register_strategy!(EmaCross);
```

Exchanges and feature kinds register the same way.
[`examples/external`](examples/external) is an `arrakis` binary with an
exchange, a feature and a strategy from outside this repository, for example
from a private one.

## Getting started

```sh
git clone https://github.com/c9s/arrakis && cd arrakis
cargo test            # offline: unit tests and a full runtime run against an in-memory exchange
```

### Running a strategy

Describe sessions and strategies in TOML. API keys never go in the file: a
session names the environment variable prefix to read them from, and
`arrakis` loads `.env.local` or `.env` from the working directory.

```toml
[sessions.binance]
exchange = "binance"
market = "spot"              # or "cross_margin", "usdt_futures", or "isolated_margin" with isolated_symbol = "BTCUSDC"
credentials = "BINANCE"      # BINANCE_API_KEY / BINANCE_API_SECRET

[[strategies]]
id = "btc-emacross"
strategy = "emacross"
session = "binance"
symbol = "BTCUSDC"
interval = "15m"
fast = 9
slow = 21
size = { quote = "10" }      # 10 USDC per entry, or { base = "0.0001" }
```

```sh
cargo run --release -- strategies                                   # what this build can run
cargo run --release -- check -c examples/emacross.toml --online     # validate; read-only connection test
cargo run --release -- run   -c examples/emacross.toml              # trade; Ctrl-C shuts down gracefully
```

A typo in a key, a missing session or `fast >= slow` stops `arrakis` at
startup with a message that says which. The first Ctrl-C (or SIGTERM) lets
in-flight orders and cancels finish; a second one exits at once.

### Running in Docker

The [`Dockerfile`](Dockerfile) builds a small image (distroless, about 45 MB,
runs as a non-root user) whose entrypoint is `arrakis` and default command
`run`. Mount the config at `/etc/arrakis/arrakis.toml` and pass credentials
as environment variables; nothing secret goes into the image.

```sh
docker build -t arrakis .
docker run --rm arrakis strategies
docker run --rm -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
  --env-file .env.local arrakis check --online
docker run -d --name arrakis --restart unless-stopped \
  -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
  --env-file .env.local arrakis                   # arrakis run
docker stop -t 30 arrakis                         # SIGTERM: graceful shutdown
```

`--env-file` takes `KEY=value` lines literally: no quotes, no `export`. Give
`docker stop` at least `runtime.shutdown_timeout_secs` so open orders are
canceled before the container is killed. Tagged releases publish
`linux/amd64` and `linux/arm64` images to `ghcr.io/c9s/arrakis` and
[`yoanlin/arrakis`](https://hub.docker.com/r/yoanlin/arrakis) on Docker Hub.

### Serving market data

`arrakis marketdata serve` publishes klines, order books, public trades and
rolling 24h tickers over gRPC and WebSocket from
the `[marketdata]` section of the config. It reads public data only, so it
needs no API keys. One process can serve one exchange or several: every
topic carries its venue, e.g. `binance:spot:kline:BTCUSDT:1m` or
`binance-testnet:usdt_futures:depth:BTCUSDT`. 24h tickers come from Binance,
Kraken, MAX, Backpack, Bitfinex, OKX, Bybit, Bitget, KuCoin, Gate, HTX, Crypto.com, WhiteBIT and Bullish so far; other exchanges refuse them at startup.

```toml
[sessions.binance]
exchange = "binance"
market = "spot"

[marketdata]
listen = "0.0.0.0:50051"

[marketdata.feeds.binance]
klines = [{ symbol = "BTCUSDT", interval = "1m" }]
depth = ["BTCUSDT"]
trades = ["BTCUSDT"]
tickers = ["BTCUSDT"]
```

```sh
arrakis marketdata serve -c examples/marketdata.toml
arrakis marketdata topics
arrakis marketdata tail --history 5 binance:spot:kline:BTCUSDT:1m binance:spot:depth:BTCUSDT
```

For each subscribed topic a client first gets a snapshot (the newest closed
klines and the candle still forming, the whole book, the newest trades, or
the last ticker), then updates whose
`seq` goes up by one; a kline topic sends the forming candle as it changes
(`closed` false), then closed. A
client that reads too slowly does not hold anyone back: it gets a fresh
snapshot in place of the updates it missed. Kline gaps after a reconnect are
backfilled from REST before newer klines go out. The schema is
[`marketdata.proto`](crates/arrakis-marketdata-proto/proto/arrakis/marketdata/v1/marketdata.proto);
the server supports gRPC reflection, so `grpcurl` and `grpcui` work without it.

The same port serves WebSocket at `/ws` (JSON, for browsers and scripts),
`/healthz`, and `/stats`: health counters since start (stream reconnects,
order book resyncs, last update per topic), which `arrakis marketdata stats`
prints. One connection can subscribe and unsubscribe any number of
topics; updates follow the same rules as over gRPC:

```json
→ {"op": "subscribe", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"]}
← {"type": "subscribed", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"]}
← {"type": "book_snapshot", "topic": "binance:spot:depth:BTCUSDT", "seq": 41, "bids": [["45709.75", "0.95"], ...], "asks": [...], "update_id": 105649994058, "event_time": 1766131200000}
← {"type": "book_delta", "topic": "binance:spot:depth:BTCUSDT", "seq": 42, "bids": [["45709.75", "0"]], "asks": [], ...}
```

Other requests: `unsubscribe`, `topics`, `klines` (`topic`, `limit`),
`book` (`topic`, `depth`), `ping`. The full protocol is in the
[`ws` module docs](crates/arrakis-marketdata-service/src/ws.rs).

### Several servers behind one address

`arrakis gateway serve examples/gateway.toml` subscribes to every topic of
several market data servers and serves them all with the same protocol, gRPC
and `/ws`, so clients only change their URL. It keeps the books and history
itself: an upstream that restarts shows as a stale book and a new snapshot,
not as a lost connection, and the other upstreams' topics go on. A topic that
several servers publish comes from the first in the config. To split one
config over servers, give each its part: `arrakis marketdata serve --feeds
binance,max`.

### Dashboards

[`web/`](web) is a Next.js app of dashboards over that WebSocket, switched
from a tab bar at the top. The first, Markets, shows every published topic:
watchlist with 24h change, candlestick chart, order book and depth, a trade
tape with taker buy/sell flow, spot/perp basis, 24h statistics, and the
health of each stream (seq, rate, resyncs). Compare puts one symbol's order
books and trades on several exchanges side by side (only symbols every chosen
exchange publishes), with the best bid and ask across them. It needs Node 20.9+:

```sh
arrakis marketdata serve -c examples/marketdata.toml   # in one terminal
cd web && npm ci && npm run dev                          # http://localhost:3000
```

It connects to port 50051 on the host that served the page; set
`MARKETDATA_URL` (e.g. `wss://md.example.com/ws`) in the web server's
environment to point it elsewhere (read per request, so one build serves any
host).

To run both on a server as plain binaries under systemd, without containers,
see [deploy/README.md](deploy/README.md).

### Testing against a real exchange

The live tests are `#[ignore]`d, so `cargo test` never touches the network.
They read credentials with [dotenvy](https://crates.io/crates/dotenvy) from
`.env.local` at the workspace root, or from the file named by
`ARRAKIS_ENV_FILE`:

```sh
BINANCE_API_KEY=...
BINANCE_API_SECRET=...
# BINANCE_TESTNET=true   # use testnet.binance.vision
```

```sh
cargo test -p arrakis-exchange-binance --test live -- --ignored --test-threads=1
```

The defaults are safe. On production, the tests only read, ask Binance's test
endpoint to validate orders, and cancel an order id that is never yours.
Placing real orders takes an explicit opt-in:

| Variable | Effect |
|---|---|
| `ARRAKIS_LIVE_ORDERS=1` | Places a post-only order far from the market, watches it on the user stream, cancels it |
| `ARRAKIS_LIVE_FILLS=1` | Market-buys about 1.2× the minimum notional and sells it back (costs fees and spread) |
| `ARRAKIS_LIVE_SYMBOL` | Spot symbol for those tests (default `BTCUSDT`) |
| `ARRAKIS_LIVE_MARGIN_SYMBOL` | Cross margin symbol (default `BTCUSDC`); margin tests never borrow |

`cargo test -p arrakis --test live -- --ignored` goes end to end: a strategy
trades through the engine, runtime and Binance with `ARRAKIS_LIVE_FILLS=1`,
and its shutdown hook sells whatever it still holds if a step fails.

## Roadmap

- [x] Core types, exchange abstraction, Binance spot (REST + streams)
- [x] Binance cross margin
- [x] Engine, strategy API, order tracking, positions, tokio runtime
- [x] Incremental indicators
- [x] TOML config, strategy registry, `arrakis` CLI
- [x] First strategy: emacross
- [ ] More strategies: supertrend, grid
- [x] MAX spot and margin
- [x] Binance isolated margin
- [x] Binance USDT-M futures
- [x] Bybit spot
- [x] KuCoin spot
- [x] OKX spot and cross margin, Bitget spot
- [x] Backpack spot
- [x] Bitfinex spot
- [x] Public market data from OKX, Bybit, Bitget, KuCoin, Gate, HTX, Crypto.com and WhiteBIT (order books, trades, klines, 24h tickers); HTX and KuCoin are not deployed, being sanctioned ([`docs/sanctioned-exchanges.md`](docs/sanctioned-exchanges.md))
- [x] Coinbase spot
- [x] Kraken spot public market data (trading next)
- [x] Market data core: kline series with gap backfill, order books (Binance)
- [x] Market data service over gRPC: klines and order books, snapshot + sequenced updates
- [x] Market data service over WebSocket (JSON, same port)
- [x] Web dashboards (Next.js): live markets, order books, stream health
- [x] Market data service: public trades and 24h tickers (Binance, Kraken, MAX, Backpack, Bitfinex, OKX, Bybit, Bitget, KuCoin, Gate, HTX, Crypto.com, WhiteBIT and Bullish tickers)
- [ ] Market data service: strategies subscribing through it, pricing and feature engines on top
- [ ] Backtesting on the same engine
- [ ] Persistence: trade history via sqlx, strategy state across restarts

## Contributing

Issues and pull requests are welcome. Before you open one, run:

```sh
cargo fmt --all && cargo clippy --all-targets && cargo test
```

If you work on arrakis with an AI coding agent, point it at
[`AGENTS.md`](AGENTS.md). It holds the conventions and safety rules for this
repository.

If arrakis is useful to you, or you just like where it is heading, a ⭐ on
GitHub helps more people find it.

## License

[AGPL-3.0](LICENSE), the same license as bbgo.
