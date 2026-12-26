# arrakis

A Rust rewrite of [bbgo](../bbgo) (Go crypto trading framework). Not a line-by-line port:
designs follow Rust ecosystem conventions. Read bbgo for domain knowledge (exchange API
quirks, strategy logic), not for structure.

## Architecture

- **Single-threaded engine.** One event loop owns all state (sessions, balances, open orders,
  positions, indicators, strategies) and handles `Event`s one at a time. No `Arc<Mutex>`;
  strategies get `&mut self`.
- **I/O at the edges.** tokio tasks (websocket streams, REST calls, timers) turn what they
  receive into `arrakis_types::Event` and send it down one channel. The engine never awaits
  exchange calls: it emits `Command`s and gets the answer back as `Event::CommandResult`.
- **Backtest-ready.** The engine reads time from a clock, never `Timestamp::now()`. A backtest
  swaps the I/O layer for a simulated exchange + historical clock; engine and strategy code
  stay the same.
- **Strategies** implement `arrakis_engine::Strategy` (hooks get `&mut self` + `&mut Context`)
  plus `arrakis_strategy::StrategyFactory`, and register at compile time with
  `register_strategy!` (`inventory`); their config is a serde struct with `deny_unknown_fields`.
  No dynamic plugins.
- **Engine vs runtime.** `Engine` is synchronous and deterministic: `handle(Event)` then
  `take_commands()`. Test it directly with `ManualClock` (see `crates/arrakis-engine/tests/`).
  `Runtime` is the tokio wrapper: bootstrap, kline warmup, streams, command execution, shutdown.

## Conventions

- Numbers: `rust_decimal`, wrapped in `Price` / `Quantity` / `Amount` newtypes. Never `f64`
  for money. Indicators may use `f64` internally.
- Times: `Timestamp` (i64 ms, UTC).
- Config: TOML, new format (no bbgo.yaml compatibility).
- Make invalid states unrepresentable: enums with data over bool flags + optional fields
  (see `OrderKind`, `MarketType`).
- Errors: `thiserror` in libraries, `anyhow` only in the binary.

## Crates

| crate | status | purpose |
|---|---|---|
| `arrakis-types` | done | domain types, `Event` / `Command` |
| `arrakis-exchange` | done | adapter traits, implemented à la carte: `Exchange` (venue), `MarketDataApi` (markets, klines), `MarketStreamApi` (`check_subscription`, market stream), `TradingApi` (balances, orders), `UserStreamApi`; blanket `PublicApi` (the first two: market data sources) and `ExchangeApi` (all: trading sessions), so a public-only adapter (Kraken) cannot be given to the engine; `prelude`; `execute`, `EventSink`, `reconnect_loop` / `reconnect_books` (a market connection names its own depth symbols, `depth_symbols`; when it ends they are sent `BookUpdate::Stale` right after `Disconnected`, so a session's other connections keep their books); shared `ws` (WsConnection), `http` (HttpClient; `with_limits`), `rate_limit` (token buckets per exchange, `Limit`s by path prefix with optional weight from the URL, set at about half the documented limits; a 429/418, or a status the adapter names with `pause_on`, pauses every request of the client for `Retry-After` or its cooldown), `auth` (HMAC) for adapters; `diff_book`: order books from a diff stream + REST snapshots by update id (`DepthSync` per symbol, `DiffBooks` per connection says when to fetch), used by Binance and Backpack; `kline`: flat zero-volume candles for intervals without trades (`flat`, `flat_between`, `fill_gaps`, `fill_query_gaps` for REST pages), used by Bitfinex, Kraken and Backpack, only within one connection or one REST answer |
| `arrakis-exchange-binance` | spot, margin, USDT-M futures done | Binance spot, cross and isolated margin (account-wide listen key V2; isolated sessions filter by pair), USDT-M perpetuals (one-way mode; split `/public` `/market` `/private` stream hosts); order book depth (diff stream + REST snapshot: `depth.rs` parses and fetches, `arrakis_exchange::diff_book` syncs; spot chains by first id, futures by `pu`); market connections hand over to a new one after 23h (Binance ends them at 24h): 5 s overlap, the new one's messages held then replayed, repeats dropped (books already have the diffs, trades deduplicated by id; `feed.rs` `MarketFeed`), so no resync; 24h tickers (`@ticker`); exchange positions not reported yet |
| `arrakis-exchange-max` | spot + M wallet done | MAX API v3; order book depth (`book` channel, depth 50; `fi` must be the previous `li` + 1 and the version `v` unchanged, else `Stale` + resubscribe of that market); 24h tickers (`ticker` channel; MAX sends no quote volume or trade count, both 0); private endpoints verified by replay tests only (no MAX key yet) |
| `arrakis-exchange-bybit` | spot done | Bybit API v5 unified account; order books (`orderbook.1000`, `book.rs`: `u` + 1 and `seq` never back, else `Stale` + resubscribe; `update_id` = `seq`) and 24h tickers (`tickers`); deployed in marketdata; linear perpetuals next; private endpoints replay-tested only |
| `arrakis-exchange-kucoin` | spot done | KuCoin classic spot API; order books without a key (`depth.rs`: `/market/level2` changes over the public `level2_100` snapshot by sequence, `diff_book` `with_history` 2000 so a lagging REST snapshot is bridged; kept to the snapshot's price window, refreshed when a side thins under 50) and 24h tickers (`/market/snapshot`, JSON numbers read from text); WS candles only on trades: flat fill; **not deployed: sanctioned (EU), see `docs/sanctioned-exchanges.md`**; fees on fills not yet fetched; private endpoints replay-tested only |
| `arrakis-exchange-okx` | spot + cross margin done | OKX API v5; order books (`books`, 400 levels, `book.rs`: `prevSeqId` = last `seqId`, heartbeats, resets; OKX now sends checksum 0, so only non-zero checksums are verified) and 24h tickers; deployed in marketdata; algo orders and USDT swaps next; private endpoints replay-tested only |
| `arrakis-exchange-bitget` | spot done | Bitget API v2; order books (`books`, 500 levels, `book.rs`: `pseq` = last `seq`; v1 CRC32 checked only when sent, v2 sends none) and 24h tickers; flat candles for markets that skip quiet intervals; deployed in marketdata; market buys need a quote-quantity order kind; private endpoints replay-tested only |
| `arrakis-exchange-backpack` | spot done | Backpack, ED25519 signing; order books (`depth.<symbol>` diffs + `GET /api/v1/depth`, Binance-style ids, `diff_book`) and 24h tickers (`ticker.<symbol>`); a kline interval without trades comes closed with null prices (`Parsed::EmptyKLine`) and is sent flat at the connection's last close (`LastKLines`); stream times are microseconds; numeric client ids mapped by hash; private reads verified live (balances, open orders, cancel rejection, user stream auth); orders not yet placed live |
| `arrakis-exchange-bitfinex` | spot done | Bitfinex API v2 exchange wallet; integer client ids mapped by hash; order books (`book` channel, P0, 250 levels, CRC32 checksum of the top 25 per update, numbers printed as JavaScript does (`js_number`); mismatch -> `Stale` + resubscribe of that channel; top of book and depth share one channel) and 24h tickers (open = last - change, no quote volume); intervals without trades (Bitfinex sends no candle) filled with flat zero-volume candles (`arrakis_exchange::kline`), in the stream and REST; `conf` flags add checksums and message timestamps; deployed in marketdata (USDT and USD majors, USDT/USD); its USD books stay out of the pricing indexes (Bitfinex USD trades ~14 bps below USDC); private reads verified live |
| `arrakis-exchange-coinbase` | spot done | Coinbase Exchange API; klines aggregated from matches; UUID client ids derived from ours; private endpoints replay-tested only |
| `arrakis-exchange-kraken` | spot public market data done | Kraken REST + WebSocket v2: `AssetPairs?assetVersion=1` names (`BTC/USD`, symbol `BTCUSD`), OHLC (latest 720 only; the stream leaves out minutes without trades, sent flat by the adapter, REST has them), trades, 24h tickers (open = last - change), order books subscribed and kept locally to depth 1000 (Kraken's most; 100 spans only ~0.1% of BTC/USD) and verified by CRC32 checksum (`book.rs`; mismatch -> `Stale` + resubscribe); WS decimals read from JSON number text (`model::decimal`). Trading not implemented (`Unsupported`); the binary allows it for `marketdata` only |
| `arrakis-exchange-gate` | spot public market data done | Gate API v4, public traits only (like Kraken): order books from `spot.order_book_update` (100 ms, top-100 window) over REST `limit=100&with_id=true` snapshots by `diff_book` (`expect`: first snapshot 5 s after the ack, the stream is silent on quiet books; `on_full`); REST limit > 100 is a stale cache; tickers (open from change %), book tickers; deployed in marketdata |
| `arrakis-exchange-htx` | spot public market data done | HTX (Huobi) spot, public traits only: gzip WebSocket frames (`WsConnection::recv_frame`, `WsFrame::Binary`), `{"ping"}`/`{"pong"}`; MBP 400-level books on `/feed` by `prevSeqNum` (`diff_book` `PrevId`), full book by `req` ≥ 1 s after needed (it lags); 1d/1w refused (UTC+8 days); REST klines cannot page back (latest 2000); **not deployed: sanctioned (UK, EU), see `docs/sanctioned-exchanges.md`** |
| `arrakis-exchange-cryptocom` | spot public market data done | Crypto.com Exchange API v1, public traits only: heartbeat replies, `book.{inst}.50` (deepest) by `u`/`pu`, book ticker from the local book; ticker `c` is a ratio, `vv` is USD; candlestick `start_ts` alone is ignored (end_ts sent); no USDC/USDT spot pair; deployed in marketdata |
| `arrakis-exchange-whitebit` | spot public market data done | WhiteBIT, public traits only: `wss://wss.whitebit.com/ws` (the api. host closes 2027-03); a subscribe replaces the previous one on its channel, so one connection per kline stream; books 100 levels by `update_id`/`past_update_id` (keepalive snapshots reset; a gap resubscribes the market, and a book without a snapshot is asked again after 10 s, doubling to 60 s, then the connection reopened after 5 tries: WhiteBIT can refuse subscribes with `internal error`); trade replay after subscribe dropped; deployed in marketdata |
| `arrakis-exchange-bullish` | spot public market data done | Bullish, public traits only: JSON-RPC WebSocket (`keepalivePing` every 30 s), one connection per endpoint (orderbook, trades, tick); `l2Orderbook` sends the whole book (≤ 200 levels, AMM levels on every tick) ~20/s with `sequenceNumberRange` chained by + 1, sent on as diffs between books (a Snapshot when the diff outgrows the book; a gap resets from the next whole book); no candle stream: klines built from `anonymousTrades`, REST `/candle` (1m 5m 30m 1h 6h 12h 1d, newest first, empty intervals left out: flat fill; date filters exclusive) paced 500 ms (429s block the IP for minutes); tick is rolling 24h; **not deployed: Bullish refuses Japan, where the production host is (403 from `api.exchange.bullish.com`)** |
| `arrakis-testkit` | done | test-only replay server for bbgo-format HTTP recordings |
| `arrakis-marketdata` | klines + order books done | market data core, sync and I/O-free: `Topic` = venue (exchange, product, network) + channel, with a text form (`binance:spot:kline:BTCUSDT:1m`, `…:trade:BTCUSDT`, `…:ticker:BTCUSDT`, `FromStr`); `KLineSeries` keeps closed klines in order, holds later ones while a gap is backfilled; `OrderBook` is built from adapter-checked `BookUpdate`s (snapshot, delta, stale) and readable only while in sync. The engine owns one `MarketData`; strategies read it via `ctx.klines()` / `ctx.order_book()` |
| `arrakis-marketdata-proto` | done | protobuf schema (`proto/arrakis/marketdata/v1/marketdata.proto`) + tonic stubs, compiled by `build.rs` with protox (no `protoc`); conversions to/from arrakis types (decimals as strings) |
| `arrakis-marketdata-service` | gRPC + WebSocket done | `MarketDataService`: sources (type-erased `PublicApi`) stream into one hub task that owns `MarketData` (same single-writer model as the engine) and fans out per topic over bounded `broadcast` channels. Books go stale only by the adapter's `BookUpdate::Stale` (per connection, `reconnect_books`); one following a session's `Disconnected` counts as a drop in `/stats`, else a gap. Per topic: snapshot, then updates with `seq` + 1; a lagging subscriber is resubscribed (fresh snapshot), never waited for (`subscriptions.rs`, shared by both transports). Kline topics warm up from REST and backfill gaps; a source whose warm-up fails (403 by region, rate limits) does not stop the service: its kline topics start empty, its stream runs, and `warmup.rs` retries its history in the background (30 s doubling to 10 min), put in front with `KLineSeries::prepend`, not published; the forming candle is published too (`closed` false, kept on the channel, not in the series) and ends kline snapshots. Trade topics keep the newest `trade_history` trades for snapshots; ticker topics (`Subscription::Ticker`, rolling 24h, Binance, Kraken, MAX, Backpack, Bitfinex, OKX, Bybit, Bitget, KuCoin, Gate, HTX, Crypto.com, WhiteBIT and Bullish; other adapters refuse it in the default `check_subscription`) keep the last one. Book tickers are not published. One axum server: gRPC (HTTP/2), `/ws` (JSON; protocol in `ws.rs` docs; each update JSON-encoded once, cached on the `Published`), `/healthz`, `/stats` (JSON health counters kept by the hub, `stats.rs`: per source market stream connects/disconnects, per topic updates, last update, book gaps and drops). `client.rs`: a Rust gRPC client (`run_feed`): one `Subscribe` stream turned into `FeedEvent`s in arrakis types, `seq` checked per topic (`SeqCheck`; `book_stale` may start a topic, it is a stale book's snapshot), reconnect with backoff and `Disconnected` on loss; used by the pricing server. Next: strategies subscribing through it (local or remote) |
| `arrakis-pricing` | done | pricing core, sync and I/O-free like the engine (own process by default via the market data client, embeddable in the service or a strategy): config `PricingConfig` (TOML, `plan()` checks it; quotes read off symbol suffixes or given), `PricingEngine` keeps `OrderBook`s from `apply_book` / `apply_trade` and emits `PriceUpdate`s from `take_updates(now)` at most once per `min_interval_ms` each (time passed in; `next_due`). Outputs: per source book a `BookQuote` (bid/ask/mid, average price of taking `depth.notional` USD from each side, value within `depth.band` of the mid, all after the venue's taker fee); per index the median of source mids and an equal- or liquidity-weighted mean without outliers (`max_deviation`; `max_weight` caps one source, the excess shared in proportion, `depth::cap_weights`; `min_sources`; books count while in sync, never dropped for being quiet: stablecoin books sit unchanged for minutes; deployed: liquidity, 40% cap, at least 3 sources), converted to `also` currencies; per contract a mark (median of index + time-averaged basis, contract mid, last trade). `fx.rs`: rates from books (USDTTWD, USDCUSDT) and pegs (USD = USDC), chained. Topic names: `quote:<venue>:<symbol>`, `index:<name>`, `mark:<name>` (`PricingEngine::topics`, `PriceUpdate::topic`) |
| `arrakis-pricing-service` | gRPC + WebSocket done | the pricing server (own process, own port, 127.0.0.1:50061 deployed): `run_feed` from the market data service into one hub task that owns the `PricingEngine` and every topic's latest value, broadcast to subscribers (one `broadcast` of all values; each subscriber keeps its topics and last `seq` sent, `subscriber.rs`, so values queued before a snapshot are dropped; lagging -> fresh snapshots). Own schema `proto/arrakis/pricing/v1/pricing.proto` (built here with protox): `ListTopics`, `Subscribe` (snapshot, then updates `seq` + 1, every value complete); `/ws` JSON (protocol in `ws.rs` docs: snapshot/update frames whose `value` is the `PriceUpdate` serde JSON), `/healthz`, `/stats` (feed connects/disconnects, updates per topic). Next: a web dashboard on `/ws` (needs a public hostname on the tunnel) |
| `arrakis-feature` | first wave done | feature core, sync and I/O-free like pricing (own process via `arrakis-feature-service`; embeddable): `FeatureConfig` (TOML, `examples/features.toml`; `[[features]]` name, kind, venues × symbols or `of = "name[.field]"`, `interval`, `every_ms`, the rest to the kind) `plan()` / `plan_with(has)` (markets the server lacks left out) expands one node per feature and key (`feature:<name>:<key>`; key `binance:spot:BTCUSDT`, `BTCUSDT` across venues, or the read feature's) in dependency order, nodes built and fingerprinted there. `FeatureEngine`: `apply_book` / `apply_trade` / `apply_kline` (closed only; klines and trades sent again after a reconnect dropped) / `disconnected`, `take_updates(now)` computes due nodes in order (on input at most once per `min_interval_ms`, or on an epoch-aligned timer), publishes changed outputs and feeds dependents in the same call; `reconfigure(plan)` keeps unchanged nodes' state, warms new ones from held books, recent klines and read features' last values. Kinds: `Node` (`on_input` keeps state, `compute(ctx, now)` reads books through `Ctx`) built by a `FeatureKind` (`Shape`: market, across venues, of a feature), registered with `register_feature!` (`inventory`); values `Schema` scalar or record of named f64 (NaN sent as null) with `Status` warming / ready / stale. Built in (`kinds/`): spread_bps, microprice, book_depth, trade_flow, realized_vol, ema, atr, venue_premium, cross_spread, zscore. Served by `arrakis-feature-service`. |
| `arrakis-feature-service` | gRPC + WebSocket done | the feature server (own process, 127.0.0.1:50071 deployed as `arrakis-feature.service`, `deploy/features.toml`): one hub task owns the `FeatureEngine`, its `run_feed` from market data and every topic's latest value, broadcast to subscribers (`subscriber.rs`, like pricing). Own schema `proto/arrakis/feature/v1/feature.proto`: `ListTopics` (topic, kind, fields), `Subscribe` (no topics: every topic and later ones; snapshot with fields, then updates `seq` + 1, values doubles, NaN none, `Status`); a reload (plan sent to `serve`, SIGHUP in the binary) publishes new and rebuilt topics as snapshots (`Event::Restart`) and removed ones as `removed`, `seq` never reused (`retired`). `/ws` JSON (protocol in `ws.rs` docs: the recorded line plus `type` and `seq`), `/healthz`, `/stats` (feed, reloads, per topic updates and status). `client.rs`: `run_subscription` → `ClientEvent`s of `FeatureUpdate`s, `seq` checked, reconnects; used by `feature record` (`arrakis-feature-recorder.service`, hourly gzip JSON lines in `/var/lib/arrakis-feature`, 72 h; a snapshot repeating the last written time is skipped). A release of features.toml alone reloads the server (SIGHUP); a new binary restarts both |
| `arrakis-indicator` | started | incremental indicators (SMA, EMA, RMA, ATR, cross detector) |
| `arrakis-engine` | core done | `Engine` (sync core), `Strategy` + `Context`, order tracking, positions, tokio `Runtime` |
| `arrakis-strategy` | started | `inventory` registry (`StrategyFactory` + `register_strategy!`), emacross; supertrend next |
| `arrakis-config` | done | TOML config (`deny_unknown_fields`, validated on load; secrets only via env prefix) |
| `web/` (not a crate) | Markets + Compare + Pricing dashboards done | Pricing (`src/dashboards/pricing/`, `src/lib/pricing/`): pages under `/pricing` over the pricing service's `/ws` (`PRICING_URL`), one `PricingClient` per visit to the section (`app/pricing/layout.tsx`) that holds every index and keeps per-topic history in the browser (`History`: one point a second, an hour), since the service sends only the latest value; Index page done (cards, venue × index deviation matrix, per index charts + sources), Execution done (`execution.ts`: sweep, cost parts, impact curve, depth; `?asset=` `?side=` `?size=` in the URL, `useQueryParam`), Derivatives done (`derivatives.ts`: mark candidates, premium, basis), Spreads done (`spreads.ts`: offers, buy × sell matrix; pair history kept by the page), FX done (`fx.ts`: crosses, implied USD/USDT, par and peg grading; `useRecorder` for page-local history), Health done (`health.ts`: source rows graded, counted-over-time strips; services' `/stats` through `/api/stats/<service>`, `src/lib/stats.ts`). Compare (`src/dashboards/compare/`): one symbol across venues (best bid/ask, last, each venue's 24h ticker), books and trades in columns (reusing the Markets panels), symbols limited to those every selected venue publishes, best bid/ask across venues; a Large trades panel keeps what the Trades panels mark (large, or ICE: a possible iceberg, 3+ identical fills in one ms worth 10k in all; `classifyTrades`) from every venue. Order books mark levels worth 20k, dim those under 30 (dollar quotes) and group levels by a price step per symbol (`groupSide`, `bookGroup.ts`, shared by Compare's columns). Next.js 16 + TypeScript app of dashboards over the service's `/ws`; tabs bar from `src/dashboards/registry.ts` (one route per dashboard). `src/lib/marketdata/`: protocol types, `MarketDataClient` (one shared socket, refcounted `retain`, resubscribe on reconnect or `seq` gap, per-topic `OrderBook` / `KLineSeries` / `TradeTape` / last ticker, listeners batched per frame), React hooks over `useSyncExternalStore` (`useTopic` / `useTopics` / `useAllTopics` re-render at most once per the global refresh interval, `throttle.ts`; the setting, in `settings.ts` and remembered in localStorage, is picked in the top bar: Live / 100 ms (default) / 250 ms / 1 s; `useConnection` is not throttled; also the size unit: base size or price × size amount, toggled from the Size column header of order books and trades, `SizeUnitToggle`). WebSocket URL: `MARKETDATA_URL` read per request in the root layout (one build serves any host). Charts: lightweight-charts. Checks: `npm run typecheck`, `npm test` (vitest), `npm run build`; CI `web.yml`. `npm run perf` (`scripts/perf.mjs`, headless Chromium): long tasks per second, dropped data and screen lag at 1440×900, method and results in `web/README.md` |
| `arrakis` (bin) | done | clap CLI: `run`, `check [--online]`, `strategies`, `pricing run <config>` (subscribes to `--server`, prints `PriceUpdate`s as JSON lines; config `deploy/pricing.toml`) / `pricing serve <config>` (`--listen`, default 127.0.0.1:50061), `feature run <config>` (`FeatureUpdate`s as JSON lines on stdout; SIGHUP reloads) / `feature serve <config>` (`--listen`, default 127.0.0.1:50071; SIGHUP reloads) / `feature record` (`--server` a feature server, `--out-dir` hourly gzip files, `--keep-hours`) / `feature kinds`, `marketdata serve` (config `[marketdata]`, public data, no keys) / `tail` / `topics` / `stats` (reads `/stats`; lists resynced or idle topics, `--all`, `--json`); one `with_exchange!` match builds any adapter; current-thread tokio; logs on stderr |

Post-MVP: backtest, sqlx persistence of trades/orders, strategy state persistence.
Out of scope for now: coin-M futures, notifications, metrics.

## Adding an exchange

First check [`docs/sanctioned-exchanges.md`](docs/sanctioned-exchanges.md) and the official
OFAC / EU / UK lists: a sanctioned exchange is never deployed (no session, feed or pricing source).

One crate per exchange, `crates/arrakis-exchange-<name>`, laid out like `arrakis-exchange-max`:

- `rest.rs`: signing and the exchange's error codes, on `arrakis_exchange::{HttpClient, auth}`;
  `HttpClient::new()?.with_limits(rate_limits())` with the exchange's documented REST limits
  (about half of each, doc numbers in the comment).
  Check `HttpResponse::transport_error()` first (429, 5xx), then parse the exchange's error body.
- `model.rs`: wire structs only. `convert.rs`: pure functions wire <-> arrakis types, unit-tested.
- `stream.rs`: `WsConnection` inside `reconnect_loop`, or `reconnect_books` with that connection's depth symbols if it streams books (the service no longer marks a session's books stale on `Disconnected`); parsing in pure functions
  (`parse_*_message(text) -> Parsed`) so it is tested without a socket.
- Order book depth (`Subscription::Depth`): the adapter owns the exchange's sync protocol
  (sequence ids, checksums, snapshots) as a pure state machine (see Binance `depth.rs`) and
  emits `BookUpdate::{Snapshot, Delta, Stale}`; the engine never sees a gap. Until an adapter
  implements it, the default `MarketStreamApi::check_subscription` refuses depth at startup.
- `lib.rs`: `<Name>Config` (market type, credentials, overridable URLs) and the traits the
  exchange supports: `Exchange` + `MarketDataApi` + `MarketStreamApi` for public market data,
  plus `TradingApi` + `UserStreamApi` to trade (then `ExchangeApi` holds by itself).
  Refuse unsupported market types and order kinds with `ExchangeError::Unsupported`, never
  approximate them.
- `tests/replay.rs`: bbgo's recorded HTTP exchanges (`pkg/exchange/<name>/**/testdata`, copied
  to `tests/testdata/` with a README naming the source) served by `arrakis-testkit`; assert both
  the parsed result and what was sent (signature headers, body).
- `tests/live.rs`: `#[ignore]`d; public endpoints and the market stream always, private ones only
  with `<NAME>_API_KEY`. Never places orders unless an `ARRAKIS_LIVE_*` opt-in says so.
- Register it in the `arrakis` binary (`with_exchange!` if it trades, else only `with_public!`)
  and in the README crate table.

## Commands

```sh
cargo fmt --all
cargo clippy --all-targets
cargo test                      # offline unit tests only
RUSTDOCFLAGS=-D\ warnings cargo doc --workspace --no-deps
cargo deny check                # advisories, licenses, sources (deny.toml)
docker build -t arrakis .        # CLI image (distroless); CI builds amd64+arm64, tags publish to GHCR
# deploy: binaries + systemd, no containers (deploy/README.md): marketdata, pricing, feature + its recorder (same binary), web; .github/workflows/deploy.yml ships main
```

## Integration tests

Live exchange tests live in `crates/*/tests/live.rs`, are `#[ignore]`d, and load credentials
with dotenvy from `$ARRAKIS_ENV_FILE` or `.env.local` at the workspace root (locally a
gitignored symlink to `../bbgo/.env.local`).

```sh
cargo test -p arrakis-exchange-binance --test live -- --ignored --test-threads=1
cargo test -p arrakis --test live -- --ignored   # end to end through Runtime; needs ARRAKIS_LIVE_FILLS=1
```

By default they never place an order on production (reads, `validate_order` via Binance's
test endpoint, canceling an id that is never ours). Real orders need an explicit opt-in,
or `BINANCE_TESTNET=true`: `ARRAKIS_LIVE_ORDERS=1` (post-only order, then cancel) and
`ARRAKIS_LIVE_FILLS=1` (market buy ~1.2× min notional, then sell back). `ARRAKIS_LIVE_SYMBOL`
picks the spot symbol, `ARRAKIS_LIVE_MARGIN_SYMBOL` the cross margin one (margin tests use
`NO_SIDE_EFFECT`, never borrow). Fill tests sell back before asserting, so a failure never
leaves a position. Never print credential values. See also `AGENTS.md`.
