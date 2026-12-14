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
| `arrakis-exchange` | done | `ExchangeApi` trait, `execute`, `EventSink`, `reconnect_loop` |
| `arrakis-exchange-binance` | spot + cross margin done | Binance spot, cross margin (listen key V2 user stream); isolated margin and USDT-M futures next |
| `arrakis-exchange-max` | planned | MAX |
| `arrakis-indicator` | started | incremental indicators (SMA, EMA, RMA, ATR, cross detector) |
| `arrakis-engine` | core done | `Engine` (sync core), `Strategy` + `Context`, order tracking, positions, tokio `Runtime` |
| `arrakis-strategy` | started | `inventory` registry (`StrategyFactory` + `register_strategy!`), emacross; supertrend next |
| `arrakis-config` | done | TOML config (`deny_unknown_fields`, validated on load; secrets only via env prefix) |
| `arrakis` (bin) | done | clap CLI: `run`, `check [--online]`, `strategies`; current-thread tokio |

Post-MVP: backtest, sqlx persistence of trades/orders, strategy state persistence.
Out of scope for now: coin-M futures, notifications, metrics, gRPC/web UI.

## Commands

```sh
cargo fmt --all
cargo clippy --all-targets
cargo test                      # offline unit tests only
RUSTDOCFLAGS=-D\ warnings cargo doc --workspace --no-deps
cargo deny check                # advisories, licenses, sources (deny.toml)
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
