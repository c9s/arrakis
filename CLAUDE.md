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
- **Strategies** implement a trait and register at compile time (`inventory`); their config is
  a serde struct. No dynamic plugins.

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
| `arrakis-exchange-binance` | spot done | Binance spot → margin → USDT-M futures |
| `arrakis-exchange-max` | planned | MAX |
| `arrakis-indicator` | planned | incremental indicators |
| `arrakis-engine` | planned | event loop, session state, order executor, strategy registry |
| `arrakis-strategy` | planned | built-in strategies (first: emacross, then supertrend) |
| `arrakis-config` | planned | TOML config |
| `arrakis` (bin) | planned | CLI |

Post-MVP: backtest, sqlx persistence of trades/orders, strategy state persistence.
Out of scope for now: coin-M futures, notifications, metrics, gRPC/web UI.

## Commands

```sh
cargo fmt --all
cargo clippy --all-targets
cargo test                      # offline unit tests only
```

## Integration tests

Live exchange tests live in `crates/*/tests/live.rs`, are `#[ignore]`d, and load credentials
with dotenvy from `$ARRAKIS_ENV_FILE` or `.env.local` at the workspace root (locally a
gitignored symlink to `../bbgo/.env.local`).

```sh
cargo test -p arrakis-exchange-binance --test live -- --ignored --test-threads=1
```

Against production they must stay read-only. Tests that place orders run only with
`BINANCE_TESTNET=true` (and testnet keys). Never print credential values.
