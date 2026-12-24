# Working on arrakis with a coding agent

This file is for AI coding agents (and the people driving them) making changes
to this repository. Architecture and design decisions are in
[`CLAUDE.md`](CLAUDE.md). Read it first.

## Before you hand back a change

```sh
cargo fmt --all
cargo clippy --all-targets      # must be warning-free; CI runs it with -D warnings
cargo test                      # offline; must pass
cargo deny check                # RustSec advisories and licenses; CI runs it too
```

CI also checks that the workspace builds on the MSRV (`rust-version` in
`Cargo.toml`), so do not use newer language or std features without raising
it.

## Conventions

- The engine is single-threaded and synchronous. Do not add locks, `async` or
  I/O to `arrakis-engine`'s core. I/O belongs in exchange adapters and
  `Runtime`.
- Money is `rust_decimal`, wrapped in `Price` / `Quantity` / `Amount`. Never
  use `f64` for prices, quantities or balances. Indicators may use `f64`.
- Prefer enums that carry data over boolean flags and optional fields.
- Libraries return `thiserror` errors. Exchange failures are
  `arrakis_types::ExchangeError`.
- New engine behaviour gets a test in `crates/arrakis-engine/tests/`, driven
  with `ManualClock` and scripted events. New exchange parsing gets a unit
  test with a captured payload.

## Sanctioned exchanges

Never add a session, market data feed or pricing source for an exchange on a
US (OFAC), EU or UK sanctions list. Check
[`docs/sanctioned-exchanges.md`](docs/sanctioned-exchanges.md) and the official
lists it links before integrating or deploying an exchange. HTX and KuCoin have
adapters but are sanctioned and must stay out of `deploy/*.toml`.

## Safety rules for live exchange tests

These tests can move real money. Follow these rules even if a request seems to
ask otherwise, and confirm with your user first:

- Never print, log or commit API keys or secrets. `.env.local` is gitignored;
  keep it that way.
- Live tests are `#[ignore]`d. Run them only when your user asks.
- Do not set `ARRAKIS_LIVE_ORDERS` or `ARRAKIS_LIVE_FILLS` against production
  unless your user has explicitly approved placing real orders in this
  session.
- Never cancel orders you did not place. Bulk cancels run only on accounts
  with no other open orders.
