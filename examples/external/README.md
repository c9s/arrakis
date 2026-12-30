# An arrakis of your own

Exchanges, feature kinds and strategies can live outside this repository, for
example in a private one. arrakis is a library; your binary links it with your
crates and has every `arrakis` command, plus your parts. No fork, no plugins
loaded at run time.

This directory is a complete example, built as a separate workspace (CI builds
and tests it against every change):

| file | adds |
|---|---|
| `src/exchange.rs` | the exchange `demo` (simulated): market data and trading, options of its own, API keys for market data |
| `src/feature.rs` | the feature kind `depth_ratio` |
| `src/strategy.rs` | the strategy `buy_once` |
| `src/main.rs` | `arrakis::main()` |

```sh
cp ../../Cargo.lock .          # the versions arrakis is tested with
cargo test
export DEMO_API_KEY=x DEMO_API_SECRET=x
cargo run -- exchanges         # demo, next to binance and the others
cargo run -- check --online
cargo run -- marketdata serve  # then, in another terminal:
cargo run -- feature run features.toml
cargo run -- run               # buy_once buys on the simulated exchange
```

## In your own repository

- Depend on arrakis by commit, the same `rev` for every arrakis crate, and
  upgrade by changing it. Commit your `Cargo.lock`.

  ```toml
  arrakis = { git = "https://github.com/c9s/arrakis", rev = "<commit>" }
  ```

- **An exchange**: implement the traits of `arrakis-exchange` (`CLAUDE.md`,
  "Adding an exchange", says how an adapter is laid out), then an
  `ExchangeFactory` and `arrakis::register_exchange!(Factory)`, or
  `(Factory, trading)` when it implements the trading traits too. Its id is
  `ExchangeId::custom("name")`: 1 to 16 of `a-z` and `0-9`, a letter first.
  Topics, pricing and features then use it like any other: `name:spot:depth:BTCUSDT`.
- **A feature kind** or **a strategy**: `arrakis_feature::register_feature!`,
  `arrakis_strategy::register_strategy!`.
- A crate that only registers things must still be linked: `use my_exchange as _;`
  in `main.rs`. `exchanges`, `feature kinds` and `strategies` list what the
  binary has.
- Settings go in `[sessions.<name>.options]`; API keys only in the environment
  (`<PREFIX>_API_KEY`, `<PREFIX>_API_SECRET`). A feed does not read them unless
  the factory says `FEED_NEEDS_KEYS`.

## Deploying it

The servers have no authentication: whoever reaches the port reads everything.
Run private data on servers of its own, on a private network, apart from any
that are published.

The Helm chart (`deploy/helm/arrakis`) runs your binary's image too; API keys for
market data come from a Secret named in `marketdata.envFromSecrets`.

A feature reads other features only within one feature server, so put the
public features yours build on in the same config. `arrakis gateway serve`
joins a private market data server with public ones; it passes on exchanges it
has no adapter for.

arrakis is AGPL-3.0, and so is a binary linked with it: check what that asks of
you before you give the binary, or access to it, to others.
