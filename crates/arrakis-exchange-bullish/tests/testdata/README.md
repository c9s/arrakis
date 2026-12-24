# Bullish test data

Captured from Bullish production on 2026-12-24 (public endpoints, no key):

- `markets.json`: `GET https://api.exchange.bullish.com/trading-api/v1/markets`,
  cut to a few markets (spot, a disabled spot market, a perpetual, a dated
  future, an option) and two fee tiers each.
- `l2_btcusd.jsonl`: `wss://api.exchange.bullish.com/trading-api/v1/market-data/orderbook`,
  subscribed to `l2Orderbook` and `l1Orderbook` for BTCUSD: the acknowledgement and
  the first messages in order (three consecutive L2 books).
- `trades.jsonl`: `.../market-data/trades`, `anonymousTrades` for BTCUSD and XRPUSD
  (the BTCUSD snapshot cut to three trades).
- `tick.jsonl`: `.../market-data/tick`, `tick` for BTCUSD and XRPUSD (`ammData` cut
  to two tiers).
