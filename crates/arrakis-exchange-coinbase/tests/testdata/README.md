# Coinbase test data

Recorded Coinbase Exchange API traffic, copied unchanged from bbgo
(`pkg/exchange/coinbase/testdata`, https://github.com/c9s/bbgo, AGPL-3.0):

- `TestExchange_*.json`: HTTP request/response recordings, served by
  `arrakis-testkit` in `tests/replay.rs`.
- `TestStream*.json`, `TestStreamBasic/*.json`: WebSocket feed frames, one
  JSON value per frame, used by the stream parsing tests in `src/`.

bbgo replaced account, profile, user and some order ids with placeholders
such as `<ORDER_ID>`.
