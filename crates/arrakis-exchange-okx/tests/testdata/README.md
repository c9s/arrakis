# OKX test data

Copied from bbgo (`github.com/c9s/bbgo`, `pkg/exchange/okex/parse_test.go`):

- `ws_orders_market_buy.jsonl`: three `orders` channel pushes of one quote-sized
  spot market buy (placed, partially filled with a fill, filled), from the comment
  above `TestOrderTradeEvent`.
- `ws_account.json`: an `account` channel push, the input of
  `Test_parseWebSocketEvent_accountEvent`.

bbgo's `pkg/exchange/okex/okexapi/testdata` only holds fills-history responses
(`get_transaction_history_request.json`, `get_three_days_transaction_history_request.json`),
an endpoint `ExchangeApi` does not use, so they are not copied. The REST responses in
`tests/replay.rs` are built inline from the OKX v5 API documentation and bbgo's okex
test fixtures.
