KuCoin WebSocket messages copied from bbgo (AGPL-3.0, same license):
`pkg/exchange/kucoin/testdata`. They are real private-channel pushes
(`/account/balance` and `/spotMarket/tradeOrders`) recorded by bbgo for two
round trips: a BTC-USDT taker buy (`btc-*`) and a CRO-USDT maker buy then
sell (`cro-*`), plus the `welcome` and `ack` control messages.
`src/stream.rs` parses them in its unit tests.
