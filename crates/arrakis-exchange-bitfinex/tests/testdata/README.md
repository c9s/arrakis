Recorded Bitfinex API exchanges, copied from bbgo (AGPL-3.0, same license):
`pkg/exchange/bitfinex/testdata/TestExchange_submitOrderAndCancel.json`,
`pkg/exchange/bitfinex/bfxapi/testdata/TestClient.json` and
`TestClient_orderApis.json`. They were recorded against Bitfinex production
with bbgo's HTTP recorder, which strips credentials and signatures.
`tests/replay.rs` serves them with `arrakis-testkit`.

The WebSocket samples in `src/stream.rs` tests come from bbgo's
`pkg/exchange/bitfinex/bfxapi/websocket_test.go`.
