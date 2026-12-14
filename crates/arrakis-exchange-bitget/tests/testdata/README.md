Bitget API v2 response bodies, copied from bbgo (AGPL-3.0, same license):
`pkg/exchange/bitget/bitgetapi/v2/testdata`. They are bodies only (the
`{code, msg, requestTime, data}` envelope), not full request recordings;
`tests/replay.rs` serves each one with `arrakis_testkit::Recording::json`
at the method and path the adapter calls, and checks what was sent.

The batch-cancel and error responses that bbgo has no fixture for are
written inline in `tests/replay.rs`, following Bitget's documentation.
