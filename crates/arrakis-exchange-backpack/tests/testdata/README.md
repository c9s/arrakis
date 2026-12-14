Backpack Exchange recordings, copied from bbgo (AGPL-3.0, same license):

- `TestExchange_*.json`: recorded HTTP exchanges against Backpack production,
  from `pkg/exchange/backpack/testdata`. bbgo's recorder dropped the API key
  and request bodies; the signatures left in are worthless without the key.
  `tests/replay.rs` serves them with `arrakis-testkit`.
- `backpack_ws_private_raw.jsonl`: the account stream frames of one post-only
  order placed and canceled, from `pkg/exchange/backpack/backpackapi/testdata`.
- `backpack_ws_public.jsonl`: a slice of `backpackapi/testdata/backpack_ws_raw.jsonl`
  (every trade and kline frame, the first 40 book tickers, a few depth,
  ticker and mark price frames the adapter ignores).
