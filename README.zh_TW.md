<div align="center">

# arrakis

**用 Rust 重新鍛造的加密貨幣交易框架。**

*香料必須流動，訂單也是。*

[![CI](https://github.com/c9s/arrakis/actions/workflows/ci.yml/badge.svg)](https://github.com/c9s/arrakis/actions/workflows/ci.yml)
[![Rust 2024](https://img.shields.io/badge/Rust-2024_edition-orange?logo=rust)](https://doc.rust-lang.org/edition-guide/rust-2024/index.html)
[![MSRV 1.88](https://img.shields.io/badge/MSRV-1.88-orange?logo=rust)](https://blog.rust-lang.org/)
[![async: tokio](https://img.shields.io/badge/async-tokio-6f42c1?logo=rust)](https://tokio.rs)
[![numbers: rust_decimal](https://img.shields.io/badge/numbers-rust__decimal-2f7d95?logo=rust)](https://crates.io/crates/rust_decimal)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success?logo=rust)](https://github.com/rust-secure-code/safety-dance/)
[![linted: clippy](https://img.shields.io/badge/linted-clippy-yellow?logo=rust)](https://github.com/rust-lang/rust-clippy)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/c9s/arrakis?style=social)](https://github.com/c9s/arrakis/stargazers)

[English](README.md) · [日本語](README.ja.md) · 繁體中文

</div>

---

在沙丘星 Arrakis 上，沒有任何東西會被浪費：每一滴水都被計量，每一粒香料都有去處。
交易系統也該有同樣的紀律。每一筆訂單，從送出到結束都有人看著；每一筆成交只算一次；
每個價格都對齊 tick，每個數量都對齊 step，每個小數都分毫不差。

**arrakis** 是 [bbgo](https://github.com/c9s/bbgo) 的 Rust 重寫版。bbgo 在多年實盤中累積的經驗，
包括交易所的各種怪癖、訂單的生命週期、WebSocket 在凌晨三點斷線的各種方式，arrakis 都承接下來。
但骨架照 Rust 的習慣重新打造：用所有權取代鎖，用 enum 取代旗標，讓型別把錯誤擋在編譯期。

## 為什麼要重寫

bbgo 的核心是 callback 加 mutex，這套設計撐過了無數行情。但如果把它原樣搬到 Rust，
滿地都會是 `Arc<Mutex<…>>`。arrakis 選擇另一種形狀：

- **所有狀態只有一個擁有者。** 一個單執行緒的 engine 擁有所有 session、餘額、訂單、部位與策略，
  一次處理一個事件。策略透過 `&mut self` 修改自己的狀態，沒有鎖，也不必擔心資料競爭。
- **I/O 留在邊緣。** WebSocket 和 REST 由 tokio task 負責，轉成單純的 `Event` 透過 channel 交給 engine。
  engine 從不等待交易所：它送出 `Command`，結果稍後以事件的形式回來。
- **天生可重現。** engine 從 clock 讀取時間，自己不做 I/O。回測只要餵它歷史資料，
  就會做出和實盤一模一樣的決策。
- **不合理的寫法編譯不過。** `Price × Quantity = Amount`，其他組合編譯器一律拒絕。
  限價單不可能沒有價格，市價單不可能帶著價格。金額永遠不用 `f64`。

## 架構

```
  tokio I/O tasks                       單執行緒 Engine（擁有所有狀態）
 ┌────────────────────┐  Event (mpsc)  ┌───────────────────────────────────────┐
 │ 行情 WebSocket      │ ─────────────▶ │ sessions：市場規則、餘額、訂單          │
 │ 帳戶 WebSocket      │                │ 策略（&mut self，不需要鎖）             │
 │ REST 回應           │                │ 訂單追蹤、部位、損益                   │
 └────────────────────┘ ◀───────────── └───────────────────────────────────────┘
                          Command（下單／撤單／查詢）
```

| Crate | 內容 |
|---|---|
| [`arrakis-types`](crates/arrakis-types) | 領域型別：市場、訂單、成交、K 線、餘額，以及 `Event` 與 `Command` 訊息 |
| [`arrakis-exchange`](crates/arrakis-exchange) | 交易所 adapter trait（各自可選：公開 REST 行情、行情串流、交易、帳戶串流；`ExchangeApi` = 全部，`PublicApi` = 公開兩項）、指令執行、事件輸出、指數退避重連、由 diff 串流與 snapshot 維護的 order book（`diff_book`，Binance 與 Backpack 共用） |
| [`arrakis-exchange-binance`](crates/arrakis-exchange-binance) | Binance 現貨、全倉與逐倉槓桿、U 本位永續合約（單向持倉、reduce-only）：簽章 REST、行情 stream（在 Binance 24 小時斷線前先換新連線接手，order book 不需重新同步）、帳戶 stream（現貨走 WebSocket API，槓桿走 margin listen key V2，合約走 `/private` 的 futures listen key） |
| [`arrakis-exchange-max`](crates/arrakis-exchange-max) | MAX 現貨與 M 錢包（槓桿）：API v3（每把金鑰各自遞增的 nonce）、公開與驗證過的 WebSocket、以 update id 檢查連續性的 order book、24h ticker |
| [`arrakis-exchange-bybit`](crates/arrakis-exchange-bybit) | Bybit 現貨（API v5 統一帳戶）：簽章 REST、公開與私有 WebSocket；order book（1000 檔，u/seq）與 24h ticker |
| [`arrakis-exchange-kucoin`](crates/arrakis-exchange-kucoin) | KuCoin 現貨：簽章 REST（passphrase 由 `<PREFIX>_API_PASSPHRASE` 提供）、以 token 連線的公開與私有 WebSocket；order book（level2 變更 + 公開 100 檔 snapshot）與 24h ticker |
| [`arrakis-exchange-okx`](crates/arrakis-exchange-okx) | OKX 現貨與全倉槓桿（API v5，`testnet = true` 為模擬交易）；passphrase 由 `<PREFIX>_API_PASSPHRASE` 提供；order book（400 檔，seqId）與 24h ticker |
| [`arrakis-exchange-bitget`](crates/arrakis-exchange-bitget) | Bitget 現貨（API v2）；市價買單會被拒絕（Bitget 以計價幣計量）；order book（500 檔，seq/pseq）與 24h ticker |
| [`arrakis-exchange-backpack`](crates/arrakis-exchange-backpack) | Backpack 現貨：ED25519 簽章 REST（`BACKPACK_API_SECRET` 為 base64 seed）、公開與私有 WebSocket、以 update id 同步的 order book、24h ticker |
| [`arrakis-exchange-bitfinex`](crates/arrakis-exchange-bitfinex) | Bitfinex 現貨（API v2，exchange 錢包）：HMAC-SHA384 REST、公開與驗證 WebSocket；order book（250 檔，checksum 驗證）與 24h ticker |
| [`arrakis-exchange-kraken`](crates/arrakis-exchange-kraken) | Kraken 現貨公開行情（REST + WebSocket v2）：K 線、成交、以 checksum 驗證的 order book、24h ticker；尚未支援交易 |
| [`arrakis-exchange-gate`](crates/arrakis-exchange-gate) | Gate 現貨公開行情（API v4）：K 線、成交、100 檔 order book（100 ms diff 串流 + REST snapshot，以 update id 同步，`diff_book`）、最佳買賣價、24h ticker；不支援交易 |
| [`arrakis-exchange-htx`](crates/arrakis-exchange-htx) | HTX 現貨公開行情：K 線、成交、400 檔 MBP order book（seqNum/prevSeqNum，gzip WebSocket）、最佳買賣價、24h ticker；不支援交易 |
| [`arrakis-exchange-cryptocom`](crates/arrakis-exchange-cryptocom) | Crypto.com Exchange 現貨公開行情（API v1）：K 線、成交、50 檔 order book（u/pu）、24h ticker；不支援交易 |
| [`arrakis-exchange-whitebit`](crates/arrakis-exchange-whitebit) | WhiteBIT 現貨公開行情：K 線、成交、100 檔 order book（update_id/past_update_id）、最佳買賣價、24h 行情；不支援交易 |
| [`arrakis-exchange-bullish`](crates/arrakis-exchange-bullish) | Bullish 現貨公開行情：以序號區間檢查的 200 檔完整 order book、成交、由成交組成的 K 線（歷史用 REST）、24h ticker、最佳買賣價；不支援交易 |
| [`arrakis-exchange-coinbase`](crates/arrakis-exchange-coinbase) | Coinbase Exchange 現貨（`testnet = true` 為 sandbox）：簽章 REST、WebSocket feed；order book（最佳 1000 檔）與 24h ticker；K 線由成交彙整 |
| [`arrakis-testkit`](crates/arrakis-testkit) | 僅供測試：回放錄下的 HTTP 請求與回應（bbgo testdata 格式），離線端到端測試 adapter |
| [`arrakis-marketdata`](crates/arrakis-marketdata) | 行情核心：以 venue 為鍵的 topic、依序保存並自動回補缺口的 kline 序列、order book（目前支援 Binance depth）；engine 與行情服務共用 |
| [`arrakis-marketdata-proto`](crates/arrakis-marketdata-proto) | 行情服務的 protobuf schema 與 gRPC stub（用 protox 編譯，不需要 `protoc`） |
| [`arrakis-marketdata-service`](crates/arrakis-marketdata-service) | 行情即服務：交易所 stream 進、gRPC 與 WebSocket pub/sub 出（同一個 port）（先送 snapshot，再送有序號的更新；讀太慢的訂閱者會重新同步，不會拖慢其他人） |
| [`arrakis-indicator`](crates/arrakis-indicator) | 增量指標：SMA、EMA、RMA、ATR、交叉偵測 |
| [`arrakis-engine`](crates/arrakis-engine) | engine、`Strategy` trait、訂單追蹤、部位，以及 tokio `Runtime` |
| [`arrakis-config`](crates/arrakis-config) | TOML 設定檔：session、策略實例、runtime 設定；載入時即驗證 |
| [`arrakis-strategy`](crates/arrakis-strategy) | 編譯期策略註冊表與內建策略（`emacross`） |
| [`arrakis-pricing`](crates/arrakis-pricing) | 由 order book 計算價格，不含 I/O：跨交易所中位數價與指數價、mark price、TWD 換算、兩側吃下固定金額（如一萬美元）的成交均價、mid 上下 1% 內的流動性總值、扣除 taker fee 後的報價 |
| [`arrakis-pricing-service`](crates/arrakis-pricing-service) | 定價即服務，獨立 process：行情進，價格以 topic 經 gRPC（`arrakis.pricing.v1`）與 WebSocket 出（先送 snapshot，再送有序號的更新） |
| [`arrakis-feature`](crates/arrakis-feature) | Feature engine，不含 I/O：在 order book、成交、K 線、同一幣對跨交易所，以及 feature 之上再算 feature 的增量計算圖（31 種：盤口形狀、深度、衝擊成本、訂單流失衡（OFI）、microprice；成交流向、VPIN、Kyle's lambda；RSI、MACD、布林通道、KD、報酬率、區間與已實現波動率、VWAP；跨所溢價、跨所價差、領先落後；滾動統計、EWM、變化量、門檻訊號；多個 feature 的公式與相關係數，依幣對或交易所對齊，例如永續基差）；值為數字或具名欄位的 record，帶狀態；不停機重新載入設定（`arrakis feature run`，SIGHUP） |
| [`arrakis-feature-service`](crates/arrakis-feature-service) | Feature 即服務，獨立 process：行情進，feature 以 topic 經 gRPC（`arrakis.feature.v1`）與 WebSocket 出（先送 snapshot，再送有序號的更新；重新載入設定時 topic 跟著增減）；錄製由 client 負責（`arrakis feature record`） |
| [`arrakis`](crates/arrakis) | 命令列工具：`run`、`check`、`strategies`、`marketdata serve`/`tail`/`topics`/`stats`、`pricing run`/`serve` |

## 寫一個策略

策略就是一個實作 `Strategy` 的 struct：先宣告需要哪些資料，再對資料做出反應。
engine 會先用歷史資料預熱指標，接著用同一段程式碼上線：

```rust
use arrakis_engine::{Context, HookResult, Strategy};
use arrakis_indicator::{Cross, CrossDetector, Ema, Indicator, to_f64};
use arrakis_types::{Interval, KLine, Quantity, Side, SubmitOrder, Subscription, Symbol};

/// 快線 EMA 向上穿越慢線時買進，向下穿越時賣出。
pub struct EmaCross {
    symbol: Symbol,
    quantity: Quantity,
    fast: Ema,
    slow: Ema,
    cross: CrossDetector,
}

impl Strategy for EmaCross {
    fn id(&self) -> &str {
        "emacross"
    }

    fn subscriptions(&self) -> Vec<Subscription> {
        vec![Subscription::KLine { symbol: self.symbol.clone(), interval: Interval::M15 }]
    }

    fn kline_warmup(&self) -> usize {
        100 // 上線前先重播，第一根即時 K 線到來時 EMA 就已就緒
    }

    fn on_kline_closed(&mut self, ctx: &mut Context<'_>, kline: &KLine) -> HookResult {
        let close = to_f64(kline.close);
        let (Some(fast), Some(slow)) = (self.fast.update(close), self.slow.update(close)) else {
            return Ok(());
        };
        let side = match self.cross.update(fast, slow) {
            Some(Cross::Over) => Side::Buy,
            Some(Cross::Under) => Side::Sell,
            None => return Ok(()),
        };
        if ctx.is_live() {
            // 送出前會自動對齊 tick/step，並檢查市場規則
            ctx.submit_order(SubmitOrder::market(self.symbol.clone(), side, self.quantity))?;
        }
        Ok(())
    }
}
```

繁瑣的記帳都交給 engine：指派 client order id、過濾重複的成交、維護部位的平均成本與已實現損益、
在交易所確認之前就提出的撤單會等確認後再送出、帳戶 stream 重連後重新同步。
策略可以用 `ctx.klines()` 讀取沒有缺口的 K 線歷史，用 `ctx.order_book()` 讀取同步中的 order book。
其他可用的 hook：`on_order_update`、`on_trade`、`on_order_rejected`、`on_book_ticker`、
`on_market_trade`、`on_ticker`、`on_order_book`、`on_start`、`on_shutdown`。

要讓設定檔能使用某個策略，替它定義一個 serde 設定型別並註冊。註冊在編譯期透過
[`inventory`](https://crates.io/crates/inventory) 完成：沒有全域可變狀態，也不動態載入；
寫在你自己 crate 裡的策略也用同樣方式註冊：

```rust
impl StrategyFactory for EmaCross {
    const NAME: &'static str = "emacross";
    const DESCRIPTION: &'static str = "EMA crossover";
    type Config = EmaCrossConfig; // #[derive(Deserialize)]，未知欄位一律拒絕

    fn from_config(id: String, config: EmaCrossConfig) -> Result<Self, BoxError> {
        // 能解析但不合理的設定在這裡擋下，例如 fast >= slow
    }
}

arrakis_strategy::register_strategy!(EmaCross);
```

## 開始使用

```sh
git clone https://github.com/c9s/arrakis && cd arrakis
cargo test            # 離線：單元測試，加上一次對記憶體內假交易所的完整 runtime 執行
```

### 執行策略

用 TOML 描述 session 與策略。API 金鑰絕不寫進設定檔：session 只指定要讀取的環境變數前綴，
`arrakis` 會自動載入工作目錄下的 `.env.local` 或 `.env`。

```toml
[sessions.binance]
exchange = "binance"
market = "spot"              # 或 "cross_margin"、"usdt_futures"，或 "isolated_margin" 搭配 isolated_symbol = "BTCUSDC"
credentials = "BINANCE"      # BINANCE_API_KEY / BINANCE_API_SECRET

[[strategies]]
id = "btc-emacross"
strategy = "emacross"
session = "binance"
symbol = "BTCUSDC"
interval = "15m"
fast = 9
slow = 21
size = { quote = "10" }      # 每次進場花 10 USDC，或 { base = "0.0001" }
```

```sh
cargo run --release -- strategies                                   # 這個版本內建的策略
cargo run --release -- check -c examples/emacross.toml --online     # 驗證設定；唯讀連線測試
cargo run --release -- run   -c examples/emacross.toml              # 開始交易；Ctrl-C 會優雅關閉
```

欄位打錯、session 不存在或 `fast >= slow`，`arrakis` 都會在啟動時停下並指出問題所在。
第一次 Ctrl-C（或 SIGTERM）會等送出中的訂單與撤單完成；再按一次則立即結束。

### 用 Docker 執行

[`Dockerfile`](Dockerfile) 會建出一個精簡的 image（distroless，約 45 MB，以非 root 使用者執行），
entrypoint 是 `arrakis`，預設指令為 `run`。把設定檔掛載到 `/etc/arrakis/arrakis.toml`，
金鑰以環境變數傳入；image 內不含任何機密。

```sh
docker build -t arrakis .
docker run --rm arrakis strategies
docker run --rm -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
  --env-file .env.local arrakis check --online
docker run -d --name arrakis --restart unless-stopped \
  -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
  --env-file .env.local arrakis                   # 即 arrakis run
docker stop -t 30 arrakis                         # SIGTERM：優雅關閉
```

`--env-file` 會照字面讀取 `KEY=value`：不要加引號，也不要加 `export`。`docker stop` 的等待時間
請至少設為 `runtime.shutdown_timeout_secs`，讓未成交訂單在容器被強制終止前撤掉。打上版本 tag 時，
會發佈 `linux/amd64` 與 `linux/arm64` 的 image 到 `ghcr.io/c9s/arrakis` 與 Docker Hub 的
[`yoanlin/arrakis`](https://hub.docker.com/r/yoanlin/arrakis)。

### 提供行情服務

`arrakis marketdata serve` 依設定檔的 `[marketdata]` 區段，透過 gRPC 與 WebSocket 發布 K 線、
order book、公開成交與 24 小時滾動 ticker。它只讀公開資料，不需要 API key。一個行程可以服務一家或多家
交易所：每個 topic 都帶有 venue，例如 `binance:spot:kline:BTCUSDT:1m` 或
`binance-testnet:usdt_futures:depth:BTCUSDT`。24h ticker 目前支援 Binance、
Kraken、MAX、Backpack、Bitfinex、OKX、Bybit、Bitget、KuCoin、Gate、HTX、Crypto.com、WhiteBIT 與 Bullish，其他交易所會在啟動時拒絕。

```toml
[sessions.binance]
exchange = "binance"
market = "spot"

[marketdata]
listen = "0.0.0.0:50051"

[marketdata.feeds.binance]
klines = [{ symbol = "BTCUSDT", interval = "1m" }]
depth = ["BTCUSDT"]
trades = ["BTCUSDT"]
tickers = ["BTCUSDT"]
```

```sh
arrakis marketdata serve -c examples/marketdata.toml
arrakis marketdata topics
arrakis marketdata tail --history 5 binance:spot:kline:BTCUSDT:1m binance:spot:depth:BTCUSDT
```

客戶端訂閱每個 topic 時，會先收到一份 snapshot（最新的已收盤 K 線加上正在
形成的那根、整本 order book、最近的成交，或最新的 ticker），之後是 `seq` 逐一遞增的更新；K 線 topic 會在
形成中的 K 線每次變動時送出（`closed` 為 false），收盤時再送一次。讀得太慢的客戶端不會拖慢任何人：
它會收到一份新的 snapshot，取代錯過的更新。重新連線後的 K 線缺口，會先從
REST 回補，再送出更新的 K 線。Schema 在 [`marketdata.proto`](crates/arrakis-marketdata-proto/proto/arrakis/marketdata/v1/marketdata.proto)；
伺服器支援 gRPC reflection，所以不用這個檔案也能直接用 `grpcurl`、`grpcui`。

同一個 port 也提供 `/ws` 的 WebSocket（JSON，給瀏覽器和腳本用）、`/healthz`，
以及 `/stats`：啟動以來的健康計數（串流重連、order book 重新同步、每個 topic
最後更新時間），可用 `arrakis marketdata stats` 查看。
一條連線可以隨時訂閱、取消訂閱任意多個 topic；更新的規則跟 gRPC 相同：

```json
→ {"op": "subscribe", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"]}
← {"type": "subscribed", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"]}
← {"type": "book_snapshot", "topic": "binance:spot:depth:BTCUSDT", "seq": 41, "bids": [["45709.75", "0.95"], ...], "asks": [...], "update_id": 105649994058, "event_time": 1766131200000}
← {"type": "book_delta", "topic": "binance:spot:depth:BTCUSDT", "seq": 42, "bids": [["45709.75", "0"]], "asks": [], ...}
```

其他請求：`unsubscribe`、`topics`、`klines`（`topic`、`limit`）、
`book`（`topic`、`depth`）、`ping`。完整協定見
[`ws` 模組文件](crates/arrakis-marketdata-service/src/ws.rs)。

### Dashboard

[`web/`](web) 是建在這個 WebSocket 上的 Next.js dashboard，最上方的 tab bar
切換不同的 dashboard。第一個是 Markets：附 24h 漲跌的自選清單、K 線圖、order book 與深度圖、
含主動買賣力道的成交明細、現貨／永續價差、24h 統計，以及每條串流的健康狀態（seq、速率、resync）。
Compare 以多欄並排顯示同一個 symbol 在多家交易所的 order book 與成交（只列出所選交易所共通的 symbol），
並標出各家之中最高的買價與最低的賣價。需要 Node 20.9+：

```sh
arrakis marketdata serve -c examples/marketdata.toml   # 一個終端機
cd web && npm ci && npm run dev                          # http://localhost:3000
```

預設連到提供網頁那台主機的 50051 port；要連別處，在網頁 server 的環境變數設定
`MARKETDATA_URL`（例如 `wss://md.example.com/ws`）。每個請求都會讀，同一份 build
可以部署到任何主機。

不用容器、直接以執行檔加 systemd 部署到主機，見 [deploy/README.md](deploy/README.md)。

### 對真實交易所測試

真實交易所的整合測試都標了 `#[ignore]`，所以 `cargo test` 不會連網。
它們用 [dotenvy](https://crates.io/crates/dotenvy) 從 workspace 根目錄的 `.env.local`
（或 `ARRAKIS_ENV_FILE` 指定的檔案）讀取金鑰：

```sh
BINANCE_API_KEY=...
BINANCE_API_SECRET=...
# BINANCE_TESTNET=true   # 改用 testnet.binance.vision
```

```sh
cargo test -p arrakis-exchange-binance --test live -- --ignored --test-threads=1
```

預設是安全的。對正式環境時，測試只會讀取資料、請 Binance 的 test 端點驗證訂單，
以及撤銷一筆絕不屬於你的訂單 id。要真的下單，必須明確開啟：

| 變數 | 效果 |
|---|---|
| `ARRAKIS_LIVE_ORDERS=1` | 掛一筆遠離市價的只掛單（post-only），在帳戶 stream 上確認後撤銷 |
| `ARRAKIS_LIVE_FILLS=1` | 以約 1.2 倍最小名目金額市價買入再賣回（會產生手續費與價差成本） |
| `ARRAKIS_LIVE_SYMBOL` | 現貨測試使用的交易對（預設 `BTCUSDT`） |
| `ARRAKIS_LIVE_MARGIN_SYMBOL` | 全倉槓桿測試使用的交易對（預設 `BTCUSDC`）；槓桿測試一律不借款 |

`cargo test -p arrakis --test live -- --ignored` 是端到端測試：開啟 `ARRAKIS_LIVE_FILLS=1` 後，
一個策略會經由 engine、runtime 與 Binance 實際交易；任何一步失敗時，關閉 hook 會把剩餘部位賣掉。

## 路線圖

- [x] 核心型別、交易所抽象、Binance 現貨（REST 與 stream）
- [x] Binance 全倉槓桿
- [x] Engine、策略 API、訂單追蹤、部位、tokio runtime
- [x] 增量指標
- [x] TOML 設定檔、策略註冊表、`arrakis` CLI
- [x] 第一個策略：emacross
- [ ] 更多策略：supertrend、grid
- [x] MAX 現貨與槓桿
- [x] Binance 逐倉槓桿
- [x] Binance U 本位合約
- [x] Bybit 現貨
- [x] KuCoin 現貨
- [x] OKX 現貨與全倉槓桿、Bitget 現貨
- [x] Backpack 現貨
- [x] Bitfinex 現貨
- [x] OKX、Bybit、Bitget、KuCoin、Gate、HTX、Crypto.com、WhiteBIT 公開行情（order book、成交、K 線、24h ticker）；HTX 與 KuCoin 在制裁名單上，未部署（[`docs/sanctioned-exchanges.md`](docs/sanctioned-exchanges.md)）
- [x] Coinbase 現貨
- [x] Kraken 現貨公開行情（交易下一步）
- [x] 行情核心：自動回補缺口的 K 線序列、order book（Binance）
- [x] gRPC 行情服務：K 線與 order book，snapshot 加有序號的更新
- [x] WebSocket 行情服務（JSON，同一個 port）
- [x] Web dashboard（Next.js）：即時行情、order book、串流健康狀態
- [x] 行情服務：公開成交與 24h ticker（ticker 目前支援 Binance、Kraken、MAX、Backpack、Bitfinex、OKX、Bybit、Bitget、KuCoin、Gate、HTX、Crypto.com、WhiteBIT 與 Bullish）
- [ ] 行情服務：策略透過它訂閱，再往上接 pricing 與 feature engine
- [ ] 在同一個 engine 上回測
- [ ] 持久化：用 sqlx 保存成交紀錄、重啟後延續策略狀態

## 參與貢獻

歡迎開 issue 和 pull request。送出之前請先跑：

```sh
cargo fmt --all && cargo clippy --all-targets && cargo test
```

如果你用 AI coding agent 開發 arrakis，請讓它先讀 [`AGENTS.md`](AGENTS.md)，
裡面有這個 repo 的慣例與安全規則。

如果 arrakis 對你有幫助，或者你喜歡它前進的方向，歡迎在 GitHub 上給一顆 ⭐，讓更多人看見它。

## 授權

[AGPL-3.0](LICENSE)，與 bbgo 相同。
