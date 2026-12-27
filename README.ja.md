<div align="center">

# arrakis

**Rust で鍛え直した暗号資産トレーディングフレームワーク。**

*スパイスは流れねばならない。注文もまた然り。*

[![CI](https://github.com/c9s/arrakis/actions/workflows/ci.yml/badge.svg)](https://github.com/c9s/arrakis/actions/workflows/ci.yml)
[![Rust 2024](https://img.shields.io/badge/Rust-2024_edition-orange?logo=rust)](https://doc.rust-lang.org/edition-guide/rust-2024/index.html)
[![MSRV 1.88](https://img.shields.io/badge/MSRV-1.88-orange?logo=rust)](https://blog.rust-lang.org/)
[![async: tokio](https://img.shields.io/badge/async-tokio-6f42c1?logo=rust)](https://tokio.rs)
[![numbers: rust_decimal](https://img.shields.io/badge/numbers-rust__decimal-2f7d95?logo=rust)](https://crates.io/crates/rust_decimal)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success?logo=rust)](https://github.com/rust-secure-code/safety-dance/)
[![linted: clippy](https://img.shields.io/badge/linted-clippy-yellow?logo=rust)](https://github.com/rust-lang/rust-clippy)
[![License: AGPL-3.0](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/c9s/arrakis?style=social)](https://github.com/c9s/arrakis/stargazers)

[English](README.md) · 日本語 · [繁體中文](README.zh_TW.md)

</div>

---

砂の惑星 Arrakis では、何ひとつ無駄にされない。水は一滴残らず量られ、スパイスは一粒たりとも行方知れずにならない。
トレーディングシステムにも同じ規律が要る。すべての注文は発注から終了まで見届けられ、すべての約定は一度だけ数えられ、
すべての価格は tick に、すべての数量は step にそろい、すべての小数は一桁も狂わない。

**arrakis** は [bbgo](https://github.com/c9s/bbgo) の Rust による書き直しです。bbgo が長年の実運用で積み上げてきた知見、
つまり取引所ごとの癖、注文のライフサイクル、WebSocket が午前三時に切れるさまざまなパターンを、arrakis はそのまま受け継ぎます。
ただし骨格は Rust の流儀で作り直しました。ロックの代わりに所有権を、フラグの代わりに enum を使い、誤りは型でコンパイル時に止めます。

## なぜ書き直すのか

bbgo の中核は callback と mutex で、この設計は数えきれない相場を乗り越えてきました。しかしそのまま Rust に移すと、
`Arc<Mutex<…>>` だらけになります。arrakis は別の形を選びました。

- **すべての状態に所有者はひとりだけ。** シングルスレッドの engine がすべての session、残高、注文、ポジション、戦略を所有し、
  イベントを一つずつ処理します。戦略は `&mut self` で自分の状態を書き換えます。ロックもデータ競合もありません。
- **I/O は外縁に置く。** WebSocket と REST は tokio task が受け持ち、素朴な `Event` に変換して channel で engine に渡します。
  engine は取引所を待ちません。`Command` を送り出し、結果は後からイベントとして戻ってきます。
- **生まれつき再現可能。** engine は時刻を clock から読み、自分では I/O をしません。バックテストでは過去データを流し込むだけで、
  実運用とまったく同じ判断を下します。
- **おかしな書き方はコンパイルが通らない。** `Price × Quantity = Amount` で、それ以外の組み合わせはコンパイラが拒否します。
  指値注文に価格がないことも、成行注文に価格が付くこともありえません。金額に `f64` は決して使いません。

## アーキテクチャ

```
  tokio I/O tasks                       シングルスレッド Engine（全状態を所有）
 ┌────────────────────┐  Event (mpsc)  ┌───────────────────────────────────────┐
 │ マーケット WebSocket │ ─────────────▶ │ sessions：市場ルール、残高、注文         │
 │ アカウント WebSocket │                │ 戦略（&mut self、ロック不要）            │
 │ REST レスポンス      │                │ 注文追跡、ポジション、損益               │
 └────────────────────┘ ◀───────────── └───────────────────────────────────────┘
                          Command（発注／取消／照会）
```

| Crate | 内容 |
|---|---|
| [`arrakis-types`](crates/arrakis-types) | ドメイン型：マーケット、注文、約定、ローソク足、残高、そして `Event` と `Command` メッセージ |
| [`arrakis-exchange`](crates/arrakis-exchange) | 取引所アダプタの trait（それぞれ任意：公開 REST、マーケットストリーム、取引、ユーザーストリーム；`ExchangeApi` = 全部、`PublicApi` = 公開の 2 つ）、コマンド実行、イベント出力、指数バックオフによる再接続、差分ストリームとスナップショットによる板（`diff_book`、Binance と Backpack で共用） |
| [`arrakis-exchange-binance`](crates/arrakis-exchange-binance) | Binance 現物、クロス／分離マージン、USDT-M 無期限先物（片方向ポジション、reduce-only）：署名付き REST、マーケット stream（Binance の 24 時間制限の前に新しい接続へ引き継ぎ、板の再同期なし）、板（depth）同期、アカウント stream（現物は WebSocket API、マージンは margin listen key V2、先物は `/private` の futures listen key） |
| [`arrakis-exchange-max`](crates/arrakis-exchange-max) | MAX 現物と M ウォレット（マージン）：API v3（キーごとに単調増加する nonce）、公開および認証済み WebSocket、update id で連続性を確かめる板、24h ティッカー |
| [`arrakis-exchange-bybit`](crates/arrakis-exchange-bybit) | Bybit 現物（API v5 統合アカウント）：署名付き REST、公開・プライベート WebSocket。板（1000 段、u/seq）と 24h ティッカー |
| [`arrakis-exchange-kucoin`](crates/arrakis-exchange-kucoin) | KuCoin 現物：署名付き REST（passphrase は `<PREFIX>_API_PASSPHRASE` から）、トークンで接続する公開・プライベート WebSocket。板（level2 の変更 + 公開 100 段スナップショット）と 24h ティッカー |
| [`arrakis-exchange-okx`](crates/arrakis-exchange-okx) | OKX 現物とクロスマージン（API v5、`testnet = true` でデモトレード）。passphrase は `<PREFIX>_API_PASSPHRASE` から。板（400 段、seqId）と 24h ティッカー |
| [`arrakis-exchange-bitget`](crates/arrakis-exchange-bitget) | Bitget 現物（API v2）。成行買いは拒否されます（Bitget は見積通貨建てのため）。板（500 段、seq/pseq）と 24h ティッカー |
| [`arrakis-exchange-backpack`](crates/arrakis-exchange-backpack) | Backpack 現物：ED25519 署名の REST（`BACKPACK_API_SECRET` は base64 の seed）、公開・プライベート WebSocket、update id で同期する板、24h ティッカー |
| [`arrakis-exchange-bitfinex`](crates/arrakis-exchange-bitfinex) | Bitfinex 現物（API v2、exchange ウォレット）：HMAC-SHA384 の REST、公開・認証済み WebSocket；板（250 段、チェックサム検証）と 24h ティッカー |
| [`arrakis-exchange-kraken`](crates/arrakis-exchange-kraken) | Kraken 現物の公開マーケットデータ（REST + WebSocket v2）：ローソク足、約定、checksum で検証する板、24h ティッカー。取引は未対応 |
| [`arrakis-exchange-gate`](crates/arrakis-exchange-gate) | Gate 現物の公開マーケットデータ（API v4）：ローソク足、約定、100 段の板（100 ms の差分ストリーム + REST スナップショット、update id で同期、`diff_book`）、最良気配、24h ティッカー。取引は未対応 |
| [`arrakis-exchange-htx`](crates/arrakis-exchange-htx) | HTX 現物の公開マーケットデータ：ローソク足、約定、400 段の MBP 板（seqNum/prevSeqNum、gzip WebSocket）、最良気配、24h ティッカー。取引は未対応 |
| [`arrakis-exchange-cryptocom`](crates/arrakis-exchange-cryptocom) | Crypto.com Exchange 現物の公開マーケットデータ（API v1）：ローソク足、約定、50 段の板（u/pu）、24h ティッカー。取引は未対応 |
| [`arrakis-exchange-whitebit`](crates/arrakis-exchange-whitebit) | WhiteBIT 現物の公開マーケットデータ：ローソク足、約定、100 段の板（update_id/past_update_id）、最良気配、24h 統計。取引は未対応 |
| [`arrakis-exchange-bullish`](crates/arrakis-exchange-bullish) | Bullish 現物の公開マーケットデータ：シーケンス範囲で検証する 200 段の板全体、約定、約定から組み立てるローソク足（履歴は REST）、24h ティッカー、最良気配。取引は未対応 |
| [`arrakis-exchange-coinbase`](crates/arrakis-exchange-coinbase) | Coinbase Exchange 現物（`testnet = true` で sandbox）：署名付き REST、WebSocket feed。板（最良 1000 レベル）と 24h ティッカー。ローソク足は約定から集計 |
| [`arrakis-testkit`](crates/arrakis-testkit) | テスト専用：記録した HTTP リクエストとレスポンス（bbgo testdata 形式）を再生し、adapter をオフラインでエンドツーエンドにテスト |
| [`arrakis-marketdata`](crates/arrakis-marketdata) | マーケットデータの中核：venue をキーにした topic、順序どおりに保持し欠損を自動で埋めるローソク足系列、板（現在は Binance の depth に対応）。engine とマーケットデータサービスで共有 |
| [`arrakis-marketdata-proto`](crates/arrakis-marketdata-proto) | マーケットデータサービスの protobuf スキーマと gRPC スタブ（protox でコンパイルするため `protoc` は不要） |
| [`arrakis-marketdata-service`](crates/arrakis-marketdata-service) | マーケットデータのサービス化：取引所の stream を受け、gRPC と WebSocket の pub/sub で同じポートから配信（まず snapshot、続いて連番付きの更新。読むのが遅い購読者は再同期され、他を待たせない） |
| [`arrakis-indicator`](crates/arrakis-indicator) | インクリメンタル指標：SMA、EMA、RMA、ATR、クロス検出 |
| [`arrakis-engine`](crates/arrakis-engine) | engine、`Strategy` trait、注文追跡、ポジション、そして tokio `Runtime` |
| [`arrakis-config`](crates/arrakis-config) | TOML 設定ファイル：session、戦略インスタンス、runtime 設定。読み込み時に検証 |
| [`arrakis-strategy`](crates/arrakis-strategy) | コンパイル時の戦略レジストリと組み込み戦略（`emacross`） |
| [`arrakis-pricing`](crates/arrakis-pricing) | 板からの価格計算（I/O なし）：取引所横断の中央値と指数価格、マーク価格、TWD 換算、両側で一定額（1 万ドルなど）を約定させた平均価格、mid から 1% 以内の流動性総額、テイカー手数料込みの気配 |
| [`arrakis-pricing-service`](crates/arrakis-pricing-service) | 価格計算のサービス化（独立プロセス）：マーケットデータを受け、価格を topic ごとに gRPC（`arrakis.pricing.v1`）と WebSocket で配信（まず snapshot、続いて連番付きの更新） |
| [`arrakis-feature`](crates/arrakis-feature) | 特徴量エンジン（I/O なし）：板・約定・ローソク足、同一銘柄の取引所横断、特徴量の特徴量を扱うインクリメンタルな計算グラフ（31 種：板の形状・厚み・インパクトコスト・オーダーフロー・インバランス（OFI）・マイクロプライス；約定フロー・VPIN・Kyle の λ；RSI・MACD・ボリンジャーバンド・ストキャスティクス・リターン・レンジ／実現ボラティリティ・VWAP；取引所間プレミアム・横断スプレッド・リードラグ；ローリング統計・EWM・変化量・しきい値シグナル；複数特徴量の式と相関（銘柄・取引所で結合、例：無期限先物のベーシス））；値は数値または名前付きフィールドのレコードとステータス；停止せずに設定を再読み込み（`arrakis feature run`、SIGHUP） |
| [`arrakis-feature-service`](crates/arrakis-feature-service) | 特徴量計算のサービス化（独立プロセス）：マーケットデータを受け、特徴量を topic ごとに gRPC（`arrakis.feature.v1`）と WebSocket で配信（まず snapshot、続いて連番付きの更新；設定の再読み込みで topic も増減）；記録はクライアント（`arrakis feature record`） |
| [`arrakis`](crates/arrakis) | コマンドラインツール：`run`、`check`、`strategies`、`marketdata serve`/`tail`/`topics`/`stats`、`pricing run`/`serve` |

## 戦略を書く

戦略は `Strategy` を実装した struct です。まず必要なデータを宣言し、届いたデータに反応します。
engine は過去データで指標をウォームアップしてから、同じコードのまま本番に入ります。

```rust
use arrakis_engine::{Context, HookResult, Strategy};
use arrakis_indicator::{Cross, CrossDetector, Ema, Indicator, to_f64};
use arrakis_types::{Interval, KLine, Quantity, Side, SubmitOrder, Subscription, Symbol};

/// 短期 EMA が長期 EMA を上抜けたら買い、下抜けたら売る。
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
        100 // 本番前に再生しておくので、最初のリアルタイム足が届いた時点で EMA は準備済み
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
            // 送信前に tick/step へ自動で丸め、市場ルールを検査する
            ctx.submit_order(SubmitOrder::market(self.symbol.clone(), side, self.quantity))?;
        }
        Ok(())
    }
}
```

面倒な帳簿付けは engine が引き受けます。client order id の割り当て、重複約定の除去、ポジションの平均取得単価と実現損益の管理、
取引所の受付確認より前に出された取消は確認後に送信、アカウント stream の再接続後の再同期まで行います。
戦略は `ctx.klines()` で欠損のないローソク足の履歴を、`ctx.order_book()` で同期中の板を読めます。
ほかに使える hook：`on_order_update`、`on_trade`、`on_order_rejected`、`on_book_ticker`、
`on_market_trade`、`on_ticker`、`on_order_book`、`on_start`、`on_shutdown`。

設定ファイルから戦略を使えるようにするには、serde の設定型を定義して登録します。登録はコンパイル時に
[`inventory`](https://crates.io/crates/inventory) で行います。グローバルな可変状態も動的ロードもありません。
自分の crate に書いた戦略も同じ方法で登録できます。

```rust
impl StrategyFactory for EmaCross {
    const NAME: &'static str = "emacross";
    const DESCRIPTION: &'static str = "EMA crossover";
    type Config = EmaCrossConfig; // #[derive(Deserialize)]、未知のフィールドはすべて拒否

    fn from_config(id: String, config: EmaCrossConfig) -> Result<Self, BoxError> {
        // 解析はできても筋の通らない設定（fast >= slow など）はここで止める
    }
}

arrakis_strategy::register_strategy!(EmaCross);
```

## はじめに

```sh
git clone https://github.com/c9s/arrakis && cd arrakis
cargo test            # オフライン：単体テストと、メモリ上の擬似取引所に対する runtime の一通りの実行
```

### 戦略を動かす

session と戦略は TOML で記述します。API キーは設定ファイルに決して書きません。session は読み込む環境変数のプレフィックスだけを指定し、
`arrakis` は作業ディレクトリの `.env.local` か `.env` を自動で読み込みます。

```toml
[sessions.binance]
exchange = "binance"
market = "spot"              # または "cross_margin"、"usdt_futures"、あるいは "isolated_margin" と isolated_symbol = "BTCUSDC"
credentials = "BINANCE"      # BINANCE_API_KEY / BINANCE_API_SECRET

[[strategies]]
id = "btc-emacross"
strategy = "emacross"
session = "binance"
symbol = "BTCUSDC"
interval = "15m"
fast = 9
slow = 21
size = { quote = "10" }      # エントリーごとに 10 USDC、または { base = "0.0001" }
```

```sh
cargo run --release -- strategies                                   # このビルドに組み込まれた戦略
cargo run --release -- check -c examples/emacross.toml --online     # 設定を検証し、読み取り専用で接続確認
cargo run --release -- run   -c examples/emacross.toml              # 取引開始。Ctrl-C で穏やかに終了
```

フィールドの書き間違い、存在しない session、`fast >= slow` などがあれば、`arrakis` は起動時に止まって問題箇所を示します。
最初の Ctrl-C（または SIGTERM）では送信中の注文と取消の完了を待ち、もう一度押すと即座に終了します。

### Docker で動かす

[`Dockerfile`](Dockerfile) は軽量な image（distroless、約 45 MB、非 root ユーザーで実行）をビルドします。
entrypoint は `arrakis`、デフォルトのコマンドは `run` です。設定ファイルを `/etc/arrakis/arrakis.toml` にマウントし、
キーは環境変数で渡します。image に機密情報は一切含まれません。

```sh
docker build -t arrakis .
docker run --rm arrakis strategies
docker run --rm -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
  --env-file .env.local arrakis check --online
docker run -d --name arrakis --restart unless-stopped \
  -v "$PWD/arrakis.toml:/etc/arrakis/arrakis.toml:ro" \
  --env-file .env.local arrakis                   # つまり arrakis run
docker stop -t 30 arrakis                         # SIGTERM：穏やかに終了
```

`--env-file` は `KEY=value` を文字どおりに読みます。引用符も `export` も付けないでください。`docker stop` の待ち時間は
少なくとも `runtime.shutdown_timeout_secs` 以上にして、コンテナが強制終了される前に未約定の注文を取り消せるようにします。
バージョンタグを打つと、`linux/amd64` と `linux/arm64` の image が `ghcr.io/c9s/arrakis` と Docker Hub の
[`yoanlin/arrakis`](https://hub.docker.com/r/yoanlin/arrakis) に公開されます。

### マーケットデータを配信する

`arrakis marketdata serve` は設定ファイルの `[marketdata]` セクションに従い、
ローソク足、板、公開約定、24 時間ローリングのティッカーを gRPC と WebSocket で配信します。公開データだけを読むので API キーは不要
です。1 つのプロセスで 1 つの取引所でも複数の取引所でも配信できます。どの
topic にも venue が含まれます（例：`binance:spot:kline:BTCUSDT:1m`、
`binance-testnet:usdt_futures:depth:BTCUSDT`）。24h ティッカーは今のところ
Binance、Kraken、MAX、Backpack、Bitfinex、OKX、Bybit、Bitget、KuCoin、Gate、HTX、Crypto.com、WhiteBIT、Bullish のみで、ほかの取引所では起動時に拒否されます。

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

クライアントは購読した topic ごとに、まず snapshot（確定済みの最新ローソク足と
形成中の足、板全体、直近の約定、または最新のティッカー）を受け取り、その後 `seq` が 1 ずつ増える更新を受け取り
ます。ローソク足の topic は形成中の足を変化のたびに送り（`closed` が false）、
確定時にもう一度送ります。
読むのが遅いクライアントが誰かを待たせることはありません。取りこぼした更新の
代わりに新しい snapshot が届きます。再接続後のローソク足の欠損は、新しい足を
送る前に REST で埋めます。スキーマは [`marketdata.proto`](crates/arrakis-marketdata-proto/proto/arrakis/marketdata/v1/marketdata.proto) です。
サーバーは gRPC reflection に対応しているので、このファイルがなくても
`grpcurl` や `grpcui` が使えます。

同じポートで `/ws` の WebSocket（JSON、ブラウザやスクリプト向け）と
`/healthz`、`/stats`（起動以降のヘルスカウンター：ストリームの再接続、
オーダーブックの再同期、topic ごとの最終更新。`arrakis marketdata stats` で表示）
も提供します。1 本の接続で任意の数の topic をいつでも購読・
購読解除でき、更新のルールは gRPC と同じです：

```json
→ {"op": "subscribe", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"]}
← {"type": "subscribed", "id": 1, "topics": ["binance:spot:depth:BTCUSDT"]}
← {"type": "book_snapshot", "topic": "binance:spot:depth:BTCUSDT", "seq": 41, "bids": [["45709.75", "0.95"], ...], "asks": [...], "update_id": 105649994058, "event_time": 1766131200000}
← {"type": "book_delta", "topic": "binance:spot:depth:BTCUSDT", "seq": 42, "bids": [["45709.75", "0"]], "asks": [], ...}
```

その他のリクエスト：`unsubscribe`、`topics`、`klines`（`topic`、`limit`）、
`book`（`topic`、`depth`）、`ping`。プロトコルの詳細は
[`ws` モジュールのドキュメント](crates/arrakis-marketdata-service/src/ws.rs)を参照してください。

### ダッシュボード

[`web/`](web) はこの WebSocket の上に作った Next.js のダッシュボードで、上部の
タブバーで切り替えます。最初の Markets は、24h 騰落率付きのウォッチリスト、ローソク足チャート、
板と深さ、テイカーの売買比率付きの約定履歴、現物／無期限の価格差、24h 統計、各ストリームの状態（seq、レート、resync）を
表示します。Compare は同じシンボルの板と約定を複数の取引所で横に並べ（選んだ取引所に共通のシンボルだけを列挙）、
取引所をまたいだ最良の買値と売値を示します。Node 20.9 以上が必要です：

```sh
arrakis marketdata serve -c examples/marketdata.toml   # 1 つ目のターミナル
cd web && npm ci && npm run dev                          # http://localhost:3000
```

デフォルトではページを配信したホストの 50051 番ポートに接続します。別の場所に
つなぐには、Web サーバーの環境変数 `MARKETDATA_URL`（例：`wss://md.example.com/ws`）
を設定します。リクエストごとに読むので、同じビルドをどのホストにも配置できます。

コンテナを使わず、実行ファイルと systemd でサーバーに配置する方法は
[deploy/README.md](deploy/README.md) を参照してください。

### 本物の取引所でテストする

本物の取引所に対する統合テストにはすべて `#[ignore]` が付いているので、`cargo test` はネットワークに接続しません。
テストは [dotenvy](https://crates.io/crates/dotenvy) で workspace ルートの `.env.local`
（または `ARRAKIS_ENV_FILE` で指定したファイル）からキーを読みます。

```sh
BINANCE_API_KEY=...
BINANCE_API_SECRET=...
# BINANCE_TESTNET=true   # testnet.binance.vision を使う
```

```sh
cargo test -p arrakis-exchange-binance --test live -- --ignored --test-threads=1
```

デフォルトは安全側です。本番環境に対しては、データの読み取り、Binance の test エンドポイントでの注文検証、
そして自分のものでは決してない注文 id の取消しか行いません。実際に発注するには明示的なオプトインが必要です。

| 変数 | 効果 |
|---|---|
| `ARRAKIS_LIVE_ORDERS=1` | 市場価格から離れた post-only 注文を出し、アカウント stream で確認してから取り消す |
| `ARRAKIS_LIVE_FILLS=1` | 最小名目金額の約 1.2 倍を成行で買って売り戻す（手数料とスプレッドのコストが発生） |
| `ARRAKIS_LIVE_SYMBOL` | 現物テストで使う銘柄（デフォルト `BTCUSDT`） |
| `ARRAKIS_LIVE_MARGIN_SYMBOL` | クロスマージンのテストで使う銘柄（デフォルト `BTCUSDC`）。マージンのテストは借入を一切しない |

`cargo test -p arrakis --test live -- --ignored` はエンドツーエンドのテストです。`ARRAKIS_LIVE_FILLS=1` を有効にすると、
戦略が engine、runtime、Binance を通して実際に取引します。どこかで失敗しても、終了 hook が残ったポジションを売却します。

## ロードマップ

- [x] 中核の型、取引所の抽象化、Binance 現物（REST と stream）
- [x] Binance クロスマージン
- [x] Engine、戦略 API、注文追跡、ポジション、tokio runtime
- [x] インクリメンタル指標
- [x] TOML 設定ファイル、戦略レジストリ、`arrakis` CLI
- [x] 最初の戦略：emacross
- [ ] さらなる戦略：supertrend、grid
- [x] MAX 現物とマージン
- [x] Binance 分離マージン
- [x] Binance USDT-M 先物
- [x] Bybit 現物
- [x] KuCoin 現物
- [x] OKX 現物とクロスマージン、Bitget 現物
- [x] Backpack 現物
- [x] Bitfinex 現物
- [x] OKX、Bybit、Bitget、KuCoin、Gate、HTX、Crypto.com、WhiteBIT の公開マーケットデータ（板、約定、ローソク足、24h ティッカー）。HTX と KuCoin は制裁対象のためデプロイしていません（[`docs/sanctioned-exchanges.md`](docs/sanctioned-exchanges.md)）
- [x] Coinbase 現物
- [x] Kraken 現物の公開マーケットデータ（取引は次）
- [x] マーケットデータの中核：欠損を埋めるローソク足系列、板（Binance）
- [x] gRPC のマーケットデータサービス：ローソク足と板、snapshot と連番付きの更新
- [x] WebSocket のマーケットデータサービス（JSON、同じポート）
- [x] Web ダッシュボード（Next.js）：リアルタイム相場、板、ストリームの状態
- [x] マーケットデータサービス：公開約定と 24h ティッカー（ティッカーは Binance、Kraken、MAX、Backpack、Bitfinex、OKX、Bybit、Bitget、KuCoin、Gate、HTX、Crypto.com、WhiteBIT、Bullish）
- [ ] マーケットデータサービス：戦略からの購読、その上に pricing／feature engine
- [ ] 同じ engine でのバックテスト
- [ ] 永続化：sqlx による約定履歴の保存、再起動後の戦略状態の引き継ぎ

## コントリビュート

issue と pull request を歓迎します。送る前に次を実行してください。

```sh
cargo fmt --all && cargo clippy --all-targets && cargo test
```

AI コーディングエージェントで arrakis を開発する場合は、まず [`AGENTS.md`](AGENTS.md) を読ませてください。
このリポジトリの慣例と安全上のルールが書かれています。

arrakis が役に立った、あるいは目指す方向が気に入ったなら、GitHub で ⭐ を付けてもらえると、より多くの人の目に届きます。

## ライセンス

[AGPL-3.0](LICENSE)。bbgo と同じです。
