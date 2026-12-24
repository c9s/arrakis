//! Pure conversions between Gate wire structs and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, BookTicker, Currency, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType,
    Price, PriceLevel, PublicTrade, Quantity, Side, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::model::{CandleRow, CurrencyPair, WsBookTicker, WsCandle, WsTicker, WsTrade};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Gate's name of a candle interval, in REST and WebSocket alike.
///
/// The documented ones are 10s, 1m, 5m, 15m, 30m, 1h, 4h, 8h, 1d, 7d and
/// 30d; 3m, 2h, 6h, 12h and 3d are not documented but both APIs serve them
/// (checked live, aligned like the rest: from the epoch, weeks from
/// Monday). 1s is REST only (the stream refuses it), so it is refused here
/// too: one interval set for both.
pub(crate) fn interval(interval: Interval) -> Result<&'static str, ExchangeError> {
    Ok(match interval {
        Interval::M1 => "1m",
        Interval::M3 => "3m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H2 => "2h",
        Interval::H4 => "4h",
        Interval::H6 => "6h",
        Interval::H8 => "8h",
        Interval::H12 => "12h",
        Interval::D1 => "1d",
        Interval::D3 => "3d",
        Interval::W1 => "7d",
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "Gate streams no {} candles",
                other.as_str()
            )));
        }
    })
}

/// The arrakis interval of a Gate interval name.
pub(crate) fn parse_interval(name: &str) -> Option<Interval> {
    Interval::ALL
        .into_iter()
        .find(|i| interval(*i).is_ok_and(|n| n == name))
}

/// The arrakis symbol of a Gate pair: base and quote concatenated
/// (`BTC_USDT` -> `BTCUSDT`).
pub(crate) fn symbol(pair: &str) -> Symbol {
    Symbol::new(pair.replace('_', ""))
}

/// `10^-decimals`.
fn step(decimals: u32) -> Decimal {
    Decimal::new(1, decimals.min(28))
}

/// Trading rules of a tradable pair; `None` for one that cannot be traded.
pub(crate) fn market(p: &CurrencyPair) -> Option<Market> {
    if p.trade_status != "tradable" {
        return None;
    }
    Some(Market {
        exchange: ExchangeId::Gate,
        market_type: MarketType::Spot,
        symbol: symbol(&p.id),
        local_symbol: p.id.clone(),
        base_currency: Currency::new(&p.base),
        quote_currency: Currency::new(&p.quote),
        tick_size: Price::new(step(p.precision)),
        step_size: Quantity::new(step(p.amount_precision)),
        min_price: Price::new(Decimal::ZERO),
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(p.min_base_amount.unwrap_or_default()),
        max_quantity: Quantity::new(p.max_base_amount.unwrap_or_default()),
        min_notional: Amount::new(p.min_quote_amount.unwrap_or_default()),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

fn kline(
    symbol: &Symbol,
    interval: Interval,
    start: Timestamp,
    [open, high, low, close, volume, quote_volume]: [Decimal; 6],
    closed: bool,
) -> KLine {
    KLine {
        exchange: ExchangeId::Gate,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        close: Price::new(close),
        volume: Quantity::new(volume),
        quote_volume: Amount::new(quote_volume),
        // Gate does not count trades.
        trade_count: 0,
        closed,
    }
}

fn seconds(text: &str) -> Result<Timestamp, String> {
    let s: i64 = text
        .parse()
        .map_err(|e| format!("bad time {text:?}: {e}"))?;
    Ok(Timestamp::from_millis(s * 1000))
}

/// A REST candle. Closed when Gate says so or once its interval has ended
/// at `now`: Gate's flag lags the window by a few seconds.
pub(crate) fn rest_kline(
    symbol: &Symbol,
    interval: Interval,
    r: &CandleRow,
    now: Timestamp,
) -> Result<KLine, String> {
    let start = seconds(&r.0)?;
    let values = [r.5, r.3, r.4, r.2, r.6.unwrap_or_default(), r.1];
    let mut k = kline(symbol, interval, start, values, false);
    k.closed = r.7.as_deref() == Some("true") || k.end_time < now;
    Ok(k)
}

/// A stream candle, with its pair's name and interval from `n`.
pub(crate) fn ws_kline(c: &WsCandle) -> Result<(String, KLine), String> {
    let (name, pair) =
        c.n.split_once('_')
            .ok_or_else(|| format!("bad candle name {:?}", c.n))?;
    let interval =
        parse_interval(name).ok_or_else(|| format!("unknown candle interval {name:?}"))?;
    let start = seconds(&c.t)?;
    let values = [c.o, c.h, c.l, c.c, c.a, c.v];
    let k = kline(&symbol(pair), interval, start, values, c.w == Some(true));
    Ok((pair.to_owned(), k))
}

pub(crate) fn trade(t: &WsTrade) -> Result<PublicTrade, String> {
    let taker_side = match t.side.as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        other => return Err(format!("unknown trade side {other:?}")),
    };
    let ms = t
        .create_time_ms
        .trunc()
        .to_i64()
        .ok_or_else(|| format!("bad trade time {}", t.create_time_ms))?;
    Ok(PublicTrade {
        symbol: symbol(&t.currency_pair),
        trade_id: TradeId::from(t.id),
        price: Price::new(t.price),
        quantity: Quantity::new(t.amount),
        taker_side,
        traded_at: Timestamp::from_millis(ms),
    })
}

pub(crate) fn level((price, quantity): (Decimal, Decimal)) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(quantity),
    }
}

pub(crate) fn book_ticker(t: &WsBookTicker) -> BookTicker {
    BookTicker {
        symbol: symbol(&t.s),
        bid: level((t.b, t.bid_size)),
        ask: level((t.a, t.ask_size)),
        updated_at: Timestamp::from_millis(t.t),
    }
}

/// Gate's ticker is a rolling 24 hours, like arrakis's. It carries the
/// percent change instead of the open (derived, to the precision of the
/// last price), no trade count and no time (`updated_at`: the frame's).
pub(crate) fn ticker(t: &WsTicker, updated_at: Timestamp) -> Ticker {
    let ratio = Decimal::ONE + t.change_percentage / Decimal::ONE_HUNDRED;
    let open = if ratio.is_zero() {
        t.last
    } else {
        (t.last / ratio).round_dp(t.last.scale())
    };
    Ticker {
        symbol: symbol(&t.currency_pair),
        open: Price::new(open),
        high: Price::new(t.high_24h),
        low: Price::new(t.low_24h),
        last: Price::new(t.last),
        volume: Quantity::new(t.base_volume),
        quote_volume: Amount::new(t.quote_volume),
        trade_count: 0,
        window_start: updated_at - DAY,
        updated_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn pair() -> CurrencyPair {
        serde_json::from_str(
            r#"{"id":"BTC_USDT","base":"BTC","base_name":"Bitcoin","quote":"USDT","quote_name":"Tether","fee":"0.2",
                "min_base_amount":"0.000001","min_quote_amount":"3","max_base_amount":"100","max_quote_amount":"5000000",
                "amount_precision":6,"precision":1,"trade_status":"tradable","sell_start":0,"buy_start":0,"type":"normal"}"#,
        )
        .unwrap()
    }

    #[test]
    fn markets() {
        let m = market(&pair()).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str()),
            ("BTCUSDT", "BTC_USDT")
        );
        assert_eq!(
            (m.base_currency.as_str(), m.quote_currency.as_str()),
            ("BTC", "USDT")
        );
        assert_eq!(
            (m.tick_size.get(), m.step_size.get()),
            (dec!(0.1), dec!(0.000001))
        );
        assert_eq!(
            (
                m.min_quantity.get(),
                m.max_quantity.get(),
                m.min_notional.get()
            ),
            (dec!(0.000001), dec!(100), dec!(3))
        );
        let mut halted = pair();
        halted.trade_status = "untradable".into();
        assert!(market(&halted).is_none());
    }

    #[test]
    fn intervals() {
        assert_eq!(interval(Interval::W1).unwrap(), "7d");
        assert_eq!(interval(Interval::H12).unwrap(), "12h");
        assert!(matches!(
            interval(Interval::S1),
            Err(ExchangeError::Unsupported(_))
        ));
        assert_eq!(parse_interval("7d"), Some(Interval::W1));
        assert_eq!(parse_interval("10s"), None);
        assert_eq!(symbol("BTC_USDT").as_str(), "BTCUSDT");
    }

    #[test]
    fn rest_candles_map_columns_and_close() {
        let row: CandleRow = serde_json::from_str(
            r#"["1798124460","1702948.46188510","49078.2","49148.2","49015.2","49129.9","34.69654600","false"]"#,
        )
        .unwrap();
        let s = Symbol::new("BTCUSDT");
        let start = 1_798_124_460_000;
        let k = rest_kline(
            &s,
            Interval::M1,
            &row,
            Timestamp::from_millis(start + 59_999),
        )
        .unwrap();
        assert_eq!(
            (k.start_time.as_millis(), k.end_time.as_millis()),
            (start, start + 59_999)
        );
        assert_eq!(
            (k.open.get(), k.high.get(), k.low.get(), k.close.get()),
            (dec!(49129.9), dec!(49148.2), dec!(49015.2), dec!(49078.2))
        );
        assert_eq!(
            (k.volume.get(), k.quote_volume.get()),
            (dec!(34.69654600), dec!(1702948.46188510))
        );
        assert!(!k.closed, "forming, and Gate says open");
        // Ended at `now`: closed even while Gate's flag lags.
        let k = rest_kline(
            &s,
            Interval::M1,
            &row,
            Timestamp::from_millis(start + 60_000),
        )
        .unwrap();
        assert!(k.closed);
        let mut flagged = row.clone();
        flagged.7 = Some("true".into());
        assert!(
            rest_kline(&s, Interval::M1, &flagged, Timestamp::from_millis(start))
                .unwrap()
                .closed
        );
    }

    #[test]
    fn stream_candles() {
        let c: WsCandle = serde_json::from_str(
            r#"{"t":"1798124580","v":"2078796.4716162","c":"49310.6","h":"49347.3","l":"49135.4","o":"49139.5",
                "n":"1m_BTC_USDT","a":"42.256664","w":false}"#,
        )
        .unwrap();
        let (pair, k) = ws_kline(&c).unwrap();
        assert_eq!((pair.as_str(), k.symbol.as_str()), ("BTC_USDT", "BTCUSDT"));
        assert_eq!(
            (k.interval, k.start_time.as_millis()),
            (Interval::M1, 1_798_124_580_000)
        );
        assert_eq!(
            (
                k.open.get(),
                k.close.get(),
                k.volume.get(),
                k.quote_volume.get()
            ),
            (
                dec!(49139.5),
                dec!(49310.6),
                dec!(42.256664),
                dec!(2078796.4716162)
            )
        );
        assert!(!k.closed);
    }

    #[test]
    fn trades() {
        let t: WsTrade = serde_json::from_str(
            r#"{"id":244641398,"id_market":244641398,"create_time":1798124634,"create_time_ms":"1798124634492.028000",
                "side":"sell","currency_pair":"BTC_USDT","amount":"0.004132","price":"49301.5","range":"244641398-244641398",
                "stock":"BTC","money":"USDT","trade_mode":0}"#,
        )
        .unwrap();
        let p = trade(&t).unwrap();
        assert_eq!(
            (p.symbol.as_str(), p.trade_id.as_str(), p.taker_side),
            ("BTCUSDT", "244641398", Side::Sell)
        );
        assert_eq!(
            (p.price.get(), p.quantity.get(), p.traded_at.as_millis()),
            (dec!(49301.5), dec!(0.004132), 1_798_124_634_492)
        );
    }

    #[test]
    fn tickers_derive_the_open() {
        let t: WsTicker = serde_json::from_str(
            r#"{"currency_pair":"BTC_USDT","last":"49310.6","lowest_ask":"49301.8","highest_bid":"49294.4",
                "change_percentage":"5.3729","base_volume":"16884.2981","quote_volume":"804004458.8497048",
                "high_24h":"49347.3","low_24h":"46136.3"}"#,
        )
        .unwrap();
        let k = ticker(&t, Timestamp::from_millis(1_798_124_634_451));
        // 49310.6 / 1.053729 = 46796.3...
        assert_eq!(k.open.get(), dec!(46796.3));
        assert_eq!((k.high.get(), k.low.get()), (dec!(49347.3), dec!(46136.3)));
        assert_eq!(
            (k.volume.get(), k.quote_volume.get(), k.trade_count),
            (dec!(16884.2981), dec!(804004458.8497048), 0)
        );
        assert_eq!(
            k.updated_at.as_millis() - k.window_start.as_millis(),
            86_400_000
        );
    }

    #[test]
    fn book_tickers() {
        let t: WsBookTicker = serde_json::from_str(
            r#"{"t":1798124634441,"u":43278152959,"s":"BTC_USDT","b":"49294.3","B":"0.0122","a":"49294.4","A":"0.011978"}"#,
        )
        .unwrap();
        let b = book_ticker(&t);
        assert_eq!(b.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            (b.bid.price.get(), b.bid.quantity.get()),
            (dec!(49294.3), dec!(0.0122))
        );
        assert_eq!(
            (b.ask.price.get(), b.ask.quantity.get()),
            (dec!(49294.4), dec!(0.011978))
        );
        assert_eq!(b.updated_at.as_millis(), 1_798_124_634_441);
    }
}
