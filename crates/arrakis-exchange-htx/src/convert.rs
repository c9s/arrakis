//! Pure conversions between HTX wire structs and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, BookLevels, BookTicker, Currency, ExchangeError, ExchangeId, Interval, KLine, Market,
    MarketType, Price, PriceLevel, PublicTrade, Quantity, Side, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;

use crate::model::{Candle, Level, SymbolInfo, WsBbo, WsDetail, WsTrade};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// HTX's kline periods. Day and week candles are left out: HTX starts them
/// at 00:00 UTC+8 (16:00 UTC), and arrakis intervals are UTC.
pub(crate) fn period(interval: Interval) -> Result<&'static str, ExchangeError> {
    Ok(match interval {
        Interval::M1 => "1min",
        Interval::M5 => "5min",
        Interval::M15 => "15min",
        Interval::M30 => "30min",
        Interval::H1 => "60min",
        Interval::H4 => "4hour",
        Interval::D1 | Interval::W1 => {
            return Err(ExchangeError::Unsupported(format!(
                "HTX {} candles start at 00:00 UTC+8, not UTC",
                interval.as_str()
            )));
        }
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "HTX has no {} candles",
                other.as_str()
            )));
        }
    })
}

/// HTX's name of a symbol: lowercase (`BTCUSDT` -> `btcusdt`).
pub(crate) fn local_symbol(symbol: &Symbol) -> String {
    symbol.as_str().to_ascii_lowercase()
}

/// The arrakis symbol of an HTX name (`btcusdt` -> `BTCUSDT`).
pub(crate) fn symbol(local: &str) -> Symbol {
    Symbol::new(local.to_ascii_uppercase())
}

/// `10^-decimals`.
fn step(decimals: u32) -> Decimal {
    Decimal::new(1, decimals.min(28))
}

/// Trading rules of an online pair open to API trading; `None` for one that
/// cannot be traded.
pub(crate) fn market(s: &SymbolInfo) -> Option<Market> {
    if s.state != "online" || s.api_trading.as_deref().is_some_and(|a| a != "enabled") {
        return None;
    }
    let min_quantity = s.limit_order_min_order_amt.or(s.min_order_amt);
    let max_quantity = s.limit_order_max_order_amt.or(s.max_order_amt);
    Some(Market {
        exchange: ExchangeId::Htx,
        market_type: MarketType::Spot,
        symbol: symbol(&s.symbol),
        local_symbol: s.symbol.clone(),
        base_currency: Currency::new(s.base_currency.to_ascii_uppercase()),
        quote_currency: Currency::new(s.quote_currency.to_ascii_uppercase()),
        tick_size: Price::new(step(s.price_precision)),
        step_size: Quantity::new(step(s.amount_precision)),
        min_price: Price::new(Decimal::ZERO),
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(min_quantity.unwrap_or_default()),
        max_quantity: Quantity::new(max_quantity.unwrap_or_default()),
        min_notional: Amount::new(s.min_order_value.unwrap_or_default()),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// A candle, closed or not as the caller knows.
pub(crate) fn kline(symbol: &Symbol, interval: Interval, c: &Candle, closed: bool) -> KLine {
    let start = Timestamp::from_millis(c.id * 1000);
    KLine {
        exchange: ExchangeId::Htx,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(c.open),
        high: Price::new(c.high),
        low: Price::new(c.low),
        close: Price::new(c.close),
        volume: Quantity::new(c.amount),
        quote_volume: Amount::new(c.vol),
        trade_count: c.count,
        closed,
    }
}

/// A REST candle: closed once its interval has ended at `now`.
pub(crate) fn rest_kline(symbol: &Symbol, interval: Interval, c: &Candle, now: Timestamp) -> KLine {
    let mut k = kline(symbol, interval, c, false);
    k.closed = k.end_time < now;
    k
}

pub(crate) fn trade(symbol: &Symbol, t: &WsTrade) -> Result<PublicTrade, String> {
    let taker_side = match t.direction.as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        other => return Err(format!("unknown trade direction {other:?}")),
    };
    Ok(PublicTrade {
        symbol: symbol.clone(),
        trade_id: TradeId::from(t.trade_id),
        price: Price::new(t.price),
        quantity: Quantity::new(t.amount),
        taker_side,
        traded_at: Timestamp::from_millis(t.ts),
    })
}

pub(crate) fn book_ticker(symbol: &Symbol, b: &WsBbo) -> BookTicker {
    BookTicker {
        symbol: symbol.clone(),
        bid: level(Level(b.bid, b.bid_size)),
        ask: level(Level(b.ask, b.ask_size)),
        updated_at: Timestamp::from_millis(b.quote_time),
    }
}

/// HTX's market detail is a rolling 24 hours ending at the push time `ts`.
pub(crate) fn ticker(symbol: &Symbol, d: &WsDetail, ts: Timestamp) -> Ticker {
    Ticker {
        symbol: symbol.clone(),
        open: Price::new(d.open),
        high: Price::new(d.high),
        low: Price::new(d.low),
        last: Price::new(d.close),
        volume: Quantity::new(d.amount),
        quote_volume: Amount::new(d.vol),
        trade_count: d.count,
        window_start: ts - DAY,
        updated_at: ts,
    }
}

pub(crate) fn level(Level(price, qty): Level) -> PriceLevel {
    PriceLevel {
        price: Price::new(price),
        quantity: Quantity::new(qty),
    }
}

pub(crate) fn levels(
    symbol: &Symbol,
    bids: &[Level],
    asks: &[Level],
    update_id: u64,
    event_time: Timestamp,
) -> BookLevels {
    BookLevels {
        symbol: symbol.clone(),
        bids: bids.iter().copied().map(level).collect(),
        asks: asks.iter().copied().map(level).collect(),
        update_id,
        event_time,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn info() -> SymbolInfo {
        serde_json::from_str(
            r#"{"base-currency":"btc","quote-currency":"usdt","price-precision":2,"amount-precision":6,
                "symbol":"btcusdt","state":"online","min-order-amt":1e-05,"max-order-amt":1000,
                "min-order-value":1,"limit-order-min-order-amt":1e-05,"limit-order-max-order-amt":1000,
                "api-trading":"enabled"}"#,
        )
        .unwrap()
    }

    #[test]
    fn markets() {
        let m = market(&info()).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str()),
            ("BTCUSDT", "btcusdt")
        );
        assert_eq!(
            (m.base_currency.as_str(), m.quote_currency.as_str()),
            ("BTC", "USDT")
        );
        assert_eq!(
            (m.tick_size.get(), m.step_size.get()),
            (dec!(0.01), dec!(0.000001))
        );
        assert_eq!(
            (
                m.min_quantity.get(),
                m.max_quantity.get(),
                m.min_notional.get()
            ),
            (dec!(0.00001), dec!(1000), dec!(1))
        );
        let mut offline = info();
        offline.state = "offline".into();
        assert!(market(&offline).is_none());
        let mut no_api = info();
        no_api.api_trading = Some("disabled".into());
        assert!(market(&no_api).is_none());
    }

    #[test]
    fn symbols_and_periods() {
        assert_eq!(local_symbol(&Symbol::new("BTCUSDT")), "btcusdt");
        assert_eq!(symbol("ethbtc").as_str(), "ETHBTC");
        assert_eq!(period(Interval::H4).unwrap(), "4hour");
        assert_eq!(period(Interval::H1).unwrap(), "60min");
        assert!(matches!(
            period(Interval::D1),
            Err(ExchangeError::Unsupported(_))
        ));
        assert!(matches!(
            period(Interval::M3),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn rest_klines_close_when_their_interval_ends() {
        let c: Candle = serde_json::from_str(
            r#"{"id":60,"open":49031.73,"close":49122.1,"low":49030.99,"high":49165.46,"amount":7.8123474699481825,"vol":383686.8059505377,"count":60}"#,
        )
        .unwrap();
        let s = Symbol::new("BTCUSDT");
        let open = rest_kline(&s, Interval::M1, &c, Timestamp::from_millis(119_999));
        assert!(!open.closed);
        assert_eq!(
            (open.start_time.as_millis(), open.end_time.as_millis()),
            (60_000, 119_999)
        );
        assert_eq!(
            (open.volume.get(), open.quote_volume.get(), open.trade_count),
            (dec!(7.8123474699481825), dec!(383686.8059505377), 60)
        );
        assert!(rest_kline(&s, Interval::M1, &c, Timestamp::from_millis(120_000)).closed);
    }

    #[test]
    fn tickers_are_a_rolling_day() {
        let d: WsDetail = serde_json::from_str(
            r#"{"id":393725671146,"low":46135.29,"high":49165.46,"open":46893.0,"close":49073.91,"vol":2.2736750741875315E8,"amount":4781.207826395813,"version":393725671146,"count":19352}"#,
        )
        .unwrap();
        let t = ticker(
            &Symbol::new("BTCUSDT"),
            &d,
            Timestamp::from_millis(1798124511726),
        );
        assert_eq!(
            (t.open.get(), t.last.get(), t.high.get(), t.low.get()),
            (
                dec!(46893.0),
                dec!(49073.91),
                dec!(49165.46),
                dec!(46135.29)
            )
        );
        assert_eq!(
            (t.volume.get(), t.quote_volume.get(), t.trade_count),
            (dec!(4781.207826395813), dec!(227367507.41875315), 19352)
        );
        assert_eq!(
            t.updated_at.as_millis() - t.window_start.as_millis(),
            86_400_000
        );
    }

    #[test]
    fn trades_and_book_tickers() {
        let t: WsTrade = serde_json::from_str(
            r#"{"id":1968776967431763221665944005,"ts":1798124603537,"tradeId":103671730733,"amount":0.002429,"price":49179.79,"direction":"sell","isRpiTrade":false}"#,
        )
        .unwrap();
        let p = trade(&Symbol::new("BTCUSDT"), &t).unwrap();
        assert_eq!(
            (p.taker_side, p.quantity.get(), p.price.get()),
            (Side::Sell, dec!(0.002429), dec!(49179.79))
        );
        assert_eq!(
            (p.trade_id.as_str(), p.traded_at.as_millis()),
            ("103671730733", 1798124603537)
        );

        let b: WsBbo = serde_json::from_str(
            r#"{"seqId":196877698401,"ask":49182.72,"askSize":0.036268,"bid":49182.71,"bidSize":0.001017,"quoteTime":1798124607368,"symbol":"btcusdt"}"#,
        )
        .unwrap();
        let k = book_ticker(&Symbol::new("BTCUSDT"), &b);
        assert_eq!(
            (k.bid.price.get(), k.bid.quantity.get()),
            (dec!(49182.71), dec!(0.001017))
        );
        assert_eq!(
            (k.ask.price.get(), k.updated_at.as_millis()),
            (dec!(49182.72), 1798124607368)
        );
    }
}
