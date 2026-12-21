//! Pure conversions between Kraken wire structs and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Currency, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Price,
    PublicTrade, Quantity, Side, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;

use crate::model::{AssetPair, OhlcRow, WsOhlc, WsTicker, WsTrade};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Kraken's OHLC intervals, in minutes.
pub(crate) fn interval_minutes(interval: Interval) -> Result<u32, ExchangeError> {
    Ok(match interval {
        Interval::M1 => 1,
        Interval::M5 => 5,
        Interval::M15 => 15,
        Interval::M30 => 30,
        Interval::H1 => 60,
        Interval::H4 => 240,
        Interval::D1 => 1440,
        Interval::W1 => 10080,
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "Kraken has no {} candles",
                other.as_str()
            )));
        }
    })
}

/// The arrakis symbol of a pair: base and quote concatenated (`BTC/USD` ->
/// `BTCUSD`).
pub(crate) fn symbol(pair: &AssetPair) -> Symbol {
    Symbol::new(format!("{}{}", pair.base, pair.quote))
}

/// `10^-decimals`.
fn step(decimals: u32) -> Decimal {
    Decimal::new(1, decimals.min(28))
}

/// Trading rules of an online pair; `None` for one that cannot be traded.
pub(crate) fn market(local: &str, pair: &AssetPair) -> Option<Market> {
    if pair.status.as_deref().is_some_and(|s| s != "online") {
        return None;
    }
    Some(Market {
        exchange: ExchangeId::Kraken,
        market_type: MarketType::Spot,
        symbol: symbol(pair),
        local_symbol: local.to_owned(),
        base_currency: Currency::new(&pair.base),
        quote_currency: Currency::new(&pair.quote),
        tick_size: Price::new(pair.tick_size.unwrap_or_else(|| step(pair.pair_decimals))),
        step_size: Quantity::new(step(pair.lot_decimals)),
        min_price: Price::new(Decimal::ZERO),
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(pair.ordermin.unwrap_or_default()),
        max_quantity: Quantity::new(Decimal::ZERO),
        min_notional: Amount::new(pair.costmin.unwrap_or_default()),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

#[allow(clippy::too_many_arguments)]
fn kline(
    symbol: &Symbol,
    interval: Interval,
    start: Timestamp,
    [open, high, low, close, vwap, volume]: [Decimal; 6],
    trades: u64,
    closed: bool,
) -> KLine {
    KLine {
        exchange: ExchangeId::Kraken,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        close: Price::new(close),
        volume: Quantity::new(volume),
        quote_volume: Amount::new(vwap * volume),
        trade_count: trades,
        closed,
    }
}

/// A REST OHLC row. Closed once its interval has ended at `now`.
pub(crate) fn rest_kline(
    symbol: &Symbol,
    interval: Interval,
    r: &OhlcRow,
    now: Timestamp,
) -> KLine {
    let start = Timestamp::from_millis(r.0 * 1000);
    let mut k = kline(
        symbol,
        interval,
        start,
        [r.1, r.2, r.3, r.4, r.5, r.6],
        r.7,
        false,
    );
    k.closed = k.end_time < now;
    k
}

pub(crate) fn ws_kline(
    symbol: &Symbol,
    interval: Interval,
    o: &WsOhlc,
    closed: bool,
) -> Result<KLine, String> {
    let start = timestamp(&o.interval_begin)?;
    let values = [o.open, o.high, o.low, o.close, o.vwap, o.volume];
    Ok(kline(symbol, interval, start, values, o.trades, closed))
}

pub(crate) fn trade(symbol: &Symbol, t: &WsTrade) -> Result<PublicTrade, String> {
    let taker_side = match t.side.as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        other => return Err(format!("unknown trade side {other:?}")),
    };
    Ok(PublicTrade {
        symbol: symbol.clone(),
        trade_id: TradeId::from(t.trade_id),
        price: Price::new(t.price),
        quantity: Quantity::new(t.qty),
        taker_side,
        traded_at: timestamp(&t.timestamp)?,
    })
}

/// Kraken's ticker is a rolling 24 hours, like arrakis's; it carries the
/// change instead of the open, and the VWAP instead of the quote volume.
pub(crate) fn ticker(symbol: &Symbol, t: &WsTicker, received: Timestamp) -> Result<Ticker, String> {
    let updated_at = match &t.timestamp {
        Some(ts) => timestamp(ts)?,
        None => received,
    };
    Ok(Ticker {
        symbol: symbol.clone(),
        open: Price::new(t.last - t.change),
        high: Price::new(t.high),
        low: Price::new(t.low),
        last: Price::new(t.last),
        volume: Quantity::new(t.volume),
        quote_volume: Amount::new(t.vwap * t.volume),
        trade_count: t.trades,
        window_start: updated_at - DAY,
        updated_at,
    })
}

/// An RFC 3339 time (`2026-12-21T17:19:39.618762Z`).
pub(crate) fn timestamp(text: &str) -> Result<Timestamp, String> {
    let ts: jiff::Timestamp = text
        .parse()
        .map_err(|e| format!("bad time {text:?}: {e}"))?;
    Ok(Timestamp::from_millis(ts.as_millisecond()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn pair() -> AssetPair {
        serde_json::from_str(
            r#"{"altname":"XBTUSD","wsname":"XBT/USD","base":"BTC","quote":"USD","pair_decimals":1,
                "lot_decimals":8,"ordermin":"0.00006","costmin":"0.5","tick_size":"0.1","status":"online"}"#,
        )
        .unwrap()
    }

    #[test]
    fn markets() {
        let m = market("BTC/USD", &pair()).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str()),
            ("BTCUSD", "BTC/USD")
        );
        assert_eq!(
            (m.tick_size.get(), m.step_size.get()),
            (dec!(0.1), dec!(0.00000001))
        );
        assert_eq!(
            (m.min_quantity.get(), m.min_notional.get()),
            (dec!(0.00006), dec!(0.5))
        );
        let mut halted = pair();
        halted.status = Some("cancel_only".into());
        assert!(market("BTC/USD", &halted).is_none());
    }

    #[test]
    fn intervals() {
        assert_eq!(interval_minutes(Interval::H4).unwrap(), 240);
        assert!(matches!(
            interval_minutes(Interval::M3),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn rest_klines_close_when_their_interval_ends() {
        let row = OhlcRow(
            60,
            dec!(1),
            dec!(3),
            dec!(0.5),
            dec!(2),
            dec!(1.5),
            dec!(4),
            7,
        );
        let s = Symbol::new("BTCUSD");
        let open = rest_kline(&s, Interval::M1, &row, Timestamp::from_millis(119_999));
        assert!(!open.closed);
        assert_eq!(
            (open.start_time.as_millis(), open.end_time.as_millis()),
            (60_000, 119_999)
        );
        assert_eq!((open.quote_volume.get(), open.trade_count), (dec!(6.0), 7));
        assert!(rest_kline(&s, Interval::M1, &row, Timestamp::from_millis(120_000)).closed);
    }

    #[test]
    fn tickers_derive_open_and_turnover() {
        let t: WsTicker = serde_json::from_str(
            r#"{"symbol":"BTC/USD","bid":45014.7,"bid_qty":0.01,"ask":45014.8,"ask_qty":1.8,
                "last":45014.7,"volume":4564.93155975,"vwap":45584.5,"low":44569.1,"high":46953.7,
                "change":-1748.1,"change_pct":-3.74,"trades":157004,"timestamp":"2026-12-21T17:19:39.618762Z"}"#,
        )
        .unwrap();
        let k = ticker(&Symbol::new("BTCUSD"), &t, Timestamp::from_millis(0)).unwrap();
        assert_eq!((k.open.get(), k.last.get()), (dec!(46762.8), dec!(45014.7)));
        assert_eq!(k.quote_volume.get(), dec!(45584.5) * dec!(4564.93155975));
        assert_eq!(k.updated_at.as_millis(), 1797873579618);
        assert_eq!(
            k.updated_at.as_millis() - k.window_start.as_millis(),
            86_400_000
        );
        assert_eq!(k.trade_count, 157004);
    }

    #[test]
    fn trades() {
        let t: WsTrade = serde_json::from_str(
            r#"{"symbol":"BTC/USD","side":"sell","price":45014.8,"qty":0.00052500,"ord_type":"limit",
                "trade_id":122802355,"timestamp":"2026-12-21T17:19:40.110259Z"}"#,
        )
        .unwrap();
        let p = trade(&Symbol::new("BTCUSD"), &t).unwrap();
        assert_eq!(
            (p.taker_side, p.quantity.get()),
            (Side::Sell, dec!(0.00052500))
        );
        assert_eq!(
            (p.trade_id.as_str(), p.traded_at.as_millis()),
            ("122802355", 1797873580110)
        );
    }
}
