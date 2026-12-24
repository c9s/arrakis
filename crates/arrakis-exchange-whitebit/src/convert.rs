//! Pure conversions between WhiteBIT wire structs and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Currency, ExchangeId, Interval, KLine, Market, MarketType, Price, PublicTrade,
    Quantity, Side, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::model::{KlineRow, MarketInfo, WsCandle, WsMarketStats, WsTrade};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// The REST name of an interval. WhiteBIT has every arrakis interval
/// (`1s` to `1w`, plus `10s`, `30s` and `1M` arrakis lacks), named alike.
pub(crate) fn interval_name(interval: Interval) -> &'static str {
    interval.as_str()
}

/// The WebSocket's interval: seconds.
pub(crate) fn interval_seconds(interval: Interval) -> u64 {
    interval.seconds()
}

/// The arrakis symbol of a market: base and quote concatenated (`BTC_USDT`
/// -> `BTCUSDT`).
pub(crate) fn symbol(m: &MarketInfo) -> Symbol {
    Symbol::new(format!("{}{}", m.stock, m.money))
}

/// Spot markets only: futures (`BTC_PERP`) share base and quote with spot,
/// so they would map to the same arrakis symbol.
pub(crate) fn is_spot(m: &MarketInfo) -> bool {
    m.kind == "spot"
}

/// `10^-decimals`.
fn step(decimals: &str) -> Decimal {
    let decimals: u32 = decimals.parse().unwrap_or(0);
    Decimal::new(1, decimals.min(28))
}

/// Trading rules of a tradable spot market; `None` for anything else.
pub(crate) fn market(m: &MarketInfo) -> Option<Market> {
    if !is_spot(m) || !m.trades_enabled {
        return None;
    }
    Some(Market {
        exchange: ExchangeId::Whitebit,
        market_type: MarketType::Spot,
        symbol: symbol(m),
        local_symbol: m.name.clone(),
        base_currency: Currency::new(&m.stock),
        quote_currency: Currency::new(&m.money),
        tick_size: Price::new(m.tick_size.unwrap_or_else(|| step(&m.money_prec))),
        step_size: Quantity::new(m.step_size.unwrap_or_else(|| step(&m.stock_prec))),
        min_price: Price::new(Decimal::ZERO),
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(m.min_amount),
        max_quantity: Quantity::new(Decimal::ZERO),
        min_notional: Amount::new(m.min_total),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// Seconds with a fraction to a timestamp (milliseconds, truncated).
pub(crate) fn seconds(s: Decimal) -> Result<Timestamp, String> {
    (s * Decimal::ONE_THOUSAND)
        .trunc()
        .to_i64()
        .map(Timestamp::from_millis)
        .ok_or_else(|| format!("bad time {s}"))
}

fn kline(
    symbol: &Symbol,
    interval: Interval,
    start_s: i64,
    [open, close, high, low, volume, deal]: [Decimal; 6],
    closed: bool,
) -> KLine {
    let start = Timestamp::from_millis(start_s * 1000);
    KLine {
        exchange: ExchangeId::Whitebit,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        close: Price::new(close),
        volume: Quantity::new(volume),
        quote_volume: Amount::new(deal),
        // WhiteBIT does not count trades.
        trade_count: 0,
        closed,
    }
}

/// A REST row. Closed once its interval has ended at `now`.
pub(crate) fn rest_kline(
    symbol: &Symbol,
    interval: Interval,
    r: &KlineRow,
    now: Timestamp,
) -> KLine {
    let mut k = kline(symbol, interval, r.0, [r.1, r.2, r.3, r.4, r.5, r.6], false);
    k.closed = k.end_time < now;
    k
}

pub(crate) fn ws_kline(symbol: &Symbol, interval: Interval, c: &WsCandle, closed: bool) -> KLine {
    kline(
        symbol,
        interval,
        c.0,
        [c.1, c.2, c.3, c.4, c.5, c.6],
        closed,
    )
}

pub(crate) fn trade(symbol: &Symbol, t: &WsTrade) -> Result<PublicTrade, String> {
    let taker_side = match t.side.as_str() {
        "buy" => Side::Buy,
        "sell" => Side::Sell,
        other => return Err(format!("unknown trade side {other:?}")),
    };
    Ok(PublicTrade {
        symbol: symbol.clone(),
        trade_id: TradeId::from(t.id),
        price: Price::new(t.price),
        quantity: Quantity::new(t.amount),
        taker_side,
        traded_at: seconds(t.time.0)?,
    })
}

/// WhiteBIT's statistics are a rolling 24 hours, like arrakis's, but carry
/// no time and no trade count: the window ends when they are received.
pub(crate) fn ticker(symbol: &Symbol, s: &WsMarketStats, received: Timestamp) -> Ticker {
    Ticker {
        symbol: symbol.clone(),
        open: Price::new(s.open),
        high: Price::new(s.high),
        low: Price::new(s.low),
        last: Price::new(s.last),
        volume: Quantity::new(s.volume),
        quote_volume: Amount::new(s.deal),
        trade_count: 0,
        window_start: received - DAY,
        updated_at: received,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn info() -> MarketInfo {
        serde_json::from_str(
            r#"{"name":"BTC_USDT","stock":"BTC","money":"USDT","stockPrec":"6","moneyPrec":"2","feePrec":"6",
                "makerFee":"0.1","takerFee":"0.1","minAmount":"0.00001","minTotal":"1","tradesEnabled":true,
                "type":"spot","isCollateral":true,"maxTotal":"10000000","delistedAt":null,
                "tickSize":"0.01","stepSize":"0.000001"}"#,
        )
        .unwrap()
    }

    #[test]
    fn markets() {
        let m = market(&info()).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str()),
            ("BTCUSDT", "BTC_USDT")
        );
        assert_eq!(
            (m.tick_size.get(), m.step_size.get()),
            (dec!(0.01), dec!(0.000001))
        );
        assert_eq!(
            (m.min_quantity.get(), m.min_notional.get()),
            (dec!(0.00001), dec!(1))
        );
        // Without tickSize / stepSize: the precisions.
        let mut bare = info();
        (bare.tick_size, bare.step_size) = (None, None);
        let m = market(&bare).unwrap();
        assert_eq!(
            (m.tick_size.get(), m.step_size.get()),
            (dec!(0.01), dec!(0.000001))
        );
        let mut halted = info();
        halted.trades_enabled = false;
        assert!(market(&halted).is_none());
        let mut perp = info();
        perp.kind = "futures".into();
        assert!(market(&perp).is_none());
    }

    #[test]
    fn intervals() {
        assert_eq!(interval_name(Interval::H4), "4h");
        assert_eq!(interval_name(Interval::W1), "1w");
        assert_eq!(interval_seconds(Interval::D3), 259_200);
        assert_eq!(interval_seconds(Interval::S1), 1);
    }

    #[test]
    fn rest_klines_close_when_their_interval_ends() {
        let row = KlineRow(60, dec!(1), dec!(2), dec!(3), dec!(0.5), dec!(4), dec!(6));
        let s = Symbol::new("BTCUSDT");
        let open = rest_kline(&s, Interval::M1, &row, Timestamp::from_millis(119_999));
        assert!(!open.closed);
        assert_eq!(
            (open.start_time.as_millis(), open.end_time.as_millis()),
            (60_000, 119_999)
        );
        assert_eq!(
            (
                open.open.get(),
                open.close.get(),
                open.high.get(),
                open.low.get()
            ),
            (dec!(1), dec!(2), dec!(3), dec!(0.5))
        );
        assert_eq!(
            (open.volume.get(), open.quote_volume.get()),
            (dec!(4), dec!(6))
        );
        assert!(rest_kline(&s, Interval::M1, &row, Timestamp::from_millis(120_000)).closed);
    }

    #[test]
    fn trades() {
        let t: WsTrade = serde_json::from_str(
            r#"{"id":25387043228,"time":1798124533.381959,"price":"49062.09","amount":"0.034383","type":"sell","rpi":false}"#,
        )
        .unwrap();
        let p = trade(&Symbol::new("BTCUSDT"), &t).unwrap();
        assert_eq!(
            (p.taker_side, p.quantity.get()),
            (Side::Sell, dec!(0.034383))
        );
        assert_eq!(
            (p.trade_id.as_str(), p.traded_at.as_millis()),
            ("25387043228", 1798124533381)
        );
    }

    #[test]
    fn tickers() {
        let s: WsMarketStats = serde_json::from_str(
            r#"{"open":"46827.73","close":"49062.09","high":"49174.21","low":"46132.31","volume":"4876.778846",
                "deal":"232210452.85274986","last":"49062.09","period":86400}"#,
        )
        .unwrap();
        let t = ticker(
            &Symbol::new("BTCUSDT"),
            &s,
            Timestamp::from_millis(86_400_005),
        );
        assert_eq!(
            (t.open.get(), t.last.get()),
            (dec!(46827.73), dec!(49062.09))
        );
        assert_eq!(
            (t.volume.get(), t.quote_volume.get()),
            (dec!(4876.778846), dec!(232210452.85274986))
        );
        assert_eq!(
            (t.window_start.as_millis(), t.updated_at.as_millis()),
            (5, 86_400_005)
        );
    }
}
