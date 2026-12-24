//! Pure conversions between Bullish wire structs and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Currency, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Price,
    PriceLevel, PublicTrade, Quantity, Side, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::Decimal;

use crate::model::{Candle, MarketInfo, Tick, Trade};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Bullish's `timeBucket` of a candle interval: 1m, 5m, 30m, 1h, 6h, 12h
/// and 1d, nothing else (`3m` is refused as "not a valid time bucket").
/// Days start at 00:00 UTC.
pub(crate) fn time_bucket(interval: Interval) -> Result<&'static str, ExchangeError> {
    Ok(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1d",
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "Bullish has no {} candles",
                other.as_str()
            )));
        }
    })
}

/// Whether `m` is a spot market named base + quote (`BTCUSD`). Leaves out
/// perpetuals (`BTC-USDC-PERP`), dated futures and options.
pub(crate) fn is_spot(m: &MarketInfo) -> bool {
    m.market_type == "SPOT" && m.symbol == format!("{}{}", m.base_symbol, m.quote_symbol)
}

/// Trading rules of an enabled spot market; `None` for anything else.
/// Bullish names spot markets as arrakis does, so the symbol is unchanged.
/// It states no minimum notional (zero).
pub(crate) fn market(m: &MarketInfo) -> Option<Market> {
    if !is_spot(m) || !m.market_enabled {
        return None;
    }
    Some(Market {
        exchange: ExchangeId::Bullish,
        market_type: MarketType::Spot,
        symbol: Symbol::new(&m.symbol),
        local_symbol: m.symbol.clone(),
        base_currency: Currency::new(&m.base_symbol),
        quote_currency: Currency::new(&m.quote_symbol),
        tick_size: Price::new(m.tick_size.normalize()),
        step_size: Quantity::new(Decimal::new(1, m.quantity_precision.min(28))),
        min_price: Price::new(Decimal::ZERO),
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(m.min_quantity_limit.normalize()),
        max_quantity: Quantity::new(m.max_quantity_limit.normalize()),
        min_notional: Amount::new(Decimal::ZERO),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// A REST candle, closed once its interval has ended at `now`. Bullish
/// sends neither the quote volume nor the trade count: the quote volume is
/// estimated as close × volume (as for MAX and Crypto.com), the trade count
/// is 0. The stream's candles, built from trades, have both exactly.
pub(crate) fn rest_kline(symbol: &Symbol, interval: Interval, c: &Candle, now: Timestamp) -> KLine {
    let start = Timestamp::from_millis(c.created_at_timestamp);
    let end_time = start + interval.duration() - Duration::from_millis(1);
    KLine {
        exchange: ExchangeId::Bullish,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time,
        open: Price::new(c.open),
        high: Price::new(c.high),
        low: Price::new(c.low),
        close: Price::new(c.close),
        volume: Quantity::new(c.volume),
        quote_volume: Amount::new(c.close * c.volume),
        trade_count: 0,
        closed: end_time < now,
    }
}

pub(crate) fn side(side: &str) -> Result<Side, String> {
    match side {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        other => Err(format!("unknown trade side {other:?}")),
    }
}

/// A public trade; Bullish's `side` is the taker's.
pub(crate) fn trade(symbol: &Symbol, t: &Trade) -> Result<PublicTrade, String> {
    Ok(PublicTrade {
        symbol: symbol.clone(),
        trade_id: TradeId::new(&t.trade_id),
        price: Price::new(t.price),
        quantity: Quantity::new(t.quantity),
        taker_side: side(&t.side)?,
        traded_at: Timestamp::from_millis(t.created_at_timestamp),
    })
}

/// Bullish's tick is a rolling 24 hours, like arrakis's (its open moves
/// with time and matches the 1m candle 24 hours back), recomputed every
/// 2 s. A market without trades in the window has null prices: `None`.
/// No trade count.
pub(crate) fn ticker(symbol: &Symbol, t: &Tick) -> Option<Ticker> {
    let (open, high, low, last) = (t.open?, t.high?, t.low?, t.last?);
    let updated_at = Timestamp::from_millis(t.created_at_timestamp);
    Some(Ticker {
        symbol: symbol.clone(),
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        last: Price::new(last),
        volume: Quantity::new(t.base_volume.unwrap_or_default()),
        quote_volume: Amount::new(t.quote_volume.unwrap_or_default()),
        trade_count: 0,
        window_start: updated_at - DAY,
        updated_at,
    })
}

/// Price levels from Bullish's flat `[price, quantity, price, quantity,
/// ...]` array, in the order sent.
pub(crate) fn levels(flat: &[Decimal]) -> Result<Vec<PriceLevel>, String> {
    if !flat.len().is_multiple_of(2) {
        return Err(format!("odd book array length {}", flat.len()));
    }
    Ok(flat
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pq| PriceLevel {
            price: Price::new(pq[0]),
            quantity: Quantity::new(pq[1]),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn markets() -> Vec<MarketInfo> {
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/testdata/markets.json"
        ))
        .unwrap();
        serde_json::from_str(&text).unwrap()
    }

    #[test]
    fn spot_markets_only() {
        let all = markets();
        let spot: Vec<Market> = all.iter().filter_map(market).collect();
        let names: Vec<&str> = spot.iter().map(|m| m.symbol.as_str()).collect();
        // USDCUSD is listed but disabled; the derivatives are left out.
        assert_eq!(names, ["BTCUSD", "BTCUSDC", "USDUSDC", "XRPUSD"]);
        let btc = &spot[0];
        assert_eq!(
            (
                btc.local_symbol.as_str(),
                btc.base_currency.as_str(),
                btc.quote_currency.as_str()
            ),
            ("BTCUSD", "BTC", "USD")
        );
        assert_eq!(
            (
                btc.tick_size.get(),
                btc.step_size.get(),
                btc.min_quantity.get(),
                btc.max_quantity.get()
            ),
            (dec!(0.1), dec!(0.00000001), dec!(0.0001), dec!(100))
        );
    }

    #[test]
    fn time_buckets() {
        assert_eq!(time_bucket(Interval::M1).unwrap(), "1m");
        assert_eq!(time_bucket(Interval::D1).unwrap(), "1d");
        assert!(matches!(
            time_bucket(Interval::M15),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn rest_klines_close_when_their_interval_ends() {
        let c: Candle = serde_json::from_str(
            r#"{"open":"49496.4014","high":"49501.7132","low":"49447.9000","close":"49448.8969","volume":"2.71857265","otcVolume":"0.00000000","createdAtTimestamp":"1798135260000","createdAtDatetime":"2026-12-24T18:01:00.000Z","publishedAtTimestamp":"1798135265071"}"#,
        )
        .unwrap();
        let sym = Symbol::new("BTCUSD");
        let k = rest_kline(
            &sym,
            Interval::M1,
            &c,
            Timestamp::from_millis(1_798_135_320_000),
        );
        assert!(k.closed);
        assert_eq!(k.end_time.as_millis(), 1_798_135_319_999);
        assert_eq!(k.quote_volume.get(), dec!(49448.8969) * dec!(2.71857265));
        let forming = rest_kline(
            &sym,
            Interval::M1,
            &c,
            Timestamp::from_millis(1_798_135_300_000),
        );
        assert!(!forming.closed);
    }

    #[test]
    fn tickers_need_prices() {
        let t: Tick = serde_json::from_str(
            r#"{"askVolume":"0.00205044","average":"48109.3086","baseVolume":"1981.46165193","bestAsk":"49376.6000","bestBid":"49376.5000","change":"2531.5595","close":"49375.0884","createdAtTimestamp":"1798135386707","publishedAtTimestamp":"1798135388613","high":"49914.5933","last":"49375.0884","low":"46788.3000","open":"46843.5289","percentage":"5.40","quoteVolume":"95652360.3245","symbol":"BTCUSD","type":"ticker"}"#,
        )
        .unwrap();
        let k = ticker(&Symbol::new("BTCUSD"), &t).unwrap();
        assert_eq!(
            (
                k.open.get(),
                k.last.get(),
                k.volume.get(),
                k.quote_volume.get()
            ),
            (
                dec!(46843.5289),
                dec!(49375.0884),
                dec!(1981.46165193),
                dec!(95652360.3245)
            )
        );
        assert_eq!(
            k.updated_at.as_millis() - k.window_start.as_millis(),
            86_400_000
        );
        let dead: Tick = serde_json::from_str(
            r#"{"askVolume":null,"average":null,"baseVolume":"0.000000","change":"0.0000","close":null,"createdAtTimestamp":"1798132534316","high":null,"last":"1.5098","low":null,"open":null,"quoteVolume":"0.0000","symbol":"XRPUSD"}"#,
        )
        .unwrap();
        assert!(ticker(&Symbol::new("XRPUSD"), &dead).is_none());
    }

    #[test]
    fn flat_levels() {
        let l = levels(&[dec!(1.5), dec!(2), dec!(1.4), dec!(3)]).unwrap();
        assert_eq!(l.len(), 2);
        assert_eq!(
            (l[1].price.get(), l[1].quantity.get()),
            (dec!(1.4), dec!(3))
        );
        assert!(levels(&[dec!(1)]).is_err());
    }
}
