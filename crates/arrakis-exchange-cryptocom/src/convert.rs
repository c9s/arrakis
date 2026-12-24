//! Pure conversions between Crypto.com wire structs and arrakis types.

use std::time::Duration;

use arrakis_types::{
    Amount, Currency, ExchangeError, ExchangeId, Interval, KLine, Market, MarketType, Price,
    PublicTrade, Quantity, Side, Symbol, Ticker, Timestamp, TradeId,
};
use rust_decimal::{Decimal, RoundingStrategy};

use crate::model::{Candle, Instrument, WsTicker, WsTrade};

const DAY: Duration = Duration::from_secs(24 * 60 * 60);

/// Crypto.com's name of a candle interval, the same in REST and the
/// `candlestick` channel. `6h` is not in the docs' list but both serve it;
/// the docs' `14D` and `1M` have no arrakis interval.
pub(crate) fn timeframe(interval: Interval) -> Result<&'static str, ExchangeError> {
    Ok(match interval {
        Interval::M1 => "1m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1h",
        Interval::H2 => "2h",
        Interval::H4 => "4h",
        Interval::H6 => "6h",
        Interval::H12 => "12h",
        Interval::D1 => "1D",
        // Weeks start on Monday 00:00 UTC, as arrakis's do.
        Interval::W1 => "7D",
        other => {
            return Err(ExchangeError::Unsupported(format!(
                "Crypto.com has no {} candles",
                other.as_str()
            )));
        }
    })
}

/// Whether `instrument` is a spot pair named `BASE_QUOTE`. Leaves out
/// derivatives (`BTCUSD-PERP`) and odd listings such as `SHIB_BTC@OEX_HK`,
/// whose arrakis symbol would clash with the plain pair's.
pub(crate) fn is_spot(instrument: &Instrument) -> bool {
    instrument.inst_type == "CCY_PAIR"
        && instrument.symbol == format!("{}_{}", instrument.base_ccy, instrument.quote_ccy)
}

/// The arrakis symbol of a pair: base and quote concatenated (`BTC_USDT`
/// -> `BTCUSDT`).
pub(crate) fn symbol(instrument: &Instrument) -> Symbol {
    Symbol::new(format!("{}{}", instrument.base_ccy, instrument.quote_ccy))
}

/// Trading rules of a tradable spot pair; `None` for anything else. The
/// instrument list has no minimum order size or value: the minimum
/// quantity is one quantity step, the minimum notional unknown (zero).
pub(crate) fn market(instrument: &Instrument) -> Option<Market> {
    if !is_spot(instrument) || !instrument.tradable {
        return None;
    }
    Some(Market {
        exchange: ExchangeId::CryptoCom,
        market_type: MarketType::Spot,
        symbol: symbol(instrument),
        local_symbol: instrument.symbol.clone(),
        base_currency: Currency::new(&instrument.base_ccy),
        quote_currency: Currency::new(&instrument.quote_ccy),
        tick_size: Price::new(instrument.price_tick_size),
        step_size: Quantity::new(instrument.qty_tick_size),
        min_price: Price::new(Decimal::ZERO),
        max_price: Price::new(Decimal::ZERO),
        min_quantity: Quantity::new(instrument.qty_tick_size),
        max_quantity: Quantity::new(Decimal::ZERO),
        min_notional: Amount::new(Decimal::ZERO),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// A candle. Crypto.com sends neither the quote volume nor the trade
/// count: the quote volume is estimated as close × volume (as for MAX and
/// Bitfinex), the trade count is 0.
pub(crate) fn kline(symbol: &Symbol, interval: Interval, c: &Candle, closed: bool) -> KLine {
    let start = Timestamp::from_millis(c.t);
    KLine {
        exchange: ExchangeId::CryptoCom,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(c.o),
        high: Price::new(c.h),
        low: Price::new(c.l),
        close: Price::new(c.c),
        volume: Quantity::new(c.v),
        quote_volume: Amount::new(c.c * c.v),
        trade_count: 0,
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
    let taker_side = match t.s.as_str() {
        "BUY" | "buy" => Side::Buy,
        "SELL" | "sell" => Side::Sell,
        other => return Err(format!("unknown trade side {other:?}")),
    };
    Ok(PublicTrade {
        symbol: symbol.clone(),
        trade_id: TradeId::new(&t.d),
        price: Price::new(t.p),
        quantity: Quantity::new(t.q),
        taker_side,
        traded_at: Timestamp::from_millis(t.t),
    })
}

/// Quotes whose value Crypto.com's `vv` (24-hour traded value in USD) is.
fn usd_quoted(quote: &str) -> bool {
    matches!(quote, "USD" | "USDT" | "USDC")
}

/// Crypto.com's ticker is a rolling 24 hours, like arrakis's. It carries
/// the change as a fraction of the open, rounded to four decimals, not the
/// open: the open is `last / (1 + change)` at the pair's price precision,
/// so it is off by up to 0.005%. The traded value `vv` is in USD: it is the
/// quote volume for USD, USDT and USDC pairs, and unknown (0) for others.
/// No trades in the window (no last price): `None`.
pub(crate) fn ticker(
    symbol: &Symbol,
    quote: &str,
    price_decimals: u32,
    t: &WsTicker,
) -> Option<Ticker> {
    let (last, high, low) = (t.a?, t.h?, t.l?);
    let divisor = Decimal::ONE + t.c.unwrap_or_default();
    let open = Some(divisor)
        .filter(|d| d.is_sign_positive() && !d.is_zero())
        .and_then(|d| last.checked_div(d))
        .map_or(last, |o| {
            o.round_dp_with_strategy(price_decimals, RoundingStrategy::MidpointNearestEven)
        });
    let updated_at = Timestamp::from_millis(t.t);
    Some(Ticker {
        symbol: symbol.clone(),
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        last: Price::new(last),
        volume: Quantity::new(t.v),
        quote_volume: Amount::new(if usd_quoted(quote) {
            t.vv
        } else {
            Decimal::ZERO
        }),
        trade_count: 0,
        window_start: updated_at - DAY,
        updated_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn instrument(json: &str) -> Instrument {
        serde_json::from_str(json).unwrap()
    }

    const BTC_USDT: &str = r#"{"symbol":"BTC_USDT","inst_type":"CCY_PAIR","display_name":"BTC/USDT","base_ccy":"BTC","quote_ccy":"USDT","quote_decimals":2,"quantity_decimals":5,"price_tick_size":"0.01","qty_tick_size":"0.00001","max_leverage":"50","tradable":true,"expiry_timestamp_ms":0,"beta_product":false,"product_type":"DIGITAL_CURRENCIES","margin_buy_enabled":true,"margin_sell_enabled":true}"#;

    #[test]
    fn markets() {
        let m = market(&instrument(BTC_USDT)).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str(), m.exchange),
            ("BTCUSDT", "BTC_USDT", ExchangeId::CryptoCom)
        );
        assert_eq!(
            (m.tick_size.get(), m.step_size.get(), m.min_quantity.get()),
            (dec!(0.01), dec!(0.00001), dec!(0.00001))
        );
        let perp = instrument(
            r#"{"symbol":"BTCUSD-PERP","inst_type":"PERPETUAL_SWAP","base_ccy":"BTC","quote_ccy":"USD","quote_decimals":1,"price_tick_size":"0.1","qty_tick_size":"0.0001","tradable":true}"#,
        );
        assert!(market(&perp).is_none());
        let odd = instrument(
            r#"{"symbol":"SHIB_BTC@OEX_HK","inst_type":"CCY_PAIR","base_ccy":"SHIB","quote_ccy":"BTC","quote_decimals":13,"price_tick_size":"0.0000000000001","qty_tick_size":"1","tradable":true}"#,
        );
        assert!(market(&odd).is_none());
        let mut halted = instrument(BTC_USDT);
        halted.tradable = false;
        assert!(market(&halted).is_none());
    }

    #[test]
    fn timeframes() {
        assert_eq!(timeframe(Interval::D1).unwrap(), "1D");
        assert_eq!(timeframe(Interval::W1).unwrap(), "7D");
        assert!(matches!(
            timeframe(Interval::M3),
            Err(ExchangeError::Unsupported(_))
        ));
    }

    #[test]
    fn rest_klines_close_when_their_interval_ends() {
        let c: Candle =
            serde_json::from_str(r#"{"o":"1","h":"3","l":"0.5","c":"2","v":"4","t":60000}"#)
                .unwrap();
        let s = Symbol::new("BTCUSDT");
        let open = rest_kline(&s, Interval::M1, &c, Timestamp::from_millis(119_999));
        assert!(!open.closed);
        assert_eq!(
            (open.start_time.as_millis(), open.end_time.as_millis()),
            (60_000, 119_999)
        );
        assert_eq!((open.quote_volume.get(), open.trade_count), (dec!(8), 0));
        assert!(rest_kline(&s, Interval::M1, &c, Timestamp::from_millis(120_000)).closed);
    }

    fn ws_ticker(json: &str) -> WsTicker {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn tickers_derive_the_open_from_the_change_ratio() {
        let t = ws_ticker(
            r#"{"h":"49352.56","l":"46127.28","a":"49225.79","c":"0.0528","b":"49216.72","k":"49219.84","i":"BTC_USDT","v":"574.0142","vv":"27276520.06","oi":"0","t":1798124648477}"#,
        );
        let k = ticker(&Symbol::new("BTCUSDT"), "USDT", 2, &t).unwrap();
        // 49225.79 / 1.0528
        assert_eq!(
            (k.open.get(), k.last.get()),
            (dec!(46757.02), dec!(49225.79))
        );
        assert_eq!(
            (k.high.get(), k.low.get(), k.volume.get()),
            (dec!(49352.56), dec!(46127.28), dec!(574.0142))
        );
        assert_eq!(k.quote_volume.get(), dec!(27276520.06));
        assert_eq!(k.updated_at.as_millis(), 1798124648477);
        assert_eq!(
            k.updated_at.as_millis() - k.window_start.as_millis(),
            86_400_000
        );
        assert_eq!(k.trade_count, 0);
    }

    #[test]
    fn tickers_of_other_quotes_have_no_quote_volume() {
        let t = ws_ticker(
            r#"{"i":"CRO_BTC","h":"0.0000006944","l":"0.0000006713","a":"0.0000006727","v":"6697594","vv":"217081.41","c":"-0.0256","t":1798124646730}"#,
        );
        let k = ticker(&Symbol::new("CROBTC"), "BTC", 10, &t).unwrap();
        assert_eq!(k.quote_volume.get(), dec!(0));
        assert_eq!(k.open.get(), dec!(0.0000006904));
    }

    #[test]
    fn tickers_without_trades_are_skipped() {
        let t = ws_ticker(
            r#"{"i":"X_USD","h":null,"l":null,"a":null,"c":null,"v":"0","vv":"0","t":1}"#,
        );
        assert!(ticker(&Symbol::new("XUSD"), "USD", 2, &t).is_none());
    }

    #[test]
    fn trades() {
        let t: WsTrade = serde_json::from_str(
            r#"{"d":"1798124634870914229","t":1798124634870,"p":"49325.31","q":"0.05910","s":"SELL","i":"BTC_USDT","m":"4611686018703834972"}"#,
        )
        .unwrap();
        let p = trade(&Symbol::new("BTCUSDT"), &t).unwrap();
        assert_eq!(
            (p.taker_side, p.price.get(), p.quantity.get()),
            (Side::Sell, dec!(49325.31), dec!(0.05910))
        );
        assert_eq!(
            (p.trade_id.as_str(), p.traded_at.as_millis()),
            ("1798124634870914229", 1798124634870)
        );
    }
}
