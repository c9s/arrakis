//! Conversions between OKX wire formats and arrakis types.

use std::str::FromStr;
use std::time::Duration;

use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, Quantity,
    Side, SubmitOrder, Symbol, Ticker, TimeInForce, Timestamp, Trade, TradeId,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::model::{BalanceDetail, Instrument, OrderAck, OrderDetail, WsTicker};

type Result<T> = std::result::Result<T, ExchangeError>;

fn bad(what: impl std::fmt::Display) -> ExchangeError {
    ExchangeError::Other(format!("unexpected OKX data: {what}"))
}

fn unsupported<T>(what: &str) -> Result<T> {
    Err(ExchangeError::Unsupported(format!("OKX: {what}")))
}

/// `BTC-USDT` -> `BTCUSDT`.
pub fn symbol(inst_id: &str) -> Symbol {
    Symbol::new(inst_id.replace('-', ""))
}

fn currency(ccy: &str) -> Currency {
    Currency::new(ccy.to_ascii_uppercase())
}

/// The instrument list for a market type: `SPOT` lists every spot pair,
/// `MARGIN` the ones that can be traded on margin.
pub fn inst_type(market_type: MarketType) -> &'static str {
    if market_type.is_margin() {
        "MARGIN"
    } else {
        "SPOT"
    }
}

pub fn market(info: &Instrument, market_type: MarketType) -> Option<Market> {
    if info.state != "live" || info.inst_type != inst_type(market_type) {
        return None;
    }
    let max = Decimal::from(1_000_000_000);
    Some(Market {
        exchange: ExchangeId::Okx,
        market_type,
        symbol: symbol(&info.inst_id),
        local_symbol: info.inst_id.clone(),
        base_currency: currency(&info.base_ccy),
        quote_currency: currency(&info.quote_ccy),
        tick_size: Price::new(info.tick_sz),
        step_size: Quantity::new(info.lot_sz),
        min_price: Price::new(info.tick_sz),
        max_price: Price::new(max),
        min_quantity: Quantity::new(info.min_sz.max(info.lot_sz)),
        max_quantity: Quantity::new(info.max_lmt_sz.unwrap_or(max)),
        // OKX has no minimum notional for spot, only a minimum size.
        min_notional: Amount::new(Decimal::ZERO),
        contract_value: Quantity::new(Decimal::ONE),
        price_band: None,
    })
}

/// OKX bar names. From 6h up, OKX defaults to Hong Kong time; the `utc`
/// variants align with arrakis' UTC intervals.
pub fn bar(interval: Interval) -> Result<&'static str> {
    Ok(match interval {
        Interval::S1 => "1s",
        Interval::M1 => "1m",
        Interval::M3 => "3m",
        Interval::M5 => "5m",
        Interval::M15 => "15m",
        Interval::M30 => "30m",
        Interval::H1 => "1H",
        Interval::H2 => "2H",
        Interval::H4 => "4H",
        Interval::H6 => "6Hutc",
        Interval::H12 => "12Hutc",
        Interval::D1 => "1Dutc",
        Interval::D3 => "3Dutc",
        Interval::W1 => "1Wutc",
        other => return unsupported(&format!("no {other} klines")),
    })
}

/// Inverse of [`bar`], for `candle<bar>` channel names.
pub fn interval_of_bar(bar_name: &str) -> Option<Interval> {
    Interval::ALL
        .into_iter()
        .find(|&i| bar(i).is_ok_and(|b| b == bar_name))
}

fn decimal(s: &str) -> Result<Decimal> {
    Decimal::from_str(s)
        .or_else(|_| Decimal::from_scientific(s))
        .map_err(|e| bad(format!("number {s:?}: {e}")))
}

/// A candle row, from REST or the `candle*` channels.
pub fn kline(symbol: &Symbol, interval: Interval, row: &[String]) -> Result<KLine> {
    let [ts, open, high, low, close, volume, vol_ccy, rest @ ..] = row else {
        return Err(bad(format!("candle row {row:?}")));
    };
    // `volCcyQuote` (index 7) is the quote volume; older rows stop at
    // `volCcy`, which is also in quote currency for spot.
    let (quote_volume, confirm) = match rest {
        [quote, confirm, ..] => (quote, Some(confirm)),
        [confirm] => (vol_ccy, Some(confirm)),
        [] => (vol_ccy, None),
    };
    let start = Timestamp::from_millis(ts.parse().map_err(|_| bad(format!("time {ts:?}")))?);
    Ok(KLine {
        exchange: ExchangeId::Okx,
        symbol: symbol.clone(),
        interval,
        start_time: start,
        end_time: start + interval.duration() - Duration::from_millis(1),
        open: Price::new(decimal(open)?),
        high: Price::new(decimal(high)?),
        low: Price::new(decimal(low)?),
        close: Price::new(decimal(close)?),
        volume: Quantity::new(decimal(volume)?),
        quote_volume: Amount::new(decimal(quote_volume)?),
        trade_count: 0,
        closed: confirm.is_some_and(|c| c == "1"),
    })
}

/// A 24-hour ticker. OKX's window is the rolling 24 hours up to `ts`;
/// `vol24h` is in base currency and `volCcy24h` in quote currency for
/// spot. OKX sends no trade count.
pub fn ticker(t: &WsTicker) -> Ticker {
    let updated_at = Timestamp::from_millis(t.ts);
    Ticker {
        symbol: symbol(&t.inst_id),
        open: Price::new(t.open24h),
        high: Price::new(t.high24h),
        low: Price::new(t.low24h),
        last: Price::new(t.last),
        volume: Quantity::new(t.vol24h),
        quote_volume: Amount::new(t.vol_ccy24h),
        trade_count: 0,
        window_start: updated_at - Duration::from_secs(24 * 3600),
        updated_at,
    }
}

pub fn balance(d: &BalanceDetail) -> Balance {
    let available = d
        .avail_bal
        .or(d.avail_eq)
        .unwrap_or(d.cash_bal - d.frozen_bal);
    Balance {
        currency: currency(&d.ccy),
        available,
        locked: d.frozen_bal,
        // An account borrows in one of the two ways, never both.
        borrowed: d.liab.abs().max(d.cross_liab.abs()),
        interest: d.interest.abs(),
    }
}

pub fn side(s: &str) -> Result<Side> {
    match s {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        other => Err(bad(format!("side {other:?}"))),
    }
}

fn side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "buy",
        Side::Sell => "sell",
    }
}

pub fn status(state: &str) -> Result<OrderStatus> {
    Ok(match state {
        "live" => OrderStatus::New,
        "partially_filled" => OrderStatus::PartiallyFilled,
        "filled" => OrderStatus::Filled,
        // Canceled by the user, or by market maker protection; fills are kept.
        "canceled" | "mmp_canceled" => OrderStatus::Canceled,
        other => return Err(bad(format!("order state {other:?}"))),
    })
}

pub fn order_kind(ord_type: &str, px: Option<Decimal>) -> Result<OrderKind> {
    let limit = |time_in_force, post_only| {
        let price = px.ok_or_else(|| bad(format!("{ord_type} order without price")))?;
        Ok(OrderKind::Limit {
            price: Price::new(price),
            time_in_force,
            post_only,
        })
    };
    match ord_type {
        "market" => Ok(OrderKind::Market),
        "limit" => limit(TimeInForce::Gtc, false),
        "post_only" => limit(TimeInForce::Gtc, true),
        "ioc" => limit(TimeInForce::Ioc, false),
        "fok" => limit(TimeInForce::Fok, false),
        other => Err(bad(format!("order type {other:?}"))),
    }
}

/// The base quantity of an order. A spot market buy sized in quote
/// currency (`tgtCcy=quote_ccy`, OKX's default, so orders placed outside
/// arrakis) has no base size: what executed is all that is known.
fn base_quantity(o: &OrderDetail) -> Decimal {
    if o.ord_type == "market" && o.side == "buy" && o.tgt_ccy == "quote_ccy" {
        o.acc_fill_sz
    } else {
        o.sz
    }
}

fn client_order_id(s: &str) -> Option<ClientOrderId> {
    (!s.is_empty()).then(|| ClientOrderId::new(s))
}

pub fn order(o: &OrderDetail, market_type: MarketType) -> Result<Order> {
    Ok(Order {
        exchange: ExchangeId::Okx,
        market_type,
        order_id: OrderId::new(&o.ord_id),
        client_order_id: client_order_id(&o.cl_ord_id),
        symbol: symbol(&o.inst_id),
        side: side(&o.side)?,
        kind: order_kind(&o.ord_type, o.px)?,
        quantity: Quantity::new(base_quantity(o)),
        executed_quantity: Quantity::new(o.acc_fill_sz),
        status: status(&o.state)?,
        reduce_only: o.reduce_only == "true",
        created_at: Timestamp::from_millis(o.c_time),
        updated_at: Timestamp::from_millis(o.u_time.max(o.c_time)),
    })
}

/// The fill an `orders` channel push reports, if it reports one.
pub fn fill(o: &OrderDetail, market_type: MarketType) -> Option<Result<Trade>> {
    if o.trade_id.is_empty() {
        return None;
    }
    let side = match side(&o.side) {
        Ok(side) => side,
        Err(e) => return Some(Err(e)),
    };
    let price = Price::new(o.fill_px);
    let quantity = Quantity::new(o.fill_sz);
    Some(Ok(Trade {
        exchange: ExchangeId::Okx,
        market_type,
        trade_id: TradeId::new(&o.trade_id),
        order_id: OrderId::new(&o.ord_id),
        client_order_id: client_order_id(&o.cl_ord_id),
        symbol: symbol(&o.inst_id),
        side,
        price,
        quantity,
        quote_quantity: price * quantity,
        is_maker: o.exec_type == "M",
        // OKX reports a charge as negative; arrakis fees are positive
        // charges, so a rebate comes out negative.
        fee: -o.fill_fee,
        fee_currency: currency(&o.fill_fee_ccy),
        traded_at: Timestamp::from_millis(if o.fill_time > 0 {
            o.fill_time
        } else {
            o.u_time
        }),
    }))
}

/// OKX client order ids and tags: 1 to `max` ASCII letters and digits.
fn check_id(what: &str, id: &str, max: usize) -> Result<()> {
    if id.is_empty() || id.len() > max || !id.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return Err(ExchangeError::Rejected {
            code: None,
            message: format!("OKX {what} must be 1 to {max} ASCII letters or digits: {id:?}"),
        });
    }
    Ok(())
}

fn number(d: Decimal) -> String {
    d.normalize().to_string()
}

/// The JSON body of `POST /api/v5/trade/order`.
pub fn submit_body(order: &SubmitOrder, inst_id: &str, market_type: MarketType) -> Result<Value> {
    let margin = match market_type {
        MarketType::Spot => false,
        MarketType::Margin { isolated: false } => true,
        other => return unsupported(&format!("{other:?} orders")),
    };
    if order.margin_side_effect != MarginSideEffect::None {
        return unsupported(
            "explicit borrow / repay on orders (cross margin borrows per the account's auto-borrow setting)",
        );
    }
    if order.reduce_only && !margin {
        return unsupported("reduce-only spot orders");
    }
    let (ord_type, price) = match order.kind {
        OrderKind::Market if margin && order.side == Side::Buy => {
            // Margin market buys are sized in quote currency and refuse
            // `tgtCcy`; converting at a guessed price would not be the
            // quantity asked for.
            return unsupported("margin market buys (sized in quote currency); use an IOC limit");
        }
        OrderKind::Market => ("market", None),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => match (time_in_force, post_only) {
            (TimeInForce::Gtc, true) => ("post_only", Some(price)),
            (_, true) => return unsupported("post-only orders that are IOC or FOK"),
            (TimeInForce::Gtc, false) => ("limit", Some(price)),
            (TimeInForce::Ioc, false) => ("ioc", Some(price)),
            (TimeInForce::Fok, false) => ("fok", Some(price)),
        },
        OrderKind::StopMarket { .. }
        | OrderKind::StopLimit { .. }
        | OrderKind::TakeProfitMarket { .. }
        | OrderKind::TakeProfitLimit { .. } => {
            return unsupported("trigger orders (OKX algo orders are not implemented)");
        }
    };
    let mut body = json!({
        "instId": inst_id,
        "tdMode": if margin { "cross" } else { "cash" },
        "side": side_str(order.side),
        "ordType": ord_type,
        "sz": number(order.quantity.get()),
    });
    if let Some(price) = price {
        body["px"] = json!(number(price.get()));
    }
    if ord_type == "market" && !margin {
        // Spot market orders default to quote-sized buys.
        body["tgtCcy"] = json!("base_ccy");
    }
    if order.reduce_only {
        body["reduceOnly"] = json!(true);
    }
    if let Some(id) = &order.client_order_id {
        check_id("client order ids", id.as_str(), 32)?;
        body["clOrdId"] = json!(id.as_str());
    }
    if let Some(tag) = &order.tag {
        check_id("order tags", tag, 16)?;
        body["tag"] = json!(tag.as_str());
    }
    Ok(body)
}

/// The order just placed: OKX answers with ids only.
pub fn placed_order(order: &SubmitOrder, ack: &OrderAck, market_type: MarketType) -> Order {
    let created = Timestamp::from_millis(ack.ts);
    Order {
        exchange: ExchangeId::Okx,
        market_type,
        order_id: OrderId::new(&ack.ord_id),
        client_order_id: client_order_id(&ack.cl_ord_id).or_else(|| order.client_order_id.clone()),
        symbol: order.symbol.clone(),
        side: order.side,
        kind: order.kind,
        quantity: order.quantity,
        executed_quantity: Quantity::new(Decimal::ZERO),
        status: OrderStatus::New,
        reduce_only: order.reduce_only,
        created_at: created,
        updated_at: created,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn instrument(inst_type: &str, state: &str) -> Instrument {
        serde_json::from_value(json!({
            "instType": inst_type, "instId": "BTC-USDT", "baseCcy": "BTC", "quoteCcy": "USDT",
            "tickSz": "0.1", "lotSz": "0.00000001", "minSz": "0.00001", "maxLmtSz": "9999999999",
            "state": state, "ctVal": "", "listTime": "1606468572000"
        }))
        .unwrap()
    }

    #[test]
    fn markets_by_instrument_type_and_state() {
        let m = market(&instrument("SPOT", "live"), MarketType::Spot).unwrap();
        assert_eq!(
            (m.symbol.as_str(), m.local_symbol.as_str()),
            ("BTCUSDT", "BTC-USDT")
        );
        assert_eq!(
            (m.tick_size.get(), m.step_size.get()),
            (dec!(0.1), dec!(0.00000001))
        );
        assert_eq!(m.min_quantity.get(), dec!(0.00001));
        assert_eq!(m.max_quantity.get(), dec!(9999999999));
        assert!(market(&instrument("SPOT", "suspend"), MarketType::Spot).is_none());
        let margin = MarketType::Margin { isolated: false };
        assert!(market(&instrument("SPOT", "live"), margin).is_none());
        assert_eq!(
            market(&instrument("MARGIN", "live"), margin)
                .unwrap()
                .market_type,
            margin
        );
    }

    #[test]
    fn bars_round_trip() {
        for interval in Interval::ALL {
            match bar(interval) {
                Ok(b) => assert_eq!(interval_of_bar(b), Some(interval)),
                Err(_) => assert_eq!(interval, Interval::H8),
            }
        }
        assert_eq!(bar(Interval::D1).unwrap(), "1Dutc");
        assert_eq!(
            interval_of_bar("1D"),
            None,
            "Hong Kong time bars are not ours"
        );
    }

    #[test]
    fn tickers() {
        // A live `market/ticker` row (the `tickers` channel sends the same).
        let t: WsTicker = serde_json::from_str(
            r#"{"instType":"SPOT","instId":"BTC-USDT","last":"49043.2","lastSz":"0.0006",
            "askPx":"49043.3","askSz":"0.23655242","bidPx":"49043.1","bidSz":"0.69003542",
            "open24h":"46904.3","high24h":"49196.6","low24h":"46124.2",
            "volCcy24h":"377749164.907825551","vol24h":"7908.3513162","ts":"1798124495722",
            "sodUtc0":"47063.8","sodUtc8":"46677"}"#,
        )
        .unwrap();
        let t = ticker(&t);
        assert_eq!(t.symbol.as_str(), "BTCUSDT");
        assert_eq!(
            (t.open.get(), t.high.get(), t.low.get(), t.last.get()),
            (dec!(46904.3), dec!(49196.6), dec!(46124.2), dec!(49043.2))
        );
        assert_eq!(
            (t.volume.get(), t.quote_volume.get(), t.trade_count),
            (dec!(7908.3513162), dec!(377749164.907825551), 0)
        );
        assert_eq!(t.updated_at.as_millis(), 1798124495722);
        assert_eq!(t.window_start.as_millis(), 1798124495722 - 86_400_000);
    }

    #[test]
    fn kline_rows() {
        let row: Vec<String> = [
            "1597026383085",
            "8533.02",
            "8553.74",
            "8527.17",
            "8548.26",
            "45247",
            "529.5858061",
            "5529.5858061",
            "0",
        ]
        .map(String::from)
        .to_vec();
        let k = kline(&Symbol::new("BTCUSDT"), Interval::M1, &row).unwrap();
        assert_eq!(k.start_time.as_millis(), 1597026383085);
        assert_eq!(k.end_time.as_millis(), 1597026383085 + 59_999);
        assert_eq!(
            (k.open.get(), k.close.get()),
            (dec!(8533.02), dec!(8548.26))
        );
        assert_eq!(
            (k.volume.get(), k.quote_volume.get()),
            (dec!(45247), dec!(5529.5858061))
        );
        assert!(!k.closed);
        let mut closed = row.clone();
        closed[8] = "1".into();
        assert!(kline(&k.symbol, Interval::M1, &closed).unwrap().closed);
        assert!(kline(&k.symbol, Interval::M1, &row[..4]).is_err());
    }

    #[test]
    fn balances_take_liabilities_and_fallbacks() {
        let detail = |v: Value| serde_json::from_value::<BalanceDetail>(v).unwrap();
        let b = balance(&detail(
            json!({"ccy": "USDT", "availBal": "100", "cashBal": "150",
            "frozenBal": "50", "liab": "", "crossLiab": "-20", "interest": "0.01"}),
        ));
        assert_eq!(
            (b.available, b.locked, b.borrowed),
            (dec!(100), dec!(50), dec!(20))
        );
        assert_eq!(b.interest, dec!(0.01));
        // Multi-currency margin leaves availBal empty.
        let b = balance(&detail(
            json!({"ccy": "btc", "availBal": "", "availEq": "1",
            "cashBal": "1", "frozenBal": "0"}),
        ));
        assert_eq!((b.currency.as_str(), b.available), ("BTC", dec!(1)));
        let b = balance(&detail(
            json!({"ccy": "ETH", "cashBal": "3", "frozenBal": "1"}),
        ));
        assert_eq!(b.available, dec!(2));
    }

    #[test]
    fn statuses_and_kinds() {
        assert_eq!(status("live").unwrap(), OrderStatus::New);
        assert_eq!(
            status("partially_filled").unwrap(),
            OrderStatus::PartiallyFilled
        );
        assert_eq!(status("filled").unwrap(), OrderStatus::Filled);
        assert_eq!(status("mmp_canceled").unwrap(), OrderStatus::Canceled);
        assert!(status("weird").is_err());
        assert_eq!(order_kind("market", None).unwrap(), OrderKind::Market);
        assert_eq!(
            order_kind("post_only", Some(dec!(1))).unwrap(),
            OrderKind::Limit {
                price: Price::new(dec!(1)),
                time_in_force: TimeInForce::Gtc,
                post_only: true
            }
        );
        assert!(matches!(
            order_kind("fok", Some(dec!(1))).unwrap(),
            OrderKind::Limit {
                time_in_force: TimeInForce::Fok,
                ..
            }
        ));
        assert!(order_kind("limit", None).is_err());
        assert!(order_kind("optimal_limit_ioc", None).is_err());
    }

    fn limit(price: Decimal) -> OrderKind {
        OrderKind::Limit {
            price: Price::new(price),
            time_in_force: TimeInForce::Gtc,
            post_only: false,
        }
    }

    #[test]
    fn submit_bodies() {
        let symbol = Symbol::new("BTCUSDT");
        let mut order = SubmitOrder::new(
            symbol.clone(),
            Side::Buy,
            OrderKind::Market,
            Quantity::new(dec!(0.0100)),
        );
        order.client_order_id = Some(ClientOrderId::new("arrakis1"));
        assert_eq!(
            submit_body(&order, "BTC-USDT", MarketType::Spot).unwrap(),
            json!({"instId": "BTC-USDT", "tdMode": "cash", "side": "buy", "ordType": "market",
                   "sz": "0.01", "tgtCcy": "base_ccy", "clOrdId": "arrakis1"})
        );

        let margin = MarketType::Margin { isolated: false };
        let mut sell = SubmitOrder::new(
            symbol.clone(),
            Side::Sell,
            OrderKind::Market,
            Quantity::new(dec!(0.5)),
        );
        sell.reduce_only = true;
        assert_eq!(
            submit_body(&sell, "BTC-USDT", margin).unwrap(),
            json!({"instId": "BTC-USDT", "tdMode": "cross", "side": "sell", "ordType": "market",
                   "sz": "0.5", "reduceOnly": true}),
            "margin market orders carry no tgtCcy"
        );

        let ioc = SubmitOrder::new(
            symbol.clone(),
            Side::Buy,
            OrderKind::Limit {
                price: Price::new(dec!(30000.10)),
                time_in_force: TimeInForce::Ioc,
                post_only: false,
            },
            Quantity::new(dec!(1)),
        );
        let body = submit_body(&ioc, "BTC-USDT", margin).unwrap();
        assert_eq!(
            (body["ordType"].as_str(), body["px"].as_str()),
            (Some("ioc"), Some("30000.1"))
        );
    }

    #[test]
    fn submit_refusals() {
        let symbol = Symbol::new("BTCUSDT");
        let q = Quantity::new(dec!(1));
        let margin = MarketType::Margin { isolated: false };
        let refused = |order: &SubmitOrder, market_type| {
            matches!(
                submit_body(order, "BTC-USDT", market_type),
                Err(ExchangeError::Unsupported(_))
            )
        };
        assert!(refused(
            &SubmitOrder::new(symbol.clone(), Side::Buy, OrderKind::Market, q),
            margin
        ));
        assert!(refused(
            &SubmitOrder::new(
                symbol.clone(),
                Side::Sell,
                OrderKind::StopMarket {
                    stop_price: Price::new(dec!(1))
                },
                q
            ),
            MarketType::Spot
        ));
        let mut borrow = SubmitOrder::new(symbol.clone(), Side::Buy, limit(dec!(1)), q);
        borrow.margin_side_effect = MarginSideEffect::Borrow;
        assert!(refused(&borrow, margin));
        let mut reduce = SubmitOrder::new(symbol.clone(), Side::Sell, limit(dec!(1)), q);
        reduce.reduce_only = true;
        assert!(refused(&reduce, MarketType::Spot));
        assert!(refused(
            &SubmitOrder::new(symbol.clone(), Side::Buy, limit(dec!(1)), q),
            MarketType::UsdtFutures
        ));

        let mut bad_id = SubmitOrder::new(symbol, Side::Buy, limit(dec!(1)), q);
        bad_id.client_order_id = Some(ClientOrderId::new("has-dash"));
        assert!(matches!(
            submit_body(&bad_id, "BTC-USDT", MarketType::Spot),
            Err(ExchangeError::Rejected { .. })
        ));
    }

    fn order_detail(v: Value) -> OrderDetail {
        serde_json::from_value(v).unwrap()
    }

    #[test]
    fn quote_sized_market_buys_report_the_executed_base() {
        let o = order_detail(json!({"instId": "OKB-USDT", "ordId": "1", "side": "buy",
            "ordType": "market", "px": "", "sz": "100", "accFillSz": "1.84", "state": "filled",
            "tgtCcy": "quote_ccy", "cTime": "1", "uTime": "2", "reduceOnly": "false"}));
        let order = order(&o, MarketType::Spot).unwrap();
        assert_eq!(
            (order.quantity.get(), order.executed_quantity.get()),
            (dec!(1.84), dec!(1.84))
        );
        assert!(fill(&o, MarketType::Spot).is_none(), "no tradeId, no fill");
    }
}
