//! Conversions between Binance wire formats and arrakis types.

use arrakis_types::{
    Amount, Balance, ClientOrderId, Currency, Decimal, ExchangeError, ExchangeId, Interval, KLine,
    MarginSideEffect, Market, MarketType, Order, OrderId, OrderKind, OrderStatus, Price, PriceBand,
    Quantity, Side, Symbol, TimeInForce, Timestamp, Trade, TradeId,
};

use crate::model::{
    AccountBalance, ExecutionReport, Filter, FuturesBalance, FuturesOrderUpdate, KLineRow,
    MarginAsset, RestOrder, SymbolInfo, WsBalance, WsKLine,
};
use crate::rest::Params;

type Result<T> = std::result::Result<T, ExchangeError>;

fn decode_error(what: &str, value: &str) -> ExchangeError {
    ExchangeError::Other(format!("unexpected {what} from Binance: {value:?}"))
}

/// `None` for symbols that are not currently trading.
pub(crate) fn market(info: SymbolInfo, market_type: MarketType) -> Option<Market> {
    if info.status != "TRADING" || (market_type.is_margin() && !info.is_margin_trading_allowed) {
        return None;
    }
    // USDT-M futures sessions trade linear perpetuals only (no delivery
    // contracts), margined in USDT or USDC.
    if market_type.is_futures()
        && (info.contract_type.as_deref() != Some("PERPETUAL")
            || !matches!(info.quote_asset.as_str(), "USDT" | "USDC"))
    {
        return None;
    }
    let mut m = Market {
        exchange: ExchangeId::Binance,
        market_type,
        symbol: Symbol::new(&info.symbol),
        local_symbol: info.symbol,
        base_currency: Currency::new(&info.base_asset),
        quote_currency: Currency::new(&info.quote_asset),
        tick_size: Price::ZERO,
        step_size: Quantity::ZERO,
        min_price: Price::ZERO,
        max_price: Price::ZERO,
        min_quantity: Quantity::ZERO,
        max_quantity: Quantity::ZERO,
        min_notional: Amount::ZERO,
        contract_value: Quantity::new(1.into()),
        price_band: None,
    };
    for filter in info.filters {
        match filter {
            Filter::Price {
                min_price,
                max_price,
                tick_size,
            } => {
                (m.min_price, m.max_price, m.tick_size) = (min_price, max_price, tick_size);
            }
            Filter::LotSize {
                min_qty,
                max_qty,
                step_size,
            } => {
                (m.min_quantity, m.max_quantity, m.step_size) = (min_qty, max_qty, step_size);
            }
            Filter::Notional { min_notional } | Filter::MinNotional { min_notional } => {
                m.min_notional = min_notional;
            }
            Filter::PercentPriceBySide {
                bid_multiplier_up,
                bid_multiplier_down,
                ask_multiplier_up,
                ask_multiplier_down,
            } => {
                m.price_band = Some(PriceBand {
                    bid_up: bid_multiplier_up,
                    bid_down: bid_multiplier_down,
                    ask_up: ask_multiplier_up,
                    ask_down: ask_multiplier_down,
                });
            }
            Filter::PercentPrice {
                multiplier_up,
                multiplier_down,
            } => {
                // The per-side filter is stricter; keep it if both are present.
                m.price_band.get_or_insert(PriceBand {
                    bid_up: multiplier_up,
                    bid_down: multiplier_down,
                    ask_up: multiplier_up,
                    ask_down: multiplier_down,
                });
            }
            Filter::Other => {}
        }
    }
    Some(m)
}

pub(crate) fn kline(row: KLineRow, symbol: &Symbol, interval: Interval, now: Timestamp) -> KLine {
    let KLineRow(start, open, high, low, close, volume, end, quote_volume, trade_count, ..) = row;
    let end_time = Timestamp::from_millis(end);
    KLine {
        exchange: ExchangeId::Binance,
        symbol: symbol.clone(),
        interval,
        start_time: Timestamp::from_millis(start),
        end_time,
        open,
        high,
        low,
        close,
        volume,
        quote_volume,
        trade_count,
        closed: end_time < now,
    }
}

pub(crate) fn ws_kline(k: WsKLine) -> Result<KLine> {
    let interval = k
        .interval
        .parse()
        .map_err(|_| decode_error("kline interval", &k.interval))?;
    Ok(KLine {
        exchange: ExchangeId::Binance,
        symbol: Symbol::new(&k.symbol),
        interval,
        start_time: Timestamp::from_millis(k.start_time),
        end_time: Timestamp::from_millis(k.end_time),
        open: k.open,
        high: k.high,
        low: k.low,
        close: k.close,
        volume: k.volume,
        quote_volume: k.quote_volume,
        trade_count: k.trade_count,
        closed: k.closed,
    })
}

pub(crate) fn balance(b: AccountBalance) -> Balance {
    let mut out = Balance::new(Currency::new(&b.asset), b.free);
    out.locked = b.locked;
    out
}

pub(crate) fn margin_balance(a: MarginAsset) -> Balance {
    Balance {
        currency: Currency::new(&a.asset),
        available: a.free,
        locked: a.locked,
        borrowed: a.borrowed,
        interest: a.interest,
    }
}

/// A futures asset. Wallet balance is the total; `availableBalance` (what
/// can back new orders) is the available part, clamped to the wallet; the
/// rest is margin held by positions and open orders. Unrealized PnL is not
/// part of any balance.
pub(crate) fn futures_balance(b: FuturesBalance) -> Balance {
    let wallet = b.balance.max(Decimal::ZERO);
    let available = b.available_balance.clamp(Decimal::ZERO, wallet);
    let mut out = Balance::new(Currency::new(&b.asset), available);
    out.locked = wallet - available;
    out
}

pub(crate) fn side_effect_str(effect: MarginSideEffect) -> &'static str {
    match effect {
        MarginSideEffect::None => "NO_SIDE_EFFECT",
        MarginSideEffect::Borrow => "MARGIN_BUY",
        MarginSideEffect::Repay => "AUTO_REPAY",
        MarginSideEffect::BorrowRepay => "AUTO_BORROW_REPAY",
    }
}

pub(crate) fn ws_balance(b: WsBalance) -> Balance {
    let mut out = Balance::new(Currency::new(&b.asset), b.free);
    out.locked = b.locked;
    out
}

pub(crate) fn side_str(side: Side) -> &'static str {
    match side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    }
}

fn side(s: &str) -> Result<Side> {
    match s {
        "BUY" => Ok(Side::Buy),
        "SELL" => Ok(Side::Sell),
        _ => Err(decode_error("side", s)),
    }
}

fn tif_str(tif: TimeInForce) -> &'static str {
    match tif {
        TimeInForce::Gtc => "GTC",
        TimeInForce::Ioc => "IOC",
        TimeInForce::Fok => "FOK",
    }
}

fn tif(s: Option<&str>) -> TimeInForce {
    match s {
        Some("IOC") => TimeInForce::Ioc,
        Some("FOK") => TimeInForce::Fok,
        _ => TimeInForce::Gtc,
    }
}

/// Request parameters (`type`, `price`, `stopPrice`, `timeInForce`) for a
/// spot order kind.
pub(crate) fn order_kind_params(kind: &OrderKind) -> Params {
    let mut p: Params = Vec::with_capacity(4);
    match *kind {
        OrderKind::Market => p.push(("type", "MARKET".into())),
        OrderKind::Limit {
            price,
            post_only: true,
            ..
        } => {
            p.push(("type", "LIMIT_MAKER".into()));
            p.push(("price", price.to_string()));
        }
        OrderKind::Limit {
            price,
            time_in_force,
            post_only: false,
        } => {
            p.push(("type", "LIMIT".into()));
            p.push(("price", price.to_string()));
            p.push(("timeInForce", tif_str(time_in_force).into()));
        }
        OrderKind::StopMarket { stop_price } => {
            p.push(("type", "STOP_LOSS".into()));
            p.push(("stopPrice", stop_price.to_string()));
        }
        OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force,
        } => {
            p.push(("type", "STOP_LOSS_LIMIT".into()));
            p.push(("price", price.to_string()));
            p.push(("stopPrice", stop_price.to_string()));
            p.push(("timeInForce", tif_str(time_in_force).into()));
        }
        OrderKind::TakeProfitMarket { stop_price } => {
            p.push(("type", "TAKE_PROFIT".into()));
            p.push(("stopPrice", stop_price.to_string()));
        }
        OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force,
        } => {
            p.push(("type", "TAKE_PROFIT_LIMIT".into()));
            p.push(("price", price.to_string()));
            p.push(("stopPrice", stop_price.to_string()));
            p.push(("timeInForce", tif_str(time_in_force).into()));
        }
    }
    p
}

/// Request parameters for a futures order kind. Post-only is a `LIMIT`
/// with `timeInForce=GTX`; `STOP` and `TAKE_PROFIT` are the limit variants.
pub(crate) fn futures_order_kind_params(kind: &OrderKind) -> Params {
    let mut p: Params = Vec::with_capacity(4);
    let (order_type, price, stop_price, tif) = match *kind {
        OrderKind::Market => ("MARKET", None, None, None),
        OrderKind::Limit {
            price,
            post_only: true,
            ..
        } => ("LIMIT", Some(price), None, Some("GTX")),
        OrderKind::Limit {
            price,
            time_in_force,
            post_only: false,
        } => ("LIMIT", Some(price), None, Some(tif_str(time_in_force))),
        OrderKind::StopMarket { stop_price } => ("STOP_MARKET", None, Some(stop_price), None),
        OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force,
        } => (
            "STOP",
            Some(price),
            Some(stop_price),
            Some(tif_str(time_in_force)),
        ),
        OrderKind::TakeProfitMarket { stop_price } => {
            ("TAKE_PROFIT_MARKET", None, Some(stop_price), None)
        }
        OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force,
        } => (
            "TAKE_PROFIT",
            Some(price),
            Some(stop_price),
            Some(tif_str(time_in_force)),
        ),
    };
    p.push(("type", order_type.into()));
    if let Some(price) = price {
        p.push(("price", price.to_string()));
    }
    if let Some(stop_price) = stop_price {
        p.push(("stopPrice", stop_price.to_string()));
    }
    if let Some(tif) = tif {
        p.push(("timeInForce", tif.into()));
    }
    p
}

fn futures_order_kind(
    order_type: &str,
    price: Price,
    stop_price: Price,
    time_in_force: Option<&str>,
) -> Result<OrderKind> {
    let post_only = time_in_force == Some("GTX");
    let time_in_force = tif(time_in_force);
    Ok(match order_type {
        "MARKET" => OrderKind::Market,
        "LIMIT" => OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        },
        "STOP_MARKET" => OrderKind::StopMarket { stop_price },
        "STOP" => OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force,
        },
        "TAKE_PROFIT_MARKET" => OrderKind::TakeProfitMarket { stop_price },
        "TAKE_PROFIT" => OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force,
        },
        // TRAILING_STOP_MARKET and anything newer has no arrakis kind.
        other => return Err(decode_error("futures order type", other)),
    })
}

fn order_kind(
    order_type: &str,
    price: Price,
    stop_price: Price,
    time_in_force: Option<&str>,
) -> Result<OrderKind> {
    let time_in_force = tif(time_in_force);
    Ok(match order_type {
        "MARKET" => OrderKind::Market,
        "LIMIT" => OrderKind::Limit {
            price,
            time_in_force,
            post_only: false,
        },
        "LIMIT_MAKER" => OrderKind::Limit {
            price,
            time_in_force,
            post_only: true,
        },
        "STOP_LOSS" => OrderKind::StopMarket { stop_price },
        "STOP_LOSS_LIMIT" => OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force,
        },
        "TAKE_PROFIT" => OrderKind::TakeProfitMarket { stop_price },
        "TAKE_PROFIT_LIMIT" => OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force,
        },
        other => return Err(decode_error("order type", other)),
    })
}

fn order_status(s: &str) -> Result<OrderStatus> {
    Ok(match s {
        "NEW" | "PENDING_NEW" => OrderStatus::New,
        "PARTIALLY_FILLED" => OrderStatus::PartiallyFilled,
        "FILLED" => OrderStatus::Filled,
        "CANCELED" | "PENDING_CANCEL" => OrderStatus::Canceled,
        "REJECTED" => OrderStatus::Rejected,
        "EXPIRED" | "EXPIRED_IN_MATCH" => OrderStatus::Expired,
        other => return Err(decode_error("order status", other)),
    })
}

fn client_order_id(id: &str) -> Option<ClientOrderId> {
    (!id.is_empty()).then(|| ClientOrderId::new(id))
}

pub(crate) fn rest_order(o: RestOrder, market_type: MarketType) -> Result<Order> {
    let created = o
        .time
        .or(o.transact_time)
        .or(o.update_time)
        .unwrap_or_default();
    let updated = o.update_time.or(o.transact_time).unwrap_or(created);
    let kind = if market_type.is_futures() {
        futures_order_kind
    } else {
        order_kind
    };
    Ok(Order {
        exchange: ExchangeId::Binance,
        market_type,
        order_id: OrderId::from(o.order_id),
        client_order_id: client_order_id(&o.client_order_id),
        symbol: Symbol::new(&o.symbol),
        side: side(&o.side)?,
        kind: kind(
            &o.order_type,
            o.price,
            o.stop_price.unwrap_or_default(),
            o.time_in_force.as_deref(),
        )?,
        quantity: o.orig_qty,
        executed_quantity: o.executed_qty,
        status: order_status(&o.status)?,
        reduce_only: o.reduce_only.unwrap_or(false),
        created_at: Timestamp::from_millis(created),
        updated_at: Timestamp::from_millis(updated),
    })
}

/// The order update in an execution report, plus the fill if it reports one.
pub(crate) fn execution_report(
    r: ExecutionReport,
    market_type: MarketType,
) -> Result<(Order, Option<Trade>)> {
    let side = side(&r.side)?;
    let symbol = Symbol::new(&r.symbol);
    let client_id = if r.orig_client_order_id.is_empty() {
        &r.client_order_id
    } else {
        &r.orig_client_order_id
    };
    let order = Order {
        exchange: ExchangeId::Binance,
        market_type,
        order_id: OrderId::from(r.order_id),
        client_order_id: client_order_id(client_id),
        symbol: symbol.clone(),
        side,
        kind: order_kind(&r.order_type, r.price, r.stop_price, Some(&r.time_in_force))?,
        quantity: r.quantity,
        executed_quantity: r.cumulative_qty,
        status: order_status(&r.status)?,
        reduce_only: false,
        created_at: Timestamp::from_millis(r.creation_time),
        updated_at: Timestamp::from_millis(r.transaction_time),
    };
    let trade = match (r.execution_type.as_str(), u64::try_from(r.trade_id)) {
        ("TRADE", Ok(trade_id)) => Some(Trade {
            exchange: ExchangeId::Binance,
            market_type,
            trade_id: TradeId::from(trade_id),
            order_id: OrderId::from(r.order_id),
            client_order_id: order.client_order_id.clone(),
            symbol,
            side,
            price: r.last_price,
            quantity: r.last_qty,
            quote_quantity: r.last_quote_qty,
            is_maker: r.is_maker,
            fee: r.commission.unwrap_or_default(),
            fee_currency: Currency::new(r.commission_asset.as_deref().unwrap_or_default()),
            traded_at: Timestamp::from_millis(r.transaction_time),
        }),
        _ => None,
    };
    Ok((order, trade))
}

/// The order in a futures `ORDER_TRADE_UPDATE`, plus its fill if any.
/// The event has no order creation time; the event time stands in.
pub(crate) fn futures_order_update(e: FuturesOrderUpdate) -> Result<(Order, Option<Trade>)> {
    let o = e.order;
    let side = side(&o.side)?;
    let symbol = Symbol::new(&o.symbol);
    let at = Timestamp::from_millis(e.transaction_time);
    let order = Order {
        exchange: ExchangeId::Binance,
        market_type: MarketType::UsdtFutures,
        order_id: OrderId::from(o.order_id),
        client_order_id: client_order_id(&o.client_order_id),
        symbol: symbol.clone(),
        side,
        kind: futures_order_kind(&o.order_type, o.price, o.stop_price, Some(&o.time_in_force))?,
        quantity: o.quantity,
        executed_quantity: o.cumulative_qty,
        status: order_status(&o.status)?,
        reduce_only: o.reduce_only,
        created_at: at,
        updated_at: at,
    };
    let trade = match (o.execution_type.as_str(), u64::try_from(o.trade_id)) {
        ("TRADE", Ok(trade_id)) => Some(Trade {
            exchange: ExchangeId::Binance,
            market_type: MarketType::UsdtFutures,
            trade_id: TradeId::from(trade_id),
            order_id: OrderId::from(o.order_id),
            client_order_id: order.client_order_id.clone(),
            symbol,
            side,
            price: o.last_price,
            quantity: o.last_qty,
            quote_quantity: o.last_price * o.last_qty,
            is_maker: o.is_maker,
            fee: o.commission.unwrap_or_default(),
            fee_currency: Currency::new(o.commission_asset.as_deref().unwrap_or_default()),
            traded_at: Timestamp::from_millis(o.trade_time),
        }),
        _ => None,
    };
    Ok((order, trade))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ExchangeInfo;
    use rust_decimal_macros::dec;

    #[test]
    fn exchange_info_to_market() {
        let json = r#"{"symbols":[{
            "symbol":"BTCUSDT","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDT",
            "filters":[
              {"filterType":"PRICE_FILTER","minPrice":"0.01000000","maxPrice":"1000000.00000000","tickSize":"0.01000000"},
              {"filterType":"LOT_SIZE","minQty":"0.00001000","maxQty":"9000.00000000","stepSize":"0.00001000"},
              {"filterType":"ICEBERG_PARTS","limit":10},
              {"filterType":"PERCENT_PRICE_BY_SIDE","bidMultiplierUp":"1.2","bidMultiplierDown":"0.5","askMultiplierUp":"2","askMultiplierDown":"0.8","avgPriceMins":5},
              {"filterType":"NOTIONAL","minNotional":"5.00000000","applyMinToMarket":true,"maxNotional":"9000000.00000000","applyMaxToMarket":false,"avgPriceMins":5}
            ]},
            {"symbol":"OLDUSDT","status":"BREAK","baseAsset":"OLD","quoteAsset":"USDT","filters":[]}]}"#;
        let info: ExchangeInfo = serde_json::from_str(json).unwrap();
        let markets: Vec<_> = info
            .symbols
            .into_iter()
            .filter_map(|s| market(s, MarketType::Spot))
            .collect();
        assert_eq!(markets.len(), 1);
        let m = &markets[0];
        assert_eq!(m.tick_size, Price::new(dec!(0.01)));
        assert_eq!(m.step_size, Quantity::new(dec!(0.00001)));
        assert_eq!(m.min_notional, Amount::new(dec!(5)));
        assert_eq!(m.base_currency.as_str(), "BTC");
        let band = m.price_band.unwrap();
        assert_eq!((band.bid_down, band.ask_up), (dec!(0.5), dec!(2)));
    }

    #[test]
    fn margin_markets_balances_and_side_effects() {
        let json = r#"{"symbols":[
            {"symbol":"BTCUSDC","status":"TRADING","baseAsset":"BTC","quoteAsset":"USDC","isMarginTradingAllowed":true,"filters":[]},
            {"symbol":"NOMARGIN","status":"TRADING","baseAsset":"NO","quoteAsset":"USDC","isMarginTradingAllowed":false,"filters":[]}]}"#;
        let info: ExchangeInfo = serde_json::from_str(json).unwrap();
        let margin = MarketType::Margin { isolated: false };
        let symbols: Vec<_> = info
            .symbols
            .into_iter()
            .filter_map(|s| market(s, margin))
            .map(|m| m.symbol)
            .collect();
        assert_eq!(symbols, [Symbol::new("BTCUSDC")]);

        let asset: MarginAsset = serde_json::from_str(
            r#"{"asset":"BNB","borrowed":"0.5","free":"1.25","interest":"0.001","locked":"0.25","netAsset":"0.999"}"#,
        )
        .unwrap();
        let b = margin_balance(asset);
        assert_eq!((b.total(), b.net()), (dec!(1.5), dec!(0.999)));

        assert_eq!(side_effect_str(MarginSideEffect::None), "NO_SIDE_EFFECT");
        assert_eq!(side_effect_str(MarginSideEffect::Borrow), "MARGIN_BUY");
        assert_eq!(side_effect_str(MarginSideEffect::Repay), "AUTO_REPAY");
        assert_eq!(
            side_effect_str(MarginSideEffect::BorrowRepay),
            "AUTO_BORROW_REPAY"
        );
    }

    #[test]
    fn kline_row() {
        let json = r#"[1700000000000,"36000.01","36100.00","35900.00","36050.50","12.5",1700000059999,"450000.1",321,"6.1","220000","0"]"#;
        let row: KLineRow = serde_json::from_str(json).unwrap();
        let k = kline(
            row,
            &Symbol::new("BTCUSDT"),
            Interval::M1,
            Timestamp::from_millis(1_700_000_060_000),
        );
        assert_eq!(k.close, Price::new(dec!(36050.50)));
        assert_eq!(k.trade_count, 321);
        assert!(k.closed);
    }

    #[test]
    fn order_kind_roundtrip() {
        let kinds = [
            OrderKind::Market,
            OrderKind::Limit {
                price: Price::new(dec!(1)),
                time_in_force: TimeInForce::Ioc,
                post_only: false,
            },
            OrderKind::Limit {
                price: Price::new(dec!(1)),
                time_in_force: TimeInForce::Gtc,
                post_only: true,
            },
            OrderKind::StopMarket {
                stop_price: Price::new(dec!(2)),
            },
            OrderKind::StopLimit {
                stop_price: Price::new(dec!(2)),
                price: Price::new(dec!(1.9)),
                time_in_force: TimeInForce::Gtc,
            },
            OrderKind::TakeProfitMarket {
                stop_price: Price::new(dec!(3)),
            },
            OrderKind::TakeProfitLimit {
                stop_price: Price::new(dec!(3)),
                price: Price::new(dec!(3.1)),
                time_in_force: TimeInForce::Fok,
            },
        ];
        for kind in kinds {
            let p = order_kind_params(&kind);
            let get = |k: &str| p.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone());
            let price = get("price").map(|v| v.parse().unwrap()).unwrap_or_default();
            let stop = get("stopPrice")
                .map(|v| v.parse().unwrap())
                .unwrap_or_default();
            let back = order_kind(
                &get("type").unwrap(),
                price,
                stop,
                get("timeInForce").as_deref(),
            )
            .unwrap();
            assert_eq!(back, kind);
        }
    }

    #[test]
    fn execution_report_with_fill() {
        let json = r#"{"e":"executionReport","E":1700000000100,"s":"BTCUSDT","c":"arrakis-1","S":"BUY","o":"LIMIT","f":"GTC",
            "q":"0.01000000","p":"36000.00000000","P":"0.00000000","F":"0.00000000","g":-1,"C":"","x":"TRADE","X":"PARTIALLY_FILLED",
            "r":"NONE","i":4293153,"l":"0.00400000","z":"0.00400000","L":"36000.00000000","n":"0.00000400","N":"BTC",
            "T":1700000000099,"t":987,"I":8641984,"w":false,"m":true,"M":true,"O":1700000000000,"Z":"144.00000000",
            "Y":"144.00000000","Q":"0.00000000","W":1700000000000,"V":"EXPIRE_MAKER"}"#;
        let r: ExecutionReport = serde_json::from_str(json).unwrap();
        let (order, trade) = execution_report(r, MarketType::Spot).unwrap();
        assert_eq!(order.status, OrderStatus::PartiallyFilled);
        assert_eq!(order.client_order_id, Some(ClientOrderId::new("arrakis-1")));
        assert_eq!(order.remaining_quantity(), Quantity::new(dec!(0.006)));
        let trade = trade.unwrap();
        assert_eq!(trade.trade_id, TradeId::from(987));
        assert_eq!(trade.client_order_id, Some(ClientOrderId::new("arrakis-1")));
        assert_eq!(trade.quote_quantity, Amount::new(dec!(144)));
        assert_eq!(trade.fee, dec!(0.000004));
        assert!(trade.is_maker);
    }

    #[test]
    fn futures_markets_keep_linear_perpetuals() {
        // Shapes from GET /fapi/v1/exchangeInfo.
        let json = r#"{"symbols":[
            {"symbol":"BTCUSDT","status":"TRADING","contractType":"PERPETUAL","baseAsset":"BTC","quoteAsset":"USDT",
             "filters":[
               {"filterType":"PRICE_FILTER","minPrice":"556.80","maxPrice":"4529764","tickSize":"0.10"},
               {"filterType":"LOT_SIZE","stepSize":"0.001","maxQty":"1000","minQty":"0.001"},
               {"filterType":"MARKET_LOT_SIZE","stepSize":"0.001","maxQty":"120","minQty":"0.001"},
               {"filterType":"MAX_NUM_ORDERS","limit":200},
               {"filterType":"MIN_NOTIONAL","notional":"100"},
               {"filterType":"PERCENT_PRICE","multiplierUp":"1.0500","multiplierDown":"0.9500","multiplierDecimal":"4"}]},
            {"symbol":"BTCUSDT_261225","status":"TRADING","contractType":"CURRENT_QUARTER","baseAsset":"BTC","quoteAsset":"USDT","filters":[]},
            {"symbol":"ETHBTC","status":"TRADING","contractType":"PERPETUAL","baseAsset":"ETH","quoteAsset":"BTC","filters":[]},
            {"symbol":"OLDUSDT","status":"SETTLING","contractType":"PERPETUAL","baseAsset":"OLD","quoteAsset":"USDT","filters":[]}]}"#;
        let info: ExchangeInfo = serde_json::from_str(json).unwrap();
        let markets: Vec<_> = info
            .symbols
            .into_iter()
            .filter_map(|s| market(s, MarketType::UsdtFutures))
            .collect();
        assert_eq!(markets.len(), 1);
        let m = &markets[0];
        assert_eq!(m.market_type, MarketType::UsdtFutures);
        assert_eq!(m.tick_size, Price::new(dec!(0.1)));
        assert_eq!(m.step_size, Quantity::new(dec!(0.001)));
        assert_eq!(m.min_notional, Amount::new(dec!(100)));
        assert_eq!(m.price_band.unwrap().ask_up, dec!(1.05));
    }

    #[test]
    fn futures_order_kinds_roundtrip() {
        let p = |v: Decimal| Price::new(v);
        let kinds = [
            OrderKind::Market,
            OrderKind::Limit {
                price: p(dec!(1)),
                time_in_force: TimeInForce::Ioc,
                post_only: false,
            },
            OrderKind::Limit {
                price: p(dec!(1)),
                time_in_force: TimeInForce::Gtc,
                post_only: true,
            },
            OrderKind::StopMarket {
                stop_price: p(dec!(2)),
            },
            OrderKind::StopLimit {
                stop_price: p(dec!(2)),
                price: p(dec!(1.9)),
                time_in_force: TimeInForce::Gtc,
            },
            OrderKind::TakeProfitMarket {
                stop_price: p(dec!(3)),
            },
            OrderKind::TakeProfitLimit {
                stop_price: p(dec!(3)),
                price: p(dec!(3.1)),
                time_in_force: TimeInForce::Fok,
            },
        ];
        for kind in kinds {
            let params = futures_order_kind_params(&kind);
            let get = |k: &str| params.iter().find(|(n, _)| *n == k).map(|(_, v)| v.clone());
            let back = futures_order_kind(
                &get("type").unwrap(),
                get("price").map(|v| v.parse().unwrap()).unwrap_or_default(),
                get("stopPrice")
                    .map(|v| v.parse().unwrap())
                    .unwrap_or_default(),
                get("timeInForce").as_deref(),
            )
            .unwrap();
            assert_eq!(back, kind);
        }
        let post_only = futures_order_kind_params(&kinds_post_only());
        assert!(post_only.contains(&("timeInForce", "GTX".into())));
        assert!(futures_order_kind("TRAILING_STOP_MARKET", p(dec!(0)), p(dec!(0)), None).is_err());
    }

    fn kinds_post_only() -> OrderKind {
        OrderKind::Limit {
            price: Price::new(dec!(1)),
            time_in_force: TimeInForce::Gtc,
            post_only: true,
        }
    }

    #[test]
    fn futures_balances_and_rest_orders() {
        let b: FuturesBalance = serde_json::from_str(
            r#"{"accountAlias":"SgsR","asset":"USDT","balance":"122.60","crossWalletBalance":"122.60",
            "crossUnPnl":"-1.5","availableBalance":"100.10","maxWithdrawAmount":"100.10",
            "marginAvailable":true,"updateTime":1617939110373}"#,
        )
        .unwrap();
        let b = futures_balance(b);
        assert_eq!(
            (b.available, b.locked, b.total()),
            (dec!(100.10), dec!(22.50), dec!(122.60))
        );
        // Unrealized profit can make availableBalance exceed the wallet.
        let rich: FuturesBalance =
            serde_json::from_str(r#"{"asset":"USDT","balance":"10","availableBalance":"15"}"#)
                .unwrap();
        let rich = futures_balance(rich);
        assert_eq!((rich.available, rich.locked), (dec!(10), dec!(0)));

        // POST /fapi/v1/order response (RESULT).
        let o: RestOrder = serde_json::from_str(
            r#"{"clientOrderId":"arrakis-f1","cumQty":"0","cumQuote":"0","executedQty":"0","orderId":22542179,
            "avgPrice":"0.00000","origQty":"0.010","price":"30000.00","reduceOnly":true,"side":"SELL",
            "positionSide":"BOTH","status":"NEW","stopPrice":"0","closePosition":false,"symbol":"BTCUSDT",
            "timeInForce":"GTX","type":"LIMIT","origType":"LIMIT","updateTime":1566818724722,
            "workingType":"CONTRACT_PRICE","priceProtect":false}"#,
        )
        .unwrap();
        let order = rest_order(o, MarketType::UsdtFutures).unwrap();
        assert!(order.reduce_only);
        assert!(matches!(
            order.kind,
            OrderKind::Limit {
                post_only: true,
                ..
            }
        ));
        assert_eq!(order.created_at.as_millis(), 1566818724722);
    }

    #[test]
    fn execution_report_cancel_uses_original_client_id() {
        let json = r#"{"e":"executionReport","E":1,"s":"BTCUSDT","c":"cancel-xyz","S":"SELL","o":"LIMIT_MAKER","f":"GTC",
            "q":"1","p":"2","P":"0","C":"arrakis-2","x":"CANCELED","X":"CANCELED","i":5,"l":"0","z":"0","L":"0",
            "n":"0","N":null,"T":3,"t":-1,"m":false,"O":1,"Y":"0"}"#;
        let r: ExecutionReport = serde_json::from_str(json).unwrap();
        let (order, trade) = execution_report(r, MarketType::Spot).unwrap();
        assert_eq!(order.client_order_id, Some(ClientOrderId::new("arrakis-2")));
        assert_eq!(order.status, OrderStatus::Canceled);
        assert!(trade.is_none());
    }
}
