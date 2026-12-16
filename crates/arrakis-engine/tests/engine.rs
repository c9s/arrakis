//! Engine behaviour, driven synchronously with scripted events.

mod common;

use std::sync::{Arc, Mutex};

use arrakis_engine::{Engine, ManualClock, OrderError, SessionState, StrategyId};
use arrakis_types::{
    AccountEvent, ClientOrderId, Command, CommandOutput, ConnectionState, Event, ExchangeError,
    ExchangeId, MarketEvent, MarketRuleViolation, MarketType, OrderKind, OrderStatus, Price,
    Quantity, RequestId, SessionId, Side, StreamKind, SubmitOrder, TimeInForce, Timestamp,
};
use common::*;
use rust_decimal_macros::dec;

fn session() -> SessionId {
    SessionId::new("binance")
}

fn engine() -> Engine<ManualClock> {
    let mut e = Engine::new(ManualClock::new(Timestamp::from_millis(1_700_000_000_000)));
    e.add_session(SessionState::new(
        session(),
        ExchangeId::Binance,
        MarketType::Spot,
        [market()],
    ))
    .unwrap();
    e
}

fn kline_event(minute: i64, close: Price, closed: bool) -> Event {
    Event::Market {
        session: session(),
        event: MarketEvent::KLine(kline(minute, close, closed)),
    }
}

fn account(event: AccountEvent) -> Event {
    Event::Account {
        session: session(),
        event,
    }
}

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn entries(log: &Log) -> Vec<String> {
    std::mem::take(&mut *log.lock().unwrap())
}

/// Adds a strategy that submits `order` on its first live kline, and
/// returns the command that produced.
fn submit_via_strategy(
    e: &mut Engine<ManualClock>,
    log: &Log,
    order: SubmitOrder,
) -> (StrategyId, RequestId, SubmitOrder) {
    let mut once = Some(order);
    let id = e
        .add_strategy(
            session(),
            Box::new(Recorder::new("s", log).on_kline(move |ctx, _| {
                if let Some(o) = once.take() {
                    ctx.submit_order(o)?;
                }
                Ok(())
            })),
        )
        .unwrap();
    e.start().unwrap();
    e.handle(kline_event(0, Price::new(dec!(30000)), true));
    let mut cmds = e.take_commands();
    assert_eq!(cmds.len(), 1, "{cmds:?}");
    match cmds.remove(0) {
        Command::SubmitOrder {
            request_id, order, ..
        } => (id, request_id, order),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn routes_closed_klines_to_subscribers_only() {
    let mut e = engine();
    let log = log();
    let mut other = Recorder::new("other", &log);
    other.subscriptions = vec![];
    e.add_strategy(session(), Box::new(Recorder::new("a", &log)))
        .unwrap();
    e.add_strategy(session(), Box::new(other)).unwrap();
    e.start().unwrap();
    entries(&log);

    e.handle(kline_event(0, Price::new(dec!(1)), false));
    e.handle(kline_event(0, Price::new(dec!(2)), true));
    assert_eq!(entries(&log), ["a:kline:2:live"]);
    assert_eq!(
        e.session(&session()).unwrap().last_price(&btcusdt()),
        Some(Price::new(dec!(2)))
    );
}

#[test]
fn warmup_refuses_orders_then_goes_live() {
    let mut e = engine();
    let log = log();
    let results = Arc::new(Mutex::new(Vec::new()));
    let r = Arc::clone(&results);
    let mut s = Recorder::new("s", &log).on_kline(move |ctx, _| {
        r.lock().unwrap().push(
            ctx.submit_order(market_buy(Quantity::new(dec!(0.001))))
                .map(|_| ()),
        );
        Ok(())
    });
    s.warmup = 2;
    e.add_strategy(session(), Box::new(s)).unwrap();
    let requests = e.warmup_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].limit, 2);

    e.warmup(vec![(
        requests[0].clone(),
        vec![
            kline(0, Price::new(dec!(1)), true),
            kline(1, Price::new(dec!(2)), false),
        ],
    )]);
    e.start().unwrap();
    assert_eq!(entries(&log), ["s:kline:1:warmup", "s:start"]);
    assert_eq!(
        results.lock().unwrap().as_slice(),
        [Err(OrderError::NotLive)]
    );
    assert!(e.take_commands().is_empty());
}

#[test]
fn submit_normalizes_and_tracks_through_fill() {
    let mut e = engine();
    let log = log();
    let request = SubmitOrder::new(
        btcusdt(),
        Side::Buy,
        OrderKind::Limit {
            price: Price::new(dec!(30000.126)),
            time_in_force: TimeInForce::Gtc,
            post_only: false,
        },
        Quantity::new(dec!(0.0012345)),
    );
    let (id, request_id, sent) = submit_via_strategy(&mut e, &log, request);
    assert_eq!(
        sent.kind.price(),
        Some(Price::new(dec!(30000.13))),
        "price rounded to tick"
    );
    assert_eq!(
        sent.quantity,
        Quantity::new(dec!(0.00123)),
        "quantity truncated to step"
    );
    let client_id = sent.client_order_id.clone().expect("client id assigned");
    assert!(e.orders(id).get(&client_id).unwrap().is_pending());
    entries(&log);

    // REST ack, then the same state again from the stream: one callback.
    let new = accepted(&sent, 42, OrderStatus::New, Quantity::ZERO, 1);
    e.handle(Event::CommandResult {
        request_id,
        result: Ok(CommandOutput::OrderSubmitted(new.clone())),
    });
    e.handle(account(AccountEvent::Order(new.clone())));
    assert_eq!(entries(&log), ["s:order:42:New"]);
    assert_eq!(e.session(&session()).unwrap().open_orders().count(), 1);

    // The fill arrives twice (e.g. after a reconnect): counted once.
    let filled = accepted(&sent, 42, OrderStatus::Filled, sent.quantity, 2);
    let trade = fill(&filled, 7, Price::new(dec!(30000.13)), sent.quantity);
    e.handle(account(AccountEvent::Trade(trade.clone())));
    e.handle(account(AccountEvent::Trade(trade)));
    e.handle(account(AccountEvent::Order(filled)));
    assert_eq!(
        entries(&log),
        ["s:trade:7:position=0.00123", "s:order:42:Filled"]
    );
    let p = e.position(id, &btcusdt()).unwrap();
    assert_eq!(p.quantity(), Quantity::new(dec!(0.00123)));
    assert_eq!(p.average_cost(), Price::new(dec!(30000.13)));
    assert_eq!(e.session(&session()).unwrap().open_orders().count(), 0);
    assert_eq!(e.pending_requests(), 0);
}

#[test]
fn rule_violation_is_refused_locally() {
    let mut e = engine();
    let log = log();
    let results = Arc::new(Mutex::new(Vec::new()));
    let r = Arc::clone(&results);
    e.add_strategy(
        session(),
        Box::new(Recorder::new("s", &log).on_kline(move |ctx, _| {
            // 0.0001 BTC at the last price 30000 is 3 USDT: under the 5 minimum.
            r.lock().unwrap().push(
                ctx.submit_order(market_buy(Quantity::new(dec!(0.0001))))
                    .map(|_| ()),
            );
            Ok(())
        })),
    )
    .unwrap();
    e.start().unwrap();
    e.handle(kline_event(0, Price::new(dec!(30000)), true));
    assert!(matches!(
        results.lock().unwrap().as_slice(),
        [Err(OrderError::MarketRule(
            MarketRuleViolation::NotionalTooSmall { .. }
        ))]
    ));
    assert!(e.take_commands().is_empty());
}

#[test]
fn exchange_rejection_reaches_strategy() {
    let mut e = engine();
    let log = log();
    let (id, request_id, sent) =
        submit_via_strategy(&mut e, &log, market_buy(Quantity::new(dec!(0.001))));
    entries(&log);
    let error = ExchangeError::Rejected {
        code: Some(-2010),
        message: "insufficient balance".into(),
    };
    e.handle(Event::CommandResult {
        request_id,
        result: Err(error),
    });
    let client_id = sent.client_order_id.unwrap();
    assert_eq!(
        entries(&log),
        [format!(
            "s:rejected:{client_id}:rejected by exchange (code Some(-2010)): insufficient balance"
        )]
    );
    let tracked = e.orders(id).get(&client_id).unwrap();
    assert!(!tracked.is_active());
    assert_eq!(tracked.status(), Some(OrderStatus::Rejected));
}

#[test]
fn cancel_before_ack_is_sent_once_acknowledged() {
    let mut e = engine();
    let log = log();
    let pending_cancel: Arc<Mutex<Option<ClientOrderId>>> = Arc::default();
    let p = Arc::clone(&pending_cancel);
    let mut step = 0;
    e.add_strategy(
        session(),
        Box::new(Recorder::new("s", &log).on_kline(move |ctx, _| {
            step += 1;
            if step == 1 {
                let id = ctx.submit_order(SubmitOrder::limit(
                    btcusdt(),
                    Side::Buy,
                    Price::new(dec!(20000)),
                    Quantity::new(dec!(0.001)),
                ))?;
                // Cancel right away, before the exchange has answered.
                ctx.cancel_order(&id)?;
                *p.lock().unwrap() = Some(id);
            }
            Ok(())
        })),
    )
    .unwrap();
    e.start().unwrap();
    e.handle(kline_event(0, Price::new(dec!(30000)), true));
    let cmds = e.take_commands();
    let [
        Command::SubmitOrder {
            request_id, order, ..
        },
    ] = cmds.as_slice()
    else {
        panic!("only the submit goes out first: {cmds:?}");
    };

    let ack = accepted(order, 9, OrderStatus::New, Quantity::ZERO, 1);
    e.handle(Event::CommandResult {
        request_id: *request_id,
        result: Ok(CommandOutput::OrderSubmitted(ack)),
    });
    let cmds = e.take_commands();
    assert!(
        matches!(cmds.as_slice(), [Command::CancelOrder { order_id, .. }] if order_id.as_str() == "9"),
        "{cmds:?}"
    );
    assert!(pending_cancel.lock().unwrap().is_some());
}

#[test]
fn user_stream_reconnect_triggers_resync() {
    let mut e = engine();
    let log = log();
    e.add_strategy(session(), Box::new(Recorder::new("s", &log)))
        .unwrap();
    e.start().unwrap();
    let conn = |stream, state| Event::Connection {
        session: session(),
        stream,
        state,
    };

    e.handle(conn(StreamKind::User, ConnectionState::Connected));
    e.handle(conn(StreamKind::Market, ConnectionState::Disconnected));
    e.handle(conn(StreamKind::Market, ConnectionState::Connected));
    assert!(
        e.take_commands().is_empty(),
        "first connect and market reconnects need no resync"
    );

    e.handle(conn(StreamKind::User, ConnectionState::Disconnected));
    e.handle(conn(StreamKind::User, ConnectionState::Connected));
    let cmds = e.take_commands();
    assert!(
        matches!(
            cmds.as_slice(),
            [Command::QueryBalances { .. }, Command::QueryOpenOrders { symbol, .. }] if *symbol == btcusdt()
        ),
        "{cmds:?}"
    );
    assert!(e.session(&session()).unwrap().is_user_connected());
}

#[test]
fn limit_price_outside_band_is_refused_locally() {
    let mut banded = market();
    banded.price_band = Some(arrakis_types::PriceBand {
        bid_up: dec!(1.2),
        bid_down: dec!(0.5),
        ask_up: dec!(2),
        ask_down: dec!(0.8),
    });
    let mut e = Engine::new(ManualClock::new(Timestamp::from_millis(1_700_000_000_000)));
    e.add_session(SessionState::new(
        session(),
        ExchangeId::Binance,
        MarketType::Spot,
        [banded],
    ))
    .unwrap();
    let log = log();
    let results = Arc::new(Mutex::new(Vec::new()));
    let r = Arc::clone(&results);
    e.add_strategy(
        session(),
        Box::new(Recorder::new("s", &log).on_kline(move |ctx, _| {
            for price in [dec!(14000), dec!(16000)] {
                let order = SubmitOrder::limit(
                    btcusdt(),
                    Side::Buy,
                    Price::new(price),
                    Quantity::new(dec!(0.001)),
                );
                r.lock().unwrap().push(ctx.submit_order(order).map(|_| ()));
            }
            Ok(())
        })),
    )
    .unwrap();
    e.start().unwrap();
    // Last price 30000: buys must be at least 15000.
    e.handle(kline_event(0, Price::new(dec!(30000)), true));
    let results = results.lock().unwrap();
    assert!(matches!(
        results[0],
        Err(OrderError::MarketRule(
            MarketRuleViolation::PriceOutOfBand { .. }
        ))
    ));
    assert!(results[1].is_ok());
    assert_eq!(e.take_commands().len(), 1, "only the in-band order is sent");
}
