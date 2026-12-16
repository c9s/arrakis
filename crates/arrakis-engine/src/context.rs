use std::collections::HashMap;

use arrakis_marketdata::{KLineSeries, MarketData, OrderBook, Topic};
use arrakis_types::{
    Balance, ClientOrderId, Command, Currency, Interval, Market, MarketRuleViolation, OrderKind,
    SessionId, SubmitOrder, Symbol, Timestamp,
};

use crate::dispatch::{Dispatcher, Pending};
use crate::order_store::{CancelState, OrderStore};
use crate::{Position, SessionState, StrategyId};

/// Why the engine refused to send an order request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OrderError {
    #[error("orders are refused during warmup")]
    NotLive,
    #[error("unknown symbol {0}")]
    UnknownSymbol(Symbol),
    #[error(transparent)]
    MarketRule(#[from] MarketRuleViolation),
    #[error("unknown order {0}")]
    UnknownOrder(ClientOrderId),
    #[error("order {0} is no longer active")]
    NotActive(ClientOrderId),
}

/// A strategy's view of the engine during one hook call.
pub struct Context<'a> {
    pub(crate) now: Timestamp,
    pub(crate) live: bool,
    pub(crate) strategy: StrategyId,
    pub(crate) session: &'a SessionState,
    pub(crate) orders: &'a mut OrderStore,
    pub(crate) positions: &'a HashMap<Symbol, Position>,
    pub(crate) dispatch: &'a mut Dispatcher,
    pub(crate) market_data: &'a MarketData,
}

impl Context<'_> {
    /// Engine time: wall clock live, data time in a backtest.
    pub fn now(&self) -> Timestamp {
        self.now
    }

    /// False while replaying warmup klines.
    pub fn is_live(&self) -> bool {
        self.live
    }

    pub fn session(&self) -> &SessionState {
        self.session
    }

    pub fn session_id(&self) -> &SessionId {
        &self.session.id
    }

    pub fn market(&self, symbol: &Symbol) -> Option<&Market> {
        self.session.market(symbol)
    }

    /// Closed klines of a channel some strategy on this venue subscribed
    /// to, oldest first and without gaps, up to the newest one delivered.
    /// Keeps as many as the largest [`kline_warmup`] among those strategies
    /// (at least one). During warmup it grows kline by kline, so it never
    /// shows a kline the hook has not been called with yet.
    ///
    /// [`kline_warmup`]: crate::Strategy::kline_warmup
    pub fn klines(&self, symbol: &Symbol, interval: Interval) -> Option<&KLineSeries> {
        self.market_data.klines(&Topic::kline(
            self.session.venue(),
            symbol.clone(),
            interval,
        ))
    }

    /// The order book of a symbol some strategy on this venue subscribed
    /// to with [`Subscription::Depth`], while it is in sync.
    ///
    /// [`Subscription::Depth`]: arrakis_types::Subscription::Depth
    pub fn order_book(&self, symbol: &Symbol) -> Option<&OrderBook> {
        self.market_data
            .book(&Topic::depth(self.session.venue(), symbol.clone()))
            .filter(|b| b.is_synced())
    }

    pub fn balance(&self, currency: &Currency) -> Option<&Balance> {
        self.session.balance(currency)
    }

    /// This strategy's position in `symbol`, if it has traded it.
    pub fn position(&self, symbol: &Symbol) -> Option<&Position> {
        self.positions.get(symbol)
    }

    /// This strategy's orders.
    pub fn orders(&self) -> &OrderStore {
        self.orders
    }

    /// Normalizes `order` to the market's rules (price to tick, quantity
    /// down to step), checks it, assigns a client order id unless it has
    /// one, and queues it for the exchange. Returns the client order id;
    /// the outcome arrives through `on_order_update` or
    /// `on_order_rejected`.
    pub fn submit_order(&mut self, mut order: SubmitOrder) -> Result<ClientOrderId, OrderError> {
        if !self.live {
            return Err(OrderError::NotLive);
        }
        let market = self
            .session
            .market(&order.symbol)
            .ok_or_else(|| OrderError::UnknownSymbol(order.symbol.clone()))?;
        order.quantity = market.trunc_quantity(order.quantity);
        order.kind = round_kind(order.kind, market);
        let reference = order
            .kind
            .price()
            .or(order.kind.stop_price())
            .or_else(|| self.session.reference_price(&order.symbol));
        if let (Some(price), Some(market_price)) = (
            order.kind.price(),
            self.session.reference_price(&order.symbol),
        ) {
            market.check_price_band(order.side, price, market_price)?;
        }
        match reference {
            Some(price) => market.check(price, order.quantity)?,
            None if order.quantity < market.min_quantity || order.quantity.is_zero() => {
                return Err(MarketRuleViolation::QuantityTooSmall {
                    quantity: order.quantity,
                    min: market.min_quantity,
                }
                .into());
            }
            None => {}
        }

        let client_order_id = match &order.client_order_id {
            Some(id) => id.clone(),
            None => {
                let id = self.dispatch.next_client_order_id();
                order.client_order_id = Some(id.clone());
                id
            }
        };
        self.dispatch
            .client_routes
            .insert(client_order_id.clone(), self.strategy);
        self.orders.insert(order.clone(), self.now);
        let session = self.session.id.clone();
        self.dispatch.send(
            |request_id| Command::SubmitOrder {
                request_id,
                session,
                order,
            },
            Pending::Submit {
                strategy: self.strategy,
                client_order_id: client_order_id.clone(),
            },
        );
        Ok(client_order_id)
    }

    /// Requests cancellation of one of this strategy's orders. If the
    /// exchange has not acknowledged the order yet, the cancel is sent as
    /// soon as it does.
    pub fn cancel_order(&mut self, id: &ClientOrderId) -> Result<(), OrderError> {
        if !self.live {
            return Err(OrderError::NotLive);
        }
        let session = self.session.id.clone();
        let strategy = self.strategy;
        let tracked = self
            .orders
            .get_mut(id)
            .ok_or_else(|| OrderError::UnknownOrder(id.clone()))?;
        if !tracked.is_active() {
            return Err(OrderError::NotActive(id.clone()));
        }
        if tracked.cancel != CancelState::None {
            return Ok(());
        }
        match tracked.order_id() {
            Some(order_id) => {
                tracked.cancel = CancelState::Sent;
                let symbol = tracked.symbol().clone();
                self.dispatch.send(
                    |request_id| Command::CancelOrder {
                        request_id,
                        session,
                        symbol,
                        order_id,
                    },
                    Pending::Cancel {
                        strategy,
                        client_order_id: id.clone(),
                    },
                );
            }
            None => tracked.cancel = CancelState::Requested,
        }
        Ok(())
    }

    /// Cancels every active order this strategy has in `symbol`. Orders
    /// placed by others on the same account are left alone.
    pub fn cancel_orders(&mut self, symbol: &Symbol) -> Result<(), OrderError> {
        let ids: Vec<ClientOrderId> = self
            .orders
            .active_for(symbol)
            .map(|o| o.client_order_id().clone())
            .collect();
        for id in ids {
            self.cancel_order(&id)?;
        }
        Ok(())
    }
}

fn round_kind(kind: OrderKind, market: &Market) -> OrderKind {
    let r = |p| market.round_price(p);
    match kind {
        OrderKind::Market => OrderKind::Market,
        OrderKind::Limit {
            price,
            time_in_force,
            post_only,
        } => OrderKind::Limit {
            price: r(price),
            time_in_force,
            post_only,
        },
        OrderKind::StopMarket { stop_price } => OrderKind::StopMarket {
            stop_price: r(stop_price),
        },
        OrderKind::StopLimit {
            stop_price,
            price,
            time_in_force,
        } => OrderKind::StopLimit {
            stop_price: r(stop_price),
            price: r(price),
            time_in_force,
        },
        OrderKind::TakeProfitMarket { stop_price } => OrderKind::TakeProfitMarket {
            stop_price: r(stop_price),
        },
        OrderKind::TakeProfitLimit {
            stop_price,
            price,
            time_in_force,
        } => OrderKind::TakeProfitLimit {
            stop_price: r(stop_price),
            price: r(price),
            time_in_force,
        },
    }
}
