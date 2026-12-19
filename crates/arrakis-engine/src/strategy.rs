use arrakis_types::{
    BookTicker, ExchangeError, KLine, Order, PublicTrade, SubmitOrder, Subscription, Ticker, Trade,
};

use crate::{Context, OrderBook};

/// Error type strategies return from their hooks.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub type HookResult = Result<(), BoxError>;

/// A trading strategy bound to one session.
///
/// The engine calls the hooks one at a time from a single thread, so a
/// strategy keeps its state in plain fields and mutates it through
/// `&mut self`: no locks. Hooks must not block; to act on the exchange they
/// go through the [`Context`], which queues commands and returns at once.
/// Results come back later as further hook calls.
///
/// An error from a hook is logged and the engine carries on, except from
/// [`Strategy::on_start`], which aborts startup.
pub trait Strategy: Send + 'static {
    /// Instance id, unique within one engine. Used in logs.
    fn id(&self) -> &str;

    /// Market data this strategy needs. Read once, when it is added.
    fn subscriptions(&self) -> Vec<Subscription>;

    /// How many closed klines of each subscribed kline channel to replay
    /// through [`Strategy::on_kline_closed`] before going live, to warm up
    /// indicators. During the replay `ctx.is_live()` is false and orders
    /// are refused.
    fn kline_warmup(&self) -> usize {
        0
    }

    /// Called once after warmup, before any live event.
    fn on_start(&mut self, _ctx: &mut Context<'_>) -> HookResult {
        Ok(())
    }

    fn on_kline_closed(&mut self, _ctx: &mut Context<'_>, _kline: &KLine) -> HookResult {
        Ok(())
    }

    fn on_book_ticker(&mut self, _ctx: &mut Context<'_>, _ticker: &BookTicker) -> HookResult {
        Ok(())
    }

    fn on_market_trade(&mut self, _ctx: &mut Context<'_>, _trade: &PublicTrade) -> HookResult {
        Ok(())
    }

    /// Rolling 24h statistics; needs a [`Subscription::Ticker`].
    fn on_ticker(&mut self, _ctx: &mut Context<'_>, _ticker: &Ticker) -> HookResult {
        Ok(())
    }

    /// A subscribed order book changed. Called only while the book is in
    /// sync; between a gap or disconnect and the next snapshot,
    /// [`Context::order_book`] returns `None` and this is not called.
    fn on_order_book(&mut self, _ctx: &mut Context<'_>, _book: &OrderBook) -> HookResult {
        Ok(())
    }

    /// One of this strategy's orders changed status or filled further.
    fn on_order_update(&mut self, _ctx: &mut Context<'_>, _order: &Order) -> HookResult {
        Ok(())
    }

    /// The exchange refused an order this strategy submitted.
    fn on_order_rejected(
        &mut self,
        _ctx: &mut Context<'_>,
        _request: &SubmitOrder,
        _error: &ExchangeError,
    ) -> HookResult {
        Ok(())
    }

    /// A fill of one of this strategy's orders. The position in the context
    /// already includes it. Called once per fill, even if the exchange
    /// reports it twice.
    fn on_trade(&mut self, _ctx: &mut Context<'_>, _trade: &Trade) -> HookResult {
        Ok(())
    }

    /// Called once on shutdown. Orders submitted or canceled here are sent
    /// before the runtime exits.
    fn on_shutdown(&mut self, _ctx: &mut Context<'_>) -> HookResult {
        Ok(())
    }
}
