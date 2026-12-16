use std::collections::HashMap;

use arrakis_types::{
    Balance, BalanceMap, BookTicker, Currency, ExchangeId, Market, MarketType, Network, Order,
    OrderId, Price, SessionId, Symbol, Venue,
};

/// What the engine knows about one exchange account: trading rules,
/// balances, every open order on the account (including ones placed outside
/// arrakis), and the latest prices.
#[derive(Debug, Clone)]
pub struct SessionState {
    pub id: SessionId,
    pub exchange: ExchangeId,
    pub market_type: MarketType,
    pub network: Network,
    markets: HashMap<Symbol, Market>,
    balances: BalanceMap,
    open_orders: HashMap<OrderId, Order>,
    book_tickers: HashMap<Symbol, BookTicker>,
    last_prices: HashMap<Symbol, Price>,
    pub(crate) market_connected: bool,
    pub(crate) user_connected: bool,
    /// The user stream dropped since the last resync, so account state may
    /// be missing updates.
    pub(crate) user_resync_needed: bool,
}

impl SessionState {
    pub fn new(
        id: SessionId,
        exchange: ExchangeId,
        market_type: MarketType,
        markets: impl IntoIterator<Item = Market>,
    ) -> Self {
        Self {
            id,
            exchange,
            market_type,
            network: Network::Mainnet,
            markets: markets.into_iter().map(|m| (m.symbol.clone(), m)).collect(),
            balances: BalanceMap::new(),
            open_orders: HashMap::new(),
            book_tickers: HashMap::new(),
            last_prices: HashMap::new(),
            market_connected: false,
            user_connected: false,
            user_resync_needed: false,
        }
    }

    /// The same session on the exchange's test network.
    pub fn with_network(mut self, network: Network) -> Self {
        self.network = network;
        self
    }

    /// Where this session's market data comes from.
    pub fn venue(&self) -> Venue {
        Venue::new(self.exchange, self.market_type, self.network)
    }

    pub fn market(&self, symbol: &Symbol) -> Option<&Market> {
        self.markets.get(symbol)
    }

    pub fn balances(&self) -> &BalanceMap {
        &self.balances
    }

    pub fn balance(&self, currency: &Currency) -> Option<&Balance> {
        self.balances.get(currency)
    }

    pub fn open_orders(&self) -> impl Iterator<Item = &Order> {
        self.open_orders.values()
    }

    pub fn book_ticker(&self, symbol: &Symbol) -> Option<&BookTicker> {
        self.book_tickers.get(symbol)
    }

    /// Last traded or closing price seen on the market stream.
    pub fn last_price(&self, symbol: &Symbol) -> Option<Price> {
        self.last_prices.get(symbol).copied()
    }

    /// Best guess of the current price: book mid, else last price.
    pub fn reference_price(&self, symbol: &Symbol) -> Option<Price> {
        self.book_ticker(symbol)
            .map(BookTicker::mid_price)
            .or_else(|| self.last_price(symbol))
    }

    pub fn is_market_connected(&self) -> bool {
        self.market_connected
    }

    pub fn is_user_connected(&self) -> bool {
        self.user_connected
    }

    pub fn set_balances(&mut self, balances: BalanceMap) {
        self.balances = balances;
    }

    pub(crate) fn update_balances(&mut self, changed: Vec<Balance>) {
        for b in changed {
            self.balances.insert(b.currency.clone(), b);
        }
    }

    pub(crate) fn apply_order(&mut self, order: &Order) {
        if order.status.is_active() {
            self.open_orders
                .insert(order.order_id.clone(), order.clone());
        } else {
            self.open_orders.remove(&order.order_id);
        }
    }

    /// Replaces the open orders of `symbol` with a fresh snapshot.
    pub fn set_open_orders(&mut self, symbol: &Symbol, orders: Vec<Order>) {
        self.open_orders.retain(|_, o| &o.symbol != symbol);
        for o in orders {
            self.apply_order(&o);
        }
    }

    pub(crate) fn set_book_ticker(&mut self, ticker: BookTicker) {
        self.book_tickers.insert(ticker.symbol.clone(), ticker);
    }

    pub(crate) fn set_last_price(&mut self, symbol: &Symbol, price: Price) {
        if let Some(p) = self.last_prices.get_mut(symbol) {
            *p = price;
        } else {
            self.last_prices.insert(symbol.clone(), price);
        }
    }
}
