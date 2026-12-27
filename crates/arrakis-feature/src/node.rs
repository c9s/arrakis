//! What a feature is made of: a [`Node`] (state, inputs in, output out) and
//! the [`FeatureKind`] that builds one per key, registered at compile time
//! with [`register_feature!`](crate::register_feature).

use std::collections::HashMap;

use arrakis_marketdata::{OrderBook, Topic};
use arrakis_types::{KLine, PublicTrade, Timestamp};
use serde::de::DeserializeOwned;

use crate::config::Source;
use crate::value::{Output, Schema, Status};

pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// One input event, for the input in slot `slot` of [`Node::on_input`].
#[derive(Debug, Clone, Copy)]
pub enum Input<'a> {
    /// The book changed (or went out of sync: check `is_synced`).
    Book(&'a OrderBook),
    /// A new trade, each once, in order.
    Trade(&'a PublicTrade),
    /// A closed kline, each once, in order (history first).
    KLine(&'a KLine),
    /// The feature this one reads published: the number it reads (`None`
    /// when not computable) and that feature's status.
    Number(Option<f64>, Status),
    /// The market data feed dropped: trades or klines may be missing until
    /// the next one. (Books come as [`Input::Book`] out of sync.)
    Disconnected,
}

/// A feature for one key: keeps its own state, updated by its inputs, and
/// says what it is now.
///
/// The engine calls [`on_input`](Node::on_input) for every input event and
/// [`compute`](Node::compute) when the node is due: after an input asked
/// for it (at most once per `min_interval_ms`), or on its timer
/// (`every_ms`). So `on_input` keeps whatever has to see every event (a
/// trade window, an average over klines); books are read in `compute`,
/// through [`Ctx`], only when due.
pub trait Node: Send {
    fn schema(&self) -> Schema;

    /// Closed klines to see before the first value, per kline input.
    fn warmup(&self) -> usize {
        0
    }

    /// Returns true to be computed (for nodes without a timer).
    fn on_input(&mut self, slot: usize, input: Input<'_>) -> bool;

    /// What the node is at `now`.
    fn compute(&mut self, ctx: &Ctx<'_>, now: Timestamp) -> Output;
}

/// A node's view of its inputs' current state while it computes.
pub struct Ctx<'a> {
    pub(crate) books: &'a HashMap<Topic, OrderBook>,
    pub(crate) inputs: &'a [Source],
}

impl<'a> Ctx<'a> {
    /// The book of input `slot`, synced or not; `None` for an input that is
    /// not a book.
    pub fn book(&self, slot: usize) -> Option<&'a OrderBook> {
        match self.inputs.get(slot)? {
            Source::Topic(topic) => self.books.get(topic),
            Source::Feature { .. } => None,
        }
    }

    pub fn len(&self) -> usize {
        self.inputs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.inputs.is_empty()
    }
}

/// The data a kind's inputs are taken from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    Depth,
    Trade,
    /// Needs `interval` in the feature's config.
    KLine,
}

/// How a kind is instantiated, and so what its keys are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// One market: a node per venue and symbol, key `binance:spot:BTCUSDT`,
    /// one input.
    Market(Channel),
    /// One symbol across venues: a node per symbol, key `BTCUSDT`, an input
    /// per venue (in the config's order) that lists it.
    AcrossVenues(Channel),
    /// Another feature's number (`of = "name"` or `"name.field"`): a node
    /// per key of that feature, one input.
    Feature,
    /// Several features by name (`of = { a = "x.mid", b = "y" }`): a node
    /// per key they meet on (equal keys, or a symbol and a market key of
    /// that symbol; `@venue` reads one venue's keys as symbols), an input
    /// per name, sorted ([`Instance::names`]).
    Features,
}

/// Who a node is built for.
#[derive(Debug, Clone)]
pub struct Instance {
    /// `binance:spot:BTCUSDT`, `BTCUSDT`, or the key of the feature read.
    pub key: String,
    /// For [`Shape::AcrossVenues`]: the venue of each input slot
    /// (`binance:spot`); empty otherwise.
    pub venues: Vec<String>,
    /// For [`Shape::Features`]: the name of each input slot, as the config
    /// gives them (`of = { a = "...", b = "..." }`, sorted); empty otherwise.
    pub names: Vec<String>,
    /// For [`Shape::Market`] and [`Shape::AcrossVenues`] with
    /// [`Channel::KLine`]: the kline interval.
    pub interval: Option<arrakis_types::Interval>,
    /// Its timer, if it has one (the config's `every_ms`, or the kind's).
    pub every_ms: Option<u64>,
}

/// A kind of feature that the config can name (`kind = "..."`).
pub trait FeatureKind {
    /// Must be unique.
    const NAME: &'static str;
    /// One line, for `arrakis feature kinds`.
    const DESCRIPTION: &'static str;
    const SHAPE: Shape;
    /// Its timer when the config gives no `every_ms` (`None`: on input).
    const EVERY_MS: Option<u64> = None;
    /// Its own settings: every key of its `[[features]]` entry the engine
    /// does not read itself. Should deny unknown fields.
    type Params: DeserializeOwned;

    /// Refuse settings that parse but make no sense here.
    fn build(params: &Self::Params, instance: &Instance) -> Result<Box<dyn Node>, BoxError>;
}

type Build = fn(&toml::Table, &Instance) -> Result<Box<dyn Node>, BuildError>;

/// A registered kind, as collected by [`register_feature!`](crate::register_feature).
pub struct Registration {
    pub name: &'static str,
    pub description: &'static str,
    pub shape: Shape,
    pub every_ms: Option<u64>,
    build: Build,
}

impl Registration {
    pub const fn of<K: FeatureKind>() -> Self {
        Self {
            name: K::NAME,
            description: K::DESCRIPTION,
            shape: K::SHAPE,
            every_ms: K::EVERY_MS,
            build: build_as::<K>,
        }
    }

    pub fn build(
        &self,
        params: &toml::Table,
        instance: &Instance,
    ) -> Result<Box<dyn Node>, BuildError> {
        (self.build)(params, instance)
    }
}

fn build_as<K: FeatureKind>(
    params: &toml::Table,
    instance: &Instance,
) -> Result<Box<dyn Node>, BuildError> {
    let parsed: K::Params = params.clone().try_into().map_err(BuildError::Params)?;
    K::build(&parsed, instance).map_err(BuildError::Invalid)
}

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("invalid settings: {0}")]
    Params(toml::de::Error),
    #[error("{0}")]
    Invalid(BoxError),
}

inventory::collect!(Registration);

/// Registers a [`FeatureKind`] so the config can name it.
#[macro_export]
macro_rules! register_feature {
    ($ty:ty) => {
        $crate::__private::inventory::submit! {
            $crate::Registration::of::<$ty>()
        }
    };
}

/// Every registered kind, sorted by name.
pub fn kinds() -> Vec<&'static Registration> {
    let mut all: Vec<_> = inventory::iter::<Registration>.into_iter().collect();
    all.sort_by_key(|r| r.name);
    all
}

pub fn find(name: &str) -> Option<&'static Registration> {
    inventory::iter::<Registration>
        .into_iter()
        .find(|r| r.name == name)
}
