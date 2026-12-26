//! What to compute, as TOML, and the [`Plan`] made from it:
//!
//! ```toml
//! min_interval_ms = 100            # a node fed by input runs at most this often
//!
//! [[features]]
//! name = "spread"                  # topics feature:spread:<venue>:<symbol>
//! kind = "spread_bps"
//! venues = ["binance:spot", "okx:spot"]
//! symbols = ["BTCUSDT", "ETHUSDT"]
//!
//! [[features]]
//! name = "rv_1m"
//! kind = "realized_vol"
//! venues = ["binance:spot"]
//! symbols = ["BTCUSDT"]
//! interval = "1m"
//! window = 60                      # the kind's own settings
//!
//! [[features]]
//! name = "premium"                 # topics feature:premium:<symbol>
//! kind = "venue_premium"           # one symbol across the venues
//! venues = ["binance:spot", "okx:spot", "bybit:spot"]
//! symbols = ["BTCUSDT"]
//!
//! [[features]]
//! name = "spread_z"
//! kind = "zscore"
//! of = "spread"                    # one per key of feature "spread"
//! every_ms = 1000                  # sample on a timer
//! ```
//!
//! Features may read features defined anywhere in the file; the plan
//! orders nodes so each comes after what it reads.

use std::collections::HashMap;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use arrakis_marketdata::Topic;
use arrakis_types::Interval;
use serde::Deserialize;

use crate::node::{BuildError, Channel, Instance, Node, Registration, Shape, find, kinds};
use crate::value::Schema;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeatureConfig {
    /// A node computed on input runs at most once per this many ms (0: on
    /// every input). Timers (`every_ms`) are not limited by it.
    #[serde(default = "default_min_interval")]
    pub min_interval_ms: u64,
    #[serde(default)]
    pub features: Vec<FeatureSpec>,
}

fn default_min_interval() -> u64 {
    100
}

/// One `[[features]]` entry. Keys other than these go to the kind.
#[derive(Debug, Clone, Deserialize)]
pub struct FeatureSpec {
    /// Unique; in every topic of the feature: `feature:<name>:<key>`.
    pub name: String,
    pub kind: String,
    /// `binance:spot`, `okx:spot`, `binance:usdt_futures`.
    #[serde(default)]
    pub venues: Vec<String>,
    #[serde(default)]
    pub symbols: Vec<String>,
    /// For kinds on klines.
    #[serde(default)]
    pub interval: Option<Interval>,
    /// For kinds on another feature: `name`, or `name.field` of a record.
    #[serde(default)]
    pub of: Option<String>,
    /// Compute on this timer (aligned to the epoch) instead of on input;
    /// kinds may have their own default.
    #[serde(default)]
    pub every_ms: Option<u64>,
    #[serde(flatten)]
    pub params: toml::Table,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{0}")]
    Invalid(String),
}

fn invalid(message: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(message.into())
}

/// Where one input slot of a node reads from.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Source {
    Topic(Topic),
    /// Node `node` of the plan (always an earlier one), the scalar or one
    /// field of its record.
    Feature {
        node: usize,
        field: Option<usize>,
    },
}

/// One node to run: a feature for one key.
pub struct NodePlan {
    /// `feature:<name>:<key>`.
    pub topic: Arc<str>,
    pub feature: String,
    pub key: String,
    pub kind: &'static Registration,
    pub inputs: Vec<Source>,
    /// Its timer, if it has one.
    pub every_ms: Option<u64>,
    pub schema: Schema,
    /// Same kind, settings and inputs (all the way up): same fingerprint.
    /// A reconfigured engine keeps a node, and its state, only if this
    /// did not change.
    pub fingerprint: u64,
    pub(crate) node: Box<dyn Node>,
}

impl std::fmt::Debug for NodePlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodePlan")
            .field("topic", &self.topic)
            .field("kind", &self.kind.name)
            .field("inputs", &self.inputs)
            .field("every_ms", &self.every_ms)
            .field("schema", &self.schema)
            .finish()
    }
}

/// The config checked and expanded: one node per feature and key, ordered
/// so every node comes after the nodes it reads. Nodes are built here, so a
/// plan that exists runs.
#[derive(Debug)]
pub struct Plan {
    pub min_interval_ms: u64,
    pub nodes: Vec<NodePlan>,
    /// Market data topics the config names that were not available
    /// ([`FeatureConfig::plan_with`]): their markets are left out.
    pub missing: Vec<Topic>,
}

impl Plan {
    pub fn topics(&self) -> impl Iterator<Item = &str> {
        self.nodes.iter().map(|n| &*n.topic)
    }
}

impl FeatureConfig {
    pub fn plan(&self) -> Result<Plan, ConfigError> {
        self.plan_with(|_| true)
    }

    /// Like [`plan`](Self::plan), leaving out markets whose topic `has`
    /// refuses (what the market data server does not publish): a market
    /// feature on it is not built, a cross-venue one goes without that
    /// venue.
    pub fn plan_with(&self, has: impl Fn(&Topic) -> bool) -> Result<Plan, ConfigError> {
        let order = self.order()?;
        let mut nodes: Vec<NodePlan> = Vec::new();
        let mut missing = Vec::new();
        // Per feature name: its nodes, by index into `nodes`.
        let mut built: HashMap<&str, Vec<usize>> = HashMap::new();

        for &f in &order {
            let spec = &self.features[f];
            let kind = find(&spec.kind).expect("checked by order");
            let every_ms = spec.every_ms.or(kind.every_ms);
            if every_ms == Some(0) {
                return Err(invalid(format!(
                    "feature {:?}: every_ms must be above 0",
                    spec.name
                )));
            }
            let make = |key: String,
                        instance: Instance,
                        inputs: Vec<Source>,
                        nodes: &mut Vec<NodePlan>| {
                let node = kind
                    .build(&spec.params, &instance)
                    .map_err(|e: BuildError| {
                        invalid(format!("feature {:?} ({key}): {e}", spec.name))
                    })?;
                let mut hasher = DefaultHasher::new();
                kind.name.hash(&mut hasher);
                toml::Value::Table(spec.params.clone())
                    .to_string()
                    .hash(&mut hasher);
                every_ms.hash(&mut hasher);
                instance.venues.hash(&mut hasher);
                instance.interval.hash(&mut hasher);
                for input in &inputs {
                    match input {
                        Source::Topic(t) => t.hash(&mut hasher),
                        Source::Feature { node, field } => {
                            let up: &NodePlan = &nodes[*node];
                            up.topic.hash(&mut hasher);
                            up.fingerprint.hash(&mut hasher);
                            field.hash(&mut hasher);
                        }
                    }
                }
                let plan = NodePlan {
                    topic: format!("feature:{}:{key}", spec.name).into(),
                    feature: spec.name.clone(),
                    key,
                    kind,
                    inputs,
                    every_ms,
                    schema: node.schema(),
                    fingerprint: hasher.finish(),
                    node,
                };
                nodes.push(plan);
                Ok::<usize, ConfigError>(nodes.len() - 1)
            };

            let mut mine = Vec::new();
            match kind.shape {
                Shape::Market(channel) | Shape::AcrossVenues(channel) => {
                    if spec.venues.is_empty() || spec.symbols.is_empty() {
                        return Err(invalid(format!(
                            "feature {:?}: kind {} needs venues and symbols",
                            spec.name, kind.name
                        )));
                    }
                    if spec.of.is_some() {
                        return Err(invalid(format!(
                            "feature {:?}: kind {} reads market data, not `of`",
                            spec.name, kind.name
                        )));
                    }
                    let interval = match (channel, spec.interval) {
                        (Channel::KLine, None) => {
                            return Err(invalid(format!(
                                "feature {:?}: kind {} reads klines: give `interval`",
                                spec.name, kind.name
                            )));
                        }
                        (Channel::KLine, Some(i)) => Some(i),
                        (_, Some(_)) => {
                            return Err(invalid(format!(
                                "feature {:?}: kind {} takes no `interval`",
                                spec.name, kind.name
                            )));
                        }
                        (_, None) => None,
                    };
                    for symbol in &spec.symbols {
                        let mut venues = Vec::new();
                        let mut inputs = Vec::new();
                        for venue in &spec.venues {
                            let topic = market_topic(venue, channel, symbol, interval)
                                .map_err(|e| invalid(format!("feature {:?}: {e}", spec.name)))?;
                            if !has(&topic) {
                                missing.push(topic);
                                continue;
                            }
                            if kind.shape == Shape::AcrossVenues(channel) {
                                venues.push(venue.clone());
                                inputs.push(Source::Topic(topic));
                            } else {
                                let instance = Instance {
                                    key: format!("{venue}:{symbol}"),
                                    venues: Vec::new(),
                                    interval,
                                };
                                let key = instance.key.clone();
                                mine.push(make(
                                    key,
                                    instance,
                                    vec![Source::Topic(topic)],
                                    &mut nodes,
                                )?);
                            }
                        }
                        if kind.shape == Shape::AcrossVenues(channel) && !inputs.is_empty() {
                            let instance = Instance {
                                key: symbol.clone(),
                                venues,
                                interval,
                            };
                            mine.push(make(symbol.clone(), instance, inputs, &mut nodes)?);
                        }
                    }
                }
                Shape::Feature => {
                    if !spec.venues.is_empty()
                        || !spec.symbols.is_empty()
                        || spec.interval.is_some()
                    {
                        return Err(invalid(format!(
                            "feature {:?}: kind {} reads `of`; venues, symbols and interval come from there",
                            spec.name, kind.name
                        )));
                    }
                    let of = spec.of.as_deref().expect("checked by order");
                    let (name, field) = split_of(of);
                    for &up in built.get(name).map(Vec::as_slice).unwrap_or_default() {
                        let schema = &nodes[up].schema;
                        let field = match (schema, field) {
                            (Schema::Scalar, None) => None,
                            (Schema::Scalar, Some(f)) => {
                                return Err(invalid(format!(
                                    "feature {:?}: {name:?} is a number, it has no field {f:?}",
                                    spec.name
                                )));
                            }
                            (Schema::Record(fields), None) => {
                                return Err(invalid(format!(
                                    "feature {:?}: {name:?} is a record: read one field ({})",
                                    spec.name,
                                    fields.iter().map(|f| format!("{name}.{f}")).collect::<Vec<_>>().join(", ")
                                )));
                            }
                            (Schema::Record(fields), Some(f)) => Some(schema.field(f).ok_or_else(|| {
                                invalid(format!(
                                    "feature {:?}: {name:?} ({}) has no field {f:?} (fields: {})",
                                    spec.name,
                                    nodes[up].key,
                                    fields.join(", ")
                                ))
                            })?),
                        };
                        let instance = Instance {
                            key: nodes[up].key.clone(),
                            venues: Vec::new(),
                            interval: None,
                        };
                        let key = instance.key.clone();
                        mine.push(make(
                            key,
                            instance,
                            vec![Source::Feature { node: up, field }],
                            &mut nodes,
                        )?);
                    }
                }
            }
            built.insert(&spec.name, mine);
        }
        missing.sort();
        missing.dedup();
        Ok(Plan {
            min_interval_ms: self.min_interval_ms,
            nodes,
            missing,
        })
    }

    /// Checks names, kinds and `of`, and orders the features so each comes
    /// after what it reads (config order otherwise).
    fn order(&self) -> Result<Vec<usize>, ConfigError> {
        let mut index = HashMap::new();
        for (i, spec) in self.features.iter().enumerate() {
            if spec.name.is_empty() || spec.name.contains([':', '.', ' ']) {
                return Err(invalid(format!(
                    "feature name {:?}: give a name without ':', '.' or spaces",
                    spec.name
                )));
            }
            if index.insert(spec.name.as_str(), i).is_some() {
                return Err(invalid(format!("feature {:?} is defined twice", spec.name)));
            }
            let Some(kind) = find(&spec.kind) else {
                return Err(invalid(format!(
                    "feature {:?}: unknown kind {:?} (kinds: {})",
                    spec.name,
                    spec.kind,
                    kinds()
                        .iter()
                        .map(|k| k.name)
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            };
            if kind.shape == Shape::Feature && spec.of.is_none() {
                return Err(invalid(format!(
                    "feature {:?}: kind {} reads another feature: give `of`",
                    spec.name, kind.name
                )));
            }
        }
        // Kahn's algorithm, taking the first ready feature in config order.
        let reads = |i: usize| -> Result<Option<usize>, ConfigError> {
            let Some(of) = &self.features[i].of else {
                return Ok(None);
            };
            let (name, _) = split_of(of);
            index.get(name).copied().map(Some).ok_or_else(|| {
                invalid(format!(
                    "feature {:?} reads {name:?}, which is not defined",
                    self.features[i].name
                ))
            })
        };
        let mut done = vec![false; self.features.len()];
        let mut order = Vec::with_capacity(self.features.len());
        while order.len() < self.features.len() {
            let mut next = None;
            for i in 0..self.features.len() {
                if !done[i] && reads(i)?.is_none_or(|up| done[up]) {
                    next = Some(i);
                    break;
                }
            }
            let Some(i) = next else {
                let stuck: Vec<&str> = (0..self.features.len())
                    .filter(|&i| !done[i])
                    .map(|i| self.features[i].name.as_str())
                    .collect();
                return Err(invalid(format!(
                    "features read each other in a cycle: {}",
                    stuck.join(", ")
                )));
            };
            done[i] = true;
            order.push(i);
        }
        Ok(order)
    }
}

fn split_of(of: &str) -> (&str, Option<&str>) {
    match of.split_once('.') {
        Some((name, field)) => (name, Some(field)),
        None => (of, None),
    }
}

fn market_topic(
    venue: &str,
    channel: Channel,
    symbol: &str,
    interval: Option<Interval>,
) -> Result<Topic, String> {
    let text = match (channel, interval) {
        (Channel::Depth, _) => format!("{venue}:depth:{symbol}"),
        (Channel::Trade, _) => format!("{venue}:trade:{symbol}"),
        (Channel::KLine, Some(i)) => format!("{venue}:kline:{symbol}:{i}"),
        (Channel::KLine, None) => unreachable!("checked before"),
    };
    text.parse().map_err(|e| format!("{e}"))
}
