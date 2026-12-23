//! What to price, as TOML (`[pricing]` in the pricing server's config):
//!
//! ```toml
//! min_interval_ms = 100          # each output at most this often
//! pegs = [["USD", "USDT"]]       # currencies taken as equal
//!
//! [depth]                         # depth quotes and liquidity, every source book
//! notional = 10000                # quote at this much taken from each side...
//! currency = "USD"                # ...counted in this currency
//! band = 0.01                     # liquidity within 1% of the mid
//!
//! [fees]                          # taker fee per venue
//! "binance:spot" = 0.001
//!
//! [[fx]]                          # rates from books (1 USDT = mid TWD)
//! book = "max:spot:depth:USDTTWD"
//!
//! [[indexes]]
//! name = "BTCUSDT"
//! quote = "USDT"
//! sources = ["binance:spot:depth:BTCUSDT", { book = "kraken:spot:depth:BTCUSD", quote = "USD" }]
//! also = ["TWD"]                  # also published converted
//!
//! [[marks]]
//! name = "BTCUSDT-PERP"
//! index = "BTCUSDT"
//! book = "binance:usdt_futures:depth:BTCUSDT"
//! trades = "binance:usdt_futures:trade:BTCUSDT"
//! ```

use std::collections::{BTreeMap, HashSet};

use arrakis_marketdata::Topic;
use arrakis_types::Subscription;
use rust_decimal::Decimal;
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PricingConfig {
    /// Each output is published at most once per this many ms (0: on every change).
    #[serde(default = "default_min_interval")]
    pub min_interval_ms: u64,
    #[serde(default)]
    pub pegs: Vec<[String; 2]>,
    #[serde(default)]
    pub depth: DepthConfig,
    /// Taker fee (0.001 is 0.1%) per venue (`binance:spot`); 0 when missing.
    #[serde(default)]
    pub fees: BTreeMap<String, Decimal>,
    #[serde(default)]
    pub fx: Vec<Source>,
    #[serde(default)]
    pub indexes: Vec<IndexConfig>,
    #[serde(default)]
    pub marks: Vec<MarkConfig>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DepthConfig {
    #[serde(default = "default_notional")]
    pub notional: Decimal,
    #[serde(default = "default_currency")]
    pub currency: String,
    #[serde(default = "default_band")]
    pub band: Decimal,
}

impl Default for DepthConfig {
    fn default() -> Self {
        Self {
            notional: default_notional(),
            currency: default_currency(),
            band: default_band(),
        }
    }
}

/// A book topic, with its base and quote currencies when the symbol does
/// not tell them (they are read off known quote suffixes otherwise).
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum Source {
    Topic(String),
    Detailed {
        book: String,
        #[serde(default)]
        base: Option<String>,
        #[serde(default)]
        quote: Option<String>,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IndexConfig {
    pub name: String,
    /// The currency the index is priced in; sources in others are converted.
    pub quote: String,
    pub sources: Vec<Source>,
    /// Sources further than this from the median (0.01 is 1%) are left out.
    #[serde(default = "default_max_deviation")]
    pub max_deviation: Decimal,
    #[serde(default)]
    pub weighting: Weighting,
    /// The most one source may weigh (0.4 is 40%), what is over spread over
    /// the others in proportion; with too few sources to keep under it, they
    /// count equally.
    #[serde(default)]
    pub max_weight: Option<Decimal>,
    /// Fewer sources in sync than this: no index.
    #[serde(default = "default_min_sources")]
    pub min_sources: usize,
    /// Currencies the index is also published in.
    #[serde(default)]
    pub also: Vec<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Weighting {
    /// Each source counts the same.
    #[default]
    Equal,
    /// By the value of its book within the depth band of its mid.
    Liquidity,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkConfig {
    pub name: String,
    /// The index the contract follows.
    pub index: String,
    /// The contract's own book.
    pub book: String,
    #[serde(default)]
    pub trades: Option<String>,
    /// Half-life of the basis (contract mid − index) average, seconds.
    #[serde(default = "default_basis_half_life")]
    pub basis_half_life_secs: u64,
}

fn default_min_interval() -> u64 {
    100
}
fn default_notional() -> Decimal {
    Decimal::from(10_000)
}
fn default_currency() -> String {
    "USD".into()
}
fn default_band() -> Decimal {
    Decimal::new(1, 2)
}
fn default_max_deviation() -> Decimal {
    Decimal::new(1, 2)
}
fn default_min_sources() -> usize {
    1
}
fn default_basis_half_life() -> u64 {
    600
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("{0}")]
    Invalid(String),
}

fn invalid(message: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(message.into())
}

/// A book the config names, with its currencies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BookSpec {
    pub topic: Topic,
    pub base: String,
    pub quote: String,
}

/// The config checked: topics parsed, currencies known, names unique.
#[derive(Debug, Clone)]
pub struct Plan {
    pub min_interval_ms: u64,
    pub pegs: Vec<[String; 2]>,
    pub depth: DepthConfig,
    pub fees: BTreeMap<String, Decimal>,
    pub fx: Vec<BookSpec>,
    pub indexes: Vec<IndexPlan>,
    pub marks: Vec<MarkPlan>,
}

#[derive(Debug, Clone)]
pub struct IndexPlan {
    pub name: String,
    pub quote: String,
    pub sources: Vec<BookSpec>,
    pub max_deviation: Decimal,
    pub weighting: Weighting,
    pub max_weight: Option<Decimal>,
    pub min_sources: usize,
    pub also: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct MarkPlan {
    pub name: String,
    /// Position in [`Plan::indexes`].
    pub index: usize,
    pub book: BookSpec,
    pub trades: Option<Topic>,
    pub basis_half_life_secs: u64,
}

impl PricingConfig {
    pub fn plan(&self) -> Result<Plan, ConfigError> {
        let positive = |v: Decimal, what: &str| {
            if v > Decimal::ZERO {
                Ok(())
            } else {
                Err(invalid(format!("{what} must be positive")))
            }
        };
        positive(self.depth.notional, "depth.notional")?;
        positive(self.depth.band, "depth.band")?;
        for (venue, fee) in &self.fees {
            if *fee < Decimal::ZERO || *fee >= Decimal::ONE {
                return Err(invalid(format!("fee for {venue} must be in [0, 1)")));
            }
        }
        let fx = self
            .fx
            .iter()
            .map(book_spec)
            .collect::<Result<Vec<_>, _>>()?;
        let mut names = HashSet::new();
        let mut indexes = Vec::new();
        for i in &self.indexes {
            if !names.insert(i.name.clone()) {
                return Err(invalid(format!("duplicate output name {:?}", i.name)));
            }
            if i.sources.is_empty() {
                return Err(invalid(format!("index {} has no sources", i.name)));
            }
            positive(i.max_deviation, &format!("index {} max_deviation", i.name))?;
            if let Some(w) = i.max_weight
                && (w <= Decimal::ZERO || w > Decimal::ONE)
            {
                return Err(invalid(format!(
                    "index {} max_weight must be in (0, 1]",
                    i.name
                )));
            }
            if i.min_sources > i.sources.len() {
                return Err(invalid(format!(
                    "index {} min_sources {} is more than its {} sources",
                    i.name,
                    i.min_sources,
                    i.sources.len()
                )));
            }
            let sources = i
                .sources
                .iter()
                .map(book_spec)
                .collect::<Result<Vec<_>, _>>()?;
            let bases: HashSet<_> = sources.iter().map(|s| s.base.as_str()).collect();
            if bases.len() > 1 {
                return Err(invalid(format!(
                    "index {} mixes base assets {bases:?}",
                    i.name
                )));
            }
            indexes.push(IndexPlan {
                name: i.name.clone(),
                quote: i.quote.clone(),
                sources,
                max_deviation: i.max_deviation,
                weighting: i.weighting,
                max_weight: i.max_weight,
                min_sources: i.min_sources.max(1),
                also: i.also.clone(),
            });
        }
        let mut marks = Vec::new();
        for m in &self.marks {
            if !names.insert(m.name.clone()) {
                return Err(invalid(format!("duplicate output name {:?}", m.name)));
            }
            let index = indexes
                .iter()
                .position(|i| i.name == m.index)
                .ok_or_else(|| {
                    invalid(format!("mark {} follows unknown index {}", m.name, m.index))
                })?;
            let book = book_spec(&Source::Topic(m.book.clone()))?;
            let trades = m
                .trades
                .as_deref()
                .map(|t| {
                    let topic = parse_topic(t)?;
                    match topic.channel {
                        Subscription::Trade { .. } => Ok(topic),
                        _ => Err(invalid(format!("{t} is not a trade topic"))),
                    }
                })
                .transpose()?;
            if m.basis_half_life_secs == 0 {
                return Err(invalid(format!(
                    "mark {} basis_half_life_secs must be positive",
                    m.name
                )));
            }
            marks.push(MarkPlan {
                name: m.name.clone(),
                index,
                book,
                trades,
                basis_half_life_secs: m.basis_half_life_secs,
            });
        }
        Ok(Plan {
            min_interval_ms: self.min_interval_ms,
            pegs: self.pegs.clone(),
            depth: self.depth.clone(),
            fees: self.fees.clone(),
            fx,
            indexes,
            marks,
        })
    }
}

fn parse_topic(text: &str) -> Result<Topic, ConfigError> {
    text.parse().map_err(|e| invalid(format!("{e}")))
}

fn book_spec(source: &Source) -> Result<BookSpec, ConfigError> {
    let (text, base, quote) = match source {
        Source::Topic(t) => (t.as_str(), None, None),
        Source::Detailed { book, base, quote } => (book.as_str(), base.clone(), quote.clone()),
    };
    let topic = parse_topic(text)?;
    if !matches!(topic.channel, Subscription::Depth { .. }) {
        return Err(invalid(format!("{text} is not a depth topic")));
    }
    let symbol = topic.symbol().as_str().to_owned();
    let (base, quote) = match (base, quote) {
        (Some(b), Some(q)) => (b, q),
        (b, q) => {
            let (sb, sq) = split_symbol(&symbol).ok_or_else(|| {
                invalid(format!(
                    "cannot tell the quote currency of {symbol}; set base and quote"
                ))
            })?;
            match (b, q) {
                (Some(b), None) => (b, sq),
                (None, Some(q)) => {
                    let b = symbol
                        .strip_suffix(q.as_str())
                        .filter(|b| !b.is_empty())
                        .ok_or_else(|| invalid(format!("{symbol} does not end with {q}")))?
                        .to_owned();
                    (b, q)
                }
                _ => (sb, sq),
            }
        }
    };
    Ok(BookSpec { topic, base, quote })
}

/// Quote currencies recognised at the end of a symbol, longest first.
const QUOTES: [&str; 9] = [
    "FDUSD", "USDT", "USDC", "BUSD", "USD", "TWD", "EUR", "BTC", "ETH",
];

/// `BTCUSDT` -> (`BTC`, `USDT`); `USDTTWD` -> (`USDT`, `TWD`).
pub fn split_symbol(symbol: &str) -> Option<(String, String)> {
    QUOTES.iter().find_map(|q| {
        symbol
            .strip_suffix(q)
            .filter(|base| !base.is_empty())
            .map(|base| (base.to_owned(), (*q).to_owned()))
    })
}

#[cfg(test)]
mod tests {
    use rust_decimal_macros::dec;

    use super::*;

    const SAMPLE: &str = r#"
        pegs = [["USD", "USDT"]]
        [fees]
        "binance:spot" = 0.001
        [[fx]]
        book = "max:spot:depth:USDTTWD"
        [[indexes]]
        name = "BTCUSDT"
        quote = "USDT"
        sources = ["binance:spot:depth:BTCUSDT", { book = "kraken:spot:depth:BTCUSD", quote = "USD" }]
        also = ["TWD"]
        [[marks]]
        name = "BTCUSDT-PERP"
        index = "BTCUSDT"
        book = "binance:usdt_futures:depth:BTCUSDT"
        trades = "binance:usdt_futures:trade:BTCUSDT"
    "#;

    #[test]
    fn a_full_config_plans() {
        let cfg: PricingConfig = toml::from_str(SAMPLE).unwrap();
        let plan = cfg.plan().unwrap();
        assert_eq!(plan.min_interval_ms, 100);
        assert_eq!(
            (
                plan.depth.notional,
                plan.depth.currency.as_str(),
                plan.depth.band
            ),
            (dec!(10000), "USD", dec!(0.01))
        );
        assert_eq!(
            (plan.fx[0].base.as_str(), plan.fx[0].quote.as_str()),
            ("USDT", "TWD")
        );
        let index = &plan.indexes[0];
        assert_eq!(index.sources[1].quote, "USD");
        assert_eq!(index.sources[1].base, "BTC");
        assert_eq!(
            (index.max_deviation, index.weighting),
            (dec!(0.01), Weighting::Equal)
        );
        assert_eq!(plan.marks[0].index, 0);
        assert!(plan.marks[0].trades.is_some());
    }

    #[test]
    fn mistakes_are_refused() {
        let refused = |text: &str| {
            toml::from_str::<PricingConfig>(text)
                .map_err(|e| e.to_string())
                .and_then(|c| c.plan().map_err(|e| e.to_string()))
        };
        assert!(refused("min_interval = 5").is_err(), "unknown field");
        assert!(
            refused(
                r#"[[indexes]]
            name = "X"
            quote = "USDT"
            sources = ["binance:spot:trade:BTCUSDT"]"#
            )
            .unwrap_err()
            .contains("not a depth topic")
        );
        assert!(
            refused(
                r#"[[indexes]]
            name = "X"
            quote = "USDT"
            sources = ["binance:spot:depth:BTCUSDT", "binance:spot:depth:ETHUSDT"]"#
            )
            .unwrap_err()
            .contains("mixes base")
        );
        assert!(
            refused(
                r#"[[indexes]]
            name = "X"
            quote = "USDT"
            max_weight = 0
            sources = ["binance:spot:depth:BTCUSDT"]"#
            )
            .unwrap_err()
            .contains("max_weight")
        );
        assert!(
            refused(
                r#"[[indexes]]
            name = "X"
            quote = "USDT"
            min_sources = 2
            sources = ["binance:spot:depth:BTCUSDT"]"#
            )
            .unwrap_err()
            .contains("min_sources")
        );
        assert!(
            refused(
                r#"[[marks]]
            name = "P"
            index = "nope"
            book = "binance:usdt_futures:depth:BTCUSDT""#
            )
            .unwrap_err()
            .contains("unknown index")
        );
        assert!(
            refused(
                r#"[[indexes]]
            name = "X"
            quote = "USDT"
            sources = ["binance:spot:depth:ABCXYZ"]"#
            )
            .unwrap_err()
            .contains("cannot tell")
        );
        assert!(
            refused("[fees]\n\"binance:spot\" = 1.5")
                .unwrap_err()
                .contains("fee")
        );
    }

    #[test]
    fn symbols_split_on_known_quotes() {
        let split = |s| split_symbol(s).unwrap();
        assert_eq!(split("BTCUSDT"), ("BTC".into(), "USDT".into()));
        assert_eq!(split("USDTTWD"), ("USDT".into(), "TWD".into()));
        assert_eq!(split("USDCUSDT"), ("USDC".into(), "USDT".into()));
        assert_eq!(split("BTCUSD"), ("BTC".into(), "USD".into()));
        assert_eq!(split("MAXTWD"), ("MAX".into(), "TWD".into()));
        assert_eq!(split_symbol("USDT"), None);
    }
}
