use arrakis_engine::{BoxError, Strategy};
use serde::de::DeserializeOwned;

/// A strategy that can be built from its section of the config file.
pub trait StrategyFactory: Strategy + Sized {
    /// Name used as `strategy = "..."` in the config. Must be unique.
    const NAME: &'static str;
    /// One-line description for `arrakis strategies`.
    const DESCRIPTION: &'static str;
    /// The strategy's own settings: every key of its `[[strategies]]`
    /// entry except `id`, `strategy` and `session`.
    type Config: DeserializeOwned;

    /// Builds the strategy. Reject settings that parse but make no sense
    /// (a fast window above the slow one, a zero size) here.
    fn from_config(id: String, config: Self::Config) -> Result<Self, BoxError>;
}

/// A registered strategy, as collected by [`register_strategy!`](crate::register_strategy).
pub struct Registration {
    pub name: &'static str,
    pub description: &'static str,
    build: fn(String, toml::Table) -> Result<Box<dyn Strategy>, BuildError>,
}

impl Registration {
    pub const fn of<S: StrategyFactory>() -> Self {
        Self {
            name: S::NAME,
            description: S::DESCRIPTION,
            build: build_as::<S>,
        }
    }

    pub fn build(&self, id: String, params: toml::Table) -> Result<Box<dyn Strategy>, BuildError> {
        (self.build)(id, params)
    }
}

fn build_as<S: StrategyFactory>(
    id: String,
    params: toml::Table,
) -> Result<Box<dyn Strategy>, BuildError> {
    let config: S::Config = params.try_into().map_err(|source| BuildError::Config {
        id: id.clone(),
        source,
    })?;
    let strategy =
        S::from_config(id.clone(), config).map_err(|source| BuildError::Invalid { id, source })?;
    Ok(Box::new(strategy))
}

inventory::collect!(Registration);

/// Registers a [`StrategyFactory`] so the config file can name it.
#[macro_export]
macro_rules! register_strategy {
    ($ty:ty) => {
        $crate::__private::inventory::submit! {
            $crate::Registration::of::<$ty>()
        }
    };
}

/// All registered strategies, sorted by name.
pub fn registered() -> Vec<&'static Registration> {
    let mut all: Vec<_> = inventory::iter::<Registration>.into_iter().collect();
    all.sort_by_key(|r| r.name);
    all
}

pub fn find(name: &str) -> Option<&'static Registration> {
    inventory::iter::<Registration>
        .into_iter()
        .find(|r| r.name == name)
}

/// Builds strategy instance `id` of registered strategy `name`.
pub fn build(name: &str, id: String, params: toml::Table) -> Result<Box<dyn Strategy>, BuildError> {
    match find(name) {
        Some(registration) => registration.build(id, params),
        None => Err(BuildError::Unknown {
            name: name.to_owned(),
            known: registered()
                .iter()
                .map(|r| r.name)
                .collect::<Vec<_>>()
                .join(", "),
        }),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    #[error("unknown strategy {name:?} (registered: {known})")]
    Unknown { name: String, known: String },
    #[error("strategy {id:?}: invalid settings: {source}")]
    Config { id: String, source: toml::de::Error },
    #[error("strategy {id:?}: {source}")]
    Invalid { id: String, source: BoxError },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_unique() {
        let names: Vec<_> = registered().iter().map(|r| r.name).collect();
        let mut dedup = names.clone();
        dedup.dedup();
        assert_eq!(names, dedup);
        assert!(names.contains(&"emacross"), "{names:?}");
    }

    #[test]
    fn unknown_strategy_lists_known_ones() {
        let err = build("nope", "x".into(), toml::Table::new())
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("emacross"), "{err}");
    }
}
