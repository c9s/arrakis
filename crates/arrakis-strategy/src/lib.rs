//! Strategy registry and built-in strategies.
//!
//! A strategy becomes usable from the config file by implementing
//! [`StrategyFactory`] and registering it with [`register_strategy!`]:
//!
//! ```ignore
//! impl StrategyFactory for MyStrategy {
//!     const NAME: &'static str = "my-strategy";
//!     const DESCRIPTION: &'static str = "What it does, in one line";
//!     type Config = MyConfig; // any serde::Deserialize type
//!     fn from_config(id: String, config: MyConfig) -> Result<Self, BoxError> { ... }
//! }
//! arrakis_strategy::register_strategy!(MyStrategy);
//! ```
//!
//! Registration happens at compile time through `inventory`: no global
//! mutable state, no dynamic loading. Strategies defined in another crate
//! register the same way; that crate only has to be linked into the binary.

pub mod emacross;
mod registry;

pub use registry::{BuildError, Registration, StrategyFactory, build, find, registered};

#[doc(hidden)]
pub mod __private {
    pub use inventory;
}
