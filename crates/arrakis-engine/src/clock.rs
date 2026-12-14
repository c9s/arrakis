use std::cell::Cell;

use arrakis_types::Timestamp;

/// Where the engine reads the current time. Live trading uses the wall
/// clock; a backtest advances a [`ManualClock`] from historical data.
pub trait Clock {
    fn now(&self) -> Timestamp;
}

#[derive(Debug, Clone, Copy, Default)]
pub struct LiveClock;

impl Clock for LiveClock {
    fn now(&self) -> Timestamp {
        Timestamp::now()
    }
}

/// A clock that only moves when told to.
#[derive(Debug, Default)]
pub struct ManualClock(Cell<Timestamp>);

impl ManualClock {
    pub fn new(start: Timestamp) -> Self {
        Self(Cell::new(start))
    }

    pub fn set(&self, t: Timestamp) {
        self.0.set(t);
    }
}

impl Clock for ManualClock {
    fn now(&self) -> Timestamp {
        self.0.get()
    }
}
