//! Health counters, served as JSON at `/stats`.
//!
//! The hub counts as it goes: per topic, the updates it published and the
//! times its book went stale (an exchange gap, or the stream dropping); per
//! source, the market stream's connects and disconnects. Counting starts
//! when the service starts. `arrakis marketdata stats` prints them.

use serde::{Deserialize, Serialize};

/// Everything `/stats` answers. Times are Unix milliseconds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stats {
    pub started_at: i64,
    pub now: i64,
    /// Sorted by session id.
    pub sessions: Vec<SessionStats>,
    /// Sorted by topic.
    pub topics: Vec<TopicStats>,
}

/// One source's market stream.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionStats {
    pub session: String,
    pub connects: u64,
    pub disconnects: u64,
    pub last_connected: Option<i64>,
    pub last_disconnected: Option<i64>,
}

/// One published topic.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicStats {
    pub topic: String,
    /// Updates published (snapshots included).
    pub updates: u64,
    pub last_update: Option<i64>,
    /// Order books only: the exchange reported a gap (sequence, checksum),
    /// so the book went stale until a fresh snapshot.
    pub gaps: u64,
    /// Order books only: the market stream dropped, so the book went stale.
    pub drops: u64,
    pub last_stale: Option<i64>,
}

impl TopicStats {
    pub(crate) fn new(topic: String) -> Self {
        Self {
            topic,
            ..Self::default()
        }
    }

    /// Times the book went stale, for whatever reason.
    pub fn resyncs(&self) -> u64 {
        self.gaps + self.drops
    }
}

/// Why a book went stale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StaleCause {
    Gap,
    Drop,
}

impl TopicStats {
    pub(crate) fn updated(&mut self, at: i64) {
        self.updates += 1;
        self.last_update = Some(at);
    }

    pub(crate) fn stale(&mut self, cause: StaleCause, at: i64) {
        match cause {
            StaleCause::Gap => self.gaps += 1,
            StaleCause::Drop => self.drops += 1,
        }
        self.last_stale = Some(at);
    }
}

impl SessionStats {
    pub(crate) fn new(session: String) -> Self {
        Self {
            session,
            ..Self::default()
        }
    }

    pub(crate) fn connected(&mut self, at: i64) {
        self.connects += 1;
        self.last_connected = Some(at);
    }

    pub(crate) fn disconnected(&mut self, at: i64) {
        self.disconnects += 1;
        self.last_disconnected = Some(at);
    }
}
