//! Silences: time-bounded holds on the notifications of some or all monitors.
//!
//! A silence never touches evaluation or history. It is applied when a
//! notification is about to be sent (see `scry-alertd`'s delivery step), so the
//! alert state, its transitions, and the intents they carry stay complete.
//!
//! Every silence that has not ended, and those that ended recently, live in one
//! CAS-advanced object. A delivery can therefore decide from a single read that
//! is current across instances, and two edits can never each see half of the
//! other. Each mutation is also kept as an immutable [`SilenceChange`], which
//! doubles as its idempotency receipt.

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::{sha256_hex, MonitorId};

pub const SILENCE_SCHEMA_VERSION: u32 = 1;
pub const SILENCES_KEY: &str = "_scry/alerts/v1/silences/current.json";

/// Silences that may be scheduled or active at once.
pub const MAX_OPEN_SILENCES: usize = 100;
/// Silences in the shared object, including recently ended ones.
const MAX_LISTED_SILENCES: usize = 200;
/// Monitors one silence may name. Beyond that, silence all of them.
pub const MAX_SILENCED_MONITORS: usize = 50;
pub const MAX_SILENCE_REASON_CHARS: usize = 200;
/// The shared object must always fit: 40 bytes per monitor ID, at most four
/// per character of the reason, and room for the fixed fields.
const _: () = assert!(
    MAX_LISTED_SILENCES * (MAX_SILENCED_MONITORS * 40 + MAX_SILENCE_REASON_CHARS * 4 + 512)
        <= crate::MAX_CONTROL_OBJECT_BYTES as usize
);

const DAY: u64 = 24 * 60 * 60 * 1_000_000_000;
/// Longest silence. It exists to be forgotten safely, so it cannot be endless.
pub const MAX_SILENCE_NANOS: u64 = 90 * DAY;
/// How far ahead a silence may be scheduled.
const MAX_SILENCE_LEAD_NANOS: u64 = 365 * DAY;
/// How long ended silences stay listed, matching the delivery history.
const ENDED_SILENCE_RETENTION_NANOS: u64 = 7 * DAY;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SilenceId(pub Uuid);

impl std::fmt::Display for SilenceId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SilenceScope {
    /// Every monitor, including ones created later: a maintenance window.
    All,
    Monitors {
        ids: Vec<MonitorId>,
    },
}

impl SilenceScope {
    pub fn includes(&self, monitor_id: MonitorId) -> bool {
        match self {
            Self::All => true,
            Self::Monitors { ids } => ids.contains(&monitor_id),
        }
    }
}

/// Holds notifications in `[starts_at, ends_at)`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Silence {
    pub id: SilenceId,
    #[serde(with = "crate::serde_u64")]
    pub revision: u64,
    pub scope: SilenceScope,
    pub reason: String,
    #[serde(with = "crate::serde_u64")]
    pub starts_at_unix_nano: u64,
    #[serde(with = "crate::serde_u64")]
    pub ends_at_unix_nano: u64,
    #[serde(with = "crate::serde_u64")]
    pub created_at_unix_nano: u64,
    #[serde(with = "crate::serde_u64")]
    pub updated_at_unix_nano: u64,
}

#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
pub enum SilenceError {
    #[error("select between 1 and {MAX_SILENCED_MONITORS} distinct monitors")]
    Monitors,
    #[error("the reason must be one line of at most {MAX_SILENCE_REASON_CHARS} characters")]
    Reason,
    #[error("a silence must end after it starts, and in the future")]
    Interval,
    #[error("a silence may last at most 90 days")]
    TooLong,
    #[error("a silence may start at most one year ahead")]
    TooFarAhead,
    #[error("at most {MAX_OPEN_SILENCES} silences may be scheduled or active")]
    TooMany,
    /// It changed, or has already ended.
    #[error("the silence was changed or has ended")]
    Conflict,
}

impl Silence {
    /// Check a silence an operator asks for at `now`.
    pub fn validate(&self, now: u64) -> Result<(), SilenceError> {
        if let SilenceScope::Monitors { ids } = &self.scope {
            let distinct: std::collections::HashSet<_> = ids.iter().collect();
            if ids.is_empty() || ids.len() > MAX_SILENCED_MONITORS || distinct.len() != ids.len() {
                return Err(SilenceError::Monitors);
            }
        }
        if self.reason.chars().count() > MAX_SILENCE_REASON_CHARS
            || self.reason.chars().any(char::is_control)
        {
            return Err(SilenceError::Reason);
        }
        let (starts_at, ends_at) = (self.starts_at_unix_nano, self.ends_at_unix_nano);
        if ends_at <= starts_at || ends_at <= now {
            return Err(SilenceError::Interval);
        }
        if ends_at - starts_at > MAX_SILENCE_NANOS {
            return Err(SilenceError::TooLong);
        }
        if starts_at > now.saturating_add(MAX_SILENCE_LEAD_NANOS) {
            return Err(SilenceError::TooFarAhead);
        }
        Ok(())
    }

    pub fn has_ended(&self, now: u64) -> bool {
        self.ends_at_unix_nano <= now
    }

    fn covers(&self, monitor_id: MonitorId, at: u64) -> bool {
        self.starts_at_unix_nano <= at
            && at < self.ends_at_unix_nano
            && self.scope.includes(monitor_id)
    }

    /// The next revision of this silence, ending it at `now`. One that has not
    /// started becomes an empty interval.
    pub fn ended(&self, now: u64) -> Self {
        Self {
            revision: self.revision + 1,
            starts_at_unix_nano: self.starts_at_unix_nano.min(now),
            ends_at_unix_nano: now,
            updated_at_unix_nano: now,
            ..self.clone()
        }
    }
}

/// The current revision of every open or recently ended silence.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SilenceSet {
    pub schema_version: u32,
    /// Oldest first.
    pub silences: Vec<Silence>,
}

impl Default for SilenceSet {
    fn default() -> Self {
        Self {
            schema_version: SILENCE_SCHEMA_VERSION,
            silences: Vec::new(),
        }
    }
}

impl SilenceSet {
    pub fn get(&self, id: SilenceId) -> Option<&Silence> {
        self.silences.iter().find(|silence| silence.id == id)
    }

    /// When notifications of `monitor_id` are next allowed, if they are held at
    /// `now`. Silences that overlap or follow each other directly are one hold.
    pub fn silenced_until(&self, monitor_id: MonitorId, now: u64) -> Option<u64> {
        let mut until = now;
        while let Some(end) = self
            .silences
            .iter()
            .filter(|silence| silence.covers(monitor_id, until))
            .map(|silence| silence.ends_at_unix_nano)
            .max()
        {
            until = end;
        }
        (until > now).then_some(until)
    }

    /// Install `silence`, the next revision of an open silence or a new one,
    /// and forget silences that ended long ago.
    pub fn apply(&mut self, silence: Silence, now: u64) -> Result<(), SilenceError> {
        match self.silences.iter_mut().find(|held| held.id == silence.id) {
            Some(held) => {
                if held.revision.checked_add(1) != Some(silence.revision) || held.has_ended(now) {
                    return Err(SilenceError::Conflict);
                }
                *held = silence;
            }
            None if silence.revision == 1 => self.silences.push(silence),
            None => return Err(SilenceError::Conflict),
        }
        self.silences.retain(|silence| {
            silence
                .ends_at_unix_nano
                .saturating_add(ENDED_SILENCE_RETENTION_NANOS)
                > now
        });
        let open = |silence: &&Silence| !silence.has_ended(now);
        if self.silences.iter().filter(open).count() > MAX_OPEN_SILENCES {
            return Err(SilenceError::TooMany);
        }
        while self.silences.len() > MAX_LISTED_SILENCES {
            // More than half have ended, so there is always one to drop.
            let oldest = (0..self.silences.len())
                .min_by_key(|&index| self.silences[index].ends_at_unix_nano);
            self.silences.remove(oldest.expect("the set is not empty"));
        }
        Ok(())
    }
}

/// Immutable record of one mutation, written before the set is advanced.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SilenceChange {
    pub schema_version: u32,
    pub command_id: String,
    /// Digest of the request, to tell a replay from a reused command ID.
    pub request_sha256: String,
    /// The revision this command produced.
    pub silence: Silence,
}

pub fn silence_change_key(command_id: &str) -> String {
    format!(
        "_scry/alerts/v1/silences/changes/{}.json",
        sha256_hex(command_id.as_bytes())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn silence(scope: SilenceScope, starts_at: u64, ends_at: u64) -> Silence {
        Silence {
            id: SilenceId(Uuid::new_v4()),
            revision: 1,
            scope,
            reason: "deploy".into(),
            starts_at_unix_nano: starts_at,
            ends_at_unix_nano: ends_at,
            created_at_unix_nano: starts_at,
            updated_at_unix_nano: starts_at,
        }
    }

    fn set(silences: Vec<Silence>) -> SilenceSet {
        SilenceSet {
            silences,
            ..SilenceSet::default()
        }
    }

    #[test]
    fn a_hold_spans_adjoining_silences_of_the_same_monitor() {
        let (noisy, other) = (MonitorId::new(), MonitorId::new());
        let only = |id| SilenceScope::Monitors { ids: vec![id] };
        let set = set(vec![
            silence(only(noisy), 10, 20),
            silence(SilenceScope::All, 15, 30),
            silence(only(noisy), 30, 40),
            silence(only(noisy), 41, 50),
        ]);
        for (monitor, now, until) in [
            (noisy, 9, None),
            (noisy, 10, Some(40)),
            (noisy, 39, Some(40)),
            (noisy, 40, None),
            (noisy, 41, Some(50)),
            (other, 10, None),
            (other, 15, Some(30)),
            (other, 30, None),
        ] {
            assert_eq!(set.silenced_until(monitor, now), until, "at {now}");
        }
    }

    #[test]
    fn requests_are_bounded() {
        let ids = |count| SilenceScope::Monitors {
            ids: (0..count).map(|_| MonitorId::new()).collect(),
        };
        let now = 1_000;
        let valid = silence(ids(MAX_SILENCED_MONITORS), now, now + MAX_SILENCE_NANOS);
        valid.validate(now).unwrap();
        // An edit may keep a start that has passed.
        silence(SilenceScope::All, 1, now + 1)
            .validate(now)
            .unwrap();

        let twice = MonitorId::new();
        let duplicate = SilenceScope::Monitors {
            ids: vec![twice, twice],
        };
        for scope in [ids(0), ids(MAX_SILENCED_MONITORS + 1), duplicate] {
            assert_eq!(
                silence(scope, now, now + 1).validate(now),
                Err(SilenceError::Monitors)
            );
        }
        for reason in ["x".repeat(MAX_SILENCE_REASON_CHARS + 1), "a\nb".into()] {
            let silence = Silence {
                reason,
                ..valid.clone()
            };
            assert_eq!(silence.validate(now), Err(SilenceError::Reason));
        }
        let late = now + MAX_SILENCE_LEAD_NANOS + 1;
        for (starts_at, ends_at, error) in [
            (now + 5, now + 5, SilenceError::Interval),
            (1, now, SilenceError::Interval),
            (now, now + MAX_SILENCE_NANOS + 1, SilenceError::TooLong),
            (late, late + 1, SilenceError::TooFarAhead),
        ] {
            assert_eq!(
                silence(SilenceScope::All, starts_at, ends_at).validate(now),
                Err(error)
            );
        }
    }

    #[test]
    fn only_the_next_revision_of_an_open_silence_applies() {
        let mut current = SilenceSet::default();
        let first = silence(SilenceScope::All, 10, 20);
        current.apply(first.clone(), 10).unwrap();
        assert_eq!(
            current.apply(first.clone(), 10),
            Err(SilenceError::Conflict)
        );
        let ended = first.ended(15);
        assert_eq!((ended.revision, ended.ends_at_unix_nano), (2, 15));
        current.apply(ended.clone(), 15).unwrap();
        assert_eq!(current.silenced_until(MonitorId::new(), 15), None);
        assert_eq!(
            current.apply(ended.ended(16), 16),
            Err(SilenceError::Conflict),
            "it has already ended"
        );
        let unknown = silence(SilenceScope::All, 10, 90).ended(20);
        assert_eq!(current.apply(unknown, 20), Err(SilenceError::Conflict));

        // Cancelling one that has not started leaves no interval at all.
        let cancelled = silence(SilenceScope::All, 50, 60).ended(30);
        assert_eq!(cancelled.starts_at_unix_nano, cancelled.ends_at_unix_nano);
    }

    #[test]
    fn the_set_is_bounded_and_forgets_old_silences_first() {
        let mut current = SilenceSet::default();
        for end in 0..MAX_LISTED_SILENCES as u64 + 5 {
            current
                .apply(silence(SilenceScope::All, 0, 100 + end), 1_000)
                .unwrap();
        }
        assert_eq!(current.silences.len(), MAX_LISTED_SILENCES);
        assert_eq!(current.silences[0].ends_at_unix_nano, 105);

        for _ in 0..MAX_OPEN_SILENCES {
            current
                .apply(silence(SilenceScope::All, 0, 5_000), 1_000)
                .unwrap();
        }
        assert_eq!(
            current
                .clone()
                .apply(silence(SilenceScope::All, 0, 5_000), 1_000),
            Err(SilenceError::TooMany)
        );

        let later = 5_000 + ENDED_SILENCE_RETENTION_NANOS;
        let fresh = silence(SilenceScope::All, later, later + 1);
        current.apply(fresh.clone(), later).unwrap();
        assert_eq!(current.silences, [fresh]);
    }

    #[test]
    fn the_largest_set_fits_one_control_object() {
        let largest = Silence {
            reason: "\u{1f515}".repeat(MAX_SILENCE_REASON_CHARS),
            revision: u64::MAX,
            ..silence(
                SilenceScope::Monitors {
                    ids: (0..MAX_SILENCED_MONITORS)
                        .map(|_| MonitorId::new())
                        .collect(),
                },
                u64::MAX,
                u64::MAX,
            )
        };
        let bytes = crate::canonical_json(&set(vec![largest; MAX_LISTED_SILENCES])).unwrap();
        assert!(bytes.len() as u64 <= crate::MAX_CONTROL_OBJECT_BYTES);
    }
}
