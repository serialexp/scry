//! Local projection of committed notification intents and their results.
//!
//! Like every table in [`AlertsDb`] it is a rebuildable fold of object
//! storage. Committed transitions enter through the per-monitor *frontier*:
//! the newest transition the durable state head names, and the sequence up to
//! which that chain has been folded. A gap between the two (projection loss, or
//! transitions committed by a peer) is closed by walking the chain back, so an
//! event is only ever inserted when it is reachable from a state head.
//!
//! Events of one alert instance at one target are ordered: only the earliest
//! unfinished one is *ready*. A Firing retried after its Resolved was
//! delivered would otherwise reopen an alarm that nothing closes again.

use rusqlite::{params, params_from_iter, OptionalExtension, Row, ToSql, Transaction};
use uuid::Uuid;

use crate::{
    AlertsDb, AlertsDbError, DeliveryResult, DeliveryState, DeliveryStatus, MonitorId,
    NotificationKind, NotificationTargetId, OutboxEvent, SilenceSet, StateHead, TransitionRecord,
    TransitionRef,
};

/// `status < 2` in the partial indexes and queries means "not terminal"; see
/// [`status_code`]. SQLite only uses a partial index when the query repeats
/// its predicate.
pub(crate) const OUTBOX_SCHEMA: &str = "
     CREATE TABLE notification_frontier (
       monitor_id BLOB PRIMARY KEY CHECK(length(monitor_id) = 16),
       head_sequence INTEGER NOT NULL, head_json BLOB NOT NULL, opened_by_json BLOB,
       folded_sequence INTEGER NOT NULL
     ) STRICT, WITHOUT ROWID;
     CREATE INDEX notification_frontier_gap ON notification_frontier(monitor_id)
       WHERE folded_sequence < head_sequence;
     CREATE TABLE outbox (
       event_id BLOB PRIMARY KEY CHECK(length(event_id) = 16),
       notification_id BLOB NOT NULL, monitor_id BLOB NOT NULL, monitor_name TEXT NOT NULL,
       target_id BLOB NOT NULL, sequence INTEGER NOT NULL, kind INTEGER NOT NULL,
       created_at INTEGER NOT NULL, firing_event_id BLOB, transition_json BLOB NOT NULL,
       status INTEGER NOT NULL, blocked INTEGER NOT NULL, held INTEGER NOT NULL,
       window_start INTEGER NOT NULL, next_attempt_at INTEGER NOT NULL,
       attempt_count INTEGER NOT NULL, last_result_at INTEGER, last_http_status INTEGER,
       last_error_class TEXT
     ) STRICT, WITHOUT ROWID;
     CREATE INDEX outbox_ready ON outbox(target_id, next_attempt_at)
       WHERE status < 2 AND blocked = 0;
     CREATE INDEX outbox_ready_age ON outbox(target_id, window_start)
       WHERE status < 2 AND blocked = 0;
     CREATE INDEX outbox_held ON outbox(monitor_id, next_attempt_at)
       WHERE status < 2 AND held = 1;
     CREATE INDEX outbox_instance ON outbox(notification_id, sequence) WHERE status < 2;
     CREATE INDEX outbox_recent ON outbox(created_at);
     CREATE INDEX outbox_by_monitor ON outbox(monitor_id, created_at);
     CREATE INDEX outbox_by_target ON outbox(target_id, created_at);
     CREATE INDEX outbox_by_status ON outbox(status, created_at);
     CREATE TABLE delivery_results (
       event_id BLOB NOT NULL, attempt_id BLOB NOT NULL, record_json BLOB NOT NULL,
       PRIMARY KEY(event_id, attempt_id)
     ) STRICT, WITHOUT ROWID;";

/// A monitor whose committed transitions are not all folded yet.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrontierGap {
    pub monitor_id: MonitorId,
    pub head: TransitionRef,
    /// The transition that opened the current incident, if it notified anyone.
    pub opened_by: Option<TransitionRef>,
    /// Every transition up to this sequence is already folded.
    pub folded_sequence: u64,
}

/// What the local target projection says about delivering to a target.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TargetAvailability {
    /// Enabled, deleted (its events must be ended), or not projected yet.
    Deliverable,
    /// Disabled: events wait, and are only taken up to be ended at expiry.
    Paused,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DeliveryFilter {
    All,
    Monitor(MonitorId),
    Target(NotificationTargetId),
    Status(DeliveryStatus),
}

/// Position after a row of [`AlertsDb::list_deliveries`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeliveryCursor {
    pub created_at_unix_nano: u64,
    pub event_id: Uuid,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliverySummary {
    pub event: OutboxEvent,
    pub state: DeliveryState,
    /// Unfinished, but its target is disabled.
    pub paused: bool,
    /// Unfinished, and waiting for an earlier notification of the same alert
    /// at the same target to finish.
    pub blocked: bool,
    /// `None` when the target is deleted or not projected.
    pub target_name: Option<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DeliveryCount {
    pub status: DeliveryStatus,
    pub count: u64,
    pub oldest_created_at_unix_nano: u64,
}

// The queries every dispatch and discovery pass runs, shared with the test that
// pins their query plans.

const GAPS_SQL: &str = "SELECT monitor_id, head_json, opened_by_json, folded_sequence
     FROM notification_frontier
     WHERE folded_sequence < head_sequence AND monitor_id > ?1
     ORDER BY monitor_id LIMIT ?2";

const NEXT_TARGET_SQL: &str = "SELECT target_id FROM outbox
     WHERE status < 2 AND blocked = 0 AND target_id > ?1 ORDER BY target_id LIMIT 1";

const UNBLOCK_SQL: &str = "UPDATE outbox SET blocked = 0 WHERE event_id =
     (SELECT event_id FROM outbox WHERE status < 2 AND notification_id = ?1
      ORDER BY sequence LIMIT 1)";

const NEXT_HELD_MONITOR_SQL: &str = "SELECT monitor_id FROM outbox
     WHERE status < 2 AND held = 1 AND monitor_id > ?1 ORDER BY monitor_id LIMIT 1";

/// Set when to look at the held events of monitor ?1 again. While a silence
/// still covers it (?3) that is exactly ?2, when the silence ends; otherwise it
/// is ?2 at the latest. An event that something waits for is left alone: its
/// alert is over, and it is about to be ended.
const RESCHEDULE_HELD_SQL: &str = "UPDATE outbox SET next_attempt_at = ?2
     WHERE status < 2 AND held = 1 AND monitor_id = ?1
       AND (next_attempt_at > ?2 OR (?3 AND next_attempt_at < ?2))
       AND NOT EXISTS (SELECT 1 FROM outbox later
         WHERE later.status < 2 AND later.notification_id = outbox.notification_id
           AND later.sequence > outbox.sequence)";

/// Ready events of target ?1 due at ?2 whose window started at or before ?3.
fn due_sql(order: &str) -> String {
    format!(
        "SELECT event_id, notification_id, monitor_id, monitor_name, target_id, sequence, kind,
           created_at, firing_event_id, transition_json
         FROM outbox
         WHERE status < 2 AND blocked = 0 AND target_id = ?1 AND next_attempt_at <= ?2
           AND window_start <= ?3 ORDER BY {order} LIMIT ?4"
    )
}

impl AlertsDb {
    /// Record what a durable state head names: the newest committed transition
    /// and the one that opened the current incident.
    pub fn fold_frontier(&mut self, head: &StateHead) -> Result<(), AlertsDbError> {
        let tx = self.conn.transaction()?;
        advance_frontier(&tx, head, 0)?;
        tx.commit()?;
        Ok(())
    }

    /// Fold a transition this process just committed with `head`. Its events are inserted
    /// directly when everything before it is folded; otherwise only the
    /// frontier advances and the chain walk inserts them in order.
    pub fn fold_transition(
        &mut self,
        record: &TransitionRecord,
        head: &StateHead,
    ) -> Result<(), AlertsDbError> {
        let reference = &head.latest_transition;
        let tx = self.conn.transaction()?;
        let folded: Option<u64> = tx
            .prepare_cached(
                "SELECT folded_sequence FROM notification_frontier WHERE monitor_id = ?1",
            )?
            .query_row([record.monitor_id.0.as_bytes().as_slice()], |row| {
                row.get(0)
            })
            .optional()?;
        let next = folded.unwrap_or(0) + 1 == reference.sequence;
        if next {
            for event in OutboxEvent::from_transition(record, reference) {
                insert_event(&tx, &event)?;
            }
        }
        let folded_to = if next { reference.sequence } else { 0 };
        advance_frontier(&tx, head, folded_to)?;
        tx.commit()?;
        Ok(())
    }

    /// Monitors with unfolded transitions, in ID order after `after`.
    pub fn frontier_gaps(
        &self,
        after: Option<MonitorId>,
        limit: usize,
    ) -> Result<Vec<FrontierGap>, AlertsDbError> {
        let mut statement = self.conn.prepare_cached(GAPS_SQL)?;
        let after = after.map(|id| id.0.as_bytes().to_vec()).unwrap_or_default();
        let rows = statement.query_map(params![after, limit as u64], |row| {
            Ok((
                row.get::<_, [u8; 16]>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, Option<Vec<u8>>>(2)?,
                row.get::<_, u64>(3)?,
            ))
        })?;
        let mut gaps = Vec::new();
        for row in rows {
            let (monitor_id, head, opened_by, folded_sequence) = row?;
            gaps.push(FrontierGap {
                monitor_id: MonitorId(Uuid::from_bytes(monitor_id)),
                head: serde_json::from_slice(&head)?,
                opened_by: opened_by
                    .map(|opened_by| serde_json::from_slice(&opened_by))
                    .transpose()?,
                folded_sequence,
            });
        }
        Ok(gaps)
    }

    /// Insert events found walking a chain. When `folded_to` is given, the walk
    /// is complete and the frontier is folded up to it, in one transaction.
    pub fn fold_events(
        &mut self,
        monitor_id: MonitorId,
        events: &[OutboxEvent],
        folded_to: Option<u64>,
    ) -> Result<(), AlertsDbError> {
        let tx = self.conn.transaction()?;
        for event in events {
            insert_event(&tx, event)?;
        }
        if let Some(sequence) = folded_to {
            tx.execute(
                "UPDATE notification_frontier SET folded_sequence = max(folded_sequence, ?2)
                 WHERE monitor_id = ?1",
                params![monitor_id.0.as_bytes().as_slice(), sequence],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// The first target after `after` with a ready event, whether due or not.
    /// One index seek, so walking all of them costs a seek per target however
    /// many events each has.
    pub fn next_outbox_target(
        &self,
        after: Option<NotificationTargetId>,
    ) -> Result<Option<NotificationTargetId>, AlertsDbError> {
        let after = after.map(|id| id.0.as_bytes().to_vec()).unwrap_or_default();
        Ok(self
            .conn
            .prepare_cached(NEXT_TARGET_SQL)?
            .query_row([after], |row| row.get::<_, [u8; 16]>(0))
            .optional()?
            .map(|id| NotificationTargetId(Uuid::from_bytes(id))))
    }

    /// Up to `limit` ready events of `target` that are due at `now`, most
    /// overdue first. A disabled target only yields events whose delivery
    /// window started at or before `expired_before`, which must be ended rather
    /// than sent.
    pub fn due_deliveries(
        &self,
        target: NotificationTargetId,
        now: u64,
        expired_before: u64,
        limit: usize,
    ) -> Result<Vec<OutboxEvent>, AlertsDbError> {
        let id = target.0.as_bytes().as_slice();
        let (order, started_until) = match self.target_availability(target)? {
            TargetAvailability::Deliverable => ("next_attempt_at", now),
            TargetAvailability::Paused => ("window_start", expired_before),
        };
        let mut statement = self.conn.prepare_cached(&due_sql(order))?;
        let rows = statement.query_map(params![id, now, started_until, limit as u64], raw_event)?;
        rows.map(|row| row?.decode()).collect()
    }

    fn target_availability(
        &self,
        target: NotificationTargetId,
    ) -> Result<TargetAvailability, AlertsDbError> {
        let paused = self
            .conn
            .prepare_cached(
                "SELECT enabled = 0 AND deleted = 0 FROM notification_targets WHERE target_id = ?1",
            )?
            .query_row([target.0.as_bytes().as_slice()], |row| {
                row.get::<_, bool>(0)
            })
            .optional()?
            .unwrap_or(false);
        Ok(if paused {
            TargetAvailability::Paused
        } else {
            TargetAvailability::Deliverable
        })
    }

    /// Fold durable results of one event and return its resulting state, or
    /// `None` if the event is not projected (any more).
    pub fn fold_delivery_results(
        &mut self,
        event_id: Uuid,
        results: &[DeliveryResult],
    ) -> Result<Option<DeliveryState>, AlertsDbError> {
        let id = event_id.as_bytes().as_slice();
        let tx = self.conn.transaction()?;
        let event: Option<(u64, [u8; 16])> = tx
            .prepare_cached("SELECT created_at, notification_id FROM outbox WHERE event_id = ?1")?
            .query_row([id], |row| Ok((row.get(0)?, row.get(1)?)))
            .optional()?;
        let Some((created_at, notification_id)) = event else {
            return Ok(None);
        };
        for result in results {
            tx.prepare_cached(
                "INSERT INTO delivery_results(event_id, attempt_id, record_json)
                 VALUES (?1, ?2, ?3) ON CONFLICT DO NOTHING",
            )?
            .execute(params![
                id,
                result.attempt_id.as_bytes().as_slice(),
                serde_json::to_vec(result)?
            ])?;
        }
        let state = DeliveryState::fold(created_at, &read_results(&tx, event_id)?);
        tx.prepare_cached(
            "UPDATE outbox SET status = ?2, attempt_count = ?3,
               next_attempt_at = coalesce(?4, next_attempt_at), last_result_at = ?5,
               last_http_status = ?6, last_error_class = ?7, held = ?8, window_start = ?9
             WHERE event_id = ?1",
        )?
        .execute(params![
            id,
            status_code(state.status),
            state.attempt_count as u64,
            state.next_attempt_at_unix_nano,
            state.last_result_at_unix_nano,
            state.last_http_status,
            state.last_error_class,
            state.held,
            state.window_start_unix_nano,
        ])?;
        if state.status.is_terminal() {
            tx.prepare_cached(UNBLOCK_SQL)?
                .execute([notification_id.as_slice()])?;
        }
        tx.commit()?;
        Ok(Some(state))
    }

    /// Locally postpone an unfinished event: another worker holds it, or a
    /// dependency is unavailable. Not an attempt, and forgotten by a rebuild.
    pub fn defer_delivery(&mut self, event_id: Uuid, until: u64) -> Result<(), AlertsDbError> {
        self.conn
            .prepare_cached(
                "UPDATE outbox SET next_attempt_at = max(next_attempt_at, ?2)
                 WHERE event_id = ?1 AND status < 2",
            )?
            .execute(params![event_id.as_bytes().as_slice(), until])?;
        Ok(())
    }

    /// Leave a held event until its silence ends at `until`. If its alert ended
    /// while that was being decided, look again at `recheck_at` instead.
    pub fn hold_delivery(
        &mut self,
        event_id: Uuid,
        until: u64,
        recheck_at: u64,
    ) -> Result<(), AlertsDbError> {
        self.conn
            .prepare_cached(
                "UPDATE outbox SET next_attempt_at = CASE WHEN EXISTS (
                     SELECT 1 FROM outbox later
                     WHERE later.status < 2 AND later.notification_id = outbox.notification_id
                       AND later.sequence > outbox.sequence)
                   THEN min(?2, ?3) ELSE ?2 END
                 WHERE event_id = ?1 AND status < 2 AND held = 1",
            )?
            .execute(params![event_id.as_bytes().as_slice(), until, recheck_at])?;
        Ok(())
    }

    /// Whether any event waits for a silence to end.
    pub fn has_held_deliveries(&self) -> Result<bool, AlertsDbError> {
        Ok(self.next_held_monitor(None)?.is_some())
    }

    fn next_held_monitor(
        &self,
        after: Option<MonitorId>,
    ) -> Result<Option<MonitorId>, AlertsDbError> {
        let after = after.map(|id| id.0.as_bytes().to_vec()).unwrap_or_default();
        Ok(self
            .conn
            .prepare_cached(NEXT_HELD_MONITOR_SQL)?
            .query_row([after], |row| row.get::<_, [u8; 16]>(0))
            .optional()?
            .map(|id| MonitorId(Uuid::from_bytes(id))))
    }

    /// Make every held event due when `silences`, as they are at `now`, let go
    /// of its monitor. Delivery reads the durable silences again before it acts,
    /// so this only decides when to look.
    pub fn reschedule_held(
        &mut self,
        silences: &SilenceSet,
        now: u64,
    ) -> Result<(), AlertsDbError> {
        let mut after = None;
        while let Some(monitor_id) = self.next_held_monitor(after)? {
            let until = silences.silenced_until(monitor_id, now);
            self.conn
                .prepare_cached(RESCHEDULE_HELD_SQL)?
                .execute(params![
                    monitor_id.0.as_bytes().as_slice(),
                    until.unwrap_or(now),
                    until.is_some(),
                ])?;
            after = Some(monitor_id);
        }
        Ok(())
    }

    /// Deliveries matching `filter`, newest first, after `after`.
    pub fn list_deliveries(
        &self,
        filter: DeliveryFilter,
        after: Option<DeliveryCursor>,
        limit: usize,
    ) -> Result<Vec<DeliverySummary>, AlertsDbError> {
        let mut conditions = Vec::new();
        let mut values: Vec<Box<dyn ToSql>> = Vec::new();
        let filter: Option<(&str, Box<dyn ToSql>)> = match filter {
            DeliveryFilter::All => None,
            DeliveryFilter::Monitor(id) => Some(("monitor_id", Box::new(id.0.as_bytes().to_vec()))),
            DeliveryFilter::Target(id) => Some(("target_id", Box::new(id.0.as_bytes().to_vec()))),
            DeliveryFilter::Status(status) => Some(("status", Box::new(status_code(status)))),
        };
        if let Some((column, value)) = filter {
            conditions.push(format!("o.{column} = ?"));
            values.push(value);
        }
        if let Some(after) = after {
            conditions.push("(o.created_at, o.event_id) < (?, ?)".to_owned());
            values.push(Box::new(after.created_at_unix_nano));
            values.push(Box::new(after.event_id.as_bytes().to_vec()));
        }
        values.push(Box::new(limit.clamp(1, 500) as u64));
        let predicate = if conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", conditions.join(" AND "))
        };
        let mut statement = self.conn.prepare_cached(&format!(
            "{SELECT_SUMMARY} {predicate} ORDER BY o.created_at DESC, o.event_id DESC LIMIT ?"
        ))?;
        let rows = statement.query_map(params_from_iter(values), raw_summary)?;
        rows.map(|row| row?.decode()).collect()
    }

    pub fn get_delivery(&self, event_id: Uuid) -> Result<Option<DeliverySummary>, AlertsDbError> {
        self.conn
            .prepare_cached(&format!("{SELECT_SUMMARY} WHERE o.event_id = ?1"))?
            .query_row([event_id.as_bytes().as_slice()], raw_summary)
            .optional()?
            .map(RawSummary::decode)
            .transpose()
    }

    /// Projected results of one event, oldest first.
    pub fn delivery_results(&self, event_id: Uuid) -> Result<Vec<DeliveryResult>, AlertsDbError> {
        read_results(&self.conn, event_id)
    }

    pub fn delivery_counts(&self) -> Result<Vec<DeliveryCount>, AlertsDbError> {
        let mut statement = self.conn.prepare_cached(
            "SELECT status, count(*), min(created_at) FROM outbox GROUP BY status ORDER BY status",
        )?;
        let rows = statement.query_map([], |row| {
            Ok(DeliveryCount {
                status: status_from_code(row, 0)?,
                count: row.get(1)?,
                oldest_created_at_unix_nano: row.get(2)?,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// Forget up to `limit` finished events created before `before`. The
    /// durable records are untouched, and the frontier keeps the events from
    /// being folded again.
    pub fn prune_deliveries(&mut self, before: u64, limit: usize) -> Result<usize, AlertsDbError> {
        let tx = self.conn.transaction()?;
        let mut pruned = 0;
        for status in [
            DeliveryStatus::Succeeded,
            DeliveryStatus::DeliveryFailed,
            DeliveryStatus::Silenced,
        ] {
            let ids: Vec<[u8; 16]> = tx
                .prepare_cached(
                    "SELECT event_id FROM outbox WHERE status = ?1 AND created_at < ?2 LIMIT ?3",
                )?
                .query_map(
                    params![status_code(status), before, (limit - pruned) as u64],
                    |row| row.get(0),
                )?
                .collect::<Result<_, _>>()?;
            for id in &ids {
                tx.prepare_cached("DELETE FROM delivery_results WHERE event_id = ?1")?
                    .execute([id.as_slice()])?;
                tx.prepare_cached("DELETE FROM outbox WHERE event_id = ?1")?
                    .execute([id.as_slice()])?;
            }
            pruned += ids.len();
        }
        tx.commit()?;
        Ok(pruned)
    }
}

fn advance_frontier(
    tx: &Transaction<'_>,
    head: &StateHead,
    folded_to: u64,
) -> Result<(), AlertsDbError> {
    let newest = &head.latest_transition;
    let opened_by = head
        .open_incident
        .as_ref()
        .map(|incident| serde_json::to_vec(&incident.transition))
        .transpose()?;
    tx.prepare_cached(
        "INSERT INTO notification_frontier(monitor_id, head_sequence, head_json, folded_sequence,
           opened_by_json)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(monitor_id) DO UPDATE SET
           head_sequence = excluded.head_sequence, head_json = excluded.head_json,
           opened_by_json = excluded.opened_by_json,
           folded_sequence = max(notification_frontier.folded_sequence, excluded.folded_sequence)
         WHERE excluded.head_sequence >= notification_frontier.head_sequence",
    )?
    .execute(params![
        head.monitor_id.0.as_bytes().as_slice(),
        newest.sequence,
        serde_json::to_vec(newest)?,
        folded_to,
        opened_by,
    ])?;
    Ok(())
}

fn insert_event(tx: &Transaction<'_>, event: &OutboxEvent) -> Result<(), AlertsDbError> {
    let notification_id = event.notification_id.as_bytes().as_slice();
    let inserted = tx
        .prepare_cached(
            "INSERT INTO outbox(event_id, notification_id, monitor_id, monitor_name, target_id,
               sequence, kind, created_at, transition_json, firing_event_id, status, blocked,
               held, window_start, next_attempt_at, attempt_count)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, 0,
               EXISTS(SELECT 1 FROM outbox WHERE status < 2 AND notification_id = ?2
                      AND sequence < ?6),
               0, ?8, ?8, 0)
             ON CONFLICT(event_id) DO NOTHING",
        )?
        .execute(params![
            event.event_id.as_bytes().as_slice(),
            notification_id,
            event.monitor_id.0.as_bytes().as_slice(),
            event.monitor_name,
            event.target_id.0.as_bytes().as_slice(),
            event.transition_sequence,
            kind_code(event.kind),
            event.created_at_unix_nano,
            serde_json::to_vec(&event.transition)?,
            event
                .firing_event_id
                .as_ref()
                .map(|id| id.as_bytes().as_slice()),
        ])?;
    if inserted > 0 {
        // A chain walk can insert an earlier event after a later one.
        tx.prepare_cached(
            "UPDATE outbox SET blocked = 1
             WHERE status < 2 AND notification_id = ?1 AND sequence > ?2 AND blocked = 0",
        )?
        .execute(params![notification_id, event.transition_sequence])?;
        // The alert this follows is over, so there is no silence to wait for.
        tx.prepare_cached(
            "UPDATE outbox SET next_attempt_at = min(next_attempt_at, ?3)
             WHERE status < 2 AND held = 1 AND notification_id = ?1 AND sequence < ?2",
        )?
        .execute(params![
            notification_id,
            event.transition_sequence,
            event.created_at_unix_nano
        ])?;
    }
    Ok(())
}

fn read_results(
    conn: &rusqlite::Connection,
    event_id: Uuid,
) -> Result<Vec<DeliveryResult>, AlertsDbError> {
    let mut statement = conn.prepare_cached(
        "SELECT record_json FROM delivery_results WHERE event_id = ?1 ORDER BY attempt_id",
    )?;
    let rows = statement.query_map([event_id.as_bytes().as_slice()], |row| {
        row.get::<_, Vec<u8>>(0)
    })?;
    rows.map(|row| Ok(serde_json::from_slice(&row?)?)).collect()
}

/// An event row before decoding its JSON column, which rusqlite's row
/// callbacks cannot fail on with our error type.
struct RawEvent {
    event: OutboxEventColumns,
    transition: Vec<u8>,
}

struct OutboxEventColumns {
    event_id: Uuid,
    notification_id: Uuid,
    monitor_id: MonitorId,
    monitor_name: String,
    target_id: NotificationTargetId,
    transition_sequence: u64,
    kind: NotificationKind,
    created_at_unix_nano: u64,
    firing_event_id: Option<Uuid>,
}

fn raw_event(row: &Row<'_>) -> Result<RawEvent, rusqlite::Error> {
    let uuid = |index| row.get::<_, [u8; 16]>(index).map(Uuid::from_bytes);
    Ok(RawEvent {
        event: OutboxEventColumns {
            event_id: uuid(0)?,
            notification_id: uuid(1)?,
            monitor_id: MonitorId(uuid(2)?),
            monitor_name: row.get(3)?,
            target_id: NotificationTargetId(uuid(4)?),
            transition_sequence: row.get(5)?,
            kind: match row.get::<_, u8>(6)? {
                0 => NotificationKind::Firing,
                1 => NotificationKind::Resolved,
                other => return Err(rusqlite::Error::IntegralValueOutOfRange(6, other.into())),
            },
            created_at_unix_nano: row.get(7)?,
            firing_event_id: row.get::<_, Option<[u8; 16]>>(8)?.map(Uuid::from_bytes),
        },
        transition: row.get(9)?,
    })
}

impl RawEvent {
    fn decode(self) -> Result<OutboxEvent, AlertsDbError> {
        let event = self.event;
        Ok(OutboxEvent {
            event_id: event.event_id,
            notification_id: event.notification_id,
            monitor_id: event.monitor_id,
            monitor_name: event.monitor_name,
            target_id: event.target_id,
            transition_sequence: event.transition_sequence,
            kind: event.kind,
            created_at_unix_nano: event.created_at_unix_nano,
            firing_event_id: event.firing_event_id,
            transition: serde_json::from_slice(&self.transition)?,
        })
    }
}

const SELECT_SUMMARY: &str = "SELECT o.event_id, o.notification_id, o.monitor_id, o.monitor_name,
       o.target_id, o.sequence, o.kind, o.created_at, o.firing_event_id, o.transition_json,
       o.status, o.attempt_count, o.next_attempt_at, o.last_result_at, o.last_http_status,
       o.last_error_class, o.blocked, t.name, t.enabled, coalesce(t.deleted, 1), o.held,
       o.window_start
     FROM outbox o LEFT JOIN notification_targets t ON t.target_id = o.target_id";

struct RawSummary {
    event: RawEvent,
    state: DeliveryState,
    paused: bool,
    blocked: bool,
    target_name: Option<String>,
}

fn raw_summary(row: &Row<'_>) -> Result<RawSummary, rusqlite::Error> {
    let status = status_from_code(row, 10)?;
    let open = !status.is_terminal();
    let live_target = !row.get::<_, bool>(19)?;
    Ok(RawSummary {
        event: raw_event(row)?,
        state: DeliveryState {
            status,
            attempt_count: row.get::<_, u64>(11)? as usize,
            held: row.get(20)?,
            window_start_unix_nano: row.get(21)?,
            next_attempt_at_unix_nano: open.then(|| row.get(12)).transpose()?,
            last_result_at_unix_nano: row.get(13)?,
            last_http_status: row.get(14)?,
            last_error_class: row.get(15)?,
        },
        paused: open && live_target && !row.get::<_, bool>(18)?,
        blocked: open && row.get::<_, bool>(16)?,
        target_name: if live_target { row.get(17)? } else { None },
    })
}

impl RawSummary {
    fn decode(self) -> Result<DeliverySummary, AlertsDbError> {
        Ok(DeliverySummary {
            event: self.event.decode()?,
            state: self.state,
            paused: self.paused,
            blocked: self.blocked,
            target_name: self.target_name,
        })
    }
}

fn kind_code(kind: NotificationKind) -> u8 {
    match kind {
        NotificationKind::Firing => 0,
        NotificationKind::Resolved => 1,
    }
}

fn status_code(status: DeliveryStatus) -> u8 {
    match status {
        DeliveryStatus::Pending => 0,
        DeliveryStatus::Retrying => 1,
        DeliveryStatus::Succeeded => 2,
        DeliveryStatus::DeliveryFailed => 3,
        DeliveryStatus::Silenced => 4,
    }
}

fn status_from_code(row: &Row<'_>, index: usize) -> Result<DeliveryStatus, rusqlite::Error> {
    Ok(match row.get::<_, u8>(index)? {
        0 => DeliveryStatus::Pending,
        1 => DeliveryStatus::Retrying,
        2 => DeliveryStatus::Succeeded,
        3 => DeliveryStatus::DeliveryFailed,
        4 => DeliveryStatus::Silenced,
        other => {
            return Err(rusqlite::Error::IntegralValueOutOfRange(
                index,
                other.into(),
            ))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AlertState, AlertStatus, BuiltInTargetFormat, DeliveryOutcome, LogicalSecretId,
        NotificationTarget, NotificationTargetKind, OpenIncident, Silence, SilenceId, SilenceScope,
        TargetFormat, ALERT_RECORD_SCHEMA_VERSION, DELIVERY_RESULT_SCHEMA_VERSION,
        SILENCE_SCHEMA_VERSION, STATE_RECORD_SCHEMA_VERSION,
    };

    fn db() -> AlertsDb {
        AlertsDb::open_in_memory(Uuid::new_v4()).unwrap()
    }

    fn reference(sequence: u64) -> TransitionRef {
        TransitionRef {
            sequence,
            monitor_revision: 1,
            slot_id: sequence,
            status: AlertStatus::Firing,
            sha256: "digest".into(),
            created_at_unix_nano: sequence,
        }
    }

    fn head(monitor_id: MonitorId, sequence: u64, opened_by: Option<u64>) -> StateHead {
        StateHead {
            schema_version: STATE_RECORD_SCHEMA_VERSION,
            deployment_id: "d".into(),
            monitor_id,
            state: AlertState {
                monitor_revision: 1,
                status: AlertStatus::Firing,
                since_unix_nano: 1,
                last_evaluated_at_unix_nano: 1,
                last_slot_id: sequence,
                last_value: None,
                last_error_class: None,
                transition_sequence: sequence,
                stale: false,
                interrupted: None,
            },
            latest_transition: reference(sequence),
            open_incident: opened_by.map(|sequence| OpenIncident {
                transition: reference(sequence),
                notification_target_ids: vec![],
            }),
            updated_at_unix_nano: 1,
        }
    }

    fn event(
        monitor_id: MonitorId,
        target_id: NotificationTargetId,
        sequence: u64,
        created_at: u64,
    ) -> OutboxEvent {
        OutboxEvent {
            event_id: Uuid::new_v4(),
            notification_id: crate::notification_id("d", monitor_id, target_id),
            monitor_id,
            monitor_name: "m".into(),
            target_id,
            transition_sequence: sequence,
            kind: if sequence % 2 == 1 {
                NotificationKind::Firing
            } else {
                NotificationKind::Resolved
            },
            created_at_unix_nano: created_at,
            firing_event_id: None,
            transition: reference(sequence),
        }
    }

    fn result(event: &OutboxEvent, outcome: DeliveryOutcome, next: Option<u64>) -> DeliveryResult {
        DeliveryResult {
            schema_version: DELIVERY_RESULT_SCHEMA_VERSION,
            event_id: event.event_id,
            attempt_id: Uuid::new_v4(),
            worker_id: Uuid::nil(),
            started_at_unix_nano: 1,
            finished_at_unix_nano: 2,
            outcome,
            http_status: Some(500),
            error_class: Some("http_status".into()),
            next_attempt_at_unix_nano: next,
        }
    }

    fn target(id: NotificationTargetId, revision: u64, enabled: bool) -> NotificationTarget {
        NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id,
            revision,
            name: "pager".into(),
            enabled,
            kind: NotificationTargetKind::SlackWebhook,
            format: TargetFormat::BuiltIn {
                format: BuiltInTargetFormat::Slack,
            },
            timeout_millis: 1_000,
            logical_secret_id: LogicalSecretId::new(),
            secret_generation: 1,
            created_at_unix_nano: 1,
            updated_at_unix_nano: 1,
        }
    }

    fn due(db: &AlertsDb, target: NotificationTargetId, now: u64) -> Vec<Uuid> {
        db.due_deliveries(target, now, 0, 10)
            .unwrap()
            .into_iter()
            .map(|event| event.event_id)
            .collect()
    }

    #[test]
    fn later_events_of_an_instance_wait_for_earlier_ones_in_either_insert_order() {
        let (monitor, pager) = (MonitorId::new(), NotificationTargetId::new());
        let firing = event(monitor, pager, 1, 10);
        let resolved = event(monitor, pager, 2, 20);
        for order in [[&firing, &resolved], [&resolved, &firing]] {
            let mut db = db();
            for event in order {
                db.fold_events(monitor, std::slice::from_ref(event), None)
                    .unwrap();
            }
            assert_eq!(due(&db, pager, 100), [firing.event_id]);
            assert!(db.get_delivery(resolved.event_id).unwrap().unwrap().blocked);

            // Still blocked while the first is retrying ...
            let retry = result(&firing, DeliveryOutcome::RetryableFailure, Some(200));
            db.fold_delivery_results(firing.event_id, &[retry]).unwrap();
            assert!(due(&db, pager, 100).is_empty());
            // ... and released once it is finished, whatever the outcome.
            let ended = result(&firing, DeliveryOutcome::PermanentFailure, None);
            let state = db
                .fold_delivery_results(firing.event_id, &[ended])
                .unwrap()
                .unwrap();
            assert_eq!(state.status, DeliveryStatus::DeliveryFailed);
            assert_eq!(due(&db, pager, 300), [resolved.event_id]);
        }
    }

    #[test]
    fn instances_and_targets_are_independent() {
        let mut db = db();
        let (monitor, pager, chat) = (
            MonitorId::new(),
            NotificationTargetId::new(),
            NotificationTargetId::new(),
        );
        let to_pager = event(monitor, pager, 1, 10);
        let to_chat = event(monitor, chat, 1, 10);
        let other = event(MonitorId::new(), pager, 5, 11);
        db.fold_events(
            monitor,
            &[to_pager.clone(), to_chat.clone(), other.clone()],
            None,
        )
        .unwrap();
        assert_eq!(due(&db, pager, 100), [to_pager.event_id, other.event_id]);
        assert_eq!(due(&db, chat, 100), [to_chat.event_id]);
        assert!(due(&db, chat, 9).is_empty(), "not due before its schedule");

        let mut ids = [pager, chat];
        ids.sort_unstable_by_key(|id| id.0);
        assert_eq!(db.next_outbox_target(None).unwrap(), Some(ids[0]));
        assert_eq!(db.next_outbox_target(Some(ids[0])).unwrap(), Some(ids[1]));
        assert_eq!(db.next_outbox_target(Some(ids[1])).unwrap(), None);
    }

    #[test]
    fn a_disabled_target_pauses_and_a_deleted_one_does_not() {
        let mut db = db();
        let (monitor, pager) = (MonitorId::new(), NotificationTargetId::new());
        let pending = event(monitor, pager, 1, 10);
        db.fold_events(monitor, std::slice::from_ref(&pending), None)
            .unwrap();
        db.fold_notification_target(&target(pager, 1, false))
            .unwrap();
        assert!(due(&db, pager, 100).is_empty());
        let summary = db.get_delivery(pending.event_id).unwrap().unwrap();
        assert!(summary.paused);
        assert_eq!(summary.target_name.as_deref(), Some("pager"));
        // Expired events of a disabled target are still handed out, to be ended.
        assert_eq!(db.due_deliveries(pager, 100, 10, 10).unwrap().len(), 1);

        db.fold_notification_target(&target(pager, 2, true))
            .unwrap();
        assert_eq!(due(&db, pager, 100), [pending.event_id]);
        db.fold_notification_target(&target(pager, 3, false))
            .unwrap();
        db.tombstone_notification_target(pager, 3, 50).unwrap();
        assert_eq!(due(&db, pager, 100), [pending.event_id]);
        let summary = db.get_delivery(pending.event_id).unwrap().unwrap();
        assert!(!summary.paused);
        assert_eq!(summary.target_name, None);
    }

    #[test]
    fn deferring_postpones_only_unfinished_events() {
        let mut db = db();
        let (monitor, pager) = (MonitorId::new(), NotificationTargetId::new());
        let pending = event(monitor, pager, 1, 10);
        db.fold_events(monitor, std::slice::from_ref(&pending), None)
            .unwrap();
        db.defer_delivery(pending.event_id, 500).unwrap();
        assert!(due(&db, pager, 499).is_empty());
        assert_eq!(due(&db, pager, 500), [pending.event_id]);
        // Folding authoritative results replaces the local postponement.
        db.fold_delivery_results(pending.event_id, &[]).unwrap();
        assert_eq!(due(&db, pager, 100), [pending.event_id]);
    }

    #[test]
    fn held_events_follow_the_silences_and_the_end_of_their_alert() {
        let mut db = db();
        let (noisy, other, pager) = (
            MonitorId::new(),
            MonitorId::new(),
            NotificationTargetId::new(),
        );
        let first = event(noisy, pager, 1, 10);
        let second = event(other, pager, 1, 11);
        db.fold_events(noisy, &[first.clone(), second.clone()], None)
            .unwrap();
        assert!(!db.has_held_deliveries().unwrap());
        for event in [&first, &second] {
            let state = db
                .fold_delivery_results(
                    event.event_id,
                    &[result(event, DeliveryOutcome::Held, Some(500))],
                )
                .unwrap()
                .unwrap();
            assert!(state.held);
        }
        assert!(db.has_held_deliveries().unwrap());
        assert!(due(&db, pager, 499).is_empty());

        let silences = |ends_at| SilenceSet {
            schema_version: SILENCE_SCHEMA_VERSION,
            silences: vec![Silence {
                id: SilenceId(Uuid::new_v4()),
                revision: 1,
                scope: SilenceScope::Monitors { ids: vec![noisy] },
                reason: String::new(),
                starts_at_unix_nano: 10,
                ends_at_unix_nano: ends_at,
                created_at_unix_nano: 10,
                updated_at_unix_nano: 10,
            }],
        };
        // Shortened for one monitor, over for the other.
        db.reschedule_held(&silences(300), 100).unwrap();
        assert_eq!(due(&db, pager, 100), [second.event_id]);
        assert_eq!(due(&db, pager, 300), [second.event_id, first.event_id]);
        // Extended. An event that is already due is not pushed back.
        db.reschedule_held(&silences(900), 200).unwrap();
        assert_eq!(due(&db, pager, 899), [second.event_id]);

        // Its Resolved makes a held Firing due, and keeps it so.
        let resolved = event(noisy, pager, 2, 250);
        db.fold_events(noisy, std::slice::from_ref(&resolved), None)
            .unwrap();
        db.reschedule_held(&silences(900), 250).unwrap();
        assert_eq!(due(&db, pager, 250), [second.event_id, first.event_id]);
        let ended = result(&first, DeliveryOutcome::Silenced, None);
        db.fold_delivery_results(first.event_id, &[ended]).unwrap();
        let summary = db.get_delivery(first.event_id).unwrap().unwrap();
        assert_eq!(summary.state.status, DeliveryStatus::Silenced);
        assert!(!summary.state.held);
        assert_eq!(due(&db, pager, 250), [second.event_id, resolved.event_id]);
    }

    #[test]
    fn frontier_gaps_close_only_when_the_walk_completes() {
        let mut db = db();
        let (monitor, pager) = (MonitorId::new(), NotificationTargetId::new());
        db.fold_frontier(&head(monitor, 3, Some(1))).unwrap();
        db.fold_frontier(&head(monitor, 2, None)).unwrap();
        let gap = FrontierGap {
            monitor_id: monitor,
            head: reference(3),
            opened_by: Some(reference(1)),
            folded_sequence: 0,
        };
        assert_eq!(
            db.frontier_gaps(None, 10).unwrap(),
            std::slice::from_ref(&gap)
        );
        assert!(db.frontier_gaps(Some(monitor), 10).unwrap().is_empty());
        db.fold_events(monitor, &[event(monitor, pager, 3, 3)], None)
            .unwrap();
        assert_eq!(db.frontier_gaps(None, 10).unwrap(), [gap]);
        db.fold_events(monitor, &[], Some(3)).unwrap();
        assert!(db.frontier_gaps(None, 10).unwrap().is_empty());
        db.fold_frontier(&head(monitor, 4, None)).unwrap();
        let gap = &db.frontier_gaps(None, 10).unwrap()[0];
        assert_eq!((gap.folded_sequence, &gap.opened_by), (3, &None));
    }

    #[test]
    fn listing_is_newest_first_filtered_and_paged() {
        let mut db = db();
        let (monitor, pager) = (MonitorId::new(), NotificationTargetId::new());
        // Equal timestamps exercise the event-ID tiebreak.
        let mut events: Vec<_> = (0..5)
            .map(|index| event(MonitorId::new(), pager, 1, 10 + index / 2))
            .collect();
        events.push(event(monitor, NotificationTargetId::new(), 1, 1));
        db.fold_events(monitor, &events, None).unwrap();
        db.fold_delivery_results(
            events[0].event_id,
            &[result(&events[0], DeliveryOutcome::Accepted, None)],
        )
        .unwrap();
        let mut expected: Vec<_> = events
            .iter()
            .map(|event| (event.created_at_unix_nano, event.event_id))
            .collect();
        expected.sort_unstable_by(|a, b| b.cmp(a));

        let mut listed = Vec::new();
        let mut after = None;
        loop {
            let page = db.list_deliveries(DeliveryFilter::All, after, 2).unwrap();
            listed.extend(
                page.iter()
                    .map(|row| (row.event.created_at_unix_nano, row.event.event_id)),
            );
            let Some(last) = page.last() else { break };
            after = Some(DeliveryCursor {
                created_at_unix_nano: last.event.created_at_unix_nano,
                event_id: last.event.event_id,
            });
        }
        assert_eq!(listed, expected);

        let only = |filter| {
            db.list_deliveries(filter, None, 10)
                .unwrap()
                .into_iter()
                .map(|row| row.event.event_id)
                .collect::<Vec<_>>()
        };
        assert_eq!(only(DeliveryFilter::Monitor(monitor)), [events[5].event_id]);
        assert_eq!(only(DeliveryFilter::Target(pager)).len(), 5);
        assert_eq!(
            only(DeliveryFilter::Status(DeliveryStatus::Succeeded)),
            [events[0].event_id]
        );
        assert_eq!(
            db.delivery_counts().unwrap(),
            [
                DeliveryCount {
                    status: DeliveryStatus::Pending,
                    count: 5,
                    oldest_created_at_unix_nano: 1
                },
                DeliveryCount {
                    status: DeliveryStatus::Succeeded,
                    count: 1,
                    oldest_created_at_unix_nano: 10
                },
            ]
        );
    }

    #[test]
    fn pruning_forgets_only_old_finished_events() {
        let mut db = db();
        let pager = NotificationTargetId::new();
        let events: Vec<_> = [10, 10, 90]
            .into_iter()
            .map(|at| event(MonitorId::new(), pager, 1, at))
            .collect();
        db.fold_events(MonitorId::new(), &events, None).unwrap();
        for event in [&events[0], &events[2]] {
            db.fold_delivery_results(
                event.event_id,
                &[result(event, DeliveryOutcome::Accepted, None)],
            )
            .unwrap();
        }
        assert_eq!(db.prune_deliveries(50, 10).unwrap(), 1);
        assert!(db.get_delivery(events[0].event_id).unwrap().is_none());
        assert!(db.delivery_results(events[0].event_id).unwrap().is_empty());
        assert!(db.get_delivery(events[1].event_id).unwrap().is_some());
        assert!(db.get_delivery(events[2].event_id).unwrap().is_some());
    }

    /// Every query a dispatch pass runs must stay on its index: a scan or sort
    /// would make a pass scale with the whole outbox.
    #[test]
    fn dispatch_queries_use_their_indexes() {
        let db = db();
        let plan = |sql: &str| -> String {
            let mut statement = db
                .conn
                .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                .unwrap();
            let count = statement.parameter_count();
            let rows = statement
                .query_map(params_from_iter(vec![0_i64; count]), |row| {
                    row.get::<_, String>(3)
                })
                .unwrap();
            rows.collect::<Result<Vec<_>, _>>().unwrap().join("; ")
        };
        for (sql, index) in [
            (GAPS_SQL.to_owned(), "notification_frontier_gap"),
            // Either ready index leads with the target.
            (NEXT_TARGET_SQL.to_owned(), "outbox_ready"),
            (due_sql("next_attempt_at"), "outbox_ready "),
            (due_sql("window_start"), "outbox_ready_age "),
            (NEXT_HELD_MONITOR_SQL.to_owned(), "outbox_held "),
            (RESCHEDULE_HELD_SQL.to_owned(), "outbox_held "),
            (RESCHEDULE_HELD_SQL.to_owned(), "outbox_instance "),
            (UNBLOCK_SQL.to_owned(), "outbox_instance "),
        ] {
            let plan = plan(&sql);
            assert!(plan.contains(&format!("INDEX {index}")), "{sql}: {plan}");
            assert!(!plan.contains("TEMP B-TREE"), "{sql}: {plan}");
        }
    }
}
