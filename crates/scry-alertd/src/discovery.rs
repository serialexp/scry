//! Finds committed notifications this process did not commit itself.
//!
//! A state head names the newest transition of its monitor and every
//! transition names the one before it. Walking that chain back to what is
//! already folded recovers the outbox after projection loss and picks up
//! transitions committed by other instances. Nothing else inserts events, so
//! an intent whose transition never became reachable is never delivered.

use std::{collections::HashMap, sync::Arc, time::Duration};

use futures::StreamExt;
use scry_alert::{
    AlertStore, AlertStoreError, FrontierGap, MonitorId, OutboxEvent, DELIVERY_HORIZON_NANOS,
};
use tokio::{sync::watch, time::Instant};

use crate::{
    delivery::DeliveryContext,
    projection::DELIVERY_HISTORY,
    silences::{release_held, RELEASE_INTERVAL},
};

const TICK: Duration = Duration::from_secs(1);
const GAPS_PER_PAGE: usize = 256;
const CONCURRENT_WALKS: usize = 8;
const MIN_BACKOFF: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Older transitions than this can no longer be delivered. The margin over the
/// horizon covers clock differences between instances.
const DELIVERABLE_NANOS: u64 = DELIVERY_HORIZON_NANOS + 10 * 60 * 1_000_000_000;
/// Transitions read per walk once only history is left.
const MAX_HISTORY_WALK: usize = 1_000;
const PRUNE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const PRUNE_BATCH: usize = 500;

#[derive(Default)]
pub struct Discovery {
    /// Monitors whose last walk failed: when to try again, and the delay.
    retries: HashMap<MonitorId, (Instant, Duration)>,
}

pub async fn run(context: Arc<DeliveryContext>, mut shutdown: watch::Receiver<bool>) {
    let mut discovery = Discovery::default();
    let mut interval = tokio::time::interval(TICK);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut prune_at = Instant::now();
    let mut release_at = Instant::now();
    let work = async {
        loop {
            interval.tick().await;
            if let Err(error) = discovery.pass(&context).await {
                tracing::warn!(error = %error, "notification discovery pass failed");
            }
            if Instant::now() >= release_at {
                release_at = Instant::now() + RELEASE_INTERVAL;
                if let Err(error) = release_held(&context).await {
                    tracing::warn!(error = %error, "checking notifications held by silences failed");
                }
            }
            if Instant::now() >= prune_at {
                prune_at = Instant::now() + PRUNE_INTERVAL;
                if let Err(error) = prune(&context).await {
                    tracing::warn!(error = %error, "pruning delivery history failed");
                }
            }
        }
    };
    tokio::select! {
        () = work => {}
        _ = shutdown.wait_for(|stop| *stop) => {}
    }
}

impl Discovery {
    /// Walk every monitor with unfolded transitions once.
    pub async fn pass(
        &mut self,
        context: &DeliveryContext,
    ) -> Result<(), scry_alert::AlertsDbError> {
        let mut after = None;
        loop {
            let page = context
                .db
                .lock()
                .await
                .frontier_gaps(after, GAPS_PER_PAGE)?;
            let Some(last) = page.last() else {
                return Ok(());
            };
            after = Some(last.monitor_id);
            let now = Instant::now();
            let due: Vec<_> = page
                .into_iter()
                .filter(|gap| {
                    self.retries
                        .get(&gap.monitor_id)
                        .is_none_or(|(at, _)| *at <= now)
                })
                .collect();
            let walks: Vec<_> = due
                .into_iter()
                .map(|gap| async move { (gap.monitor_id, walk(context, &gap).await) })
                .collect();
            let mut walks = futures::stream::iter(walks).buffer_unordered(CONCURRENT_WALKS);
            while let Some((id, result)) = walks.next().await {
                match result {
                    Ok(()) => {
                        self.retries.remove(&id);
                    }
                    Err(error) => {
                        let delay = self
                            .retries
                            .get(&id)
                            .map_or(MIN_BACKOFF, |(_, delay)| (*delay * 2).min(MAX_BACKOFF));
                        tracing::warn!(monitor_id = %id, error = %error, retry_in = ?delay, "could not read committed notifications");
                        self.retries.insert(id, (Instant::now() + delay, delay));
                    }
                }
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum WalkError {
    #[error(transparent)]
    Store(#[from] AlertStoreError),
    #[error(transparent)]
    Database(#[from] scry_alert::AlertsDbError),
}

/// Fold the chain of one monitor from its newest transition back to
/// `gap.folded_sequence`, or as far back as deliveries are kept.
///
/// Everything still deliverable is inserted at once, before older history is
/// read: were a Resolved inserted without the undelivered Firing before it, it
/// could be sent first. The transition that opened the current incident is
/// among them however old it is, because a silence may still hold its
/// notifications. Only a transient error leaves the gap open.
async fn walk(context: &DeliveryContext, gap: &FrontierGap) -> Result<(), WalkError> {
    let alert_store = AlertStore::new(context.store.as_ref());
    let now = (context.clock)();
    let history_start = now.saturating_sub(DELIVERY_HISTORY.as_nanos() as u64);
    let deliverable_start = now.saturating_sub(DELIVERABLE_NANOS);
    let mut events: Vec<OutboxEvent> = Vec::new();
    // A newer one is part of the walk below.
    let opened_by = gap.opened_by.as_ref().filter(|opened| {
        opened.sequence > gap.folded_sequence && opened.created_at_unix_nano < deliverable_start
    });
    if let Some(opened) = opened_by {
        let read = alert_store
            .read_referenced_transition(gap.monitor_id, &context.deployment_id, opened)
            .await;
        match read {
            Ok(record) => events.extend(OutboxEvent::from_transition(&record, opened)),
            Err(error) if error.is_transient() => return Err(error.into()),
            Err(error) => {
                tracing::error!(monitor_id = %gap.monitor_id, sequence = opened.sequence, error = %error, "transition that opened an alert is unusable; a notification held by a silence is lost");
            }
        }
    }
    let mut deliverable = true;
    let mut history = 0;
    let mut sequence = gap.head.sequence;
    let mut key =
        (gap.head.created_at_unix_nano >= history_start).then(|| gap.head.key(gap.monitor_id));
    while let Some(current) = key.take() {
        if sequence <= gap.folded_sequence || history >= MAX_HISTORY_WALK {
            break;
        }
        let read = alert_store
            .read_transition(gap.monitor_id, &context.deployment_id, &current)
            .await;
        let (record, reference) = match read {
            Ok(read) => read,
            Err(error) if error.is_transient() => return Err(error.into()),
            Err(error) => {
                tracing::error!(monitor_id = %gap.monitor_id, sequence, error = %error, "alert transition chain is broken; earlier notifications are lost");
                break;
            }
        };
        if reference.sequence != sequence
            || (sequence == gap.head.sequence && reference != gap.head)
        {
            tracing::error!(monitor_id = %gap.monitor_id, sequence, path = current, "alert transition does not continue its chain; earlier notifications are lost");
            break;
        }
        if record.created_at_unix_nano < history_start {
            break;
        }
        if deliverable && record.created_at_unix_nano < deliverable_start {
            deliverable = false;
            let batch = std::mem::take(&mut events);
            context
                .db
                .lock()
                .await
                .fold_events(gap.monitor_id, &batch, None)?;
        }
        history += usize::from(!deliverable);
        events.extend(OutboxEvent::from_transition(&record, &reference));
        sequence -= 1;
        key = record.previous_transition_key;
    }
    context
        .db
        .lock()
        .await
        .fold_events(gap.monitor_id, &events, Some(gap.head.sequence))?;
    Ok(())
}

/// Drop finished deliveries older than the history window, in batches.
async fn prune(context: &DeliveryContext) -> Result<(), scry_alert::AlertsDbError> {
    let before = (context.clock)().saturating_sub(DELIVERY_HISTORY.as_nanos() as u64);
    while context
        .db
        .lock()
        .await
        .prune_deliveries(before, PRUNE_BATCH)?
        == PRUNE_BATCH
    {
        tokio::task::yield_now().await;
    }
    Ok(())
}
