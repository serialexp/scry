//! Hands due notification events to bounded delivery jobs.
//!
//! Targets are served round-robin and each may occupy only a few of the global
//! permits, so one slow receiver with a long backlog delays its own
//! notifications and nobody else's.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

use scry_alert::{NotificationTargetId, OutboxEvent, DELIVERY_HORIZON_NANOS};
use tokio::{
    sync::{watch, Semaphore},
    task::JoinSet,
    time::Instant,
};
use uuid::Uuid;

use crate::{
    delivery::{deliver, Delivery, DeliveryContext, DeliveryError},
    leases::Leases,
};

const TICK: Duration = Duration::from_secs(1);
/// Pause after the lease backend is unreachable.
const LEASE_BACKOFF: Duration = Duration::from_secs(5);
/// Targets visited per database lock.
const TARGETS_PER_LOCK: usize = 64;

#[derive(Clone, Copy, Debug)]
pub struct DispatcherConfig {
    pub max_concurrent: usize,
    pub max_per_target: usize,
    /// How long shutdown waits for running deliveries before aborting them. An
    /// aborted delivery may have reached its receiver and is sent again.
    pub shutdown_grace: Duration,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        Self {
            max_concurrent: 16,
            max_per_target: 2,
            shutdown_grace: Duration::from_secs(10),
        }
    }
}

type InFlight = Arc<StdMutex<HashMap<NotificationTargetId, HashSet<Uuid>>>>;

/// Marks an event as running until dropped, including on panic or abort.
struct Running {
    in_flight: InFlight,
    target_id: NotificationTargetId,
    event_id: Uuid,
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut in_flight = lock(&self.in_flight);
        if let Some(events) = in_flight.get_mut(&self.target_id) {
            events.remove(&self.event_id);
            if events.is_empty() {
                in_flight.remove(&self.target_id);
            }
        }
    }
}

fn lock(
    in_flight: &InFlight,
) -> std::sync::MutexGuard<'_, HashMap<NotificationTargetId, HashSet<Uuid>>> {
    in_flight
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct JobReport {
    event: OutboxEvent,
    result: Result<Delivery, DeliveryError>,
}

pub struct Dispatcher {
    context: Arc<DeliveryContext>,
    leases: Leases,
    config: DispatcherConfig,
    permits: Arc<Semaphore>,
    in_flight: InFlight,
    jobs: JoinSet<JobReport>,
    /// Round-robin resume point: the next pass starts after this target.
    resume_after: Option<NotificationTargetId>,
    /// The last pass ran out of permits, so other targets may be waiting.
    saturated: bool,
    backoff_until: Option<Instant>,
}

impl Dispatcher {
    pub fn new(context: Arc<DeliveryContext>, leases: Leases, config: DispatcherConfig) -> Self {
        Self {
            context,
            leases,
            config,
            permits: Arc::new(Semaphore::new(config.max_concurrent)),
            in_flight: InFlight::default(),
            jobs: JoinSet::new(),
            resume_after: None,
            saturated: false,
            backoff_until: None,
        }
    }

    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let mut interval = tokio::time::interval(TICK);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while !*shutdown.borrow() {
            let pass = tokio::select! {
                _ = interval.tick() => self.tick().await,
                Some(joined) = self.jobs.join_next() => self.refill(joined).await,
                changed = shutdown.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    continue;
                }
            };
            if let Err(error) = pass {
                tracing::warn!(error = %error, "notification dispatch pass failed");
            }
        }
        self.drain().await;
    }

    /// Use the permit a finished job released without waiting for a tick:
    /// for whichever target is next if others are waiting, else for the same
    /// target's backlog.
    async fn refill(
        &mut self,
        joined: Result<JobReport, tokio::task::JoinError>,
    ) -> Result<(), scry_alert::AlertsDbError> {
        let target = self.record(joined);
        if self.saturated {
            return self.tick().await;
        }
        let Some(target) = target.filter(|_| !self.backing_off()) else {
            return Ok(());
        };
        let context = self.context.clone();
        let db = context.db.lock().await;
        self.fill_target(&db, target, (context.clock)())?;
        Ok(())
    }

    fn backing_off(&self) -> bool {
        self.backoff_until
            .is_some_and(|until| Instant::now() < until)
    }

    /// One pass: visit every target with ready events once, starting after the
    /// resume point, until permits run out.
    pub(crate) async fn tick(&mut self) -> Result<(), scry_alert::AlertsDbError> {
        self.saturated = false;
        if self.backing_off() {
            return Ok(());
        }
        self.backoff_until = None;
        let context = self.context.clone();
        let now = (context.clock)();
        let start = self.resume_after.take();
        let mut after = start;
        let mut wrapped = start.is_none();
        loop {
            // Released between batches so evaluations and the API interleave.
            let db = context.db.lock().await;
            for _ in 0..TARGETS_PER_LOCK {
                let Some(target) = db.next_outbox_target(after)? else {
                    if wrapped {
                        return Ok(());
                    }
                    wrapped = true;
                    after = None;
                    continue;
                };
                if wrapped && start.is_some_and(|start| target.0 > start.0) {
                    return Ok(());
                }
                let spawned = self.fill_target(&db, target, now)?;
                if self.permits.available_permits() == 0 {
                    // A target that got nothing goes first next time.
                    self.resume_after = if spawned > 0 { Some(target) } else { after };
                    self.saturated = true;
                    return Ok(());
                }
                after = Some(target);
            }
        }
    }

    /// Start due deliveries for `target` up to its share.
    fn fill_target(
        &mut self,
        db: &scry_alert::AlertsDb,
        target: NotificationTargetId,
        now: u64,
    ) -> Result<usize, scry_alert::AlertsDbError> {
        let running = lock(&self.in_flight)
            .get(&target)
            .cloned()
            .unwrap_or_default();
        let share = self
            .config
            .max_per_target
            .saturating_sub(running.len())
            .min(self.permits.available_permits());
        if share == 0 {
            return Ok(0);
        }
        let expired_before = now.saturating_sub(DELIVERY_HORIZON_NANOS);
        let mut spawned = 0;
        for event in db.due_deliveries(target, now, expired_before, share + running.len())? {
            if spawned == share {
                break;
            }
            if !running.contains(&event.event_id) && self.spawn(event) {
                spawned += 1;
            }
        }
        Ok(spawned)
    }

    fn spawn(&mut self, event: OutboxEvent) -> bool {
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            return false;
        };
        lock(&self.in_flight)
            .entry(event.target_id)
            .or_default()
            .insert(event.event_id);
        let running = Running {
            in_flight: self.in_flight.clone(),
            target_id: event.target_id,
            event_id: event.event_id,
        };
        let (context, leases) = (self.context.clone(), self.leases.clone());
        self.jobs.spawn(async move {
            let _permit = permit;
            let _running = running;
            let result = deliver(&leases, &context, &event).await;
            JobReport { event, result }
        });
        true
    }

    /// Log a finished job; returns its target.
    fn record(
        &mut self,
        joined: Result<JobReport, tokio::task::JoinError>,
    ) -> Option<NotificationTargetId> {
        let JobReport { event, result } = match joined {
            Ok(report) => report,
            Err(error) => {
                if !error.is_cancelled() {
                    tracing::error!(error = %error, "notification delivery task panicked");
                }
                return None;
            }
        };
        match result {
            Ok(Delivery::Folded(state))
                if state.status == scry_alert::DeliveryStatus::DeliveryFailed =>
            {
                tracing::warn!(
                    event_id = %event.event_id,
                    monitor_id = %event.monitor_id,
                    target_id = %event.target_id,
                    kind = event.kind.as_str(),
                    attempts = state.attempt_count,
                    http_status = state.last_http_status,
                    error_class = state.last_error_class.as_deref(),
                    "notification delivery failed"
                );
            }
            Ok(delivery) => {
                tracing::debug!(event_id = %event.event_id, target_id = %event.target_id, ?delivery, "notification delivery step");
            }
            Err(DeliveryError::LeaseUnavailable(error)) => {
                if self.backoff_until.is_none() {
                    tracing::warn!(error = %error, "notification lease backend unavailable; pausing delivery");
                }
                self.backoff_until = Some(Instant::now() + LEASE_BACKOFF);
            }
            Err(error) => {
                tracing::warn!(event_id = %event.event_id, target_id = %event.target_id, error = %error, "notification delivery postponed");
            }
        }
        Some(event.target_id)
    }

    async fn drain(mut self) {
        let deadline = Instant::now() + self.config.shutdown_grace;
        loop {
            match tokio::time::timeout_at(deadline, self.jobs.join_next()).await {
                Ok(Some(joined)) => {
                    self.record(joined);
                }
                Ok(None) => return,
                Err(_) => {
                    tracing::warn!(
                        running = self.jobs.len(),
                        "aborting notification deliveries still running at shutdown"
                    );
                    self.jobs.shutdown().await;
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
impl Dispatcher {
    /// Dispatch, and keep refilling, until nothing is running.
    pub(crate) async fn run_until_idle(&mut self) {
        self.tick().await.unwrap();
        while self.refill_one().await {}
    }

    /// Wait for one job and reuse its permit, as `run` does.
    pub(crate) async fn refill_one(&mut self) -> bool {
        let Some(joined) = self.jobs.join_next().await else {
            return false;
        };
        self.refill(joined).await.unwrap();
        true
    }

    /// Wait for running jobs without starting more.
    pub(crate) async fn wait_idle(&mut self) {
        while let Some(joined) = self.jobs.join_next().await {
            self.record(joined);
        }
    }
}
