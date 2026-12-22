//! One notification event, delivered at most one attempt further.
//!
//! Object storage decides everything: the intent and pinned target revision
//! say what to send, the immutable results say what already happened. The
//! local outbox only suggests that an event is due. Each step below re-reads
//! the durable records under the event's lease, so any instance can take over
//! at any point.
//!
//! Delivery is at least once. A worker that dies between the receiver's answer
//! and writing its result leaves no trace, and the next worker sends again
//! with the same `Idempotency-Key`.
//!
//! Silences are applied here and nowhere else. While one covers the monitor, a
//! Firing is *held*. If the alert is still open when the silence ends, the
//! Firing is released with a fresh delivery window; if not, it and its Resolved
//! end without being sent. A Resolved whose Firing did go out is sent even
//! during a silence, because it closes something the receiver has open.

use std::{borrow::Cow, sync::Arc, time::Duration};

use object_store::ObjectStore;
use scry_alert::{
    next_attempt_at, AlertStore, AlertStoreError, AlertsDb, DeliveryOutcome, DeliveryResult,
    DeliveryState, DeliveryStatus, IntentBody, NotificationIntent, NotificationKind,
    NotificationTarget, OutboxEvent, SecretKeyring, SilenceSet, DELIVERY_RESULT_SCHEMA_VERSION,
};
use scry_cluster::{LeaseGuard, LeaseProvider};
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::{
    leases::Leases,
    targets::{read_secret, sign, SecretError},
    transport::{WebhookRequest, WebhookTransport},
    Clock,
};

/// Renewed in the background while held, so it need not cover a send.
const LEASE_TTL: Duration = Duration::from_secs(45);
/// How long to leave an event that another worker holds.
const BUSY_DEFER: Duration = Duration::from_secs(5);
/// How long to leave an event whose durable records could not be read, or
/// whose target turned out to be disabled.
const UNAVAILABLE_DEFER: Duration = Duration::from_secs(30);
/// Delays between tries at writing a result. Losing one means sending again.
const RESULT_RETRIES: [Duration; 5] = [
    Duration::from_millis(250),
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(4),
];

pub struct DeliveryContext {
    pub store: Arc<dyn ObjectStore>,
    pub db: Arc<Mutex<AlertsDb>>,
    pub deployment_id: String,
    pub keyring: Arc<SecretKeyring>,
    pub transport: Arc<dyn WebhookTransport>,
    pub clock: Clock,
    /// Identifies this process in the results it writes.
    pub worker_id: Uuid,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Delivery {
    /// The event's state after this call, whether or not it sent anything.
    Folded(DeliveryState),
    /// The target is disabled; the event waits for it.
    Paused,
    /// Another worker holds the event, or took it over.
    Busy,
    /// The event is no longer projected.
    Gone,
}

#[derive(Debug, thiserror::Error)]
pub enum DeliveryError {
    /// No lease means no send; the dispatcher backs off as a whole.
    #[error("notification delivery lease backend unavailable: {0:#}")]
    LeaseUnavailable(anyhow::Error),
    #[error(transparent)]
    Store(#[from] AlertStoreError),
    #[error(transparent)]
    Database(#[from] scry_alert::AlertsDbError),
}

/// Take `event` one step further: fold results others wrote, and if it is
/// still due, attempt it once or end it.
pub async fn deliver(
    leases: &Leases,
    context: &DeliveryContext,
    event: &OutboxEvent,
) -> Result<Delivery, DeliveryError> {
    let key = format!("lease/alert/deliver/{}", event.event_id);
    let result = match leases.try_acquire(&key, LEASE_TTL).await {
        Ok(Some(guard)) => {
            let fence = guard.fence();
            let result = deliver_under_lease(fence.as_ref(), context, event).await;
            guard.release().await;
            result
        }
        Ok(None) => Ok(Delivery::Busy),
        Err(error) => return Err(DeliveryError::LeaseUnavailable(error)),
    };
    let defer = match &result {
        Ok(Delivery::Busy) => BUSY_DEFER,
        Ok(Delivery::Paused) | Err(_) => UNAVAILABLE_DEFER,
        Ok(Delivery::Folded(_) | Delivery::Gone) => return result,
    };
    let until = (context.clock)().saturating_add(defer.as_nanos() as u64);
    context
        .db
        .lock()
        .await
        .defer_delivery(event.event_id, until)?;
    result
}

async fn deliver_under_lease(
    fence: &dyn scry_block::Fence,
    context: &DeliveryContext,
    event: &OutboxEvent,
) -> Result<Delivery, DeliveryError> {
    let alert_store = AlertStore::new(context.store.as_ref());
    let (results, skipped) = alert_store.list_delivery_results(event.event_id).await?;
    if skipped > 0 {
        tracing::error!(event_id = %event.event_id, skipped, "ignoring invalid notification delivery results");
    }
    let Some(mut state) = context
        .db
        .lock()
        .await
        .fold_delivery_results(event.event_id, &results)?
    else {
        return Ok(Delivery::Gone);
    };
    let now = (context.clock)();
    // A held event is looked at whenever it is taken up: its silence may have
    // been ended or extended since the hold was recorded.
    let due = state.held
        || state
            .next_attempt_at_unix_nano
            .is_some_and(|next_attempt| next_attempt <= now);
    if state.status.is_terminal() || !due {
        return Ok(Delivery::Folded(state));
    }

    let decision = match apply_silences(context, &alert_store, event, &state, now).await? {
        Silencing::None => None,
        Silencing::Hold { until } if state.held => {
            let mut db = context.db.lock().await;
            db.hold_delivery(event.event_id, until, recheck_at(now))?;
            state.next_attempt_at_unix_nano = Some(until);
            return Ok(Delivery::Folded(state));
        }
        Silencing::Hold { until } => Some((DeliveryOutcome::Held, Some(until))),
        Silencing::Release => Some((DeliveryOutcome::Released, None)),
        Silencing::End => Some((DeliveryOutcome::Silenced, None)),
    };
    if let Some((outcome, next)) = decision {
        if fence.check().is_err() {
            return Ok(Delivery::Busy);
        }
        let decided_at = (context.clock)();
        let result = DeliveryResult {
            schema_version: DELIVERY_RESULT_SCHEMA_VERSION,
            event_id: event.event_id,
            attempt_id: Uuid::now_v7(),
            worker_id: context.worker_id,
            started_at_unix_nano: decided_at,
            finished_at_unix_nano: decided_at,
            outcome,
            http_status: None,
            error_class: None,
            next_attempt_at_unix_nano: next,
        };
        record_result(&alert_store, &result).await;
        let mut db = context.db.lock().await;
        let Some(folded) =
            db.fold_delivery_results(event.event_id, std::slice::from_ref(&result))?
        else {
            return Ok(Delivery::Gone);
        };
        if let Some(until) = next {
            db.hold_delivery(event.event_id, until, recheck_at(now))?;
        }
        state = folded;
        if outcome != DeliveryOutcome::Released {
            return Ok(Delivery::Folded(state));
        }
    }

    let expired = state
        .expires_at()
        .is_some_and(|expires_at| (context.clock)() >= expires_at);
    let attempt = match read_attempt(context, &alert_store, event).await? {
        Preparation::Disabled if expired => Err(Refusal::End("target_disabled".into())),
        Preparation::Disabled => return Ok(Delivery::Paused),
        Preparation::Refused(Refusal::End(class)) => Err(Refusal::End(class)),
        _ if expired => Err(Refusal::End("horizon_expired".into())),
        Preparation::Refused(refusal) => Err(refusal),
        Preparation::Ready(attempt) => Ok(attempt),
    };
    if fence.check().is_err() {
        return Ok(Delivery::Busy);
    }

    let attempt_id = Uuid::now_v7();
    let started_at = (context.clock)();
    let conclusion = match attempt {
        Ok(attempt) => attempt.send(context, event, started_at).await,
        Err(Refusal::End(class)) => Conclusion {
            outcome: DeliveryOutcome::Abandoned,
            http_status: None,
            error_class: Some(class.into_owned()),
            retry_after: None,
        },
        Err(Refusal::Retry(class)) => Conclusion::failed(class),
    };
    let finished_at = (context.clock)();
    let next = (conclusion.outcome == DeliveryOutcome::RetryableFailure)
        .then(|| {
            next_attempt_at(
                state.window_start_unix_nano,
                finished_at,
                state.attempt_count + 1,
                conclusion
                    .retry_after
                    .map(|after| u64::try_from(after.as_nanos()).unwrap_or(u64::MAX)),
                rand::random(),
            )
        })
        .flatten();
    let result = DeliveryResult {
        schema_version: DELIVERY_RESULT_SCHEMA_VERSION,
        event_id: event.event_id,
        attempt_id,
        worker_id: context.worker_id,
        started_at_unix_nano: started_at,
        finished_at_unix_nano: finished_at,
        outcome: conclusion.outcome,
        http_status: conclusion.http_status,
        error_class: conclusion.error_class,
        next_attempt_at_unix_nano: next,
    };
    // The attempt happened whether or not the lease survived it, and results
    // never conflict, so this is written without another fence check.
    record_result(&alert_store, &result).await;
    let state = context
        .db
        .lock()
        .await
        .fold_delivery_results(event.event_id, std::slice::from_ref(&result))?;
    Ok(state.map_or(Delivery::Gone, Delivery::Folded))
}

/// When to look again at an event whose hold raced with the end of its alert.
fn recheck_at(now: u64) -> u64 {
    now.saturating_add(BUSY_DEFER.as_nanos() as u64)
}

/// What the silences mean for an unfinished event.
enum Silencing {
    /// Nothing: deliver as usual.
    None,
    Hold {
        until: u64,
    },
    /// It was held, the silence is over, and the alert is still firing.
    Release,
    /// There is nothing left to tell.
    End,
}

async fn apply_silences(
    context: &DeliveryContext,
    alert_store: &AlertStore<'_>,
    event: &OutboxEvent,
    state: &DeliveryState,
    now: u64,
) -> Result<Silencing, AlertStoreError> {
    match event.kind {
        NotificationKind::Firing => {
            // Expired before any silence covered it: an ordinary failure.
            if state.expires_at().is_some_and(|at| now >= at) {
                return Ok(Silencing::None);
            }
            let until = read_silences(alert_store)
                .await?
                .silenced_until(event.monitor_id, now);
            if until.is_none() && !state.held {
                return Ok(Silencing::None);
            }
            if !still_firing(context, alert_store, event).await? {
                return Ok(Silencing::End);
            }
            Ok(until.map_or(Silencing::Release, |until| Silencing::Hold { until }))
        }
        NotificationKind::Resolved => {
            let Some(firing) = event.firing_event_id.filter(|_| state.attempt_count == 0) else {
                return Ok(Silencing::None);
            };
            let (results, _) = alert_store.list_delivery_results(firing).await?;
            let firing = DeliveryState::fold(0, &results);
            // After an attempt the receiver may know, whatever it answered.
            let never_told = firing.attempt_count == 0
                && (firing.held || firing.status == DeliveryStatus::Silenced);
            Ok(if never_told {
                Silencing::End
            } else {
                Silencing::None
            })
        }
    }
}

/// The silences as every instance sees them. An unusable record silences
/// nothing: an unwanted notification is better than a missing one.
async fn read_silences(alert_store: &AlertStore<'_>) -> Result<SilenceSet, AlertStoreError> {
    Ok(match definite(alert_store.read_silences().await)? {
        Ok((silences, _)) => silences,
        Err(error) => {
            tracing::error!(error = %error, "alert silences are unusable; notifying as if there were none");
            SilenceSet::default()
        }
    })
}

/// Whether the incident that `event` announces is still open on a monitor that
/// still exists and is enabled. Records that cannot tell count as yes.
async fn still_firing(
    context: &DeliveryContext,
    alert_store: &AlertStore<'_>,
    event: &OutboxEvent,
) -> Result<bool, AlertStoreError> {
    let head = alert_store
        .read_state_head(event.monitor_id, &context.deployment_id)
        .await;
    match definite(head)? {
        Ok(Some(head)) => {
            let opened = head.value.open_incident;
            if opened.is_none_or(|opened| opened.transition.sequence != event.transition_sequence) {
                return Ok(false);
            }
        }
        Ok(None) => {}
        Err(error) => {
            tracing::error!(monitor_id = %event.monitor_id, error = %error, "alert state is unusable; assuming the alert is still firing");
        }
    }
    // The rule itself, because the evaluator records a disabled monitor's end
    // only at its next slot.
    let rule = async {
        let head = alert_store.read_rule_head(event.monitor_id).await?.value;
        if head.deleted {
            return Ok(false);
        }
        let rule = alert_store.read_rule_revision(&head).await?;
        Ok(rule.value.enabled)
    };
    Ok(match definite(rule.await)? {
        Ok(enabled) => enabled,
        Err(error) => {
            tracing::error!(monitor_id = %event.monitor_id, error = %error, "alert rule is unusable; assuming the alert is still firing");
            true
        }
    })
}

/// Why no request can be made right now.
enum Refusal {
    /// It never can be: end the event with this class.
    End(Cow<'static, str>),
    /// An operator can repair it. Counts as a failed attempt, so repair has
    /// the ordinary retry schedule to happen in.
    Retry(&'static str),
}

enum Preparation {
    Ready(Box<Attempt>),
    Disabled,
    Refused(Refusal),
}

/// Everything needed to send, read before the clock starts.
struct Attempt {
    target: NotificationTarget,
    body: String,
    secret: zeroize::Zeroizing<Vec<u8>>,
}

/// Decide from durable records whether and what to send.
///
/// The request itself (URL, headers, timeout, body) is the pinned revision's.
/// Whether to send at all, and the signing secret, come from the target as it
/// is now: an operator who disables a target or replaces a leaked secret means
/// it for notifications already queued too.
async fn read_attempt(
    context: &DeliveryContext,
    alert_store: &AlertStore<'_>,
    event: &OutboxEvent,
) -> Result<Preparation, AlertStoreError> {
    let end = |class: &'static str| Ok(Preparation::Refused(Refusal::End(class.into())));
    let retry = |class| Ok(Preparation::Refused(Refusal::Retry(class)));
    let log = |error: &AlertStoreError| {
        tracing::error!(event_id = %event.event_id, target_id = %event.target_id, monitor_id = %event.monitor_id, error = %error, "durable record needed for a notification is unusable");
    };

    let head = match definite(alert_store.read_target_head(event.target_id).await)? {
        Ok(head) => head.value,
        Err(error) => {
            log(&error);
            return retry("target_unreadable");
        }
    };
    if head.deleted {
        return end("target_deleted");
    }
    let current = match definite(alert_store.read_target_revision(&head).await)? {
        Ok(target) => target.value,
        Err(error) => {
            log(&error);
            return retry("target_unreadable");
        }
    };
    if !current.enabled {
        if let Err(error) = context.db.lock().await.fold_notification_target(&current) {
            tracing::warn!(target_id = %current.id, error = %error, "could not project a disabled notification target");
        }
        return Ok(Preparation::Disabled);
    }

    let intent = match definite(read_intent(context, alert_store, event).await)? {
        Ok(intent) => intent,
        Err(error) => {
            log(&error);
            return end("intent_corrupt");
        }
    };
    let body = match intent.body {
        IntentBody::Rendered { json } => json,
        IntentBody::Unrenderable { error_class } => {
            return Ok(Preparation::Refused(Refusal::End(error_class.into())));
        }
    };
    let pinned = if intent.target_revision_key == head.revision_key {
        current.clone()
    } else {
        let pinned = alert_store
            .read_pinned_target(
                event.target_id,
                intent.target_revision,
                &intent.target_revision_key,
            )
            .await;
        match definite(pinned)? {
            Ok(target) => target.value,
            Err(error) => {
                log(&error);
                return end("target_revision_corrupt");
            }
        }
    };
    if let Err(error) = pinned.validate() {
        tracing::error!(event_id = %event.event_id, target_id = %pinned.id, error = %error, "pinned notification target revision is invalid");
        return end("target_revision_corrupt");
    }
    let secret = read_secret(
        context.store.as_ref(),
        &context.deployment_id,
        &context.keyring,
        &current,
    )
    .await;
    match secret {
        Ok(secret) => Ok(Preparation::Ready(Box::new(Attempt {
            target: pinned,
            body,
            secret,
        }))),
        Err(SecretError::Store(error)) if error.is_transient() => Err(error),
        Err(error) => {
            tracing::error!(target_id = %current.id, error = %error, "notification target signing secret is unusable");
            retry("secret")
        }
    }
}

/// Separate "ask again later" from a definite answer about a durable record.
fn definite<T>(
    result: Result<T, AlertStoreError>,
) -> Result<Result<T, AlertStoreError>, AlertStoreError> {
    match result {
        Err(error) if error.is_transient() => Err(error),
        result => Ok(result),
    }
}

async fn read_intent(
    context: &DeliveryContext,
    alert_store: &AlertStore<'_>,
    event: &OutboxEvent,
) -> Result<NotificationIntent, AlertStoreError> {
    let transition = alert_store
        .read_referenced_transition(event.monitor_id, &context.deployment_id, &event.transition)
        .await?;
    transition
        .notification_intents
        .into_iter()
        .find(|intent| intent.event_id == event.event_id && intent.target_id == event.target_id)
        .ok_or_else(|| AlertStoreError::Corrupt {
            path: event.transition.key(event.monitor_id),
            message: "transition does not contain the projected intent",
        })
}

/// What one attempt concluded.
struct Conclusion {
    outcome: DeliveryOutcome,
    http_status: Option<u16>,
    error_class: Option<String>,
    retry_after: Option<Duration>,
}

impl Conclusion {
    fn failed(class: &str) -> Self {
        Self {
            outcome: DeliveryOutcome::RetryableFailure,
            http_status: None,
            error_class: Some(class.to_owned()),
            retry_after: None,
        }
    }
}

impl Attempt {
    async fn send(
        &self,
        context: &DeliveryContext,
        event: &OutboxEvent,
        now_unix_nano: u64,
    ) -> Conclusion {
        let event_id = event.event_id.to_string();
        let timestamp = now_unix_nano / 1_000_000_000;
        let signature = sign(&self.secret, timestamp, &event_id, self.body.as_bytes());
        let response = context
            .transport
            .send(WebhookRequest {
                target: &self.target,
                event_id: &event_id,
                timestamp,
                body: self.body.as_bytes(),
                signature: &signature,
            })
            .await;
        match response {
            Ok(response) => {
                let outcome = DeliveryOutcome::from_http_status(response.status);
                Conclusion {
                    outcome,
                    http_status: Some(response.status),
                    error_class: (outcome != DeliveryOutcome::Accepted)
                        .then(|| "http_status".to_owned()),
                    retry_after: response.retry_after,
                }
            }
            Err(class) => Conclusion::failed(class),
        }
    }
}

/// Persist `result`, trying for a while. A result that cannot be written is
/// still folded locally, so this process will not send again; another one, or
/// a rebuilt projection, might.
async fn record_result(alert_store: &AlertStore<'_>, result: &DeliveryResult) {
    let mut delays = RESULT_RETRIES.iter();
    loop {
        let error = match alert_store.record_delivery_result(result).await {
            Ok(()) => return,
            Err(error) => error,
        };
        match delays.next() {
            Some(delay) if error.is_transient() => tokio::time::sleep(*delay).await,
            _ => {
                tracing::error!(event_id = %result.event_id, outcome = result.outcome.as_str(), error = %error, "could not record a notification delivery result; the notification may be sent again");
                return;
            }
        }
    }
}
