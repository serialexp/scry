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

use std::{borrow::Cow, sync::Arc, time::Duration};

use object_store::ObjectStore;
use scry_alert::{
    delivery_expires_at, next_attempt_at, AlertStore, AlertStoreError, AlertsDb, DeliveryOutcome,
    DeliveryResult, DeliveryState, IntentBody, NotificationIntent, NotificationTarget, OutboxEvent,
    SecretKeyring, DELIVERY_RESULT_SCHEMA_VERSION,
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
    let Some(state) = context
        .db
        .lock()
        .await
        .fold_delivery_results(event.event_id, &results)?
    else {
        return Ok(Delivery::Gone);
    };
    let now = (context.clock)();
    if state
        .next_attempt_at_unix_nano
        .is_none_or(|next_attempt| next_attempt > now)
    {
        return Ok(Delivery::Folded(state));
    }

    let expired = now >= delivery_expires_at(event.created_at_unix_nano);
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
                event.created_at_unix_nano,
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
