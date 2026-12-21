//! Notification intents, delivery results, and the pure delivery policy.
//!
//! An intent is committed inside the alert transition that caused it, so a
//! status change and its notifications have one commit point. Every outcome of
//! trying to deliver it is a separate immutable [`DeliveryResult`]; the
//! delivery state is only ever a fold ([`DeliveryState::fold`]) of those
//! results. There is no mutable durable "pending" object.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    canonical_json, AlertStatus, BuiltInTargetFormat, Monitor, MonitorId, NotificationTarget,
    NotificationTargetId, TargetFormat, TemplateError, TemplateValues, TransitionRecord,
    TransitionRef, MAX_RENDERED_BYTES,
};

pub const INTENT_SCHEMA_VERSION: u32 = 1;
pub const DELIVERY_RESULT_SCHEMA_VERSION: u32 = 1;

/// Notification targets one monitor may select.
///
/// Every intent of a transition is embedded in one control object. A rendered
/// body is JSON text, which at most doubles when embedded as a JSON string
/// (only `"` and `\` need escaping), so this bound guarantees that a
/// transition always fits [`crate::MAX_CONTROL_OBJECT_BYTES`]: a notification
/// can never make an alert state change uncommittable.
pub const MAX_MONITOR_NOTIFICATION_TARGETS: usize = 7;
/// Room for a transition's own fields and its intents' fixed-size metadata.
const TRANSITION_OVERHEAD_BYTES: usize = 128 * 1024;
const _: () = assert!(
    MAX_MONITOR_NOTIFICATION_TARGETS * 2 * MAX_RENDERED_BYTES + TRANSITION_OVERHEAD_BYTES
        <= crate::MAX_CONTROL_OBJECT_BYTES as usize
);

const MINUTE: u64 = 60 * 1_000_000_000;
/// Delivery eligibility ends absolutely this long after intent creation.
pub const DELIVERY_HORIZON_NANOS: u64 = 6 * 60 * MINUTE;
/// Nominal attempt offsets from intent creation. Their count is the maximum
/// number of attempts.
pub const NOMINAL_ATTEMPT_OFFSETS_NANOS: [u64; 8] = [
    0,
    MINUTE,
    5 * MINUTE,
    15 * MINUTE,
    30 * MINUTE,
    60 * MINUTE,
    120 * MINUTE,
    240 * MINUTE,
];
pub const MAX_DELIVERY_ATTEMPTS: usize = NOMINAL_ATTEMPT_OFFSETS_NANOS.len();
/// Minimum spacing after a finished attempt. Without it, an event whose first
/// attempts ran late would find several nominal offsets already in the past
/// and burn them back to back.
const MIN_RETRY_GAP_NANOS: u64 = MINUTE;
const MAX_RETRY_JITTER_NANOS: u64 = MINUTE;

/// Alert group of ungrouped monitors; part of every notification identity so
/// grouped rules can be added without changing the scheme.
const DEFAULT_GROUP: &str = "default";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NotificationKind {
    /// The alert became active: it was not already firing, recovering, or
    /// interrupted from either by an outage.
    Firing,
    /// An active alert returned to Inactive.
    Resolved,
}

impl NotificationKind {
    /// Stable snake_case name, identical to the serialized form.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Firing => "firing",
            Self::Resolved => "resolved",
        }
    }
}

/// One notification to one target, committed inside its [`TransitionRecord`].
///
/// It pins the exact non-secret target revision and the rendered body, so a
/// later monitor or target edit cannot rewrite what is delivered. The signing
/// secret is deliberately not named: delivery uses the target's current one.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotificationIntent {
    pub schema_version: u32,
    /// Identity of this notification, and its `Idempotency-Key`.
    pub event_id: Uuid,
    /// Identity of the alert instance at this target, shared by the Firing and
    /// Resolved notifications of every incident.
    pub notification_id: Uuid,
    pub kind: NotificationKind,
    pub monitor_name: String,
    pub target_id: NotificationTargetId,
    pub target_revision: u64,
    pub target_revision_key: String,
    pub created_at_unix_nano: u64,
    pub body: IntentBody,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IntentBody {
    /// The exact JSON body to transmit and sign.
    Rendered { json: String },
    /// No body could be produced. The intent is still committed, so the
    /// notification ends as a visible failure instead of vanishing.
    Unrenderable { error_class: String },
}

/// Everything about a transition that its intents render from.
#[derive(Clone, Copy, Debug)]
pub struct IntentContext<'a> {
    pub deployment_id: &'a str,
    pub monitor: &'a Monitor,
    pub transition_sequence: u64,
    pub kind: NotificationKind,
    pub status: AlertStatus,
    pub value: Option<f64>,
    pub scry_url: &'a str,
    pub created_at_unix_nano: u64,
}

impl IntentContext<'_> {
    /// The intent for `target`, whose revision object is `revision_key`.
    pub fn intent(&self, target: &NotificationTarget, revision_key: &str) -> NotificationIntent {
        let event_id = event_id(
            self.deployment_id,
            self.monitor.id,
            self.monitor.revision,
            self.transition_sequence,
            self.kind,
            target.id,
        );
        let notification_id = notification_id(self.deployment_id, self.monitor.id, target.id);
        let value = self
            .value
            .map(|value| value.to_string())
            .unwrap_or_default();
        let rendered = target.format.render(TemplateValues {
            event_id: &event_id.to_string(),
            notification_id: &notification_id.to_string(),
            transition: self.kind.as_str(),
            monitor_name: &self.monitor.name,
            status: self.status.as_str(),
            value: &value,
            scry_url: self.scry_url,
        });
        let body = match rendered.map(String::from_utf8) {
            Ok(Ok(json)) => IntentBody::Rendered { json },
            Ok(Err(_)) | Err(TemplateError::Json(_)) => unrenderable("template"),
            Err(TemplateError::OutputTooLarge) => unrenderable("body_too_large"),
            Err(_) => unrenderable("template"),
        };
        self.build(
            event_id,
            notification_id,
            target.id,
            target.revision,
            revision_key,
            body,
        )
    }

    /// The intent for a target whose pinned revision object cannot be read as
    /// a valid target.
    pub fn unreadable_target_intent(
        &self,
        target_id: NotificationTargetId,
        revision: u64,
        revision_key: &str,
    ) -> NotificationIntent {
        self.build(
            event_id(
                self.deployment_id,
                self.monitor.id,
                self.monitor.revision,
                self.transition_sequence,
                self.kind,
                target_id,
            ),
            notification_id(self.deployment_id, self.monitor.id, target_id),
            target_id,
            revision,
            revision_key,
            unrenderable("target_revision_corrupt"),
        )
    }

    fn build(
        &self,
        event_id: Uuid,
        notification_id: Uuid,
        target_id: NotificationTargetId,
        target_revision: u64,
        revision_key: &str,
        body: IntentBody,
    ) -> NotificationIntent {
        NotificationIntent {
            schema_version: INTENT_SCHEMA_VERSION,
            event_id,
            notification_id,
            kind: self.kind,
            monitor_name: self.monitor.name.clone(),
            target_id,
            target_revision,
            target_revision_key: revision_key.to_owned(),
            created_at_unix_nano: self.created_at_unix_nano,
            body,
        }
    }
}

fn unrenderable(error_class: &str) -> IntentBody {
    IntentBody::Unrenderable {
        error_class: error_class.to_owned(),
    }
}

/// Deterministic identity of one notification.
pub fn event_id(
    deployment_id: &str,
    monitor_id: MonitorId,
    monitor_revision: u64,
    transition_sequence: u64,
    kind: NotificationKind,
    target_id: NotificationTargetId,
) -> Uuid {
    derived_uuid(&format!(
        "scry/notification-event/v1\n{deployment_id}\n{monitor_id}\n{monitor_revision}\n\
         {DEFAULT_GROUP}\n{transition_sequence}\n{}\n{target_id}",
        kind.as_str()
    ))
}

/// Deterministic identity of one alert instance at one target.
pub fn notification_id(
    deployment_id: &str,
    monitor_id: MonitorId,
    target_id: NotificationTargetId,
) -> Uuid {
    derived_uuid(&format!(
        "scry/notification/v1\n{deployment_id}\n{monitor_id}\n{DEFAULT_GROUP}\n{target_id}"
    ))
}

fn derived_uuid(name: &str) -> Uuid {
    let digest: [u8; 32] = Sha256::digest(name.as_bytes()).into();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

impl TargetFormat {
    /// Render the JSON request body, bounded by [`MAX_RENDERED_BYTES`].
    pub fn render(&self, values: TemplateValues<'_>) -> Result<Vec<u8>, TemplateError> {
        let body = match self {
            Self::CustomJson { template } => return template.render(values),
            Self::BuiltIn { format } => format.payload(values),
        };
        let body = canonical_json(&body).map_err(|error| TemplateError::Json(error.to_string()))?;
        if body.len() > MAX_RENDERED_BYTES {
            return Err(TemplateError::OutputTooLarge);
        }
        Ok(body)
    }
}

impl BuiltInTargetFormat {
    fn payload(&self, values: TemplateValues<'_>) -> serde_json::Value {
        let resolved = values.transition == NotificationKind::Resolved.as_str();
        match self {
            Self::GenericJson => serde_json::json!({
                "schema_version": 1,
                "event_id": values.event_id,
                "notification_id": values.notification_id,
                "transition": values.transition,
                "monitor_name": values.monitor_name,
                "status": values.status,
                "value": (!values.value.is_empty()).then_some(values.value),
                "scry_url": values.scry_url,
            }),
            Self::Slack => {
                let name = slack_escape(values.monitor_name);
                let mut text = format!("*{name}* — {}", values.status);
                if !values.value.is_empty() {
                    text.push_str("\nValue: ");
                    text.push_str(&slack_escape(values.value));
                }
                if !values.scry_url.is_empty() {
                    text.push_str("\n<");
                    text.push_str(&slack_escape(values.scry_url));
                    text.push_str("|Open in Scry>");
                }
                serde_json::json!({
                    "text": format!("Scry {}: {name}", values.transition),
                    "blocks": [{
                        "type": "section",
                        "text": { "type": "mrkdwn", "text": text },
                    }],
                    "event_id": values.event_id,
                })
            }
            Self::CrossNotifier => {
                let mut message = if resolved {
                    "Alert resolved".to_owned()
                } else {
                    format!("Alert status: {}", values.status)
                };
                if !values.value.is_empty() {
                    message.push_str("\nValue: ");
                    message.push_str(values.value);
                }
                if !values.scry_url.is_empty() {
                    message.push('\n');
                    message.push_str(values.scry_url);
                }
                serde_json::json!({
                    "id": values.notification_id,
                    "source": "scry",
                    "title": values.monitor_name,
                    "message": message,
                    "status": if resolved { "success" } else { "error" },
                    "lifecycle": if resolved { "resolved" } else { "ongoing" },
                    "duration": if resolved { 0 } else { 5 },
                    "storeOnExpire": true,
                })
            }
        }
    }
}

/// Slack's three control characters. Unescaped, a monitor named `<!channel>`
/// would mention everyone.
fn slack_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// What one delivery attempt (or the decision to give up) concluded.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryOutcome {
    /// The receiver reported a 2xx status.
    Accepted,
    RetryableFailure,
    PermanentFailure,
    /// Delivery ended without an attempt: the horizon expired, the target was
    /// deleted, or the intent has no deliverable body.
    Abandoned,
}

impl DeliveryOutcome {
    pub fn from_http_status(status: u16) -> Self {
        match status {
            200..=299 => Self::Accepted,
            408 | 425 | 429 | 500..=599 => Self::RetryableFailure,
            _ => Self::PermanentFailure,
        }
    }

    /// Stable snake_case name, identical to the serialized form.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::RetryableFailure => "retryable_failure",
            Self::PermanentFailure => "permanent_failure",
            Self::Abandoned => "abandoned",
        }
    }
}

/// Immutable record of one attempt, or of abandoning delivery.
///
/// It carries only classifications: never a URL, header, secret, request body,
/// or response body.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveryResult {
    pub schema_version: u32,
    pub event_id: Uuid,
    /// UUIDv7, so an event's results list in the order they were started.
    pub attempt_id: Uuid,
    /// The alertd process that made the attempt.
    pub worker_id: Uuid,
    pub started_at_unix_nano: u64,
    pub finished_at_unix_nano: u64,
    pub outcome: DeliveryOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_class: Option<String>,
    /// When a retryable failure may be tried again. It is decided once, by the
    /// worker that saw the failure, so every instance follows the same
    /// schedule. `None` means no attempt remains.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_attempt_at_unix_nano: Option<u64>,
}

impl DeliveryResult {
    pub fn key(&self) -> String {
        format!(
            "{}{}.json",
            delivery_results_prefix(self.event_id),
            self.attempt_id
        )
    }
}

pub fn delivery_results_prefix(event_id: Uuid) -> String {
    format!("_scry/alerts/v1/outbox-results/{event_id}/")
}

/// First instant at which an event may no longer be attempted.
pub fn delivery_expires_at(created_at_unix_nano: u64) -> u64 {
    created_at_unix_nano.saturating_add(DELIVERY_HORIZON_NANOS)
}

/// When to retry after `attempts_made` attempts, the last of which finished at
/// `finished_at`; `None` when no attempt remains.
///
/// The nominal offset may be moved later by the minimum gap, by up to
/// a minute of jitter (`jitter` in `[0, 1)`), or by a `Retry-After` that still
/// falls inside the horizon. Nothing adds an attempt or extends the horizon.
pub fn next_attempt_at(
    created_at: u64,
    finished_at: u64,
    attempts_made: usize,
    retry_after_nanos: Option<u64>,
    jitter: f64,
) -> Option<u64> {
    let offset = *NOMINAL_ATTEMPT_OFFSETS_NANOS.get(attempts_made)?;
    let previous = NOMINAL_ATTEMPT_OFFSETS_NANOS[attempts_made.saturating_sub(1)];
    let max_jitter = ((offset - previous) / 10).min(MAX_RETRY_JITTER_NANOS);
    let expires_at = delivery_expires_at(created_at);
    let mut next = created_at
        .saturating_add(offset)
        .max(finished_at.saturating_add(MIN_RETRY_GAP_NANOS))
        .saturating_add((max_jitter as f64 * jitter.clamp(0.0, 1.0)) as u64);
    let asked = retry_after_nanos.map(|after| finished_at.saturating_add(after));
    if let Some(asked) = asked.filter(|asked| *asked < expires_at) {
        next = next.max(asked);
    }
    (next < expires_at).then_some(next)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryStatus {
    /// Not attempted yet.
    Pending,
    Retrying,
    Succeeded,
    DeliveryFailed,
}

impl DeliveryStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::DeliveryFailed)
    }
}

/// Current delivery state of one event: a pure fold of its results.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeliveryState {
    pub status: DeliveryStatus,
    pub attempt_count: usize,
    /// Set while not terminal.
    pub next_attempt_at_unix_nano: Option<u64>,
    /// When the latest (or deciding) result finished.
    pub last_result_at_unix_nano: Option<u64>,
    pub last_http_status: Option<u16>,
    pub last_error_class: Option<String>,
}

impl DeliveryState {
    /// Fold results in any order. Success is absorbing, then any terminal
    /// failure; otherwise the latest retryable failure decides the schedule.
    pub fn fold(created_at_unix_nano: u64, results: &[DeliveryResult]) -> Self {
        let attempt_count = results
            .iter()
            .filter(|result| result.outcome != DeliveryOutcome::Abandoned)
            .count();
        let latest = |wanted: fn(DeliveryOutcome) -> bool| {
            results
                .iter()
                .filter(|result| wanted(result.outcome))
                .max_by_key(|result| (result.finished_at_unix_nano, result.attempt_id))
        };
        let state = |status, next, result: Option<&DeliveryResult>| Self {
            status,
            attempt_count,
            next_attempt_at_unix_nano: next,
            last_result_at_unix_nano: result.map(|result| result.finished_at_unix_nano),
            last_http_status: result.and_then(|result| result.http_status),
            last_error_class: result.and_then(|result| result.error_class.clone()),
        };
        if let Some(accepted) = latest(|outcome| outcome == DeliveryOutcome::Accepted) {
            return state(DeliveryStatus::Succeeded, None, Some(accepted));
        }
        if let Some(ended) = latest(|outcome| {
            matches!(
                outcome,
                DeliveryOutcome::PermanentFailure | DeliveryOutcome::Abandoned
            )
        }) {
            return state(DeliveryStatus::DeliveryFailed, None, Some(ended));
        }
        let Some(failure) = latest(|_| true) else {
            return state(DeliveryStatus::Pending, Some(created_at_unix_nano), None);
        };
        match failure.next_attempt_at_unix_nano {
            Some(next) if attempt_count < MAX_DELIVERY_ATTEMPTS => {
                state(DeliveryStatus::Retrying, Some(next), Some(failure))
            }
            _ => state(DeliveryStatus::DeliveryFailed, None, Some(failure)),
        }
    }
}

/// The part of a committed intent the local outbox keeps: identity, routing,
/// ordering, and where to read the full intent. Bodies stay in object storage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OutboxEvent {
    pub event_id: Uuid,
    pub notification_id: Uuid,
    pub monitor_id: MonitorId,
    pub monitor_name: String,
    pub target_id: NotificationTargetId,
    pub transition_sequence: u64,
    pub kind: NotificationKind,
    pub created_at_unix_nano: u64,
    pub transition: TransitionRef,
}

impl OutboxEvent {
    /// The events of a committed `record`, whose reference is `transition`.
    pub fn from_transition(record: &TransitionRecord, transition: &TransitionRef) -> Vec<Self> {
        record
            .notification_intents
            .iter()
            .map(|intent| Self {
                event_id: intent.event_id,
                notification_id: intent.notification_id,
                monitor_id: record.monitor_id,
                monitor_name: intent.monitor_name.clone(),
                target_id: intent.target_id,
                transition_sequence: transition.sequence,
                kind: intent.kind,
                created_at_unix_nano: intent.created_at_unix_nano,
                transition: transition.clone(),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn result(outcome: DeliveryOutcome, at: u64, next: Option<u64>) -> DeliveryResult {
        DeliveryResult {
            schema_version: DELIVERY_RESULT_SCHEMA_VERSION,
            event_id: Uuid::nil(),
            attempt_id: Uuid::from_u128(u128::from(at)),
            worker_id: Uuid::nil(),
            started_at_unix_nano: at,
            finished_at_unix_nano: at,
            outcome,
            http_status: None,
            error_class: Some(format!("class-{at}")),
            next_attempt_at_unix_nano: next,
        }
    }

    #[test]
    fn event_identity_covers_each_component_and_notification_identity_spans_incidents() {
        let monitor = MonitorId::new();
        let target = NotificationTargetId::new();
        let base = event_id("d", monitor, 1, 1, NotificationKind::Firing, target);
        assert_eq!(
            base,
            event_id("d", monitor, 1, 1, NotificationKind::Firing, target)
        );
        for other in [
            event_id("e", monitor, 1, 1, NotificationKind::Firing, target),
            event_id(
                "d",
                MonitorId::new(),
                1,
                1,
                NotificationKind::Firing,
                target,
            ),
            event_id("d", monitor, 2, 1, NotificationKind::Firing, target),
            event_id("d", monitor, 1, 2, NotificationKind::Firing, target),
            event_id("d", monitor, 1, 1, NotificationKind::Resolved, target),
            event_id(
                "d",
                monitor,
                1,
                1,
                NotificationKind::Firing,
                NotificationTargetId::new(),
            ),
        ] {
            assert_ne!(base, other);
        }
        assert_eq!(
            notification_id("d", monitor, target),
            notification_id("d", monitor, target)
        );
        assert_ne!(notification_id("d", monitor, target), base);
    }

    #[test]
    fn schedule_follows_nominal_offsets_and_never_adds_a_ninth_attempt() {
        let created = 1_000 * MINUTE;
        for made in 1..MAX_DELIVERY_ATTEMPTS {
            // Finishing exactly at the previous nominal offset.
            let finished = created + NOMINAL_ATTEMPT_OFFSETS_NANOS[made - 1];
            let nominal = created + NOMINAL_ATTEMPT_OFFSETS_NANOS[made];
            assert_eq!(
                next_attempt_at(created, finished, made, None, 0.0),
                Some(nominal)
            );
            let jittered = next_attempt_at(created, finished, made, None, 1.0).unwrap();
            assert!(jittered > nominal && jittered - nominal <= MAX_RETRY_JITTER_NANOS);
        }
        assert_eq!(
            next_attempt_at(created, created, MAX_DELIVERY_ATTEMPTS, None, 0.0),
            None
        );
    }

    #[test]
    fn late_attempts_keep_a_minimum_gap_and_the_horizon_is_absolute() {
        let created = 1_000 * MINUTE;
        // The first attempt only ran 20 minutes late: offsets 1, 5 and 15 are past.
        let finished = created + 20 * MINUTE;
        assert_eq!(
            next_attempt_at(created, finished, 1, None, 0.0),
            Some(finished + MIN_RETRY_GAP_NANOS)
        );
        let expires = delivery_expires_at(created);
        assert_eq!(
            next_attempt_at(created, expires - MIN_RETRY_GAP_NANOS, 2, None, 0.0),
            None
        );
    }

    #[test]
    fn retry_after_moves_an_attempt_only_later_and_only_inside_the_horizon() {
        let created = 1_000 * MINUTE;
        let plain = next_attempt_at(created, created, 1, None, 0.0);
        assert_eq!(plain, Some(created + MINUTE));
        assert_eq!(
            next_attempt_at(created, created, 1, Some(10 * MINUTE), 0.0),
            Some(created + 10 * MINUTE)
        );
        assert_eq!(
            next_attempt_at(created, created, 1, Some(1), 0.0),
            plain,
            "a short Retry-After does not hasten the schedule"
        );
        for beyond in [DELIVERY_HORIZON_NANOS, u64::MAX] {
            assert_eq!(
                next_attempt_at(created, created, 1, Some(beyond), 0.0),
                plain
            );
        }
    }

    #[test]
    fn fold_is_order_independent_and_success_is_absorbing() {
        let retry = result(DeliveryOutcome::RetryableFailure, 1, Some(50));
        let later = result(DeliveryOutcome::RetryableFailure, 2, Some(90));
        let accepted = result(DeliveryOutcome::Accepted, 3, None);
        let abandoned = result(DeliveryOutcome::Abandoned, 4, None);

        let pending = DeliveryState::fold(7, &[]);
        assert_eq!(pending.status, DeliveryStatus::Pending);
        assert_eq!(pending.next_attempt_at_unix_nano, Some(7));

        for order in [
            [retry.clone(), later.clone()],
            [later.clone(), retry.clone()],
        ] {
            let state = DeliveryState::fold(7, &order);
            assert_eq!(state.status, DeliveryStatus::Retrying);
            assert_eq!(state.next_attempt_at_unix_nano, Some(90));
            assert_eq!(state.attempt_count, 2);
            assert_eq!(state.last_error_class.as_deref(), Some("class-2"));
        }
        let failed = DeliveryState::fold(7, &[abandoned.clone(), retry.clone()]);
        assert_eq!(failed.status, DeliveryStatus::DeliveryFailed);
        assert_eq!(failed.attempt_count, 1, "abandoning is not an attempt");
        // A late failure recorded after success cannot reopen it.
        let state = DeliveryState::fold(7, &[abandoned, accepted, retry]);
        assert_eq!(state.status, DeliveryStatus::Succeeded);
        assert_eq!(state.next_attempt_at_unix_nano, None);
    }

    #[test]
    fn exhausted_attempts_are_a_delivery_failure() {
        let last = result(DeliveryOutcome::RetryableFailure, 1, None);
        assert_eq!(
            DeliveryState::fold(0, &[last]).status,
            DeliveryStatus::DeliveryFailed
        );
        let eight: Vec<_> = (1..=8)
            .map(|at| result(DeliveryOutcome::RetryableFailure, at, Some(100)))
            .collect();
        assert_eq!(
            DeliveryState::fold(0, &eight).status,
            DeliveryStatus::DeliveryFailed
        );
    }

    #[test]
    fn status_classification_matches_the_retry_contract() {
        for status in [200, 204, 299] {
            assert_eq!(
                DeliveryOutcome::from_http_status(status),
                DeliveryOutcome::Accepted
            );
        }
        for status in [408, 425, 429, 500, 503, 599] {
            assert_eq!(
                DeliveryOutcome::from_http_status(status),
                DeliveryOutcome::RetryableFailure
            );
        }
        for status in [301, 302, 400, 401, 404, 409, 410] {
            assert_eq!(
                DeliveryOutcome::from_http_status(status),
                DeliveryOutcome::PermanentFailure
            );
        }
    }

    fn values<'a>(transition: &'a str, status: &'a str) -> TemplateValues<'a> {
        TemplateValues {
            event_id: "delivery-1",
            notification_id: "monitor-1-group-default",
            transition,
            monitor_name: "API errors",
            status,
            value: "17",
            scry_url: "https://scry.example/alerts?monitor=1",
        }
    }

    fn render(format: BuiltInTargetFormat, values: TemplateValues<'_>) -> serde_json::Value {
        serde_json::from_slice(&TargetFormat::BuiltIn { format }.render(values).unwrap()).unwrap()
    }

    #[test]
    fn cross_notifier_format_matches_its_notification_contract() {
        assert_eq!(
            render(
                BuiltInTargetFormat::CrossNotifier,
                values("firing", "firing")
            ),
            serde_json::json!({
                "id": "monitor-1-group-default",
                "source": "scry",
                "title": "API errors",
                "message": "Alert status: firing\nValue: 17\nhttps://scry.example/alerts?monitor=1",
                "status": "error",
                "lifecycle": "ongoing",
                "duration": 5,
                "storeOnExpire": true,
            })
        );
        let resolved = render(
            BuiltInTargetFormat::CrossNotifier,
            TemplateValues {
                value: "",
                scry_url: "",
                ..values("resolved", "inactive")
            },
        );
        assert_eq!(resolved["id"], "monitor-1-group-default");
        assert_eq!(resolved["message"], "Alert resolved");
        assert_eq!(resolved["lifecycle"], "resolved");
        assert_eq!(resolved["status"], "success");
        assert_eq!(resolved["duration"], 0);
    }

    #[test]
    fn slack_format_escapes_operator_text() {
        let body = render(
            BuiltInTargetFormat::Slack,
            TemplateValues {
                monitor_name: "<!channel> a&b",
                ..values("firing", "firing")
            },
        );
        assert_eq!(body["text"], "Scry firing: &lt;!channel&gt; a&amp;b");
        assert_eq!(
            body["blocks"][0]["text"]["text"],
            "*&lt;!channel&gt; a&amp;b* — firing\nValue: 17\n\
             <https://scry.example/alerts?monitor=1|Open in Scry>"
        );
    }
}
