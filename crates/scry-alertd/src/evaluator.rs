//! One monitor slot, evaluated and committed under the monitor's lease.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use object_store::ObjectStore;
use scry_alert::{
    evaluate, validate_monitor, AlertState, AlertStore, AlertStoreError, AlertsDb,
    DurableObservation, IntentContext, Monitor, MonitorId, NotificationIntent, NotificationKind,
    NotificationTarget, NotificationTargetId, Observation, OpenIncident, RuleHead, StateHead,
    TransitionRecord, TransitionRef, Versioned, STATE_RECORD_SCHEMA_VERSION,
};
use scry_cluster::{LeaseGuard, LeaseProvider};
use scry_query::client::{
    QueryClientError, QueryDeadlines, QueryLimits, QueryScalar, QueryWireClient, ScalarOutcome,
};
use tokio::sync::Mutex;

use crate::{Clock, QueryTarget};

/// Executes a monitor's scalar query for one slot window.
///
/// Implementations classify every failure as [`Observation::Error`]; the
/// evaluator never sees transport errors. Injected so tests can drive the
/// evaluator without a queryd.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait ScalarExecutor: Send + Sync {
    async fn execute(
        &self,
        target: &QueryTarget,
        monitor: &Monitor,
        slot_id: u64,
        slot_end_unix_nano: u64,
    ) -> Observation;
}

/// Production executor: queryd's query wire with bounded deadlines and
/// result limits, through ordinary queryd admission.
pub struct QueryWireExecutor;

#[async_trait]
impl ScalarExecutor for QueryWireExecutor {
    async fn execute(
        &self,
        target: &QueryTarget,
        monitor: &Monitor,
        slot_id: u64,
        slot_end_unix_nano: u64,
    ) -> Observation {
        let request = scalar_request(
            monitor,
            slot_end_unix_nano,
            format!("alert:{}:{slot_id}", monitor.id),
        );
        let client = QueryWireClient::new(&target.address)
            .with_deadlines(QueryDeadlines {
                connect: Duration::from_secs(5),
                write: Duration::from_secs(5),
                total: Duration::from_secs(30),
            })
            .with_limits(scalar_limits());
        match client.scalar(request).await {
            Ok(ScalarOutcome::Value(QueryScalar::Number(value))) => Observation::Value(value),
            Ok(ScalarOutcome::Value(QueryScalar::Boolean(value))) => {
                Observation::Value(if value { 1.0 } else { 0.0 })
            }
            Ok(ScalarOutcome::NoData) => Observation::NoData,
            Err(error) => Observation::Error {
                class: query_error_class(&error).to_owned(),
            },
        }
    }
}

pub(crate) fn scalar_limits() -> QueryLimits {
    QueryLimits {
        max_frames: 64,
        max_bytes: 1024 * 1024,
        max_rows: 1,
    }
}

/// The query for the half-open event-time window `[end - lookback, end)`.
/// Query-wire bounds are inclusive, so the request ends at `end - 1`.
pub(crate) fn scalar_request(
    monitor: &Monitor,
    end_unix_nano: u64,
    request_id: String,
) -> scry_query::QueryRequest {
    let lookback = monitor.query.lookback_seconds.saturating_mul(1_000_000_000);
    scry_query::QueryRequest {
        signal: signal_byte(monitor.query.signal),
        query: scry_query::Query {
            matchers: monitor
                .query
                .matchers
                .iter()
                .map(|matcher| (matcher.name.clone(), matcher.value.clone()))
                .collect(),
            ts_min: Some(end_unix_nano.saturating_sub(lookback)),
            ts_max: Some(end_unix_nano.saturating_sub(1)),
            ..Default::default()
        },
        sql: Some(monitor.query.sql.clone()),
        limit: None,
        request_id: Some(request_id),
        live: false,
    }
}

fn signal_byte(signal: scry_alert::Signal) -> u8 {
    match signal {
        scry_alert::Signal::Metrics => 1,
        scry_alert::Signal::Logs => 2,
        scry_alert::Signal::Traces => 3,
        scry_alert::Signal::Profiles => 4,
    }
}

pub(crate) fn query_error_class(error: &QueryClientError) -> &'static str {
    match error {
        QueryClientError::Resource { .. } => "resource",
        QueryClientError::Timeout { .. } => "timeout",
        QueryClientError::Transport(_) => "transport",
        QueryClientError::Stream { .. } => "query",
        QueryClientError::Protocol(_) => "protocol",
        QueryClientError::Bounds { .. } => "bounds",
    }
}

pub struct EvaluationContext {
    pub store: Arc<dyn ObjectStore>,
    pub db: Arc<Mutex<AlertsDb>>,
    pub deployment_id: String,
    /// Allowlisted queryd targets. A monitor's target is resolved per slot
    /// from the durable revision being evaluated.
    pub query_targets: Arc<Vec<QueryTarget>>,
    pub executor: Arc<dyn ScalarExecutor>,
    pub lease_ttl: Duration,
    /// Browser base URL without a trailing slash, for links in notifications.
    pub public_url: Option<String>,
    pub clock: Clock,
}

impl EvaluationContext {
    /// Link opening `monitor` in the browser UI, whose routes live in the URL
    /// fragment. `target` selects the connection the monitor is served by.
    fn monitor_url(&self, monitor: &Monitor) -> String {
        let Some(base) = &self.public_url else {
            return String::new();
        };
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("monitor", &monitor.id.to_string())
            .append_pair("target", &monitor.query.target_id)
            .finish();
        format!("{base}/#/alerts?{query}")
    }
}

/// What happened to one requested slot.
#[derive(Clone, Debug, PartialEq)]
pub enum SlotOutcome {
    /// This call evaluated the slot and advanced the durable state head.
    Committed(AlertState),
    /// Durable state already covered the slot (a replay, or a peer got there
    /// first); it was folded into the local projection unchanged.
    AlreadyCovered(AlertState),
    /// The requested rule revision is no longer current (edited, deleted, or
    /// a newer revision already owns the state), or a concurrent writer won
    /// the state-head CAS. Nothing was committed; newer durable records were
    /// folded locally and a later tick evaluates the current revision.
    Superseded,
    /// Another holder owns the monitor's evaluation lease.
    Busy,
}

#[derive(Debug, thiserror::Error)]
pub enum EvaluationError {
    /// The lease backend could not be reached. No lease means no commit; the
    /// scheduler backs off rather than hammering the backend.
    #[error("alert evaluation lease backend unavailable: {0:#}")]
    LeaseUnavailable(anyhow::Error),
    #[error(transparent)]
    Failed(#[from] anyhow::Error),
}

impl From<AlertStoreError> for EvaluationError {
    fn from(error: AlertStoreError) -> Self {
        Self::Failed(error.into())
    }
}

impl From<scry_alert::AlertsDbError> for EvaluationError {
    fn from(error: scry_alert::AlertsDbError) -> Self {
        Self::Failed(error.into())
    }
}

/// Evaluate and durably commit one slot of `monitor` (the locally projected
/// revision the scheduler found due) while holding its evaluation lease.
pub async fn evaluate_monitor_slot<L: LeaseProvider>(
    provider: &L,
    context: &EvaluationContext,
    monitor: &Monitor,
    slot_id: u64,
    slot_end_unix_nano: u64,
) -> Result<SlotOutcome, EvaluationError> {
    let key = format!("lease/alert/eval/{}", monitor.id);
    let guard = match provider.try_acquire(&key, context.lease_ttl).await {
        Ok(Some(guard)) => guard,
        Ok(None) => return Ok(SlotOutcome::Busy),
        Err(error) => return Err(EvaluationError::LeaseUnavailable(error)),
    };
    let fence = guard.fence();
    let outcome = evaluate_under_guard(
        fence.as_ref(),
        context,
        monitor,
        slot_id,
        slot_end_unix_nano,
    )
    .await;
    guard.release().await;
    outcome
}

/// Design steps 2–7: re-read durable rule and state *before* querying, so a
/// stale, deleted, or already-covered slot never costs a query; then query,
/// compute, recheck revision and fence, and commit metadata-last.
///
/// Notification intents are part of the transition they announce, so they are
/// durable exactly when the status change is, before anything is sent.
async fn evaluate_under_guard(
    fence: &dyn scry_block::Fence,
    context: &EvaluationContext,
    monitor: &Monitor,
    slot_id: u64,
    slot_end_unix_nano: u64,
) -> Result<SlotOutcome, EvaluationError> {
    let alert_store = AlertStore::new(context.store.as_ref());
    fence
        .check()
        .map_err(|error| error.context("alert evaluation lease lost before rule read"))?;

    if !rule_is_current(&alert_store, context, monitor).await? {
        return Ok(SlotOutcome::Superseded);
    }
    let prior_head = alert_store
        .read_state_head(monitor.id, &context.deployment_id)
        .await?;
    if let Some(head) = &prior_head {
        let state = &head.value.state;
        if state.monitor_revision > monitor.revision {
            fold_head(context, &head.value).await?;
            return Ok(SlotOutcome::Superseded);
        }
        if state.covers(monitor.revision, slot_id) {
            fold_head(context, &head.value).await?;
            return Ok(SlotOutcome::AlreadyCovered(state.clone()));
        }
    }

    let observation = if monitor.enabled {
        let Some(target) = context
            .query_targets
            .iter()
            .find(|target| target.id == monitor.query.target_id)
        else {
            return Err(anyhow::anyhow!(
                "monitor {} references unknown query target `{}`",
                monitor.id,
                monitor.query.target_id
            )
            .into());
        };
        context
            .executor
            .execute(target, monitor, slot_id, slot_end_unix_nano)
            .await
    } else {
        // Disabled monitors are never queried; `evaluate` maps them to Disabled.
        Observation::NoData
    };

    let prior = prior_head.as_ref().map(|head| &head.value);
    let (next, change) = evaluate(
        monitor,
        prior.map(|head| &head.state),
        observation.clone(),
        slot_id,
        slot_end_unix_nano,
    );
    // Reads come before the fence check, which then directly precedes the
    // commit. A target that cannot be read right now fails the evaluation: the
    // slot is retried, where committing would silently drop a notification.
    let opened = prior.and_then(|head| head.open_incident.as_ref());
    let recipients = match change.notification {
        Some(NotificationKind::Firing) => monitor.notification_target_ids.as_slice(),
        Some(NotificationKind::Resolved) => {
            opened.map_or(&[][..], |incident| &incident.notification_target_ids)
        }
        None => &[],
    };
    let recipients = futures::future::try_join_all(
        recipients
            .iter()
            .map(|id| read_recipient(&alert_store, monitor.id, *id)),
    )
    .await?;

    fence
        .check()
        .map_err(|error| error.context("alert evaluation lease lost before commit"))?;
    if !rule_is_current(&alert_store, context, monitor).await? {
        return Ok(SlotOutcome::Superseded);
    }

    let transition = change.transitioned.then(|| {
        let created_at_unix_nano = (context.clock)();
        let scry_url = context.monitor_url(monitor);
        let notification_intents = change.notification.map_or_else(Vec::new, |kind| {
            let intents = IntentContext {
                deployment_id: &context.deployment_id,
                monitor,
                transition_sequence: next.transition_sequence,
                kind,
                status: next.status,
                value: match &observation {
                    Observation::Value(value) => Some(*value),
                    Observation::NoData | Observation::Error { .. } => None,
                },
                scry_url: &scry_url,
                created_at_unix_nano,
                opened_by: opened
                    .filter(|_| kind == NotificationKind::Resolved)
                    .map(|incident| &incident.transition),
            };
            recipients
                .iter()
                .flatten()
                .map(|recipient| recipient.intent(&intents))
                .collect()
        });
        TransitionRecord {
            schema_version: STATE_RECORD_SCHEMA_VERSION,
            deployment_id: context.deployment_id.clone(),
            monitor_id: monitor.id,
            monitor_revision: monitor.revision,
            slot_id,
            evaluated_at_unix_nano: slot_end_unix_nano,
            observation: DurableObservation::from(observation),
            previous_status: change.previous,
            resumed: change.resumed,
            state: next.clone(),
            previous_transition_key: prior.map(|head| head.latest_transition.key(monitor.id)),
            notification_intents,
            created_at_unix_nano,
        }
    });
    let expected = prior_head.as_ref().map(|head| head.version.clone());
    let commit = match transition {
        Some(record) => Commit::transition(context, prior, record)?,
        None => {
            let prior =
                prior.ok_or_else(|| anyhow::anyhow!("a first state must be a transition"))?;
            Commit::unchanged(context, prior, next)
        }
    };
    let result = commit.write(&alert_store, expected.clone()).await;
    let (commit, result) = match (result, &commit.transition) {
        // An earlier attempt at this slot wrote its transition but not the
        // head. It is as valid as this one and immutable, so finish it.
        (Err(AlertStoreError::Collision { .. }), Some(record)) => {
            let staged =
                adopt_staged_transition(&alert_store, record, &commit.head.latest_transition)
                    .await?;
            let commit = Commit::transition(context, prior, staged)?;
            let result = commit.write(&alert_store, expected).await;
            (commit, result)
        }
        (result, _) => (commit, result),
    };
    match result {
        Ok(()) => {}
        Err(AlertStoreError::Conflict { .. }) => {
            // A concurrent writer advanced the head (only possible after a
            // lease handover). Fold whatever won; this result is discarded.
            if let Some(winner) = alert_store
                .read_state_head(monitor.id, &context.deployment_id)
                .await?
            {
                fold_head(context, &winner.value).await?;
            }
            return Ok(SlotOutcome::Superseded);
        }
        Err(error) => return Err(error.into()),
    }
    let mut db = context.db.lock().await;
    db.fold_state(monitor.id, &commit.head.state)?;
    if let Some(record) = &commit.transition {
        db.fold_transition(record, &commit.head)?;
    }
    drop(db);
    Ok(SlotOutcome::Committed(commit.head.state))
}

/// One state-head advance and the transition it publishes, if any.
struct Commit {
    head: StateHead,
    transition: Option<TransitionRecord>,
}

impl Commit {
    fn unchanged(context: &EvaluationContext, prior: &StateHead, state: AlertState) -> Self {
        Self {
            head: StateHead {
                updated_at_unix_nano: state.last_evaluated_at_unix_nano,
                state,
                deployment_id: context.deployment_id.clone(),
                ..prior.clone()
            },
            transition: None,
        }
    }

    fn transition(
        context: &EvaluationContext,
        prior: Option<&StateHead>,
        record: TransitionRecord,
    ) -> Result<Self, EvaluationError> {
        let reference = record.reference().map_err(AlertStoreError::from)?;
        let firing: Vec<_> = record
            .notification_intents
            .iter()
            .filter(|intent| intent.kind == NotificationKind::Firing)
            .map(|intent| intent.target_id)
            .collect();
        let open_incident = if !record.state.is_active() {
            None
        } else if firing.is_empty() {
            // Still the same incident, or one that nobody is told about.
            prior.and_then(|head| head.open_incident.clone())
        } else {
            Some(OpenIncident {
                transition: reference.clone(),
                notification_target_ids: firing,
            })
        };
        Ok(Self {
            head: StateHead {
                schema_version: STATE_RECORD_SCHEMA_VERSION,
                deployment_id: context.deployment_id.clone(),
                monitor_id: record.monitor_id,
                state: record.state.clone(),
                latest_transition: reference,
                open_incident,
                updated_at_unix_nano: record.evaluated_at_unix_nano,
            },
            transition: Some(record),
        })
    }

    async fn write(
        &self,
        alert_store: &AlertStore<'_>,
        expected: Option<object_store::UpdateVersion>,
    ) -> Result<(), AlertStoreError> {
        alert_store
            .commit_state(&self.head, self.transition.as_ref(), expected)
            .await
    }
}

/// The transition already stored at `ours`' key, if it continues the same
/// prior state. The two can only differ in what they observed and when.
async fn adopt_staged_transition(
    alert_store: &AlertStore<'_>,
    ours: &TransitionRecord,
    reference: &TransitionRef,
) -> Result<TransitionRecord, EvaluationError> {
    let key = reference.key(ours.monitor_id);
    let (staged, _) = alert_store
        .read_transition(ours.monitor_id, &ours.deployment_id, &key)
        .await?;
    if staged.previous_transition_key != ours.previous_transition_key
        || staged.previous_status != ours.previous_status
    {
        return Err(anyhow::anyhow!("transition `{key}` does not follow the current state").into());
    }
    tracing::info!(monitor_id = %ours.monitor_id, slot = ours.slot_id, "finishing an interrupted alert transition");
    Ok(staged)
}

/// A target to notify, as its durable head currently defines it.
enum Recipient {
    Target(Box<NotificationTarget>, String),
    /// The head is valid but the revision it names is not.
    Unreadable {
        id: NotificationTargetId,
        revision: u64,
        revision_key: String,
    },
}

impl Recipient {
    fn intent(&self, context: &IntentContext<'_>) -> NotificationIntent {
        match self {
            Self::Target(target, revision_key) => context.intent(target, revision_key),
            Self::Unreadable {
                id,
                revision,
                revision_key,
            } => context.unreadable_target_intent(*id, *revision, revision_key),
        }
    }
}

/// `None` when there is nothing to address an intent to: the target was
/// deleted, or its head is corrupt.
async fn read_recipient(
    alert_store: &AlertStore<'_>,
    monitor_id: MonitorId,
    id: NotificationTargetId,
) -> Result<Option<Recipient>, AlertStoreError> {
    let head = match alert_store.read_target_head(id).await {
        Ok(head) => head.value,
        Err(error) if error.is_transient() => return Err(error),
        Err(error) => {
            tracing::error!(%monitor_id, target_id = %id, error = %error, "notification target is unusable; not notifying it");
            return Ok(None);
        }
    };
    if head.deleted {
        tracing::warn!(%monitor_id, target_id = %id, "monitor selects a deleted notification target; not notifying it");
        return Ok(None);
    }
    let reason = match alert_store.read_target_revision(&head).await {
        Ok(target) => match target.value.validate() {
            Ok(()) => {
                return Ok(Some(Recipient::Target(
                    Box::new(target.value),
                    head.revision_key,
                )))
            }
            Err(error) => error.to_string(),
        },
        Err(error) if error.is_transient() => return Err(error),
        Err(error) => error.to_string(),
    };
    tracing::error!(%monitor_id, target_id = %id, reason, "notification target revision is invalid; its notification will fail");
    Ok(Some(Recipient::Unreadable {
        id,
        revision: head.revision,
        revision_key: head.revision_key,
    }))
}

/// Whether `monitor`'s revision is still the durable current revision. A
/// deleted or newer durable rule is folded into the local projection so the
/// scheduler stops scheduling the stale revision.
async fn rule_is_current(
    alert_store: &AlertStore<'_>,
    context: &EvaluationContext,
    monitor: &Monitor,
) -> Result<bool, EvaluationError> {
    let head: Versioned<RuleHead> = match alert_store.read_rule_head(monitor.id).await {
        Ok(head) => head,
        Err(AlertStoreError::Missing { .. }) => {
            tracing::warn!(monitor_id = %monitor.id, "alert rule head is missing; not evaluating");
            return Ok(false);
        }
        Err(error) => return Err(error.into()),
    };
    let head = head.value;
    if head.deleted {
        context.db.lock().await.tombstone_monitor(
            monitor.id,
            head.revision,
            head.updated_at_unix_nano,
        )?;
        return Ok(false);
    }
    if head.revision == monitor.revision {
        return Ok(true);
    }
    if head.revision < monitor.revision {
        return Err(anyhow::anyhow!(
            "durable rule head for {} is at revision {} behind the projected revision {}",
            monitor.id,
            head.revision,
            monitor.revision
        )
        .into());
    }
    let newer = alert_store.read_rule_revision(&head).await?.value;
    validate_monitor(&newer).map_err(anyhow::Error::from)?;
    context.db.lock().await.fold_rule(&newer)?;
    Ok(false)
}

async fn fold_head(context: &EvaluationContext, head: &StateHead) -> Result<(), EvaluationError> {
    let mut db = context.db.lock().await;
    db.fold_state(head.monitor_id, &head.state)?;
    db.fold_frontier(head)?;
    Ok(())
}
