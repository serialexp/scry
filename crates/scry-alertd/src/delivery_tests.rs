//! Delivery through the dispatcher and discovery, against a shared in-memory
//! object store, a scripted receiver, and a controlled clock.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::Duration,
};

use async_trait::async_trait;
use object_store::{memory::InMemory, path::Path as ObjectPath, ObjectStore, ObjectStoreExt};
use scry_alert::{
    AlertState, AlertStatus, AlertStore, AlertsDb, BuiltInTargetFormat, Comparator, DeliveryFilter,
    DeliveryOutcome, DeliveryStatus, DeliverySummary, DurableObservation, ExecutionErrorPolicy,
    IntentContext, LogicalSecretId, Monitor, MonitorId, NoDataPolicy, NotificationKind,
    NotificationTarget, NotificationTargetId, NotificationTargetKind, OpenIncident,
    ScalarCondition, ScalarQuery, SecretBinding, SecretGenerationRecord, SecretHead, SecretKeyring,
    Signal, StateHead, TargetFormat, TargetTombstone, TransitionRecord,
    ALERT_RECORD_SCHEMA_VERSION, DELIVERY_HORIZON_NANOS, MAX_DELIVERY_ATTEMPTS,
    MONITOR_SCHEMA_VERSION, STATE_RECORD_SCHEMA_VERSION,
};
use scry_cluster::{LeaseGuard, LeaseProvider};
use tokio::sync::{Mutex, Semaphore};
use uuid::Uuid;

use crate::{
    delivery::DeliveryContext,
    discovery::Discovery,
    dispatcher::{Dispatcher, DispatcherConfig},
    projection::{reconcile_all, DELIVERY_HISTORY},
    targets::{parse_keyring, sign},
    transport::{WebhookRequest, WebhookResponse, WebhookTransport},
    Leases,
};

const S: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * S;
const START: u64 = 1_800_000_000 * S;

#[derive(Clone, Debug)]
struct Sent {
    target_id: NotificationTargetId,
    event_id: String,
    timestamp: u64,
    body: serde_json::Value,
    url: String,
    signed_by: &'static str,
}

/// Records every request and answers from a script, 200 once it is empty.
struct Receiver {
    script: StdMutex<VecDeque<Result<WebhookResponse, &'static str>>>,
    sent: StdMutex<Vec<Sent>>,
    /// Targets that only answer while a permit is available.
    held: StdMutex<HashMap<NotificationTargetId, Arc<Semaphore>>>,
    crash: StdMutex<bool>,
}

#[async_trait]
impl WebhookTransport for Receiver {
    async fn send(&self, request: WebhookRequest<'_>) -> Result<WebhookResponse, &'static str> {
        let NotificationTargetKind::GenericWebhook { url, .. } = &request.target.kind else {
            panic!("unexpected target kind");
        };
        let signed_by = ["old-secret", "new-secret"]
            .into_iter()
            .find(|secret| {
                sign(
                    secret.as_bytes(),
                    request.timestamp,
                    request.event_id,
                    request.body,
                ) == request.signature
            })
            .expect("signature by a known secret");
        self.sent.lock().unwrap().push(Sent {
            target_id: request.target.id,
            event_id: request.event_id.to_owned(),
            timestamp: request.timestamp,
            body: serde_json::from_slice(request.body).unwrap(),
            url: url.clone(),
            signed_by,
        });
        let held = self.held.lock().unwrap().get(&request.target.id).cloned();
        if let Some(held) = held {
            held.acquire().await.unwrap().forget();
        }
        assert!(
            !std::mem::take(&mut *self.crash.lock().unwrap()),
            "worker crashes after sending"
        );
        self.script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| status(200))
    }
}

fn status(status: u16) -> Result<WebhookResponse, &'static str> {
    Ok(WebhookResponse {
        status,
        retry_after: None,
    })
}

/// The durable side of a deployment, shared by every instance.
struct World {
    store: Arc<dyn ObjectStore>,
    deployment: Uuid,
    now: Arc<AtomicU64>,
    receiver: Arc<Receiver>,
    leases: Leases,
    keyring: Arc<SecretKeyring>,
}

/// One alertd process: its own projection and dispatcher.
struct Instance {
    context: Arc<DeliveryContext>,
    dispatcher: Dispatcher,
    discovery: Discovery,
}

impl World {
    fn new() -> Self {
        Self {
            store: Arc::new(InMemory::new()),
            deployment: Uuid::new_v4(),
            now: Arc::new(AtomicU64::new(START)),
            receiver: Arc::new(Receiver {
                script: StdMutex::default(),
                sent: StdMutex::default(),
                held: StdMutex::default(),
                crash: StdMutex::default(),
            }),
            leases: Leases::local(),
            keyring: Arc::new(
                parse_keyring("test:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", None).unwrap(),
            ),
        }
    }

    fn alerts(&self) -> AlertStore<'_> {
        AlertStore::new(self.store.as_ref())
    }

    fn now(&self) -> u64 {
        self.now.load(Ordering::SeqCst)
    }

    fn advance_to(&self, at: u64) {
        assert!(at >= self.now(), "time went backwards");
        self.now.store(at, Ordering::SeqCst);
    }

    fn sent(&self) -> Vec<Sent> {
        self.receiver.sent.lock().unwrap().clone()
    }

    fn script(&self, responses: impl IntoIterator<Item = Result<WebhookResponse, &'static str>>) {
        self.receiver.script.lock().unwrap().extend(responses);
    }

    /// A fresh process with an empty projection that has caught up.
    async fn instance(&self) -> Instance {
        self.instance_with(self.keyring.clone(), DispatcherConfig::default())
            .await
    }

    async fn instance_with(
        &self,
        keyring: Arc<SecretKeyring>,
        config: DispatcherConfig,
    ) -> Instance {
        let now = self.now.clone();
        let context = Arc::new(DeliveryContext {
            store: self.store.clone(),
            db: Arc::new(Mutex::new(
                AlertsDb::open_in_memory(self.deployment).unwrap(),
            )),
            deployment_id: self.deployment.to_string(),
            keyring,
            transport: self.receiver.clone(),
            clock: Arc::new(move || now.load(Ordering::SeqCst)),
            worker_id: Uuid::new_v4(),
        });
        let mut instance = Instance {
            dispatcher: Dispatcher::new(context.clone(), self.leases.clone(), config),
            context,
            discovery: Discovery::default(),
        };
        instance.converge().await;
        instance
    }

    async fn save_secret(&self, target: &NotificationTarget, secret: &str) {
        let deployment_id = self.deployment.to_string();
        let (target_id, logical_secret_id) = (target.id, target.logical_secret_id);
        let generation = target.secret_generation;
        let envelope = self
            .keyring
            .encrypt(
                &SecretBinding {
                    deployment_id: &deployment_id,
                    target_id,
                    logical_secret_id,
                    generation,
                },
                secret.as_bytes(),
            )
            .unwrap();
        self.alerts()
            .commit_secret_generation(
                &SecretGenerationRecord {
                    schema_version: ALERT_RECORD_SCHEMA_VERSION,
                    deployment_id: deployment_id.clone(),
                    target_id,
                    logical_secret_id,
                    generation,
                    envelope,
                    rotation_of_generation: None,
                    created_at_unix_nano: 1,
                },
                &SecretHead {
                    schema_version: ALERT_RECORD_SCHEMA_VERSION,
                    deployment_id,
                    target_id,
                    logical_secret_id,
                    generation,
                    generation_key: scry_alert::secret_generation_key(
                        target_id,
                        logical_secret_id,
                        generation,
                    ),
                    updated_at_unix_nano: 1,
                },
                None,
            )
            .await
            .unwrap();
    }

    async fn target(&self) -> NotificationTarget {
        let target = NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id: NotificationTargetId::new(),
            revision: 1,
            name: "pager".into(),
            enabled: true,
            kind: NotificationTargetKind::GenericWebhook {
                url: "https://example.com/old".into(),
                headers: vec![],
            },
            format: TargetFormat::BuiltIn {
                format: BuiltInTargetFormat::GenericJson,
            },
            timeout_millis: 1_000,
            logical_secret_id: LogicalSecretId::new(),
            secret_generation: 1,
            created_at_unix_nano: 1,
            updated_at_unix_nano: 1,
        };
        self.save_secret(&target, "old-secret").await;
        self.alerts()
            .create_target_revision(&target, &command(), None)
            .await
            .unwrap();
        target
    }

    /// Publish the next revision of `target` as changed by `edit`.
    async fn edit_target(
        &self,
        target: &mut NotificationTarget,
        edit: impl FnOnce(&mut NotificationTarget),
    ) {
        target.revision += 1;
        edit(target);
        let head = self.alerts().read_target_head(target.id).await.unwrap();
        self.alerts()
            .create_target_revision(target, &command(), Some(head.version))
            .await
            .unwrap();
    }

    async fn delete_target(&self, target: &NotificationTarget) {
        let head = self.alerts().read_target_head(target.id).await.unwrap();
        self.alerts()
            .tombstone_target(
                &TargetTombstone {
                    schema_version: ALERT_RECORD_SCHEMA_VERSION,
                    target_id: target.id,
                    revision: target.revision,
                    command_id: command(),
                    deleted_at_unix_nano: self.now(),
                },
                head.version,
            )
            .await
            .unwrap();
    }

    async fn monitor(&self) -> Monitor {
        let monitor = Monitor {
            schema_version: MONITOR_SCHEMA_VERSION,
            id: MonitorId::new(),
            revision: 1,
            name: "API errors".into(),
            enabled: true,
            query: ScalarQuery {
                target_id: "local".into(),
                signal: Signal::Metrics,
                matchers: vec![],
                lookback_seconds: 60,
                sql: "SELECT count(*) AS value FROM metrics".into(),
            },
            condition: ScalarCondition {
                comparator: Comparator::Gt,
                threshold: 10.0,
            },
            every_seconds: 60,
            jitter_seconds: 0,
            for_seconds: 0,
            recover_for_seconds: 0,
            no_data: NoDataPolicy::NoData,
            execution_error: ExecutionErrorPolicy::Error,
            labels: vec![],
            annotations: vec![],
            notification_target_ids: vec![],
            created_at_unix_nano: 1,
            updated_at_unix_nano: 1,
        };
        self.alerts()
            .create_rule_revision(&monitor, &command())
            .await
            .unwrap();
        monitor
    }

    /// Commit the monitor's next Firing or Resolved transition, now.
    async fn transition(
        &self,
        monitor: &Monitor,
        kind: NotificationKind,
        targets: &[&NotificationTarget],
    ) -> TransitionRecord {
        let deployment = self.deployment.to_string();
        let alerts = self.alerts();
        let prior = alerts
            .read_state_head(monitor.id, &deployment)
            .await
            .unwrap();
        let sequence = prior
            .as_ref()
            .map_or(1, |head| head.value.state.transition_sequence + 1);
        let status = match kind {
            NotificationKind::Firing => AlertStatus::Firing,
            NotificationKind::Resolved => AlertStatus::Inactive,
        };
        let state = AlertState {
            monitor_revision: 1,
            status,
            since_unix_nano: self.now(),
            last_evaluated_at_unix_nano: self.now(),
            last_slot_id: sequence,
            last_value: Some(20.0),
            last_error_class: None,
            transition_sequence: sequence,
            stale: false,
            interrupted: None,
        };
        let opened = prior
            .as_ref()
            .and_then(|head| head.value.open_incident.clone());
        let context = IntentContext {
            deployment_id: &deployment,
            monitor,
            transition_sequence: sequence,
            kind,
            status,
            value: Some(20.0),
            scry_url: "",
            created_at_unix_nano: self.now(),
            opened_by: opened
                .as_ref()
                .filter(|_| kind == NotificationKind::Resolved)
                .map(|incident| &incident.transition),
        };
        let mut notification_intents = Vec::new();
        for target in targets {
            let head = alerts.read_target_head(target.id).await.unwrap().value;
            notification_intents.push(context.intent(target, &head.revision_key));
        }
        let record = TransitionRecord {
            schema_version: STATE_RECORD_SCHEMA_VERSION,
            deployment_id: deployment.clone(),
            monitor_id: monitor.id,
            monitor_revision: 1,
            slot_id: sequence,
            evaluated_at_unix_nano: self.now(),
            observation: DurableObservation::Value { value: 20.0 },
            previous_status: prior.as_ref().map(|head| head.value.state.status),
            resumed: false,
            state: state.clone(),
            previous_transition_key: prior
                .as_ref()
                .map(|head| head.value.latest_transition.key(monitor.id)),
            notification_intents,
            created_at_unix_nano: self.now(),
        };
        let latest_transition = record.reference().unwrap();
        let head = StateHead {
            schema_version: STATE_RECORD_SCHEMA_VERSION,
            deployment_id: deployment,
            monitor_id: monitor.id,
            state,
            open_incident: (kind == NotificationKind::Firing).then(|| OpenIncident {
                transition: latest_transition.clone(),
                notification_target_ids: targets.iter().map(|target| target.id).collect(),
            }),
            latest_transition,
            updated_at_unix_nano: self.now(),
        };
        alerts
            .commit_state(&head, Some(&record), prior.map(|head| head.version))
            .await
            .unwrap();
        record
    }

    async fn fire(&self, monitor: &Monitor, target: &NotificationTarget) -> Uuid {
        self.transition(monitor, NotificationKind::Firing, &[target])
            .await
            .notification_intents[0]
            .event_id
    }

    async fn resolve(&self, monitor: &Monitor, target: &NotificationTarget) -> Uuid {
        self.transition(monitor, NotificationKind::Resolved, &[target])
            .await
            .notification_intents[0]
            .event_id
    }

    async fn results(&self, event_id: Uuid) -> Vec<scry_alert::DeliveryResult> {
        let (results, skipped) = self.alerts().list_delivery_results(event_id).await.unwrap();
        assert_eq!(skipped, 0);
        results
    }
}

impl Instance {
    /// Reconcile the projection and discover committed notifications.
    async fn converge(&mut self) {
        reconcile_all(
            self.context.store.as_ref(),
            &self.context.db,
            &self.context.deployment_id,
        )
        .await
        .unwrap();
        self.discovery.pass(&self.context).await.unwrap();
    }

    async fn run(&mut self) {
        self.dispatcher.run_until_idle().await;
    }

    async fn delivery(&self, event_id: Uuid) -> DeliverySummary {
        self.context
            .db
            .lock()
            .await
            .get_delivery(event_id)
            .unwrap()
            .expect("projected delivery")
    }

    async fn outcome(&self, event_id: Uuid) -> (DeliveryStatus, Option<String>) {
        let state = self.delivery(event_id).await.state;
        (state.status, state.last_error_class)
    }
}

fn command() -> String {
    Uuid::new_v4().to_string()
}

fn failed(class: &str) -> (DeliveryStatus, Option<String>) {
    (DeliveryStatus::DeliveryFailed, Some(class.into()))
}

const SUCCEEDED: (DeliveryStatus, Option<String>) = (DeliveryStatus::Succeeded, None);

#[tokio::test]
async fn a_committed_notification_is_sent_once_and_recorded() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let event = world.fire(&monitor, &target).await;
    let mut instance = world.instance().await;
    world.advance_to(START + 5 * S);
    instance.run().await;
    instance.run().await;

    let sent = world.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].event_id, event.to_string());
    assert_eq!(sent[0].body["event_id"], event.to_string());
    assert_eq!(sent[0].body["transition"], "firing");
    assert_eq!(sent[0].timestamp, (START + 5 * S) / S, "signed when sent");
    assert_eq!(instance.outcome(event).await, SUCCEEDED);
    let results = world.results(event).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].outcome, DeliveryOutcome::Accepted);
    assert_eq!(results[0].worker_id, instance.context.worker_id);
}

#[tokio::test]
async fn retries_follow_the_schedule_and_the_resolved_waits_its_turn() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let firing = world.fire(&monitor, &target).await;
    world.advance_to(START + S);
    let resolved = world.resolve(&monitor, &target).await;
    let mut instance = world.instance().await;
    world.script(std::iter::repeat_n(status(500), MAX_DELIVERY_ATTEMPTS));

    for attempt in 1..MAX_DELIVERY_ATTEMPTS {
        instance.run().await;
        assert_eq!(world.sent().len(), attempt);
        let delivery = instance.delivery(firing).await;
        assert_eq!(delivery.state.attempt_count, attempt);
        assert_eq!(delivery.state.status, DeliveryStatus::Retrying);
        assert!(instance.delivery(resolved).await.blocked);
        let next = delivery.state.next_attempt_at_unix_nano.unwrap();
        world.advance_to(next - 1);
        instance.run().await;
        assert_eq!(world.sent().len(), attempt, "not before its time");
        world.advance_to(next);
    }
    // The eighth failure ends it, and only that lets the Resolved go out.
    instance.run().await;
    assert_eq!(instance.outcome(firing).await, failed("http_status"));
    let sent = world.sent();
    assert_eq!(sent.len(), MAX_DELIVERY_ATTEMPTS + 1);
    assert!(sent[..MAX_DELIVERY_ATTEMPTS]
        .iter()
        .all(|sent| sent.event_id == firing.to_string()));
    assert_eq!(sent.last().unwrap().event_id, resolved.to_string());
    assert_eq!(instance.outcome(resolved).await, SUCCEEDED);
}

#[tokio::test]
async fn permanent_failures_are_final_and_retry_after_is_honoured() {
    let world = World::new();
    let target = world.target().await;
    let rejected = world.fire(&world.monitor().await, &target).await;
    let mut instance = world.instance().await;
    world.script([status(404)]);
    instance.run().await;
    assert_eq!(instance.outcome(rejected).await, failed("http_status"));

    let limited = world.fire(&world.monitor().await, &target).await;
    instance.converge().await;
    world.script([Ok(WebhookResponse {
        status: 429,
        retry_after: Some(Duration::from_secs(30 * 60)),
    })]);
    instance.run().await;
    let state = instance.delivery(limited).await.state;
    assert_eq!(state.last_http_status, Some(429));
    assert_eq!(state.next_attempt_at_unix_nano, Some(START + 30 * MINUTE));
}

/// The receiver got it, but the worker died before writing the result. A peer
/// sends it again under the same identity, which the receiver can recognise.
#[tokio::test]
async fn a_crash_after_sending_repeats_the_same_event() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let event = world.fire(&monitor, &target).await;
    let mut crashing = world.instance().await;
    *world.receiver.crash.lock().unwrap() = true;
    crashing.dispatcher.tick().await.unwrap();
    crashing.dispatcher.wait_idle().await;
    assert_eq!(world.sent().len(), 1);
    assert!(world.results(event).await.is_empty());

    let mut peer = world.instance().await;
    peer.run().await;
    let sent = world.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].event_id, sent[1].event_id);
    assert_eq!(sent[0].body, sent[1].body);
    assert_eq!(peer.outcome(event).await, SUCCEEDED);
}

#[tokio::test]
async fn instances_share_results_and_respect_each_others_leases() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let event = world.fire(&monitor, &target).await;
    let (mut first, mut second) = (world.instance().await, world.instance().await);

    let guard = world
        .leases
        .try_acquire(
            &format!("lease/alert/deliver/{event}"),
            Duration::from_secs(5),
        )
        .await
        .unwrap()
        .unwrap();
    first.run().await;
    assert!(world.sent().is_empty(), "another worker holds the event");
    guard.release().await;
    first.run().await;
    assert!(world.sent().is_empty(), "left alone for a moment");
    world.advance_to(START + 5 * S);

    world.script([status(503)]);
    first.run().await;
    let next = first.delivery(event).await.state.next_attempt_at_unix_nano;
    second.run().await;
    assert_eq!(world.sent().len(), 1, "the second instance saw the result");
    let seen = second.delivery(event).await.state;
    assert_eq!(seen.attempt_count, 1);
    assert_eq!(seen.next_attempt_at_unix_nano, next);

    world.advance_to(next.unwrap());
    second.run().await;
    first.run().await;
    assert_eq!(world.sent().len(), 2);
    assert_eq!(first.outcome(event).await, SUCCEEDED);
}

#[tokio::test]
async fn a_queued_notification_uses_its_pinned_request_and_the_current_secret() {
    let world = World::new();
    let (mut target, monitor) = (world.target().await, world.monitor().await);
    world.fire(&monitor, &target).await;
    let mut replacement = target.clone();
    replacement.logical_secret_id = LogicalSecretId::new();
    world.save_secret(&replacement, "new-secret").await;
    world
        .edit_target(&mut target, |target| {
            target.logical_secret_id = replacement.logical_secret_id;
            target.kind = NotificationTargetKind::GenericWebhook {
                url: "https://example.com/new".into(),
                headers: vec![],
            };
        })
        .await;
    world.instance().await.run().await;
    let sent = world.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0].url, "https://example.com/old");
    assert_eq!(sent[0].signed_by, "new-secret");
}

#[tokio::test]
async fn an_undecryptable_secret_is_retried_until_repaired() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let event = world.fire(&monitor, &target).await;
    let wrong =
        Arc::new(parse_keyring("other:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE", None).unwrap());
    let mut misconfigured = world
        .instance_with(wrong, DispatcherConfig::default())
        .await;
    misconfigured.run().await;
    assert!(world.sent().is_empty());
    assert_eq!(
        misconfigured.outcome(event).await,
        (DeliveryStatus::Retrying, Some("secret".into()))
    );
    let mut repaired = world.instance().await;
    repaired.run().await;
    world.advance_to(START + 3 * MINUTE);
    repaired.run().await;
    assert_eq!(repaired.outcome(event).await, SUCCEEDED);
}

#[tokio::test]
async fn a_disabled_target_pauses_until_enabled_or_expired() {
    let world = World::new();
    let mut target = world.target().await;
    let event = world.fire(&world.monitor().await, &target).await;
    let mut instance = world.instance().await;
    // Disabled after this instance projected it as enabled.
    world
        .edit_target(&mut target, |target| target.enabled = false)
        .await;
    instance.run().await;
    let delivery = instance.delivery(event).await;
    assert!(delivery.paused);
    assert_eq!(delivery.state.attempt_count, 0);

    world.advance_to(START + 10 * MINUTE);
    world
        .edit_target(&mut target, |target| target.enabled = true)
        .await;
    instance.converge().await;
    instance.run().await;
    assert_eq!(instance.outcome(event).await, SUCCEEDED);

    let expiring = world.fire(&world.monitor().await, &target).await;
    world
        .edit_target(&mut target, |target| target.enabled = false)
        .await;
    instance.converge().await;
    let expires_at = world.now() + DELIVERY_HORIZON_NANOS;
    world.advance_to(expires_at - 1);
    instance.run().await;
    assert!(instance.delivery(expiring).await.paused);
    world.advance_to(expires_at);
    instance.run().await;
    assert_eq!(instance.outcome(expiring).await, failed("target_disabled"));
    assert_eq!(world.sent().len(), 1);
}

#[tokio::test]
async fn deletion_and_expiry_end_a_notification_without_sending() {
    let world = World::new();
    let (deleted, live) = (world.target().await, world.target().await);
    let to_deleted = world.fire(&world.monitor().await, &deleted).await;
    world.delete_target(&deleted).await;
    let mut instance = world.instance().await;
    instance.run().await;
    assert_eq!(instance.outcome(to_deleted).await, failed("target_deleted"));

    let late = world.fire(&world.monitor().await, &live).await;
    instance.converge().await;
    world.advance_to(START + DELIVERY_HORIZON_NANOS);
    instance.run().await;
    assert_eq!(instance.outcome(late).await, failed("horizon_expired"));
    assert!(world.sent().is_empty());
    assert_eq!(
        world.results(late).await[0].outcome,
        DeliveryOutcome::Abandoned
    );
}

#[tokio::test]
async fn a_rebuilt_projection_recovers_history_without_resending() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let ancient = world.fire(&monitor, &target).await;
    world.advance_to(START + DELIVERY_HISTORY.as_nanos() as u64);
    let old = world.resolve(&monitor, &target).await;
    let mut original = world.instance().await;
    original.run().await;
    world.advance_to(world.now() + DELIVERY_HORIZON_NANOS + 60 * MINUTE);
    let recent = world.fire(&monitor, &target).await;
    original.converge().await;
    original.run().await;
    let pending = world.resolve(&monitor, &target).await;
    let before = world.sent().len();

    let mut rebuilt = world.instance().await;
    let listed = rebuilt
        .context
        .db
        .lock()
        .await
        .list_deliveries(DeliveryFilter::Monitor(monitor.id), None, 10)
        .unwrap();
    let ids: Vec<_> = listed.iter().map(|row| row.event.event_id).collect();
    assert_eq!(ids.len(), 3);
    assert!([old, recent, pending].iter().all(|id| ids.contains(id)));
    assert!(!ids.contains(&ancient), "outside the history window");
    for _ in 0..3 {
        rebuilt.run().await;
    }
    for event in [old, recent, pending] {
        assert_eq!(rebuilt.outcome(event).await, SUCCEEDED);
    }
    let sent = world.sent();
    assert_eq!(sent.len(), before + 1);
    assert_eq!(sent.last().unwrap().event_id, pending.to_string());
}

#[tokio::test]
async fn a_broken_chain_still_delivers_what_is_reachable() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let lost = world
        .transition(&monitor, NotificationKind::Firing, &[&target])
        .await;
    let reachable = world.resolve(&monitor, &target).await;
    let key = lost.reference().unwrap().key(monitor.id);
    world
        .store
        .delete(&ObjectPath::from(key.as_str()))
        .await
        .unwrap();
    let mut instance = world.instance().await;
    instance.run().await;
    assert_eq!(instance.outcome(reachable).await, SUCCEEDED);
    assert!(instance
        .context
        .db
        .lock()
        .await
        .frontier_gaps(None, 10)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_stuck_target_occupies_only_its_share() {
    let world = World::new();
    let (stuck, healthy) = (world.target().await, world.target().await);
    let gate = Arc::new(Semaphore::new(0));
    world
        .receiver
        .held
        .lock()
        .unwrap()
        .insert(stuck.id, gate.clone());
    for _ in 0..6 {
        world.fire(&world.monitor().await, &stuck).await;
        world.fire(&world.monitor().await, &healthy).await;
    }
    let config = DispatcherConfig {
        max_concurrent: 3,
        max_per_target: 2,
        shutdown_grace: Duration::from_millis(50),
    };
    let mut instance = world.instance_with(world.keyring.clone(), config).await;
    let count = |id| {
        world
            .sent()
            .iter()
            .filter(|sent| sent.target_id == id)
            .count()
    };
    // Healthy events keep flowing through the remaining permit.
    instance.dispatcher.tick().await.unwrap();
    while count(healthy.id) < 6 {
        instance.dispatcher.refill_one().await;
    }
    assert_eq!(count(stuck.id), 2);
    gate.add_permits(100);
    instance.run().await;
    assert_eq!(count(stuck.id), 6);
}

#[tokio::test]
async fn the_api_lists_filters_and_explains_deliveries() {
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    let world = World::new();
    let (target, other) = (world.target().await, world.target().await);
    let monitor = world.monitor().await;
    world.script([status(500), status(200)]);
    let first = world.fire(&monitor, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;
    let next = instance.delivery(first).await.state;
    world.advance_to(next.next_attempt_at_unix_nano.unwrap());
    instance.run().await;
    world.script([status(410)]);
    let failed = world.fire(&world.monitor().await, &other).await;
    instance.converge().await;
    instance.run().await;

    let context = &instance.context;
    let app = crate::router(crate::AppState {
        token: Arc::from("token"),
        store: world.store.clone(),
        db: context.db.clone(),
        permits: Arc::new(Semaphore::new(4)),
        target_mutations: Arc::new(Semaphore::new(1)),
        test_sends: Arc::new(Semaphore::new(1)),
        query_targets: Arc::new(vec![]),
        deployment_id: context.deployment_id.clone(),
        keyring: world.keyring.clone(),
        transport: world.receiver.clone(),
        leases: world.leases.clone(),
        _local_lock: Arc::new(None),
    });
    let get = |path: String| {
        let app = app.clone();
        async move {
            let request = Request::get(format!("/v1/notification-deliveries{path}"))
                .header("authorization", "Bearer token")
                .body(Body::empty())
                .unwrap();
            let response = app.oneshot(request).await.unwrap();
            let status = response.status().as_u16();
            let body = axum::body::to_bytes(response.into_body(), 1 << 20)
                .await
                .unwrap();
            let json = serde_json::from_slice::<serde_json::Value>(&body).unwrap_or_default();
            (status, json)
        }
    };
    let ids = |page: &serde_json::Value| -> Vec<Uuid> {
        page["deliveries"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["event_id"].as_str().unwrap().parse().unwrap())
            .collect()
    };

    let (_, page) = get("?limit=1".into()).await;
    assert_eq!(ids(&page), [failed], "newest first");
    let cursor = page["next"].as_str().unwrap();
    let (_, page) = get(format!("?limit=1&after={cursor}")).await;
    assert_eq!(ids(&page), [first]);
    let row = &page["deliveries"][0];
    assert_eq!(row["status"], "succeeded");
    assert_eq!(row["transition"], "firing");
    assert_eq!(row["target_name"], "pager");
    assert_eq!(row["created_at_unix_nano"], START.to_string());
    for (query, expected) in [
        (format!("?monitor={}", monitor.id), first),
        (format!("?target={}", other.id), failed),
        ("?status=delivery_failed".into(), failed),
    ] {
        assert_eq!(ids(&get(query.clone()).await.1), [expected], "{query}");
    }
    for bad in ["?status=succeeded&target=", "?after=x", "?status=nonsense"] {
        assert_eq!(get(bad.into()).await.0, 400, "{bad}");
    }
    let both = format!("?monitor={}&target={}", monitor.id, target.id);
    assert_eq!(get(both).await.0, 400);

    let (_, detail) = get(format!("/{first}")).await;
    let outcomes: Vec<_> = detail["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|result| (result["outcome"].clone(), result["http_status"].clone()))
        .collect();
    assert_eq!(
        outcomes,
        [
            ("retryable_failure".into(), 500.into()),
            ("accepted".into(), 200.into())
        ]
    );
    assert_eq!(get(format!("/{}", Uuid::new_v4())).await.0, 404);

    let (_, summary) = get("/summary".into()).await;
    let counts: HashMap<_, _> = summary["counts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row["status"].as_str().unwrap(), row["count"].as_u64()))
        .collect();
    assert_eq!(
        counts,
        HashMap::from([("succeeded", Some(1)), ("delivery_failed", Some(1))])
    );
}

/// Measures one dispatch pass with every target backlogged but nothing due,
/// and one listing page. Run with
/// `cargo test --release -p scry-alertd -- --ignored --nocapture dispatch_pass_at_scale`.
#[tokio::test]
#[ignore = "measurement; run in release"]
async fn dispatch_pass_at_scale() {
    const TARGETS: usize = 10_000;
    const EVENTS: usize = 100_000;
    let world = World::new();
    let mut instance = world.instance().await;
    let targets: Vec<_> = (0..TARGETS).map(|_| NotificationTargetId::new()).collect();
    let events: Vec<_> = (0..EVENTS)
        .map(|index| {
            let monitor_id = MonitorId::new();
            let target_id = targets[index % TARGETS];
            scry_alert::OutboxEvent {
                event_id: Uuid::new_v4(),
                notification_id: scry_alert::notification_id("d", monitor_id, target_id),
                monitor_id,
                monitor_name: "monitor".into(),
                target_id,
                transition_sequence: 1,
                kind: NotificationKind::Firing,
                created_at_unix_nano: START + index as u64 + 1,
                firing_event_id: None,
                transition: scry_alert::TransitionRef {
                    sequence: 1,
                    monitor_revision: 1,
                    slot_id: 1,
                    status: AlertStatus::Firing,
                    sha256: "0".repeat(64),
                    created_at_unix_nano: START,
                },
            }
        })
        .collect();
    let started = std::time::Instant::now();
    instance
        .context
        .db
        .lock()
        .await
        .fold_events(MonitorId::new(), &events, None)
        .unwrap();
    eprintln!("inserting {EVENTS} events: {:?}", started.elapsed());
    for _ in 0..3 {
        let started = std::time::Instant::now();
        instance.dispatcher.tick().await.unwrap();
        eprintln!("idle pass over {TARGETS} targets: {:?}", started.elapsed());
    }
    let started = std::time::Instant::now();
    let page = instance
        .context
        .db
        .lock()
        .await
        .list_deliveries(DeliveryFilter::All, None, 100)
        .unwrap();
    eprintln!("newest {} deliveries: {:?}", page.len(), started.elapsed());
    let started = std::time::Instant::now();
    instance.context.db.lock().await.delivery_counts().unwrap();
    eprintln!("counts by status: {:?}", started.elapsed());
    assert!(world.sent().is_empty());
}

mod silenced;
