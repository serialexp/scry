//! Silences as delivery applies them.

use object_store::PutPayload;
use scry_alert::{
    MonitorId, RuleTombstone, Silence, SilenceChange, SilenceId, SilenceScope, SilenceSet,
    SILENCES_KEY, SILENCE_SCHEMA_VERSION,
};

use super::*;
use crate::silences::release_held;

const HOUR: u64 = 60 * MINUTE;
const DAY: u64 = 24 * HOUR;
const SILENCED: (DeliveryStatus, Option<String>) = (DeliveryStatus::Silenced, None);

impl World {
    async fn commit(&self, silence: &Silence) {
        let (mut set, version) = self.alerts().read_silences().await.unwrap();
        set.apply(silence.clone(), self.now()).unwrap();
        let change = SilenceChange {
            schema_version: SILENCE_SCHEMA_VERSION,
            command_id: command(),
            request_sha256: String::new(),
            silence: silence.clone(),
        };
        self.alerts()
            .commit_silence(&change, &set, version)
            .await
            .unwrap();
    }

    /// Silence `monitor` from now until `ends_at`.
    async fn silence(&self, monitor: &Monitor, ends_at: u64) -> Silence {
        let silence = Silence {
            id: SilenceId(Uuid::new_v4()),
            revision: 1,
            scope: SilenceScope::Monitors {
                ids: vec![monitor.id],
            },
            reason: "deploy".into(),
            starts_at_unix_nano: self.now(),
            ends_at_unix_nano: ends_at,
            created_at_unix_nano: self.now(),
            updated_at_unix_nano: self.now(),
        };
        self.commit(&silence).await;
        silence
    }

    async fn outcomes(&self, event_id: Uuid) -> Vec<DeliveryOutcome> {
        self.results(event_id)
            .await
            .iter()
            .map(|result| result.outcome)
            .collect()
    }

    fn sent_events(&self) -> Vec<String> {
        self.sent().into_iter().map(|sent| sent.event_id).collect()
    }
}

impl Instance {
    /// Converge, let silences go, and deliver everything that is due.
    async fn settle(&mut self) {
        self.converge().await;
        release_held(&self.context).await.unwrap();
        self.run().await;
    }
}

#[tokio::test]
async fn an_alert_that_outlasts_its_silence_is_sent_with_a_full_window() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let ends_at = START + 2 * DAY;
    world.silence(&monitor, ends_at).await;
    let event = world.fire(&monitor, &target).await;
    let unaffected = world.fire(&world.monitor().await, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;

    assert_eq!(world.sent_events(), [unaffected.to_string()]);
    let held = instance.delivery(event).await.state;
    assert!(held.held);
    assert_eq!(held.status, DeliveryStatus::Pending);
    assert_eq!(held.next_attempt_at_unix_nano, Some(ends_at));
    assert_eq!(held.expires_at(), None);
    world.advance_to(ends_at - 1);
    instance.settle().await;
    assert_eq!(world.sent().len(), 1);
    assert_eq!(
        world.outcomes(event).await,
        [DeliveryOutcome::Held],
        "a hold is recorded once"
    );

    // Far past the ordinary horizon, and still retried on the full schedule.
    world.advance_to(ends_at);
    world.script([status(500)]);
    instance.run().await;
    assert_eq!(world.sent().len(), 2);
    let state = instance.delivery(event).await.state;
    assert_eq!(state.status, DeliveryStatus::Retrying);
    assert_eq!(state.expires_at(), Some(ends_at + DELIVERY_HORIZON_NANOS));
    let next = state.next_attempt_at_unix_nano.unwrap();
    assert!(next >= ends_at + MINUTE && next < ends_at + 5 * MINUTE);
    world.advance_to(next);
    instance.run().await;
    assert_eq!(instance.outcome(event).await, SUCCEEDED);
    assert_eq!(
        world.outcomes(event).await,
        [
            DeliveryOutcome::Held,
            DeliveryOutcome::Released,
            DeliveryOutcome::RetryableFailure,
            DeliveryOutcome::Accepted
        ]
    );
}

#[tokio::test]
async fn an_alert_that_ends_during_its_silence_is_never_sent() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    world.silence(&monitor, START + DAY).await;
    let firing = world.fire(&monitor, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;
    world.advance_to(START + HOUR);
    let resolved = world.resolve(&monitor, &target).await;
    instance.settle().await;
    assert_eq!(instance.outcome(firing).await, SILENCED);
    assert_eq!(instance.outcome(resolved).await, SILENCED);

    // Firing and resolving again before the dispatcher looked makes no
    // difference, and neither does the silence ending in between.
    let again = [
        world.fire(&monitor, &target).await,
        world.resolve(&monitor, &target).await,
    ];
    let open = world.fire(&monitor, &target).await;
    instance.settle().await;
    for event in again {
        assert_eq!(instance.outcome(event).await, SILENCED);
    }
    assert!(instance.delivery(open).await.state.held);
    world.advance_to(START + DAY);
    let closing = world.resolve(&monitor, &target).await;
    instance.settle().await;
    assert_eq!(instance.outcome(open).await, SILENCED);
    assert_eq!(instance.outcome(closing).await, SILENCED);
    assert!(world.sent().is_empty());
}

#[tokio::test]
async fn a_receiver_that_was_told_is_told_of_the_end_despite_a_silence() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let mut instance = world.instance().await;
    let firing = world.fire(&monitor, &target).await;
    instance.settle().await;
    world.silence(&monitor, START + DAY).await;
    let resolved = world.resolve(&monitor, &target).await;
    instance.settle().await;
    assert_eq!(
        world.sent_events(),
        [firing.to_string(), resolved.to_string()]
    );

    // An attempt that failed may have arrived all the same.
    let other = world.monitor().await;
    world.script([status(500)]);
    let tried = world.fire(&other, &target).await;
    instance.settle().await;
    world.silence(&other, START + DAY).await;
    world.advance_to(START + 10 * MINUTE);
    instance.settle().await;
    let state = instance.delivery(tried).await.state;
    assert_eq!((state.held, state.attempt_count), (true, 1));
    let closing = world.resolve(&other, &target).await;
    instance.settle().await;
    assert_eq!(instance.outcome(tried).await, SILENCED);
    assert_eq!(instance.outcome(closing).await, SUCCEEDED);
}

#[tokio::test]
async fn ending_or_extending_a_silence_elsewhere_reaches_held_notifications() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    let silence = world.silence(&monitor, START + HOUR).await;
    let event = world.fire(&monitor, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;

    let extended = Silence {
        revision: 2,
        ends_at_unix_nano: START + 9 * HOUR,
        ..silence
    };
    world.commit(&extended).await;
    release_held(&instance.context).await.unwrap();
    world.advance_to(START + HOUR);
    instance.run().await;
    let state = instance.delivery(event).await.state;
    assert_eq!(state.next_attempt_at_unix_nano, Some(START + 9 * HOUR));

    world.advance_to(START + 8 * HOUR);
    world.commit(&extended.ended(world.now())).await;
    instance.run().await;
    assert!(world.sent().is_empty(), "not noticed yet");
    release_held(&instance.context).await.unwrap();
    instance.run().await;
    assert_eq!(instance.outcome(event).await, SUCCEEDED);
}

#[tokio::test]
async fn a_monitor_deleted_or_disabled_during_its_silence_stays_quiet() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    world.silence(&monitor, START + HOUR).await;
    let event = world.fire(&monitor, &target).await;
    let mut disabled = world.monitor().await;
    world.silence(&disabled, START + HOUR).await;
    let other = world.fire(&disabled, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;
    // Saved, but not evaluated since.
    disabled.revision = 2;
    disabled.enabled = false;
    world
        .alerts()
        .create_rule_revision(&disabled, &command())
        .await
        .unwrap();
    let head = world.alerts().read_rule_head(monitor.id).await.unwrap();
    world
        .alerts()
        .tombstone_rule(
            &RuleTombstone {
                schema_version: ALERT_RECORD_SCHEMA_VERSION,
                monitor_id: monitor.id,
                revision: 1,
                command_id: command(),
                deleted_at_unix_nano: world.now(),
            },
            head.version,
        )
        .await
        .unwrap();
    world.advance_to(START + HOUR);
    instance.settle().await;
    assert_eq!(instance.outcome(event).await, SILENCED);
    assert_eq!(instance.outcome(other).await, SILENCED);
    assert!(world.sent().is_empty());
}

/// A silence can outlast the history a new projection is rebuilt from.
#[tokio::test]
async fn a_rebuilt_projection_remembers_what_a_long_silence_held() {
    let world = World::new();
    let target = world.target().await;
    let (lasting, ended) = (world.monitor().await, world.monitor().await);
    let ends_at = START + 20 * DAY;
    world.silence(&lasting, ends_at).await;
    world.silence(&ended, ends_at).await;
    let open = world.fire(&lasting, &target).await;
    let closed = world.fire(&ended, &target).await;
    world.instance().await.run().await;

    world.advance_to(START + 10 * DAY);
    let closing = world.resolve(&ended, &target).await;
    let mut rebuilt = world.instance().await;
    rebuilt.run().await;
    assert!(rebuilt.delivery(open).await.state.held);
    assert_eq!(rebuilt.outcome(closing).await, SILENCED);
    assert_eq!(world.outcomes(closed).await, [DeliveryOutcome::Held]);

    world.advance_to(ends_at);
    let mut rebuilt = world.instance().await;
    rebuilt.run().await;
    assert_eq!(world.sent_events(), [open.to_string()]);
    assert_eq!(rebuilt.outcome(open).await, SUCCEEDED);
}

/// The Resolved is discovered before the older Firing it belongs to.
#[tokio::test]
async fn a_firing_found_after_its_silenced_resolved_is_not_sent() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    world.silence(&monitor, START + DAY).await;
    let firing = world.fire(&monitor, &target).await;
    world.instance().await.run().await;
    world.advance_to(START + DAY);
    let resolved = world.resolve(&monitor, &target).await;

    let mut rebuilt = world.instance().await;
    rebuilt.run().await;
    rebuilt.run().await;
    assert_eq!(rebuilt.outcome(firing).await, SILENCED);
    assert_eq!(rebuilt.outcome(resolved).await, SILENCED);
    assert!(world.sent().is_empty());
}

#[tokio::test]
async fn a_disabled_target_starts_its_wait_when_the_silence_ends() {
    let world = World::new();
    let (mut target, monitor) = (world.target().await, world.monitor().await);
    let ends_at = START + DAY;
    world.silence(&monitor, ends_at).await;
    let event = world.fire(&monitor, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;
    world
        .edit_target(&mut target, |target| target.enabled = false)
        .await;
    world.advance_to(ends_at);
    instance.settle().await;
    let delivery = instance.delivery(event).await;
    assert!(delivery.paused && !delivery.state.held);
    world.advance_to(ends_at + DELIVERY_HORIZON_NANOS);
    instance.settle().await;
    assert_eq!(instance.outcome(event).await, failed("target_disabled"));
}

#[tokio::test]
async fn unusable_silences_do_not_stop_notifications() {
    let world = World::new();
    let (target, monitor) = (world.target().await, world.monitor().await);
    world.silence(&monitor, START + DAY).await;
    world
        .store
        .put(
            &ObjectPath::from(SILENCES_KEY),
            PutPayload::from_static(b"{"),
        )
        .await
        .unwrap();
    let event = world.fire(&monitor, &target).await;
    let mut instance = world.instance().await;
    instance.run().await;
    assert_eq!(instance.outcome(event).await, SUCCEEDED);
}

/// Measures what the periodic check and an idle dispatch pass cost while a
/// maintenance window holds many notifications. Run with
/// `cargo test --release -p scry-alertd -- --ignored --nocapture held_at_scale`.
#[tokio::test]
#[ignore = "measurement; run in release"]
async fn held_at_scale() {
    const MONITORS: u64 = 10_000;
    const TARGETS: u64 = 5;
    let world = World::new();
    let mut instance = world.instance().await;
    let targets: Vec<_> = (0..TARGETS).map(|_| NotificationTargetId::new()).collect();
    let mut db = instance.context.db.lock().await;
    for _ in 0..MONITORS {
        let monitor_id = MonitorId::new();
        for &target_id in &targets {
            let event = scry_alert::OutboxEvent {
                event_id: Uuid::new_v4(),
                notification_id: scry_alert::notification_id("d", monitor_id, target_id),
                monitor_id,
                monitor_name: "monitor".into(),
                target_id,
                transition_sequence: 1,
                kind: NotificationKind::Firing,
                created_at_unix_nano: START,
                firing_event_id: None,
                transition: scry_alert::TransitionRef {
                    sequence: 1,
                    monitor_revision: 1,
                    slot_id: 1,
                    status: AlertStatus::Firing,
                    sha256: "0".repeat(64),
                    created_at_unix_nano: START,
                },
            };
            db.fold_events(monitor_id, std::slice::from_ref(&event), None)
                .unwrap();
            let held = scry_alert::DeliveryResult {
                schema_version: scry_alert::DELIVERY_RESULT_SCHEMA_VERSION,
                event_id: event.event_id,
                attempt_id: Uuid::now_v7(),
                worker_id: Uuid::nil(),
                started_at_unix_nano: START,
                finished_at_unix_nano: START,
                outcome: DeliveryOutcome::Held,
                http_status: None,
                error_class: None,
                next_attempt_at_unix_nano: Some(START + DAY),
            };
            db.fold_delivery_results(event.event_id, &[held]).unwrap();
        }
    }
    let silence = |ends_at_unix_nano| Silence {
        id: SilenceId(Uuid::new_v4()),
        revision: 1,
        scope: SilenceScope::All,
        reason: String::new(),
        starts_at_unix_nano: START,
        ends_at_unix_nano,
        created_at_unix_nano: START,
        updated_at_unix_nano: START,
    };
    let set = |ends_at| SilenceSet {
        silences: vec![silence(ends_at); scry_alert::MAX_OPEN_SILENCES],
        ..SilenceSet::default()
    };
    for (what, ends_at) in [
        ("unchanged", START + DAY),
        ("extended", START + 2 * DAY),
        ("unchanged", START + 2 * DAY),
        ("ended", START),
    ] {
        let set = set(ends_at);
        let started = std::time::Instant::now();
        db.reschedule_held(&set, START + 1).unwrap();
        eprintln!(
            "{} held, silences {what}: {:?}",
            MONITORS * TARGETS,
            started.elapsed()
        );
        if what == "extended" {
            drop(db);
            let started = std::time::Instant::now();
            instance.dispatcher.tick().await.unwrap();
            eprintln!("idle dispatch pass: {:?}", started.elapsed());
            db = instance.context.db.lock().await;
        }
    }
}
