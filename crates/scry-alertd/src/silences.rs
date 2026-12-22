//! Control API for silences, and the check that wakes the events they held.

use std::{str::FromStr, time::Duration};

use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, put},
    Json, Router,
};
use futures::{StreamExt, TryStreamExt};
use scry_alert::{
    canonical_json, sha256_hex, AlertStore, AlertStoreError, MonitorId, Silence, SilenceChange,
    SilenceError, SilenceId, SilenceScope, SilenceSet, SILENCE_SCHEMA_VERSION,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    delivery::{DeliveryContext, DeliveryError},
    expected_revision, require_idempotency,
    scheduler::unix_nanos_now,
    ApiError, AppState,
};

/// How often held notifications are checked against the current silences. It
/// bounds how long ending a silence through another instance takes to show.
pub const RELEASE_INTERVAL: Duration = Duration::from_secs(5);
/// Tries at advancing the set all silences share.
const COMMIT_ATTEMPTS: usize = 8;
const CONCURRENT_MONITOR_READS: usize = 8;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/silences", get(list).post(create))
        .route("/v1/silences/{id}", put(update).delete(end))
}

/// Reconsider when held notifications are due. Reads nothing when none are.
pub async fn release_held(context: &DeliveryContext) -> Result<(), DeliveryError> {
    if !context.db.lock().await.has_held_deliveries()? {
        return Ok(());
    }
    let (silences, _) = AlertStore::new(context.store.as_ref())
        .read_silences()
        .await?;
    let now = (context.clock)();
    context.db.lock().await.reschedule_held(&silences, now)?;
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct SilenceRequest {
    scope: SilenceScope,
    #[serde(default)]
    reason: String,
    /// Now, when absent.
    #[serde(default)]
    starts_at_unix_nano: Option<String>,
    ends_at_unix_nano: String,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
enum SilenceStatus {
    Scheduled,
    Active,
    Ended,
}

#[derive(Serialize)]
struct SilenceView {
    #[serde(flatten)]
    silence: Silence,
    status: SilenceStatus,
}

impl SilenceView {
    fn new(silence: Silence, now: u64) -> Self {
        let status = if silence.has_ended(now) {
            SilenceStatus::Ended
        } else if silence.starts_at_unix_nano > now {
            SilenceStatus::Scheduled
        } else {
            SilenceStatus::Active
        };
        Self { silence, status }
    }
}

#[derive(Serialize)]
struct SilenceList {
    silences: Vec<SilenceView>,
}

/// Every open silence and those that ended recently; the set is bounded, so
/// there are no pages.
async fn list(State(state): State<AppState>) -> Result<Json<SilenceList>, ApiError> {
    let (set, _) = AlertStore::new(state.store.as_ref())
        .read_silences()
        .await?;
    let now = unix_nanos_now();
    Ok(Json(SilenceList {
        silences: set
            .silences
            .into_iter()
            .map(|silence| SilenceView::new(silence, now))
            .collect(),
    }))
}

async fn create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<SilenceRequest>,
) -> Result<(StatusCode, Json<SilenceView>), ApiError> {
    let view = mutate(&state, &headers, Mutation::Create(request)).await?;
    Ok((StatusCode::CREATED, Json(view)))
}

async fn update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(request): Json<SilenceRequest>,
) -> Result<Json<SilenceView>, ApiError> {
    let mutation = Mutation::Update {
        id: parse_id(&id)?,
        expected: expected_revision(&headers)?,
        request,
    };
    mutate(&state, &headers, mutation).await.map(Json)
}

/// End a silence now. It stays listed for a while, as part of the history.
async fn end(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<SilenceView>, ApiError> {
    let mutation = Mutation::End {
        id: parse_id(&id)?,
        expected: expected_revision(&headers)?,
    };
    mutate(&state, &headers, mutation).await.map(Json)
}

/// Its serialized form identifies the request a command ID was used for.
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Mutation {
    Create(SilenceRequest),
    Update {
        id: SilenceId,
        expected: u64,
        request: SilenceRequest,
    },
    End {
        id: SilenceId,
        expected: u64,
    },
}

impl Mutation {
    /// The revision this asks for, given the current silences.
    async fn silence(
        &self,
        alert_store: &AlertStore<'_>,
        set: &SilenceSet,
        now: u64,
    ) -> Result<Silence, ApiError> {
        let current = |id: SilenceId, expected: u64| {
            let silence = set.get(id).ok_or(ApiError::NotFound)?;
            if silence.revision != expected {
                return Err(ApiError::Conflict);
            }
            Ok(silence)
        };
        let (request, prior) = match self {
            Self::End { id, expected } => return Ok(current(*id, *expected)?.ended(now)),
            Self::Create(request) => (request, None),
            Self::Update {
                id,
                expected,
                request,
            } => (request, Some(current(*id, *expected)?)),
        };
        let starts_at = request.starts_at_unix_nano.as_deref().map(parse_nanos);
        let silence = Silence {
            id: prior.map_or_else(|| SilenceId(Uuid::new_v4()), |prior| prior.id),
            revision: prior.map_or(1, |prior| prior.revision + 1),
            scope: request.scope.clone(),
            reason: request.reason.trim().to_owned(),
            starts_at_unix_nano: starts_at.transpose()?.unwrap_or(now),
            ends_at_unix_nano: parse_nanos(&request.ends_at_unix_nano)?,
            created_at_unix_nano: prior.map_or(now, |prior| prior.created_at_unix_nano),
            updated_at_unix_nano: now,
        };
        silence.validate(now)?;
        require_live_monitors(alert_store, &silence.scope, prior.map(|prior| &prior.scope)).await?;
        Ok(silence)
    }
}

/// Commit `mutation` once, however often its command is sent.
async fn mutate(
    state: &AppState,
    headers: &HeaderMap,
    mutation: Mutation,
) -> Result<SilenceView, ApiError> {
    let command_id = require_idempotency(headers)?;
    let request_sha256 = sha256_hex(&canonical_json(&mutation).map_err(AlertStoreError::from)?);
    let alert_store = AlertStore::new(state.store.as_ref());
    for _ in 0..COMMIT_ATTEMPTS {
        let (mut set, version) = alert_store.read_silences().await?;
        let now = unix_nanos_now();
        // Recorded by an earlier try, here or in a request that is repeated.
        let change = match alert_store.read_silence_change(command_id).await? {
            Some(change) if change.request_sha256 != request_sha256 => {
                return Err(ApiError::Conflict)
            }
            Some(change) => change,
            None => SilenceChange {
                schema_version: SILENCE_SCHEMA_VERSION,
                command_id: command_id.to_owned(),
                request_sha256: request_sha256.clone(),
                silence: mutation.silence(&alert_store, &set, now).await?,
            },
        };
        match set.get(change.silence.id) {
            Some(current) if *current == change.silence => {
                return Ok(SilenceView::new(change.silence, now));
            }
            // Another change took this revision, or came after it. Either way
            // what was asked for is not what holds now.
            Some(current) if current.revision >= change.silence.revision => {
                return Err(ApiError::Conflict);
            }
            _ => {}
        }
        set.apply(change.silence.clone(), now)?;
        match alert_store.commit_silence(&change, &set, version).await {
            Ok(()) => {
                state.db.lock().await.reschedule_held(&set, now)?;
                return Ok(SilenceView::new(change.silence, now));
            }
            // Another silence was changed, or this command is running twice.
            Err(AlertStoreError::Conflict { .. } | AlertStoreError::Collision { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(ApiError::Conflict)
}

impl From<SilenceError> for ApiError {
    fn from(error: SilenceError) -> Self {
        match error {
            SilenceError::Conflict => Self::Conflict,
            error => Self::BadRequest(error.to_string()),
        }
    }
}

/// Reject monitors that do not exist, reading their durable heads because one
/// saved through a peer may not be projected here yet. Those the silence
/// already names stay: a monitor deleted since must not block an edit.
async fn require_live_monitors(
    alert_store: &AlertStore<'_>,
    scope: &SilenceScope,
    prior: Option<&SilenceScope>,
) -> Result<(), ApiError> {
    let SilenceScope::Monitors { ids } = scope else {
        return Ok(());
    };
    let known = match prior {
        Some(SilenceScope::Monitors { ids }) => ids.as_slice(),
        _ => &[],
    };
    let added: Vec<MonitorId> = ids
        .iter()
        .filter(|id| !known.contains(id))
        .copied()
        .collect();
    futures::stream::iter(added)
        .map(|id| async move {
            match alert_store.read_rule_head(id).await {
                Ok(head) if !head.value.deleted => Ok(()),
                Ok(_) | Err(AlertStoreError::Missing { .. }) => Err(ApiError::BadRequest(format!(
                    "monitor {id} does not exist or was deleted"
                ))),
                Err(error) => Err(error.into()),
            }
        })
        .buffer_unordered(CONCURRENT_MONITOR_READS)
        .try_collect::<()>()
        .await
}

fn parse_nanos(value: &str) -> Result<u64, ApiError> {
    // SQLite and the records after it hold signed 64-bit times.
    value
        .parse()
        .ok()
        .filter(|nanos| i64::try_from(*nanos).is_ok())
        .ok_or_else(|| ApiError::BadRequest("times are Unix nanoseconds as strings".into()))
}

fn parse_id(value: &str) -> Result<SilenceId, ApiError> {
    Uuid::from_str(value)
        .map(SilenceId)
        .map_err(|_| ApiError::BadRequest("invalid silence ID".into()))
}
