//! Read-only view of notification deliveries, served from the local projection.

use axum::{
    extract::{Path, Query, State},
    routing::get,
    Json, Router,
};
use scry_alert::{
    DeliveryCursor, DeliveryFilter, DeliveryOutcome, DeliveryResult, DeliveryStatus,
    DeliverySummary, MonitorId, NotificationKind, NotificationTargetId,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ApiError, AppState};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/notification-deliveries", get(list))
        .route("/v1/notification-deliveries/summary", get(summary))
        .route("/v1/notification-deliveries/{event_id}", get(detail))
}

/// At most one of `monitor`, `target`, and `status` may be given: each has its
/// own index, and a combination would scan.
#[derive(Deserialize)]
struct DeliveryQuery {
    monitor: Option<Uuid>,
    target: Option<Uuid>,
    status: Option<DeliveryStatus>,
    after: Option<String>,
    limit: Option<usize>,
}

impl DeliveryQuery {
    fn filter(&self) -> Result<DeliveryFilter, ApiError> {
        match (self.monitor, self.target, self.status) {
            (None, None, None) => Ok(DeliveryFilter::All),
            (Some(id), None, None) => Ok(DeliveryFilter::Monitor(MonitorId(id))),
            (None, Some(id), None) => Ok(DeliveryFilter::Target(NotificationTargetId(id))),
            (None, None, Some(status)) => Ok(DeliveryFilter::Status(status)),
            _ => Err(ApiError::BadRequest(
                "filter by one of monitor, target, or status".into(),
            )),
        }
    }
}

#[derive(Serialize)]
struct DeliveryList {
    deliveries: Vec<DeliveryView>,
    next: Option<String>,
}

/// Nanosecond times and sequences are strings, like everywhere in this API:
/// they exceed what a JavaScript number holds exactly.
#[derive(Serialize)]
struct DeliveryView {
    event_id: Uuid,
    monitor_id: MonitorId,
    monitor_name: String,
    target_id: NotificationTargetId,
    target_name: Option<String>,
    transition: NotificationKind,
    transition_sequence: String,
    status: DeliveryStatus,
    paused: bool,
    blocked: bool,
    /// A silence covers it; `next_attempt_at_unix_nano` is when that ends.
    held: bool,
    attempt_count: usize,
    created_at_unix_nano: String,
    /// `None` while held: a silence does not use up the delivery window.
    expires_at_unix_nano: Option<String>,
    next_attempt_at_unix_nano: Option<String>,
    last_result_at_unix_nano: Option<String>,
    last_http_status: Option<u16>,
    last_error_class: Option<String>,
}

impl From<DeliverySummary> for DeliveryView {
    fn from(value: DeliverySummary) -> Self {
        let DeliverySummary {
            event,
            state,
            paused,
            blocked,
            target_name,
        } = value;
        Self {
            event_id: event.event_id,
            monitor_id: event.monitor_id,
            monitor_name: event.monitor_name,
            target_id: event.target_id,
            target_name,
            transition: event.kind,
            transition_sequence: event.transition_sequence.to_string(),
            status: state.status,
            paused,
            blocked,
            held: state.held,
            attempt_count: state.attempt_count,
            created_at_unix_nano: event.created_at_unix_nano.to_string(),
            expires_at_unix_nano: state.expires_at().map(|at| at.to_string()),
            next_attempt_at_unix_nano: state.next_attempt_at_unix_nano.map(|at| at.to_string()),
            last_result_at_unix_nano: state.last_result_at_unix_nano.map(|at| at.to_string()),
            last_http_status: state.last_http_status,
            last_error_class: state.last_error_class,
        }
    }
}

#[derive(Serialize)]
struct DeliveryDetail {
    delivery: DeliveryView,
    /// Oldest first. Those that are not attempts explain why nothing was sent.
    results: Vec<ResultView>,
}

#[derive(Serialize)]
struct ResultView {
    attempt_id: Uuid,
    outcome: DeliveryOutcome,
    http_status: Option<u16>,
    error_class: Option<String>,
    started_at_unix_nano: String,
    finished_at_unix_nano: String,
}

impl From<DeliveryResult> for ResultView {
    fn from(value: DeliveryResult) -> Self {
        Self {
            attempt_id: value.attempt_id,
            outcome: value.outcome,
            http_status: value.http_status,
            error_class: value.error_class,
            started_at_unix_nano: value.started_at_unix_nano.to_string(),
            finished_at_unix_nano: value.finished_at_unix_nano.to_string(),
        }
    }
}

#[derive(Serialize)]
struct DeliveryCounts {
    counts: Vec<CountView>,
}

#[derive(Serialize)]
struct CountView {
    status: DeliveryStatus,
    count: u64,
    oldest_created_at_unix_nano: String,
}

async fn list(
    State(state): State<AppState>,
    Query(query): Query<DeliveryQuery>,
) -> Result<Json<DeliveryList>, ApiError> {
    let filter = query.filter()?;
    let after = query.after.as_deref().map(parse_cursor).transpose()?;
    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let rows = state
        .db
        .lock()
        .await
        .list_deliveries(filter, after, limit)?;
    let next = (rows.len() == limit)
        .then(|| rows.last())
        .flatten()
        .map(|row| format!("{}.{}", row.event.created_at_unix_nano, row.event.event_id));
    Ok(Json(DeliveryList {
        deliveries: rows.into_iter().map(Into::into).collect(),
        next,
    }))
}

async fn summary(State(state): State<AppState>) -> Result<Json<DeliveryCounts>, ApiError> {
    let counts = state.db.lock().await.delivery_counts()?;
    Ok(Json(DeliveryCounts {
        counts: counts
            .into_iter()
            .map(|count| CountView {
                status: count.status,
                count: count.count,
                oldest_created_at_unix_nano: count.oldest_created_at_unix_nano.to_string(),
            })
            .collect(),
    }))
}

async fn detail(
    State(state): State<AppState>,
    Path(event_id): Path<Uuid>,
) -> Result<Json<DeliveryDetail>, ApiError> {
    let db = state.db.lock().await;
    let delivery = db.get_delivery(event_id)?.ok_or(ApiError::NotFound)?;
    let results = db.delivery_results(event_id)?;
    Ok(Json(DeliveryDetail {
        delivery: delivery.into(),
        results: results.into_iter().map(Into::into).collect(),
    }))
}

fn parse_cursor(value: &str) -> Result<DeliveryCursor, ApiError> {
    value
        .split_once('.')
        .and_then(|(created_at, event_id)| {
            Some(DeliveryCursor {
                created_at_unix_nano: created_at.parse().ok()?,
                event_id: event_id.parse().ok()?,
            })
        })
        .ok_or_else(|| ApiError::BadRequest("invalid page cursor".into()))
}
