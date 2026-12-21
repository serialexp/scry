use std::{
    collections::HashSet,
    net::IpAddr,
    str::FromStr,
    time::{Duration, Instant},
};

use axum::{
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode},
    routing::{get as route_get, post},
    Json, Router,
};
use futures::TryStreamExt;
use hmac::{Hmac, Mac};
use object_store::{path::Path as ObjectPath, ObjectStore};
use scry_alert::{
    canonical_json, is_reserved_header, sha256_hex, AlertStore, AlertStoreError,
    BuiltInTargetFormat, CompiledJsonTemplate, DeliveryOutcome, LogicalSecretId,
    NotificationTarget, NotificationTargetId, NotificationTargetKind, NotificationTargetProjection,
    SecretBinding, SecretGenerationRecord, SecretHead, SecretKey, SecretKeyring, TargetFormat,
    TargetHeader, TargetMutationKind, TargetMutationReceipt, TargetTombstone, TemplateValues,
    ALERT_RECORD_SCHEMA_VERSION, MAX_ENDPOINT_BYTES, MAX_HEADERS, MAX_HEADER_BYTES,
    MAX_SECRET_BYTES, MAX_TARGET_NAME_BYTES, MAX_TIMEOUT_MILLIS,
};
use scry_cluster::{LeaseGuard, LeaseProvider};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use url::Url;
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    leases::Lease,
    require_idempotency,
    transport::{is_public, WebhookRequest},
    ApiError, AppState, PageQuery,
};

pub const CURRENT_KEY_ENV: &str = "SCRY_ALERTD_TARGET_KEY_CURRENT";
pub const PREVIOUS_KEY_ENV: &str = "SCRY_ALERTD_TARGET_KEY_PREVIOUS";
const MAX_TARGETS: usize = 10_000;
const MAX_SECRET_LINEAGE: usize = 10_000;

type HmacSha256 = Hmac<Sha256>;

pub fn load_keyring() -> anyhow::Result<SecretKeyring> {
    let current = std::env::var(CURRENT_KEY_ENV)
        .map_err(|_| anyhow::anyhow!("{CURRENT_KEY_ENV} must be set"))?;
    let previous = std::env::var(PREVIOUS_KEY_ENV).ok();
    parse_keyring(&current, previous.as_deref())
}

fn parse_key(value: &str) -> anyhow::Result<(String, SecretKey)> {
    let (id, encoded) = value
        .split_once(':')
        .ok_or_else(|| anyhow::anyhow!("target key must be <id>:<base64url32>"))?;
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        anyhow::bail!("target key id is invalid");
    }
    Ok((id.to_owned(), SecretKey::parse_base64url(encoded)?))
}

pub fn parse_keyring(current: &str, previous: Option<&str>) -> anyhow::Result<SecretKeyring> {
    let (current_id, current_key) = parse_key(current)?;
    let previous = previous.map(parse_key).transpose()?;
    if previous.as_ref().is_some_and(|(id, _)| id == &current_id) {
        anyhow::bail!("current and previous target key IDs must differ");
    }
    Ok(SecretKeyring::new(current_id, current_key, previous))
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/notification-targets", route_get(list).post(create))
        .route("/v1/notification-targets/validate", post(validate))
        .route(
            "/v1/notification-targets/{id}",
            route_get(get).put(update).delete(delete),
        )
        .route("/v1/notification-targets/{id}/preview", post(preview))
        .route("/v1/notification-targets/{id}/test", post(test_send))
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct TargetWrite {
    schema_version: u32,
    name: String,
    enabled: bool,
    kind: KindDto,
    timeout_ms: u32,
    headers: Vec<TargetHeader>,
    format: FormatDto,
    secret: SecretAction,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum KindDto {
    Webhook { url: String },
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum FormatDto {
    Builtin { format_id: FormatId },
    CustomJson { template: String },
}
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum FormatId {
    GenericJson,
    SlackCompatible,
    CrossNotifier,
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum SecretAction {
    Set { value: Zeroizing<String> },
    Unchanged,
    Clear,
}

#[derive(Serialize)]
struct SecretFreeRequest<'a> {
    schema_version: u32,
    name: &'a str,
    enabled: bool,
    kind: &'a KindDto,
    timeout_ms: u32,
    headers: &'a [TargetHeader],
    format: &'a FormatDto,
    secret_action: &'static str,
}

fn secret_free_request(write: &TargetWrite) -> SecretFreeRequest<'_> {
    SecretFreeRequest {
        schema_version: write.schema_version,
        name: &write.name,
        enabled: write.enabled,
        kind: &write.kind,
        timeout_ms: write.timeout_ms,
        headers: &write.headers,
        format: &write.format,
        secret_action: match &write.secret {
            SecretAction::Set { .. } => "set",
            SecretAction::Unchanged => "unchanged",
            SecretAction::Clear => "clear",
        },
    }
}
#[derive(Serialize)]
struct TargetView {
    schema_version: u32,
    id: String,
    revision: String,
    name: String,
    enabled: bool,
    kind: KindDto,
    timeout_ms: u32,
    headers: Vec<TargetHeader>,
    format: FormatDto,
    secret_configured: bool,
    created_at_unix_nano: String,
    updated_at_unix_nano: String,
}
#[derive(Serialize)]
struct TargetList {
    targets: Vec<TargetView>,
    next: Option<String>,
}
#[derive(Serialize)]
struct Preview {
    content_type: &'static str,
    body: String,
    body_sha256: String,
}
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct TestIntent {
    schema_version: u32,
    event_id: String,
    target_id: String,
    target_revision: u64,
    body_sha256: String,
    created_at_unix_nano: u64,
}

#[derive(Debug, Deserialize, Serialize)]
struct TestResult {
    event_id: String,
    outcome: String,
    http_status: Option<u16>,
    error_class: Option<String>,
    duration_ms: u64,
}

impl TargetView {
    fn from_projection(target: &NotificationTargetProjection) -> Self {
        let (url, headers) = match &target.kind {
            NotificationTargetKind::GenericWebhook { url, headers } => {
                (url.clone(), headers.clone())
            }
            NotificationTargetKind::SlackWebhook => (String::new(), Vec::new()),
        };
        let format = format_view(&target.format);
        Self {
            schema_version: 1,
            id: target.id.to_string(),
            revision: target.revision.to_string(),
            name: target.name.clone(),
            enabled: target.enabled,
            kind: KindDto::Webhook { url },
            timeout_ms: target.timeout_millis,
            headers,
            format,
            secret_configured: target.has_secret,
            created_at_unix_nano: target.created_at_unix_nano.to_string(),
            updated_at_unix_nano: target.updated_at_unix_nano.to_string(),
        }
    }

    fn from_target(target: &NotificationTarget) -> Self {
        let (url, headers) = match &target.kind {
            NotificationTargetKind::GenericWebhook { url, headers } => {
                (url.clone(), headers.clone())
            }
            NotificationTargetKind::SlackWebhook => (String::new(), Vec::new()),
        };
        let format = format_view(&target.format);
        Self {
            schema_version: 1,
            id: target.id.to_string(),
            revision: target.revision.to_string(),
            name: target.name.clone(),
            enabled: target.enabled,
            kind: KindDto::Webhook { url },
            timeout_ms: target.timeout_millis,
            headers,
            format,
            secret_configured: target.secret_generation > 0,
            created_at_unix_nano: target.created_at_unix_nano.to_string(),
            updated_at_unix_nano: target.updated_at_unix_nano.to_string(),
        }
    }
}

fn format_view(format: &TargetFormat) -> FormatDto {
    match format {
        TargetFormat::BuiltIn { format } => FormatDto::Builtin {
            format_id: match format {
                BuiltInTargetFormat::GenericJson => FormatId::GenericJson,
                BuiltInTargetFormat::Slack => FormatId::SlackCompatible,
                BuiltInTargetFormat::CrossNotifier => FormatId::CrossNotifier,
            },
        },
        TargetFormat::CustomJson { template } => FormatDto::CustomJson {
            template: serde_json::to_string(template.ast()).expect("JSON value serializes"),
        },
    }
}

fn target_id(value: &str) -> Result<NotificationTargetId, ApiError> {
    Uuid::parse_str(value)
        .map(NotificationTargetId)
        .map_err(|_| ApiError::BadRequest("invalid notification target ID".into()))
}
fn expected_revision(headers: &HeaderMap) -> Result<u64, ApiError> {
    headers
        .get(header::IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim_matches('"').parse().ok())
        .ok_or_else(|| ApiError::BadRequest("If-Match revision is required".into()))
}
fn now() -> u64 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_default()
        .max(0) as u64
}

fn command_uuid(command: &str, domain: &[u8]) -> Uuid {
    use sha2::Digest;
    let mut digest = Sha256::new();
    digest.update(domain);
    digest.update(command.as_bytes());
    let hash = digest.finalize();
    let mut bytes = [0_u8; 16];
    bytes.copy_from_slice(&hash[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}

fn validate_write(
    write: &TargetWrite,
    creating: bool,
) -> Result<(NotificationTargetKind, TargetFormat), ApiError> {
    if write.schema_version != 1 {
        return Err(ApiError::BadRequest(
            "unsupported notification target schema version".into(),
        ));
    }
    if write.name.is_empty() || write.name.len() > MAX_TARGET_NAME_BYTES {
        return Err(ApiError::BadRequest(
            "notification target name is invalid".into(),
        ));
    }
    if write.timeout_ms == 0 || write.timeout_ms > MAX_TIMEOUT_MILLIS {
        return Err(ApiError::BadRequest(
            "notification target timeout is invalid".into(),
        ));
    }
    if creating && !matches!(write.secret, SecretAction::Set { .. }) {
        return Err(ApiError::BadRequest(
            "new notification target requires a signing secret".into(),
        ));
    }
    if write.enabled && matches!(write.secret, SecretAction::Clear) {
        return Err(ApiError::BadRequest(
            "enabled notification target requires a signing secret".into(),
        ));
    }
    let KindDto::Webhook { url } = &write.kind;
    validate_url(url)?;
    validate_headers(&write.headers)?;
    if let SecretAction::Set { value } = &write.secret {
        if value.is_empty() || value.len() > MAX_SECRET_BYTES {
            return Err(ApiError::BadRequest(format!(
                "signing secret must contain between 1 and {MAX_SECRET_BYTES} bytes"
            )));
        }
    }
    let format = match &write.format {
        FormatDto::Builtin { format_id } => TargetFormat::BuiltIn {
            format: match format_id {
                FormatId::GenericJson => BuiltInTargetFormat::GenericJson,
                FormatId::SlackCompatible => BuiltInTargetFormat::Slack,
                FormatId::CrossNotifier => BuiltInTargetFormat::CrossNotifier,
            },
        },
        FormatDto::CustomJson { template } => TargetFormat::CustomJson {
            template: CompiledJsonTemplate::compile(template)
                .map_err(|e| ApiError::BadRequest(e.to_string()))?,
        },
    };
    Ok((
        NotificationTargetKind::GenericWebhook {
            url: url.clone(),
            headers: write.headers.clone(),
        },
        format,
    ))
}

fn validate_url(value: &str) -> Result<(), ApiError> {
    if value.len() > MAX_ENDPOINT_BYTES {
        return Err(ApiError::BadRequest("webhook URL is too long".into()));
    }
    let url =
        Url::parse(value).map_err(|_| ApiError::BadRequest("webhook URL is invalid".into()))?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || url.username() != ""
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err(ApiError::BadRequest(
            "webhook URL must be absolute HTTPS without userinfo or fragment".into(),
        ));
    }
    if let Some(host) = url.host_str() {
        if let Ok(ip) = IpAddr::from_str(host.trim_matches(['[', ']'])) {
            if !is_public(ip) {
                return Err(ApiError::BadRequest(
                    "webhook endpoint is not a public address".into(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_headers(headers: &[TargetHeader]) -> Result<(), ApiError> {
    if headers.len() > MAX_HEADERS
        || headers
            .iter()
            .any(|header| header.name.len() + header.value.len() > MAX_HEADER_BYTES)
    {
        return Err(ApiError::BadRequest("webhook headers exceed bounds".into()));
    }
    for item in headers {
        let name = HeaderName::from_bytes(item.name.as_bytes())
            .map_err(|_| ApiError::BadRequest("invalid header name".into()))?;
        HeaderValue::from_str(&item.value)
            .map_err(|_| ApiError::BadRequest("invalid header value".into()))?;
        // The same list `NotificationTarget::validate` enforces on stored
        // records, so API validation and projection loading cannot disagree.
        if is_reserved_header(name.as_str()) {
            return Err(ApiError::BadRequest(format!(
                "webhook header `{}` is reserved",
                name.as_str()
            )));
        }
    }
    Ok(())
}

async fn list(
    State(state): State<AppState>,
    Query(page): Query<PageQuery>,
) -> Result<Json<TargetList>, ApiError> {
    let after = page.after.as_deref().map(target_id).transpose()?;
    let limit = page.limit.unwrap_or(100).clamp(1, 500);
    let rows = state
        .db
        .lock()
        .await
        .list_notification_targets(after, limit)?;
    let next = (rows.len() == limit)
        .then(|| rows.last().map(|v| v.id.to_string()))
        .flatten();
    let targets = rows.iter().map(TargetView::from_projection).collect();
    Ok(Json(TargetList { targets, next }))
}
async fn get(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<TargetView>, ApiError> {
    let id = target_id(&id)?;
    let target = AlertStore::new(state.store.as_ref())
        .read_target(id)
        .await
        .map_err(map_missing)?
        .value;
    Ok(Json(TargetView::from_target(&target)))
}
async fn validate(Json(write): Json<TargetWrite>) -> Result<StatusCode, ApiError> {
    validate_write(&write, false)?;
    Ok(StatusCode::NO_CONTENT)
}

async fn create(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(write): Json<TargetWrite>,
) -> Result<(StatusCode, Json<TargetView>), ApiError> {
    let command = require_idempotency(&headers)?;
    let view = persist(&state, None, 0, command, write, TargetMutationKind::Create).await?;
    Ok((StatusCode::CREATED, Json(view)))
}
async fn update(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(write): Json<TargetWrite>,
) -> Result<Json<TargetView>, ApiError> {
    let command = require_idempotency(&headers)?;
    let id = target_id(&id)?;
    let expected = expected_revision(&headers)?;
    persist(
        &state,
        Some(id),
        expected,
        command,
        write,
        TargetMutationKind::Update,
    )
    .await
    .map(Json)
}

async fn persist(
    state: &AppState,
    requested_id: Option<NotificationTargetId>,
    expected: u64,
    command: &str,
    write: TargetWrite,
    kind: TargetMutationKind,
) -> Result<TargetView, ApiError> {
    let _mutation = state
        .target_mutations
        .try_acquire()
        .map_err(|_| ApiError::Overloaded)?;
    let (target_kind, format) = validate_write(&write, requested_id.is_none())?;
    let request_sha256 = sha256_hex(
        &canonical_json(&secret_free_request(&write))
            .map_err(|e| ApiError::BadRequest(e.to_string()))?,
    );
    let store = AlertStore::new(state.store.as_ref());
    let staged = store
        .read_target_mutation(command)
        .await
        .map_err(ApiError::Store)?;
    let (target, expected_head) = if let Some(receipt) = staged {
        if receipt.request_sha256 != request_sha256
            || receipt.kind != kind
            || requested_id.is_some_and(|id| id != receipt.target_id)
        {
            return Err(ApiError::Conflict);
        }
        let candidate = receipt.candidate;
        let expected_head = match store.read_target_head(candidate.id).await {
            Ok(head) if !head.value.deleted && head.value.revision + 1 == candidate.revision => {
                Some(head.version)
            }
            // This command already published: the head names its revision.
            Ok(head)
                if !head.value.deleted
                    && head.value.revision == candidate.revision
                    && head.value.revision_key
                        == scry_alert::target_revision_key(
                            candidate.id,
                            candidate.revision,
                            command,
                        ) =>
            {
                None
            }
            Err(AlertStoreError::Missing { .. }) if candidate.revision == 1 => None,
            Err(error) if error.is_transient() => return Err(ApiError::Store(error)),
            _ => return Err(ApiError::Conflict),
        };
        (candidate, expected_head)
    } else {
        let id = requested_id
            .unwrap_or_else(|| NotificationTargetId(command_uuid(command, b"notification-target")));
        let (revision, created_at, old_logical, old_generation, head_version) =
            if requested_id.is_some() {
                let head = store.read_target_head(id).await.map_err(map_missing)?;
                if head.value.deleted || head.value.revision != expected {
                    return Err(ApiError::Conflict);
                }
                let current = store.read_target(id).await.map_err(map_missing)?.value;
                (
                    expected + 1,
                    current.created_at_unix_nano,
                    current.logical_secret_id,
                    current.secret_generation,
                    Some(head.version),
                )
            } else {
                if expected != 0 {
                    return Err(ApiError::Conflict);
                }
                if state.db.lock().await.notification_target_count()? >= MAX_TARGETS {
                    return Err(ApiError::BadRequest(format!(
                        "notification target limit of {MAX_TARGETS} reached"
                    )));
                }
                (1, now(), LogicalSecretId(Uuid::nil()), 0, None)
            };
        let (logical, generation) = match &write.secret {
            SecretAction::Set { .. } => (
                LogicalSecretId(command_uuid(command, b"notification-target-secret")),
                1,
            ),
            SecretAction::Unchanged => (old_logical, old_generation),
            SecretAction::Clear => (LogicalSecretId(Uuid::nil()), 0),
        };
        if write.enabled && generation == 0 {
            return Err(ApiError::BadRequest(
                "enabled notification target requires a signing secret".into(),
            ));
        }
        let candidate = NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id,
            revision,
            name: write.name.clone(),
            enabled: write.enabled,
            kind: target_kind,
            format,
            timeout_millis: write.timeout_ms,
            logical_secret_id: logical,
            secret_generation: generation,
            created_at_unix_nano: created_at,
            updated_at_unix_nano: now(),
        };
        candidate
            .validate()
            .map_err(|e| ApiError::BadRequest(e.to_string()))?;
        (candidate, head_version)
    };
    if let SecretAction::Set { value } = &write.secret {
        commit_secret(
            state,
            target.id,
            target.logical_secret_id,
            target.secret_generation,
            value.as_bytes(),
        )
        .await?;
    }
    store
        .record_target_mutation(&TargetMutationReceipt {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            command_id: command.into(),
            kind,
            target_id: target.id,
            revision: target.revision,
            request_sha256,
            candidate: target.clone(),
        })
        .await
        .map_err(ApiError::Store)?;
    store
        .create_target_revision(&target, command, expected_head)
        .await
        .map_err(ApiError::Store)?;
    state.db.lock().await.fold_notification_target(&target)?;
    Ok(TargetView::from_target(&target))
}

async fn commit_secret(
    state: &AppState,
    id: NotificationTargetId,
    logical: LogicalSecretId,
    generation: u64,
    plaintext: &[u8],
) -> Result<(), ApiError> {
    let binding = SecretBinding {
        deployment_id: &state.deployment_id,
        target_id: id,
        logical_secret_id: logical,
        generation,
    };
    let alert_store = AlertStore::new(state.store.as_ref());
    let existing = match alert_store
        .read_secret_generation(id, logical, generation)
        .await
    {
        Ok(existing) => Some(existing),
        Err(AlertStoreError::Missing { .. }) => None,
        Err(error) => return Err(ApiError::Store(error)),
    };
    if let Some(existing) = existing {
        // The generation is keyed by this command; failing to decrypt it is a
        // server keyring problem, not a client conflict.
        let decrypted = state
            .keyring
            .decrypt(&binding, &existing.value.envelope)
            .map_err(|_| undecryptable_secret())?;
        if decrypted.as_slice() != plaintext || existing.value.rotation_of_generation.is_some() {
            return Err(ApiError::Conflict);
        }
        let head = alert_store
            .read_secret_head(id, logical)
            .await
            .map_err(ApiError::Store)?;
        if let Some(head) = head {
            if head.value.generation < generation {
                return Err(ApiError::Conflict);
            }
            if head.value.generation == generation {
                return Ok(());
            }
            let latest = resolve_secret_lineage(
                &alert_store,
                &state.deployment_id,
                id,
                logical,
                generation,
                &head.value,
            )
            .await
            .map_err(ApiError::Store)?;
            state
                .keyring
                .decrypt(
                    &SecretBinding {
                        deployment_id: &state.deployment_id,
                        target_id: id,
                        logical_secret_id: logical,
                        generation: latest.generation,
                    },
                    &latest.envelope,
                )
                .map_err(|_| undecryptable_secret())?;
            return Ok(());
        }
        let timestamp = now();
        return alert_store
            .commit_secret_generation(
                &existing.value,
                &SecretHead {
                    schema_version: ALERT_RECORD_SCHEMA_VERSION,
                    deployment_id: state.deployment_id.clone(),
                    target_id: id,
                    logical_secret_id: logical,
                    generation,
                    generation_key: scry_alert::secret_generation_key(id, logical, generation),
                    updated_at_unix_nano: timestamp,
                },
                None,
            )
            .await
            .map_err(ApiError::Store);
    }
    let envelope = state
        .keyring
        .encrypt(&binding, plaintext)
        .map_err(|error| ApiError::Internal(format!("encrypting target secret: {error}")))?;
    let timestamp = now();
    let record = SecretGenerationRecord {
        schema_version: ALERT_RECORD_SCHEMA_VERSION,
        deployment_id: state.deployment_id.clone(),
        target_id: id,
        logical_secret_id: logical,
        generation,
        envelope,
        rotation_of_generation: None,
        created_at_unix_nano: timestamp,
    };
    let head = SecretHead {
        schema_version: ALERT_RECORD_SCHEMA_VERSION,
        deployment_id: state.deployment_id.clone(),
        target_id: id,
        logical_secret_id: logical,
        generation,
        generation_key: scry_alert::secret_generation_key(id, logical, generation),
        updated_at_unix_nano: timestamp,
    };
    let alert_store = AlertStore::new(state.store.as_ref());
    let previous = alert_store
        .read_secret_head(id, logical)
        .await
        .map_err(ApiError::Store)?;
    alert_store
        .commit_secret_generation(&record, &head, previous.map(|v| v.version))
        .await
        .map_err(ApiError::Store)
}

async fn delete(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let command = require_idempotency(&headers)?;
    let id = target_id(&id)?;
    let expected = expected_revision(&headers)?;
    let store = AlertStore::new(state.store.as_ref());
    if let Some(old) = store
        .read_target_tombstone(id, command)
        .await
        .map_err(ApiError::Store)?
    {
        if old.revision != expected {
            return Err(ApiError::Conflict);
        }
        let head = store.read_target_head(id).await.map_err(map_missing)?;
        if head.value.deleted
            && head.value.tombstone_key.as_deref()
                == Some(scry_alert::target_tombstone_key(id, command).as_str())
        {
            state.db.lock().await.tombstone_notification_target(
                id,
                old.revision,
                old.deleted_at_unix_nano,
            )?;
            return Ok(StatusCode::NO_CONTENT);
        }
        if head.value.deleted || head.value.revision != expected {
            return Err(ApiError::Conflict);
        }
        store
            .tombstone_target(&old, head.version)
            .await
            .map_err(ApiError::Store)?;
        state.db.lock().await.tombstone_notification_target(
            id,
            old.revision,
            old.deleted_at_unix_nano,
        )?;
        return Ok(StatusCode::NO_CONTENT);
    }
    let head = store.read_target_head(id).await.map_err(map_missing)?;
    if head.value.deleted || head.value.revision != expected {
        return Err(ApiError::Conflict);
    }
    let tombstone = TargetTombstone {
        schema_version: ALERT_RECORD_SCHEMA_VERSION,
        target_id: id,
        revision: expected,
        command_id: command.into(),
        deleted_at_unix_nano: now(),
    };
    store
        .tombstone_target(&tombstone, head.version)
        .await
        .map_err(ApiError::Store)?;
    state.db.lock().await.tombstone_notification_target(
        id,
        tombstone.revision,
        tombstone.deleted_at_unix_nano,
    )?;
    Ok(StatusCode::NO_CONTENT)
}

fn render(target: &NotificationTarget, event_id: &str) -> Result<Vec<u8>, ApiError> {
    target
        .format
        .render(TemplateValues {
            event_id,
            notification_id: event_id,
            transition: "test",
            monitor_name: "Notification target test",
            status: "firing",
            value: "",
            scry_url: "",
        })
        .map_err(|error| ApiError::BadRequest(error.to_string()))
}

async fn checked_target(
    state: &AppState,
    headers: &HeaderMap,
    id: &str,
) -> Result<NotificationTarget, ApiError> {
    let id = target_id(id)?;
    let expected = expected_revision(headers)?;
    let target = AlertStore::new(state.store.as_ref())
        .read_target(id)
        .await
        .map_err(map_missing)?
        .value;
    if target.revision != expected {
        return Err(ApiError::Conflict);
    }
    Ok(target)
}
async fn preview(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<Preview>, ApiError> {
    let target = checked_target(&state, &headers, &id).await?;
    let body = render(&target, "preview")?;
    Ok(Json(Preview {
        content_type: "application/json",
        body: String::from_utf8(body.clone()).expect("renderer emits JSON UTF-8"),
        body_sha256: sha256_hex(&body),
    }))
}

async fn test_send(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<TestResult>, ApiError> {
    let command = require_idempotency(&headers)?;
    let target = checked_target(&state, &headers, &id).await?;
    if target.secret_generation == 0 {
        return Err(ApiError::BadRequest(
            "notification target has no signing secret".into(),
        ));
    }
    let event_id = format!(
        "test-{}",
        command_uuid(command, b"notification-target-test")
    );
    let body = render(&target, &event_id)?;
    let body_sha256 = sha256_hex(&body);
    let intent = stage_test_intent(
        state.store.as_ref(),
        TestIntent {
            schema_version: 1,
            event_id: event_id.clone(),
            target_id: target.id.to_string(),
            target_revision: target.revision,
            body_sha256: body_sha256.clone(),
            created_at_unix_nano: now(),
        },
    )
    .await?;
    if intent.target_id != target.id.to_string()
        || intent.target_revision != target.revision
        || intent.body_sha256 != body_sha256
    {
        return Err(ApiError::Conflict);
    }
    if let Some(existing) = read_test_result(state.store.as_ref(), &event_id).await? {
        return Ok(Json(existing));
    }
    let lease_key = format!("lease/alert/deliver/{event_id}");
    let lease_ttl = Duration::from_millis(u64::from(target.timeout_millis) + 30_000);
    let Some(lease) = state
        .leases
        .try_acquire(&lease_key, lease_ttl)
        .await
        .map_err(|error| ApiError::Unavailable(error.to_string()))?
    else {
        let wait_until =
            Instant::now() + Duration::from_millis(u64::from(target.timeout_millis) + 1_000);
        let mut poll_delay = Duration::from_millis(25);
        const MAX_POLL_DELAY: Duration = Duration::from_secs(1);
        loop {
            if let Some(existing) = read_test_result(state.store.as_ref(), &event_id).await? {
                return Ok(Json(existing));
            }
            let remaining = wait_until.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(ApiError::Overloaded);
            }
            tokio::time::sleep(poll_delay.min(remaining)).await;
            poll_delay = (poll_delay * 2).min(MAX_POLL_DELAY);
        }
    };
    // Every outcome, success or error, releases the lease before returning.
    let outcome = send_under_lease(&state, &lease, &target, &event_id, &body).await;
    lease.release().await;
    outcome.map(Json)
}

async fn send_under_lease(
    state: &AppState,
    lease: &Lease,
    target: &NotificationTarget,
    event_id: &str,
    body: &[u8],
) -> Result<TestResult, ApiError> {
    if let Some(existing) = read_test_result(state.store.as_ref(), event_id).await? {
        return Ok(existing);
    }
    let _send = state
        .test_sends
        .try_acquire()
        .map_err(|_| ApiError::Overloaded)?;
    lease
        .fence()
        .check()
        .map_err(|error| ApiError::Unavailable(error.to_string()))?;
    let secret = read_secret(
        state.store.as_ref(),
        &state.deployment_id,
        &state.keyring,
        target,
    )
    .await?;
    let timestamp = chrono::Utc::now().timestamp().max(0) as u64;
    let signature = sign(&secret, timestamp, event_id, body);
    let started = Instant::now();
    let result = state
        .transport
        .send(WebhookRequest {
            target,
            event_id,
            timestamp,
            body,
            signature: &signature,
        })
        .await;
    let duration_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
    let (outcome, http_status, error_class) = match result {
        Ok(response) => {
            let outcome = DeliveryOutcome::from_http_status(response.status);
            let failed = outcome != DeliveryOutcome::Accepted;
            (
                outcome,
                Some(response.status),
                failed.then_some("http_status"),
            )
        }
        Err(class) => (DeliveryOutcome::RetryableFailure, None, Some(class)),
    };
    let response = TestResult {
        event_id: event_id.to_owned(),
        outcome: outcome.as_str().into(),
        http_status,
        error_class: error_class.map(Into::into),
        duration_ms,
    };
    lease
        .fence()
        .check()
        .map_err(|error| ApiError::Unavailable(error.to_string()))?;
    AlertStore::new(state.store.as_ref())
        .create_record(&test_record_key(event_id, "result"), &response)
        .await
        .map_err(ApiError::Store)?;
    Ok(response)
}

fn test_record_key(event_id: &str, kind: &str) -> String {
    format!("_scry/alerts/v1/test-deliveries/{event_id}/{kind}.json")
}

/// Stage the intent, or return the one an earlier attempt of the same
/// command staged (its creation time differs, so bytes are not compared).
async fn stage_test_intent(
    store: &dyn ObjectStore,
    intent: TestIntent,
) -> Result<TestIntent, ApiError> {
    let alerts = AlertStore::new(store);
    let key = test_record_key(&intent.event_id, "intent");
    if let Some(existing) = alerts.read_record(&key).await.map_err(ApiError::Store)? {
        return Ok(existing);
    }
    match alerts.create_record(&key, &intent).await {
        Ok(()) => Ok(intent),
        Err(AlertStoreError::Collision { .. }) => alerts
            .read_record(&key)
            .await
            .map_err(ApiError::Store)?
            .ok_or(ApiError::Conflict),
        Err(error) => Err(ApiError::Store(error)),
    }
}

async fn read_test_result(
    store: &dyn ObjectStore,
    event_id: &str,
) -> Result<Option<TestResult>, ApiError> {
    AlertStore::new(store)
        .read_record(&test_record_key(event_id, "result"))
        .await
        .map_err(ApiError::Store)
}

/// Why a target's signing secret is unusable.
#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error(transparent)]
    Store(#[from] AlertStoreError),
    #[error("notification target secret cannot be decrypted")]
    Undecryptable,
}

impl From<SecretError> for ApiError {
    fn from(error: SecretError) -> Self {
        match error {
            SecretError::Store(error) => Self::Store(error),
            SecretError::Undecryptable => undecryptable_secret(),
        }
    }
}

fn undecryptable_secret() -> ApiError {
    ApiError::Internal("notification target secret cannot be decrypted".into())
}
async fn resolve_secret_lineage(
    store: &AlertStore<'_>,
    deployment_id: &str,
    target_id: NotificationTargetId,
    logical_id: LogicalSecretId,
    committed_generation: u64,
    head: &SecretHead,
) -> Result<SecretGenerationRecord, scry_alert::AlertStoreError> {
    let corrupt = |message| scry_alert::AlertStoreError::Corrupt {
        path: scry_alert::secret_generation_key(target_id, logical_id, head.generation),
        message,
    };
    if head.deployment_id != deployment_id
        || head.target_id != target_id
        || head.logical_secret_id != logical_id
        || head.generation < committed_generation
        || head.generation_key
            != scry_alert::secret_generation_key(target_id, logical_id, head.generation)
    {
        return Err(corrupt("secret head ownership or generation mismatch"));
    }
    let mut generation = head.generation;
    let mut seen = HashSet::new();
    let mut latest = None;
    for _ in 0..MAX_SECRET_LINEAGE {
        if !seen.insert(generation) {
            return Err(corrupt("secret rotation lineage contains a cycle"));
        }
        let record = store
            .read_secret_generation(target_id, logical_id, generation)
            .await?
            .value;
        if record.deployment_id != deployment_id
            || record.target_id != target_id
            || record.logical_secret_id != logical_id
            || record.generation != generation
        {
            return Err(corrupt("secret generation ownership mismatch"));
        }
        if latest.is_none() {
            latest = Some(record.clone());
        }
        if generation == committed_generation {
            return latest.ok_or_else(|| corrupt("secret rotation lineage is empty"));
        }
        let Some(previous) = record.rotation_of_generation else {
            return Err(corrupt("secret rotation lineage has a gap"));
        };
        if previous >= generation || previous + 1 != generation {
            return Err(corrupt("secret rotation lineage is non-contiguous"));
        }
        generation = previous;
    }
    Err(corrupt("secret rotation lineage exceeds its bound"))
}

/// The latest rotation of the signing secret `target` references.
pub async fn read_secret(
    store: &dyn ObjectStore,
    deployment_id: &str,
    keyring: &SecretKeyring,
    target: &NotificationTarget,
) -> Result<Zeroizing<Vec<u8>>, SecretError> {
    let store = AlertStore::new(store);
    let head = store
        .read_secret_head(target.id, target.logical_secret_id)
        .await?;
    let record = match head {
        Some(head) => {
            resolve_secret_lineage(
                &store,
                deployment_id,
                target.id,
                target.logical_secret_id,
                target.secret_generation,
                &head.value,
            )
            .await?
        }
        None => {
            store
                .read_secret_generation(
                    target.id,
                    target.logical_secret_id,
                    target.secret_generation,
                )
                .await?
                .value
        }
    };
    let binding = SecretBinding {
        deployment_id,
        target_id: target.id,
        logical_secret_id: target.logical_secret_id,
        generation: record.generation,
    };
    keyring
        .decrypt(&binding, &record.envelope)
        .map_err(|_| SecretError::Undecryptable)
}
pub fn sign(secret: &[u8], timestamp: u64, event_id: &str, body: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut mac = HmacSha256::new_from_slice(secret).expect("HMAC accepts arbitrary key lengths");
    let mut prefix = String::with_capacity(32 + event_id.len());
    write!(&mut prefix, "v1\n{timestamp}\n{event_id}\n").expect("String write");
    mac.update(prefix.as_bytes());
    mac.update(body);
    let mut out = String::with_capacity(71);
    out.push_str("v1=");
    for byte in mac.finalize().into_bytes() {
        use std::fmt::Write;
        write!(out, "{byte:02x}").expect("String write");
    }
    out
}

fn map_missing(error: scry_alert::AlertStoreError) -> ApiError {
    match error {
        scry_alert::AlertStoreError::Missing { .. } => ApiError::NotFound,
        other => ApiError::Store(other),
    }
}

/// Outcome of a key-rotation pass.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RotationReport {
    /// Live (non-deleted) target heads examined.
    pub targets: usize,
    /// Distinct secrets those targets reference.
    pub referenced: usize,
    /// Referenced secrets re-encrypted (or that would be, on a dry run).
    pub rotated: usize,
    /// Referenced secrets already under the current key.
    pub current: usize,
    /// Secret heads no live target references (replaced credentials and
    /// deleted targets). They are skipped, never decrypted or failed on;
    /// `None` when they could not be counted.
    pub orphaned: Option<usize>,
    /// Referenced secrets (or unreadable targets) that could not be rotated
    /// or verified, with the reason. Non-empty means some targets cannot
    /// deliver under the current key.
    pub failed: Vec<String>,
}

/// Re-encrypt, under the current key, every secret referenced by a current
/// non-deleted target head. Work is bounded by the target count; orphaned
/// secrets are only counted. A failure on one secret is recorded in the
/// report and does not stop the others.
pub async fn rotate(
    store: &dyn ObjectStore,
    deployment_id: &str,
    keyring: &SecretKeyring,
    dry_run: bool,
) -> anyhow::Result<RotationReport> {
    let alert_store = AlertStore::new(store);
    let mut report = RotationReport::default();
    let mut referenced = std::collections::BTreeSet::new();
    for id in crate::projection::list_target_ids(store).await? {
        let head = match alert_store.read_target_head(id).await {
            Ok(head) => head.value,
            Err(AlertStoreError::Missing { .. }) => continue,
            Err(error) => {
                report.failed.push(format!("target {id}: {error}"));
                continue;
            }
        };
        if head.deleted {
            continue;
        }
        report.targets += 1;
        match alert_store.read_target_revision(&head).await {
            Ok(target) if target.value.secret_generation > 0 => {
                referenced.insert((target.value.id.0, target.value.logical_secret_id.0));
            }
            Ok(_) => {}
            Err(error) => report.failed.push(format!("target {id}: {error}")),
        }
    }
    report.referenced = referenced.len();
    report.orphaned = match count_orphaned_secret_heads(store, &referenced).await {
        Ok(count) => Some(count),
        Err(error) => {
            tracing::warn!(error = %error, "could not count orphaned target secrets");
            None
        }
    };
    for &(target, logical) in &referenced {
        let (id, logical) = (NotificationTargetId(target), LogicalSecretId(logical));
        match rotate_secret(&alert_store, deployment_id, keyring, id, logical, dry_run).await {
            Ok(true) => report.rotated += 1,
            Ok(false) => report.current += 1,
            Err(error) => report
                .failed
                .push(format!("secret {id}/{logical}: {error:#}")),
        }
    }
    if !dry_run {
        for &(target, logical) in &referenced {
            let (id, logical) = (NotificationTargetId(target), LogicalSecretId(logical));
            if let Err(error) = verify_current_key(&alert_store, keyring, id, logical).await {
                report
                    .failed
                    .push(format!("secret {id}/{logical}: {error:#}"));
            }
        }
    }
    Ok(report)
}

/// Stream the secret namespace once, counting heads outside `referenced`.
async fn count_orphaned_secret_heads(
    store: &dyn ObjectStore,
    referenced: &std::collections::BTreeSet<(Uuid, Uuid)>,
) -> anyhow::Result<usize> {
    let prefix = ObjectPath::from("_scry/alerts/v1/target-secrets");
    let mut listed = store.list(Some(&prefix));
    let mut orphaned = 0;
    while let Some(meta) = listed.try_next().await? {
        let mut parts = meta.location.as_ref().rsplit('/');
        let (Some("head.json"), Some(logical), Some(target)) =
            (parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if let (Ok(target), Ok(logical)) = (Uuid::parse_str(target), Uuid::parse_str(logical)) {
            if !referenced.contains(&(target, logical)) {
                orphaned += 1;
            }
        }
    }
    Ok(orphaned)
}

async fn verify_current_key(
    alert_store: &AlertStore<'_>,
    keyring: &SecretKeyring,
    id: NotificationTargetId,
    logical: LogicalSecretId,
) -> anyhow::Result<()> {
    let head = alert_store
        .read_secret_head(id, logical)
        .await?
        .ok_or_else(|| anyhow::anyhow!("secret head disappeared"))?;
    let record = alert_store
        .read_secret_generation(id, logical, head.value.generation)
        .await?
        .value;
    if record.envelope.key_id != keyring.current_key_id() {
        anyhow::bail!("previous-key secret remains after rotation");
    }
    Ok(())
}

/// Rotate one referenced secret; `Ok(true)` if it was (or would be) rotated.
async fn rotate_secret(
    alert_store: &AlertStore<'_>,
    deployment_id: &str,
    keyring: &SecretKeyring,
    id: NotificationTargetId,
    logical: LogicalSecretId,
    dry_run: bool,
) -> anyhow::Result<bool> {
    let Some(old_head) = alert_store.read_secret_head(id, logical).await? else {
        anyhow::bail!("referenced secret has no head");
    };
    let old = alert_store
        .read_secret_generation(id, logical, old_head.value.generation)
        .await?
        .value;
    if old.envelope.key_id == keyring.current_key_id() {
        return Ok(false);
    }
    let old_binding = SecretBinding {
        deployment_id,
        target_id: id,
        logical_secret_id: logical,
        generation: old.generation,
    };
    let plaintext = keyring
        .decrypt(&old_binding, &old.envelope)
        .map_err(|_| anyhow::anyhow!("cannot be decrypted with the configured keys"))?;
    if dry_run {
        return Ok(true);
    }
    let generation = old.generation + 1;
    let binding = SecretBinding {
        deployment_id,
        target_id: id,
        logical_secret_id: logical,
        generation,
    };
    let record = match alert_store
        .read_secret_generation(id, logical, generation)
        .await
    {
        // Resume a rotation that wrote the next generation but crashed before
        // its head CAS: reuse those exact authenticated bytes.
        Ok(existing) => {
            let record = existing.value;
            if record.deployment_id != deployment_id
                || record.target_id != id
                || record.logical_secret_id != logical
                || record.generation != generation
                || record.rotation_of_generation != Some(old.generation)
                || record.envelope.key_id != keyring.current_key_id()
                || keyring.decrypt(&binding, &record.envelope)?.as_slice() != plaintext.as_slice()
            {
                anyhow::bail!("existing next secret generation is not the resumable rotation");
            }
            record
        }
        Err(AlertStoreError::Missing { .. }) => SecretGenerationRecord {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            deployment_id: deployment_id.into(),
            target_id: id,
            logical_secret_id: logical,
            generation,
            envelope: keyring.encrypt(&binding, &plaintext)?,
            rotation_of_generation: Some(old.generation),
            created_at_unix_nano: now(),
        },
        Err(error) => return Err(error.into()),
    };
    let head = SecretHead {
        schema_version: ALERT_RECORD_SCHEMA_VERSION,
        deployment_id: deployment_id.into(),
        target_id: id,
        logical_secret_id: logical,
        generation,
        generation_key: scry_alert::secret_generation_key(id, logical, generation),
        updated_at_unix_nano: record.created_at_unix_nano,
    };
    alert_store
        .commit_secret_generation(&record, &head, Some(old_head.version))
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use std::sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    };

    use async_trait::async_trait;
    use object_store::PutPayload;
    use scry_alert::AlertsDb;

    use super::*;
    use crate::transport::{WebhookResponse, WebhookTransport};

    struct RecordingTransport {
        calls: AtomicUsize,
        timestamp: AtomicU64,
    }

    #[async_trait]
    impl WebhookTransport for RecordingTransport {
        async fn send(&self, request: WebhookRequest<'_>) -> Result<WebhookResponse, &'static str> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.timestamp.store(request.timestamp, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Ok(WebhookResponse {
                status: 204,
                retry_after: None,
            })
        }
    }

    async fn test_send_state() -> (AppState, NotificationTarget, Arc<RecordingTransport>) {
        use object_store::memory::InMemory;

        let deployment = Uuid::new_v4();
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let db = AlertsDb::open_in_memory(deployment).unwrap();
        let keyring = Arc::new(
            parse_keyring("test:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", None).unwrap(),
        );
        let transport = Arc::new(RecordingTransport {
            calls: AtomicUsize::new(0),
            timestamp: AtomicU64::new(0),
        });
        let state = AppState {
            token: Arc::from("0123456789abcdef0123456789abcdef"),
            store,
            db: Arc::new(tokio::sync::Mutex::new(db)),
            permits: Arc::new(tokio::sync::Semaphore::new(16)),
            target_mutations: Arc::new(tokio::sync::Semaphore::new(1)),
            test_sends: Arc::new(tokio::sync::Semaphore::new(4)),
            query_targets: Arc::new(Vec::new()),
            deployment_id: deployment.to_string(),
            keyring,
            transport: transport.clone(),
            leases: crate::Leases::local(),
            _local_lock: Arc::new(None),
        };
        let target = NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id: NotificationTargetId::new(),
            revision: 1,
            name: "test target".into(),
            enabled: true,
            kind: NotificationTargetKind::GenericWebhook {
                url: "https://example.com/hook".into(),
                headers: Vec::new(),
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
        commit_secret(
            &state,
            target.id,
            target.logical_secret_id,
            target.secret_generation,
            b"secret",
        )
        .await
        .unwrap();
        AlertStore::new(state.store.as_ref())
            .create_target_revision(&target, &Uuid::new_v4().to_string(), None)
            .await
            .unwrap();
        (state, target, transport)
    }

    fn test_send_headers(command: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer 0123456789abcdef0123456789abcdef"),
        );
        headers.insert("idempotency-key", HeaderValue::from_str(command).unwrap());
        headers.insert(header::IF_MATCH, HeaderValue::from_static("\"1\""));
        headers
    }

    #[tokio::test]
    async fn test_send_failures_release_the_lease_and_undecryptable_secrets_are_internal() {
        let (mut state, target, transport) = test_send_state().await;
        // A keyring that cannot decrypt the stored secret.
        state.keyring = Arc::new(
            parse_keyring("other:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE", None).unwrap(),
        );
        let command = Uuid::new_v4().to_string();
        let error = test_send(
            State(state.clone()),
            test_send_headers(&command),
            Path(target.id.to_string()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.status_and_message().0,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert_eq!(transport.calls.load(Ordering::SeqCst), 0);
        let event_id = format!(
            "test-{}",
            command_uuid(&command, b"notification-target-test")
        );
        assert!(
            state
                .leases
                .try_acquire(
                    &format!("lease/alert/deliver/{event_id}"),
                    Duration::from_secs(1)
                )
                .await
                .unwrap()
                .is_some(),
            "the delivery lease must be released on the error path"
        );

        // Saturated send permits are also an error path under the lease.
        let (state, target, _transport) = test_send_state().await;
        let _all = state.test_sends.try_acquire_many(4).unwrap();
        let command = Uuid::new_v4().to_string();
        let error = test_send(
            State(state.clone()),
            test_send_headers(&command),
            Path(target.id.to_string()),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.status_and_message().0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        let event_id = format!(
            "test-{}",
            command_uuid(&command, b"notification-target-test")
        );
        assert!(state
            .leases
            .try_acquire(
                &format!("lease/alert/deliver/{event_id}"),
                Duration::from_secs(1)
            )
            .await
            .unwrap()
            .is_some());
    }

    #[test]
    fn api_header_validation_matches_record_validation() {
        for name in [
            "content-type",
            "Keep-Alive",
            "proxy-connection",
            "Expect",
            "X-Scry-Signature",
        ] {
            let headers = vec![TargetHeader {
                name: name.into(),
                value: "v".into(),
            }];
            assert!(validate_headers(&headers).is_err(), "{name}");
        }
        validate_headers(&[TargetHeader {
            name: "Authorization".into(),
            value: "Bearer receiver-token".into(),
        }])
        .unwrap();
    }

    #[tokio::test]
    async fn concurrent_test_send_replays_one_durable_result_with_fresh_timestamp() {
        let (state, target, transport) = test_send_state().await;
        let command = Uuid::new_v4().to_string();
        let event_id = format!(
            "test-{}",
            command_uuid(&command, b"notification-target-test")
        );
        let body = render(&target, &event_id).unwrap();
        stage_test_intent(
            state.store.as_ref(),
            TestIntent {
                schema_version: 1,
                event_id: event_id.clone(),
                target_id: target.id.to_string(),
                target_revision: target.revision,
                body_sha256: sha256_hex(&body),
                created_at_unix_nano: 1,
            },
        )
        .await
        .unwrap();
        let headers = || test_send_headers(&command);
        let first = test_send(State(state.clone()), headers(), Path(target.id.to_string()));
        let second = test_send(State(state.clone()), headers(), Path(target.id.to_string()));
        let (first, second) = tokio::join!(first, second);
        assert_eq!(first.unwrap().0.event_id, event_id);
        assert_eq!(second.unwrap().0.event_id, event_id);
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);
        assert!(
            transport.timestamp.load(Ordering::SeqCst)
                >= chrono::Utc::now().timestamp().max(0) as u64 - 1,
            "signature timestamp must be generated for the send, not copied from the old intent"
        );
    }

    #[test]
    fn keyring_entries_need_an_id() {
        let key = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
        assert!(parse_keyring(&format!("new:{key}"), Some(&format!("old:{key}"))).is_ok());
        assert!(parse_keyring(key, None).is_err());
    }

    #[test]
    fn hmac_covers_exact_body() {
        let a = sign(b"secret", 123, "event-1", b"{}");
        assert_eq!(
            a,
            "v1=53c2cf4b3944ab3cc280b569d50fe398261e9408465f0858b54d22f63975c02b"
        );
        assert_ne!(a, sign(b"secret", 124, "event-1", b"{}"));
        assert_ne!(a, sign(b"secret", 123, "event-2", b"{}"));
        assert_ne!(a, sign(b"secret", 123, "event-1", b"{}\n"));
    }

    #[tokio::test]
    async fn rotation_is_resumable_and_dry_run_does_not_write() {
        use object_store::memory::InMemory;

        let deployment = Uuid::new_v4().to_string();
        let target_id = NotificationTargetId::new();
        let logical_id = LogicalSecretId::new();
        let store = InMemory::new();
        let old = parse_keyring("old:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", None).unwrap();
        let keys = parse_keyring(
            "new:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE",
            Some("old:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        )
        .unwrap();
        let binding = SecretBinding {
            deployment_id: &deployment,
            target_id,
            logical_secret_id: logical_id,
            generation: 1,
        };
        let envelope = old.encrypt(&binding, b"secret").unwrap();
        let record = SecretGenerationRecord {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            deployment_id: deployment.clone(),
            target_id,
            logical_secret_id: logical_id,
            generation: 1,
            envelope,
            rotation_of_generation: None,
            created_at_unix_nano: 1,
        };
        let head = SecretHead {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            deployment_id: deployment.clone(),
            target_id,
            logical_secret_id: logical_id,
            generation: 1,
            generation_key: scry_alert::secret_generation_key(target_id, logical_id, 1),
            updated_at_unix_nano: 1,
        };
        let target = NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id: target_id,
            revision: 1,
            name: "target".into(),
            enabled: true,
            kind: NotificationTargetKind::GenericWebhook {
                url: "https://example.com".into(),
                headers: vec![],
            },
            format: TargetFormat::BuiltIn {
                format: BuiltInTargetFormat::GenericJson,
            },
            timeout_millis: 1_000,
            logical_secret_id: logical_id,
            secret_generation: 1,
            created_at_unix_nano: 1,
            updated_at_unix_nano: 1,
        };
        let alerts = AlertStore::new(&store);
        alerts
            .commit_secret_generation(&record, &head, None)
            .await
            .unwrap();
        alerts
            .create_target_revision(&target, &Uuid::new_v4().to_string(), None)
            .await
            .unwrap();

        let dry = rotate(&store, &deployment, &keys, true).await.unwrap();
        assert_eq!((dry.targets, dry.referenced, dry.rotated), (1, 1, 1));
        assert!(dry.failed.is_empty());
        assert_eq!(
            alerts
                .read_secret_head(target_id, logical_id)
                .await
                .unwrap()
                .unwrap()
                .value
                .generation,
            1
        );
        // Simulate a crash after the immutable next generation is written but
        // before its head CAS. Rotation must authenticate and reuse these exact
        // randomized ciphertext bytes rather than collide with a fresh nonce.
        let generation_two_binding = SecretBinding {
            deployment_id: &deployment,
            target_id,
            logical_secret_id: logical_id,
            generation: 2,
        };
        let staged_generation_two = SecretGenerationRecord {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            deployment_id: deployment.clone(),
            target_id,
            logical_secret_id: logical_id,
            generation: 2,
            envelope: keys.encrypt(&generation_two_binding, b"secret").unwrap(),
            rotation_of_generation: Some(1),
            created_at_unix_nano: 2,
        };
        let staged_path =
            ObjectPath::from(scry_alert::secret_generation_key(target_id, logical_id, 2));
        scry_objstore::put_create(
            &store,
            &staged_path,
            PutPayload::from(canonical_json(&staged_generation_two).unwrap()),
        )
        .await
        .unwrap();

        let report = rotate(&store, &deployment, &keys, false).await.unwrap();
        assert_eq!((report.rotated, report.current), (1, 0));
        assert!(report.failed.is_empty());
        let rotated = alerts
            .read_secret_head(target_id, logical_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(rotated.value.generation, 2);
        let generation = alerts
            .read_secret_generation(target_id, logical_id, 2)
            .await
            .unwrap()
            .value;
        assert_eq!(generation.envelope.key_id, "new");
        assert_eq!(generation, staged_generation_two);
        let report = rotate(&store, &deployment, &keys, false).await.unwrap();
        assert_eq!((report.rotated, report.current), (0, 1));

        // A later key rotation creates a second lineage hop. Revisions still
        // pinned to generation one must resolve the latest authenticated bytes.
        let newest = parse_keyring(
            "newest:AgICAgICAgICAgICAgICAgICAgICAgICAgICAgICAgI",
            Some("new:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE"),
        )
        .unwrap();
        let report = rotate(&store, &deployment, &newest, false).await.unwrap();
        assert_eq!((report.rotated, report.failed.len()), (1, 0));
        let latest_head = alerts
            .read_secret_head(target_id, logical_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(latest_head.value.generation, 3);
        let latest = resolve_secret_lineage(
            &alerts,
            &deployment,
            target_id,
            logical_id,
            1,
            &latest_head.value,
        )
        .await
        .unwrap();
        assert_eq!(latest.generation, 3);
        let plaintext = newest
            .decrypt(
                &SecretBinding {
                    deployment_id: &deployment,
                    target_id,
                    logical_secret_id: logical_id,
                    generation: 3,
                },
                &latest.envelope,
            )
            .unwrap();
        assert_eq!(plaintext.as_slice(), b"secret");
    }

    /// Seed one secret generation (with its head) encrypted by `keyring`.
    async fn seed_secret(
        alerts: &AlertStore<'_>,
        deployment: &str,
        keyring: &SecretKeyring,
        target_id: NotificationTargetId,
        logical_id: LogicalSecretId,
    ) {
        let binding = SecretBinding {
            deployment_id: deployment,
            target_id,
            logical_secret_id: logical_id,
            generation: 1,
        };
        alerts
            .commit_secret_generation(
                &SecretGenerationRecord {
                    schema_version: ALERT_RECORD_SCHEMA_VERSION,
                    deployment_id: deployment.into(),
                    target_id,
                    logical_secret_id: logical_id,
                    generation: 1,
                    envelope: keyring.encrypt(&binding, b"secret").unwrap(),
                    rotation_of_generation: None,
                    created_at_unix_nano: 1,
                },
                &SecretHead {
                    schema_version: ALERT_RECORD_SCHEMA_VERSION,
                    deployment_id: deployment.into(),
                    target_id,
                    logical_secret_id: logical_id,
                    generation: 1,
                    generation_key: scry_alert::secret_generation_key(target_id, logical_id, 1),
                    updated_at_unix_nano: 1,
                },
                None,
            )
            .await
            .unwrap();
    }

    fn secret_target(id: NotificationTargetId, logical: LogicalSecretId) -> NotificationTarget {
        NotificationTarget {
            schema_version: ALERT_RECORD_SCHEMA_VERSION,
            id,
            revision: 1,
            name: "target".into(),
            enabled: true,
            kind: NotificationTargetKind::GenericWebhook {
                url: "https://example.com".into(),
                headers: vec![],
            },
            format: TargetFormat::BuiltIn {
                format: BuiltInTargetFormat::GenericJson,
            },
            timeout_millis: 1_000,
            logical_secret_id: logical,
            secret_generation: 1,
            created_at_unix_nano: 1,
            updated_at_unix_nano: 1,
        }
    }

    #[tokio::test]
    async fn rotation_skips_orphans_and_reports_undecryptable_referenced_secrets() {
        use object_store::memory::InMemory;

        let deployment = Uuid::new_v4().to_string();
        let store = InMemory::new();
        let alerts = AlertStore::new(&store);
        let old = parse_keyring("old:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA", None).unwrap();
        let lost = parse_keyring("lost:AwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwM", None).unwrap();
        let keys = parse_keyring(
            "new:AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE",
            Some("old:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        )
        .unwrap();

        // A healthy referenced secret.
        let healthy = NotificationTargetId::new();
        let healthy_secret = LogicalSecretId::new();
        seed_secret(&alerts, &deployment, &old, healthy, healthy_secret).await;
        alerts
            .create_target_revision(
                &secret_target(healthy, healthy_secret),
                &Uuid::new_v4().to_string(),
                None,
            )
            .await
            .unwrap();
        // A replaced credential of the same target, under a retired key: an
        // orphan that must be neither decrypted nor failed on.
        seed_secret(&alerts, &deployment, &lost, healthy, LogicalSecretId::new()).await;
        // A referenced secret nobody can decrypt any more.
        let broken = NotificationTargetId::new();
        let broken_secret = LogicalSecretId::new();
        seed_secret(&alerts, &deployment, &lost, broken, broken_secret).await;
        alerts
            .create_target_revision(
                &secret_target(broken, broken_secret),
                &Uuid::new_v4().to_string(),
                None,
            )
            .await
            .unwrap();

        let report = rotate(&store, &deployment, &keys, false).await.unwrap();
        assert_eq!(report.targets, 2);
        assert_eq!(report.referenced, 2);
        assert_eq!(report.rotated, 1, "the healthy secret still rotates");
        assert_eq!(report.orphaned, Some(1));
        assert_eq!(report.failed.len(), 2, "{:?}", report.failed);
        assert!(report
            .failed
            .iter()
            .all(|failure| failure.contains(&broken_secret.to_string())));
        assert_eq!(
            alerts
                .read_secret_head(healthy, healthy_secret)
                .await
                .unwrap()
                .unwrap()
                .value
                .generation,
            2
        );
    }

    #[tokio::test]
    async fn test_send_rejects_idempotency_replay_against_different_target_after_result_cached() {
        let (state, target_a, transport) = test_send_state().await;
        let mut target_b = target_a.clone();
        target_b.id = NotificationTargetId::new();
        target_b.logical_secret_id = LogicalSecretId::new();
        commit_secret(
            &state,
            target_b.id,
            target_b.logical_secret_id,
            target_b.secret_generation,
            b"secret-b",
        )
        .await
        .unwrap();
        AlertStore::new(state.store.as_ref())
            .create_target_revision(&target_b, &Uuid::new_v4().to_string(), None)
            .await
            .unwrap();

        let command = Uuid::new_v4().to_string();
        let first = test_send(
            State(state.clone()),
            test_send_headers(&command),
            Path(target_a.id.to_string()),
        )
        .await
        .unwrap();
        assert_eq!(first.0.outcome, "accepted");
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);

        // Same idempotency key against target_a replays the cached result.
        let replay = test_send(
            State(state.clone()),
            test_send_headers(&command),
            Path(target_a.id.to_string()),
        )
        .await
        .unwrap();
        assert_eq!(replay.0.event_id, first.0.event_id);
        assert_eq!(transport.calls.load(Ordering::SeqCst), 1);

        // Same idempotency key against target_b must return 409 Conflict instead
        // of returning target_a's cached TestResult.
        let err = test_send(
            State(state.clone()),
            test_send_headers(&command),
            Path(target_b.id.to_string()),
        )
        .await
        .unwrap_err();
        assert_eq!(err.status_and_message().0, StatusCode::CONFLICT);
    }
}
