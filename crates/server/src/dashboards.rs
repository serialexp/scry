//! Saved dashboard persistence backed by object storage (`_scry/dashboards/v1/`)
//! with a SQLite runtime-lookup index in `scry-catalog`.
//!
//! Object storage is the source of truth; the `dashboards` table in `Catalog`
//! mirrors summary metadata and object ETags so listing/searching does not GET
//! unchanged objects on every request. Writes go to object storage first (with
//! optional conditional ETag preconditions) and immediately update the local
//! SQLite index; peers converge on list via a bounded ETag-diff sync.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use object_store::path::Path as ObjPath;
use object_store::{Error as ObjError, ObjectStore, ObjectStoreExt, PutPayload, UpdateVersion};
use scry_catalog::{Catalog, DashboardIndexEntry};
use scry_objstore::conditional::{put_create, put_update};
use scry_proto::constants::{QUERY_ERR_BAD_REQUEST, QUERY_ERR_CONFLICT, QUERY_ERR_INTERNAL};
use serde::{Deserialize, Serialize};
use tracing::warn;

/// Reserved control-plane prefix for saved dashboards (skipped by block walks
/// under D-073 `scry_storage_layout::is_reserved_control_key`).
pub const DASHBOARDS_PREFIX: &str = "_scry/dashboards/v1";

pub const DASHBOARD_SCHEMA_VERSION: u32 = 1;
pub const MAX_DASHBOARD_ID_LEN: usize = 128;
pub const MAX_DASHBOARD_NAME_LEN: usize = 160;
pub const MAX_DASHBOARD_FOLDER_LEN: usize = 160;
pub const MAX_DASHBOARD_DESC_LEN: usize = 2_000;
pub const MAX_DASHBOARD_JSON_BYTES: usize = 256 * 1024;
pub const MAX_DASHBOARD_PANELS: usize = 64;
pub const MAX_DASHBOARDS: usize = 2_000;
pub const DASHBOARD_SYNC_FRESHNESS: Duration = Duration::from_secs(5);
const DASHBOARD_FETCH_CONCURRENCY: usize = 8;

const VALID_PANEL_KINDS: &[&str] = &["metrics", "stat", "volume", "table"];
const VALID_SIGNALS: &[&str] = &["Metrics", "Logs", "Traces", "Profiles"];

/// Error mapped straight onto a query-wire `StreamError(code, message)`.
#[derive(Debug)]
pub struct DashboardError {
    pub code: u16,
    pub message: String,
}

impl DashboardError {
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            code: QUERY_ERR_BAD_REQUEST,
            message: message.into(),
        }
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self {
            code: QUERY_ERR_CONFLICT,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            code: QUERY_ERR_INTERNAL,
            message: message.into(),
        }
    }
}

/// Canonical JSON shape stored under `_scry/dashboards/v1/<id>.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DashboardDocument {
    pub version: u32,
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub folder: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub updated_at_ms: u64,
    #[serde(default)]
    pub time_range: String,
    #[serde(default)]
    pub refresh_secs: u32,
    #[serde(default)]
    pub panels: Vec<serde_json::Value>,
}

/// Lightweight summary returned by `DashboardListResponse`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DashboardSummary {
    pub id: String,
    pub name: String,
    pub folder: String,
    pub description: String,
    pub panel_count: u32,
    pub updated_at_ms: u64,
    pub etag: String,
}

impl From<DashboardIndexEntry> for DashboardSummary {
    fn from(entry: DashboardIndexEntry) -> Self {
        Self {
            id: entry.id,
            name: entry.name,
            folder: entry.folder,
            description: entry.description,
            panel_count: entry.panel_count,
            updated_at_ms: entry.updated_at_ms,
            etag: entry.etag,
        }
    }
}

impl DashboardDocument {
    fn to_index_entry(&self, etag: String) -> DashboardIndexEntry {
        DashboardIndexEntry {
            id: self.id.clone(),
            name: self.name.clone(),
            folder: self.folder.clone(),
            description: self.description.clone(),
            panel_count: self.panels.len().min(u32::MAX as usize) as u32,
            updated_at_ms: self.updated_at_ms,
            etag,
        }
    }
}

/// Validate a dashboard identifier before turning it into an object key.
///
/// Allows lowercase ASCII letters, digits, `-`, and `_`, starting with an
/// ASCII alphanumeric character, up to [`MAX_DASHBOARD_ID_LEN`] bytes.
pub fn validate_dashboard_id(id: &str) -> Result<(), DashboardError> {
    if id.is_empty() || id.len() > MAX_DASHBOARD_ID_LEN {
        return Err(DashboardError::bad_request(format!(
            "dashboard id must be 1..={MAX_DASHBOARD_ID_LEN} bytes"
        )));
    }
    let bytes = id.as_bytes();
    if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
        return Err(DashboardError::bad_request(
            "dashboard id must start with a lowercase ASCII letter or digit",
        ));
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    {
        return Err(DashboardError::bad_request(
            "dashboard id may contain only lowercase ASCII letters, digits, '-' and '_'",
        ));
    }
    Ok(())
}

/// Object-store path for a validated dashboard id.
pub fn dashboard_object_path(id: &str) -> ObjPath {
    ObjPath::from(format!("{DASHBOARDS_PREFIX}/{id}.json"))
}

fn parse_id_from_path(path: &ObjPath) -> Option<String> {
    let raw = path.as_ref();
    let rest = raw.strip_prefix(DASHBOARDS_PREFIX)?.strip_prefix('/')?;
    if rest.contains('/') {
        return None;
    }
    let id = rest.strip_suffix(".json")?;
    validate_dashboard_id(id).ok()?;
    Some(id.to_owned())
}

fn normalize_etag(etag: &str) -> &str {
    etag.strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(etag)
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}

fn validate_and_normalize_doc(
    expected_id: &str,
    raw_json: &str,
) -> Result<DashboardDocument, DashboardError> {
    if raw_json.len() > MAX_DASHBOARD_JSON_BYTES {
        return Err(DashboardError::bad_request(format!(
            "dashboard JSON exceeds {MAX_DASHBOARD_JSON_BYTES} byte limit"
        )));
    }
    let mut doc: DashboardDocument = serde_json::from_str(raw_json)
        .map_err(|e| DashboardError::bad_request(format!("invalid dashboard JSON: {e}")))?;
    if doc.version != DASHBOARD_SCHEMA_VERSION {
        return Err(DashboardError::bad_request(format!(
            "unsupported dashboard schema version {} (expected {DASHBOARD_SCHEMA_VERSION})",
            doc.version
        )));
    }
    if doc.id != expected_id {
        return Err(DashboardError::bad_request(format!(
            "dashboard document id '{}' does not match request id '{expected_id}'",
            doc.id
        )));
    }
    doc.name = doc.name.trim().to_owned();
    if doc.name.is_empty() || doc.name.chars().count() > MAX_DASHBOARD_NAME_LEN {
        return Err(DashboardError::bad_request(format!(
            "dashboard name must be 1..={MAX_DASHBOARD_NAME_LEN} characters"
        )));
    }
    doc.folder = doc.folder.trim().to_owned();
    if doc.folder.chars().count() > MAX_DASHBOARD_FOLDER_LEN {
        return Err(DashboardError::bad_request(format!(
            "dashboard folder exceeds {MAX_DASHBOARD_FOLDER_LEN} characters"
        )));
    }
    if doc.description.chars().count() > MAX_DASHBOARD_DESC_LEN {
        return Err(DashboardError::bad_request(format!(
            "dashboard description exceeds {MAX_DASHBOARD_DESC_LEN} characters"
        )));
    }
    if doc.panels.len() > MAX_DASHBOARD_PANELS {
        return Err(DashboardError::bad_request(format!(
            "dashboard may have at most {MAX_DASHBOARD_PANELS} panels"
        )));
    }
    let mut seen_panel_ids = HashSet::with_capacity(doc.panels.len());
    for (idx, panel) in doc.panels.iter().enumerate() {
        let Some(obj) = panel.as_object() else {
            return Err(DashboardError::bad_request(format!(
                "panel[{idx}] must be a JSON object"
            )));
        };
        let Some(pid) = obj
            .get("id")
            .and_then(|v| v.as_str())
            .filter(|s| !s.trim().is_empty())
        else {
            return Err(DashboardError::bad_request(format!(
                "panel[{idx}].id must be a non-empty string"
            )));
        };
        if !seen_panel_ids.insert(pid.to_owned()) {
            return Err(DashboardError::bad_request(format!(
                "duplicate panel id '{pid}'"
            )));
        }
        let Some(kind) = obj.get("kind").and_then(|v| v.as_str()) else {
            return Err(DashboardError::bad_request(format!(
                "panel[{idx}].kind must be a string"
            )));
        };
        if !VALID_PANEL_KINDS.contains(&kind) {
            return Err(DashboardError::bad_request(format!(
                "panel[{idx}].kind '{kind}' is invalid"
            )));
        }
        let Some(signal) = obj.get("signal").and_then(|v| v.as_str()) else {
            return Err(DashboardError::bad_request(format!(
                "panel[{idx}].signal must be a string"
            )));
        };
        if !VALID_SIGNALS.contains(&signal) {
            return Err(DashboardError::bad_request(format!(
                "panel[{idx}].signal '{signal}' is invalid"
            )));
        }
        if let Some(span) = obj.get("col_span").and_then(|v| v.as_u64()) {
            if !(1..=12).contains(&span) {
                return Err(DashboardError::bad_request(format!(
                    "panel[{idx}].col_span must be in 1..=12"
                )));
            }
        }
    }
    Ok(doc)
}

/// Reconcile the SQLite `dashboards` index against `_scry/dashboards/v1/` (when
/// stale or `force_refresh` is set) and return the sorted summaries.
pub async fn list_dashboards(
    store: &Arc<dyn ObjectStore>,
    catalog: &Arc<Mutex<Catalog>>,
    last_sync: &Mutex<Option<Instant>>,
    force_refresh: bool,
) -> Result<Vec<DashboardSummary>, DashboardError> {
    let needs_sync = if force_refresh {
        true
    } else {
        let guard = last_sync.lock().unwrap_or_else(|e| e.into_inner());
        match *guard {
            Some(at) => at.elapsed() >= DASHBOARD_SYNC_FRESHNESS,
            None => true,
        }
    };

    if needs_sync {
        sync_dashboards_from_store(store, catalog).await?;
        let mut guard = last_sync.lock().unwrap_or_else(|e| e.into_inner());
        *guard = Some(Instant::now());
    }

    let entries = {
        let cat = catalog
            .lock()
            .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
        cat.list_dashboards()
            .map_err(|e| DashboardError::internal(format!("listing dashboard index: {e}")))?
    };
    Ok(entries.into_iter().map(DashboardSummary::from).collect())
}

async fn sync_dashboards_from_store(
    store: &Arc<dyn ObjectStore>,
    catalog: &Arc<Mutex<Catalog>>,
) -> Result<(), DashboardError> {
    let prefix = ObjPath::from(DASHBOARDS_PREFIX);
    let mut listing = store.list(Some(&prefix));
    let mut listed: Vec<(String, ObjPath, String)> = Vec::new();
    while let Some(meta) = listing
        .try_next()
        .await
        .map_err(|e| DashboardError::internal(format!("listing dashboards in object store: {e}")))?
    {
        let Some(id) = parse_id_from_path(&meta.location) else {
            continue;
        };
        if listed.len() >= MAX_DASHBOARDS {
            warn!(
                limit = MAX_DASHBOARDS,
                "dashboard listing hit cap; remaining objects ignored"
            );
            break;
        }
        let etag = meta.e_tag.unwrap_or_default();
        listed.push((id, meta.location, etag));
    }

    let existing_etags: HashMap<String, String> = {
        let cat = catalog
            .lock()
            .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
        cat.list_dashboards()
            .map_err(|e| DashboardError::internal(format!("reading dashboard index: {e}")))?
            .into_iter()
            .map(|e| (e.id, e.etag))
            .collect()
    };

    let present_ids: HashSet<String> = listed.iter().map(|(id, _, _)| id.clone()).collect();
    let to_fetch: Vec<(String, ObjPath, String)> = listed
        .into_iter()
        .filter(|(id, _, etag)| {
            if etag.is_empty() {
                return true;
            }
            match existing_etags.get(id) {
                Some(prev) if !prev.is_empty() => normalize_etag(prev) != normalize_etag(etag),
                _ => true,
            }
        })
        .collect();

    let fetched: Vec<Option<DashboardIndexEntry>> = stream::iter(to_fetch)
        .map(|(id, path, listed_etag)| {
            let store = Arc::clone(store);
            async move {
                match fetch_and_parse_dashboard(&store, &id, &path).await {
                    Ok(Some((doc, etag, _))) => {
                        let effective_etag = if etag.is_empty() { listed_etag } else { etag };
                        Some(doc.to_index_entry(effective_etag))
                    }
                    Ok(None) => None,
                    Err(e) => {
                        warn!(dashboard_id = %id, error = %e.message, "skipping unreadable dashboard object during sync");
                        None
                    }
                }
            }
        })
        .buffer_unordered(DASHBOARD_FETCH_CONCURRENCY)
        .collect()
        .await;

    let upserts: Vec<DashboardIndexEntry> = fetched.into_iter().flatten().collect();

    let cat = catalog
        .lock()
        .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
    cat.reconcile_dashboards(&upserts, &present_ids)
        .map_err(|e| DashboardError::internal(format!("reconciling dashboard index: {e}")))?;
    Ok(())
}

async fn fetch_and_parse_dashboard(
    store: &Arc<dyn ObjectStore>,
    id: &str,
    path: &ObjPath,
) -> Result<Option<(DashboardDocument, String, String)>, DashboardError> {
    let res = match store.get(path).await {
        Ok(res) => res,
        Err(ObjError::NotFound { .. }) => return Ok(None),
        Err(e) => {
            return Err(DashboardError::internal(format!(
                "fetching dashboard '{id}': {e}"
            )));
        }
    };
    if res.meta.size > MAX_DASHBOARD_JSON_BYTES as u64 {
        return Err(DashboardError::internal(format!(
            "stored dashboard '{id}' exceeds {MAX_DASHBOARD_JSON_BYTES} bytes"
        )));
    }
    let etag = res.meta.e_tag.clone().unwrap_or_default();
    let bytes = res
        .bytes()
        .await
        .map_err(|e| DashboardError::internal(format!("reading dashboard '{id}' bytes: {e}")))?;
    if bytes.len() > MAX_DASHBOARD_JSON_BYTES {
        return Err(DashboardError::internal(format!(
            "stored dashboard '{id}' exceeds {MAX_DASHBOARD_JSON_BYTES} bytes"
        )));
    }
    let json = String::from_utf8(bytes.to_vec()).map_err(|e| {
        DashboardError::internal(format!("dashboard '{id}' is not valid UTF-8: {e}"))
    })?;
    let doc = validate_and_normalize_doc(id, &json)?;
    Ok(Some((doc, etag, json)))
}

/// Fetch one saved dashboard directly from object storage and refresh the local
/// SQLite index row (or remove it if missing).
pub async fn get_dashboard(
    store: &Arc<dyn ObjectStore>,
    catalog: &Arc<Mutex<Catalog>>,
    id: &str,
) -> Result<Option<(String, String)>, DashboardError> {
    validate_dashboard_id(id)?;
    let path = dashboard_object_path(id);
    match fetch_and_parse_dashboard(store, id, &path).await? {
        Some((doc, etag, json)) => {
            let entry = doc.to_index_entry(etag.clone());
            let cat = catalog
                .lock()
                .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
            cat.upsert_dashboard(&entry)
                .map_err(|e| DashboardError::internal(format!("updating dashboard index: {e}")))?;
            Ok(Some((etag, json)))
        }
        None => {
            let cat = catalog
                .lock()
                .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
            let _ = cat.delete_dashboard(id);
            Ok(None)
        }
    }
}

/// Validate and persist a dashboard JSON document to object storage, then update
/// the local SQLite index.
pub async fn put_dashboard(
    store: &Arc<dyn ObjectStore>,
    catalog: &Arc<Mutex<Catalog>>,
    id: &str,
    expected_etag: &str,
    raw_json: &str,
) -> Result<(String, String), DashboardError> {
    validate_dashboard_id(id)?;
    let mut doc = validate_and_normalize_doc(id, raw_json)?;
    doc.updated_at_ms = now_unix_ms();

    let canonical = serde_json::to_string(&doc)
        .map_err(|e| DashboardError::internal(format!("serializing dashboard JSON: {e}")))?;
    if canonical.len() > MAX_DASHBOARD_JSON_BYTES {
        return Err(DashboardError::bad_request(format!(
            "dashboard JSON exceeds {MAX_DASHBOARD_JSON_BYTES} byte limit"
        )));
    }

    let path = dashboard_object_path(id);
    let payload = PutPayload::from(Bytes::from(canonical.clone()));
    let put_result = if expected_etag == "*" {
        put_create(store.as_ref(), &path, payload)
            .await
            .map_err(|e| match e {
                ObjError::AlreadyExists { .. } => {
                    DashboardError::conflict(format!("dashboard '{id}' already exists"))
                }
                other => DashboardError::internal(format!("creating dashboard '{id}': {other}")),
            })?
    } else if !expected_etag.is_empty() {
        let version = UpdateVersion {
            e_tag: Some(expected_etag.to_owned()),
            version: None,
        };
        put_update(store.as_ref(), &path, payload, version)
            .await
            .map_err(|e| match e {
                ObjError::Precondition { .. } | ObjError::NotFound { .. } => {
                    DashboardError::conflict(format!(
                        "dashboard '{id}' was modified concurrently; reload and retry"
                    ))
                }
                other => DashboardError::internal(format!("updating dashboard '{id}': {other}")),
            })?
    } else {
        store
            .put(&path, payload)
            .await
            .map_err(|e| DashboardError::internal(format!("writing dashboard '{id}': {e}")))?
    };

    let new_etag = put_result.e_tag.unwrap_or_default();
    let entry = doc.to_index_entry(new_etag.clone());
    {
        let cat = catalog
            .lock()
            .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
        cat.upsert_dashboard(&entry)
            .map_err(|e| DashboardError::internal(format!("updating dashboard index: {e}")))?;
    }
    Ok((new_etag, canonical))
}

/// Delete a dashboard from object storage and remove its local SQLite index row.
pub async fn delete_dashboard(
    store: &Arc<dyn ObjectStore>,
    catalog: &Arc<Mutex<Catalog>>,
    id: &str,
    expected_etag: &str,
) -> Result<bool, DashboardError> {
    validate_dashboard_id(id)?;
    let path = dashboard_object_path(id);

    if !expected_etag.is_empty() {
        match store.head(&path).await {
            Ok(meta) => {
                let live = meta.e_tag.unwrap_or_default();
                if normalize_etag(&live) != normalize_etag(expected_etag) {
                    return Err(DashboardError::conflict(format!(
                        "dashboard '{id}' was modified concurrently; reload and retry"
                    )));
                }
            }
            Err(ObjError::NotFound { .. }) => {
                let cat = catalog
                    .lock()
                    .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
                let _ = cat.delete_dashboard(id);
                return Ok(false);
            }
            Err(e) => {
                return Err(DashboardError::internal(format!(
                    "checking dashboard '{id}' before delete: {e}"
                )));
            }
        }
    }

    let deleted = match store.delete(&path).await {
        Ok(()) => true,
        Err(ObjError::NotFound { .. }) => false,
        Err(e) => {
            return Err(DashboardError::internal(format!(
                "deleting dashboard '{id}': {e}"
            )));
        }
    };

    let cat = catalog
        .lock()
        .map_err(|_| DashboardError::internal("catalog mutex poisoned"))?;
    let _ = cat.delete_dashboard(id);
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dashboard_id_validation_rejects_traversal_and_upper() {
        assert!(validate_dashboard_id("service-overview").is_ok());
        assert!(validate_dashboard_id("a_1-b").is_ok());
        assert!(validate_dashboard_id("").is_err());
        assert!(validate_dashboard_id("-leading-dash").is_err());
        assert!(validate_dashboard_id("Upper").is_err());
        assert!(validate_dashboard_id("../escape").is_err());
        assert!(validate_dashboard_id("a/b").is_err());
        assert!(validate_dashboard_id(&"a".repeat(MAX_DASHBOARD_ID_LEN + 1)).is_err());
    }

    #[test]
    fn path_is_classified_as_reserved_control_key() {
        let p = dashboard_object_path("cluster-health");
        assert_eq!(p.as_ref(), "_scry/dashboards/v1/cluster-health.json");
        assert!(scry_storage_layout::is_reserved_control_key(p.as_ref()));
    }
}
