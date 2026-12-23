//! End-to-end tests for saved dashboard CRUD and multi-instance object-store
//! convergence over the real `QueryService` wire protocol.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use datafusion::execution::memory_pool::GreedyMemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use object_store::{memory::InMemory, ObjectStore};
use scry_catalog::Catalog;
use scry_objstore::BufPool;
use scry_proto::constants::{QUERY_ERR_BAD_REQUEST, QUERY_ERR_CONFLICT};
use scry_proto::framing::{read_frame, write_frame};
use scry_proto::{
    DashboardDeleteRequestInput, DashboardGetRequestInput, DashboardListRequestInput,
    DashboardPutRequestInput, QueryFrame, QueryFrameMsg,
};
use scry_query::{BloomCache, PostingsCache};
use scry_server::dashboards::{DashboardDocument, DashboardSummary};
use scry_server::QueryService;
use tempfile::TempDir;
use tokio::io::{AsyncWriteExt, BufReader, BufWriter};
use tokio::net::TcpStream;
use tokio::sync::oneshot;

struct Server {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<anyhow::Result<()>>,
    _tmp: TempDir,
}

impl Server {
    async fn start(store: Arc<dyn ObjectStore>) -> Self {
        let tmp = TempDir::new().unwrap();
        let catalog = Arc::new(Mutex::new(
            Catalog::open(&tmp.path().join("cat.sqlite"), "test").unwrap(),
        ));
        let memory_pool = Arc::new(GreedyMemoryPool::new(64 * 1024 * 1024));
        let runtime_env = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(memory_pool.clone())
                .build()
                .unwrap(),
        );
        let service = Arc::new(QueryService::new(
            catalog.clone(),
            store,
            BufPool::new(),
            Arc::new(PostingsCache::with_budget_bytes(1024 * 1024)),
            Arc::new(BloomCache::with_budget_bytes(1024 * 1024)),
            runtime_env,
            memory_pool,
            Arc::new(scry_query::QueryResultCache::with_budget_bytes(0)),
            scry_query::DEFAULT_QUERY_CACHE_ENTRY_BYTES,
        ));
        let probe = tokio::net::TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        let (shutdown, shutdown_rx) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            service
                .serve_with_shutdown(addr, async move {
                    let _ = shutdown_rx.await;
                })
                .await
        });
        for _ in 0..100 {
            if TcpStream::connect(addr).await.is_ok() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        Self {
            addr,
            shutdown: Some(shutdown),
            task,
            _tmp: tmp,
        }
    }

    async fn request(&self, msg: QueryFrameMsg) -> QueryFrameMsg {
        let stream = TcpStream::connect(self.addr).await.unwrap();
        let (read_half, write_half) = stream.into_split();
        let mut rd = BufReader::new(read_half);
        let mut wr = BufWriter::new(write_half);
        write_frame(&mut wr, &QueryFrame { msg }).await.unwrap();
        wr.flush().await.unwrap();
        read_frame::<QueryFrame, _>(&mut rd).await.unwrap().msg
    }

    async fn stop(mut self) {
        let _ = self.shutdown.take().unwrap().send(());
        self.task.await.unwrap().unwrap();
    }
}

fn sample_dashboard(id: &str, name: &str, folder: &str) -> String {
    let doc = DashboardDocument {
        version: 1,
        id: id.into(),
        name: name.into(),
        folder: folder.into(),
        description: "Test dashboard".into(),
        updated_at_ms: 0,
        time_range: "1h".into(),
        refresh_secs: 30,
        panels: vec![serde_json::json!({
            "id": "p1",
            "title": "Request rate",
            "kind": "metrics",
            "signal": "Metrics",
            "col_span": 6,
            "metric": "http_requests_total",
            "agg": "sum",
            "grouped": true,
            "matchers": []
        })],
    };
    serde_json::to_string(&doc).unwrap()
}

#[tokio::test]
async fn dashboard_crud_conflicts_and_multi_instance_convergence() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let server_a = Server::start(store.clone()).await;
    let server_b = Server::start(store.clone()).await;

    // 1. Empty list on fresh bucket.
    match server_a
        .request(QueryFrameMsg::DashboardListRequest(
            DashboardListRequestInput { force_refresh: 0 }.into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardListResponse(resp) => assert!(resp.dashboards_json.is_empty()),
        other => panic!("expected DashboardListResponse, got {other:?}"),
    }

    // 2. Create with expected_etag = "*".
    let json_v1 = sample_dashboard("svc-red", "Service RED", "Services");
    let etag_v1 = match server_a
        .request(QueryFrameMsg::DashboardPutRequest(
            DashboardPutRequestInput {
                id: "svc-red".into(),
                expected_etag: "*".into(),
                dashboard_json: json_v1.clone(),
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardPutResponse(resp) => {
            assert!(!resp.etag.is_empty());
            let parsed: DashboardDocument = serde_json::from_str(&resp.dashboard_json).unwrap();
            assert_eq!(parsed.name, "Service RED");
            assert!(parsed.updated_at_ms > 0);
            resp.etag
        }
        other => panic!("expected DashboardPutResponse, got {other:?}"),
    };

    // 3. Duplicate create fails with QUERY_ERR_CONFLICT.
    match server_a
        .request(QueryFrameMsg::DashboardPutRequest(
            DashboardPutRequestInput {
                id: "svc-red".into(),
                expected_etag: "*".into(),
                dashboard_json: json_v1,
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::StreamError(err) => assert_eq!(err.code, QUERY_ERR_CONFLICT),
        other => panic!("expected QUERY_ERR_CONFLICT, got {other:?}"),
    }

    // 4. Second queryd instance converges through object storage on list.
    match server_b
        .request(QueryFrameMsg::DashboardListRequest(
            DashboardListRequestInput { force_refresh: 1 }.into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardListResponse(resp) => {
            assert_eq!(resp.dashboards_json.len(), 1);
            let summary: DashboardSummary = serde_json::from_str(&resp.dashboards_json[0]).unwrap();
            assert_eq!(summary.id, "svc-red");
            assert_eq!(summary.folder, "Services");
            assert_eq!(summary.panel_count, 1);
        }
        other => panic!("expected DashboardListResponse on peer, got {other:?}"),
    }

    // 5. Get returns authoritative document and etag.
    match server_b
        .request(QueryFrameMsg::DashboardGetRequest(
            DashboardGetRequestInput {
                id: "svc-red".into(),
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardGetResponse(resp) => {
            assert_eq!(resp.found, 1);
            assert_eq!(resp.etag, etag_v1);
            let parsed: DashboardDocument = serde_json::from_str(&resp.dashboard_json).unwrap();
            assert_eq!(parsed.id, "svc-red");
        }
        other => panic!("expected DashboardGetResponse, got {other:?}"),
    }

    // 6. Conditional update succeeds with matching etag, fails with stale etag.
    let json_v2 = sample_dashboard("svc-red", "Service RED v2", "Services");
    let etag_v2 = match server_a
        .request(QueryFrameMsg::DashboardPutRequest(
            DashboardPutRequestInput {
                id: "svc-red".into(),
                expected_etag: etag_v1.clone(),
                dashboard_json: json_v2.clone(),
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardPutResponse(resp) => {
            assert_ne!(resp.etag, etag_v1);
            resp.etag
        }
        other => panic!("expected DashboardPutResponse, got {other:?}"),
    };

    match server_b
        .request(QueryFrameMsg::DashboardPutRequest(
            DashboardPutRequestInput {
                id: "svc-red".into(),
                expected_etag: etag_v1.clone(),
                dashboard_json: json_v2,
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::StreamError(err) => assert_eq!(err.code, QUERY_ERR_CONFLICT),
        other => panic!("expected stale-etag QUERY_ERR_CONFLICT, got {other:?}"),
    }

    // 7. Block reconciliation ignores `_scry/dashboards/v1/*.json`.
    let reconcile_tmp = TempDir::new().unwrap();
    let reconcile_catalog =
        Catalog::open(&reconcile_tmp.path().join("reconcile.sqlite"), "test").unwrap();
    let report = reconcile_catalog
        .reconcile_from_bucket(store.as_ref())
        .await
        .unwrap();
    assert_eq!(report.seen, 0);
    assert_eq!(report.inserted, 0);
    assert_eq!(report.failed, 0);

    // 8. Delete with stale etag fails; delete with current etag succeeds and peer converges.
    match server_a
        .request(QueryFrameMsg::DashboardDeleteRequest(
            DashboardDeleteRequestInput {
                id: "svc-red".into(),
                expected_etag: etag_v1,
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::StreamError(err) => assert_eq!(err.code, QUERY_ERR_CONFLICT),
        other => panic!("expected delete QUERY_ERR_CONFLICT, got {other:?}"),
    }

    match server_a
        .request(QueryFrameMsg::DashboardDeleteRequest(
            DashboardDeleteRequestInput {
                id: "svc-red".into(),
                expected_etag: etag_v2,
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardDeleteResponse(resp) => assert_eq!(resp.deleted, 1),
        other => panic!("expected DashboardDeleteResponse, got {other:?}"),
    }

    match server_b
        .request(QueryFrameMsg::DashboardListRequest(
            DashboardListRequestInput { force_refresh: 1 }.into(),
        ))
        .await
    {
        QueryFrameMsg::DashboardListResponse(resp) => assert!(resp.dashboards_json.is_empty()),
        other => panic!("expected empty peer list after delete, got {other:?}"),
    }

    // 9. Traversal id rejected with QUERY_ERR_BAD_REQUEST.
    match server_a
        .request(QueryFrameMsg::DashboardGetRequest(
            DashboardGetRequestInput {
                id: "../escape".into(),
            }
            .into(),
        ))
        .await
    {
        QueryFrameMsg::StreamError(err) => assert_eq!(err.code, QUERY_ERR_BAD_REQUEST),
        other => panic!("expected QUERY_ERR_BAD_REQUEST, got {other:?}"),
    }

    server_a.stop().await;
    server_b.stop().await;
}
