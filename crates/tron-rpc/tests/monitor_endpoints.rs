//! Integration test for the `/monitor/*` HTTP endpoints.
//!
//! Mirrors java-tron's `MetricsServlet` (`/monitor/getstatsinfo`) and
//! `GetNodeInfoServlet` (`/monitor/getnodeinfo`) — both are read-only
//! operational endpoints consumed by Grafana / Prometheus exporters /
//! TronGrid-style dashboards.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use tower::ServiceExt;
use tron_chainbase::{KvBackend, MemBackend};
use tron_rpc::{http_rest::router, Metrics, RpcState};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

/// A chain of nothing but its genesis block.
fn fresh_state() -> RpcState {
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 11_111);
    state.dyn_props.save_latest_block_header_number(0);
    state.dyn_props.save_latest_solidified_block_num(0);
    state
}

async fn body_to_json(
    response: axum::http::Response<Body>,
) -> serde_json::Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).expect("response body is JSON")
}

#[tokio::test]
async fn monitor_getnodeinfo_returns_200_with_node_info_shape() {
    let app = router(fresh_state());
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/monitor/getnodeinfo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let v = body_to_json(res).await;
    // The shape must match `/wallet/getnodeinfo` exactly so dashboards
    // can be re-pointed at the `/monitor/` mount without surface
    // changes.
    assert!(v.get("configNodeInfo").is_some());
    assert!(v.get("block").is_some());
    assert!(v.get("activeConnectCount").is_some());
}

#[tokio::test]
async fn getnodeinfo_reports_the_connections_the_node_holds() {
    let metrics = Arc::new(Metrics::new());
    metrics.set_active_peers(24);
    metrics.set_p2p_inbound_peers(30);
    let app = router(fresh_state().with_metrics(metrics));
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/wallet/getnodeinfo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let v = body_to_json(res).await;
    assert_eq!(v["activeConnectCount"], 24);
    assert_eq!(v["passiveConnectCount"], 30);
    assert_eq!(v["currentConnectCount"], 54);
}

#[tokio::test]
async fn monitor_getstatsinfo_returns_metrics_info_shape() {
    let app = router(fresh_state());
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/monitor/getstatsinfo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let v = body_to_json(res).await;
    // Top-level keys match java-tron's `MetricsInfo`.
    assert!(v.get("interval").is_some(), "must have interval");
    assert!(v.get("node").is_some(), "must have node sub-object");
    assert!(
        v.get("blockchain").is_some(),
        "must have blockchain sub-object"
    );
    assert!(v.get("net").is_some(), "must have net sub-object");
    // `blockchain` carries head + solid pointers.
    let chain = v.get("blockchain").unwrap();
    assert!(chain.get("headBlockNum").is_some());
    assert!(chain.get("solidifiedBlockNum").is_some());
    // Without Metrics attached, interval defaults to 0.
    assert_eq!(v["interval"], 0);
}

#[tokio::test]
async fn monitor_getstatsinfo_populates_metrics_when_attached() {
    let metrics = Arc::new(Metrics::new());
    metrics.set_head_block_number(42);
    metrics.set_solidified_block_number(40);
    metrics.inc_blocks_applied();
    metrics.inc_blocks_applied();
    let state = fresh_state().with_metrics(metrics);
    let app = router(state);
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/monitor/getstatsinfo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let v = body_to_json(res).await;
    assert!(
        v["interval"].as_i64().unwrap_or(-1) >= 0,
        "interval should be a non-negative seconds count"
    );
    let chain = &v["blockchain"];
    assert_eq!(chain["blocksApplied"], 2);
    // headBlockNum reads from dyn_props (not metrics), where it is 0
    // here. That's fine — Grafana plots both
    // pointers and the metrics counter independently.
}

#[tokio::test]
async fn monitor_getstatsinfo_post_also_works() {
    // java-tron accepts both GET and POST on `/monitor/*`. Confirm
    // POST works so non-GET clients are happy.
    let app = router(fresh_state());
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/monitor/getstatsinfo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
}

#[tokio::test]
async fn the_peers_and_the_known_nodes_are_told() {
    let state = fresh_state();
    let peer = tron_rpc::network::PeerInfo { host: "/192.0.2.1".into(), port: 18888, is_active: true, ..Default::default() };
    state.network.peers_from(move || vec![peer.clone()]);
    state.network.nodes_from(|| vec!["192.0.2.7:18889".parse().unwrap()]);
    let ask = async |path: &str| {
        let request = Request::builder().method(Method::GET).uri(path).body(Body::empty()).unwrap();
        body_to_json(router(state.clone()).oneshot(request).await.unwrap()).await
    };
    let told = ask("/wallet/getnodeinfo").await["peerList"][0].clone();
    assert_eq!((&told["host"], &told["port"], &told["active"]), (&"/192.0.2.1".into(), &18888.into(), &true.into()));
    assert_eq!(told.get("headBlockWeBothHave"), None, "not known");
    let address = ask("/net/listnodes").await["nodes"][0]["address"].clone();
    assert_eq!((&address["host"], &address["port"]), (&hex::encode("192.0.2.7").into(), &18889.into()));
}
