use crate::app::{lock_or_recover, AppState};
use crate::build_router;
use crate::handlers::{is_loopback_socket_addr, validate_and_normalize_monitor_url};
use crate::storage_client::{StorageBookError, StorageClient};
use crate::transport;
use axum::extract::{ConnectInfo, Request};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect};
use axum::routing::post;
use axum::{Json, Router};
use chrono::Utc;
use ra_core::State as RaState;
use serde_json::{json, Value};
use shared::{
    BookingJobRecord, ClusterConnectRequest, ClusterRegisterRequest, ClusterRegisterResponse,
    ClusterSyncPeersRequest, CreateBookingAccepted, CreateBookingRequest, CsMode, EpochCommit,
    EpochProposalKind, EpochPropose, EpochProposeAck, EventKind, FaultKind, FaultMode, JobStatus,
    NodeConfig, NodeFaultRequest, NodeId, RaReply, ResourceId, StorageBookRequest,
    StorageBookResponse, StorageSandboxRequest, StorageSandboxResponse, TelemetryEvent,
    TestSandboxRequest, TicketDto, INTERNAL_TOKEN_HEADER, PROTOCOL_VERSION,
};
use std::collections::{BTreeMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::time::sleep;
use uuid::Uuid;

const TEST_TOKEN: &str = "test-internal-token";
const TEST_RUN_ID: &str = "test-run-001";

fn make_config(
    node_id: NodeId,
    monitor_url: String,
    peers: BTreeMap<NodeId, String>,
    fault_mode: FaultMode,
    auto_connected: bool,
) -> NodeConfig {
    NodeConfig {
        node_id,
        bind_addr: "127.0.0.1:0".to_string(),
        run_id: TEST_RUN_ID.to_string(),
        peers,
        monitor_url,
        internal_token: TEST_TOKEN.to_string(),
        fault_mode,
        suspect_timeout_ms: 500,
        lease_ttl_ms: 1500,
        cs_mode: CsMode::Auto,
        cs_hold_ms: 0,
        demo_fault_controls: true,
        test_mode: true,
        static_dir: None,
        auto_connected,
    }
}

async fn spawn_node_server(state: Arc<AppState>) -> (String, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let router = build_router(state);
    tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .ok();
    });
    (format!("http://{addr}"), addr)
}

async fn spawn_node_with_spoofed_peer_addr(state: Arc<AppState>, peer_addr: SocketAddr) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    let router = build_router(state).layer(middleware::from_fn(
        move |mut req: Request, next: Next| async move {
            req.extensions_mut().insert(ConnectInfo(peer_addr));
            next.run(req).await
        },
    ));
    tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    format!("http://{addr}")
}

async fn spawn_custom_router(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, router).await.ok();
    });
    format!("http://{addr}")
}

async fn poll_job_until_terminal(
    client: &reqwest::Client,
    node_url: &str,
    request_id: Uuid,
    timeout: Duration,
) -> BookingJobRecord {
    let deadline = Instant::now() + timeout;
    loop {
        let resp = client
            .get(format!("{node_url}/api/booking-requests/{request_id}"))
            .send()
            .await
            .expect("poll job");
        assert_eq!(resp.status(), StatusCode::OK);
        let job: BookingJobRecord = resp.json().await.expect("job json");
        if matches!(
            job.status,
            JobStatus::Success
                | JobStatus::SeatTaken
                | JobStatus::Failed
                | JobStatus::PartitionBlocked
                | JobStatus::Syncing
        ) {
            return job;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for job {request_id} (last status: {:?})",
            job.status
        );
        sleep(Duration::from_millis(25)).await;
    }
}

// =========================================================================
// Test 1: Idempotency returns existing job or 409 even while DEAD / unsynced
// =========================================================================
#[tokio::test]
async fn idempotency_returns_existing_job_or_409_even_while_node_dead_or_unsynced() {
    let mut peers = BTreeMap::new();
    peers.insert(2, "http://127.0.0.1:1".to_string());
    peers.insert(3, "http://127.0.0.1:2".to_string());
    peers.insert(4, "http://127.0.0.1:3".to_string());
    let cfg = make_config(
        1,
        "http://127.0.0.1:1".to_string(),
        peers,
        FaultMode::FdLease,
        true,
    );
    let state = AppState::new(cfg);
    let (base_url, _) = spawn_node_server(Arc::clone(&state)).await;
    let client = reqwest::Client::new();

    let req_id = Uuid::new_v4();
    let initial_req = CreateBookingRequest {
        showtime_id: 101,
        seat_id: 5,
        seat_ids: vec![],
        customer_name: "Guest N1".to_string(),
        client_request_id: Some(req_id),
    };
    let r1 = client
        .post(format!("{base_url}/api/bookings"))
        .json(&initial_req)
        .send()
        .await
        .expect("create booking");
    assert_eq!(r1.status(), StatusCode::ACCEPTED);
    let acc1: CreateBookingAccepted = r1.json().await.expect("accepted json");
    assert_eq!(acc1.request_id, req_id);

    // Inject DEAD fault (sets fault=Dead and is_synced=false).
    let dead_resp = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::Dead,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![],
            trigger_rejoin: false,
        })
        .send()
        .await
        .expect("set dead");
    assert_eq!(dead_resp.status(), StatusCode::OK);
    assert!(state.fault.read().await.is_dead());
    assert!(!lock_or_recover(&state.engine).membership().is_synced);

    // Duplicate retry with identical payload while DEAD must STILL return 202 with existing job.
    let r_dup_dead = client
        .post(format!("{base_url}/api/bookings"))
        .json(&initial_req)
        .send()
        .await
        .expect("dup dead");
    assert_eq!(r_dup_dead.status(), StatusCode::ACCEPTED);
    let acc_dup: CreateBookingAccepted = r_dup_dead.json().await.expect("dup accepted");
    assert_eq!(acc_dup.request_id, req_id);

    // Same client_request_id with DIFFERENT payload while DEAD must return 409 Conflict.
    let mismatch_req = CreateBookingRequest {
        showtime_id: 101,
        seat_id: 6,
        seat_ids: vec![],
        customer_name: "Guest N1".to_string(),
        client_request_id: Some(req_id),
    };
    let r_conflict_dead = client
        .post(format!("{base_url}/api/bookings"))
        .json(&mismatch_req)
        .send()
        .await
        .expect("conflict dead");
    assert_eq!(r_conflict_dead.status(), StatusCode::CONFLICT);

    // Brand-new booking while DEAD must return 503 NODE_FAULT_DEAD.
    let fresh_req = CreateBookingRequest {
        showtime_id: 101,
        seat_id: 7,
        seat_ids: vec![],
        customer_name: "Guest N1".to_string(),
        client_request_id: Some(Uuid::new_v4()),
    };
    let r_new_dead = client
        .post(format!("{base_url}/api/bookings"))
        .json(&fresh_req)
        .send()
        .await
        .expect("new while dead");
    assert_eq!(r_new_dead.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Exit DEAD into unsynced state (`is_synced == false`, peers unreachable so rejoin cannot complete).
    let recover_resp = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::None,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![],
            trigger_rejoin: false,
        })
        .send()
        .await
        .expect("recover");
    assert_eq!(recover_resp.status(), StatusCode::OK);
    sleep(Duration::from_millis(50)).await;
    assert!(!lock_or_recover(&state.engine).membership().is_synced);

    // Identical retry while unsynced -> 202; mismatched payload -> 409; brand-new -> 503 NODE_SYNCING_REJOIN.
    let r_dup_unsynced = client
        .post(format!("{base_url}/api/bookings"))
        .json(&initial_req)
        .send()
        .await
        .expect("dup unsynced");
    assert_eq!(r_dup_unsynced.status(), StatusCode::ACCEPTED);

    let r_conflict_unsynced = client
        .post(format!("{base_url}/api/bookings"))
        .json(&mismatch_req)
        .send()
        .await
        .expect("conflict unsynced");
    assert_eq!(r_conflict_unsynced.status(), StatusCode::CONFLICT);

    let r_new_unsynced = client
        .post(format!("{base_url}/api/bookings"))
        .json(&fresh_req)
        .send()
        .await
        .expect("new unsynced");
    assert_eq!(r_new_unsynced.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = r_new_unsynced.json().await.expect("body");
    assert_eq!(body["error"], "NODE_SYNCING_REJOIN");
}

// =========================================================================
// Test 2: Local admin routes reject non-loopback & SSRF / redirect monitor_url (#B6)
// =========================================================================
#[tokio::test]
async fn local_admin_routes_reject_non_loopback_and_ssrf_monitor_url() {
    // Verify IPv4, IPv6, and IPv4-mapped IPv6 loopback classification.
    assert!(is_loopback_socket_addr(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        8080
    )));
    assert!(is_loopback_socket_addr(SocketAddr::new(
        IpAddr::V6(Ipv6Addr::LOCALHOST),
        8080
    )));
    assert!(is_loopback_socket_addr(SocketAddr::new(
        IpAddr::V6(Ipv4Addr::LOCALHOST.to_ipv6_mapped()),
        8080
    )));
    assert!(!is_loopback_socket_addr(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::new(192, 168, 1, 50)),
        8080
    )));
    assert!(!is_loopback_socket_addr(SocketAddr::new(
        IpAddr::V6(Ipv4Addr::new(192, 168, 1, 50).to_ipv6_mapped()),
        8080
    )));

    // Non-loopback client must receive 403 on all 5 local admin endpoints, while /health works.
    let state_remote = AppState::new(make_config(
        1,
        "http://127.0.0.1:8090".into(),
        BTreeMap::new(),
        FaultMode::StrictRa,
        false,
    ));
    let remote_base = spawn_node_with_spoofed_peer_addr(
        state_remote,
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 99)), 54321),
    )
    .await;
    let client = reqwest::Client::new();

    assert_eq!(
        client
            .get(format!("{remote_base}/health"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        client
            .get(format!(
                "{remote_base}/api/cluster/probe?monitor_url=http://127.0.0.1:8090"
            ))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{remote_base}/api/cluster/connect"))
            .json(&ClusterConnectRequest {
                node_id: 1,
                monitor_url: "http://127.0.0.1:8090".into(),
                node_label: None,
                advertise_host: None,
                force: false,
            })
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{remote_base}/api/node/fault"))
            .json(&NodeFaultRequest {
                fault: FaultKind::Dead,
                delay_ms: 0,
                drop_rate: 0.0,
                blocked_peers: vec![],
                trigger_rejoin: false,
            })
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{remote_base}/api/node/cs/config"))
            .json(&shared::CsConfigRequest {
                target_node_id: None,
                cs_mode: CsMode::ManualHold,
                cs_hold_ms: 1000,
                lease_ttl_ms: 5000,
                release_held: false,
            })
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        client
            .post(format!("{remote_base}/api/node/cs/release"))
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );

    // Verify monitor URL SSRF filter allows only http:// private RFC1918 & loopback.
    assert_eq!(
        validate_and_normalize_monitor_url("192.168.1.105").unwrap(),
        "http://192.168.1.105:8090"
    );
    assert_eq!(
        validate_and_normalize_monitor_url("10.0.0.5:9090/").unwrap(),
        "http://10.0.0.5:9090"
    );
    assert_eq!(
        validate_and_normalize_monitor_url("http://172.16.10.2:8090").unwrap(),
        "http://172.16.10.2:8090"
    );
    assert_eq!(
        validate_and_normalize_monitor_url("localhost:8090").unwrap(),
        "http://localhost:8090"
    );
    assert_eq!(
        validate_and_normalize_monitor_url("[::1]:8090").unwrap(),
        "http://[::1]:8090"
    );

    let state_local = AppState::new(make_config(
        1,
        "http://127.0.0.1:8090".into(),
        BTreeMap::new(),
        FaultMode::StrictRa,
        false,
    ));
    let (local_base, _) = spawn_node_server(state_local).await;

    for bad_url in [
        "http://169.254.169.254/latest/meta-data",
        "http://0.0.0.0:8090",
        "http://8.8.8.8:8090",
        "http://evil.example.com:8090",
        "https://192.168.1.5:8090",
        "file:///etc/passwd",
        "http://user:pass@127.0.0.1:8090",
    ] {
        let probe_resp = client
            .get(format!("{local_base}/api/cluster/probe"))
            .query(&[("monitor_url", bad_url)])
            .send()
            .await
            .unwrap();
        assert_eq!(
            probe_resp.status(),
            StatusCode::BAD_REQUEST,
            "probe must reject {bad_url}"
        );
        let conn_resp = client
            .post(format!("{local_base}/api/cluster/connect"))
            .json(&ClusterConnectRequest {
                node_id: 1,
                monitor_url: bad_url.to_string(),
                node_label: None,
                advertise_host: None,
                force: false,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(
            conn_resp.status(),
            StatusCode::BAD_REQUEST,
            "connect must reject {bad_url}"
        );
    }

    // Verify redirect policy is disabled so a 307 redirect cannot exfiltrate INTERNAL_TOKEN.
    let trap_hit = Arc::new(AtomicBool::new(false));
    let trap_hit_clone = Arc::clone(&trap_hit);
    let trap_url = spawn_custom_router(Router::new().route(
        "/steal",
        post(move || {
            let hit = Arc::clone(&trap_hit_clone);
            async move {
                hit.store(true, Ordering::SeqCst);
                StatusCode::OK
            }
        }),
    ))
    .await;
    let redirect_target = format!("{trap_url}/steal");
    let redirect_monitor_url = spawn_custom_router(Router::new().route(
        "/internal/cluster/register",
        post(move || {
            let loc = redirect_target.clone();
            async move { Redirect::temporary(&loc) }
        }),
    ))
    .await;

    let redir_resp = client
        .post(format!("{local_base}/api/cluster/connect"))
        .json(&ClusterConnectRequest {
            node_id: 1,
            monitor_url: redirect_monitor_url,
            node_label: None,
            advertise_host: None,
            force: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(redir_resp.status(), StatusCode::BAD_GATEWAY);
    assert!(
        !trap_hit.load(Ordering::SeqCst),
        "redirect target must NEVER receive INTERNAL_TOKEN"
    );

    // Verify CORS rejects arbitrary external origins and allows localhost origins.
    let evil_cors = client
        .get(format!("{local_base}/health"))
        .header("Origin", "https://evil.example.com")
        .send()
        .await
        .unwrap();
    assert!(evil_cors
        .headers()
        .get("access-control-allow-origin")
        .is_none());

    let local_cors = client
        .get(format!("{local_base}/health"))
        .header("Origin", "http://localhost:5173")
        .send()
        .await
        .unwrap();
    assert_eq!(
        local_cors
            .headers()
            .get("access-control-allow-origin")
            .and_then(|v| v.to_str().ok()),
        Some("http://localhost:5173")
    );
}

// =========================================================================
// Test 3: 2-phase EpochPropose rejects conflicting proposal for same epoch (#B1)
// =========================================================================
#[tokio::test]
async fn two_phase_epoch_propose_rejects_conflicting_proposal_for_same_epoch() {
    let mut peers = BTreeMap::new();
    peers.insert(1, "http://127.0.0.1:1".into());
    peers.insert(3, "http://127.0.0.1:3".into());
    peers.insert(4, "http://127.0.0.1:4".into());
    let state = AppState::new(make_config(
        2,
        "http://127.0.0.1:8090".into(),
        peers,
        FaultMode::FdLease,
        true,
    ));

    // Mark BOTH peers 3 and 4 as suspected with expired heartbeat window so both are eligible.
    {
        let mut pmap = state.peers.write().await;
        let old = Instant::now() - Duration::from_secs(10);
        for id in [3u32, 4u32] {
            let p = pmap.get_mut(&id).unwrap();
            p.suspected = true;
            p.last_heartbeat_at = old;
        }
    }

    let (base_url, _) = spawn_node_server(Arc::clone(&state)).await;
    let client = reqwest::Client::new();

    // First proposal for epoch 2: evict peer 4 -> ACCEPTED & persisted as promise.
    let prop_evict_4 = EpochPropose {
        run_id: TEST_RUN_ID.into(),
        proposer_id: 1,
        receiver_id: 2,
        proposed_epoch: 2,
        proposed_members: vec![1, 2, 3],
        suspected_peer: 4,
        proposal_kind: EpochProposalKind::Evict,
        reason: "evict N4".into(),
    };
    let ack1: EpochProposeAck = client
        .post(format!("{base_url}/internal/fd/epoch-propose"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&prop_evict_4)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ack1.accepted);
    assert_eq!(ack1.voter_id, 2);

    // Identical re-proposal for epoch 2 -> idempotently ACCEPTED.
    let ack1_dup: EpochProposeAck = client
        .post(format!("{base_url}/internal/fd/epoch-propose"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&prop_evict_4)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ack1_dup.accepted);

    // Conflicting proposal for the SAME epoch 2 (evict peer 3 instead of 4) -> REJECTED!
    let prop_evict_3 = EpochPropose {
        run_id: TEST_RUN_ID.into(),
        proposer_id: 1,
        receiver_id: 2,
        proposed_epoch: 2,
        proposed_members: vec![1, 2, 4],
        suspected_peer: 3,
        proposal_kind: EpochProposalKind::Evict,
        reason: "conflicting evict N3".into(),
    };
    let ack_conflict: EpochProposeAck = client
        .post(format!("{base_url}/internal/fd/epoch-propose"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&prop_evict_3)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        !ack_conflict.accepted,
        "voter must reject conflicting proposal for the same epoch"
    );

    // Commit epoch 2 ({1, 2, 3}), then verify Join proposal for epoch 3 ({1, 2, 3, 4}) is accepted
    // and any conflicting epoch 3 proposal is rejected.
    let commit2 = EpochCommit {
        run_id: TEST_RUN_ID.into(),
        proposer_id: 1,
        receiver_id: 2,
        committed_epoch: 2,
        committed_members: vec![1, 2, 3],
        voters: vec![1, 2, 3],
        reason: "evict N4".into(),
    };
    let c_resp = client
        .post(format!("{base_url}/internal/fd/epoch-commit"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&commit2)
        .send()
        .await
        .unwrap();
    assert_eq!(c_resp.status(), StatusCode::ACCEPTED);
    assert_eq!(lock_or_recover(&state.engine).membership().epoch, 2);

    let prop_join_4 = EpochPropose {
        run_id: TEST_RUN_ID.into(),
        proposer_id: 1,
        receiver_id: 2,
        proposed_epoch: 3,
        proposed_members: vec![1, 2, 3, 4],
        suspected_peer: 4,
        proposal_kind: EpochProposalKind::Join,
        reason: "rejoin N4".into(),
    };
    let ack_join: EpochProposeAck = client
        .post(format!("{base_url}/internal/fd/epoch-propose"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&prop_join_4)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(ack_join.accepted, "valid Join proposal must be accepted");

    let conflicting_ep3 = EpochPropose {
        run_id: TEST_RUN_ID.into(),
        proposer_id: 1,
        receiver_id: 2,
        proposed_epoch: 3,
        proposed_members: vec![1, 2, 4],
        suspected_peer: 3,
        proposal_kind: EpochProposalKind::Evict,
        reason: "conflict at epoch 3".into(),
    };
    let ack_ep3_conflict: EpochProposeAck = client
        .post(format!("{base_url}/internal/fd/epoch-propose"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&conflicting_ep3)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(!ack_ep3_conflict.accepted);
}

// =========================================================================
// Test 4: Healing symmetric 2-2 partition does NOT drop is_synced (#B2)
// =========================================================================
#[tokio::test]
async fn healing_symmetric_partition_does_not_drop_is_synced() {
    let mut peers = BTreeMap::new();
    peers.insert(2, "http://127.0.0.1:2".into());
    peers.insert(3, "http://127.0.0.1:3".into());
    peers.insert(4, "http://127.0.0.1:4".into());
    let state = AppState::new(make_config(
        1,
        "http://127.0.0.1:8090".into(),
        peers,
        FaultMode::FdLease,
        true,
    ));
    let (base_url, _) = spawn_node_server(Arc::clone(&state)).await;
    let client = reqwest::Client::new();

    // Inject symmetric 2-2 partition blocking peers 3 & 4.
    let part_resp = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::Partition,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![3, 4],
            trigger_rejoin: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(part_resp.status(), StatusCode::OK);
    assert!(lock_or_recover(&state.engine).membership().is_synced);

    // Heal partition -> must keep `is_synced == true` and NOT spawn rejoin!
    let heal_resp = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::None,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![],
            trigger_rejoin: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(heal_resp.status(), StatusCode::OK);
    let heal_body: Value = heal_resp.json().await.unwrap();
    assert_eq!(heal_body["is_synced"], true);

    sleep(Duration::from_millis(120)).await;
    assert!(
        lock_or_recover(&state.engine).membership().is_synced,
        "healing symmetric partition must preserve is_synced=true"
    );
    assert!(!state.rejoin_inflight.load(Ordering::SeqCst));

    // Direct Dead -> Partition transition must be rejected with 400 MUST_RECOVER_FROM_DEAD_FIRST.
    let dead_resp = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::Dead,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![],
            trigger_rejoin: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dead_resp.status(), StatusCode::OK);

    let bad_transition = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::Partition,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![3, 4],
            trigger_rejoin: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(bad_transition.status(), StatusCode::BAD_REQUEST);
    let err_body: Value = bad_transition.json().await.unwrap();
    assert_eq!(err_body["error"], "MUST_RECOVER_FROM_DEAD_FIRST");
    assert!(state.fault.read().await.is_dead());
}

// =========================================================================
// Test 5: Sequential FD_LEASE bootstrap via Web UI does not deadlock (#B3 + #B1)
// =========================================================================
#[tokio::test]
async fn sequential_fd_lease_bootstrap_does_not_deadlock() {
    // Mock Monitor implementing /internal/cluster/register + sync-peers fanout in FD_LEASE mode.
    struct MockMonitor {
        peers: Mutex<BTreeMap<NodeId, String>>,
        version: AtomicUsize,
        http: reqwest::Client,
    }
    let mock_mon = Arc::new(MockMonitor {
        peers: Mutex::new(BTreeMap::new()),
        version: AtomicUsize::new(0),
        http: reqwest::Client::new(),
    });
    let mon_for_route = Arc::clone(&mock_mon);
    let monitor_url = spawn_custom_router(Router::new().route(
        "/internal/cluster/register",
        post(move |Json(req): Json<ClusterRegisterRequest>| {
            let mon = Arc::clone(&mon_for_route);
            async move {
                let host = req.advertise_host.unwrap_or_else(|| "127.0.0.1".into());
                let reg_url = format!("http://{host}:{}", req.port);
                let (peers_snap, ver) = {
                    let mut p = mon.peers.lock().unwrap();
                    p.insert(req.node_id, reg_url.clone());
                    let v = mon.version.fetch_add(1, Ordering::SeqCst) as u64 + 1;
                    (p.clone(), v)
                };
                // Push sync-peers to all previously registered nodes synchronously before responding
                // so sequential laptop onboarding is deterministic.
                let sync_req = ClusterSyncPeersRequest {
                    run_id: TEST_RUN_ID.into(),
                    fault_mode: FaultMode::FdLease,
                    cs_mode: CsMode::Auto,
                    cs_hold_ms: 0,
                    lease_ttl_ms: 1500,
                    peers_version: ver,
                    peers: peers_snap.clone(),
                };
                for (&nid, url) in &peers_snap {
                    if nid == req.node_id {
                        continue;
                    }
                    let _ = mon
                        .http
                        .post(format!("{url}/internal/cluster/sync-peers"))
                        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
                        .json(&sync_req)
                        .send()
                        .await;
                }
                Json(ClusterRegisterResponse {
                    ok: true,
                    run_id: TEST_RUN_ID.into(),
                    fault_mode: FaultMode::FdLease,
                    cs_mode: CsMode::Auto,
                    cs_hold_ms: 0,
                    lease_ttl_ms: 1500,
                    registered_url: reg_url,
                    node_label: format!("Node {}", req.node_id),
                    peers_version: ver,
                    peers: peers_snap,
                })
            }
        }),
    ))
    .await;

    // Spin up 4 zero-config Nodes (empty PEERS, auto_connected=false).
    let mut nodes: Vec<(Arc<AppState>, String, u16)> = Vec::new();
    for _ in 1..=4u32 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut cfg = make_config(
            1,
            "http://127.0.0.1:8090".into(),
            BTreeMap::new(),
            FaultMode::FdLease,
            false,
        );
        cfg.bind_addr = addr.to_string();
        let st = AppState::new(cfg);
        let router = build_router(Arc::clone(&st));
        tokio::spawn(async move {
            axum::serve(
                listener,
                router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            .ok();
        });
        nodes.push((st, format!("http://{addr}"), addr.port()));
    }

    let client = reqwest::Client::new();
    // Connect N1 -> N2 -> N3 -> N4 sequentially via Web UI endpoint `POST /api/cluster/connect`.
    for (idx, (_st, url, _port)) in nodes.iter().enumerate() {
        let nid = (idx + 1) as NodeId;
        let resp = client
            .post(format!("{url}/api/cluster/connect"))
            .json(&ClusterConnectRequest {
                node_id: nid,
                monitor_url: monitor_url.clone(),
                node_label: Some(format!("Laptop {nid}")),
                advertise_host: Some("127.0.0.1".into()),
                force: true,
            })
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "N{nid} connect failed");
    }

    // Wait up to 6s for all 4 nodes to converge to active_members={1,2,3,4} & is_synced=true.
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let all_ready = nodes.iter().all(|(st, _, _)| {
            let eng = lock_or_recover(&st.engine);
            let m = eng.membership();
            m.is_synced && m.active_members.len() == 4 && m.has_majority(st.node_id())
        });
        if all_ready {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "sequential FD_LEASE bootstrap deadlocked before converging to 4 synced members"
        );
        sleep(Duration::from_millis(50)).await;
    }

    // Verify all 4 nodes share the exact same committed epoch and full 4-node membership.
    let expected_epoch = lock_or_recover(&nodes[0].0.engine).membership().epoch;
    for (idx, (st, _, _)) in nodes.iter().enumerate() {
        let eng = lock_or_recover(&st.engine);
        let m = eng.membership();
        assert!(m.is_synced, "N{} not synced", idx + 1);
        assert_eq!(m.epoch, expected_epoch, "N{} epoch mismatch", idx + 1);
        assert_eq!(
            m.active_members.iter().copied().collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
    }
}

// =========================================================================
// Test 6: Deterministic DB rollback (`DB_ROLLED_BACK_*`) releases CS in STRICT_RA (TC15)
// =========================================================================
#[tokio::test]
async fn deterministic_db_rollback_releases_cs_in_strict_ra() {
    let book_calls = Arc::new(AtomicUsize::new(0));
    let calls_clone = Arc::clone(&book_calls);

    let storage_url = spawn_custom_router(Router::new().route(
        "/internal/storage/bookings",
        post(move |Json(req): Json<StorageBookRequest>| {
            let calls = Arc::clone(&calls_clone);
            async move {
                let n = calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Deterministic rolled-back DB error on first booking (N1) -> must release CS!
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(StorageBookResponse {
                            outcome: "ERROR".into(),
                            ticket: None,
                            tickets: vec![],
                            taken_seats: vec![],
                            error_code: Some("DB_ROLLED_BACK_INSERT_ERR".into()),
                        }),
                    )
                        .into_response()
                } else {
                    let ticket = TicketDto {
                        ticket_id: Uuid::new_v4(),
                        request_id: req.request_id,
                        showtime_id: req.showtime_id,
                        seat_id: req.seat_id,
                        seat_label: "A05".into(),
                        booked_by_node: req.node_id,
                        customer_name: req.customer_name,
                        price_vnd: 90_000,
                        created_at: Utc::now(),
                    };
                    (
                        StatusCode::OK,
                        Json(StorageBookResponse {
                            outcome: "SUCCESS".into(),
                            ticket: Some(ticket.clone()),
                            tickets: vec![ticket],
                            taken_seats: vec![],
                            error_code: None,
                        }),
                    )
                        .into_response()
                }
            }
        }),
    ))
    .await;

    // Also verify StorageClient error classification for DB_ROLLED_BACK_* vs DB_COMMIT_UNCERTAIN.
    let err_mock_url = spawn_custom_router(Router::new().route(
        "/internal/storage/bookings",
        post(move |Json(req): Json<StorageBookRequest>| async move {
            let code = if req.customer_name == "uncertain" {
                "DB_COMMIT_UNCERTAIN"
            } else if req.customer_name == "begin" {
                "DB_BEGIN_ERR"
            } else {
                "DB_ROLLED_BACK_FENCING_ERR"
            };
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "outcome": "ERROR", "error_code": code })),
            )
        }),
    ))
    .await;
    let sc = StorageClient::new(reqwest::Client::new(), err_mock_url, TEST_TOKEN.into());
    let sample_req = |name: &str| StorageBookRequest {
        run_id: TEST_RUN_ID.into(),
        node_id: 1,
        request_id: Uuid::new_v4(),
        showtime_id: 101,
        seat_id: 5,
        seat_ids: vec![5],
        customer_name: name.into(),
        fault_mode: FaultMode::StrictRa,
        epoch: 1,
        request_ts: 1,
        fencing_token: 1,
    };
    assert!(matches!(
        sc.book_in_cs(&sample_req("rollback"), Duration::from_secs(2))
            .await,
        Err(StorageBookError::PreBeginUnavailable(c)) if c == "DB_ROLLED_BACK_FENCING_ERR"
    ));
    assert!(matches!(
        sc.book_in_cs(&sample_req("begin"), Duration::from_secs(2))
            .await,
        Err(StorageBookError::PreBeginUnavailable(c)) if c == "DB_BEGIN_ERR"
    ));
    assert!(matches!(
        sc.book_in_cs(&sample_req("uncertain"), Duration::from_secs(2))
            .await,
        Err(StorageBookError::UncertainOutcome(c)) if c == "DB_COMMIT_UNCERTAIN"
    ));

    // Spin up 2 real STRICT_RA nodes (N1, N2) wired to each other and to `storage_url`.
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a2 = l2.local_addr().unwrap();

    let mut peers1 = BTreeMap::new();
    peers1.insert(2, format!("http://{a2}"));
    let mut peers2 = BTreeMap::new();
    peers2.insert(1, format!("http://{a1}"));

    let st1 = AppState::new(make_config(
        1,
        storage_url.clone(),
        peers1,
        FaultMode::StrictRa,
        true,
    ));
    let st2 = AppState::new(make_config(
        2,
        storage_url.clone(),
        peers2,
        FaultMode::StrictRa,
        true,
    ));

    let r1 = build_router(Arc::clone(&st1));
    tokio::spawn(async move {
        axum::serve(l1, r1.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .ok();
    });
    let r2 = build_router(Arc::clone(&st2));
    tokio::spawn(async move {
        axum::serve(l2, r2.into_make_service_with_connect_info::<SocketAddr>())
            .await
            .ok();
    });

    let client = reqwest::Client::new();
    let url1 = format!("http://{a1}");
    let url2 = format!("http://{a2}");

    // 1. N1 books seat (101, 5) -> hits deterministic DB_ROLLED_BACK_INSERT_ERR -> MUST release CS!
    let acc1: CreateBookingAccepted = client
        .post(format!("{url1}/api/bookings"))
        .json(&CreateBookingRequest {
            showtime_id: 101,
            seat_id: 5,
            seat_ids: vec![],
            customer_name: "Guest N1".into(),
            client_request_id: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let job1 =
        poll_job_until_terminal(&client, &url1, acc1.request_id, Duration::from_secs(5)).await;
    assert_eq!(job1.status, JobStatus::Failed);
    assert_eq!(
        job1.error_code.as_deref(),
        Some("DB_ROLLED_BACK_INSERT_ERR")
    );

    // Verify N1 released CS cleanly (state == Released).
    let res = ResourceId::new(101, 5);
    assert_eq!(
        lock_or_recover(&st1.engine)
            .resource(&res)
            .map(|r| r.current_state()),
        Some(RaState::Released)
    );

    // 2. N2 now books the SAME seat (101, 5) -> N1 replies immediately and N2 commits SUCCESS!
    let acc2: CreateBookingAccepted = client
        .post(format!("{url2}/api/bookings"))
        .json(&CreateBookingRequest {
            showtime_id: 101,
            seat_id: 5,
            seat_ids: vec![],
            customer_name: "Guest N2".into(),
            client_request_id: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let job2 =
        poll_job_until_terminal(&client, &url2, acc2.request_id, Duration::from_secs(5)).await;
    assert_eq!(job2.status, JobStatus::Success);
    assert_eq!(book_calls.load(Ordering::SeqCst), 2);
}

// =========================================================================
// Test 7: local_gate serializes concurrent local bookings on same seat (TC10)
// =========================================================================
#[tokio::test]
async fn local_gate_serializes_concurrent_local_bookings_same_seat_tc10() {
    let inflight = Arc::new(AtomicUsize::new(0));
    let max_concurrent = Arc::new(AtomicUsize::new(0));
    let sold_seats = Arc::new(Mutex::new(HashSet::<(i64, i64)>::new()));

    let inflight_c = Arc::clone(&inflight);
    let max_c = Arc::clone(&max_concurrent);
    let sold_c = Arc::clone(&sold_seats);

    let storage_url = spawn_custom_router(Router::new().route(
        "/internal/storage/bookings",
        post(move |Json(req): Json<StorageBookRequest>| {
            let inflight = Arc::clone(&inflight_c);
            let max_c = Arc::clone(&max_c);
            let sold = Arc::clone(&sold_c);
            async move {
                let cur = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                max_c.fetch_max(cur, Ordering::SeqCst);
                sleep(Duration::from_millis(120)).await;
                let inserted = sold.lock().unwrap().insert((req.showtime_id, req.seat_id));
                inflight.fetch_sub(1, Ordering::SeqCst);
                if inserted {
                    let ticket = TicketDto {
                        ticket_id: Uuid::new_v4(),
                        request_id: req.request_id,
                        showtime_id: req.showtime_id,
                        seat_id: req.seat_id,
                        seat_label: "A05".into(),
                        booked_by_node: req.node_id,
                        customer_name: req.customer_name,
                        price_vnd: 90_000,
                        created_at: Utc::now(),
                    };
                    Json(StorageBookResponse {
                        outcome: "SUCCESS".into(),
                        ticket: Some(ticket.clone()),
                        tickets: vec![ticket],
                        taken_seats: vec![],
                        error_code: None,
                    })
                } else {
                    Json(StorageBookResponse {
                        outcome: "SEAT_TAKEN".into(),
                        ticket: None,
                        tickets: vec![],
                        taken_seats: vec!["A05".into()],
                        error_code: Some("SEAT_TAKEN".into()),
                    })
                }
            }
        }),
    ))
    .await;

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a2 = l2.local_addr().unwrap();

    let mut peers1 = BTreeMap::new();
    peers1.insert(2, format!("http://{a2}"));
    let mut peers2 = BTreeMap::new();
    peers2.insert(1, format!("http://{a1}"));

    let st1 = AppState::new(make_config(
        1,
        storage_url.clone(),
        peers1,
        FaultMode::StrictRa,
        true,
    ));
    let st2 = AppState::new(make_config(
        2,
        storage_url.clone(),
        peers2,
        FaultMode::StrictRa,
        true,
    ));
    let st1_check = Arc::clone(&st1);
    tokio::spawn(async move {
        axum::serve(
            l1,
            build_router(Arc::clone(&st1)).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .ok();
    });
    tokio::spawn(async move {
        axum::serve(
            l2,
            build_router(Arc::clone(&st2)).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .ok();
    });

    let client = reqwest::Client::new();
    let url1 = format!("http://{a1}");

    // Submit 2 concurrent local bookings on N1 for the EXACT same seat (101, 5).
    let req_a = CreateBookingRequest {
        showtime_id: 101,
        seat_id: 5,
        seat_ids: vec![],
        customer_name: "Guest A".into(),
        client_request_id: Some(Uuid::new_v4()),
    };
    let req_b = CreateBookingRequest {
        showtime_id: 101,
        seat_id: 5,
        seat_ids: vec![],
        customer_name: "Guest B".into(),
        client_request_id: Some(Uuid::new_v4()),
    };
    let (resp_a, resp_b) = tokio::join!(
        client
            .post(format!("{url1}/api/bookings"))
            .json(&req_a)
            .send(),
        client
            .post(format!("{url1}/api/bookings"))
            .json(&req_b)
            .send(),
    );
    let acc_a: CreateBookingAccepted = resp_a.unwrap().json().await.unwrap();
    let acc_b: CreateBookingAccepted = resp_b.unwrap().json().await.unwrap();

    let (job_a, job_b) = tokio::join!(
        poll_job_until_terminal(&client, &url1, acc_a.request_id, Duration::from_secs(6)),
        poll_job_until_terminal(&client, &url1, acc_b.request_id, Duration::from_secs(6)),
    );

    assert_eq!(
        max_concurrent.load(Ordering::SeqCst),
        1,
        "local_gate must strictly serialize concurrent local bookings for the same seat"
    );
    let statuses = [job_a.status, job_b.status];
    assert!(
        statuses.contains(&JobStatus::Success) && statuses.contains(&JobStatus::SeatTaken),
        "expected one Success and one SeatTaken, got {statuses:?}"
    );

    // Verify `reset_runtime_state` retains an actively held local_gate (strong_count > 1)
    // while pruning idle local_gates (strong_count == 1).
    let held_res = ResourceId::new(101, 9);
    let idle_res = ResourceId::new(101, 10);
    let held_gate = st1_check.local_gate(held_res);
    let _idle_gate_created = st1_check.local_gate(idle_res);
    drop(_idle_gate_created);
    let _held_lock = held_gate.lock().await;
    st1_check
        .reset_runtime_state(
            1,
            "run-reset-gate".into(),
            FaultMode::StrictRa,
            [1, 2].into_iter().collect(),
            CsMode::Auto,
            0,
            1500,
            500,
            0,
        )
        .await;
    let same_gate = st1_check.local_gate(held_res);
    assert!(
        Arc::ptr_eq(&held_gate, &same_gate),
        "in-use local_gate must survive reset_runtime_state so mutual exclusion is preserved"
    );
    assert!(
        !lock_or_recover(&st1_check.local_gates).contains_key(&idle_res),
        "idle local_gate should be pruned on reset_runtime_state"
    );
}

// =========================================================================
// Test 8: sandbox_book RA_OFF rejects dead node & respects dynamic timeout (#B7)
// =========================================================================
#[tokio::test]
async fn sandbox_book_ra_off_rejects_dead_node_and_respects_dynamic_timeout() {
    // Dynamic timeout helper checks (prevents old 8s hardcoded cutoff for cs_hold_ms >= 8000).
    assert_eq!(
        StorageClient::sandbox_book_timeout(0),
        Duration::from_millis(6_000)
    );
    assert_eq!(
        StorageClient::sandbox_book_timeout(8_500),
        Duration::from_millis(14_500)
    );
    assert_eq!(
        StorageClient::sandbox_book_timeout(u64::MAX),
        Duration::from_millis(u64::MAX)
    );

    let storage_url = spawn_custom_router(Router::new().route(
        "/internal/storage/sandbox-book",
        post(|Json(req): Json<StorageSandboxRequest>| async move {
            if req.read_delay_ms > 0 {
                sleep(Duration::from_millis(req.read_delay_ms.min(400))).await;
            }
            Json(StorageSandboxResponse {
                attempt_id: req.attempt_id,
                outcome: "SUCCESS".into(),
                double_booked: false,
                success_count: 1,
            })
        }),
    ))
    .await;

    // Verify real timeout enforcement via `sandbox_book_with_timeout`.
    let sc = StorageClient::new(
        reqwest::Client::new(),
        storage_url.clone(),
        TEST_TOKEN.into(),
    );
    let slow_req = StorageSandboxRequest {
        attempt_id: Uuid::new_v4(),
        run_id: TEST_RUN_ID.into(),
        mode: "RA_OFF".into(),
        showtime_id: 101,
        seat_id: 5,
        node_id: 1,
        read_delay_ms: 250,
        use_read_barrier: false,
        expected_participants: None,
    };
    assert!(
        sc.sandbox_book_with_timeout(&slow_req, Duration::from_millis(60))
            .await
            .is_err(),
        "must time out when server exceeds configured timeout"
    );
    assert!(
        sc.sandbox_book(&slow_req).await.is_ok(),
        "must succeed under dynamic read_delay_ms + 6000ms timeout"
    );

    // Real Node router test for `POST /internal/test/sandbox-book` with `mode = "RA_OFF"`.
    let state = AppState::new(make_config(
        1,
        storage_url,
        BTreeMap::new(),
        FaultMode::RaOff,
        true,
    ));
    let (base_url, _) = spawn_node_server(Arc::clone(&state)).await;
    let client = reqwest::Client::new();

    let ok_resp = client
        .post(format!("{base_url}/internal/test/sandbox-book"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&TestSandboxRequest {
            run_id: Some(TEST_RUN_ID.into()),
            attempt_id: Some(Uuid::new_v4()),
            mode: "RA_OFF".into(),
            showtime_id: 101,
            seat_id: 5,
            read_delay_ms: 20,
            use_read_barrier: false,
            expected_participants: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    // Inject DEAD fault -> RA_OFF sandbox_book MUST reject with 503 NODE_FAULT_DEAD!
    let dead_resp = client
        .post(format!("{base_url}/api/node/fault"))
        .json(&NodeFaultRequest {
            fault: FaultKind::Dead,
            delay_ms: 0,
            drop_rate: 0.0,
            blocked_peers: vec![],
            trigger_rejoin: false,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(dead_resp.status(), StatusCode::OK);

    let rejected_resp = client
        .post(format!("{base_url}/internal/test/sandbox-book"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&TestSandboxRequest {
            run_id: Some(TEST_RUN_ID.into()),
            attempt_id: Some(Uuid::new_v4()),
            mode: "RA_OFF".into(),
            showtime_id: 101,
            seat_id: 5,
            read_delay_ms: 20,
            use_read_barrier: false,
            expected_participants: None,
        })
        .send()
        .await
        .unwrap();
    assert_eq!(rejected_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = rejected_resp.json().await.unwrap();
    assert_eq!(body["error"], "NODE_FAULT_DEAD");
}

// =========================================================================
// Test 9: Pre-crash REPLY retry aborts on fault_gen change & retry telemetry (#B5 + #C5)
// =========================================================================
#[tokio::test]
async fn pre_crash_reply_retry_aborts_on_fault_gen_change() {
    // Part A: Pre-crash REPLY retry MUST abort immediately when fault_gen bumps on crash.
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_c = Arc::clone(&attempts);

    let mock_peer_url = spawn_custom_router(Router::new().route(
        "/internal/ra/reply",
        post(move || {
            let cnt = Arc::clone(&attempts_c);
            async move {
                let prev = cnt.fetch_add(1, Ordering::SeqCst);
                if prev == 0 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::ACCEPTED
                }
            }
        }),
    ))
    .await;

    let mut peers = BTreeMap::new();
    peers.insert(2, mock_peer_url);
    peers.insert(3, "http://127.0.0.1:3".into());
    peers.insert(4, "http://127.0.0.1:4".into());
    let state = AppState::new(make_config(
        1,
        "http://127.0.0.1:1".into(),
        peers,
        FaultMode::FdLease,
        true,
    ));

    let reply = RaReply {
        version: PROTOCOL_VERSION,
        run_id: TEST_RUN_ID.into(),
        epoch: 1,
        message_id: Uuid::new_v4(),
        in_reply_to: Uuid::new_v4(),
        msg_type: "REPLY".into(),
        sender_id: 1,
        receiver_id: 2,
        resource: ResourceId::new(101, 5),
        request_id: Uuid::new_v4(),
        request_ts: 1,
        clock: 2,
    };
    let initial_gen = state.fault_gen.load(Ordering::SeqCst);
    let st_send = Arc::clone(&state);
    let send_handle = tokio::spawn(async move {
        transport::send_reply_with_retry(st_send, reply, false, initial_gen).await;
    });

    // Wait for attempt 1 (503) to hit the mock peer.
    let deadline = Instant::now() + Duration::from_secs(3);
    while attempts.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "first REPLY attempt never arrived"
        );
        sleep(Duration::from_millis(10)).await;
    }

    // Simulate crash + rapid recovery: bump fault_gen while retry task is in backoff sleep.
    state.fault_gen.fetch_add(1, Ordering::SeqCst);
    lock_or_recover(&state.engine).simulate_crash_ram_loss();

    // Retry task must terminate cleanly without ever sending attempt 2.
    tokio::time::timeout(Duration::from_secs(2), send_handle)
        .await
        .expect("send_reply_with_retry should abort promptly on fault_gen change")
        .expect("task join");
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "pre-crash REPLY retry must NEVER transmit after fault_gen changes"
    );

    // Part B: Normal retry (same fault_gen) emits `EventKind::TransportRetry` on attempt >= 2,
    // emits `EventKind::ReplySent` exactly ONCE, and stops immediately on HTTP 409!
    let captured_events = Arc::new(Mutex::new(Vec::<TelemetryEvent>::new()));
    let cap_c = Arc::clone(&captured_events);
    let mock_mon_url = spawn_custom_router(Router::new().route(
        "/internal/events",
        post(move |Json(batch): Json<Vec<TelemetryEvent>>| {
            let cap = Arc::clone(&cap_c);
            async move {
                cap.lock().unwrap().extend(batch);
                StatusCode::ACCEPTED
            }
        }),
    ))
    .await;

    let retry_peer_hits = Arc::new(AtomicUsize::new(0));
    let retry_hits_c = Arc::clone(&retry_peer_hits);
    let retry_peer_url = spawn_custom_router(Router::new().route(
        "/internal/ra/reply",
        post(move || {
            let h = Arc::clone(&retry_hits_c);
            async move {
                let n = h.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    // Permanent 409 on attempt 2 must immediately stop retries!
                    StatusCode::CONFLICT
                }
            }
        }),
    ))
    .await;

    let mut peers2 = BTreeMap::new();
    peers2.insert(2, retry_peer_url);
    peers2.insert(3, "http://127.0.0.1:3".into());
    peers2.insert(4, "http://127.0.0.1:4".into());
    let state2 = AppState::new(make_config(
        1,
        mock_mon_url,
        peers2,
        FaultMode::FdLease,
        true,
    ));

    let reply2 = RaReply {
        version: PROTOCOL_VERSION,
        run_id: TEST_RUN_ID.into(),
        epoch: 1,
        message_id: Uuid::new_v4(),
        in_reply_to: Uuid::new_v4(),
        msg_type: "REPLY".into(),
        sender_id: 1,
        receiver_id: 2,
        resource: ResourceId::new(101, 6),
        request_id: Uuid::new_v4(),
        request_ts: 3,
        clock: 4,
    };
    let gen2 = state2.fault_gen.load(Ordering::SeqCst);
    transport::send_reply_with_retry(Arc::clone(&state2), reply2, false, gen2).await;
    assert_eq!(
        retry_peer_hits.load(Ordering::SeqCst),
        2,
        "must stop immediately on permanent HTTP 409"
    );

    // Wait briefly for async telemetry batch delivery.
    let ev_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let found = {
            let evs = captured_events.lock().unwrap();
            if let Some(retry_ev) = evs.iter().find(|e| e.kind == EventKind::TransportRetry) {
                let reply_sent_count = evs
                    .iter()
                    .filter(|e| e.kind == EventKind::ReplySent)
                    .count();
                assert_eq!(
                    reply_sent_count, 1,
                    "ReplySent must be emitted exactly once"
                );
                assert_eq!(retry_ev.data["msg_type"], "REPLY");
                assert_eq!(retry_ev.data["attempt"], 2);
                true
            } else {
                false
            }
        };
        if found {
            break;
        }
        assert!(
            Instant::now() < ev_deadline,
            "expected TransportRetry telemetry event"
        );
        sleep(Duration::from_millis(25)).await;
    }
}

// =========================================================================
// Test 10: EpochAhead on REPLY returns 503 & evicted holder aborts before commit (#B4)
// =========================================================================
#[tokio::test]
async fn ra_reply_epoch_ahead_returns_503_and_evicted_holder_aborts_before_storage_commit() {
    let storage_called = Arc::new(AtomicBool::new(false));
    let storage_called_c = Arc::clone(&storage_called);
    let storage_url = spawn_custom_router(Router::new().route(
        "/internal/storage/bookings",
        post(move || {
            let called = Arc::clone(&storage_called_c);
            async move {
                called.store(true, Ordering::SeqCst);
                StatusCode::OK
            }
        }),
    ))
    .await;

    // 4-node FD_LEASE setup on N1 where N2, N3, N4 are real mock peers that immediately reply
    // to REQUESTs, and N1 holds CS in MANUAL_HOLD.
    let mut mock_peers = BTreeMap::new();
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a1 = l1.local_addr().unwrap();
    let n1_url = format!("http://{a1}");

    for peer_id in [2u32, 3u32, 4u32] {
        let target_n1 = n1_url.clone();
        let p_url = spawn_custom_router(Router::new().route(
            "/internal/ra/request",
            post(move |Json(req): Json<shared::RaRequest>| {
                let n1 = target_n1.clone();
                async move {
                    let reply = RaReply {
                        version: PROTOCOL_VERSION,
                        run_id: req.run_id,
                        epoch: req.epoch,
                        message_id: Uuid::new_v4(),
                        in_reply_to: req.message_id,
                        msg_type: "REPLY".into(),
                        sender_id: peer_id,
                        receiver_id: 1,
                        resource: req.resource,
                        request_id: req.request_id,
                        request_ts: req.request_ts,
                        clock: req.clock + 1,
                    };
                    tokio::spawn(async move {
                        let _ = reqwest::Client::new()
                            .post(format!("{n1}/internal/ra/reply"))
                            .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
                            .json(&reply)
                            .send()
                            .await;
                    });
                    StatusCode::ACCEPTED
                }
            }),
        ))
        .await;
        mock_peers.insert(peer_id, p_url);
    }

    let mut cfg = make_config(1, storage_url, mock_peers, FaultMode::FdLease, true);
    cfg.cs_mode = CsMode::ManualHold;
    cfg.lease_ttl_ms = 5000;
    let state = AppState::new(cfg);
    tokio::spawn(async move {
        axum::serve(
            l1,
            build_router(Arc::clone(&state)).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .ok();
    });

    // Wait briefly for listener readiness.
    let client = reqwest::Client::new();

    // First verify `internal_ra_reply` maps `RaError::EpochAhead` (reply.epoch > local_epoch) to HTTP 503!
    let future_reply = RaReply {
        version: PROTOCOL_VERSION,
        run_id: TEST_RUN_ID.into(),
        epoch: 9,
        message_id: Uuid::new_v4(),
        in_reply_to: Uuid::new_v4(),
        msg_type: "REPLY".into(),
        sender_id: 2,
        receiver_id: 1,
        resource: ResourceId::new(101, 5),
        request_id: Uuid::new_v4(),
        request_ts: 1,
        clock: 2,
    };
    let ahead_resp = client
        .post(format!("{n1_url}/internal/ra/reply"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&future_reply)
        .send()
        .await
        .unwrap();
    assert_eq!(ahead_resp.status(), StatusCode::SERVICE_UNAVAILABLE);

    // Submit booking on N1 -> N1 enters HELD in MANUAL_HOLD.
    let acc: CreateBookingAccepted = client
        .post(format!("{n1_url}/api/bookings"))
        .json(&CreateBookingRequest {
            showtime_id: 101,
            seat_id: 5,
            seat_ids: vec![],
            customer_name: "Guest N1".into(),
            client_request_id: None,
        })
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();

    // Wait until job reaches Processing (HELD inside MANUAL_HOLD).
    let hold_deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let j: BookingJobRecord = client
            .get(format!("{n1_url}/api/booking-requests/{}", acc.request_id))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        if j.status == JobStatus::Processing {
            break;
        }
        assert!(Instant::now() < hold_deadline, "job never entered HELD");
        sleep(Duration::from_millis(20)).await;
    }

    // Evict N1 via EpochCommit ({2, 3, 4}, epoch 2) while N1 is holding CS!
    let evict_commit = EpochCommit {
        run_id: TEST_RUN_ID.into(),
        proposer_id: 2,
        receiver_id: 1,
        committed_epoch: 2,
        committed_members: vec![2, 3, 4],
        voters: vec![2, 3, 4],
        reason: "evict N1 while HELD".into(),
    };
    let evict_resp = client
        .post(format!("{n1_url}/internal/fd/epoch-commit"))
        .header(INTERNAL_TOKEN_HEADER, TEST_TOKEN)
        .json(&evict_commit)
        .send()
        .await
        .unwrap();
    assert_eq!(evict_resp.status(), StatusCode::ACCEPTED);

    // Release MANUAL_HOLD -> N1 MUST re-check `is_holding_all && is_synced` and abort
    // with `NODE_EVICTED_BEFORE_COMMIT` WITHOUT EVER calling `/internal/storage/bookings`!
    let rel_resp = client
        .post(format!("{n1_url}/api/node/cs/release"))
        .send()
        .await
        .unwrap();
    assert_eq!(rel_resp.status(), StatusCode::OK);

    let term =
        poll_job_until_terminal(&client, &n1_url, acc.request_id, Duration::from_secs(4)).await;
    assert_eq!(term.status, JobStatus::Failed);
    assert_eq!(
        term.error_code.as_deref(),
        Some("NODE_EVICTED_BEFORE_COMMIT")
    );
    assert!(
        !storage_called.load(Ordering::SeqCst),
        "evicted node must NEVER call Storage Gateway after losing HELD/is_synced"
    );
}

// =========================================================================
// Test 11: Telemetry retries failed batch once and reports TelemetryDropped (#B7)
// =========================================================================
#[tokio::test]
async fn telemetry_retries_failed_batch_and_reports_telemetry_dropped_on_recovery() {
    let ingest_attempts = Arc::new(AtomicUsize::new(0));
    let received_events = Arc::new(Mutex::new(Vec::<TelemetryEvent>::new()));

    let att_c = Arc::clone(&ingest_attempts);
    let rec_c = Arc::clone(&received_events);

    // Fail the first 2 HTTP POSTs (initial + 150ms retry of batch 1), then succeed for batch 2.
    let mock_mon_url = spawn_custom_router(Router::new().route(
        "/internal/events",
        post(move |Json(batch): Json<Vec<TelemetryEvent>>| {
            let att = Arc::clone(&att_c);
            let rec = Arc::clone(&rec_c);
            async move {
                let n = att.fetch_add(1, Ordering::SeqCst);
                if n < 2 {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    rec.lock().unwrap().extend(batch);
                    StatusCode::ACCEPTED
                }
            }
        }),
    ))
    .await;

    let sender = crate::telemetry::TelemetrySender::spawn(
        1,
        mock_mon_url,
        TEST_TOKEN.into(),
        reqwest::Client::new(),
    );

    // Batch 1: both initial attempt and 150ms retry fail -> dropped counter incremented.
    sender.emit(
        TEST_RUN_ID.into(),
        1,
        1,
        EventKind::NodeStarted,
        None,
        None,
        None,
        None,
        json!({}),
    );

    // Wait until both attempts of Batch 1 have fired.
    let dl1 = Instant::now() + Duration::from_secs(3);
    while ingest_attempts.load(Ordering::SeqCst) < 2 {
        assert!(Instant::now() < dl1, "telemetry did not retry failed batch");
        sleep(Duration::from_millis(20)).await;
    }
    sleep(Duration::from_millis(40)).await;

    // Batch 2: succeeds and MUST include a `TelemetryDropped` event with `dropped_count >= 1`!
    sender.emit(
        TEST_RUN_ID.into(),
        1,
        2,
        EventKind::Heartbeat,
        None,
        None,
        None,
        None,
        json!({}),
    );

    let dl2 = Instant::now() + Duration::from_secs(3);
    loop {
        let found = {
            let evs = received_events.lock().unwrap();
            if let Some(drop_ev) = evs.iter().find(|e| e.kind == EventKind::TelemetryDropped) {
                assert!(
                    drop_ev.data["dropped_count"].as_u64().unwrap_or(0) >= 1,
                    "TelemetryDropped must record lost events from failed HTTP batch"
                );
                true
            } else {
                false
            }
        };
        if found {
            break;
        }
        assert!(
            Instant::now() < dl2,
            "expected TelemetryDropped marker after failed batch recovery"
        );
        sleep(Duration::from_millis(20)).await;
    }
}
