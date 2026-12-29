//! Smoke test for the daemon. Spawns a node in-process against a
//! tempdir, hits its RPC over loopback, then signals shutdown.

// The private-network build refuses to start without a private profile, and the
// devnet build with anything but the settings of its devnet.
#![cfg(not(any(feature = "private-network", feature = "devnet-fast")))]

use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

async fn http_call(addr: std::net::SocketAddr, body: Value) -> Value {
    let body_str = body.to_string();
    let req = format!(
        "POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    );
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut response = String::new();
    stream.read_to_string(&mut response).await.expect("read");
    let body = response.split("\r\n\r\n").nth(1).unwrap_or("");
    serde_json::from_str(body).expect("non-json response")
}

#[tokio::test]
async fn node_starts_serves_rpc_and_shuts_down_cleanly() {
    runtime_smoke(tron_chainbase::KvEngine::Rocksdb).await;
}
#[tokio::test]
async fn tidesdb_node_starts_serves_rpc_and_shuts_down_cleanly() {
    runtime_smoke(tron_chainbase::KvEngine::Tidesdb).await;
}
/// Only a guard against a node that hangs; how long a start or a stop takes
/// depends on the machine.
const HANG_GUARD: Duration = Duration::from_secs(120);

async fn runtime_smoke(engine: tron_chainbase::KvEngine) {
    let data_dir = tempfile::tempdir().unwrap();
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.path().into();
    config.storage.backend = engine;
    config.storage.write_buffer_size_mb = 1;
    config.storage.max_open_files = 32;
    config.storage.tidesdb.write_buffer_size_mb = 1;
    config.storage.tidesdb.block_cache_mb = 1;
    config.storage.tidesdb.max_open_sstables = 64;
    // Bind on :0 by tweaking the host+port via TcpListener pre-binding —
    // we ask the OS for a free port up front and pass it through.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let bound = listener.local_addr().unwrap();
    drop(listener); // give the port back; the daemon will rebind.
    config.rpc.host = "127.0.0.1".into();
    config.rpc.port = bound.port();
    config.p2p.disabled = true; // no peers — RPC-only
                                // Disable every other server so two parallel smoke tests don't
                                // fight over their default ports.
    config.metrics.disabled = true;
    config.grpc.disabled = true;
    config.http.disabled = true;

    let shutdown = tron_node::ShutdownSignal::new();
    let shutdown_handle = shutdown.clone();

    let run_task = tokio::spawn(async move { tron_node::run(config, shutdown).await });

    // Wait until the RPC server answers or the node has ended.
    let start = std::time::Instant::now();
    let resp = loop {
        if run_task.is_finished() {
            panic!("the node ended before its RPC came up: {:?}", run_task.await);
        }
        assert!(start.elapsed() < HANG_GUARD, "RPC never came up");
        if let Ok(stream) = TcpStream::connect(bound).await {
            drop(stream);
            // Port is open — issue the actual request.
            break http_call(
                bound,
                json!({"jsonrpc":"2.0","method":"eth_chainId","id":1}),
            )
            .await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(resp["result"], "0x2b6653dc");

    // Verify the head block was initialized to 0 (genesis applied).
    let resp = http_call(
        bound,
        json!({"jsonrpc":"2.0","method":"eth_blockNumber","id":2}),
    )
    .await;
    assert_eq!(resp["result"], "0x0");

    shutdown_handle.shutdown();
    let result = tokio::time::timeout(HANG_GUARD, run_task)
        .await
        .expect("node didn't shut down in time");
    result.expect("join").expect("run");
}

#[tokio::test]
async fn node_no_rpc_no_sync_still_opens_storage() {
    let data_dir = tempfile::tempdir().unwrap();
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.path().into();
    config.rpc.disabled = true;
    config.p2p.disabled = true;
    config.metrics.disabled = true;
    config.grpc.disabled = true;
    config.http.disabled = true;

    let shutdown = tron_node::ShutdownSignal::new();
    let shutdown_handle = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        shutdown_handle.shutdown();
    });
    tron_node::run(config, shutdown).await.expect("run");
    // Storage tree should exist on disk now (java-tron-style `database/`).
    assert!(data_dir.path().join("database").exists());
}

/// A node over a data directory with a java-tron checkpoint in it, stopped as
/// soon as it runs. Its tokio runtime ends with it: a task that outlives `run`
/// would still hold the stores when the test opens them again.
fn run_over_checkpoint(data_dir: &std::path::Path) -> Result<(), tron_node::RunError> {
    run_with(data_dir, Default::default())
}

fn run_with(data_dir: &std::path::Path, committee: tron_node::config::CommitteeConfig) -> Result<(), tron_node::RunError> {
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.to_path_buf();
    config.committee = committee;
    config.rpc.disabled = true;
    config.p2p.disabled = true;
    config.metrics.disabled = true;
    config.grpc.disabled = true;
    config.http.disabled = true;
    let shutdown = tron_node::ShutdownSignal::new();
    shutdown.shutdown();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ended = runtime.block_on(tron_node::run(config, shutdown));
    drop(runtime);
    ended
}

/// java-tron does not start over a checkpoint it cannot replay
/// (`SnapshotManager.recover`): the stores may be half a flush behind their
/// head. The checkpoint is left for the next start.
#[test]
fn a_node_does_not_start_over_a_java_checkpoint_it_cannot_replay() {
    for checkpoint in ["tmp", "checkpoint/1700000000000"] {
        let data_dir = tempfile::tempdir().unwrap();
        let store = data_dir.path().join("database").join(checkpoint);
        std::fs::create_dir_all(&store).unwrap();
        std::fs::write(store.join("CURRENT"), "MANIFEST-000001\n").unwrap();
        let error = run_over_checkpoint(data_dir.path()).expect_err("no state to go on from").to_string();
        assert!(error.contains("java-tron checkpoint"), "{error}");
        assert!(store.join("CURRENT").exists());
    }
}

/// A batch java wrote half is no reason to go on from the one before it.
#[test]
fn a_node_does_not_start_over_the_batch_before_an_incomplete_one() {
    use tron_chainbase::{KvBackend, RocksDbBackend};
    let data_dir = tempfile::tempdir().unwrap();
    let checkpoint = data_dir.path().join("database/checkpoint");
    let (older, latest) = (checkpoint.join("1700000000000"), checkpoint.join("1700000001000"));
    for batch in [&older, &latest] {
        std::fs::create_dir_all(batch).unwrap();
        let written = RocksDbBackend::open(batch).unwrap();
        written.put(&[&[0, 0, 0, 10][..], b"properties", b"REPLAYED"].concat(), &[3, 1]).unwrap();
    }
    std::fs::remove_file(latest.join("CURRENT")).unwrap();
    let error = run_over_checkpoint(data_dir.path()).expect_err("the latest state is not whole").to_string();
    assert!(error.contains("java-tron checkpoint"), "{error}");
    assert!(older.join("CURRENT").exists() && latest.exists());
    let properties = RocksDbBackend::open_read_only(&data_dir.path().join("database/properties")).unwrap();
    assert_eq!(properties.get(b"REPLAYED").unwrap(), None);
}

/// java starts from the batches of the last two minutes before its latest one
/// (`SnapshotManager.checkV2`): what an older one says is in the stores already,
/// or was changed since.
#[test]
fn a_node_replays_the_batches_java_would_start_from() {
    use tron_chainbase::{KvBackend, MemBackend, RocksDbBackend};
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(MemBackend::default()));
    let key = |name: &[u8]| [&[0, 0, 0, 10][..], b"properties", name].concat();
    for (age, old_batch_counts) in [(120_000, true), (120_001, false)] {
        let data_dir = tempfile::tempdir().unwrap();
        let database = data_dir.path().join("database");
        let latest = 1_700_000_000_000_u64;
        for (path, key, value) in [
            ("properties".to_string(), b"K".to_vec(), &b"9"[..]),
            (format!("checkpoint/{}", latest - age), key(b"K"), &b"\x031"[..]),
            (format!("checkpoint/{latest}"), key(b"Z"), &b"\x032"[..]),
        ] {
            std::fs::create_dir_all(database.join(&path)).unwrap();
            RocksDbBackend::open(database.join(path)).unwrap().put(&key, value).unwrap();
        }
        run_over_checkpoint(data_dir.path()).expect("run");
        let properties = RocksDbBackend::open_read_only(&database.join("properties")).unwrap();
        let expected = if old_batch_counts { b"1" } else { b"9" };
        assert_eq!(properties.get(b"K").unwrap().as_deref(), Some(&expected[..]), "{age} ms");
        assert_eq!(properties.get(b"Z").unwrap().as_deref(), Some(&b"2"[..]), "{age} ms");
        assert!(!database.join("checkpoint").exists(), "{age} ms");
        drop(properties);
    }
}

/// A checkpoint with rows is replayed once and is gone; one already emptied is
/// no reason to stop and stays where it is.
#[test]
fn a_node_starts_over_a_java_checkpoint_replayed_or_empty() {
    use tron_chainbase::{KvBackend, MemBackend, RocksDbBackend};
    // The first node of a process gives its `account-asset` store to the whole
    // process, which then never closes it. Put another there before, so that
    // the second start finds every store closed.
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(MemBackend::default()));
    let row = |value: &[u8]| ([&[0, 0, 0, 10][..], b"properties", b"REPLAYED"].concat(), [&[3][..], value].concat());
    for (checkpoint, rows) in [("tmp", true), ("checkpoint/1700000000000", true), ("tmp", false)] {
        let data_dir = tempfile::tempdir().unwrap();
        let database = data_dir.path().join("database");
        let store = database.join(checkpoint);
        std::fs::create_dir_all(&store).unwrap();
        // Beside batches of its own a V2 node may still have an old V1 store:
        // it is not replayed, now or at the next start.
        let old = database.join("tmp");
        for (path, value) in [(&old, b"old"), (&store, b"new")] {
            std::fs::create_dir_all(path).unwrap();
            let written = RocksDbBackend::open(path).unwrap();
            if rows {
                let (key, value) = row(value);
                written.put(&key, &value).unwrap();
            }
        }
        for _ in 0..2 {
            run_over_checkpoint(data_dir.path()).expect("run");
            assert_eq!(store.exists(), !rows, "{checkpoint}");
            assert_eq!(old.exists(), !rows, "{checkpoint}");
            let properties = RocksDbBackend::open_read_only(&database.join("properties")).unwrap();
            assert_eq!(properties.get(b"REPLAYED").unwrap(), rows.then(|| b"new".to_vec()), "{checkpoint}");
        }
    }
}

/// Settings of a node without peers and with no interface open.
fn quiet(data_dir: &std::path::Path) -> tron_node::NodeConfig {
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.into();
    config.p2p.disabled = true;
    config.rpc.disabled = true;
    config.metrics.disabled = true;
    config.grpc.disabled = true;
    config.http.disabled = true;
    config
}

/// While another program answers on the node's port, the reader at the other end
/// of the uplink gets nothing; afterwards it gets the node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_uplink_lends_nothing_until_the_node_has_its_addresses() {
    mod certs {
        include!(concat!(env!("CARGO_MANIFEST_DIR"), "/../uplink/src/test_certs.rs"));
    }
    let dir = tempfile::tempdir().unwrap();
    let pem = |name: &str| dir.path().join(name);
    for (name, text) in [
        ("a.pem", certs::LISTENER_CERT),
        ("a.key", certs::LISTENER_KEY),
        ("b.pem", certs::NODE_CERT),
        ("b.key", certs::NODE_KEY),
    ] {
        std::fs::write(pem(name), text).unwrap();
    }
    let any: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let another = tokio::net::TcpListener::bind(any).await.unwrap();
    let address = another.local_addr().unwrap();
    let another = tokio::spawn(async move {
        while let Ok((mut stream, _)) = another.accept().await {
            let _ = stream.write_all(b"another program").await;
        }
    });
    let reader = uplink::listen(
        uplink::ListenConfig {
            listen: any,
            cert_file: pem("a.pem"),
            key_file: pem("a.key"),
            node_cert_file: pem("b.pem"),
            services: [("http".to_owned(), any)].into(),
        },
        std::sync::Arc::new(|_: &str| {}),
    )
    .await
    .unwrap();

    let mut config = quiet(&dir.path().join("data"));
    config.http.disabled = false;
    config.http.host = "127.0.0.1".into();
    config.http.port = address.port();
    config.uplink = Some(uplink::DialConfig {
        server: reader.listen.to_string(),
        server_cert_file: pem("a.pem"),
        cert_file: pem("b.pem"),
        key_file: pem("b.key"),
        services: [("http".to_owned(), address)].into(),
    });
    let shutdown = tron_node::ShutdownSignal::new();
    let node = tokio::spawn(tron_node::run(config, shutdown.clone()));

    let lent = reader.services["http"];
    let ask = || async move {
        let mut stream = TcpStream::connect(lent).await.unwrap();
        let _ = stream
            .write_all(b"GET /wallet/getnowblock HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await;
        let mut answer = Vec::new();
        let _ = stream.read_to_end(&mut answer).await;
        String::from_utf8(answer).unwrap()
    };
    let began = std::time::Instant::now();
    while began.elapsed() < Duration::from_secs(3) {
        assert_eq!(ask().await, "", "answered before the node had its address");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!node.is_finished());
    another.abort();
    let _ = another.await;
    let answer = tokio::time::timeout(HANG_GUARD, async {
        loop {
            let answer = ask().await;
            if !answer.is_empty() {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the reader is never served");
    assert!(answer.contains("block_header"), "{answer}");
    shutdown.shutdown();
    tokio::time::timeout(HANG_GUARD, node).await.expect("hangs").unwrap().expect("run");

    // Nor after the node has ended, with the runtime it ran in still alive.
    let later = tokio::net::TcpListener::bind(address).await.unwrap();
    let asked = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = asked.clone();
    let later = tokio::spawn(async move {
        while let Ok((mut stream, _)) = later.accept().await {
            count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _ = stream.write_all(b"a program that came later").await;
        }
    });
    for _ in 0..10 {
        assert_eq!(ask().await, "", "answered after the node had ended");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 0);
    later.abort();
}

/// A stop while the node waits for an address is an orderly end, whether the
/// address stays in use or comes free just then; nothing is served after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_the_wait_for_an_address_is_an_orderly_end() {
    for comes_free in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let ports = [(); 3].map(|()| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let [metrics, grpc, http] = ports.each_ref().map(|l| l.local_addr().unwrap());
        let [free_1, held, free_2] = ports;
        drop((free_1, free_2));
        let mut config = quiet(dir.path());
        config.metrics.disabled = false;
        config.metrics.host = "127.0.0.1".into();
        config.metrics.port = metrics.port();
        config.grpc.disabled = false;
        config.grpc.host = "127.0.0.1".into();
        config.grpc.port = grpc.port();
        config.http.disabled = false;
        config.http.host = "127.0.0.1".into();
        config.http.port = http.port();
        let shutdown = tron_node::ShutdownSignal::new();
        let node = tokio::spawn(tron_node::run(config, shutdown.clone()));
        // The addresses are taken in this order: the metrics' is there, so the
        // node is at that of gRPC.
        tokio::time::timeout(HANG_GUARD, async {
            while TcpStream::connect(metrics).await.is_err() {
                assert!(!node.is_finished());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the node never came to its addresses");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!node.is_finished());
        shutdown.shutdown();
        let held = (!comes_free).then_some(held);
        while !node.is_finished() {
            assert!(TcpStream::connect(http).await.is_err(), "HTTP opens after the stop");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        node.await.unwrap().expect("an orderly end");
        drop(held);
    }
}

/// Without the height of the final block no change of branch is judged. Whoever is to apply blocks
/// writes 0 where a database lacks it, also a node whose committee settings are wrong, which
/// leaves the other settings as they are, and a replay.
#[test]
fn whoever_applies_blocks_has_a_final_height() {
    use tron_chainbase::{dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, KvBackend, MemBackend, RocksDbBackend};
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(MemBackend::default()));
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    let at = data_dir.join("database/properties");
    let height = || RocksDbBackend::open_read_only(&at).unwrap().get(LATEST_SOLIDIFIED_BLOCK_NUM).unwrap();
    let forget = || RocksDbBackend::open(&at).unwrap().delete(LATEST_SOLIDIFIED_BLOCK_NUM).unwrap();
    run_with(&data_dir, Default::default()).expect("the first start");
    assert_eq!(height(), Some(vec![0; 8]));

    forget();
    let wrong = tron_node::config::CommitteeConfig { allow_old_reward_opt: 1, ..Default::default() };
    run_with(&data_dir, wrong).expect("a start with wrong committee settings");
    assert_eq!(height(), Some(vec![0; 8]));

    forget();
    let blocks = data_dir.join("no blocks");
    std::fs::write(&blocks, []).unwrap();
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.clone();
    tron_node::run_replay(&config, &blocks, Some(1), false).expect("a replay");
    assert_eq!(height(), Some(vec![0; 8]));
}

fn set_final_height(data_dir: &std::path::Path, row: Option<&[u8]>) {
    use tron_chainbase::{dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM as KEY, KvBackend, RocksDbBackend};
    let settings = RocksDbBackend::open(&data_dir.join("database/properties")).unwrap();
    match row {
        Some(row) => settings.put(KEY, row).unwrap(),
        None => settings.delete(KEY).unwrap(),
    }
}

/// `final-blocks.json` with these ids from block 1 on.
fn record_final(data_dir: &std::path::Path, ids: &[&str]) {
    let blocks: Vec<_> = (1..).zip(ids).map(|(height, id)| format!(r#""{height}":"{id}""#)).collect();
    std::fs::write(data_dir.join("final-blocks.json"), format!(r#"{{"format":1,"blocks":{{{}}}}}"#, blocks.join(","))).unwrap();
}

fn hex_id(block: &tron_proto::Block) -> String {
    hex::encode(tron_types::block_id_from_block(block).unwrap().as_bytes())
}

fn replay(data_dir: &std::path::Path, block: &tron_proto::Block) -> Result<(u64, i64), String> {
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.to_path_buf();
    let (file, bytes) = (data_dir.join("blocks"), prost::Message::encode_to_vec(block));
    std::fs::write(&file, [&(bytes.len() as i32).to_be_bytes()[..], &bytes].concat()).unwrap();
    let report = tron_node::run_replay(&config, &file, Some(1), false).map_err(|e| e.to_string())?;
    Ok((report.applied, report.head))
}

/// A base at its beginning that awaits block 1, which was final, and another block 1.
fn a_base_that_awaits_block_1() -> (tempfile::TempDir, tron_proto::Block, tron_proto::Block) {
    use tron_chainbase::{KvBackend, MemBackend, RocksDbBackend};
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(MemBackend::default()));
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    run_with(&data_dir, Default::default()).expect("the first start");
    let database = data_dir.join("database");
    let genesis = RocksDbBackend::open_read_only(&database.join("block-index")).unwrap().get(&[0; 8]).unwrap().unwrap();
    set_final_height(&data_dir, Some(&1i64.to_be_bytes()));
    let block = |timestamp: i64| {
        let raw = tron_proto::block_header::Raw {
            number: 1,
            parent_hash: genesis.clone(),
            timestamp,
            witness_address: hex_literal::hex!("412e988a386a799f506693793c6a5af6b54dfaabfb").to_vec(),
            tx_trie_root: tron_types::calc_tx_trie_root(&[]).map_or_else(Vec::new, |root| root.to_vec()),
            ..Default::default()
        };
        let header = tron_proto::BlockHeader { raw_data: Some(raw), ..Default::default() };
        let mut block = tron_proto::Block { block_header: Some(header), transactions: vec![] };
        let key = hex_literal::hex!("1234567890123456789012345678901234567890123456789012345678901234");
        tron_types::sign_block(&mut block, &key).unwrap();
        block
    };
    let (was_final, other) = (block(1_600_000_000_000), block(1_600_000_003_000));
    record_final(&data_dir, &[&hex_id(&was_final)]);
    (dir, was_final, other)
}

/// A replay takes another block no more than a node does: it ends there with nothing applied. The one
/// that was final goes through.
#[test]
fn a_replay_applies_no_other_block_than_the_one_that_was_final() {
    let (dir, was_final, other) = a_base_that_awaits_block_1();
    let data_dir = dir.path().to_path_buf();
    assert_eq!(replay(&data_dir, &other), Ok((0, 0)));
    assert_eq!(replay(&data_dir, &was_final), Ok((1, 1)));
    // It has come again, and the next start needs the record no more.
    let record = data_dir.join("final-blocks.json");
    assert!(record.exists());
    run_with(&data_dir, Default::default()).unwrap();
    assert!(!record.exists());
}

/// The record of the blocks that were final is compared with the chain before it goes, wherever the
/// last block stands. What contradicts it stops the start and leaves it where it is.
#[test]
fn the_record_goes_only_when_the_chain_agrees_with_it() {
    let (dir, was_final, other) = a_base_that_awaits_block_1();
    let data_dir = dir.path().to_path_buf();
    let record = data_dir.join("final-blocks.json");
    let refused = |why: &str| {
        let start = run_with(&data_dir, Default::default()).map_err(|e| e.to_string());
        for ended in [start, replay(&data_dir, &other).map(drop)] {
            assert!(matches!(&ended, Err(e) if e.contains(why)), "{why}: {ended:?}");
        }
        assert!(record.exists(), "{why}");
    };
    // The final height is lost, or lower than what was final. The second start is as strict.
    let long = |height: i64| height.to_be_bytes().to_vec();
    for (row, why) in [(Some(long(0)), "final height is 0"), (None, "final height"), (Some(vec![1]), "final height")] {
        set_final_height(&data_dir, row.as_deref());
        for _ in 0..2 {
            refused(why);
        }
    }
    set_final_height(&data_dir, Some(&long(1)));
    assert_eq!(replay(&data_dir, &was_final), Ok((1, 1)));
    // The last block is at the last one of the record, or above it, and is another.
    let last = format!("{:016x}{}", 2, "ab".repeat(24));
    record_final(&data_dir, &[&hex_id(&other)]);
    refused("not the one that was final");
    record_final(&data_dir, &[&hex_id(&other), &last]);
    set_final_height(&data_dir, Some(&long(2)));
    refused("not the one that was final");
    // On the way, where the blocks agree so far, it stays and nothing is refused.
    record_final(&data_dir, &[&hex_id(&was_final), &last]);
    run_with(&data_dir, Default::default()).unwrap();
    assert!(record.exists());
    // The height has fallen behind the last block of the record, which has not come.
    set_final_height(&data_dir, Some(&long(1)));
    refused("final height is 1");
    // Another base has taken the place of this one, without the record.
    record_final(&data_dir, &[&hex_id(&was_final)]);
    std::fs::remove_dir_all(data_dir.join("database")).unwrap();
    refused("final-blocks.json");
}

/// Blocks that were final are taken back, and the data directory does not say which they were (an
/// earlier build did that): others could take their place, so nobody applies blocks to it.
#[test]
fn nobody_goes_on_below_a_final_height_whose_blocks_are_not_known() {
    use tron_chainbase::{dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, KvBackend, MemBackend, RocksDbBackend};
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(MemBackend::default()));
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().to_path_buf();
    run_with(&data_dir, Default::default()).expect("the first start");
    let at = data_dir.join("database/properties");
    let set = |height: i64| RocksDbBackend::open(&at).unwrap().put(LATEST_SOLIDIFIED_BLOCK_NUM, &height.to_be_bytes()).unwrap();
    let blocks = data_dir.join("no blocks");
    std::fs::write(&blocks, []).unwrap();
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.clone();
    let id = |height: u8| format!("{:016x}{}", height, "ab".repeat(24));
    let record = |kept: &str| std::fs::write(data_dir.join("final-blocks.json"), kept).unwrap();
    let both = || {
        let start = run_with(&data_dir, Default::default()).map_err(|e| e.to_string());
        [start, tron_node::run_replay(&config, &blocks, Some(1), false).map(drop).map_err(|e| e.to_string())]
    };
    set(2);
    let refused = |why: &str| both().iter().all(|ended| matches!(ended, Err(e) if e.contains(why)));
    assert!(refused("begin from a snapshot"));
    record(&format!(r#"{{"format":1,"blocks":{{"1":"{}"}}}}"#, id(1)));
    assert!(refused("begin from a snapshot"), "of block 2 nothing is known");
    record(&format!(r#"{{"format":2,"blocks":{{"1":"{}","2":"{}"}}}}"#, id(1), id(2)));
    assert!(refused("format 2"));
    record(&format!(r#"{{"format":1,"blocks":{{"1":"{}","2":"{}"}}}}"#, id(1), id(3)));
    assert!(refused("final-blocks.json"));
    record(&format!(r#"{{"format":1,"blocks":{{"0":"{}","1":"{}","2":"{}"}}}}"#, id(0), id(1), id(2)));
    assert!(refused("not the one that was final"));
    record(&format!(r#"{{"format":1,"blocks":{{"1":"{}","2":"{}"}}}}"#, id(1), id(2)));
    assert_eq!(both(), [Ok(()), Ok(())]);
    assert!(data_dir.join("final-blocks.json").exists());
    // A lower final height does not say that they have come.
    set(0);
    assert!(refused("final height is 0"));
    assert!(data_dir.join("final-blocks.json").exists());
}

/// A node of a cluster, or one that is none any more, stopped as soon as it answers, which
/// is after its start. Its certificates are not there, so one of a cluster does not get past
/// them.
fn run_of_a_cluster(data_dir: &std::path::Path, assisted: bool) -> Result<(), tron_node::RunError> {
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(tron_chainbase::MemBackend::default()));
    let mut config = tron_node::NodeConfig::default();
    config.data_dir = data_dir.to_path_buf();
    config.storage.write_buffer_size_mb = 1;
    config.storage.max_open_files = 32;
    let address = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    config.rpc.host = "127.0.0.1".into();
    config.rpc.port = address.port();
    config.p2p.disabled = true;
    config.metrics.disabled = true;
    config.grpc.disabled = true;
    config.http.disabled = true;
    config.index.enable = true;
    config.index.firehose.enable = true;
    config.assist.enable = assisted;
    config.assist.bootstrap = false;
    config.assist.trusted_cluster = true;
    config.assist.node_id = "one".into();
    for file in [&mut config.assist.certificate_file, &mut config.assist.private_key_file, &mut config.assist.client_ca_file] {
        *file = data_dir.join("no-such-file").display().to_string().into();
    }
    let shutdown = tron_node::ShutdownSignal::new();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ended = runtime.block_on(async {
        let node = tokio::spawn(tron_node::run(config, shutdown.clone()));
        let answers = async || {
            let mut stream = TcpStream::connect(address).await.ok()?;
            stream.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await.ok()?;
            stream.read_u8().await.ok()
        };
        tokio::time::timeout(HANG_GUARD, async {
            while !node.is_finished() && answers().await.is_none() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            shutdown.shutdown();
            node.await.unwrap()
        })
        .await
        .expect("the node hangs")
    });
    drop(runtime);
    ended
}

/// What `run` left of `data_dir`, but for the file its lock is on.
fn listed(dir: &std::path::Path) -> Vec<(std::path::PathBuf, Option<Vec<u8>>)> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => {
                found.extend(listed(&path));
                found.push((path, None));
            }
            false if path.ends_with(".lock") => {}
            false => found.push((path.clone(), Some(std::fs::read(&path).unwrap()))),
        }
    }
    found.sort();
    found
}

/// What assisted sync began and did not finish is a matter of the disk, whatever the
/// configuration says now. A start that will not finish it, or cannot know whether it
/// can, ends before a store is opened and writes nothing.
#[test]
fn a_node_does_not_start_over_an_unfinished_change_it_will_not_finish() {
    use tron_node::assisted_sync::{bootstrap, journal};
    let meta = |profile: Vec<u8>| {
        let zeros = vec![0; 32];
        let (network, anchor_id, anchor_digest) = (zeros.clone(), zeros.clone(), zeros);
        let meta = journal::Meta { format: journal::FORMAT, network, profile, anchor_height: 0, anchor_id, anchor_digest, floor: 1 };
        Some(serde_json::to_vec(&meta).unwrap())
    };
    let former = || meta(vec![3; 32]);
    let mut wrong = Vec::new();
    for unfinished in ["incoming.pb", "rewind.json"] {
        for (what, assisted, donor) in [
            ("off, a former version", false, former()),
            ("off, this version", false, meta(bootstrap::profile())),
            ("off, no donor.json", false, None),
            ("on, a former version", true, former()),
            ("on, no donor.json", true, None),
            ("on, a donor.json that says nothing", true, Some(b"{".to_vec())),
            ("on, a donor.json that cannot be read", true, None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let root = dir.path().join("assisted-sync");
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join(unfinished), b"unfinished").unwrap();
            if let Some(donor) = donor {
                std::fs::write(root.join("donor.json"), donor).unwrap();
            }
            if what.ends_with("cannot be read") {
                std::fs::create_dir(root.join("donor.json")).unwrap();
            }
            let before = listed(dir.path());
            let ended = run_of_a_cluster(dir.path(), assisted).map_err(|e| e.to_string());
            let named = ended.as_ref().is_err_and(|why| {
                why.contains(root.join(unfinished).to_str().unwrap()) && why.contains("not finished")
            });
            if !named || dir.path().join("database").exists() || listed(dir.path()) != before {
                wrong.push((unfinished, what, dir.path().join("database").exists(), ended));
            }
        }
    }
    // That there is none is not known where nobody can look.
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("assisted-sync"), b"").unwrap();
    let ended = run_of_a_cluster(dir.path(), false).map_err(|e| e.to_string());
    if !ended.as_ref().is_err_and(|why| why.contains("assisted-sync/incoming.pb")) || dir.path().join("database").exists() {
        wrong.push(("", "a file in the place of the directory", dir.path().join("database").exists(), ended));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Without a journal a node starts, with assisted sync and without, and what this
/// version left unfinished it goes on with.
#[test]
fn a_node_starts_without_a_journal_and_goes_on_with_its_own() {
    use tron_node::assisted_sync::{bootstrap, journal};
    let alone = tempfile::tempdir().unwrap();
    run_of_a_cluster(alone.path(), false).expect("run");
    assert!(alone.path().join("database").exists() && !alone.path().join("assisted-sync").exists());

    let dir = tempfile::tempdir().unwrap();
    let ended = || run_of_a_cluster(dir.path(), true).unwrap_err().to_string();
    let no_certificate = ended();
    let donor = std::fs::read(dir.path().join("assisted-sync/donor.json")).expect(&no_certificate);
    assert_eq!(serde_json::from_slice::<journal::Meta>(&donor).unwrap().profile, bootstrap::profile());
    // It is read, and there is no block in it.
    std::fs::write(dir.path().join("assisted-sync/incoming.pb"), b"unfinished").unwrap();
    let why = ended();
    assert!(why != no_certificate && !why.contains("not finished"), "{why}");
}

/// While a change is not finished the state is not one of any block, and nothing of the
/// pool is judged by it: its rows stay as they are until the change is finished.
#[test]
fn the_pool_is_restored_only_over_a_finished_state() {
    use tron_chainbase::{KvBackend, RocksDbBackend};
    let mut seen = Vec::new();
    for assisted in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        // One of a cluster ends at its certificates, which is after the recovery.
        let run = || run_of_a_cluster(dir.path(), assisted).err().map(|e| e.to_string());
        let no_certificate = run();
        assert_eq!(no_certificate.is_some(), assisted, "{no_certificate:?}");
        let pool = dir.path().join("database/mempool");
        // Whoever judges it throws it away.
        RocksDbBackend::open(&pool).unwrap().put(&[7; 32], b"no transaction").unwrap();
        let there = || RocksDbBackend::open(&pool).unwrap().contains(&[7; 32]).unwrap();
        if assisted {
            let unfinished = dir.path().join("assisted-sync/incoming.pb");
            std::fs::write(&unfinished, b"unfinished").unwrap();
            let why = run();
            assert!(why.is_some() && why != no_certificate, "{why:?}");
            seen.push(("not recovered", there()));
            std::fs::remove_file(&unfinished).unwrap();
        }
        assert_eq!(run(), no_certificate);
        seen.push((if assisted { "recovered" } else { "assisted sync is off" }, there()));
    }
    assert_eq!(seen, [("assisted sync is off", false), ("not recovered", true), ("recovered", false)]);
}

/// The commands that work on a data directory of a stopped node do not finish a change
/// either: over one that is not finished they do nothing.
#[test]
fn no_command_works_over_an_unfinished_change() {
    use tron_node::{admin, snapshot_export as export, snapshot_import as import, OpenedStores};
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(tron_chainbase::MemBackend::default()));
    let (dir, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (data, empty) = (dir.path().join("data"), other.path().join("empty"));
    drop(OpenedStores::open_tuned(&data, 1, 32).unwrap());
    // That of a change of branch has the ids of the blocks and the SHA-256 of these.
    let mut note: Vec<u8> = (1..=2u64).flat_map(|height| [&height.to_be_bytes()[..], &[7; 24]].concat()).collect();
    note.extend_from_slice(&tron_crypto::hash::sha256(&note));
    let changes = [
        ("assisted-sync/rewind.json", &b"unfinished"[..], ["rewind.json", "not finished"]),
        ("change-of-branch", &note[..], ["a stop has cut a change of branch above block 1", "Nothing is touched"]),
    ];
    let (from, to) = (data.join("database"), dir.path().join("to"));
    fn said<T, E: std::fmt::Display>(ended: Result<T, E>) -> Option<String> {
        ended.err().map(|e| e.to_string())
    }
    let mut wrong = Vec::new();
    for (file, content, words) in changes {
        for data in [&data, &empty] {
            std::fs::create_dir_all(data.join(file).parent().unwrap()).unwrap();
            std::fs::write(data.join(file), content).unwrap();
        }
        for (what, said) in [
            ("open", said(OpenedStores::open_tuned(&data, 1, 32))),
            ("compact", said(admin::compact_all(&data))),
            ("db root", said(admin::db_root(&data))),
            ("db lite", said(admin::db_lite(&data, &to, 1))),
            ("export", said(export::export_to_tarball(&data, &to, export::Compression::None))),
            ("export by checkpoint", said(export::export_via_checkpoint(&data, &to))),
            ("import", said(import::import_from_directory(&from, &empty, import::ImportMode::Copy, false))),
            ("import live", said(import::import_live(&from, &empty, None, false))),
        ] {
            if !said.as_ref().is_some_and(|why| words.iter().all(|word| why.contains(word))) || to.exists() {
                wrong.push((file, what, said, to.exists()));
            }
            let _ = std::fs::remove_dir_all(&to).or_else(|_| std::fs::remove_file(&to));
        }
        for data in [&data, &empty] {
            std::fs::remove_file(data.join(file)).unwrap();
        }
    }
    assert!(!empty.join("database").exists(), "{wrong:#?}");
    assert!(wrong.is_empty(), "{wrong:#?}");
}
