//! Integration tests for the `/v1/archive/*` historical-state
//! endpoints: coverage validation, at-height account reads through the
//! ordinary presentation path, and the disabled-archive error shape.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use http_body_util::BodyExt;
use prost::Message as _;
use tower::ServiceExt;
use tron_chainbase::{BlockUndoStore, KvBackend, MemBackend, UndoStoreId};
use tron_index::{ArchiveWriter, DeltaRef};
use tron_rpc::{http_rest::router, ArchiveApiState, RpcState};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn addr(b: u8) -> [u8; 21] {
    let mut a = [0u8; 21];
    a[0] = 0x41;
    a[1..].fill(b);
    a
}

fn account(balance: i64, who: [u8; 21]) -> Vec<u8> {
    tron_proto::Account { address: who.to_vec(), balance, ..Default::default() }.encode_to_vec()
}

async fn body_to_json(response: axum::http::Response<Body>) -> serde_json::Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).expect("response body is JSON")
}

/// State with an archive whose account store has history: Alice's
/// balance changes at heights 11 and 12.
fn state_with_archive() -> RpcState {
    let accounts = mem();
    let alice = addr(0xaa);

    // Live (current) state: balance after every block.
    accounts.put(&alice, &account(300, alice)).unwrap();

    // The archive saw blocks 11 and 12 mutate Alice.
    let rows = mem();
    let writer = ArchiveWriter::new(
        rows.clone(),
        Some(BlockUndoStore::new(mem())),
        vec![(UndoStoreId::Accounts, accounts.clone())],
    );
    writer.check_or_init().unwrap();
    let v100 = account(100, alice);
    let v200 = account(200, alice);
    let v300 = account(300, alice);
    writer
        .on_block_applied(
            11,
            Some(&[DeltaRef {
                store: UndoStoreId::Accounts,
                key: &alice,
                before: Some(&v100),
                after: Some(&v200),
            }]),
        )
        .unwrap();
    writer
        .on_block_applied(
            12,
            Some(&[DeltaRef {
                store: UndoStoreId::Accounts,
                key: &alice,
                before: Some(&v200),
                after: Some(&v300),
            }]),
        )
        .unwrap();

    let backends: Vec<(UndoStoreId, Arc<dyn KvBackend>)> =
        vec![(UndoStoreId::Accounts, accounts.clone())];
    RpcState::new(accounts, mem(), mem(), mem(), mem(), 11_111)
        .with_archive(ArchiveApiState::new(tron_index::ArchiveReader::at_rest(rows.clone()), backends))
}

async fn get_account_at(app: axum::Router, block: i64) -> (StatusCode, serde_json::Value) {
    let alice_hex = hex::encode(addr(0xaa));
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/archive/account?address={alice_hex}&block={block}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    (status, body_to_json(res).await)
}

#[tokio::test]
async fn archive_account_returns_balance_as_of_each_height() {
    for (block, expected) in [(10i64, 100i64), (11, 200), (12, 300)] {
        let (status, v) = get_account_at(router(state_with_archive()), block).await;
        assert_eq!(status, StatusCode::OK, "block {block}: {v}");
        assert_eq!(v["success"], true);
        assert_eq!(v["block"], block);
        assert_eq!(
            v["data"]["balance"], expected,
            "balance as of block {block}: {v}"
        );
    }
}

#[tokio::test]
async fn archive_account_rejects_blocks_outside_coverage() {
    // Coverage is [10, 12]; block 9 and 100 must be refused with a
    // message that explains the coverage window.
    for block in [9i64, 100] {
        let (status, v) = get_account_at(router(state_with_archive()), block).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "block {block}");
        let msg = v["error"].as_str().unwrap_or_default();
        assert!(msg.contains("coverage"), "error should explain coverage: {msg}");
    }
}

#[tokio::test]
async fn archive_endpoints_error_clearly_when_not_enabled() {
    let app = router(RpcState::new(mem(), mem(), mem(), mem(), mem(), 1));
    let alice_hex = hex::encode(addr(0xaa));
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/archive/account?address={alice_hex}&block=5"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_IMPLEMENTED);
    let v = body_to_json(res).await;
    assert!(v["error"]
        .as_str()
        .unwrap_or_default()
        .contains("[index.archive] enabled = true"));
}

#[tokio::test]
async fn v1_history_endpoints_error_clearly_when_index_not_enabled() {
    // The history endpoints on a bare node.
    let app = router(RpcState::new(mem(), mem(), mem(), mem(), mem(), 1));
    let res = app
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/v1/accounts/TLsV52sRDL79HXGGm9yzwKibb6BeruhUzy/transactions")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_IMPLEMENTED);
}

/// A store that fails its reads when told to. What is to happen just before the next read is the
/// last of it.
struct Unreadable(MemBackend, std::sync::atomic::AtomicBool, std::sync::Mutex<Option<Turn>>);

impl KvBackend for Unreadable {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        let turn = self.2.lock().unwrap().take();
        if let Some(turn) = turn {
            turn();
        }
        match self.1.load(std::sync::atomic::Ordering::SeqCst) {
            true => Err(tron_chainbase::KvError::Backend("a bad sector".into())),
            false => self.0.get(key),
        }
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
}

type Turn = Box<dyn FnOnce() + Send>;

/// The rows of an index that goes over to another block between two reads of one answer:
/// after its rows were read, before it is asked for anything else.
#[derive(Default)]
struct Turning {
    rows: MemBackend,
    turn: std::sync::Mutex<Option<Turn>>,
    scanned: std::sync::atomic::AtomicBool,
}

impl KvBackend for Turning {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        if self.scanned.load(std::sync::atomic::Ordering::SeqCst) {
            let turn = self.turn.lock().unwrap().take();
            if let Some(turn) = turn {
                turn();
            }
        }
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.delete(key)
    }
    fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
        self.rows.write_batch(ops)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        self.scanned.store(true, std::sync::atomic::Ordering::SeqCst);
        self.rows.scan_all()
    }
}

/// The index follows the chain a moment later. A block was replaced by one with the same
/// transactions, in another order or in the same, at another time or at the same: a row is
/// told with what its own block has, and with nothing of the new one.
#[tokio::test]
async fn a_row_of_the_index_is_told_with_nothing_of_another_block() {
    use tron_chainbase::{BlockIndexStore, BlockStore, DynamicPropertiesStore, TransactionRetStore};
    use tron_proto::transaction::contract::ContractType;
    let (alice, contract) = (addr(0xaa), addr(0xcc));
    let sends = |amount: i64| {
        let sent = tron_proto::TransferContract {
            owner_address: alice.to_vec(),
            to_address: addr(0xbb).to_vec(),
            amount,
        };
        let type_url = "type.googleapis.com/protocol.TransferContract".into();
        let parameter = Some(prost_types::Any { type_url, value: sent.encode_to_vec() });
        let sends = tron_proto::transaction::Contract {
            r#type: ContractType::TransferContract as i32,
            parameter,
            ..Default::default()
        };
        let raw = tron_proto::transaction::Raw { contract: vec![sends], ..Default::default() };
        tron_proto::Transaction { raw_data: Some(raw), ..Default::default() }
    };
    let unreadable = || Arc::new(Unreadable(MemBackend::new(), false.into(), Default::default()));
    let ((blocks, results), (index, props)) = ((unreadable(), unreadable()), (mem(), mem()));
    let first = tron_proto::block_header::Raw { number: 1, ..Default::default() };
    let first = tron_proto::BlockHeader { raw_data: Some(first), ..Default::default() };
    let first = tron_proto::Block { block_header: Some(first), ..Default::default() };
    let first_id = tron_types::block_id_from_block(&first).unwrap();
    BlockStore::new(blocks.clone()).put(&first_id, &first).unwrap();
    BlockIndexStore::new(index.clone()).put(&first_id).unwrap();
    let none = tron_proto::TransactionRet { block_number: 1, ..Default::default() };
    TransactionRetStore::new(results.clone()).put(1, &none).unwrap();
    // Block 2: what its logs have as data tells one from the other.
    let apply = |amounts: [i64; 2], timestamp: i64, data: u8| {
        let transactions = amounts.map(sends).to_vec();
        let header = tron_proto::block_header::Raw {
            number: 2,
            timestamp,
            parent_hash: first_id.as_bytes().to_vec(),
            version: data.into(),
            ..Default::default()
        };
        let header = tron_proto::BlockHeader { raw_data: Some(header), ..Default::default() };
        let ids: Vec<_> = transactions.iter().map(|tx| tron_types::tx_id(tx).unwrap()).collect();
        let block = tron_proto::Block { block_header: Some(header), transactions };
        let id = tron_types::block_id_from_block(&block).unwrap();
        let info = |tx: &[u8; 32]| tron_proto::TransactionInfo {
            id: tx.to_vec(),
            block_number: 2,
            block_time_stamp: timestamp,
            log: vec![tron_proto::transaction_info::Log {
                address: contract[1..].to_vec(),
                topics: vec![vec![7; 32]],
                data: vec![data],
            }],
            ..Default::default()
        };
        let transactioninfo = ids.iter().map(info).collect();
        let row = tron_proto::TransactionRet { block_number: 2, block_time_stamp: timestamp, transactioninfo };
        BlockStore::new(blocks.clone()).put(&id, &block).unwrap();
        BlockIndexStore::new(index.clone()).put(&id).unwrap();
        TransactionRetStore::new(results.clone()).put(2, &row).unwrap();
        DynamicPropertiesStore::new(props.clone()).save_latest_block_header_number(2);
        (id, ids)
    };
    let caps = tron_index::CaptureSet {
        native: true,
        trc20: false,
        trc721: false,
        internal: false,
        logs: true,
        callee_contract: false,
    };
    let rows = Arc::new(Turning::default());
    let db = tron_index::IndexDb::new(rows.clone());
    db.check_or_init(caps.fingerprint(1)).unwrap();
    let options = tron_index::EngineOptions { head_first: false, start_height: 1, ..Default::default() };
    let engine = Arc::new(tron_index::IndexEngine::new(
        db.clone(),
        blocks.clone(),
        index.clone(),
        results.clone(),
        props.clone(),
        caps,
        options,
    ));
    let reader = tron_index::IndexReader::new(db, blocks.clone(), index.clone(), props.clone());
    let state = RpcState::new(mem(), blocks.clone(), index.clone(), mem(), props.clone(), 1)
        .with_transaction_ret(results.clone())
        .with_index(reader);
    let ask = async |path: &str| {
        let asked = Request::builder().method(Method::GET).uri(path).body(Body::empty()).unwrap();
        let answer = router(state.clone()).oneshot(asked).await.unwrap();
        (answer.status(), body_to_json(answer).await["data"].as_array().unwrap().clone())
    };
    let read = async |path: &str| {
        let (status, rows) = ask(path).await;
        assert_eq!((status, rows.len()), (StatusCode::OK, 2), "{rows:?}");
        rows
    };
    let transactions = format!("/v1/accounts/{}/transactions", hex::encode(alice));
    let events = format!("/v1/contracts/{}/events", hex::encode(contract));

    let run = {
        let engine = engine.clone();
        move || while !matches!(engine.tick().unwrap(), tron_index::Tick::Parked) {}
    };
    // The index goes over to the chain's block once the rows of the next answer are read.
    let run_after_a_scan = || {
        rows.scanned.store(false, std::sync::atomic::Ordering::SeqCst);
        *rows.turn.lock().unwrap() = Some(Box::new(run.clone()));
    };
    // The amounts of the transactions by their ids, and what is said of a block's finality.
    let sent = async |confirmed: bool| {
        let mut told = read(&transactions).await;
        assert!(told.iter().all(|row| row["confirmed"] == confirmed), "{told:?}");
        told.sort_by_key(|row| row["raw_data"]["contract"][0]["parameter"]["value"]["amount"].as_i64());
        let amount = |row: &serde_json::Value| row["raw_data"]["contract"][0]["parameter"]["value"]["amount"].as_i64();
        told.iter().map(|row| (row["txID"].as_str().unwrap().to_owned(), amount(row))).collect::<Vec<_>>()
    };
    let known = |ids: [&[u8; 32]; 2]| [(hex::encode(ids[0]), Some(3)), (hex::encode(ids[1]), Some(4))];

    let height = 2i64.to_be_bytes();
    let (_, ids) = apply([3, 4], 3000, 0xaa);
    run();
    assert_eq!(sent(false).await, known([&ids[0], &ids[1]]));
    let told = read(&events).await;
    assert!(told.iter().all(|row| row["data"] == "aa" && row["confirmed"] == false), "{told:?}");

    for (amounts, timestamp) in [([3, 4], 3001), ([3, 4], 3000), ([4, 3], 3001)] {
        apply(amounts, timestamp, 0xbb);
        DynamicPropertiesStore::new(props.clone()).save_latest_solidified_block_num(2);
        let told = read(&events).await;
        let bare = |row: &serde_json::Value| row["data_unavailable"] == true && row["data"].is_null() && row["confirmed"] == false;
        assert!(told.iter().all(bare), "{amounts:?} {timestamp}: {told:?}");
        assert_eq!(sent(false).await, known([&ids[0], &ids[1]]), "of the block that was replaced");
        assert_eq!(ask(&format!("{events}?only_confirmed=true")).await, (StatusCode::OK, vec![]));
        // Nor is it confirmed when the chain does not say which block it has there.
        let named = index.get(&height).unwrap().unwrap();
        index.delete(&height).unwrap();
        assert_eq!(ask(&format!("{events}?only_confirmed=true")).await, (StatusCode::OK, vec![]));
        assert!(read(&events).await.iter().all(bare), "{amounts:?} {timestamp}");
        index.put(&height, &named).unwrap();
    }
    // The page is read again then, and all of it is of the new block.
    run_after_a_scan();
    let told = read(&events).await;
    let whole = |row: &serde_json::Value| row["data"] == "bb" && row["block_timestamp"] == 3001 && row["confirmed"] == true;
    assert!(told.iter().all(whole), "{told:?}");
    assert_eq!(sent(true).await, known([&ids[0], &ids[1]]));
    // A final height that is damaged gives no page and no events, and without one nothing is final.
    // The index is complete only against a head that can be read.
    {
        use tron_chainbase::dynamic_properties_keys::{LATEST_BLOCK_HEADER_NUMBER as LAST, LATEST_SOLIDIFIED_BLOCK_NUM as FINAL};
        let complete = async || {
            let asked = Request::builder().method(Method::GET).uri(transactions.as_str()).body(Body::empty()).unwrap();
            body_to_json(router(state.clone()).oneshot(asked).await.unwrap()).await["meta"]["backfill"]["complete"].clone()
        };
        let height = 2i64.to_be_bytes();
        let damaged = [&[2][..], &[1, 0, 0, 0, 0, 0, 0, 0, 2], &[], &(-2i64).to_be_bytes()];
        for bytes in damaged {
            props.put(FINAL, bytes).unwrap();
            for path in [&transactions, &events] {
                for only in ["", "?only_confirmed=true"] {
                    let answer = ask(&format!("{path}{only}")).await;
                    assert_eq!(answer, (StatusCode::INTERNAL_SERVER_ERROR, vec![]), "{bytes:?} {path}{only}");
                }
            }
        }
        props.delete(FINAL).unwrap();
        for path in [&transactions, &events] {
            assert!(read(path).await.iter().all(|row| row["confirmed"] == false), "{path}");
            assert_eq!(ask(&format!("{path}?only_confirmed=true")).await, (StatusCode::OK, vec![]));
        }
        props.put(FINAL, &height).unwrap();
        assert_eq!(complete().await, true);
        for bytes in damaged {
            props.put(LAST, bytes).unwrap();
            assert_eq!(complete().await, false, "{bytes:?}");
        }
        props.put(LAST, &height).unwrap();
    }

    // The index keeps the ids of the last blocks only, and those before do not change.
    let id_at = tron_index::keys::meta_id_at(2);
    let of_the_index = rows.rows.get(&id_at).unwrap().unwrap();
    rows.rows.delete(&id_at).unwrap();
    assert_eq!(ask(&format!("{events}?only_confirmed=true")).await.1.len(), 2);
    rows.rows.put(&id_at, &of_the_index).unwrap();

    DynamicPropertiesStore::new(props.clone()).save_latest_solidified_block_num(1);
    apply([3, 4], 3002, 0xcc);
    run_after_a_scan();
    assert_eq!(sent(false).await, known([&ids[0], &ids[1]]));
    assert!(rows.turn.lock().unwrap().is_none());
    assert!(read(&transactions).await.iter().all(|row| row["block_timestamp"] == 3002));

    // What cannot be read is no row without its data.
    for (store, path) in [(&blocks, &transactions), (&results, &events)] {
        store.1.store(true, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(ask(path).await, (StatusCode::INTERNAL_SERVER_ERROR, vec![]));
        store.1.store(false, std::sync::atomic::Ordering::SeqCst);
    }
    // The body of the block is deleted before its results are.
    let (last, _) = apply([3, 4], 3002, 0xcc);
    BlockStore::new(blocks.clone()).delete(&last).unwrap();
    let told = read(&transactions).await;
    assert!(told.iter().all(|row| row["data_unavailable"] == true && row["raw_data"].is_null()), "{told:?}");
    assert!(read(&events).await.iter().all(|row| row["data"] == "cc"));

    // The chain goes over to another block with the same transactions at the same time, between
    // the look at whose height it is and the read of the results.
    let of_last = results.get(&height).unwrap().unwrap();
    let (next, _) = apply([3, 4], 3002, 0xdd);
    let of_next = results.get(&height).unwrap().unwrap();
    BlockIndexStore::new(index.clone()).put(&last).unwrap();
    results.put(&height, &of_last).unwrap();
    let (filters, names, kept) = (state.filters.clone(), index.clone(), results.clone());
    *results.2.lock().unwrap() = Some(Box::new(move || {
        filters.block_renamed();
        BlockIndexStore::new(names).put(&next).unwrap();
        kept.put(&height, &of_next).unwrap();
    }));
    let told = read(&events).await;
    assert!(results.2.lock().unwrap().is_none());
    assert!(told.iter().all(|row| row["data_unavailable"] == true && row["data"].is_null()), "{told:?}");
}
