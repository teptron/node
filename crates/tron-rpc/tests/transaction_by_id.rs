//! `gettransactionbyid` of a transaction known by a block reference
//! (txid → height): the canonical block at that height is read once; the
//! transaction is found in it by the id of its original wire bytes; a block
//! read that does not hold it — its block replaced, the reference outliving
//! it — is answered as an unknown id; a block whose body is gone (pruned)
//! still gives `block_ref_only`; a store that fails to read or decode is an
//! error, never an absence. The confirmed (solidity) path the same.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request};
use http_body_util::BodyExt;
use prost::Message as _;
use serde_json::{json, Value};
use tower::ServiceExt;
use tron_chainbase::{
    BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, KvError, MemBackend, TransactionStore,
};
use tron_proto::{transaction::Raw, Block, BlockHeader, Transaction};
use tron_rpc::{http_rest::router, methods, RpcState};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
/// A backend whose every read fails.
struct Failing;
impl KvBackend for Failing {
    fn get(&self, _key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        Err(KvError::Backend("disk read failed".into()))
    }
    fn put(&self, _key: &[u8], _value: &[u8]) -> Result<(), KvError> {
        Ok(())
    }
    fn delete(&self, _key: &[u8]) -> Result<(), KvError> {
        Ok(())
    }
}
/// A transaction told apart by `n`.
fn tx(n: i64) -> Transaction {
    Transaction {
        raw_data: Some(Raw { timestamp: 1_800_000_000_000 + n, expiration: 1_800_000_060_000, ..Default::default() }),
        signature: vec![vec![n as u8; 65]],
        ..Default::default()
    }
}
fn id(tx: &Transaction) -> [u8; 32] {
    tron_types::tx_id(tx).unwrap()
}
fn block(number: i64, salt: i64, transactions: Vec<Transaction>) -> Block {
    Block {
        block_header: Some(BlockHeader {
            raw_data: Some(tron_proto::block_header::Raw { number, timestamp: 1_800_000_000_000 + salt, ..Default::default() }),
            ..Default::default()
        }),
        transactions,
    }
}
struct Chain {
    blocks: Arc<dyn KvBackend>,
    index: Arc<dyn KvBackend>,
    transactions: Arc<dyn KvBackend>,
    dyn_props: Arc<dyn KvBackend>,
}
impl Chain {
    fn new() -> Self {
        Self { blocks: mem(), index: mem(), transactions: mem(), dyn_props: mem() }
    }
    /// The block canonical at its height, and the head there.
    fn canonical(&self, block: &Block) -> tron_types::BlockId {
        let id = tron_types::block_id_from_block(block).unwrap();
        BlockStore::new(self.blocks.clone()).put(&id, block).unwrap();
        BlockIndexStore::new(self.index.clone()).put(&id).unwrap();
        let properties = DynamicPropertiesStore::new(self.dyn_props.clone());
        let number = id.num() as i64;
        if properties.latest_block_header_number().unwrap_or(0) < number {
            properties.save_latest_block_header_number(number);
        }
        id
    }
    fn refer(&self, tx: &Transaction, height: i64) {
        TransactionStore::new(self.transactions.clone()).put_block_ref(&id(tx), height).unwrap();
    }
    fn state(&self) -> RpcState {
        RpcState::new(mem(), self.blocks.clone(), self.index.clone(), self.transactions.clone(), self.dyn_props.clone(), 1)
    }
}
/// An id as the method writes it (the HTTP layer writes it without `0x`).
fn hx(id: impl AsRef<[u8]>) -> String {
    format!("0x{}", hex::encode(id))
}
fn by_id(s: &RpcState, id: &[u8; 32]) -> Result<Value, tron_rpc::methods::RpcError> {
    methods::get_transaction_by_id(&json!([format!("0x{}", hex::encode(id))]), s)
}
async fn http(s: RpcState, path: &str, id: &[u8; 32]) -> Value {
    let response = router(s)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(json!({"value":hex::encode(id)}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).expect("JSON")
}

/// Found in its block; its block replaced at that height by another that
/// does not hold it: as an unknown id, through the method and through HTTP;
/// included again at another height: found there. Another transaction of
/// the replacing block is found in it.
#[tokio::test]
async fn a_reference_whose_block_was_replaced_is_an_unknown_id() {
    let chain = Chain::new();
    let (ours, theirs) = (tx(1), tx(2));
    chain.canonical(&block(5, 0, vec![ours.clone()]));
    chain.refer(&ours, 5);
    let s = chain.state();
    let found = by_id(&s, &id(&ours)).unwrap();
    assert_eq!((&found["txID"], found.get("status")), (&json!(hx(id(&ours))), None), "{found}");

    // Block 5 replaced; the reference stays.
    chain.canonical(&block(5, 1, vec![theirs.clone()]));
    chain.refer(&theirs, 5);
    let unknown = [9u8; 32];
    assert_eq!(by_id(&s, &unknown).unwrap(), Value::Null);
    assert_eq!(by_id(&s, &id(&ours)).unwrap(), Value::Null, "as an unknown id");
    assert_eq!(by_id(&s, &id(&theirs)).unwrap()["txID"], json!(hx(id(&theirs))));
    let gone = http(chain.state(), "/wallet/gettransactionbyid", &id(&ours)).await;
    assert_eq!(gone, http(chain.state(), "/wallet/gettransactionbyid", &unknown).await, "the same answer as an unknown id");

    // Included again, at 7.
    chain.canonical(&block(7, 0, vec![ours.clone()]));
    chain.refer(&ours, 7);
    assert_eq!(by_id(&s, &id(&ours)).unwrap()["txID"], json!(hx(id(&ours))));
}

/// A reference above the head (a branch replaced by a shorter one): no
/// canonical block there, as an unknown id. A reference at or below the
/// head whose block body or index entry is gone (pruned): `block_ref_only`.
#[test]
fn a_pruned_block_is_still_block_ref_only_and_one_above_the_head_unknown() {
    let chain = Chain::new();
    let (above, pruned, unindexed) = (tx(1), tx(2), tx(3));
    let five = chain.canonical(&block(5, 0, vec![pruned.clone()]));
    chain.refer(&above, 6);
    chain.refer(&pruned, 5);
    chain.refer(&unindexed, 4);
    let s = chain.state();
    assert_eq!(by_id(&s, &id(&above)).unwrap(), Value::Null);
    BlockStore::new(chain.blocks.clone()).delete(&five).unwrap();
    for (tx, height) in [(&pruned, 5), (&unindexed, 4)] {
        assert_eq!(
            by_id(&s, &id(tx)).unwrap(),
            json!({"txID":hx(&id(tx)),"status":"block_ref_only","block_num":height})
        );
    }
}

/// A block that cannot be read, or not decoded, or an index that cannot be
/// read: an error of the source, never an absence.
#[test]
fn a_store_that_fails_is_an_error_not_an_absence() {
    let ours = tx(1);
    let chain = Chain::new();
    let five = chain.canonical(&block(5, 0, vec![ours.clone()]));
    chain.refer(&ours, 5);
    let failing: Arc<dyn KvBackend> = Arc::new(Failing);
    let blocks_fail = RpcState::new(mem(), failing.clone(), chain.index.clone(), chain.transactions.clone(), chain.dyn_props.clone(), 1);
    assert!(by_id(&blocks_fail, &id(&ours)).is_err());
    let index_fails = RpcState::new(mem(), chain.blocks.clone(), failing, chain.transactions.clone(), chain.dyn_props.clone(), 1);
    assert!(by_id(&index_fails, &id(&ours)).is_err());
    BlockStore::new(chain.blocks.clone()).put_raw(&five, &[0xff, 0xff, 0xff]).unwrap();
    assert!(by_id(&chain.state(), &id(&ours)).is_err(), "undecodable block");
}

/// Above the applied head nothing is included, whatever is stored there:
/// an index entry and a body at 5 with the head at 4 (an entry written
/// before its block was executed), or the entry without its body. At the
/// head itself a missing body is still pruned.
#[test]
fn above_the_head_nothing_is_included_whatever_is_stored_there() {
    let (ours, other) = (tx(1), tx(2));
    let chain = Chain::new();
    let five = chain.canonical(&block(5, 0, vec![ours.clone()]));
    chain.refer(&ours, 5);
    let properties = DynamicPropertiesStore::new(chain.dyn_props.clone());
    properties.save_latest_block_header_number(4);
    let s = chain.state();
    assert_eq!(by_id(&s, &id(&ours)).unwrap(), Value::Null, "index and body above the head");
    BlockStore::new(chain.blocks.clone()).delete(&five).unwrap();
    assert_eq!(by_id(&s, &id(&ours)).unwrap(), Value::Null, "index without body above the head");
    properties.save_latest_block_header_number(5);
    assert_eq!(by_id(&s, &id(&ours)).unwrap()["status"], json!("block_ref_only"), "at the head: pruned");
    chain.refer(&other, 5);
    assert_eq!(by_id(&s, &id(&other)).unwrap()["status"], json!("block_ref_only"));
}

/// The head or the final block that cannot be read, or is not stored at
/// all, is an error of the source: neither is taken for height 0, and
/// nothing panics.
#[test]
fn a_head_that_cannot_be_read_or_is_not_stored_is_an_error() {
    let ours = tx(1);
    let mut chain = Chain::new();
    chain.refer(&ours, 5);
    assert!(by_id(&chain.state(), &id(&ours)).is_err(), "no head stored");
    chain.dyn_props = Arc::new(Failing);
    assert!(by_id(&chain.state(), &id(&ours)).is_err(), "the head unreadable");
    let solid = |s: &RpcState| methods::get_transaction_by_id_solidity(&json!([hx(id(&ours))]), s);
    assert!(solid(&chain.state()).is_err(), "the final block unreadable");
    chain.dyn_props = mem();
    DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_block_header_number(5);
    assert!(solid(&chain.state()).is_err(), "no final block stored");
}

/// A transaction whose raw_data carries a field this node does not know:
/// its id is the hash of its original bytes, which a re-encode drops; it is
/// found by that id in the block's stored wire bytes.
#[test]
fn a_transaction_is_found_by_the_id_of_its_original_bytes() {
    let mut raw = tx(1).raw_data.unwrap().encode_to_vec();
    // Field 99, varint 1: unknown to the node's proto.
    raw.extend_from_slice(&[0x98, 0x06, 0x01]);
    let wire_id = tron_crypto::hash::sha256(&raw);
    let mut tx_bytes = Vec::new();
    prost::encoding::bytes::encode(1, &raw, &mut tx_bytes);
    prost::encoding::bytes::encode(2, &vec![7u8; 65], &mut tx_bytes);
    let header = block(5, 0, Vec::new()).block_header.unwrap();
    let mut block_bytes = Vec::new();
    prost::encoding::bytes::encode(1, &tx_bytes, &mut block_bytes);
    prost::encoding::message::encode(2, &header, &mut block_bytes);
    let decoded = Block::decode(block_bytes.as_slice()).unwrap();
    assert_ne!(id(&decoded.transactions[0]), wire_id, "a re-encode loses the field");
    let chain = Chain::new();
    let block_id = tron_types::block_id_from_block(&decoded).unwrap();
    BlockStore::new(chain.blocks.clone()).put_raw(&block_id, &block_bytes).unwrap();
    BlockIndexStore::new(chain.index.clone()).put(&block_id).unwrap();
    DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_block_header_number(5);
    TransactionStore::new(chain.transactions.clone()).put_block_ref(&wire_id, 5).unwrap();
    let found = by_id(&chain.state(), &wire_id).unwrap();
    assert_eq!(found["txID"], json!(hx(wire_id)), "{found}");
    assert!(found.get("status").is_none(), "{found}");
}

/// The confirmed path after the replacing block is final: the replaced
/// transaction is unknown there too, the replacing one found.
#[tokio::test]
async fn the_confirmed_path_after_the_replacement_is_final() {
    let chain = Chain::new();
    let (ours, theirs) = (tx(1), tx(2));
    chain.canonical(&block(5, 0, vec![ours.clone()]));
    chain.refer(&ours, 5);
    chain.canonical(&block(5, 1, vec![theirs.clone()]));
    chain.refer(&theirs, 5);
    DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_solidified_block_num(5);
    let s = chain.state();
    let solid = |id: [u8; 32]| methods::get_transaction_by_id_solidity(&json!([format!("0x{}", hex::encode(id))]), &s).unwrap();
    assert_eq!(solid(id(&ours)), Value::Null);
    assert_eq!(solid(id(&theirs))["txID"], json!(hx(id(&theirs))));
    let gone = http(chain.state(), "/walletsolidity/gettransactionbyid", &id(&ours)).await;
    assert_eq!(gone, http(chain.state(), "/walletsolidity/gettransactionbyid", &[9u8; 32]).await);
}

/// A store that counts its reads.
#[derive(Default)]
struct Counted(MemBackend, std::sync::atomic::AtomicUsize);

impl Counted {
    /// The reads since the last time.
    fn reads(&self) -> usize {
        self.1.swap(0, std::sync::atomic::Ordering::SeqCst)
    }
}

impl KvBackend for Counted {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.0.delete(key)
    }
}

/// A final transaction is looked up once: that says its height and is the answer. One that is not
/// final yet is told as null without its block, and one whose block is gone by its height alone,
/// or as it is if an old database has it.
#[tokio::test]
async fn a_final_transaction_is_looked_up_once() {
    let (blocks, transactions) = (Arc::new(Counted::default()), Arc::new(Counted::default()));
    let mut chain = Chain::new();
    chain.blocks = blocks.clone();
    chain.transactions = transactions.clone();
    let (ours, newer, pruned, old) = (tx(1), tx(2), tx(3), tx(5));
    let gone = chain.canonical(&block(4, 0, vec![pruned.clone()]));
    BlockStore::new(chain.blocks.clone()).delete(&gone).unwrap();
    chain.canonical(&block(5, 0, vec![tx(4), ours.clone()]));
    chain.canonical(&block(6, 0, vec![newer.clone()]));
    for (tx, height) in [(&pruned, 4), (&ours, 5), (&newer, 6)] {
        chain.refer(tx, height);
    }
    DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_solidified_block_num(5);
    let history = tron_chainbase::TransactionHistoryStore::new(mem());
    let info = tron_proto::TransactionInfo { id: id(&old).to_vec(), block_number: 4, ..Default::default() };
    history.put(&id(&old), &info).unwrap();
    TransactionStore::new(chain.transactions.clone()).put_full(&id(&old), &old).unwrap();
    let mut s = chain.state();
    s.tx_history = Some(Arc::new(history));
    let of = |tx: &Transaction| {
        (blocks.reads(), transactions.reads());
        let answer = methods::get_transaction_by_id_solidity(&json!([hx(id(tx))]), &s).unwrap();
        (answer, blocks.reads(), transactions.reads())
    };
    let whole = by_id(&s, &id(&ours)).unwrap();
    assert_eq!(whole["txID"], json!(hx(id(&ours))));
    assert_eq!(of(&ours), (whole, 1, 1));
    assert_eq!(of(&newer), (Value::Null, 0, 1));
    let by_height = json!({"txID": hx(id(&pruned)), "status": "block_ref_only", "block_num": 4});
    assert_eq!(of(&pruned), (by_height, 1, 1));
    let (whole, blocks_read, looked_up) = of(&old);
    assert_eq!((&whole["txID"], whole.get("status"), blocks_read, looked_up), (&json!(hx(id(&old))), None, 1, 1));
    // The same of the newest ones, and of one that is in no block.
    let alone = tx(6);
    TransactionStore::new(chain.transactions.clone()).put_full(&id(&alone), &alone).unwrap();
    for (tx, known) in [(&ours, true), (&pruned, true), (&old, true), (&alone, true), (&tx(7), false)] {
        transactions.reads();
        assert_eq!((by_id(&s, &id(tx)).unwrap().is_object(), transactions.reads()), (known, 1));
    }
    let path = "/walletsolidity/gettransactionbyid";
    let printed = http(chain.state(), "/wallet/gettransactionbyid", &id(&ours)).await;
    assert_eq!(http(chain.state(), path, &id(&ours)).await, printed);
    assert_eq!(http(chain.state(), path, &id(&newer)).await, http(chain.state(), path, &[9; 32]).await);
}

/// Blocks, and what comes to pass once the first of them has been read.
struct Then(MemBackend, std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

impl KvBackend for Then {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        let row = self.0.get(key);
        let then = self.1.lock().unwrap().take();
        then.into_iter().for_each(|then| then());
        row
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.0.delete(key)
    }
}

/// A producer waits for no reader. The block of a transaction is read, then another one takes its
/// place and is final: the transaction is in no final block.
#[test]
fn a_block_replaced_before_its_height_is_final_is_not_told_as_final() {
    let blocks = Arc::new(Then(MemBackend::new(), Default::default()));
    let mut chain = Chain::new();
    chain.blocks = blocks.clone();
    let ours = tx(1);
    chain.canonical(&block(4, 0, vec![]));
    chain.canonical(&block(5, 0, vec![ours.clone()]));
    chain.refer(&ours, 5);
    let properties = DynamicPropertiesStore::new(chain.dyn_props.clone());
    properties.save_latest_solidified_block_num(4);
    let s = chain.state();
    let (other, index) = (block(5, 1, vec![tx(2)]), chain.index.clone());
    let row = other.encode_to_vec();
    let other = tron_types::block_id_from_block(&other).unwrap();
    chain.blocks.put(other.as_bytes(), &row).unwrap();
    *blocks.1.lock().unwrap() = Some(Box::new(move || {
        BlockIndexStore::new(index).put(&other).unwrap();
        properties.save_latest_solidified_block_num(5);
    }));
    let solid = || methods::get_transaction_by_id_solidity(&json!([hx(id(&ours))]), &s).unwrap();
    assert_eq!(solid(), Value::Null);
    // Whatever was read then, the change comes to pass, and the answer stays.
    chain.state().blocks.get_raw(&other).unwrap();
    assert_eq!((final_of(&s), solid()), (Some(5), Value::Null));
}

fn final_of(s: &RpcState) -> Option<i64> {
    s.dyn_props.latest_solidified_block_num()
}

/// Every answer about one transaction asks the store of transactions and the results of an old
/// database for it once at most, also where nothing is found.
#[test]
fn every_answer_looks_a_transaction_up_once() {
    let (transactions, history) = (Arc::new(Counted::default()), Arc::new(Counted::default()));
    let mut chain = Chain::new();
    chain.transactions = transactions.clone();
    // In a block; of a block that is gone; the same in an old database; there in no block; unknown.
    let (ours, pruned, old, alone, unknown) = (tx(1), tx(2), tx(3), tx(4), tx(5));
    let gone = chain.canonical(&block(4, 0, vec![pruned.clone(), old.clone()]));
    BlockStore::new(chain.blocks.clone()).delete(&gone).unwrap();
    chain.canonical(&block(5, 0, vec![ours.clone()]));
    chain.refer(&ours, 5);
    chain.refer(&pruned, 4);
    let store = TransactionStore::new(chain.transactions.clone());
    for tx in [&old, &alone] {
        store.put_full(&id(tx), tx).unwrap();
    }
    DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_solidified_block_num(5);
    let info = |tx: &Transaction, number: i64| tron_proto::TransactionInfo {
        id: id(tx).to_vec(),
        block_number: number,
        block_time_stamp: 1_800_000_000_000,
        ..Default::default()
    };
    let results = mem();
    for (number, transactions) in [(4, vec![&pruned, &old]), (5, vec![&ours])] {
        let ret = tron_proto::TransactionRet {
            block_number: number,
            block_time_stamp: 1_800_000_000_000,
            transactioninfo: transactions.into_iter().map(|tx| info(tx, number)).collect(),
        };
        tron_chainbase::TransactionRetStore::new(results.clone()).put(number, &ret).unwrap();
    }
    let s = chain.state().with_transaction_ret(results).with_tx_history(history.clone());
    s.tx_history.as_ref().unwrap().put(&id(&old), &info(&old, 4)).unwrap();

    type Method = fn(&Value, &RpcState) -> Result<Value, methods::RpcError>;
    let asked: [(&str, Method, [bool; 5]); 6] = [
        ("the transaction", methods::get_transaction_by_id, [true, true, true, true, false]),
        ("a final transaction", methods::get_transaction_by_id_solidity, [true, true, true, false, false]),
        ("what it did", methods::get_transaction_info_by_id, [true, true, true, false, false]),
        ("what a final one did", methods::get_transaction_info_by_id_solidity, [true, true, true, false, false]),
        ("Ethereum's", methods::eth_get_transaction_by_hash, [true, false, true, true, false]),
        ("Ethereum's receipt", methods::eth_get_transaction_receipt, [true, false, false, false, false]),
    ];
    let mut wrong = Vec::new();
    for (what, method, found) in asked {
        for (tx, found) in [&ours, &pruned, &old, &alone, &unknown].into_iter().zip(found) {
            (transactions.reads(), history.reads());
            let answer = method(&json!([hx(id(tx))]), &s).unwrap();
            let reads = (transactions.reads(), history.reads());
            if answer.is_object() != found || reads.0 != 1 || reads.1 > 1 {
                wrong.push((what, tx.raw_data.as_ref().unwrap().timestamp - 1_800_000_000_000, reads, answer));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The chain has the transaction in a block that is not final, and an old row names a final one:
/// that one counts only if its body has the transaction. The old row alone is believed as ever.
#[test]
fn an_older_row_proves_nothing_without_its_block() {
    let ours = tx(1);
    let mut wrong = Vec::new();
    for (what, in_fourth, above, old, expected) in [
        ("above, the old block is gone", false, true, "no body", ["nothing", "whole"]),
        ("above, the old block has no name", false, true, "no name", ["nothing", "whole"]),
        ("above, the old block does not have it", false, true, "there", ["nothing", "whole"]),
        ("above, the old block has it", true, true, "there", ["whole", "whole"]),
        ("the old block alone, and it is gone", true, false, "no body", ["pruned", "pruned"]),
        ("the old block alone, and it has no name", true, false, "no name", ["pruned", "pruned"]),
        ("the old block alone", true, false, "there", ["whole", "whole"]),
    ] {
        let chain = Chain::new();
        let transactions = |has: bool| if has { vec![ours.clone()] } else { vec![] };
        let fourth = chain.canonical(&block(4, 0, transactions(in_fourth)));
        chain.canonical(&block(5, 0, transactions(above)));
        if above {
            chain.refer(&ours, 5);
        }
        match old {
            "no body" => BlockStore::new(chain.blocks.clone()).delete(&fourth).unwrap(),
            "no name" => BlockIndexStore::new(chain.index.clone()).delete(4).unwrap(),
            _ => {}
        }
        let s = chain.state().with_tx_history(mem());
        let info = tron_proto::TransactionInfo { id: id(&ours).to_vec(), block_number: 4, ..Default::default() };
        s.tx_history.as_ref().unwrap().put(&id(&ours), &info).unwrap();
        let told = [4, 5].map(|last| {
            s.dyn_props.save_latest_solidified_block_num(last);
            let answer = methods::get_transaction_by_id_solidity(&json!([hx(id(&ours))]), &s).unwrap();
            match (answer.is_null(), answer.get("status").is_some()) {
                (true, _) => "nothing",
                (_, true) => "pruned",
                _ => "whole",
            }
        });
        if told != expected {
            wrong.push((what, told, expected));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

type Answer = fn(&Value, &RpcState) -> Result<Value, methods::RpcError>;

/// The answers that need what a transaction did.
const WITH_RESULTS: [(&str, Answer); 4] = [
    ("what it did", methods::get_transaction_info_by_id),
    ("what a final one did", methods::get_transaction_info_by_id_solidity),
    ("Ethereum's", methods::eth_get_transaction_by_hash),
    ("Ethereum's receipt", methods::eth_get_transaction_receipt),
];

fn info_of(tx: &Transaction, number: i64) -> tron_proto::TransactionInfo {
    tron_proto::TransactionInfo {
        id: id(tx).to_vec(),
        block_number: number,
        block_time_stamp: 1_800_000_000_000,
        ..Default::default()
    }
}

fn keep_results(store: &Arc<dyn KvBackend>, number: i64, transactions: &[&Transaction]) {
    let ret = tron_proto::TransactionRet {
        block_number: number,
        block_time_stamp: 1_800_000_000_000,
        transactioninfo: transactions.iter().map(|tx| info_of(tx, number)).collect(),
    };
    tron_chainbase::TransactionRetStore::new(store.clone()).put(number, &ret).unwrap();
}

/// An old database keeps results by transaction. The block of the one asked for is found by its
/// results, and they are not read again to prove those of the whole block. One that is missing
/// among them is still missed.
#[test]
fn the_results_of_an_old_transaction_are_read_once() {
    let (ours, theirs) = (tx(1), tx(2));
    let mut wrong = Vec::new();
    for case in 0..8 {
        let [whole, with_store, all_known] = [1, 2, 4].map(|bit| case & bit != 0);
        let chain = Chain::new();
        chain.canonical(&block(5, 0, vec![ours.clone(), theirs.clone()]));
        if whole {
            TransactionStore::new(chain.transactions.clone()).put_full(&id(&ours), &ours).unwrap();
        } else {
            chain.refer(&ours, 5);
        }
        let history = Arc::new(Counted::default());
        let mut s = chain.state().with_tx_history(history.clone());
        if with_store {
            s = s.with_transaction_ret(mem());
        }
        s.dyn_props.save_latest_solidified_block_num(5);
        let known = s.tx_history.clone().unwrap();
        known.put(&id(&ours), &info_of(&ours, 5)).unwrap();
        if all_known {
            known.put(&id(&theirs), &info_of(&theirs, 5)).unwrap();
        }
        for (what, answer) in WITH_RESULTS {
            history.reads();
            let told = answer(&json!([hx(id(&ours))]), &s).unwrap();
            let reads = history.reads();
            // Without the results Ethereum's transaction is still told with its block.
            if (told.is_object(), reads) != (all_known || what == "Ethereum's", 2) {
                wrong.push((what, whole, with_store, all_known, reads, told));
            }
        }
    }
    assert!(wrong.is_empty(), "whole, with a store, all known, reads: {wrong:#?}");
}

/// While the block of a transaction is read, the chain goes over to a branch that has it in
/// another block: it is looked up anew, with nothing of what was known before.
#[test]
fn a_change_of_branch_is_followed_to_the_new_block() {
    let ours = tx(1);
    for (what, answer) in WITH_RESULTS {
        let blocks = Arc::new(Then(MemBackend::new(), Default::default()));
        let mut chain = Chain::new();
        chain.blocks = blocks.clone();
        chain.canonical(&block(5, 0, vec![ours.clone()]));
        chain.canonical(&block(6, 1, vec![]));
        chain.refer(&ours, 5);
        let results = mem();
        keep_results(&results, 5, &[&ours]);
        let s = chain.state().with_transaction_ret(results.clone());
        s.dyn_props.save_latest_solidified_block_num(6);
        let (filters, tx) = (s.filters.clone(), ours.clone());
        *blocks.1.lock().unwrap() = Some(Box::new(move || {
            filters.block_renamed();
            chain.canonical(&block(5, 1, vec![]));
            chain.canonical(&block(6, 0, vec![tx.clone()]));
            chain.refer(&tx, 6);
            results.delete(&5i64.to_be_bytes()).unwrap();
            keep_results(&results, 6, &[&tx]);
        }));
        let told = answer(&json!([hx(id(&ours))]), &s).unwrap();
        let height = told["blockNumber"].to_string();
        assert!(["6", "\"6\"", "\"0x6\""].contains(&&height[..]), "{what}: {told}");
    }
}

/// The two rows of a transaction name one height, and its block is looked at once. It has the
/// transaction not, or it is gone, or its name is; one that cannot be read is an error.
#[test]
fn the_block_of_a_transaction_is_looked_at_once() {
    let ours = tx(1);
    let mut wrong = Vec::new();
    for (case, reads) in [("without it", 1), ("no body", 1), ("no name", 0), ("not to be read", 1)] {
        for whole in [false, true] {
            let blocks = Arc::new(Counted::default());
            let mut chain = Chain::new();
            chain.blocks = blocks.clone();
            let five = chain.canonical(&block(5, 0, if case == "without it" { vec![] } else { vec![ours.clone()] }));
            if whole {
                TransactionStore::new(chain.transactions.clone()).put_full(&id(&ours), &ours).unwrap();
            } else {
                chain.refer(&ours, 5);
            }
            match case {
                "no body" => BlockStore::new(chain.blocks.clone()).delete(&five).unwrap(),
                "no name" => BlockIndexStore::new(chain.index.clone()).delete(5).unwrap(),
                "not to be read" => chain.blocks.put(five.as_bytes(), &[0xff]).unwrap(),
                _ => {}
            }
            let results = mem();
            keep_results(&results, 5, &[&ours]);
            let s = chain.state().with_transaction_ret(results).with_tx_history(mem());
            s.dyn_props.save_latest_solidified_block_num(5);
            s.tx_history.as_ref().unwrap().put(&id(&ours), &info_of(&ours, 5)).unwrap();
            for (what, answer) in WITH_RESULTS {
                blocks.reads();
                let told = answer(&json!([hx(id(&ours))]), &s).map(|told| told.is_object()).map_err(|_| ());
                let looked = blocks.reads();
                let expected = match what {
                    _ if case == "not to be read" => Err(()),
                    "Ethereum's" => Ok(whole),
                    "Ethereum's receipt" => Ok(false),
                    _ => Ok(case != "without it"),
                };
                if (told, looked) != (expected, reads) {
                    wrong.push((case, whole, what, told, expected, looked));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "case, whole, answer, told, expected, reads: {wrong:#?}");
}

/// A store that tells which rows were read, and does not give the one that is `refused`.
#[derive(Default)]
struct Told {
    rows: MemBackend,
    read: std::sync::Mutex<Vec<Vec<u8>>>,
    refused: std::sync::Mutex<Option<Vec<u8>>>,
}

impl Told {
    /// How often a row that `is` so was read since the last time that all was forgotten.
    fn count(&self, is: impl Fn(&[u8]) -> bool) -> usize {
        self.read.lock().unwrap().iter().filter(|key| is(key)).count()
    }
    fn forget(&self) {
        self.read.lock().unwrap().clear();
    }
}

impl KvBackend for Told {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.read.lock().unwrap().push(key.to_vec());
        if self.refused.lock().unwrap().as_deref() == Some(key) {
            return Err(KvError::Backend("disk read failed".into()));
        }
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.rows.delete(key)
    }
}

/// All that one answer about a transaction reads, on each way to it. No row is read twice but the
/// name of the block that has it: the results are its own if the name is the same after them.
#[test]
fn nothing_is_read_twice_for_an_answer() {
    const HEAD: &[u8] = b"latest_block_header_number";
    const FINAL: &[u8] = b"LATEST_SOLIDIFIED_BLOCK_NUM";
    let (ours, theirs, fifth) = (tx(1), tx(2), tx(3));
    let every = &["none", "empty", "kept"][..];
    // In the last block, which has one more; in the block before, by an old row, while the
    // reference is of the last one; not in the block both rows name; that block without its
    // body; without its name; no row at all. Results by block: no store, an empty one, kept.
    // The rows read: the reference, its old results, all old results, bodies, heads, names,
    // final heights, results by block.
    let table: [(&str, &[&str], [usize; 8], bool); 12] = [
        ("there", &["none"], [1, 1, 2, 1, 1, 2, 1, 0], true),
        ("there", &["empty"], [1, 1, 2, 1, 1, 2, 1, 1], true),
        ("there", &["kept"], [1, 0, 0, 1, 1, 2, 0, 1], true),
        ("before", &["none"], [1, 1, 1, 2, 1, 3, 1, 0], true),
        ("before", &["empty"], [1, 1, 1, 2, 1, 3, 1, 1], true),
        ("before", &["kept"], [1, 1, 1, 2, 1, 3, 0, 1], true),
        ("not there", every, [1, 1, 1, 1, 1, 1, 0, 0], false),
        ("no body", &["none"], [1, 1, 1, 1, 1, 1, 0, 0], false),
        ("no body", &["empty", "kept"], [1, 1, 1, 1, 1, 1, 0, 1], false),
        ("no name", &["none"], [1, 1, 1, 0, 1, 1, 0, 0], false),
        ("no name", &["empty", "kept"], [1, 1, 1, 0, 1, 1, 0, 1], false),
        ("unknown", every, [1, 1, 1, 0, 0, 0, 0, 0], false),
    ];
    let mut wrong = Vec::new();
    for (case, stores, reads, found) in table {
        for by_block in stores {
            let of = |_: ()| Arc::new(Told::default());
            let (transactions, history, blocks) = (of(()), of(()), of(()));
            let (index, properties, results) = (of(()), of(()), of(()));
            let chain = Chain {
                blocks: blocks.clone(),
                index: index.clone(),
                transactions: transactions.clone(),
                dyn_props: properties.clone(),
            };
            let (old, last) = match case {
                "before" => (vec![&ours], vec![&fifth]),
                "not there" => (vec![], vec![&fifth]),
                _ => (vec![], vec![&ours, &theirs]),
            };
            let block_of = |number, list: &[&Transaction]| block(number, 0, list.iter().map(|tx| (*tx).clone()).collect());
            chain.canonical(&block_of(4, &old));
            let five = chain.canonical(&block_of(5, &last));
            let old_at = if case == "before" { 4 } else { 5 };
            let mut s = chain.state().with_tx_history(history.clone());
            let kept: Arc<dyn KvBackend> = results.clone();
            // An old row, whose part of the owner is told only where the store does not have it.
            let mut told_once = info_of(&ours, old_at);
            told_once.receipt = Some(tron_proto::ResourceReceipt { origin_energy_usage: 7, ..Default::default() });
            if case != "unknown" {
                chain.refer(&ours, 5);
                s.tx_history.as_ref().unwrap().put(&id(&ours), &told_once).unwrap();
                s.tx_history.as_ref().unwrap().put(&id(&theirs), &info_of(&theirs, 5)).unwrap();
            }
            if *by_block != "none" {
                s = s.with_transaction_ret(kept.clone());
            }
            if *by_block == "kept" {
                for (number, list) in [(4, &old), (5, &last)] {
                    let info = |tx: &&Transaction| if id(tx) == id(&ours) { told_once.clone() } else { info_of(tx, number) };
                    let ret = tron_proto::TransactionRet {
                        block_number: number,
                        block_time_stamp: 1_800_000_000_000,
                        transactioninfo: list.iter().map(info).collect(),
                    };
                    tron_chainbase::TransactionRetStore::new(kept.clone()).put(number, &ret).unwrap();
                }
            }
            match case {
                "no body" => BlockStore::new(chain.blocks.clone()).delete(&five).unwrap(),
                "no name" => BlockIndexStore::new(chain.index.clone()).delete(5).unwrap(),
                _ => {}
            }
            // The fifth is not final where the fourth has it, as at the time of a change of branch.
            s.dyn_props.save_latest_solidified_block_num(old_at);
            for (what, answer) in WITH_RESULTS {
                for store in [&transactions, &history, &blocks, &index, &properties, &results] {
                    store.forget();
                }
                let told = answer(&json!([hx(id(&ours))]), &s).unwrap();
                let read = [
                    transactions.count(|_| true),
                    history.count(|key| key == id(&ours)),
                    history.count(|_| true),
                    blocks.count(|_| true),
                    properties.count(|key| key == HEAD),
                    index.count(|_| true),
                    properties.count(|key| key == FINAL),
                    results.count(|_| true),
                ];
                let (mut reads, mut found) = (reads, found);
                if case == "no body" || case == "no name" {
                    // What Ethereum's answers say is of the block, and that is gone.
                    let with_block = what.starts_with("Ethereum's");
                    found = *by_block == "kept" && !with_block;
                    reads[7] *= usize::from(!with_block);
                }
                if what == "what a final one did" {
                    reads[6] = 1;
                }
                if found && what.starts_with("what") {
                    let owner = told["receipt"].get("origin_energy_usage").is_some();
                    assert_eq!(owner, *by_block != "kept", "{case}, {by_block}, {what}: {told}");
                }
                if told.is_object() != found || read != reads {
                    wrong.push(format!("{case}, {by_block}, {what}: found {} {read:?}, not {found} {reads:?}", told.is_object()));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A head that cannot be read is an error on every way that needs it, and one that is not there
/// where a block is missing. A block above the one clients were shown last is not there for them,
/// and has not been pruned either.
#[test]
fn the_head_says_whether_a_block_is_gone_or_still_to_come() {
    const HEAD: &[u8] = b"latest_block_header_number";
    let ours = tx(1);
    for (what, answer) in WITH_RESULTS {
        for gone in [false, true] {
            let properties = Arc::new(Told::default());
            let mut chain = Chain::new();
            chain.dyn_props = properties.clone();
            let four = chain.canonical(&block(4, 0, vec![]));
            let five = chain.canonical(&block(5, 0, vec![ours.clone()]));
            chain.refer(&ours, 5);
            let results = mem();
            keep_results(&results, 5, &[&ours]);
            let s = chain.state().with_transaction_ret(results);
            s.dyn_props.save_latest_solidified_block_num(5);
            if gone {
                BlockStore::new(chain.blocks.clone()).delete(&five).unwrap();
            }
            let ask = || answer(&json!([hx(id(&ours))]), &s).map(|told| told.is_object()).map_err(|_| ());
            let known = !gone || !what.starts_with("Ethereum's");
            assert_eq!(ask(), Ok(known), "{what}, gone: {gone}");

            *properties.refused.lock().unwrap() = Some(HEAD.to_vec());
            assert_eq!(ask(), Err(()), "{what}, gone: {gone}: the head cannot be read");
            *properties.refused.lock().unwrap() = None;

            let head = properties.rows.get(HEAD).unwrap().unwrap();
            properties.delete(HEAD).unwrap();
            assert_eq!(ask(), if gone { Err(()) } else { Ok(true) }, "{what}, gone: {gone}: there is no head");
            properties.put(HEAD, &head).unwrap();

            s.filters.show(tron_rpc::LastBlock { id: four, time: 0 });
            assert_eq!(ask(), Ok(false), "{what}, gone: {gone}: clients see the chain up to 4");
            s.filters.show(tron_rpc::LastBlock { id: five, time: 0 });
            assert_eq!(ask(), Ok(known), "{what}, gone: {gone}: and up to 5");
        }
    }
}
