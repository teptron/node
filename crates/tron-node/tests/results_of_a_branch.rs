//! What the node tells of a block while it changes from one branch to the other:
//! after every single write to the index of blocks and to the results, an answer of
//! JSON-RPC is of one block, and the results kept for a height are those of the
//! block the index names there.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hex_literal::hex;
use prost::Message as _;
use serde_json::{json, Value};
use tron_chainbase::{
    AccountStore, BlockIndexStore, BlockStore, BlockUndoStore, DynamicPropertiesStore, KvBackend,
    KvError, MemBackend, TransactionRetStore, WriteOp,
};
use tron_crypto::address::Address;
use tron_executor::StateBackends;
use tron_node::index_hook::IndexHook;
use tron_node::sync::{AcceptOutcome, SyncConfig, SyncDriver};
use tron_proto::transaction::{contract::ContractType, Contract, Raw};
use tron_proto::{Account, Block, BlockHeader, Transaction, TransferContract};
use tron_types::{block_id_from_block, BlockId};

const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] =
    hex!("1234567890123456789012345678901234567890123456789012345678901234");
const TIME: i64 = 1_700_000_000_000;

type Look = Box<dyn Fn() + Send + Sync>;

/// Whether a store fails what it is asked: its name, `get`, `put`, `delete`, `scan` or `sync`,
/// and the key.
type Fault = Box<dyn Fn(&str, &str, &[u8]) -> bool + Send + Sync>;

/// Who looks at the node before and after a write, and what fails.
#[derive(Default)]
struct Looks {
    before: Mutex<Option<Arc<Look>>>,
    after: Mutex<Option<Arc<Look>>>,
    fault: Mutex<Option<Fault>>,
}

impl Looks {
    fn fail(&self, fault: impl Fn(&str, &str, &[u8]) -> bool + Send + Sync + 'static) {
        *self.fault.lock().unwrap() = Some(Box::new(fault));
    }

    /// Fails the first time only.
    fn fail_once(&self, fault: impl Fn(&str, &str, &[u8]) -> bool + Send + Sync + 'static) {
        let done = AtomicBool::new(false);
        self.fail(move |store, what, key| fault(store, what, key) && !done.swap(true, Ordering::SeqCst));
    }

    fn mend(&self) {
        *self.fault.lock().unwrap() = None;
    }
}

fn look(at: &Mutex<Option<Arc<Look>>>) {
    let look = at.lock().unwrap().clone();
    if let Some(look) = look {
        look();
    }
}

struct Watched {
    name: &'static str,
    rows: Arc<dyn KvBackend>,
    looks: Arc<Looks>,
}

impl Watched {
    fn check(&self, what: &str, key: &[u8]) -> Result<(), KvError> {
        match &*self.looks.fault.lock().unwrap() {
            Some(fault) if fault(self.name, what, key) => Err(KvError::Backend("a full disk".into())),
            _ => Ok(()),
        }
    }

    fn write(&self, write: impl FnOnce() -> Result<(), KvError>) -> Result<(), KvError> {
        look(&self.looks.before);
        write()?;
        look(&self.looks.after);
        Ok(())
    }
}

impl KvBackend for Watched {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.check("get", key)?;
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.check("put", key)?;
        self.write(|| self.rows.put(key, value))
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.check("delete", key)?;
        self.write(|| self.rows.delete(key))
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.check("put", &[])?;
        self.write(|| self.rows.write_batch(ops))
    }
    fn sync_wal(&self) -> Result<(), KvError> {
        self.check("sync", &[])?;
        self.rows.sync_wal()
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.check("scan", &[])?;
        self.rows.scan_all()
    }
}

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

struct Node {
    driver: SyncDriver,
    rpc: tron_rpc::RpcState,
    results: Arc<dyn KvBackend>,
    index: Arc<dyn KvBackend>,
    looks: Arc<Looks>,
    broker: Arc<tron_rpc::PubSubBroker>,
    state: StateBackends,
    blocks: Arc<dyn KvBackend>,
    refs: Arc<dyn KvBackend>,
    undo: BlockUndoStore,
}

fn node() -> Node {
    let looks = Arc::new(Looks::default());
    let watched = |name| -> Arc<dyn KvBackend> { Arc::new(Watched { name, rows: mem(), looks: looks.clone() }) };
    let (blocks, index, results, refs) = (watched("blocks"), watched("index"), watched("results"), watched("refs"));
    let store = || watched("state");
    let dyn_props = store();
    let state = StateBackends {
        accounts: store(),
        witnesses: store(),
        votes: store(),
        delegation: store(),
        delegated_resources: store(),
        delegated_resource_account_index: None,
        dyn_props,
        proposals: store(),
        name_index: store(),
        id_index: store(),
        asset_v1: store(),
        asset_v2: store(),
        contracts: store(),
        abi: store(),
        exchange_v1: store(),
        exchange_v2: store(),
        market_orders: store(),
        market_account: store(),
        nullifiers: store(),
        merkle_trees: None,
        code: Some(store()),
        storage_row: Some(store()),
        contract_state: Some(store()),
        chain: Some(tron_chainbase::ChainTransactions::new(refs.clone(), blocks.clone(), index.clone())),
        block_index: Some(index.clone()),
        witness_schedule: Some(store()),
        reward_vi: None,
        account_asset: None,
    };
    // The chain stands on its genesis block, as every node before its first block.
    let head = DynamicPropertiesStore::new(state.dyn_props.clone());
    head.save_latest_block_header_number(0);
    head.save_latest_block_header_timestamp(TIME);
    let genesis = genesis();
    head.save_latest_block_header_hash(genesis.1.as_bytes());
    BlockStore::new(blocks.clone()).put(&genesis.1, &genesis.0).unwrap();
    BlockIndexStore::new(index.clone()).put(&genesis.1).unwrap();
    head.save_latest_solidified_block_num(0);
    let alice = Account { address: ALICE.to_vec(), balance: 1_000_000_000, ..Default::default() };
    AccountStore::new(state.accounts.clone()).put(&Address::from_raw(ALICE), &alice).unwrap();

    let broker = tron_rpc::PubSubBroker::new_arc();
    let hook = Arc::new(IndexHook::new(results.clone()));
    hook.attach_filters(broker.filters().clone());
    let rpc = tron_rpc::RpcState::new(
        state.accounts.clone(),
        blocks.clone(),
        index.clone(),
        refs.clone(),
        state.dyn_props.clone(),
        1,
    )
    .with_transaction_ret(results.clone())
    .with_pubsub(broker.clone());
    let undo = BlockUndoStore::new(watched("undo"));
    let driver = driver(&state, &blocks, hook, &broker).with_undo_store(undo.clone());
    Node { driver, rpc, results, index, looks, broker, state, blocks, refs, undo }
}

fn driver(
    state: &StateBackends,
    blocks: &Arc<dyn KvBackend>,
    hook: Arc<IndexHook>,
    broker: &Arc<tron_rpc::PubSubBroker>,
) -> SyncDriver {
    let config = SyncConfig {
        peers: vec![],
        max_blocks: None,
        tail_interval: Duration::from_millis(1),
        initial_backoff: Duration::from_millis(1),
        blocks_backend: blocks.clone(),
        progress_log_interval: 0,
        advertise_port: 18_888,
        tip_test: false,
        p2p_rate_limits: Default::default(),
        fetch_block_timeout: Duration::from_millis(200),
        fetch_inflight_per_peer: 64,
        peer_is_fast_forward: false,
        follow_tip: false,
    };
    SyncDriver::new(state.clone(), config).with_index_hook(hook).with_pubsub(broker.clone())
}

fn transfer(amount: i64) -> Transaction {
    let mut to = [0x41u8; 21];
    to[1..].fill(0xbb);
    let contract = TransferContract { owner_address: ALICE.to_vec(), to_address: to.to_vec(), amount };
    let parameter = Some(prost_types::Any {
        type_url: "type.googleapis.com/protocol.TransferContract".into(),
        value: contract.encode_to_vec(),
    });
    let contract = Contract { r#type: ContractType::TransferContract as i32, parameter, ..Default::default() };
    let raw = Raw { contract: vec![contract], timestamp: TIME, expiration: TIME + 600_000, ..Default::default() };
    let mut tx = Transaction { raw_data: Some(raw), ..Default::default() };
    tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
    tx
}

/// The block every chain here stands on, named and stored as in every database.
fn genesis() -> (Block, BlockId) {
    block(0, &[0; 32], 0, &[], vec![])
}

/// Blocks of one height differ by `late`, milliseconds after their slot.
fn block(num: i64, parent: &[u8], late: i64, amounts: &[i64], account_state_root: Vec<u8>) -> (Block, BlockId) {
    let transactions: Vec<_> = amounts.iter().map(|amount| transfer(*amount)).collect();
    let raw = tron_proto::block_header::Raw {
        number: num,
        timestamp: TIME + num * 3000 + late,
        parent_hash: parent.to_vec(),
        tx_trie_root: tron_types::calc_tx_trie_root(&transactions).map_or_else(Vec::new, |root| root.to_vec()),
        witness_address: ALICE.to_vec(),
        version: 28,
        account_state_root,
        ..Default::default()
    };
    let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
    let mut block = Block { transactions, block_header: Some(header) };
    tron_types::sign_block(&mut block, &ALICE_PRIV).unwrap();
    let id = block_id_from_block(&block).unwrap();
    (block, id)
}

fn hash(id: &[u8]) -> String {
    format!("0x{}", hex::encode(id))
}

/// The receipts of a block as (block, transaction), `None` for a refusal.
fn receipts(rpc: &tron_rpc::RpcState, block: &str) -> Option<Vec<(Value, Value)>> {
    let answer = tron_rpc::methods::eth_get_block_receipts(&json!([block]), rpc).ok()?;
    let of = |receipt: &Value| (receipt["blockHash"].clone(), receipt["transactionHash"].clone());
    Some(answer.as_array()?.iter().map(of).collect())
}

/// Looks at everything known of `blocks` and says whether all is of one block. How
/// often anything was told is counted in `told`.
fn watch(node: &Node, blocks: &[(BlockId, Vec<String>)], told: Arc<Mutex<Vec<String>>>) -> Look {
    let (rpc, blocks) = (node.rpc.clone(), blocks.to_vec());
    let results = TransactionRetStore::new(node.results.clone());
    let (index, stored) = (BlockIndexStore::new(node.index.clone()), BlockStore::new(node.blocks.clone()));
    Box::new(move || {
        let of_one_block = |found: Vec<(Value, Value)>| {
            let Some((name, _)) = found.first().cloned() else { return };
            let (id, transactions) = blocks.iter().find(|(id, _)| name == hash(id.as_bytes())).unwrap();
            let expected: Vec<_> = transactions.iter().map(|tx| (name.clone(), json!(tx))).collect();
            assert_eq!(found, expected, "block {}", id.num());
            told.lock().unwrap().push(hash(id.as_bytes()));
        };
        for num in 1..=4 {
            if let Some(found) = receipts(&rpc, &format!("0x{num:x}")) {
                of_one_block(found);
            }
            if let (Ok(id), Some(kept)) = (index.get(num), results.get(num).unwrap()) {
                let time = stored.get(&id).unwrap().block_header.unwrap().raw_data.unwrap().timestamp;
                assert_eq!(kept.block_time_stamp, time, "the results at {num} are of another block");
            }
        }
        for (id, transactions) in &blocks {
            if let Some(found) = receipts(&rpc, &hash(id.as_bytes())) {
                assert!(found.iter().all(|(name, _)| *name == hash(id.as_bytes())));
                of_one_block(found);
            }
            for tx in transactions {
                let receipt = tron_rpc::methods::eth_get_transaction_receipt(&json!([tx]), &rpc).unwrap();
                if !receipt.is_null() {
                    let (_, of_block) =
                        blocks.iter().find(|(id, _)| receipt["blockHash"] == hash(id.as_bytes())).unwrap();
                    let place = of_block.iter().position(|other| other == tx).expect("the block has it");
                    assert_eq!(receipt["transactionIndex"], format!("0x{place:x}"));
                }
            }
        }
    })
}

fn known(store: &BlockStore, made: &[&(Block, BlockId)]) -> Vec<(BlockId, Vec<String>)> {
    made.iter().map(|(block, id)| (*id, store.tx_ids_for(id, block).iter().map(|tx| hash(tx)).collect())).collect()
}

#[test]
fn every_write_of_a_change_of_branch_leaves_answers_of_one_block() {
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    // Both branches have the transaction of 7, and it is first in one alone. Their
    // blocks 3 have the very same transactions.
    let a2 = block(2, one.1.as_bytes(), 0, &[7, 20], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[30, 31], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[21, 7], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[30, 31], vec![]);
    let b4 = block(4, b3.1.as_bytes(), 1, &[40], vec![]);
    let made = known(&node.rpc.blocks, &[&one, &a2, &a3, &b2, &b3, &b4]);
    let told = Arc::new(Mutex::new(Vec::new()));
    *node.looks.after.lock().unwrap() = Some(Arc::new(watch(&node, &made, told.clone())));

    for (block, _) in [&one, &a2, &a3] {
        let outcome = node.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }
    for (block, _) in [&b2, &b3] {
        assert!(matches!(node.driver.accept_block(block, None), AcceptOutcome::SideFork(_)));
    }
    for id in [a2.1, a3.1] {
        assert!(receipts(&node.rpc, &hash(id.as_bytes())).is_some());
    }
    for id in [b2.1, b3.1] {
        assert!(receipts(&node.rpc, &hash(id.as_bytes())).is_none(), "nothing was run of it");
    }
    told.lock().unwrap().clear();

    let outcome = node.driver.accept_block(&b4.0, None);
    assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    for id in [a2.1, a3.1] {
        assert!(receipts(&node.rpc, &hash(id.as_bytes())).is_none(), "it has left the chain");
    }
    for (id, transactions) in &made[3..] {
        let name = format!("0x{:x}", id.num());
        assert_eq!(receipts(&node.rpc, &name).unwrap().len(), transactions.len());
    }
    // The new ones are told as they come, but for the last, after which nothing is
    // written. The old ones are gone before the change writes anything: they were told
    // by number and by hash when B4 itself was stored, and never again.
    let told = told.lock().unwrap();
    for id in [b2.1, b3.1] {
        assert!(told.contains(&hash(id.as_bytes())), "block {}", id.num());
    }
    for id in [a2.1, a3.1] {
        let times = told.iter().filter(|name| **name == hash(id.as_bytes())).count();
        assert_eq!(times, 2, "block {}", id.num());
    }
}

#[test]
fn a_change_that_fails_leaves_the_results_of_the_old_branch() {
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7, 20], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[30], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[21, 7], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[30], vec![]);
    // The state it speaks of is not the one it makes.
    let b4 = block(4, b3.1.as_bytes(), 1, &[40], vec![0xff; 32]);
    let made = known(&node.rpc.blocks, &[&one, &a2, &a3, &b2, &b3, &b4]);
    let look = watch(&node, &made, Arc::default());
    *node.looks.after.lock().unwrap() = Some(Arc::new(look));
    for (block, _) in [&one, &a2, &a3, &b2, &b3] {
        node.driver.accept_block(block, None);
    }
    node.rpc.dyn_props.put_long(b"ALLOW_ACCOUNT_STATE_ROOT", 1);
    let outcome = node.driver.accept_block(&b4.0, None);
    assert!(matches!(outcome, AcceptOutcome::RejectedExecution(_)), "{outcome:?}");

    assert_eq!(node.driver.head_number(), 3);
    for id in [a2.1, a3.1] {
        assert!(receipts(&node.rpc, &hash(id.as_bytes())).is_some());
        assert_eq!(node.rpc.block_index.get(id.num() as i64).unwrap(), id);
    }
    assert!(BlockIndexStore::new(node.index.clone()).get(4).is_err(), "the block that failed is no part of the chain");
}

#[test]
fn a_new_block_is_announced_when_its_results_can_be_read() {
    let mut node = node();
    let heads = Mutex::new(node.broker.subscribe_heads());
    *node.looks.before.lock().unwrap() = Some(Arc::new(Box::new(move || {
        assert!(heads.lock().unwrap().try_recv().is_err(), "announced before all was written");
    })));
    let one = block(1, genesis().1.as_bytes(), 0, &[7], vec![]);
    assert!(matches!(node.driver.accept_block(&one.0, None), AcceptOutcome::Accepted(_)));
    *node.looks.before.lock().unwrap() = None;
    assert!(receipts(&node.rpc, "latest").is_some());
}

/// Two branches from block 1: the node has gone A2, A3 and knows B2, B3, and B4 makes
/// it change.
struct Branches {
    one: (Block, BlockId),
    a: [(Block, BlockId); 2],
    b: [(Block, BlockId); 3],
}

/// `wrong` is the height of the block of B that speaks of a state it does not make.
fn branches(node: &mut Node, wrong: Option<i64>) -> Branches {
    let root = |num: i64| if wrong == Some(num) { vec![0xff; 32] } else { vec![] };
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7, 20], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[30, 31], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[21, 7], root(2));
    let b3 = block(3, b2.1.as_bytes(), 1, &[30, 31], root(3));
    let b4 = block(4, b3.1.as_bytes(), 1, &[40], root(4));
    if wrong.is_some() {
        node.rpc.dyn_props.put_long(b"ALLOW_ACCOUNT_STATE_ROOT", 1);
    }
    for (block, _) in [&one, &a2, &a3] {
        let outcome = node.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }
    for (block, _) in [&b2, &b3] {
        assert!(matches!(node.driver.accept_block(block, None), AcceptOutcome::SideFork(_)));
    }
    Branches { one, a: [a2, a3], b: [b2, b3, b4] }
}

/// The index names the last block and those before it and nothing above, and every one
/// of them has its results.
fn assert_whole(node: &Node, last: &BlockId, about: &str) {
    let head = node.rpc.dyn_props.latest_block_header_hash().unwrap().unwrap();
    assert_eq!(hash(&head), hash(last.as_bytes()), "{about}: the last block");
    let results = TransactionRetStore::new(node.results.clone());
    let mut id = *last;
    for num in (1..=last.num() as i64).rev() {
        assert_eq!(node.rpc.block_index.get(num).unwrap(), id, "{about}: the block of {num}");
        let raw = node.rpc.blocks.get(&id).unwrap().block_header.unwrap().raw_data.unwrap();
        let kept = results.get(num).unwrap().unwrap_or_else(|| panic!("{about}: no results of {num}"));
        assert_eq!(kept.block_time_stamp, raw.timestamp, "{about}: whose results {num} has");
        assert!(receipts(&node.rpc, &hash(id.as_bytes())).is_some(), "{about}: the receipts of {num}");
        id = BlockId::from_raw(raw.parent_hash.try_into().unwrap());
    }
    let index = BlockIndexStore::new(node.index.clone());
    for num in last.num() as i64 + 1..6 {
        assert!(index.get(num).is_err(), "{about}: {num} is above the last block");
        assert!(results.get(num).unwrap().is_none(), "{about}: results of {num}");
    }
}

#[test]
fn a_change_of_branch_that_cannot_be_written_is_taken_back() {
    for height in 2..=4i64 {
        for (store, what) in [
            ("index", "get"),
            ("index", "put"),
            ("index", "sync"),
            ("results", "delete"),
            ("results", "sync"),
            ("results", "put"),
            ("refs", "put"),
        ] {
            let about = format!("{what} of {store} at {height}");
            let by_height = matches!((store, what), ("index" | "results", "get" | "put" | "delete"));
            // The others fail in the first block, and only the old heights have results.
            if (!by_height && height > 2) || (what == "delete" && height == 4) {
                continue;
            }
            let mut node = node();
            let way = branches(&mut node, None);
            let mut heads = node.broker.subscribe_heads();
            let key = height.to_be_bytes();
            node.looks.fail_once(move |at, does, of| at == store && does == what && (!by_height || of == key));
            let outcome = node.driver.accept_block(&way.b[2].0, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{about}: {outcome:?}");
            assert_whole(&node, &way.a[1].1, &about);
            while let Ok(head) = heads.try_recv() {
                assert_ne!(head.0["number"], "0x4", "{about}: it was announced");
            }

            // The blocks were not at fault: given again they are taken.
            for (block, _) in &way.b {
                node.driver.accept_block(block, None);
            }
            assert_whole(&node, &way.b[2].1, &about);
        }
    }
}

#[test]
fn a_block_that_fails_in_a_change_of_branch_leaves_nothing_above_the_last_block() {
    for wrong in 2..=4 {
        let mut node = node();
        let way = branches(&mut node, Some(wrong));
        let outcome = node.driver.accept_block(&way.b[2].0, None);
        assert!(matches!(outcome, AcceptOutcome::RejectedExecution(_)), "{outcome:?}");
        assert_whole(&node, &way.a[1].1, &format!("wrong {wrong}"));
    }
}

#[test]
fn when_the_old_branch_cannot_be_written_again_no_block_is_taken_until_a_new_start() {
    let mut node = node();
    let way = branches(&mut node, None);
    node.looks.fail(|store, what, _| store == "results" && what == "put");
    let outcome = node.driver.accept_block(&way.b[2].0, None);
    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    // Also when the disk has room again.
    node.looks.mend();
    let mut heads = node.broker.subscribe_heads();
    let next = block(2, way.one.1.as_bytes(), 2, &[50], vec![]);
    for (block, _) in [&next, &way.a[0], &way.b[0], &way.b[1], &way.b[2]] {
        let outcome = node.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    }
    assert!(heads.try_recv().is_err());

    let mut node = started_again(node);
    assert_whole(&node, &way.one.1, "after the start");
    for (block, _) in &way.a {
        let outcome = node.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }
    assert_whole(&node, &way.a[1].1, "after the start");
}

/// A new driver over the same stores.
fn again(node: &Node) -> SyncDriver {
    let hook = IndexHook::new(node.results.clone());
    hook.attach_filters(node.broker.filters().clone());
    driver(&node.state, &node.blocks, Arc::new(hook), &node.broker).with_undo_store(node.undo.clone())
}

/// Without peers it puts its stores in order and is done.
fn run(driver: &mut SyncDriver) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let (_stop, stopped) = tokio::sync::broadcast::channel(1);
    runtime.block_on(driver.run(stopped));
}

fn started_again(node: Node) -> Node {
    let mut driver = again(&node);
    run(&mut driver);
    Node { driver, ..node }
}

#[test]
fn a_block_whose_results_cannot_be_written_is_not_taken() {
    for (store, what) in
        [("results", "put"), ("results", "sync"), ("refs", "put"), ("index", "put"), ("blocks", "put")]
    {
        let about = format!("{what} of {store}");
        let mut node = node();
        let mut heads = node.broker.subscribe_heads();
        let filter = node.broker.filters().create(tron_rpc::filters::FilterKind::BlockHeader).unwrap();
        // What is written of a block of just now is made durable at once.
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
        let two = block(2, one.1.as_bytes(), now - TIME - 6000, &[7], vec![]);
        node.driver.accept_block(&one.0, None);
        heads.try_recv().unwrap();
        node.broker.filters().changes(filter);

        node.looks.fail(move |at, does, _| at == store && does == what);
        for _ in 0..2 {
            let outcome = node.driver.accept_block(&two.0, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{about}: {outcome:?}");
            assert!(heads.try_recv().is_err(), "{about}: it was announced");
            assert!(node.broker.filters().changes(filter).unwrap().1.is_empty(), "{about}");
        }
        node.looks.mend();
        if (store, what) == ("results", "sync") {
            // Then the name cannot be taken back for good either.
            node = started_again(node);
        }
        assert_whole(&node, &one.1, &about);

        let outcome = node.driver.accept_block(&two.0, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{about}: {outcome:?}");
        assert_whole(&node, &two.1, &about);
        assert_eq!(heads.try_recv().unwrap().0["number"], "0x2", "{about}");
        assert_eq!(node.broker.filters().changes(filter).unwrap().1.len(), 1, "{about}");
    }
}

#[test]
fn a_state_that_cannot_be_committed_stops_the_node() {
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let two = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    node.driver.accept_block(&one.0, None);
    let mut heads = node.broker.subscribe_heads();
    // One store is written by then: nobody knows whose state the node has.
    let writes = AtomicUsize::new(0);
    node.looks.fail(move |store, what, _| {
        store == "state" && what == "put" && writes.fetch_add(1, Ordering::SeqCst) == 1
    });
    for _ in 0..2 {
        let outcome = node.driver.accept_block(&two.0, None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
        assert!(heads.try_recv().is_err(), "it was announced");
    }
}

/// Everything that tells clients of a block, over JSON-RPC, HTTP and gRPC: the names of
/// what tells of this one.
fn ways_to(rpc: &tron_rpc::RpcState, id: &BlockId, tx: &[u8]) -> Vec<&'static str> {
    use tron_grpc::proto::wallet_server::Wallet as _;
    use tron_proto::protocol::{BytesMessage, NumberMessage};
    use tron_rpc::methods::*;
    let num = id.num() as i64;
    let (height, block, tx_id) = (format!("0x{num:x}"), hash(id.as_bytes()), hash(tx));
    let told = |answer: &Result<Value, RpcError>| {
        matches!(answer, Ok(value) if ![json!(null), json!({}), json!([])].contains(value))
    };
    let answers = [
        ("eth_getBlockReceipts, number", told(&eth_get_block_receipts(&json!([height]), rpc))),
        ("eth_getBlockReceipts, hash", told(&eth_get_block_receipts(&json!([block]), rpc))),
        ("eth_getTransactionReceipt", told(&eth_get_transaction_receipt(&json!([tx_id]), rpc))),
        ("eth_getTransactionByHash", told(&eth_get_transaction_by_hash(&json!([tx_id]), rpc))),
        ("eth_getBlockByNumber", told(&eth_get_block_by_number(&json!([height, false]), rpc))),
        ("eth_getBlockByHash", told(&eth_get_block_by_hash(&json!([block, false]), rpc))),
        ("eth_getLogs, hash", eth_get_logs(&json!([{"blockHash": block}]), rpc).is_ok()),
        ("getBlockByNum", told(&get_block_by_num(&json!([num]), rpc))),
        ("getBlockById", told(&get_block_by_id(&json!([block]), rpc))),
        ("getTransactionById", told(&get_transaction_by_id(&json!([tx_id]), rpc))),
        ("getTransactionInfoById", told(&get_transaction_info_by_id(&json!([tx_id]), rpc))),
        ("getTransactionInfoByBlockNum", told(&get_transaction_info_by_block_num(&json!([num]), rpc))),
        ("eth_blockNumber", eth_block_number(&json!([]), rpc).unwrap() == json!(height)),
        ("getNowBlock", get_now_block(&json!([]), rpc).unwrap()["hash"] == json!(block)),
    ];
    let bytes = |value: &[u8]| tonic::Request::new(BytesMessage { value: value.to_vec() });
    let number = || tonic::Request::new(NumberMessage { num });
    let wallet = tron_grpc::WalletService::new(rpc.clone());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let grpc = runtime.block_on(async {
        [
            ("gRPC block, number", wallet.get_block_by_num(number()).await.unwrap().get_ref().block_header.is_some()),
            ("gRPC block, id", wallet.get_block_by_id(bytes(id.as_bytes())).await.unwrap().get_ref().block_header.is_some()),
            ("gRPC transaction", wallet.get_transaction_by_id(bytes(tx)).await.unwrap().get_ref().raw_data.is_some()),
            ("gRPC info", !wallet.get_transaction_info_by_id(bytes(tx)).await.unwrap().get_ref().id.is_empty()),
            (
                "gRPC infos",
                !wallet.get_transaction_info_by_block_num(number()).await.unwrap().get_ref().transaction_info.is_empty(),
            ),
        ]
    });
    answers.into_iter().chain(grpc).filter(|(_, told)| *told).map(|(way, _)| way).collect()
}

/// How many ways there are.
const WAYS: usize = 19;

#[test]
fn a_block_is_told_of_in_every_way_once_it_is_committed_and_in_none_before() {
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[6], vec![]);
    let two = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let tx_of = |made: &(Block, BlockId)| node.rpc.blocks.tx_ids_for(&made.1, &made.0)[0];
    let (tx_one, tx_two) = (tx_of(&one), tx_of(&two));
    assert!(matches!(node.driver.accept_block(&one.0, None), AcceptOutcome::Accepted(_)));
    assert_eq!(ways_to(&node.rpc, &one.1, &tx_one).len(), WAYS);

    let (rpc, id, looked) = (node.rpc.clone(), two.1, Arc::new(AtomicUsize::new(0)));
    let count = looked.clone();
    *node.looks.after.lock().unwrap() = Some(Arc::new(Box::new(move || {
        let write = count.fetch_add(1, Ordering::SeqCst);
        assert_eq!(ways_to(&rpc, &id, &tx_two), [""; 0], "write {write}");
    })));
    assert!(matches!(node.driver.accept_block(&two.0, None), AcceptOutcome::Accepted(_)));
    *node.looks.after.lock().unwrap() = None;
    assert!(looked.load(Ordering::SeqCst) > 3);
    assert_eq!(ways_to(&node.rpc, &two.1, &tx_two).len(), WAYS);
}

/// A checkpoint that cannot write anything down until it is mended.
fn blocked_checkpoint(at: &std::path::Path) -> (tron_chainbase::CheckPointV2, std::path::PathBuf) {
    let path = at.join("checkpoint");
    let checkpoint = tron_chainbase::CheckPointV2::new(&path);
    if path.exists() {
        std::fs::remove_dir(&path).unwrap();
    }
    std::fs::write(&path, b"no directory").unwrap();
    (checkpoint, path)
}

#[test]
fn a_block_whose_commit_never_began_is_told_to_nobody() {
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let two = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    assert!(matches!(node.driver.accept_block(&one.0, None), AcceptOutcome::Accepted(_)));
    let dir = tempfile::tempdir().unwrap();
    let (checkpoint, path) = blocked_checkpoint(dir.path());
    node.driver = node.driver.with_checkpoint(checkpoint.clone());
    let outcome = node.driver.accept_block(&two.0, None);
    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(checkpoint.list().unwrap().is_empty());
    assert_eq!(node.driver.head_number(), 1);

    let tx = node.rpc.blocks.tx_ids_for(&two.1, &two.0)[0];
    assert_eq!(ways_to(&node.rpc, &two.1, &tx), [""; 0]);
    // It is not for those who answer to say that the next start does not need it.
    assert_eq!(BlockIndexStore::new(node.index.clone()).get(2).unwrap(), two.1);
    assert!(node.results.get(&2i64.to_be_bytes()).unwrap().is_some());

    let mut node = started_again(node);
    assert_whole(&node, &one.1, "after the start");
    assert!(matches!(node.driver.accept_block(&two.0, None), AcceptOutcome::Accepted(_)));
    assert_eq!(ways_to(&node.rpc, &two.1, &tx).len(), WAYS);
}

/// What the commit wrote down first is done again by the start.
#[test]
fn a_commit_that_fails_after_its_manifest_is_finished_at_the_start() {
    for (failing, head) in [("state", 1)] {
        let mut node = node();
        let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
        let two = block(2, one.1.as_bytes(), 0, &[7], vec![]);
        node.driver.accept_block(&one.0, None);
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = tron_chainbase::CheckPointV2::new(dir.path());
        let lead = Arc::new(tron_node::sync::SyncLeadership::new());
        node.driver = node.driver.with_checkpoint(checkpoint.clone()).with_leadership(lead.clone());
        node.looks.fail_once(move |store, what, _| store == failing && what == "put");
        let outcome = node.driver.accept_block(&two.0, None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
        node.looks.mend();
        assert_eq!(node.driver.head_number(), head);
        let tx = known(&BlockStore::new(node.blocks.clone()), &[&two]).remove(0).1.remove(0);
        let tx = hex::decode(&tx[2..]).unwrap();
        assert_eq!(ways_to(&node.rpc, &two.1, &tx), [""; 0], "{failing}");

        // The driver of a peer that connects only now puts nothing in order either.
        run(&mut again(&node).with_leadership(lead));
        assert_eq!(ways_to(&node.rpc, &two.1, &tx), [""; 0], "{failing}");
        assert_eq!(BlockIndexStore::new(node.index.clone()).get(2).unwrap(), two.1);
        assert!(node.results.get(&2i64.to_be_bytes()).unwrap().is_some());

        assert_eq!(tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap().0, 1);
        let node = started_again(node);
        assert_whole(&node, &two.1, "after the start");
        assert_eq!(ways_to(&node.rpc, &two.1, &tx).len(), WAYS, "{failing}");
    }
}

/// B2 speaks of a state it does not make, and the first commit on the way back to A2
/// fails when all is written down in its manifest.
#[test]
fn a_commit_that_fails_on_the_way_back_to_the_old_branch_is_finished_at_the_start() {
    let mut node = node();
    let way = branches(&mut node, Some(2));
    let dir = tempfile::tempdir().unwrap();
    let checkpoint = tron_chainbase::CheckPointV2::new(dir.path());
    let lead = Arc::new(tron_node::sync::SyncLeadership::new());
    node.driver = node.driver.with_checkpoint(checkpoint.clone()).with_leadership(lead.clone());
    let stored = AtomicBool::new(false);
    node.looks.fail_once(move |store, what, _| {
        if store == "results" && what == "put" {
            stored.store(true, Ordering::SeqCst);
        }
        store == "state" && what == "put" && stored.load(Ordering::SeqCst)
    });
    let outcome = node.driver.accept_block(&way.b[2].0, None);
    node.looks.mend();
    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    assert_eq!(node.driver.head_number(), 1);
    let tx = node.rpc.blocks.tx_ids_for(&way.a[0].1, &way.a[0].0)[0];
    assert_eq!(ways_to(&node.rpc, &way.a[0].1, &tx), [""; 0]);
    assert_eq!(BlockIndexStore::new(node.index.clone()).get(2).unwrap(), way.a[0].1);
    run(&mut again(&node).with_leadership(lead));

    assert_eq!(tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap().0, 1);
    assert_eq!(node.driver.head_number(), 2);
    let repaired = tron_executor::repair_head_ahead_of_blocks(&node.state, &node.blocks, &node.undo, &checkpoint, |_, _| Ok(Vec::new()));
    assert!(matches!(repaired, Ok(None)), "{repaired:?}");
    let node = started_again(node);
    assert_whole(&node, &way.a[0].1, "after the start");
    assert_eq!(ways_to(&node.rpc, &way.a[0].1, &tx).len(), WAYS);
}

/// A node that keeps the checkpoints of its blocks: they are old, it catches up.
fn catching_up(dir: &std::path::Path) -> (Node, tron_chainbase::CheckPointV2) {
    let mut node = node();
    let checkpoint = tron_chainbase::CheckPointV2::new(dir);
    node.driver = node.driver.with_checkpoint(checkpoint.clone());
    // A block may speak of the state it makes.
    node.state.dyn_props.put(b"ALLOW_ACCOUNT_STATE_ROOT", &1i64.to_be_bytes()).unwrap();
    (node, checkpoint)
}

/// All rows of the state, store by store.
fn rows(state: &StateBackends) -> Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)> {
    let optional = |store: &Option<Arc<dyn KvBackend>>| store.clone().unwrap_or_else(mem);
    let stores = [
        ("accounts", state.accounts.clone()),
        ("witnesses", state.witnesses.clone()),
        ("votes", state.votes.clone()),
        ("delegation", state.delegation.clone()),
        ("delegated_resources", state.delegated_resources.clone()),
        ("dyn_props", state.dyn_props.clone()),
        ("proposals", state.proposals.clone()),
        ("name_index", state.name_index.clone()),
        ("id_index", state.id_index.clone()),
        ("asset_v1", state.asset_v1.clone()),
        ("asset_v2", state.asset_v2.clone()),
        ("contracts", state.contracts.clone()),
        ("abi", state.abi.clone()),
        ("exchange_v1", state.exchange_v1.clone()),
        ("exchange_v2", state.exchange_v2.clone()),
        ("market_orders", state.market_orders.clone()),
        ("market_account", state.market_account.clone()),
        ("nullifiers", state.nullifiers.clone()),
        ("code", optional(&state.code)),
        ("storage_row", optional(&state.storage_row)),
        ("contract_state", optional(&state.contract_state)),
        ("block_index", optional(&state.block_index)),
        ("witness_schedule", optional(&state.witness_schedule)),
    ];
    stores
        .map(|(name, store)| {
            let mut rows = store.scan_all().unwrap();
            rows.sort();
            (name, rows)
        })
        .into()
}

/// The state of a node that was given these blocks alone.
fn state_after(blocks: &[&(Block, BlockId)]) -> Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)> {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _) = catching_up(dir.path());
    for (block, _) in blocks {
        let outcome = node.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }
    rows(&node.state)
}

/// The stores in which two states differ.
fn differing(
    one: &[(&'static str, Vec<(Vec<u8>, Vec<u8>)>)],
    other: &[(&'static str, Vec<(Vec<u8>, Vec<u8>)>)],
) -> Vec<&'static str> {
    one.iter().zip(other).filter(|(one, other)| one != other).map(|(one, _)| one.0).collect()
}

/// The checkpoints that are kept while the node catches up are written again by the next
/// start, or by the stop. None of them may be of a block that was taken back.
#[test]
fn a_block_taken_back_does_not_return_with_its_checkpoint() {
    // One branch alone pays: a payment of the other would write the same rows again.
    let mut wrong = change_forth_and_back(&[7], &[]);
    wrong.extend(change_forth_and_back(&[], &[7]));
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// From the branch A, whose block 2 has the payments `a`, to B with `b`, and back.
fn change_forth_and_back(a: &[i64], b: &[i64]) -> Vec<String> {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, a, vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, b, vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let b4 = block(4, b3.1.as_bytes(), 1, &[], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[], vec![]);
    let a4 = block(4, a3.1.as_bytes(), 0, &[], vec![]);
    let a5 = block(5, a4.1.as_bytes(), 0, &[], vec![]);
    let mut wrong = Vec::new();
    for recovered_between in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, checkpoint) = catching_up(dir.path());
        for (block, _) in [&one, &a2, &b2] {
            node.driver.accept_block(block, None);
        }
        for (way, blocks, last, alone) in [
            ("forth", vec![&b3, &b4], &b4, [&one, &b2, &b3, &b4].to_vec()),
            ("back", vec![&a3, &a4, &a5], &a5, [&one, &a2, &a3, &a4, &a5].to_vec()),
        ] {
            if way == "forth" || !recovered_between {
                assert!(!checkpoint.list().unwrap().is_empty(), "{way}: nothing was kept: no test of anything");
            }
            for (block, _) in blocks {
                let head = node.rpc.dyn_props.latest_block_header_hash().unwrap().unwrap();
                let outcome = node.driver.accept_block(block, None);
                let raw = block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap();
                let changes = matches!(outcome, AcceptOutcome::Accepted(_)) && raw.parent_hash != head;
                if changes && !checkpoint.list().unwrap().is_empty() {
                    wrong.push(format!("{way}: a change of branch leaves checkpoints"));
                }
            }
            assert_eq!(node.rpc.dyn_props.latest_block_header_hash().unwrap().unwrap(), *last.1.as_bytes(), "{way}");
            let alone = state_after(&alone);
            assert_eq!(differing(&rows(&node.state), &alone), [""; 0], "{way}: before anything is recovered");
            if recovered_between || way == "back" {
                tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap();
                let differ = differing(&rows(&node.state), &alone);
                if !differ.is_empty() {
                    wrong.push(format!("{way}, A pays {a:?}, recovered between {recovered_between}: {differ:?}"));
                    // The way back would begin with a state that is spoilt already.
                    break;
                }
            }
        }
    }
    wrong
}

/// The blocks of the new branch are taken back too when a later one of it is refused.
#[test]
fn a_refused_branch_does_not_return_with_its_checkpoints() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[7], vec![]);
    let alone = state_after(&[&one, &a2, &a3]);
    let mut wrong = Vec::new();
    for refused in [3, 4] {
        // The state it speaks of is not the one it makes.
        let root = |num| if num == refused { vec![0xff; 32] } else { vec![] };
        let b3 = block(3, b2.1.as_bytes(), 1, &[], root(3));
        let b4 = block(4, b3.1.as_bytes(), 1, &[], root(4));
        let dir = tempfile::tempdir().unwrap();
        let (mut node, checkpoint) = catching_up(dir.path());
        for (block, _) in [&one, &a2, &a3, &b2, &b3] {
            node.driver.accept_block(block, None);
        }
        let outcome = node.driver.accept_block(&b4.0, None);
        assert!(matches!(outcome, AcceptOutcome::RejectedExecution(_)), "{outcome:?}");
        assert_eq!(differing(&rows(&node.state), &alone), [""; 0], "before anything is recovered");
        tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap();
        let differ = differing(&rows(&node.state), &alone);
        if !differ.is_empty() {
            wrong.push(format!("block {refused} refused: {differ:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Then nothing was taken back, and it is nobody's fault but the disk's.
#[test]
fn a_change_of_branch_does_not_begin_when_the_stores_cannot_be_put_on_disk() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let dir = tempfile::tempdir().unwrap();
    let (mut node, checkpoint) = catching_up(dir.path());
    for (block, _) in [&one, &a2, &b2] {
        node.driver.accept_block(block, None);
    }
    let (before, kept) = (rows(&node.state), checkpoint.list().unwrap());
    let tx = node.rpc.blocks.tx_ids_for(&a2.1, &a2.0)[0];
    node.looks.fail(|store, what, _| store == "state" && what == "sync");
    let outcome = node.driver.accept_block(&b3.0, None);
    node.looks.mend();
    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    assert_eq!(differing(&rows(&node.state), &before), [""; 0]);
    assert_eq!(checkpoint.list().unwrap(), kept);
    assert_eq!(ways_to(&node.rpc, &a2.1, &tx).len(), WAYS, "clients still see the old branch");
    // What the disk has is not known, as after a commit that failed.
    let outcome = node.driver.accept_block(&b3.0, None);
    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");

    tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap();
    let mut node = started_again(node);
    assert_whole(&node, &a2.1, "after the start");
    for (block, _) in [&b2, &b3] {
        node.driver.accept_block(block, None);
    }
    assert_whole(&node, &b3.1, "after the start");
}

/// Its rows may be nowhere else. The node has stopped by then and takes nothing back.
#[test]
fn the_checkpoint_of_a_commit_that_failed_outlives_a_change_of_branch() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[20], vec![]);
    for (whose, results_before, last) in [("the old branch", 2, &a2), ("the new branch", 4, &b3)] {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, checkpoint) = catching_up(dir.path());
        // One store of the block is written by then.
        let (results, writes) = (AtomicUsize::new(0), AtomicUsize::new(0));
        node.looks.fail(move |store, what, _| match (store, what) {
            ("results", "put") => {
                results.fetch_add(1, Ordering::SeqCst);
                false
            }
            ("state", "put") if results.load(Ordering::SeqCst) == results_before => {
                writes.fetch_add(1, Ordering::SeqCst) == 1
            }
            _ => false,
        });
        for (block, _) in [&one, &a2, &b2, &b3] {
            node.driver.accept_block(block, None);
        }
        let kept = checkpoint.list().unwrap();
        for (block, _) in [&a2, &b2, &b3] {
            let outcome = node.driver.accept_block(block, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{whose}: {outcome:?}");
        }
        assert_eq!(checkpoint.list().unwrap(), kept, "{whose}");
        node.looks.mend();
        let alone = if last.1 == a2.1 { state_after(&[&one, &a2]) } else { state_after(&[&one, &b2, &b3]) };
        assert_ne!(differing(&rows(&node.state), &alone), [""; 0], "{whose}: the commit has not failed");
        tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap();
        assert_eq!(differing(&rows(&node.state), &alone), [""; 0], "{whose}");
    }
}

/// What would take a block back is written before the block. Without it nothing of the
/// block is, so the node goes on, and the old branch is laid over nothing.
#[test]
fn a_block_whose_undo_record_is_refused_changes_nothing() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[7], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let mut wrong = Vec::new();
    for (way, before, refused, last) in [
        ("on top of the last block", vec![&one], &a2, &one),
        ("in a change of branch", vec![&one, &a2, &b2], &b3, &a2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut node = node();
        node.state.dyn_props.put(b"ALLOW_ACCOUNT_STATE_ROOT", &1i64.to_be_bytes()).unwrap();
        for (block, _) in &before {
            node.driver.accept_block(block, None);
        }
        let checkpoint = tron_chainbase::CheckPointV2::new(dir.path());
        node.driver = node.driver.with_checkpoint(checkpoint.clone());
        node.looks.fail_once(|store, what, _| store == "undo" && what == "put");
        let outcome = node.driver.accept_block(&refused.0, None);
        node.looks.mend();
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{way}: {outcome:?}");
        let alone = if last.1 == one.1 { state_after(&[&one]) } else { state_after(&[&one, &a2]) };
        let differ = differing(&rows(&node.state), &alone);
        if !differ.is_empty() || !checkpoint.list().unwrap().is_empty() || node.undo.is_broken() {
            wrong.push(format!("{way}: {differ:?}, final values refused: {}", node.undo.is_broken()));
            continue;
        }
        assert_whole(&node, &last.1, way);
        for (block, _) in [&b2, &b3] {
            node.driver.accept_block(block, None);
        }
        assert_whole(&node, &b3.1, way);
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Nobody knows then whose state it is.
#[test]
fn after_a_commit_that_failed_the_state_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, _) = catching_up(dir.path());
    let lead = Arc::new(tron_node::sync::SyncLeadership::new());
    node.driver = node.driver.with_leadership(lead.clone());
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let two = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    node.driver.accept_block(&one.0, None);
    let gate = lead.committed_read_gate();
    let read = || {
        let mut done = false;
        let answer = gate.read(&mut || {
            done = true;
            Ok(Value::Null)
        });
        (answer.is_ok(), done)
    };
    assert_eq!(read(), (true, true));
    let writes = AtomicUsize::new(0);
    node.looks.fail(move |store, what, _| {
        store == "state" && what == "put" && writes.fetch_add(1, Ordering::SeqCst) == 1
    });
    assert!(matches!(node.driver.accept_block(&two.0, None), AcceptOutcome::StorageFailed(_)));
    assert_eq!(read(), (false, false));
}

/// A block was taken back, or applied, and only then there was an error: its checkpoint was
/// gone before it could be deleted. That is not a step that changed nothing.
#[test]
fn a_step_that_happened_is_not_taken_for_one_that_did_not() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[7], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    for (step, last, chain) in [("A2 taken back", &one, vec![&one]), ("B2 applied", &b2, vec![&one, &b2])] {
        let dir = tempfile::tempdir().unwrap();
        let (mut node, checkpoint) = catching_up(dir.path());
        for (block, _) in [&one, &a2, &b2] {
            node.driver.accept_block(block, None);
        }
        let (root, armed) = (checkpoint.root_path().to_path_buf(), AtomicBool::new(last.1 == one.1));
        node.looks.fail(move |store, what, _| {
            if (store, what) == ("results", "put") {
                armed.store(true, Ordering::SeqCst);
            }
            if (store, what) == ("state", "put") && armed.load(Ordering::SeqCst) {
                for left in std::fs::read_dir(&root).unwrap() {
                    std::fs::remove_file(left.unwrap().path()).unwrap();
                }
            }
            false
        });
        let outcome = node.driver.accept_block(&b3.0, None);
        node.looks.mend();
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{step}: {outcome:?}");
        assert!(checkpoint.list().unwrap().is_empty(), "{step}");
        let outcome = node.driver.accept_block(&one.0, None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{step}, it goes on: {outcome:?}");
        let node = started_again(node);
        assert_eq!(differing(&rows(&node.state), &state_after(&chain)), [""; 0], "{step}");
        assert_whole(&node, &last.1, step);
    }
}

/// The undo record of an old block was there when the change began and cannot be read when
/// the block is to be taken back. Only the blocks above it are applied again, and clients
/// see the old branch also when there was none.
#[test]
fn a_block_that_was_not_taken_back_is_not_applied_again() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let b4 = block(4, b3.1.as_bytes(), 1, &[], vec![]);
    for unread in [3i64, 2] {
        let about = format!("the record of block {unread}");
        let dir = tempfile::tempdir().unwrap();
        let (mut node, checkpoint) = catching_up(dir.path());
        for (block, _) in [&one, &a2, &a3, &b2, &b3] {
            node.driver.accept_block(block, None);
        }
        let reads = AtomicUsize::new(0);
        node.looks.fail(move |store, what, key| {
            (store, what) == ("undo", "get")
                && key == unread.to_be_bytes()
                && reads.fetch_add(1, Ordering::SeqCst) == 1
        });
        let outcome = node.driver.accept_block(&b4.0, None);
        node.looks.mend();
        assert!(matches!(&outcome, AcceptOutcome::StorageFailed(why) if why.contains("not taken back")), "{about}: {outcome:?}");
        assert_eq!(differing(&rows(&node.state), &state_after(&[&one, &a2, &a3])), [""; 0], "{about}");
        assert!(checkpoint.list().unwrap().is_empty(), "{about}");
        assert_whole(&node, &a3.1, &about);
        for (block, _) in [&b2, &b3, &b4] {
            node.driver.accept_block(block, None);
        }
        assert_eq!(differing(&rows(&node.state), &state_after(&[&one, &b2, &b3, &b4])), [""; 0], "{about}, then");
        assert_whole(&node, &b4.1, &about);
    }
}

/// So it is with the archive: what was taken back before the fault goes from it and comes
/// again with its block, and it answers for the whole old branch at once.
#[test]
fn a_change_that_ends_half_way_back_leaves_the_archive_with_the_old_branch() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[30], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let b4 = block(4, b3.1.as_bytes(), 1, &[], vec![]);
    for unread in [3i64, 2] {
        let about = format!("the record of block {unread}");
        let dir = tempfile::tempdir().unwrap();
        let (mut node, archive) = archived();
        node.driver = node.driver.with_checkpoint(tron_chainbase::CheckPointV2::new(dir.path()));
        for (block, _) in [&one, &a2, &a3, &b2, &b3] {
            node.driver.accept_block(block, None);
        }
        let whose = |node: &Node| [&one.1, &a2.1, &a3.1].map(|id| balance(&node.rpc, id, receiver()).unwrap());
        let before = whose(&node);
        let reads = AtomicUsize::new(0);
        node.looks.fail(move |store, what, key| {
            (store, what) == ("undo", "get") && key == unread.to_be_bytes() && reads.fetch_add(1, Ordering::SeqCst) == 1
        });
        let outcome = node.driver.accept_block(&b4.0, None);
        node.looks.mend();
        assert!(matches!(&outcome, AcceptOutcome::StorageFailed(why) if why.contains("not taken back")), "{about}: {outcome:?}");
        assert_eq!(archive.reader().coverage().unwrap(), Some((0, 3)), "{about}");
        assert_eq!(whose(&node), before, "{about}");
        for (block, _) in [&b2, &b3, &b4] {
            node.driver.accept_block(block, None);
        }
        assert_eq!(archive.reader().coverage().unwrap(), Some((0, 4)), "{about}, then");
        assert_eq!(balance(&node.rpc, &b4.1, receiver()).unwrap().0, 0, "{about}, then");
        assert_eq!(archive.counters().coverage_resets.load(Ordering::SeqCst), 0, "{about}");
    }
}

/// The old branch A2, A3 and the new one B2, B3, B4, of which the last may be refused.
struct Way {
    one: (Block, BlockId),
    a: [(Block, BlockId); 2],
    b: [(Block, BlockId); 3],
    refused: bool,
    /// The chains there may be, and the state of each.
    chains: Vec<(BlockId, Vec<(&'static str, Vec<(Vec<u8>, Vec<u8>)>)>)>,
}

fn way(refused: bool) -> Way {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[7], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[20], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    // The state it speaks of is not the one it makes.
    let b4 = block(4, b3.1.as_bytes(), 1, &[], if refused { vec![0xff; 32] } else { vec![] });
    let mut chains = vec![vec![&one], vec![&one, &a2], vec![&one, &a2, &a3], vec![&one, &b2], vec![&one, &b2, &b3]];
    if !refused {
        chains.push(vec![&one, &b2, &b3, &b4]);
    }
    let chains = chains.iter().map(|chain| (chain[chain.len() - 1].1, state_after(chain))).collect();
    Way { one, a: [a2, a3], b: [b2, b3, b4], refused, chains }
}

/// The node is on one chain, wholly. Returns the last block.
fn assert_one_chain(node: &Node, way: &Way, about: &str) -> BlockId {
    let head = node.rpc.dyn_props.latest_block_header_hash().unwrap().unwrap();
    let (last, alone) = way.chains.iter().find(|(id, _)| *id.as_bytes() == head).expect("one of the chains");
    assert_eq!(differing(&rows(&node.state), alone), [""; 0], "{about}: not the state of its {}", last.num());
    assert_whole(node, last, about);
    *last
}

/// How a change of branch ends in which the disk refuses the write `at`, and with `stays`
/// all after it. `None` if there are not so many.
fn change_with_a_refused_write(way: &Way, at: usize, stays: bool) -> Option<&'static str> {
    let dir = tempfile::tempdir().unwrap();
    let (mut node, checkpoint) = catching_up(dir.path());
    for (block, _) in [&way.one, &way.a[0], &way.a[1], &way.b[0], &way.b[1]] {
        node.driver.accept_block(block, None);
    }
    let writes = Arc::new(AtomicUsize::new(0));
    let count = writes.clone();
    node.looks.fail(move |store, what, _| {
        // The new block itself is stored before the change begins.
        if matches!(what, "get" | "scan") || (store, what) == ("blocks", "put") {
            return false;
        }
        let write = count.fetch_add(1, Ordering::SeqCst);
        write == at || (stays && write > at)
    });
    let outcome = node.driver.accept_block(&way.b[2].0, None);
    node.looks.mend();
    if writes.load(Ordering::SeqCst) <= at {
        return None;
    }
    let [new, old] = [way.b[2].1, way.a[1].1];
    // A block that everybody knows changes nothing, and a node that has stopped says so.
    let end = if matches!(node.driver.accept_block(&way.one.0, None), AcceptOutcome::StorageFailed(_)) {
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "stopped: {outcome:?}");
        let before = (rows(&node.state), checkpoint.list().unwrap());
        let next = block(4, old.as_bytes(), 0, &[], vec![]);
        for (block, _) in [&way.b[2], &next, &way.a[1]] {
            let outcome = node.driver.accept_block(block, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "stopped, then {outcome:?}");
        }
        assert!(before == (rows(&node.state), checkpoint.list().unwrap()), "written after the stop");
        "stopped"
    } else {
        let accepted = matches!(outcome, AcceptOutcome::Accepted(_));
        assert_eq!(assert_one_chain(&node, way, "at once"), if accepted { new } else { old }, "{outcome:?}");
        assert!(checkpoint.list().unwrap().is_empty(), "a checkpoint is left");
        assert!(!node.undo.is_broken(), "final values are refused");
        if !accepted {
            for (block, _) in &way.b {
                node.driver.accept_block(block, None);
            }
            let last = assert_one_chain(&node, way, "the branch came again");
            assert_eq!(last, if way.refused { old } else { new }, "the branch came again");
        }
        if accepted { "changed" } else { "restored" }
    };

    tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap();
    let repaired = tron_executor::repair_head_ahead_of_blocks(&node.state, &node.blocks, &node.undo, &checkpoint, |_, _| Ok(Vec::new()));
    assert!(matches!(repaired, Ok(None)), "a block or its name is lost: {repaired:?}");
    let node = started_again(node);
    let last = assert_one_chain(&node, way, "after a start");
    for num in (2..=last.num() as i64).rev() {
        tron_executor::rollback_block(&node.state, num, &node.undo).unwrap();
    }
    let mut differ = differing(&rows(&node.state), &way.chains[0].1);
    differ.retain(|store| *store != "block_index");
    assert_eq!(differ, [""; 0], "taken back to the first block");
    Some(end)
}

/// The disk refuses the k-th write of a change of branch, for every k. Then the node is on
/// one of the two branches at once, or it has stopped and is on one chain after a start.
#[test]
fn a_refused_write_at_any_step_of_a_change_of_branch_leaves_one_chain() {
    let mut wrong = Vec::new();
    for (refused, stays) in [(false, false), (false, true), (true, false), (true, true)] {
        let way = way(refused);
        let mut ends = std::collections::BTreeMap::new();
        for at in 0.. {
            assert!(at < 2000, "there is no end of writes");
            let end = std::panic::AssertUnwindSafe(|| change_with_a_refused_write(&way, at, stays));
            match std::panic::catch_unwind(end) {
                Ok(None) => break,
                Ok(Some(end)) => *ends.entry(end).or_insert(0) += 1,
                Err(why) => {
                    let words = why.downcast_ref::<&str>().map(|why| why.to_string());
                    let why = words.or(why.downcast_ref::<String>().cloned()).unwrap_or_default().replace('\n', " ");
                    let why: String = why.chars().take(160).collect();
                    wrong.push(format!("the last refused {refused}, stays {stays}, write {at}: {why}"));
                }
            }
        }
        println!("the last refused {refused}, stays {stays}: {ends:?}");
        // The change begins with putting the stores on disk. If that fails nobody knows what
        // the disk has, so the node stops there too, and always if no write succeeds after.
        let expected: &[&str] = match (refused, stays) {
            (_, true) => &["stopped"],
            (false, false) => &["changed", "restored", "stopped"],
            (true, false) => &["restored", "stopped"],
        };
        if wrong.is_empty() {
            assert_eq!(ends.keys().copied().collect::<Vec<_>>(), expected, "the last refused {refused}, stays {stays}");
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
}

/// The transaction of 7 was in A2 and is in B3 now. Old databases have results by
/// transaction, with the height they were of.
#[test]
fn a_transaction_is_told_of_where_it_is_now() {
    use tron_rpc::methods::*;
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[21], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[7], vec![]);
    for block in [&one, &a2] {
        assert!(matches!(node.driver.accept_block(&block.0, None), AcceptOutcome::Accepted(_)));
    }
    let results = TransactionRetStore::new(node.results.clone());
    let old = results.get(2).unwrap().unwrap().transactioninfo.remove(0);
    let history = mem();
    history.put(&old.id, &old.encode_to_vec()).unwrap();
    let tx = hash(&old.id);
    node.rpc = node.rpc.with_tx_history(history.clone());
    assert!(matches!(node.driver.accept_block(&b2.0, None), AcceptOutcome::SideFork(_)));
    assert!(matches!(node.driver.accept_block(&b3.0, None), AcceptOutcome::Accepted(_)));
    assert_eq!(receipts(&node.rpc, "0x3").unwrap()[0].1, tx);
    assert_eq!(node.refs.get(&old.id).unwrap().unwrap(), 3i64.to_be_bytes());

    // The heights by which it is told of: receipt, transaction, results and those of a
    // final block, and whether it is found, also in a final block.
    let heights = |rpc: &tron_rpc::RpcState| {
        let asked = json!([tx]);
        let height = |answer: Value, field: &str| answer[field].clone();
        (
            height(eth_get_transaction_receipt(&asked, rpc).unwrap(), "blockNumber"),
            height(eth_get_transaction_by_hash(&asked, rpc).unwrap(), "blockNumber"),
            height(get_transaction_info_by_id(&asked, rpc).unwrap(), "blockNumber"),
            height(get_transaction_info_by_id_solidity(&asked, rpc).unwrap(), "blockNumber"),
            !get_transaction_by_id(&asked, rpc).unwrap().is_null(),
            !get_transaction_by_id_solidity(&asked, rpc).unwrap().is_null(),
        )
    };
    let three = |last_final| (json!("0x3"), json!("0x3"), json!(3), if last_final { json!(3) } else { Value::Null }, true, last_final);
    let props = DynamicPropertiesStore::new(node.state.dyn_props.clone());
    props.save_latest_solidified_block_num(2);
    assert_eq!(heights(&node.rpc), three(false));
    props.save_latest_solidified_block_num(3);
    assert_eq!(heights(&node.rpc), three(true));
    // With the results by transaction alone nothing is known of what it did in B3.
    let mut old_alone = node.rpc.clone();
    old_alone.transaction_ret = None;
    assert!(get_transaction_info_by_id(&json!([tx]), &old_alone).unwrap().is_null());
    assert_eq!(get_transaction_info_by_block_num(&json!([3]), &old_alone).unwrap(), json!([]));
    assert_eq!(eth_get_transaction_by_hash(&json!([tx]), &old_alone).unwrap()["blockNumber"], "0x3");

    // A reference outlives its block too: then the results by transaction say it, if they
    // are of a block that has it.
    node.refs.put(&old.id, &2i64.to_be_bytes()).unwrap();
    let nowhere = (Value::Null, Value::Null, Value::Null, Value::Null, false, false);
    assert_eq!(heights(&node.rpc), nowhere);
    let new = results.get(3).unwrap().unwrap().transactioninfo.remove(0);
    history.put(&new.id, &new.encode_to_vec()).unwrap();
    assert_eq!(heights(&node.rpc), three(true));
    node.refs.delete(&old.id).unwrap();
    assert_eq!(heights(&node.rpc), three(true));
}

/// As the balance is asked for a block of either branch before and after every write, of a
/// node without a gate, its answer is that of this block and names a block of its branch.
/// So it is also when the archive cannot be read as the old branch is taken back, once or
/// until the first block of the new one has passed it by: then it answers nothing until a
/// block has put it in order.
#[test]
fn every_write_of_a_change_of_branch_leaves_a_balance_of_one_branch() {
    let receiver = receiver();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[21], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    for (wrong, faults) in [false, true].into_iter().flat_map(|wrong| (0..=2).map(move |faults| (wrong, faults))) {
        let about = format!("wrong {wrong}, faults {faults}");
        let root = if wrong { vec![0xff; 32] } else { vec![] };
        let b4 = block(4, b3.1.as_bytes(), 1, &[40], root);
        // What each block answers when its branch is the only one.
        let mut expected = Vec::new();
        for branch in [vec![&one, &a2, &a3], vec![&one, &b2, &b3, &b4]] {
            let (mut node, _) = archived();
            for (block, id) in branch {
                if id.num() == 4 && wrong {
                    continue;
                }
                assert!(matches!(node.driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
                for of in [ALICE, receiver] {
                    expected.push((*id, of, balance(&node.rpc, id, of).unwrap()));
                }
            }
        }
        let (mut node, archive) = archived();
        if wrong {
            DynamicPropertiesStore::new(node.state.dyn_props.clone()).put_long(b"ALLOW_ACCOUNT_STATE_ROOT", 1);
        }
        for (block, _) in [&one, &a2, &a3, &b2, &b3] {
            node.driver.accept_block(block, None);
        }
        let told = Arc::new(Mutex::new(Vec::new()));
        let (rpc, undo, asked, count) = (node.rpc.clone(), node.undo.clone(), expected.clone(), told.clone());
        // Only the writer's own reads of how far the archive goes fail.
        let (answering, left) = (Arc::new(AtomicBool::new(false)), AtomicUsize::new(faults));
        let answers = answering.clone();
        node.looks.fail(move |store, what, key| {
            store == "archive"
                && what == "get"
                && key.ends_with(b"head")
                && !answers.load(Ordering::SeqCst)
                && left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)).is_ok()
        });
        let blames = about.clone();
        let look: Arc<Look> = Arc::new(Box::new(move || {
            // While the state is written an answer waits until it is.
            if undo.at_rest().is_none() {
                return;
            }
            answering.store(true, Ordering::SeqCst);
            for (id, of, expected) in &asked {
                if let Ok(answer) = balance(&rpc, id, *of) {
                    assert_eq!(&answer, expected, "{blames}: {} at {}", hash(of), hash(id.as_bytes()));
                    count.lock().unwrap().push(*id);
                }
            }
            answering.store(false, Ordering::SeqCst);
        }));
        *node.looks.before.lock().unwrap() = Some(look.clone());
        *node.looks.after.lock().unwrap() = Some(look.clone());
        let outcome = node.driver.accept_block(&b4.0, None);
        assert_eq!(matches!(outcome, AcceptOutcome::Accepted(_)), !wrong, "{outcome:?}");
        *node.looks.before.lock().unwrap() = None;
        *node.looks.after.lock().unwrap() = None;
        look();
        let told = told.lock().unwrap();
        for (_, id) in [&one, &b2, &b3] {
            // After two faults the third block mends the archive, and with it the second.
            assert!(told.contains(id), "{about}: nothing was told of {}", id.num());
        }
        let last = if wrong { a3.1 } else { b4.1 };
        assert!(balance(&node.rpc, &last, ALICE).is_ok(), "{about}");
        assert!(balance(&node.rpc, &one.1, ALICE).is_ok(), "{about}: nothing of the archive is lost");
        assert_eq!(archive.counters().coverage_resets.load(Ordering::SeqCst), 0, "{about}");
    }
}

/// Who gets the transfers. He has no account before them.
fn receiver() -> [u8; 21] {
    let mut receiver = [0xbb; 21];
    receiver[0] = 0x41;
    receiver
}

fn balance(rpc: &tron_rpc::RpcState, id: &BlockId, of: [u8; 21]) -> Result<(i64, Vec<u8>), tron_rpc::methods::RpcError> {
    let answer = tron_rpc::methods::balance_at(&Address::from_raw(of), id.num() as i64, id.as_bytes(), rpc);
    answer.map(|answer| (answer.balance, answer.block_identifier.unwrap().hash))
}

/// A node with an archive of states and without a gate.
fn archived() -> (Node, Arc<tron_index::ArchiveWriter>) {
    let node = node();
    let zero = genesis().1;
    BlockIndexStore::new(node.index.clone()).put(&zero).unwrap();
    let rows = Arc::new(Watched { name: "archive", rows: mem(), looks: node.looks.clone() });
    archived_in(node, rows)
}

/// The archive of the node is in `rows`.
fn archived_in(mut node: Node, rows: Arc<dyn KvBackend>) -> (Node, Arc<tron_index::ArchiveWriter>) {
    use tron_chainbase::UndoStoreId::{Accounts, DynProps, Witnesses};
    let state = &node.state;
    let stores = vec![
        (Accounts, state.accounts.clone()),
        (DynProps, state.dyn_props.clone()),
        (Witnesses, state.witnesses.clone()),
    ];
    let archive = Arc::new(tron_index::ArchiveWriter::new(rows, Some(node.undo.clone()), stores.clone()));
    archive.check_or_init().unwrap();
    let hook = IndexHook::new(node.results.clone()).with_archive(archive.clone());
    hook.attach_filters(node.broker.filters().clone());
    let config = tron_executor::ExecConfig { capture_state_deltas: true, ..Default::default() };
    node.driver = driver(&node.state, &node.blocks, Arc::new(hook), &node.broker)
        .with_undo_store(node.undo.clone())
        .with_exec_config(config);
    node.rpc = node
        .rpc
        // It is read between the writes of the one who would have to go on.
        .with_archive(tron_rpc::ArchiveApiState::new(archive.reader().with_wait(Duration::ZERO), stores.clone()))
        .with_final_state(node.undo.clone(), stores);
    (node, archive)
}

/// The node is stopped before the k-th write of a change of branch, for every k. The archive is
/// told of a block, applied or taken back, only after the state has it, so it can be left behind
/// the state or with blocks that are taken back. The next start compares the two: whatever is
/// read then is of the chain, and with the next block nothing is missing.
#[test]
fn a_stop_between_the_state_and_the_archive_is_made_up_for_by_the_start() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[30], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[20], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let b4 = block(4, b3.1.as_bytes(), 1, &[], vec![]);
    // Every chain there may be, with what the receiver has got after its last block.
    let chains = [
        vec![(&one, 0)],
        vec![(&one, 0), (&a2, 7)],
        vec![(&one, 0), (&a2, 7), (&a3, 37)],
        vec![(&one, 0), (&b2, 20)],
        vec![(&one, 0), (&b2, 20), (&b3, 20)],
        vec![(&one, 0), (&b2, 20), (&b3, 20), (&b4, 20)],
    ];
    let (mut behind, mut with_others, mut even) = (0, 0, 0);
    for at in 0.. {
        let about = format!("stopped before write {at}");
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = tron_chainbase::CheckPointV2::new(dir.path());
        let node = node();
        let rows: Arc<dyn KvBackend> = Arc::new(Watched { name: "archive", rows: mem(), looks: node.looks.clone() });
        let (mut node, _) = archived_in(node, rows.clone());
        node.driver = node.driver.with_checkpoint(checkpoint.clone());
        for (block, _) in [&one, &a2, &a3, &b2, &b3] {
            node.driver.accept_block(block, None);
        }
        let writes = AtomicUsize::new(0);
        *node.looks.before.lock().unwrap() = Some(Arc::new(Box::new(move || {
            if writes.fetch_add(1, Ordering::SeqCst) == at {
                std::panic::resume_unwind(Box::new("the process ends"));
            }
        })));
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(node.driver.accept_block(&b4.0, None))));
        *node.looks.before.lock().unwrap() = None;
        if ended.is_ok() {
            break;
        }

        // All that was in memory is gone.
        node.undo = BlockUndoStore::new(node.undo.backend().clone());
        tron_executor::replay_pending_checkpoints(&node.state, &checkpoint).unwrap();
        let repaired = tron_executor::repair_head_ahead_of_blocks(&node.state, &node.blocks, &node.undo, &checkpoint, |_, _| Ok(Vec::new()));
        assert!(matches!(repaired, Ok(None)), "{about}: {repaired:?}");
        let (mut node, archive) = archived_in(node, rows);
        // Clients may be shown an earlier block than the last one of the state.
        let head = DynamicPropertiesStore::new(node.state.dyn_props.clone()).latest_block_header_hash().unwrap().unwrap();
        let chain = chains.iter().find(|chain| *chain[chain.len() - 1].0 .1.as_bytes() == head).expect("one of the chains");
        let last = chain.len() as i64;
        let left = archive.coverage().unwrap().unwrap().1;
        archive.align_with_chain().unwrap();
        let brought = archive.coverage().unwrap().unwrap().1;
        with_others += usize::from(brought < left);
        assert!(brought <= last, "{about}: {brought} of {last}");
        node.driver = node.driver.with_checkpoint(checkpoint);
        // As a start does it, before blocks above the last one are removed.
        let settings = DynamicPropertiesStore::new(node.state.dyn_props.clone());
        node.state.chain.as_ref().unwrap().complete(&settings).unwrap();
        run(&mut node.driver);
        let answers_of = |node: &Node, about: &str| {
            for (block, has) in chain {
                assert_eq!(balance(&node.rpc, &block.1, receiver()).unwrap().0, *has, "{about}: {}", block.1.num());
            }
        };
        if brought == last {
            even += 1;
            answers_of(&node, &about);
        } else {
            behind += 1;
            assert!(archive.reader().coverage().is_err(), "{about}: it is read though it misses blocks");
        }

        let next = block(last + 1, &head, 2, &[], vec![]);
        let outcome = node.driver.accept_block(&next.0, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{about}: {outcome:?}");
        assert_eq!(archive.reader().coverage().unwrap(), Some((0, last + 1)), "{about}, then");
        answers_of(&node, &format!("{about}, then"));
        assert_eq!(balance(&node.rpc, &next.1, receiver()).unwrap().0, chain[chain.len() - 1].1, "{about}, then");
        assert_eq!(archive.counters().coverage_resets.load(Ordering::SeqCst), 0, "{about}");
    }
    println!("behind {behind}, with blocks of the other branch {with_others}, even {even}");
    assert!(behind > 0 && with_others > 0 && even > 0, "{behind}, {with_others}, {even}");
}

/// The archive misses block A2, fills the gap with A3 and cannot record A3 itself. Then
/// another branch comes from below, without the transfer of A2: nobody has got it there.
#[test]
fn a_gap_filled_before_a_change_of_branch_leaves_nothing_of_the_old_one() {
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let a3 = block(3, a2.1.as_bytes(), 0, &[], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[], vec![]);
    let b4 = block(4, b3.1.as_bytes(), 1, &[], vec![]);
    let (mut node, archive) = archived();
    node.driver.accept_block(&one.0, None);
    node.looks.fail_once(|store, what, key| store == "archive" && what == "get" && key.ends_with(b"head"));
    node.driver.accept_block(&a2.0, None);
    assert!(archive.reader().coverage().is_err());
    let writes = AtomicUsize::new(0);
    node.looks.fail(move |store, what, _| store == "archive" && what == "put" && writes.fetch_add(1, Ordering::SeqCst) == 1);
    node.driver.accept_block(&a3.0, None);
    node.looks.mend();
    assert!(archive.reader().coverage().is_err());
    for (block, _) in [&b2, &b3, &b4] {
        node.driver.accept_block(block, None);
    }
    assert_eq!(archive.reader().coverage().unwrap(), Some((0, 4)));
    for id in [&one.1, &b2.1, &b3.1, &b4.1] {
        assert_eq!(balance(&node.rpc, id, receiver()).unwrap().0, 0, "{}", id.num());
    }
    assert_eq!(archive.counters().coverage_resets.load(Ordering::SeqCst), 0);
}

/// Something happens once before the archive looks for a row.
struct BeforeSeek {
    rows: MemBackend,
    once: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}
impl KvBackend for BeforeSeek {
    fn get(&self, k: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.rows.get(k)
    }
    fn put(&self, k: &[u8], v: &[u8]) -> Result<(), KvError> {
        self.rows.put(k, v)
    }
    fn delete(&self, k: &[u8]) -> Result<(), KvError> {
        self.rows.delete(k)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.rows.write_batch(ops)
    }
    fn sync_wal(&self) -> Result<(), KvError> {
        self.rows.sync_wal()
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_all()
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        let once = self.once.lock().unwrap().take();
        if let Some(f) = once {
            f()
        }
        self.rows.scan_from(start, limit)
    }
}

/// The block is let go after the reader has found it in the archive.
#[test]
fn a_balance_at_a_block_that_is_let_go_meanwhile_is_not_that_of_another() {
    use tron_chainbase::UndoStoreId::{Accounts, DynProps, Witnesses};
    let mut node = node();
    let zero = genesis().1;
    BlockIndexStore::new(node.index.clone()).put(&zero).unwrap();
    let state = &node.state;
    let stores = vec![
        (Accounts, state.accounts.clone()),
        (DynProps, state.dyn_props.clone()),
        (Witnesses, state.witnesses.clone()),
    ];
    let watched = Arc::new(BeforeSeek {
        rows: MemBackend::new(),
        once: Default::default(),
    });
    let rows = watched.clone();
    let archive = Arc::new(tron_index::ArchiveWriter::new(
        rows,
        Some(node.undo.clone()),
        stores.clone(),
    ));
    archive.check_or_init().unwrap();
    let hook = IndexHook::new(node.results.clone())
        .with_archive(archive.clone());
    hook.attach_filters(node.broker.filters().clone());
    let config = tron_executor::ExecConfig {
        capture_state_deltas: true,
        ..Default::default()
    };
    node.driver = driver(&node.state, &node.blocks, Arc::new(hook), &node.broker)
        .with_undo_store(node.undo.clone())
        .with_exec_config(config);
    node.rpc = node
        .rpc
        .with_archive(tron_rpc::ArchiveApiState::new(
            archive.reader(),
            stores.clone(),
        ))
        .with_final_state(node.undo.clone(), stores);
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let two = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    node.driver.accept_block(&one.0, None);
    node.driver.accept_block(&two.0, None);
    assert_eq!(balance(&node.rpc, &one.1, receiver()).unwrap().0, 0);
    assert_eq!(balance(&node.rpc, &two.1, receiver()).unwrap().0, 7);
    let w = archive.clone();
    *watched.once.lock().unwrap() = Some(Box::new(move || {
        w.prune_for_window(2, 0, 2, 1).unwrap();
    }));
    let result = balance(&node.rpc, &one.1, receiver());
    assert!(
        result.as_ref().map_or(true, |v| v.0 == 0),
        "asked for 1, got {result:?}, now {:?}",
        archive.coverage()
    );
}

/// What is told of the results of block 2 and of a transaction in it: by JSON-RPC, over
/// HTTP, of final blocks, over gRPC, and by the scan for shielded notes. The time of their
/// block, `None` where nothing is told; the scan finds nothing here, but it can fail.
fn times_told(rpc: &tron_rpc::RpcState, tx: &[u8]) -> Vec<(&'static str, Result<Option<i64>, String>)> {
    use tron_grpc::proto::wallet_server::Wallet as _;
    use tron_proto::protocol::{BytesMessage, NumberMessage, OvkDecryptTrc20Parameters};
    use tron_rpc::methods::*;
    let (by_id, by_num) = (json!([hash(tx)]), json!([2]));
    let time = |answer: Result<Value, RpcError>, at: &str| {
        answer.map(|value| value.pointer(at).and_then(Value::as_i64)).map_err(|e| e.message)
    };
    // It names no time, but tells of a block it has results of only.
    let receipt = eth_get_transaction_receipt(&by_id, rpc);
    let receipt = receipt.map(|value| (value["blockNumber"] == "0x2").then_some(TIME + 6001)).map_err(|e| e.message);
    let mut told = vec![
        ("eth receipt", receipt),
        ("by id", time(get_transaction_info_by_id(&by_id, rpc), "/blockTimeStamp")),
        ("by number", time(get_transaction_info_by_block_num(&by_num, rpc), "/0/blockTimeStamp")),
        ("final by id", time(get_transaction_info_by_id_solidity(&by_id, rpc), "/blockTimeStamp")),
        ("final by number", time(get_transaction_info_by_block_num_solidity(&by_num, rpc), "/0/blockTimeStamp")),
    ];
    let wallet = tron_grpc::WalletService::new(rpc.clone());
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let known = |time: i64| (time != 0).then_some(time);
        let asked = tonic::Request::new(BytesMessage { value: tx.to_vec() });
        let info = wallet.get_transaction_info_by_id(asked).await;
        told.push(("gRPC by id", info.map(|info| known(info.get_ref().block_time_stamp)).map_err(|e| e.to_string())));
        let infos = wallet.get_transaction_info_by_block_num(tonic::Request::new(NumberMessage { num: 2 })).await;
        let first = infos.map(|infos| infos.get_ref().transaction_info.first().and_then(|info| known(info.block_time_stamp)));
        told.push(("gRPC by number", first.map_err(|e| e.to_string())));
        let asked = OvkDecryptTrc20Parameters {
            start_block_index: 2,
            end_block_index: 3,
            ovk: vec![1; 32],
            shielded_trc20_contract_address: ALICE.to_vec(),
            ..Default::default()
        };
        let notes = wallet.scan_shielded_trc20_notes_by_ovk(tonic::Request::new(asked)).await;
        told.push(("gRPC scan", notes.map(|_| None).map_err(|e| e.to_string())));
    });
    told
}

/// The transaction of 7 is in block 2 of either branch, and the old store, which has
/// results by transaction, has those of A2. They are told of B2 in no way: not when the
/// results of the height are missing, and not when they cannot be read, which is an error
/// and no "unknown". Those of B2 itself are told of it from the old store once it is final.
#[test]
fn old_results_are_told_of_no_other_block_of_their_height() {
    let mut node = node();
    let one = block(1, genesis().1.as_bytes(), 0, &[], vec![]);
    let a2 = block(2, one.1.as_bytes(), 0, &[7], vec![]);
    let b2 = block(2, one.1.as_bytes(), 1, &[7, 9], vec![]);
    let b3 = block(3, b2.1.as_bytes(), 1, &[8], vec![]);
    for block in [&one, &a2] {
        assert!(matches!(node.driver.accept_block(&block.0, None), AcceptOutcome::Accepted(_)));
    }
    let results = TransactionRetStore::new(node.results.clone());
    let old = results.get(2).unwrap().unwrap().transactioninfo.remove(0);
    let history = mem();
    history.put(&old.id, &old.encode_to_vec()).unwrap();
    node.rpc = node.rpc.with_tx_history(history.clone());
    assert!(matches!(node.driver.accept_block(&b2.0, None), AcceptOutcome::SideFork(_)));
    assert!(matches!(node.driver.accept_block(&b3.0, None), AcceptOutcome::Accepted(_)));
    let new = results.get(2).unwrap().unwrap().transactioninfo;
    assert_eq!((new[0].id.clone(), new[0].block_time_stamp), (old.id.clone(), old.block_time_stamp + 1));

    let props = DynamicPropertiesStore::new(node.state.dyn_props.clone());
    let row = node.results.get(&2i64.to_be_bytes()).unwrap().unwrap();
    let of_b2 = |last_final: i64, told: bool| {
        for (way, time) in times_told(&node.rpc, &old.id) {
            let is_told = told && way != "gRPC scan" && (last_final == 2 || !way.starts_with("final"));
            assert_eq!(time, Ok(is_told.then_some(TIME + 6001)), "{way}, block {last_final} is final");
        }
    };
    for last_final in [1, 2] {
        props.save_latest_solidified_block_num(last_final);
        of_b2(last_final, true);
        node.looks.fail(|store, what, _| store == "results" && what == "get");
        for (way, time) in times_told(&node.rpc, &old.id) {
            assert!(time.is_err(), "{way}, block {last_final} is final: {time:?}");
        }
        node.looks.mend();
        node.results.delete(&2i64.to_be_bytes()).unwrap();
        of_b2(last_final, false);

        history.put(&new[0].id, &new[0].encode_to_vec()).unwrap();
        of_b2(last_final, false);
        history.put(&new[1].id, &new[1].encode_to_vec()).unwrap();
        of_b2(last_final, last_final == 2);
        history.put(&old.id, &old.encode_to_vec()).unwrap();
        of_b2(last_final, false);
        history.delete(&new[1].id).unwrap();
        node.results.put(&2i64.to_be_bytes(), &row).unwrap();
    }
}

const LAST_ID: &[u8] = b"latest_block_header_hash";
const LAST_NUMBER: &[u8] = b"latest_block_header_number";

/// Block 2 of A is final, and B, which leaves the chain before it, is refused: it stays in the
/// fork tree, with a block higher than the last one.
fn refused_branch(node: &mut Node) -> Branches {
    let way = branches(node, None);
    node.rpc.dyn_props.save_latest_solidified_block_num(2);
    let outcome = node.driver.accept_block(&way.b[2].0, None);
    assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{outcome:?}");
    assert_eq!(node.driver.khaos().head().unwrap().id, way.a[1].1);
    way
}

/// The chain has begun, and what says which block is its last is lost or cannot be read. That is
/// no new chain, which would take any block: none is taken, of whichever branch, and nothing is
/// changed. Once it is there again each is judged by what is so.
#[test]
fn a_chain_whose_last_block_is_not_known_is_not_taken_for_a_new_one() {
    let faults: [(&str, &[&[u8]], Option<(&str, &str)>); 6] = [
        ("no id", &[LAST_ID], None),
        ("no number", &[LAST_NUMBER], None),
        ("neither", &[LAST_ID, LAST_NUMBER], None),
        ("the id unread", &[], Some(("state", "get"))),
        ("the number unread", &[], Some(("state", "get"))),
        ("neither and the index unread", &[LAST_ID, LAST_NUMBER], Some(("index", "scan"))),
    ];
    for (about, lost, unread) in faults {
        let mut node = node();
        let way = branches(&mut node, None);
        node.rpc.dyn_props.save_latest_solidified_block_num(2);
        let next = block(4, way.a[1].1.as_bytes(), 0, &[41], vec![]);
        let kept: Vec<_> = lost.iter().map(|key| node.state.dyn_props.get(key).unwrap().unwrap()).collect();
        for key in lost {
            node.state.dyn_props.delete(key).unwrap();
        }
        if let Some((store, what)) = unread {
            let key = if about.contains("the id") { LAST_ID } else { LAST_NUMBER };
            node.looks.fail(move |at, does, of| at == store && does == what && (what == "scan" || of == key));
        }
        for block in [&way.b[2], &next] {
            let outcome = node.driver.accept_block(&block.0, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{about}: {outcome:?}");
            assert!(!node.driver.khaos().contains(&block.1), "{about}");
            assert_eq!(node.driver.khaos().head().unwrap().id, way.a[1].1, "{about}");
        }
        node.looks.mend();
        for (key, value) in lost.iter().zip(&kept) {
            node.state.dyn_props.put(key, value).unwrap();
        }
        assert_whole(&node, &way.a[1].1, about);
        let outcome = node.driver.accept_block(&way.b[2].0, None);
        assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{about}: {outcome:?}");
        assert!(matches!(node.driver.accept_block(&next.0, None), AcceptOutcome::Accepted(_)), "{about}");
        assert_whole(&node, &next.1, about);
    }
}

/// A chain that has only its genesis block takes the first one, and a node that began with a
/// snapshot, whose index has no block below the last, the next one.
#[test]
fn a_chain_goes_on_from_its_genesis_block_and_from_a_snapshot() {
    let mut node = node();
    let genesis = genesis();
    BlockStore::new(node.blocks.clone()).put(&genesis.1, &genesis.0).unwrap();
    BlockIndexStore::new(node.index.clone()).put(&genesis.1).unwrap();
    node.rpc.dyn_props.save_latest_block_header_number(0);
    node.rpc.dyn_props.save_latest_block_header_hash(genesis.1.as_bytes());
    let one = block(1, genesis.1.as_bytes(), 0, &[7], vec![]);
    let two = block(2, one.1.as_bytes(), 0, &[8], vec![]);
    assert!(matches!(node.driver.accept_block(&one.0, None), AcceptOutcome::Accepted(_)));

    node.index.delete(&0i64.to_be_bytes()).unwrap();
    node.blocks.delete(genesis.1.as_bytes()).unwrap();
    node.driver = again(&node);
    assert!(matches!(node.driver.accept_block(&two.0, None), AcceptOutcome::Accepted(_)));
    assert_whole(&node, &two.1, "after a snapshot");
}

/// Whatever a block is refused for before the chain was changed for it, the last block stays the
/// head of the fork tree, also when a higher block that was refused earlier is there; so the same
/// block is taken once it can be.
#[test]
fn a_refused_block_leaves_the_last_one_the_head_of_the_fork_tree() {
    let cases = [
        ("no undo", "missing undo record"),
        ("undo unread", "undo record decode failed"),
        ("final height unread", "the final height"),
        ("no final height", "the final height is lost"),
        ("no common block", "no common ancestor"),
        ("not stored", "block_store.put"),
        ("no name", "the name of block 4"),
        ("no results", "a full disk"),
    ];
    for (case, said) in cases {
        let mut node = node();
        let way = refused_branch(&mut node);
        let (a2, a3) = (way.a[0].1, way.a[1].1);
        let c3 = block(3, a2.as_bytes(), 2, &[51], vec![]);
        let c4 = block(4, c3.1.as_bytes(), 2, &[52], vec![]);
        let next = block(4, a3.as_bytes(), 0, &[41], vec![]);
        assert!(matches!(node.driver.accept_block(&c3.0, None), AcceptOutcome::SideFork(_)));

        // C4 makes the node change to C, `next` goes on from the last block.
        let refused = if matches!(case, "no name" | "no results") { &next } else { &c4 };
        let key = refused.1;
        let undo = node.undo.backend().get(&3i64.to_be_bytes()).unwrap();
        match case {
            "no undo" => node.undo.backend().delete(&3i64.to_be_bytes()).unwrap(),
            "undo unread" => node.looks.fail(|store, what, _| (store, what) == ("undo", "get")),
            "final height unread" => node.looks.fail(|store, what, key| {
                (store, what) == ("state", "get") && key == tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM
            }),
            "no final height" => {
                node.state.dyn_props.delete(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM).unwrap()
            }
            "no common block" => {
                let khaos = node.driver.khaos();
                let last = khaos.get(&a3).unwrap();
                khaos.remove(&a2);
                khaos.set_head(last);
            }
            "not stored" => node.looks.fail(move |store, what, of| (store, what) == ("blocks", "put") && of == key.as_bytes()),
            "no name" => node.looks.fail(|store, what, _| (store, what) == ("index", "put")),
            "no results" => node.looks.fail(|store, what, _| (store, what) == ("results", "put")),
            _ => unreachable!(),
        }
        let outcome = node.driver.accept_block(&refused.0, None);
        assert!(format!("{outcome:?}").contains(said), "{case}: {outcome:?}");
        assert_eq!(node.driver.khaos().head().unwrap().id, a3, "{case}: {outcome:?}");
        assert!(!node.driver.khaos().contains(&refused.1), "{case}");
        node.looks.mend();
        assert_whole(&node, &a3, case);

        match case {
            "no undo" => node.undo.backend().put(&3i64.to_be_bytes(), &undo.unwrap()).unwrap(),
            "no final height" => node.rpc.dyn_props.save_latest_solidified_block_num(2),
            _ => {}
        }
        // Without the block both come from there is no way to C any more.
        let taken = if case == "no common block" { &next } else { refused };
        let outcome = node.driver.accept_block(&taken.0, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{case}: {outcome:?}");
        assert_whole(&node, &taken.1, case);
    }
}

/// The state and the index of blocks do not agree on which block is the last one: whatever a
/// block goes on from, it would stand on a parent the index does not name. None is taken, though
/// the fork tree is filled, and once both agree again each is judged by what is so.
#[test]
fn a_last_block_the_index_does_not_name_is_gone_on_from_by_none() {
    let cases = ["the id of another", "the name of another", "no name", "the name unread"];
    for case in cases {
        let mut node = node();
        let way = branches(&mut node, None);
        node.rpc.dyn_props.save_latest_solidified_block_num(2);
        let (last, other) = (way.a[1].1, way.b[1].1);
        let next = block(4, last.as_bytes(), 0, &[41], vec![]);
        let height = 3i64.to_be_bytes();
        match case {
            "the id of another" => node.state.dyn_props.put(LAST_ID, other.as_bytes()).unwrap(),
            "the name of another" => node.index.put(&height, other.as_bytes()).unwrap(),
            "no name" => node.index.delete(&height).unwrap(),
            _ => node.looks.fail(move |store, what, key| (store, what) == ("index", "get") && key == height),
        }
        for block in [&way.b[2], &next] {
            let outcome = node.driver.accept_block(&block.0, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{case}: {outcome:?}");
            assert!(!node.driver.khaos().contains(&block.1), "{case}");
            assert_eq!(node.driver.khaos().head().unwrap().id, last, "{case}");
        }
        node.looks.mend();
        node.state.dyn_props.put(LAST_ID, last.as_bytes()).unwrap();
        node.index.put(&height, last.as_bytes()).unwrap();
        assert_whole(&node, &last, case);
        let outcome = node.driver.accept_block(&way.b[2].0, None);
        assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{case}: {outcome:?}");
        assert!(matches!(node.driver.accept_block(&next.0, None), AcceptOutcome::Accepted(_)), "{case}");
        assert_whole(&node, &next.1, case);
    }
}

/// What no chain writes as its final height judges no branch, neither for it nor against it.
#[test]
fn a_final_height_that_cannot_be_judges_no_branch() {
    let zero = [0u8; 8];
    let heights: [Vec<u8>; 7] = [
        vec![],
        vec![0],
        vec![2],
        [&[9][..], &zero].concat(),
        (-1i64).to_be_bytes().to_vec(),
        4i64.to_be_bytes().to_vec(),
        i64::MAX.to_be_bytes().to_vec(),
    ];
    for height in heights {
        let about = format!("{height:?}");
        let mut node = node();
        let way = branches(&mut node, None);
        node.state.dyn_props.put(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, &height).unwrap();
        for _ in 0..2 {
            let outcome = node.driver.accept_block(&way.b[2].0, None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{about}: {outcome:?}");
            assert!(!node.driver.khaos().contains(&way.b[2].1), "{about}");
            assert_eq!(node.driver.khaos().head().unwrap().id, way.a[1].1, "{about}");
        }
        assert_whole(&node, &way.a[1].1, &about);
        node.rpc.dyn_props.save_latest_solidified_block_num(2);
        let outcome = node.driver.accept_block(&way.b[2].0, None);
        assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{about}: {outcome:?}");
        assert_whole(&node, &way.a[1].1, &about);
    }
}
