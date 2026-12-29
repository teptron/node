//! A read of a store that fails while a block is executed. Whatever would have come of it, the
//! block is answered with an error of the stores, without a panic, and nothing of it is written:
//! no row, no record to take it back, no checkpoint. The same block is taken when the store can be
//! read again. Each read fails in its turn, one in each run, on every way a block is executed, and in
//! the trial of a producer too.
//!
//! The process-wide backend of the balances by token (`set_account_asset_backend`) is never set
//! here: who reads them past the state of the block finds none, and the transfers fail.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message;
use prost_types::Any;
use tron_chainbase::{
    AccountAssetStore, AccountStore, AssetIssueV2Store, BlockIndexStore, BlockUndoStore, CheckPointV2, CodeStore,
    DynamicPropertiesStore, KvBackend, KvError, MemBackend, StorageRowStore, WriteOp,
};
use tron_crypto::address::Address;
use tron_executor::{
    execute_block_with_config, execute_block_with_undo_checkpoint_and_config, select_transactions, ApplyPipeline, BlockDraft, BlockExecError,
    ExecConfig, Gate, SelectError, SelectionLimits, StateBackends,
};
use tron_proto::block_header::Raw as BlockHeaderRaw;
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::{Contract as TxContract, Raw as TxRaw};
use tron_proto::{Account, AccountType, Block, BlockHeader, Transaction, TransferAssetContract, TriggerSmartContract};
use tron_types::{block_id_from_block, calc_tx_trie_root, BlockId};

const NOW: i64 = 1_700_000_000_000;
const TOKEN: &str = "1005074";

/// Which read fails, and what was read.
#[derive(Default)]
struct Reads {
    /// The number of the read that fails, counted down; 0 is none.
    left: AtomicUsize,
    /// The row whose read fails.
    row: Mutex<Option<Row>>,
    failed: AtomicUsize,
    noted: Mutex<Option<Vec<Row>>>,
}

type Row = (&'static str, Vec<u8>);

impl Reads {
    fn ask(&self, store: &'static str, key: &[u8]) -> Result<(), KvError> {
        if let Some(noted) = &mut *self.noted.lock().unwrap() {
            noted.push((store, key.to_vec()));
        }
        let by_number = self.left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1)) == Ok(1);
        let mut row = self.row.lock().unwrap();
        let by_row = row.as_ref().is_some_and(|(of, wanted)| *of == store && wanted == key);
        if !by_number && !by_row {
            return Ok(());
        }
        // Once: the next read of the same row is good again.
        *row = None;
        self.failed.fetch_add(1, Ordering::SeqCst);
        Err(KvError::Backend(format!("a bad sector in {store}")))
    }

    fn fail(&self, number: usize, row: Option<Row>) {
        self.left.store(number, Ordering::SeqCst);
        *self.row.lock().unwrap() = row;
        self.failed.store(0, Ordering::SeqCst);
    }

    /// Whether one has failed. From here on none does.
    fn has_failed(&self) -> bool {
        self.left.store(0, Ordering::SeqCst);
        *self.row.lock().unwrap() = None;
        self.failed.load(Ordering::SeqCst) > 0
    }
}

struct Store {
    name: &'static str,
    rows: MemBackend,
    reads: Arc<Reads>,
}

impl KvBackend for Store {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.reads.ask(self.name, key)?;
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.rows.delete(key)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.rows.write_batch(ops)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.reads.ask(self.name, b"")?;
        self.rows.scan_all()
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.reads.ask(self.name, start)?;
        self.rows.scan_from(start, limit)
    }
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.reads.ask(self.name, prefix)?;
        self.rows.scan_prefix(prefix)
    }
}

/// How a block is executed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    Alone,
    /// As a tool does it that never takes a block back.
    WithoutUndo,
    Parallel,
    Pipeline,
}

/// All a node has, after block 1.
struct Node {
    way: Way,
    state: StateBackends,
    stores: Vec<Arc<Store>>,
    reads: Arc<Reads>,
    undo_rows: Arc<dyn KvBackend>,
    undo: BlockUndoStore,
    checkpoint: CheckPointV2,
    checkpoints: PathBuf,
    pipeline: ApplyPipeline,
    block: Block,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.checkpoints);
    }
}

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn address(byte: u8) -> [u8; 21] {
    let mut address = [byte; 21];
    address[0] = 0x41;
    address
}

const CALLER_KEY: [u8; 32] = [7; 32];
fn caller() -> [u8; 21] {
    let public = tron_crypto::signature::public_key_from_private(&CALLER_KEY).unwrap();
    *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes()
}
const WITNESS: u8 = 0x77;
/// Gets tokens by a transfer.
const RECEIVER: u8 = 0xb0;
/// Asks for the id of the chain and that of block 1.
const ASKER: u8 = 0xc1;
/// Ends itself and leaves its tokens to the heir.
const LEAVER: u8 = 0xd5;
const HEIR: u8 = 0xac;

/// A transaction of the caller.
fn signed(kind: ContractType, contract: Vec<u8>, nonce: i64) -> Transaction {
    let mut tx = Transaction {
        raw_data: Some(TxRaw {
            expiration: NOW + 60_000,
            timestamp: NOW + nonce,
            contract: vec![TxContract {
                r#type: kind as i32,
                parameter: Some(Any {
                    type_url: format!("type.googleapis.com/protocol.{}", kind.as_str_name()),
                    value: contract,
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    };
    tron_types::sign_transaction(&mut tx, &CALLER_KEY).unwrap();
    tx
}

fn call(contract: u8, nonce: i64) -> Transaction {
    let trigger = TriggerSmartContract {
        owner_address: caller().to_vec(),
        contract_address: address(contract).to_vec(),
        ..Default::default()
    };
    signed(ContractType::TriggerSmartContract, trigger.encode_to_vec(), nonce)
}

fn block(number: i64, parent: BlockId, transactions: Vec<Transaction>) -> Block {
    Block {
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                number,
                parent_hash: parent.as_bytes().to_vec(),
                timestamp: NOW + number * 3000,
                tx_trie_root: calc_tx_trie_root(&transactions).map(|root| root.to_vec()).unwrap_or_default(),
                witness_address: address(WITNESS).to_vec(),
                version: 28,
                ..Default::default()
            }),
            ..Default::default()
        }),
        transactions,
    }
}

impl Node {
    fn new(way: Way) -> Self {
        let reads = Arc::new(Reads::default());
        let mut stores: Vec<Arc<Store>> = Vec::new();
        let mut store = |name: &'static str| -> Arc<dyn KvBackend> {
            let store = Arc::new(Store { name, rows: MemBackend::new(), reads: reads.clone() });
            stores.push(store.clone());
            store
        };
        let state = StateBackends {
            accounts: store("account"),
            witnesses: store("witness"),
            votes: store("votes"),
            delegation: store("delegation"),
            delegated_resources: store("DelegatedResource"),
            delegated_resource_account_index: Some(store("DelegatedResourceAccountIndex")),
            dyn_props: store("properties"),
            proposals: store("proposal"),
            name_index: store("account-index"),
            id_index: store("accountid-index"),
            asset_v1: store("asset-issue"),
            asset_v2: store("asset-issue-v2"),
            contracts: store("contract"),
            abi: store("abi"),
            exchange_v1: store("exchange"),
            exchange_v2: store("exchange-v2"),
            market_orders: store("market_order"),
            market_account: store("market_account"),
            nullifiers: store("nullifier"),
            merkle_trees: None,
            code: Some(store("code")),
            storage_row: Some(store("storage-row")),
            contract_state: Some(store("contract-state")),
            chain: None,
            block_index: Some(store("block-index")),
            witness_schedule: Some(store("witness_schedule")),
            reward_vi: Some(store("reward-vi")),
            account_asset: Some(store("account-asset")),
        };
        begin(&state);
        static NODES: AtomicUsize = AtomicUsize::new(0);
        let name = format!("tron-failed-reads-{}-{}", std::process::id(), NODES.fetch_add(1, Ordering::SeqCst));
        let checkpoints = std::env::temp_dir().join(name);
        let checkpoint = CheckPointV2::new(&checkpoints);
        let undo_rows = mem();
        let undo = BlockUndoStore::new(undo_rows.clone());
        let first = block(1, genesis(), Vec::new());
        let first_id = block_id_from_block(&first).unwrap();
        let transfer = TransferAssetContract {
            asset_name: TOKEN.as_bytes().to_vec(),
            owner_address: caller().to_vec(),
            to_address: address(RECEIVER).to_vec(),
            amount: 5,
        };
        let transactions = vec![
            signed(ContractType::TransferAssetContract, transfer.encode_to_vec(), 1),
            call(ASKER, 2),
            call(LEAVER, 3),
        ];
        let mut node = Self {
            way,
            pipeline: ApplyPipeline::new(&state, undo.clone(), checkpoint.clone()),
            state,
            stores,
            reads,
            undo_rows,
            undo,
            checkpoint,
            checkpoints,
            block: first,
        };
        node.applies().unwrap();
        BlockIndexStore::new(node.state.block_index.clone().unwrap()).put(&first_id).unwrap();
        node.block = block(2, first_id, transactions);
        node
    }

    /// Execute the block and commit it.
    fn applies(&mut self) -> Result<(), BlockExecError> {
        let config = ExecConfig { parallel_exec: self.way == Way::Parallel, ..ExecConfig::unsigned() };
        let report = match self.way {
            Way::Pipeline => self
                .pipeline
                .apply(&self.block, None, &config, None)
                .and_then(|report| self.pipeline.flush().map(|()| report)),
            Way::WithoutUndo => execute_block_with_config(&self.state, &self.block, None, &config),
            _ => execute_block_with_undo_checkpoint_and_config(
                &self.state,
                &self.block,
                None,
                &self.undo,
                &self.checkpoint,
                &config,
                None,
            ),
        }?;
        // All go through, but for the call that ran out of time by the word of the block.
        assert_eq!(report.tx_results.len(), self.block.transactions.len());
        for (result, tx) in report.tx_results.iter().zip(&self.block.transactions) {
            let out_of_time = tron_proto::transaction::result::ContractResult::OutOfTime as i32;
            match tx.ret.first() {
                Some(ret) => assert_eq!((ret.contract_ret, result.receipt.result), (out_of_time, out_of_time), "{result:?}"),
                None => assert!(result.outcome.is_success(), "{result:?}"),
            }
        }
        Ok(())
    }

    fn checkpoints_left(&self) -> usize {
        std::fs::read_dir(self.checkpoint.root_path()).map_or(0, |files| files.count())
    }

    /// All rows of all stores and the records to take blocks back.
    fn rows(&self) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut all: Vec<_> = self.stores.iter().map(|store| store.rows.scan_all().unwrap()).collect();
        // Which blocks there are records of: the order of the rows in a record is no matter.
        all.push(self.undo_rows.scan_all().unwrap().into_iter().map(|(height, _)| (height, Vec::new())).collect());
        all.iter_mut().for_each(|rows| rows.sort());
        all
    }

    /// The block is applied while a read fails. `false` if none has failed, and then it is applied.
    /// Otherwise it was answered as it must be, and `before` is all there is still.
    fn fails(&mut self, case: &str, before: &[Vec<(Vec<u8>, Vec<u8>)>]) -> bool {
        let checkpoints = self.checkpoints_left();
        let answer = catch_unwind(AssertUnwindSafe(|| self.applies()));
        let failed = self.reads.has_failed();
        let answer = answer.unwrap_or_else(|_| panic!("{case}: a panic"));
        if !failed {
            answer.unwrap_or_else(|e| panic!("{case}: no read has failed, but {e}"));
            return false;
        }
        match answer {
            Err(BlockExecError::Kv(_) | BlockExecError::Checkpoint(_)) => {}
            Err(BlockExecError::Store(e)) if e.is_store_failure() => {}
            other => panic!("{case}: {other:?}"),
        }
        assert!(self.rows() == before, "{case}: something of the block was written");
        assert_eq!(self.checkpoints_left(), checkpoints, "{case}: a checkpoint was written");
        true
    }

    fn tokens(&self, of: [u8; 21]) -> Option<i64> {
        let rows = AccountAssetStore::new(self.state.account_asset.clone().unwrap());
        rows.get(&Address::from_raw(of), TOKEN.as_bytes()).unwrap()
    }

    /// What the asker has stored in its slot `slot`.
    fn stored(&self, slot: u8) -> Option<Vec<u8>> {
        let mut key = [0; 32];
        key[31] = slot;
        let rows = StorageRowStore::new(self.state.storage_row.clone().unwrap());
        rows.get(&StorageRowStore::compose_key(&Address::from_raw(address(ASKER)), &key)).unwrap()
    }
}

/// The state before block 1.
fn begin(state: &StateBackends) {
    let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
    for on in [
        "ALLOW_CREATION_OF_CONTRACTS",
        "ALLOW_TVM_TRANSFER_TRC10",
        "ALLOW_TVM_CONSTANTINOPLE",
        "ALLOW_TVM_SOLIDITY_059",
        "ALLOW_TVM_ISTANBUL",
        "ALLOW_TVM_LONDON",
        "ALLOW_TVM_SHANGHAI",
        "ALLOW_TVM_CANCUN",
        "ALLOW_ENERGY_ADJUSTMENT",
        "ALLOW_TVM_SELFDESTRUCT_RESTRICTION",
        "ALLOW_ASSET_OPTIMIZATION",
        "ALLOW_STRICT_ECDSA_VALIDATION",
    ] {
        settings.put_long(on.as_bytes(), 1);
    }
    settings.save_allow_same_token_name(1);
    settings.save_state_flag(0);
    settings.save_next_maintenance_time(i64::MAX);
    settings.save_latest_block_header_number(0);
    settings.save_latest_block_header_hash(genesis().as_bytes());
    settings.save_latest_block_header_timestamp(NOW);
    BlockIndexStore::new(state.block_index.clone().unwrap()).put(&genesis()).unwrap();
    let issue = tron_proto::AssetIssueContract {
        id: TOKEN.into(),
        owner_address: address(0x99).to_vec(),
        name: b"TKN".to_vec(),
        ..Default::default()
    };
    AssetIssueV2Store::new(state.asset_v2.clone()).put(TOKEN.parse().unwrap(), &issue).unwrap();

    // CHAINID, PUSH1 0, SSTORE; PUSH1 1, BLOCKHASH, PUSH1 1, SSTORE; PUSH1 0, SLOAD, PUSH1 2, SSTORE; STOP
    let asker = [0x46, 0x60, 0, 0x55, 0x60, 1, 0x40, 0x60, 1, 0x55, 0x60, 0, 0x54, 0x60, 2, 0x55, 0];
    // PUSH20 heir, SELFDESTRUCT
    let leaver = [&[0x73][..], &address(HEIR)[1..], &[0xff]].concat();
    let (none, asker, leaver): (&[u8], &[u8], &[u8]) = (&[], &asker, &leaver);
    let accounts = AccountStore::new(state.accounts.clone());
    let assets = AccountAssetStore::new(state.account_asset.clone().unwrap());
    for (address, code, tokens) in [
        (caller(), none, 100),
        (address(RECEIVER), none, 0),
        (address(ASKER), asker, 0),
        (address(LEAVER), leaver, 5),
        (address(HEIR), none, 7),
    ] {
        let hash = tron_crypto::hash::keccak256(code);
        let kind = if code.is_empty() { AccountType::Normal } else { AccountType::Contract };
        let mut account = Account {
            address: address.to_vec(),
            balance: 100_000_000_000,
            r#type: kind as i32,
            asset_optimized: true,
            ..Default::default()
        };
        if !code.is_empty() {
            account.balance = 0;
            account.code = code.to_vec();
            account.code_hash = hash.to_vec();
            CodeStore::new(state.code.clone().unwrap()).put(&hash, code).unwrap();
        }
        accounts.put(&Address::from_raw(address), &account).unwrap();
        if tokens > 0 {
            assets.put(&Address::from_raw(address), TOKEN.as_bytes(), tokens).unwrap();
        }
    }
}

/// A first block of height 0 with an id that is not zero.
fn genesis() -> BlockId {
    let mut id = [0x5a; 32];
    id[..8].fill(0);
    BlockId::from_raw(id)
}

/// The rows of a clean run, which is what the block was made for.
fn clean(way: Way) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    let mut node = Node::new(way);
    node.applies().unwrap();
    assert_eq!(node.tokens(caller()), Some(95));
    assert_eq!(node.tokens(address(RECEIVER)), Some(5));
    assert_eq!(node.tokens(address(HEIR)), Some(12), "what the contract had comes to what the heir had");
    let first = node.block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap().parent_hash.clone();
    assert_eq!(node.stored(1), Some(first), "the id of block 1");
    assert!(node.stored(0).is_some_and(|id| id != [0; 32]), "the id of the chain");
    assert_eq!(node.stored(2), node.stored(0));
    node.rows()
}

#[test]
fn a_read_that_fails_leaves_nothing_of_the_block() {
    for way in [Way::Alone, Way::WithoutUndo, Way::Pipeline] {
        let after = clean(way);
        let mut node = Node::new(way);
        let before = node.rows();
        let mut number = 1;
        while {
            node.reads.fail(number, None);
            node.fails(&format!("{way:?}, read {number}"), &before)
        } {
            number += 1;
        }
        assert!(number > 30, "{way:?}: only {number} reads");
        assert!(node.rows() == after, "{way:?}: after all the failures the block does something else");
    }
}

/// The transactions run on several threads, so which read is which cannot be said by its number.
/// Each row the block reads fails at its first read.
#[test]
fn a_read_that_fails_beside_other_transactions_leaves_nothing_of_the_block() {
    let after = clean(Way::Alone);
    assert!(clean(Way::Parallel) == after);
    let mut node = Node::new(Way::Alone);
    *node.reads.noted.lock().unwrap() = Some(Vec::new());
    node.applies().unwrap();
    let mut rows = node.reads.noted.lock().unwrap().take().unwrap();
    rows.sort();
    rows.dedup();

    let mut node = Node::new(Way::Parallel);
    let before = node.rows();
    let mut failed = std::collections::BTreeSet::new();
    for row in &rows {
        node.reads.fail(0, Some(row.clone()));
        if node.fails(&format!("{row:?}"), &before) {
            failed.insert(row.0);
        } else {
            assert!(node.rows() == after, "{row:?} is not read, and the block does something else");
            node = Node::new(Way::Parallel);
        }
    }
    for store in ["account", "account-asset", "properties", "block-index", "code", "storage-row"] {
        assert!(failed.contains(store), "no read of {store} has failed");
    }
}

/// A producer whose store fails makes no block and lets no transaction go for it.
#[test]
fn a_read_that_fails_in_the_trial_of_a_producer_decides_nothing() {
    let node = Node::new(Way::Alone);
    let before = node.rows();
    let raw = node.block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap();
    let draft = BlockDraft {
        parent: BlockId::from_raw(raw.parent_hash[..].try_into().unwrap()),
        number: raw.number,
        timestamp_ms: raw.timestamp,
        witness_address: raw.witness_address.clone(),
        version: raw.version,
    };
    let limits =
        SelectionLimits { max_transactions: 10, max_pq_transactions: 10, empty_block_size: 200, deadline: None };
    for number in 1.. {
        node.reads.fail(number, None);
        let config = ExecConfig::unsigned();
        let selected = catch_unwind(AssertUnwindSafe(|| {
            select_transactions(&node.state, &draft, &node.block.transactions, limits, &config, &|_| Gate::Pass)
        }));
        let failed = node.reads.has_failed();
        let selected = selected.unwrap_or_else(|_| panic!("read {number}: a panic"));
        assert!(node.rows() == before, "read {number}: the trial has written");
        if !failed {
            assert_eq!(selected.unwrap().kept, [0, 1, 2]);
            assert!(number > 30, "only {number} reads");
            return;
        }
        assert!(matches!(selected, Err(SelectError::Store(_))), "read {number}: {:?}", selected.map(|s| s.dropped));
    }
}

/// A block has no name in the index, or one that is no id: the call that asks for it is not answered
/// with 0, and the block is taken when the name is there again.
#[test]
fn a_lost_name_of_a_block_is_a_failure_of_the_store() {
    let after = clean(Way::Alone);
    for height in [0i64, 1] {
        for left in [None, Some(&b"abc"[..])] {
            for way in [Way::Alone, Way::Parallel, Way::Pipeline] {
                let case = format!("block {height}, {left:?}, {way:?}");
                let mut node = Node::new(way);
                let index = node.state.block_index.clone().unwrap();
                let name = index.get(&height.to_be_bytes()).unwrap().unwrap();
                match left {
                    None => index.delete(&height.to_be_bytes()).unwrap(),
                    Some(left) => index.put(&height.to_be_bytes(), left).unwrap(),
                }
                let before = node.rows();
                match node.applies() {
                    Err(BlockExecError::Kv(_)) => {}
                    other => panic!("{case}: {other:?}"),
                }
                assert!(node.rows() == before, "{case}: something of the block was written");
                index.put(&height.to_be_bytes(), &name).unwrap();
                node.applies().unwrap();
                assert!(node.rows() == after, "{case}");
            }
        }
    }
}

/// The block says that the call of the asker ran out of time, and its contract has a
/// factor. A read for that which fails is a fault of the store like any other, a row that
/// is broken too: no panic, nothing written, the peer not blamed. The block is taken when
/// the store is whole again.
#[test]
fn a_read_that_fails_for_a_call_out_of_time_leaves_nothing_of_the_block() {
    use tron_proto::transaction::result::ContractResult;
    for way in [Way::Alone, Way::WithoutUndo, Way::Pipeline, Way::Parallel] {
        let new = || {
            let mut node = Node::new(way);
            DynamicPropertiesStore::new(node.state.dyn_props.clone()).put_long(b"ALLOW_DYNAMIC_ENERGY", 1);
            let factors = tron_chainbase::ContractStateStore::new(node.state.contract_state.clone().unwrap());
            let factor = tron_proto::ContractState { energy_factor: 5_000, ..Default::default() };
            factors.put(&Address::from_raw(address(ASKER)), &factor).unwrap();
            let ret = tron_proto::transaction::Result { contract_ret: ContractResult::OutOfTime as i32, ..Default::default() };
            node.block.transactions[1].ret = vec![ret];
            let root = calc_tx_trie_root(&node.block.transactions).unwrap().to_vec();
            node.block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = root;
            node
        };
        let mut node = new();
        node.applies().unwrap();
        assert_eq!(node.stored(1), None, "the call is not run");
        let after = node.rows();

        let mut node = new();
        let before = node.rows();
        let factors = node.state.contract_state.clone().unwrap();
        let row = factors.get(&address(ASKER)).unwrap().unwrap();
        factors.put(&address(ASKER), &[0xff]).unwrap();
        let broken = node.rows();
        let answer = catch_unwind(AssertUnwindSafe(|| node.applies()));
        let answer = answer.unwrap_or_else(|_| panic!("{way:?}: a panic"));
        assert!(matches!(answer, Err(BlockExecError::Kv(_))), "{way:?}: {answer:?}");
        assert!(node.rows() == broken, "{way:?}: something of the block was written");
        factors.put(&address(ASKER), &row).unwrap();

        // Which read has which number cannot be said with several threads: the row fails there.
        let one_by_one = way != Way::Parallel;
        let mut number = 1;
        while {
            let row = (!one_by_one && number == 1).then(|| ("contract-state", address(ASKER).to_vec()));
            node.reads.fail(if one_by_one { number } else { 0 }, row);
            node.fails(&format!("{way:?}, read {number}"), &before)
        } {
            number += 1;
        }
        assert!(number > if one_by_one { 30 } else { 1 }, "{way:?}: only {number} reads");
        assert!(node.rows() == after, "{way:?}: after all the failures the block does something else");
    }
}
