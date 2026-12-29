//! A node far behind keeps the checkpoint manifests of the last blocks, and its next start
//! writes the rows of every manifest there is. So a change of branch in that time may leave
//! no manifest of a block that was taken back. And whatever fails in a change of branch or in
//! an ordinary block, the state is of one chain after it, at once or after the next start, and
//! nobody sees another.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use prost::Message as _;
use tron_chainbase::{
    AccountStore, BlockIndexStore, BlockUndoStore, CheckPointV2, CheckpointEntry, DynamicPropertiesStore, KvBackend, KvError,
    MemBackend, WriteOp,
};
use tron_crypto::address::Address;
use tron_executor::{repair_head_ahead_of_blocks, replay_pending_checkpoints, rollback_block, StateBackends};
use tron_node::sync::{AcceptOutcome, SyncConfig, SyncDriver, SyncLeadership};
use tron_proto::transaction::{contract::ContractType, Contract};
use tron_proto::{Account, Block, BlockHeader, Transaction, TransferContract};
use tron_types::{block_id_from_block, sign_block, BlockId};

const ALICE: [u8; 21] = hex_literal::hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] = hex_literal::hex!("1234567890123456789012345678901234567890123456789012345678901234");
const BOB: [u8; 21] = hex_literal::hex!("41bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
/// Long ago, so the node is catching up.
const TIME: i64 = 1_700_000_000_000;
const PAID: i64 = 7_000_000;

/// All the stores of a node lie on it. It refuses one write, or that and every later one.
struct Disk {
    /// Writes until then; below zero there is no such write.
    left: AtomicI64,
    stays: AtomicBool,
    refused: AtomicBool,
}

impl Default for Disk {
    fn default() -> Self {
        Self { left: AtomicI64::new(-1), stays: AtomicBool::new(false), refused: AtomicBool::new(false) }
    }
}

impl Disk {
    fn refuse(&self, after: i64, stays: bool) {
        self.stays.store(stays, SeqCst);
        self.refused.store(false, SeqCst);
        self.left.store(after, SeqCst);
    }
    /// Whole again. Whether it had refused anything.
    fn mend(&self) -> bool {
        self.left.store(-1, SeqCst);
        self.refused.load(SeqCst)
    }
    fn write(&self) -> Result<(), KvError> {
        let left = self.left.load(SeqCst);
        if left != 0 {
            self.left.store((left - 1).max(-1), SeqCst);
            return Ok(());
        }
        self.refused.store(true, SeqCst);
        if !self.stays.load(SeqCst) {
            self.left.store(-1, SeqCst);
        }
        Err(KvError::Backend("a refused write".into()))
    }
}

/// A store on such a disk. Besides, it cannot be synced, or a payment to Bob not be committed,
/// or the next commit is refused, once, or a read. With `gone` the checkpoints vanish after
/// the payment.
#[derive(Default)]
struct Failing {
    rows: MemBackend,
    disk: Arc<Disk>,
    once: AtomicBool,
    /// Reads until one that is refused, counted down to 0; at 0 there is none.
    unread: AtomicUsize,
    gone: std::sync::Mutex<Option<std::path::PathBuf>>,
    sync: AtomicBool,
    payment: AtomicBool,
}

fn unless(full: bool) -> Result<(), KvError> {
    if full { Err(KvError::Backend("a full disk".into())) } else { Ok(()) }
}

impl KvBackend for Failing {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        let left = self.unread.load(SeqCst);
        self.unread.store(left.saturating_sub(1), SeqCst);
        unless(left == 1)?;
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.disk.write()?;
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.disk.write()?;
        self.rows.delete(key)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.disk.write()?;
        unless(self.payment.load(SeqCst) && ops.iter().any(|op| matches!(op, WriteOp::Put(key, _) if *key == BOB)))?;
        self.rows.write_batch(ops)
    }
    fn write_batch_sync(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.disk.write()?;
        unless(self.once.swap(false, SeqCst))?;
        let pays = ops.iter().any(|op| matches!(op, WriteOp::Put(key, _) if *key == BOB));
        unless(pays && self.payment.load(SeqCst))?;
        self.rows.write_batch(ops)?;
        if let Some(root) = self.gone.lock().unwrap().take_if(|_| pays) {
            std::fs::remove_dir_all(root).unwrap();
        }
        Ok(())
    }
    fn sync_wal(&self) -> Result<(), KvError> {
        self.disk.write()?;
        unless(self.sync.load(SeqCst))
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_all()
    }
}

struct Node {
    driver: SyncDriver,
    state: StateBackends,
    accounts: Arc<Failing>,
    undo: Arc<Failing>,
    blocks: Arc<dyn KvBackend>,
    disk: Arc<Disk>,
    checkpoint: CheckPointV2,
    leadership: Arc<SyncLeadership>,
    _dir: tempfile::TempDir,
}

impl Node {
    fn new() -> Self {
        let disk = Arc::new(Disk::default());
        let on_disk = || Arc::new(Failing { disk: disk.clone(), ..Default::default() });
        let mem = || -> Arc<dyn KvBackend> { on_disk() };
        let (accounts, undo, blocks) = (on_disk(), on_disk(), mem());
        let state = StateBackends {
            accounts: accounts.clone(),
            witnesses: mem(),
            votes: mem(),
            delegation: mem(),
            delegated_resources: mem(),
            delegated_resource_account_index: None,
            dyn_props: mem(),
            proposals: mem(),
            name_index: mem(),
            id_index: mem(),
            asset_v1: mem(),
            asset_v2: mem(),
            contracts: mem(),
            abi: mem(),
            exchange_v1: mem(),
            exchange_v2: mem(),
            market_orders: mem(),
            market_account: mem(),
            nullifiers: mem(),
            merkle_trees: None,
            code: Some(mem()),
            storage_row: Some(mem()),
            contract_state: Some(mem()),
            chain: None,
            block_index: Some(mem()),
            witness_schedule: Some(mem()),
            reward_vi: None,
            account_asset: None,
        };
        let alice = Account { address: ALICE.to_vec(), balance: 1_000_000_000, ..Default::default() };
        AccountStore::new(state.accounts.clone()).put(&Address::from_raw(ALICE), &alice).unwrap();
        let properties = DynamicPropertiesStore::new(state.dyn_props.clone());
        properties.put_long(b"ALLOW_ACCOUNT_STATE_ROOT", 1);
        // The genesis writes it, and no branch is judged without it.
        properties.save_latest_solidified_block_num(0);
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
        let dir = tempfile::tempdir().unwrap();
        let checkpoint = CheckPointV2::new(dir.path());
        let leadership = Arc::new(SyncLeadership::new());
        let driver = SyncDriver::new(state.clone(), config)
            .with_undo_store(BlockUndoStore::new(undo.clone()))
            .with_checkpoint(checkpoint.clone())
            .with_leadership(leadership.clone());
        Self { driver, state, accounts, undo, blocks, disk, checkpoint, leadership, _dir: dir }
    }

    /// A node that never saw another branch.
    fn of(blocks: &[&Block]) -> Self {
        let mut node = Self::new();
        for block in blocks {
            node.accepts(block);
        }
        node
    }

    fn accepts(&mut self, block: &Block) {
        let outcome = self.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }

    fn beside(&mut self, block: &Block) {
        let outcome = self.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{outcome:?}");
    }

    fn refuses(&mut self, block: &Block, why: &str) {
        match self.driver.accept_block(block, None) {
            AcceptOutcome::RejectedExecution(told) | AcceptOutcome::StorageFailed(told) => {
                assert!(told.contains(why) && !self.leadership.is_halted(), "{told}")
            }
            other => panic!("{other:?}"),
        }
    }

    /// The block is not taken, and no other one either until the next start.
    fn stops(&mut self, block: &Block) {
        let outcome = self.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)) && self.leadership.is_halted(), "{outcome:?}");
    }

    fn kept(&self) -> usize {
        self.checkpoint.list().unwrap().len()
    }

    /// What a start does before anything else. Names above the last block are of blocks that
    /// were not applied.
    fn started_again(&self) {
        replay_pending_checkpoints(&self.state, &self.checkpoint).unwrap();
        let undo = BlockUndoStore::new(self.undo.clone());
        let repaired = repair_head_ahead_of_blocks(&self.state, &self.blocks, &undo, &self.checkpoint, |_, _| Ok(Vec::new()));
        assert!(matches!(repaired, Ok(None)), "a block or its name is lost: {repaired:?}");
        self.nameless_above_head();
    }

    fn nameless_above_head(&self) {
        let names = BlockIndexStore::new(self.state.block_index.clone().unwrap());
        for num in self.head().0 + 1.. {
            if names.get(num).is_err() {
                break;
            }
            names.delete(num).unwrap();
        }
    }

    fn head(&self) -> (i64, [u8; 32]) {
        let props = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        (props.latest_block_header_number().unwrap(), props.latest_block_header_hash().unwrap().unwrap())
    }

    /// Whether the state can be written, and read, by somebody else.
    fn lets_in(&self) -> (bool, bool) {
        (!self.leadership.is_halted(), self.leadership.lock_apply_for_read().is_some())
    }

    fn bob(&self) -> Option<i64> {
        let bob = AccountStore::new(self.state.accounts.clone()).get(&Address::from_raw(BOB));
        bob.unwrap().map(|account| account.balance)
    }

    fn rows(&self) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        let s = &self.state;
        let required = [
            &s.accounts, &s.witnesses, &s.votes, &s.delegation, &s.delegated_resources, &s.dyn_props, &s.proposals,
            &s.name_index, &s.id_index, &s.asset_v1, &s.asset_v2, &s.contracts, &s.abi, &s.exchange_v1,
            &s.exchange_v2, &s.market_orders, &s.market_account, &s.nullifiers,
        ];
        let optional = [&s.code, &s.storage_row, &s.contract_state, &s.block_index, &s.witness_schedule];
        let stores = required.into_iter().chain(optional.into_iter().flatten());
        stores
            .map(|store| {
                let mut rows = store.scan_all().unwrap();
                rows.sort();
                rows
            })
            .collect()
    }
}

/// Blocks of one height differ by `late`, milliseconds after their slot.
fn block_with(num: i64, parent: [u8; 32], late: i64, pays_bob: bool, state_root: Vec<u8>) -> (Block, BlockId) {
    let timestamp = TIME + num * 3000 + late;
    let transactions = if pays_bob { vec![payment(timestamp)] } else { vec![] };
    let raw = tron_proto::block_header::Raw {
        number: num,
        timestamp,
        parent_hash: parent.to_vec(),
        tx_trie_root: tron_types::calc_tx_trie_root(&transactions).map_or_else(Vec::new, |root| root.to_vec()),
        witness_address: ALICE.to_vec(),
        version: 28,
        account_state_root: state_root,
        ..Default::default()
    };
    let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
    let mut block = Block { transactions, block_header: Some(header) };
    sign_block(&mut block, &ALICE_PRIV).unwrap();
    let id = block_id_from_block(&block).unwrap();
    (block, id)
}

fn block(num: i64, parent: &BlockId, late: i64, pays_bob: bool) -> (Block, BlockId) {
    block_with(num, *parent.as_bytes(), late, pays_bob, vec![])
}

fn first() -> (Block, BlockId) {
    block_with(1, [0; 32], 0, false, vec![])
}

/// Refused when it is applied: the hash of the state in its header is not the state's.
fn refused(num: i64, parent: &BlockId, late: i64) -> (Block, BlockId) {
    block_with(num, *parent.as_bytes(), late, false, vec![0xff; 32])
}

fn payment(timestamp: i64) -> Transaction {
    let transfer = TransferContract { owner_address: ALICE.to_vec(), to_address: BOB.to_vec(), amount: PAID };
    let mut contract = Contract { r#type: ContractType::TransferContract as i32, ..Default::default() };
    let parameter = contract.parameter.get_or_insert_with(Default::default);
    parameter.type_url = "type.googleapis.com/protocol.TransferContract".into();
    parameter.value = transfer.encode_to_vec();
    let raw = tron_proto::transaction::Raw {
        contract: vec![contract],
        timestamp,
        expiration: timestamp + 600_000,
        ..Default::default()
    };
    let mut tx = Transaction { raw_data: Some(raw), ..Default::default() };
    tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
    tx
}

#[test]
fn a_start_after_a_change_of_branch_brings_nothing_back() {
    let one = first();
    let old = block(2, &one.1, 0, true);
    let new_2 = block(2, &one.1, 1, false);
    let new_3 = block(3, &new_2.1, 1, false);
    let mut node = Node::of(&[&one.0, &old.0]);
    assert_eq!((node.bob(), node.kept()), (Some(PAID), 2), "both blocks' manifests are kept");
    node.beside(&new_2.0);
    node.accepts(&new_3.0);
    assert_eq!((node.driver.head_number(), node.bob()), (3, None));
    let kept = node.kept();

    // The next block is an ordinary one again, and the start comes after it.
    let next = block(4, &new_3.1, 1, false);
    node.accepts(&next.0);
    let of_next = node.kept() - kept;
    node.started_again();
    assert_eq!(node.bob(), None, "the payment of the block that was taken back");
    assert_eq!((kept, of_next), (0, 1), "none of the change, and deferred again after it");
    assert!(node.rows() == Node::of(&[&one.0, &new_2.0, &new_3.0, &next.0]).rows());
}

#[test]
fn a_start_after_a_refused_branch_brings_nothing_of_it() {
    let one = first();
    let old = block(2, &one.1, 0, false);
    let new_2 = block(2, &one.1, 1, true);
    let new_3 = refused(3, &new_2.1, 1);
    let mut node = Node::of(&[&one.0, &old.0]);
    node.beside(&new_2.0);
    node.refuses(&new_3.0, "original chain restored");
    assert_eq!((node.driver.head_number(), node.bob()), (2, None));
    let kept = node.kept();
    node.started_again();
    assert_eq!((node.bob(), kept), (None, 0), "the payment of the refused branch");
    assert!(node.rows() == Node::of(&[&one.0, &old.0]).rows());
}

/// What was applied cannot be made durable, or the newest manifest cannot be read, or is of a
/// block that is not the last one. No row is changed, no manifest goes, and the node stops: nobody
/// knows what the disk has. Once what was in the way is gone it starts where it was.
#[test]
fn a_change_of_branch_that_cannot_be_made_ready_changes_nothing() {
    let one = first();
    let old = block(2, &one.1, 0, true);
    let new_2 = block(2, &one.1, 1, false);
    let new_3 = block(3, &new_2.1, 1, false);
    let manifest = |node: &Node| {
        let last = *node.checkpoint.list().unwrap().last().unwrap();
        node.checkpoint.root_path().join(last.to_string())
    };
    for case in ["not durable", "unreadable", "another block's"] {
        let mut node = Node::of(&[&one.0, &old.0]);
        node.beside(&new_2.0);
        let before = node.rows();
        let whole = std::fs::read(manifest(&node)).unwrap();
        match case {
            "not durable" => node.accounts.sync.store(true, SeqCst),
            "unreadable" => std::fs::write(manifest(&node), b"spoilt").unwrap(),
            _ => {
                // The commit of block 3 got no further than its manifest.
                let hash = b"latest_block_header_hash".to_vec();
                let next = block(3, &old.1, 0, false).1.as_bytes().to_vec();
                let entry = CheckpointEntry { db_name: "properties".into(), key: hash, value: Some(next) };
                node.checkpoint.write(&[entry]).unwrap();
            }
        }
        let kept = node.kept();
        node.stops(&new_3.0);
        assert!(node.rows() == before, "{case}");
        assert_eq!((node.kept(), node.bob()), (kept, Some(PAID)), "{case}");

        match case {
            "not durable" => node.accounts.sync.store(false, SeqCst),
            "unreadable" => std::fs::write(manifest(&node), &whole).unwrap(),
            _ => node.checkpoint.delete(*node.checkpoint.list().unwrap().last().unwrap()).unwrap(),
        }
        node.started_again();
        assert!(node.rows() == before && node.kept() == 0, "{case}");
    }
}

/// The disk is full in the commit of a block of the new branch, or of the old one on the way
/// back. The block's rows are half written and the manifest is their only whole copy: nobody
/// applies anything more, and the next start completes the block.
#[test]
fn a_commit_that_does_not_end_keeps_its_manifest_and_stops_the_node() {
    let one = first();
    for new_pays in [true, false] {
        let old = block(2, &one.1, 0, !new_pays);
        let new_2 = block(2, &one.1, 1, new_pays);
        let new_3 = if new_pays { block(3, &new_2.1, 1, false) } else { refused(3, &new_2.1, 1) };
        let half = if new_pays { &new_2 } else { &old };
        let mut node = Node::of(&[&one.0, &old.0]);
        node.beside(&new_2.0);
        node.accounts.payment.store(true, SeqCst);
        node.stops(&new_3.0);
        assert_eq!((node.bob(), node.kept()), (None, 1));

        node.accounts.payment.store(false, SeqCst);
        node.stops(&block(3, &half.1, 0, false).0);
        assert_eq!((node.leadership.is_halted(), node.lets_in()), (true, (false, false)));
        assert_eq!((node.bob(), node.kept()), (None, 1));

        node.started_again();
        assert_eq!((node.bob(), node.kept()), (Some(PAID), 0));
        assert!(node.rows() == Node::of(&[&one.0, &half.0]).rows(), "the new branch pays: {new_pays}");
    }
}

/// The record that would take a block back is written before the block: without it the block
/// does not come, and the old branch is laid over nothing.
#[test]
fn a_refused_undo_record_leaves_nothing_of_its_block() {
    let one = first();
    let old = block(2, &one.1, 0, false);
    let new_2 = block(2, &one.1, 1, true);
    let new_3 = block(3, &new_2.1, 1, false);
    let mut node = Node::of(&[&one.0, &old.0]);
    node.beside(&new_2.0);
    node.undo.once.store(true, SeqCst);
    node.refuses(&new_3.0, "original chain restored");
    assert_eq!((node.driver.head_number(), node.bob(), node.kept()), (2, None, 0));
    let next = block(3, &old.1, 0, false);
    node.accepts(&next.0);
    node.started_again();
    assert!(node.rows() == Node::of(&[&one.0, &old.0, &next.0]).rows());
}

/// A step that happened and still tells of an error is not one that changed nothing: here its
/// checkpoint was gone before it could be deleted.
#[test]
fn a_step_that_happened_is_not_taken_for_one_that_did_not() {
    let one = first();
    let old = block(2, &one.1, 0, false);
    let new_2 = block(2, &one.1, 1, true);
    let new_3 = block(3, &new_2.1, 1, false);
    let mut node = Node::of(&[&one.0, &old.0]);
    node.beside(&new_2.0);
    *node.accounts.gone.lock().unwrap() = Some(node.checkpoint.root_path().to_path_buf());
    node.stops(&new_3.0);
    assert_eq!((node.kept(), node.lets_in()), (0, (false, false)));
    node.started_again();
    assert!(node.rows() == Node::of(&[&one.0, &new_2.0]).rows());
}

/// The second of two old blocks cannot be taken back, for its undo record cannot be read again.
/// It stands, and only the first one is applied again.
#[test]
fn a_block_that_was_not_taken_back_is_not_applied_again() {
    let one = first();
    let a2 = block(2, &one.1, 0, true);
    let a3 = block(3, &a2.1, 0, false);
    let b2 = block(2, &one.1, 1, false);
    let b3 = block(3, &b2.1, 1, false);
    let b4 = block(4, &b3.1, 1, false);
    let mut node = Node::of(&[&one.0, &a2.0, &a3.0]);
    node.beside(&b2.0);
    node.beside(&b3.0);
    // Both are read to see that they are there, then one for each block that is taken back.
    node.undo.unread.store(4, SeqCst);
    node.refuses(&b4.0, "block 2 not taken back");
    assert_eq!((node.bob(), node.undo.unread.load(SeqCst)), (Some(PAID), 0));
    assert!(node.rows() == Node::of(&[&one.0, &a2.0, &a3.0]).rows());
    for block in [&b2.0, &b3.0] {
        node.beside(block);
    }
    node.accepts(&b4.0);
    assert!(node.rows() == Node::of(&[&one.0, &b2.0, &b3.0, &b4.0]).rows());
}

static BROKEN_OFF: AtomicUsize = AtomicUsize::new(0);

/// The disk refuses the k-th write of a change of branch, for every k, once or from then on.
/// The change goes three blocks deep; or its last block is refused, and all the way is gone back.
#[test]
fn a_refused_write_at_any_step_leaves_one_chain() {
    let one = first();
    let a2 = block(2, &one.1, 0, false);
    let a3 = block(3, &a2.1, 0, true);
    let b2 = block(2, &one.1, 1, true);
    let b3 = block(3, &b2.1, 1, false);
    let mut told = vec![];
    for (stays, goes_back) in [(false, false), (true, false), (false, true), (true, true)] {
        let b4 = if goes_back { refused(4, &b3.1, 1) } else { block(4, &b3.1, 1, false) };
        let (mut restored, mut accepted, mut halted, mut died) = (0, 0, 0, 0);
        for step in 0.. {
            let case = format!("write {step}, stays {stays}, the branch is refused {goes_back}");
            let mut node = Node::of(&[&one.0, &a2.0, &a3.0]);
            node.leadership.on_halt(|_| {
                BROKEN_OFF.fetch_add(1, SeqCst);
            });
            node.beside(&b2.0);
            node.beside(&b3.0);
            let ends = BROKEN_OFF.load(SeqCst);
            node.disk.refuse(step, stays);
            let outcome = catch_unwind(AssertUnwindSafe(|| node.driver.accept_block(&b4.0, None)));
            if !node.disk.mend() {
                break;
            }
            let is_halted = node.leadership.is_halted();
            assert_eq!(BROKEN_OFF.load(SeqCst) - ends, usize::from(is_halted), "{case}");
            match outcome {
                Err(_) => died += 1,
                Ok(outcome) if is_halted => {
                    halted += 1;
                    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{case}: {outcome:?}");
                    let before = (node.rows(), node.kept());
                    assert_eq!(node.lets_in(), (false, false), "{case}");
                    for block in [&b4.0, &block(4, &a3.1, 0, false).0, &block(3, &a2.1, 2, false).0] {
                        node.stops(block);
                    }
                    assert!(before == (node.rows(), node.kept()), "{case}");
                }
                Ok(AcceptOutcome::Accepted(_)) => {
                    accepted += 1;
                    assert!(!goes_back && node.head() == (4, *b4.1.as_bytes()), "{case}");
                    assert!(node.rows() == Node::of(&[&one.0, &b2.0, &b3.0, &b4.0]).rows(), "{case}");
                }
                Ok(outcome) => {
                    restored += 1;
                    let told = matches!(outcome, AcceptOutcome::RejectedExecution(_) | AcceptOutcome::StorageFailed(_));
                    assert!(told, "{case}: {outcome:?}");
                    assert_eq!((node.head(), node.lets_in()), ((3, *a3.1.as_bytes()), (true, true)), "{case}");
                    assert!(node.rows() == Node::of(&[&one.0, &a2.0, &a3.0]).rows(), "{case}: {outcome:?}");
                    // The branch comes again, all of it or what is missing.
                    for block in [&b2.0, &b3.0, &b4.0] {
                        node.driver.accept_block(block, None);
                    }
                    let now = if goes_back { [&one.0, &a2.0, &a3.0].to_vec() } else { [&one.0, &b2.0, &b3.0, &b4.0].to_vec() };
                    assert!(node.rows() == Node::of(&now).rows(), "{case}: the branch came again");
                }
            }

            node.started_again();
            let chains = [
                vec![&one],
                vec![&one, &a2],
                vec![&one, &a2, &a3],
                vec![&one, &b2],
                vec![&one, &b2, &b3],
                vec![&one, &b2, &b3, &b4],
            ];
            let head = node.head();
            let chain = chains.iter().find(|chain| head.1 == *chain[chain.len() - 1].1.as_bytes()).unwrap();
            let blocks: Vec<&Block> = chain.iter().map(|block| &block.0).collect();
            assert!(node.rows() == Node::of(&blocks).rows(), "{case}: a start at {}", head.0);
            for num in (2..=head.0).rev() {
                rollback_block(&node.state, num, &BlockUndoStore::new(node.undo.clone())).unwrap_or_else(|e| panic!("{case}: {e}"));
            }
            node.nameless_above_head();
            assert!(node.rows() == Node::of(&[&one.0]).rows(), "{case}: taken back to the first block");
        }
        told.push((restored, accepted, halted, died));
    }
    println!("restored, accepted, halted, died: {told:?}");
    assert!(told.iter().all(|(restored, _, halted, died)| *restored > 0 && *halted > 0 && *died == 0), "{told:?}");
}

static STOPPED: AtomicUsize = AtomicUsize::new(0);

fn now() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

/// A first block just too old to be at the tip, one that is there and pays, and how late it is.
fn coming_to_the_tip() -> ((Block, BlockId), (Block, BlockId), i64) {
    let late = now() - TIME;
    let one = block_with(1, [0; 32], late - 103_000, false, vec![]);
    let two = block(2, &one.1, late - 16_000, true);
    assert_eq!(Node::of(&[&one.0, &two.0]).bob(), Some(PAID));
    (one, two, late - 16_000)
}

/// The disk refuses the k-th write of two ordinary blocks, for every k, once or from then on. The
/// block before them is of long ago, so its checkpoint is kept; they are of long ago too, or of
/// now. They come one by one, or in a batch, where a commit runs behind its block.
#[test]
fn a_refused_write_in_ordinary_blocks_leaves_one_chain() {
    let mut told = vec![];
    for case in 0..8 {
        let (batch, at_tip, stays) = (case & 1 > 0, case & 2 > 0, case & 4 > 0);
        let (one, a2, late) = if at_tip {
            coming_to_the_tip()
        } else {
            let one = first();
            let a2 = block(2, &one.1, 0, true);
            (one, a2, 0)
        };
        let a3 = block(3, &a2.1, late, false);
        let b2 = block(2, &one.1, late + 1, false);
        let (mut went_on, mut halted) = (0, 0);
        for step in 0.. {
            let case = format!("write {step}, stays {stays}, batch {batch}, at the tip {at_tip}");
            let mut node = Node::of(&[&one.0]);
            assert_eq!(node.kept(), 1);
            node.leadership.on_halt(|_| {
                STOPPED.fetch_add(1, SeqCst);
            });
            if batch {
                node.driver = node.driver.with_pipelined_apply();
            }
            let stopped = STOPPED.load(SeqCst);
            node.disk.refuse(step, stays);
            let both = |driver: &mut SyncDriver| [&a2.0, &a3.0].map(|block| driver.accept_block(block, None));
            let outcomes = if batch { node.driver.in_batch_for_test(both) } else { both(&mut node.driver) };
            if !node.disk.mend() {
                break;
            }
            let is_halted = node.leadership.is_halted();
            assert_eq!(STOPPED.load(SeqCst) - stopped, usize::from(is_halted), "{case}");
            if is_halted {
                halted += 1;
                let before = (node.rows(), node.kept());
                assert_eq!(node.lets_in(), (false, false), "{case}");
                for block in [&b2.0, &a2.0, &a3.0] {
                    node.stops(block);
                    node.driver.in_batch_for_test(|driver| driver.accept_block(block, None));
                }
                assert!(before == (node.rows(), node.kept()), "{case}: {outcomes:?}");
            } else {
                went_on += 1;
                assert_eq!(node.lets_in(), (true, true), "{case}");
                // Another block instead of the refused one, or the same again.
                let first_came = matches!(outcomes[0], AcceptOutcome::Accepted(_));
                assert_eq!(node.head().0, 1 + i64::from(first_came), "{case}: {outcomes:?}");
                node.accepts(if first_came { &a3.0 } else { &b2.0 });
                let now = if first_came { [&one.0, &a2.0, &a3.0].to_vec() } else { [&one.0, &b2.0].to_vec() };
                assert!(node.rows() == Node::of(&now).rows(), "{case}: {outcomes:?}");
            }

            node.started_again();
            let chains = [vec![&one], vec![&one, &a2], vec![&one, &a2, &a3], vec![&one, &b2]];
            let head = node.head();
            let chain = chains.iter().find(|chain| head.1 == *chain[chain.len() - 1].1.as_bytes()).unwrap();
            let blocks: Vec<&Block> = chain.iter().map(|block| &block.0).collect();
            assert!(node.rows() == Node::of(&blocks).rows(), "{case}: a start at {}: {outcomes:?}", head.0);
            for num in (2..=head.0).rev() {
                rollback_block(&node.state, num, &BlockUndoStore::new(node.undo.clone())).unwrap_or_else(|e| panic!("{case}: {e}"));
            }
            node.nameless_above_head();
            assert!(node.rows() == Node::of(&[&one.0]).rows(), "{case}: taken back to the first block");
        }
        told.push((went_on, halted));
    }
    println!("went on, halted: {told:?}");
    assert!(told.iter().all(|(went_on, halted)| *went_on > 0 && *halted > 0), "{told:?}");
}

/// The node comes to the tip, and the blocks before cannot be synced, or one of their checkpoints
/// not be deleted. The last block's own is the last to go, or the next start would write older
/// rows over that block.
#[test]
fn the_checkpoint_of_the_last_block_goes_last() {
    let (one, a2, _) = coming_to_the_tip();
    for synced in [false, true] {
        let mut node = Node::of(&[&one.0]);
        let undeletable = node.checkpoint.root_path().join("1");
        // A deletion begins with this rename.
        let renamed = undeletable.with_extension("tmp");
        if synced {
            std::fs::write(&undeletable, b"no directory").unwrap();
            std::fs::create_dir(&renamed).unwrap();
        }
        node.accounts.sync.store(!synced, SeqCst);
        node.stops(&a2.0);
        assert_eq!((node.kept(), node.lets_in()), (2 + usize::from(synced), (false, false)), "synced {synced}");
        if synced {
            std::fs::remove_file(&undeletable).unwrap();
            std::fs::remove_dir(&renamed).unwrap();
        }
        node.accounts.sync.store(false, SeqCst);
        node.started_again();
        assert!(node.rows() == Node::of(&[&one.0, &a2.0]).rows(), "synced {synced}");
    }
}

/// The checkpoint itself cannot be written, so nothing of the block is in the stores. If the
/// directory can be looked at, no checkpoint is in it: the block is refused, and the node goes on.
/// If not, nobody knows whether there is one, and the node stops. In a batch the block was
/// accepted by then, and the node stops in either case.
#[cfg(target_os = "linux")]
#[test]
fn a_block_whose_checkpoint_is_refused_changes_nothing() {
    let one = first();
    let a2 = block(2, &one.1, 0, true);
    let b2 = block(2, &one.1, 1, false);
    for (batch, listed) in [(false, false), (false, true), (true, false), (true, true)] {
        let case = format!("batch {batch}, listed {listed}");
        let mut node = Node::of(&[&one.0]);
        let before = node.rows();
        let root = node.checkpoint.root_path().to_path_buf();
        let aside = root.with_extension("aside");
        std::fs::rename(&root, &aside).unwrap();
        if listed {
            // Whoever asks may read it, and nobody can make anything in it.
            std::os::unix::fs::symlink("/proc/self/ns", &root).unwrap();
        } else {
            std::fs::write(&root, b"no directory").unwrap();
        }
        assert_eq!(node.checkpoint.list().is_ok(), listed, "{case}");
        if batch {
            node.driver = node.driver.with_pipelined_apply();
        }
        let outcome = node.driver.in_batch_for_test(|driver| driver.accept_block(&a2.0, None));
        std::fs::remove_file(&root).unwrap();
        std::fs::rename(&aside, &root).unwrap();
        let goes_on = !batch && listed;
        let told = (matches!(outcome, AcceptOutcome::Accepted(_)), node.leadership.is_halted());
        assert_eq!(told, (batch, !goes_on), "{case}: {outcome:?}");
        if goes_on {
            assert!(node.rows() == before, "{case}");
            node.accepts(&b2.0);
        }
        node.started_again();
        let now = if goes_on { [&one.0, &b2.0].to_vec() } else { [&one.0].to_vec() };
        assert!(node.rows() == Node::of(&now).rows(), "{case}");
    }
}

/// A block of another branch comes while the last commit of the old one runs. It fails: the
/// branch is not changed over it.
#[test]
fn a_change_of_branch_does_not_begin_over_a_commit_that_failed() {
    let one = first();
    let a2 = block(2, &one.1, 0, false);
    let a3 = block(3, &a2.1, 0, true);
    let b2 = block(2, &one.1, 1, false);
    let b3 = block(3, &b2.1, 1, false);
    let b4 = block(4, &b3.1, 1, false);
    let mut node = Node::of(&[&one.0, &a2.0]);
    node.beside(&b2.0);
    node.driver = node.driver.with_pipelined_apply();
    node.accounts.payment.store(true, SeqCst);
    let outcomes = node.driver.in_batch_for_test(|driver| [&a3.0, &b3.0, &b4.0].map(|block| driver.accept_block(block, None)));
    node.accounts.payment.store(false, SeqCst);
    assert!(matches!(&outcomes[2], AcceptOutcome::StorageFailed(_)), "{outcomes:?}");
    assert_eq!((node.leadership.is_halted(), node.lets_in()), (true, (false, false)), "{outcomes:?}");
    node.started_again();
    assert!(node.rows() == Node::of(&[&one.0, &a2.0, &a3.0]).rows());
}
