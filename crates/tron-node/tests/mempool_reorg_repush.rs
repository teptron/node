//! Proves `Manager.popTransactions` parity: when a block is reorged
//! off the canonical chain, every transaction it carried gets pushed
//! back into the mempool so it can be re-included in a future block.
//!
//! The setup is a tron_executor::StateBackends built from MemBackends,
//! an in-memory TxMempool attached to the SyncDriver, then a deliberate
//! fork-switch via KhaosDb to trigger `perform_reorg`. We seed the
//! old-fork block with a signed transfer tx whose owner was funded
//! before the first block, then verify the tx ends up back in `pending`
//! after the reorg.

use std::sync::Arc;
use std::time::Duration;

use hex_literal::hex;
use prost::Message as _;
use tron_chainbase::{AccountStore, KvBackend, MemBackend};
use tron_crypto::address::Address;
use tron_executor::StateBackends;
use tron_mempool::{MempoolConfig, TxMempool};
use tron_node::sync::{AcceptOutcome, SyncConfig, SyncDriver};
use tron_proto::block_header::Raw as BlockHeaderRaw;
use tron_proto::transaction::{contract::ContractType, Contract as TxContract, Raw as TxRaw};
use tron_proto::{Account, AccountType, Block, BlockHeader, Transaction, TransferContract};
use tron_types::{block_id_from_block, sign_block, tx_id};

const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] =
    hex!("1234567890123456789012345678901234567890123456789012345678901234");

fn fresh_state() -> (StateBackends, Arc<dyn KvBackend>) {
    let blocks_be: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
    let index: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
    let raw_state = StateBackends {
        accounts: Arc::new(MemBackend::new()),
        witnesses: Arc::new(MemBackend::new()),
        votes: Arc::new(MemBackend::new()),
        delegation: Arc::new(MemBackend::new()),
        delegated_resources: Arc::new(MemBackend::new()),
        delegated_resource_account_index: None,
        dyn_props: Arc::new(MemBackend::new()),
        proposals: Arc::new(MemBackend::new()),
        name_index: Arc::new(MemBackend::new()),
        id_index: Arc::new(MemBackend::new()),
        asset_v1: Arc::new(MemBackend::new()),
        asset_v2: Arc::new(MemBackend::new()),
        contracts: Arc::new(MemBackend::new()),
        abi: Arc::new(MemBackend::new()),
        exchange_v1: Arc::new(MemBackend::new()),
        exchange_v2: Arc::new(MemBackend::new()),
        market_orders: Arc::new(MemBackend::new()),
        market_account: Arc::new(MemBackend::new()),
        nullifiers: Arc::new(MemBackend::new()),
        merkle_trees: None,
        code: Some(Arc::new(MemBackend::new())),
        storage_row: Some(Arc::new(MemBackend::new())),
        contract_state: Some(Arc::new(MemBackend::new())),
        chain: Some(tron_chainbase::ChainTransactions::new(Arc::new(MemBackend::new()), blocks_be.clone(), index.clone())),
        block_index: Some(index),
        witness_schedule: Some(Arc::new(MemBackend::new())),
        reward_vi: None,
        account_asset: None,
    };
    // As the first start of a chain writes it: no block is final yet.
    tron_chainbase::DynamicPropertiesStore::new(raw_state.dyn_props.clone()).save_latest_solidified_block_num(0);
    (raw_state, blocks_be)
}

fn seed_alice(state: &StateBackends) {
    let accounts = AccountStore::new(state.accounts.clone());
    accounts.put(
        &Address::from_raw(ALICE),
        &Account {
            address: ALICE.to_vec(),
            balance: 1_000_000_000,
            r#type: AccountType::Normal as i32,
            ..Default::default()
        },
    ).unwrap();
}

/// The fixed Nov-2023 base that every block-builder call site writes its
/// timestamps relative to (genesis = this value, block 2 = `+3000`, etc.).
/// The builders translate it to a wall-clock-anchored base at runtime (see
/// [`block_time_base_ms`]) so it never appears on the actual chain.
const FIXED_BLOCK_TIME_BASE_MS: i64 = 1_700_000_000_000;

/// Wall-clock-anchored block-time base, computed once per process.
///
/// These tests have two expiration windows that must AGREE on the same tx:
///   * block-apply (`Manager.validateCommon`): rejects `expiration <= headTime`
///     or `expiration > headTime + 24h`, where `headTime` is the committed
///     parent block's timestamp;
///   * mempool repush: a separate WALL-CLOCK comparison against `now`.
/// A reorged-out tx must pass apply (so it landed in the reorged block) AND be
/// re-pushable (wall-clock future). That only holds when the chain head sits
/// near wall-clock `now`, so we anchor block timestamps (and tx expirations) to
/// `now` rather than a fixed 2023 value — otherwise the >1-day gap between a
/// fixed-2023 head and a wall-clock-future expiration trips the 24h upper bound.
/// Floored to a 3 s slot boundary to keep block timestamps slot-aligned.
fn block_time_base_ms() -> i64 {
    use std::sync::OnceLock;
    static BASE: OnceLock<i64> = OnceLock::new();
    *BASE.get_or_init(|| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        (now / 3_000) * 3_000
    })
}

/// Translate a fixed-base block timestamp (`FIXED_BLOCK_TIME_BASE_MS + delta`)
/// from a call site into the runtime wall-clock-anchored base.
fn rebase_block_ts(fixed_ts: i64) -> i64 {
    block_time_base_ms() + (fixed_ts - FIXED_BLOCK_TIME_BASE_MS)
}

/// ALICE's transfer to one who has no account yet, and its id.
fn signed_transfer(expiration_offset_ms: i64) -> (Transaction, [u8; 32]) {
    let mut to = [0xbb; 21];
    to[0] = 0x41;
    let tx = alice_transfer(to, 100, expiration_offset_ms);
    let id = tx_id(&tx).unwrap();
    (tx, id)
}

/// A transfer signed by ALICE (who is funded by `seed_alice`), so it
/// actually executes and mutates state.
fn alice_transfer(to: [u8; 21], amount: i64, expiration_offset_ms: i64) -> Transaction {
    let tc = TransferContract {
        owner_address: ALICE.to_vec(),
        to_address: to.to_vec(),
        amount,
    };
    let base_ms = block_time_base_ms();
    let mut tx = Transaction {
        raw_data: Some(TxRaw {
            contract: vec![TxContract {
                r#type: ContractType::TransferContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.TransferContract".into(),
                    value: tc.encode_to_vec(),
                }),
                ..Default::default()
            }],
            expiration: base_ms + expiration_offset_ms,
            timestamp: base_ms,
            ..Default::default()
        }),
        signature: vec![],
        ret: vec![],
        unparsed_field10: None,
        pq_auth_sig: Vec::new(),
    };
    tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
    tx
}

fn block_with_tx(num: i64, parent_hash: [u8; 32], ts: i64, tx: Transaction) -> Block {
    block_of(num, parent_hash, ts, vec![tx])
}

fn block_of(num: i64, parent_hash: [u8; 32], ts: i64, txs: Vec<Transaction>) -> Block {
    let ts = rebase_block_ts(ts);
    let tx_trie = tron_types::calc_tx_trie_root(&txs)
        .map(|h| h.to_vec())
        .unwrap_or_default();
    let mut block = Block {
        transactions: txs,
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                timestamp: ts,
                tx_trie_root: tx_trie,
                parent_hash: parent_hash.to_vec(),
                number: num,
                witness_id: 0,
                witness_address: ALICE.to_vec(),
                version: 28,
                account_state_root: Vec::new(),
                ..Default::default()
            }),
            witness_signature: Vec::new(),
            pq_auth_sig: None,
        }),
    };
    sign_block(&mut block, &ALICE_PRIV).expect("sign");
    block
}

fn empty_block(num: i64, parent_hash: [u8; 32], ts: i64) -> Block {
    let ts = rebase_block_ts(ts);
    let mut block = Block {
        transactions: Vec::new(),
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                timestamp: ts,
                tx_trie_root: tron_types::calc_tx_trie_root(&[])
                    .map(|h| h.to_vec())
                    .unwrap_or_default(),
                parent_hash: parent_hash.to_vec(),
                number: num,
                witness_id: 0,
                witness_address: ALICE.to_vec(),
                version: 28,
                account_state_root: Vec::new(),
                ..Default::default()
            }),
            witness_signature: Vec::new(),
            pq_auth_sig: None,
        }),
    };
    sign_block(&mut block, &ALICE_PRIV).expect("sign");
    block
}

fn make_driver(
    state: StateBackends,
    blocks_be: Arc<dyn KvBackend>,
    mempool: Arc<TxMempool>,
) -> SyncDriver {
    let cfg = SyncConfig {
        peers: vec![],
        max_blocks: None,
        tail_interval: Duration::from_millis(1),
        initial_backoff: Duration::from_millis(1),
        blocks_backend: blocks_be,
        progress_log_interval: 0,
        advertise_port: 18_888,
        tip_test: false,
        p2p_rate_limits: Default::default(),
        fetch_block_timeout: Duration::from_millis(200),
        fetch_inflight_per_peer: 64,
        peer_is_fast_forward: false,
        follow_tip: false,
    };
    let undo_be: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
    SyncDriver::new(state, cfg)
        .with_undo_store(tron_chainbase::BlockUndoStore::new(undo_be))
        .with_mempool(mempool)
}

#[test]
fn reorged_out_tx_lands_back_in_mempool() {
    // Build a fork tree where the old-fork block carries a signed
    // transfer; trigger the reorg; verify the tx is back in the
    // mempool's pending pool.
    let (state, blocks_be) = fresh_state();
    seed_alice(&state);
    let mempool = Arc::new(TxMempool::new(MempoolConfig::default()));
    let mut driver = make_driver(state.clone(), blocks_be, mempool.clone());

    // Build the tx we'll smuggle into the old fork.
    let (tx, tx_id_bytes) = signed_transfer(600_000);

    // Genesis.
    let g = empty_block(1, [0u8; 32], 1_700_000_000_000);
    let gid = block_id_from_block(&g).unwrap();
    let outcome = driver.accept_block(&g, None);
    assert!(matches!(outcome, AcceptOutcome::Accepted(_)));

    // Old-fork block 2a — contains our tx.
    let b2a = block_with_tx(2, *gid.as_bytes(), 1_700_000_003_000, tx);
    let outcome = driver.accept_block(&b2a, Some(gid));
    assert!(matches!(outcome, AcceptOutcome::Accepted(_)));

    // SyncDriver's post-apply mempool removal: every successful
    // `accept_block` drops the block's tx_ids from pending. Without
    // this, the mempool would still contain the tx and the
    // reorg repush would be a Duplicate no-op — uninteresting test.
    assert_eq!(mempool.pending_count(), 0, "pre-reorg mempool must be empty");

    // Sibling block 2b on a different timestamp + a 3b extending it
    // to force a fork switch.
    let b2b = empty_block(2, *gid.as_bytes(), 1_700_000_000_999);
    let id_2b = block_id_from_block(&b2b).unwrap();
    driver.accept_block(&b2b, Some(gid));

    let b3b = empty_block(3, *id_2b.as_bytes(), 1_700_000_005_000);
    let outcome = driver.accept_block(&b3b, Some(id_2b));
    assert!(
        matches!(outcome, AcceptOutcome::Accepted(_)),
        "reorg should have succeeded, got: {outcome:?}"
    );

    // Repush: the tx that was in the reorged-out block 2a is now
    // back in the mempool.
    assert_eq!(
        mempool.pending_count(),
        1,
        "reorged-out tx must be re-pushed into pending"
    );
    assert!(
        mempool.get(&tx_id_bytes).is_some(),
        "the exact reorged-out tx_id should be present"
    );
}

#[test]
fn tx_in_both_forks_stays_in_pending_only_once() {
    // Both old- and new-fork blocks carry the SAME tx.
    let (state, blocks_be) = fresh_state();
    seed_alice(&state);
    let mempool = Arc::new(TxMempool::new(MempoolConfig::default()));
    let mut driver = make_driver(state.clone(), blocks_be, mempool.clone());

    let (tx, tx_id_bytes) = signed_transfer(600_000);

    let g = empty_block(1, [0u8; 32], 1_700_000_000_000);
    let gid = block_id_from_block(&g).unwrap();
    driver.accept_block(&g, None);

    let b2a = block_with_tx(2, *gid.as_bytes(), 1_700_000_003_000, tx.clone());
    assert!(matches!(driver.accept_block(&b2a, Some(gid)), AcceptOutcome::Accepted(_)));

    // Sibling 2b ALSO carries the tx (same content, same tx_id).
    let b2b = block_with_tx(2, *gid.as_bytes(), 1_700_000_000_999, tx);
    let id_2b = block_id_from_block(&b2b).unwrap();
    driver.accept_block(&b2b, Some(gid));

    let b3b = empty_block(3, *id_2b.as_bytes(), 1_700_000_005_000);
    assert!(matches!(driver.accept_block(&b3b, Some(id_2b)), AcceptOutcome::Accepted(_)));

    // Post-reorg: the tx is now on the NEW fork (block 2b) too.
    // Repush from old 2a pushes it back; the new 2b's apply then
    // dropped it from pending. Net: NOT in pending — it's on chain.
    assert_eq!(
        mempool.pending_count(),
        0,
        "tx is on the new fork ⇒ apply removed it from pending after repush"
    );
    assert!(mempool.get(&tx_id_bytes).is_none());
}

#[test]
fn expired_tx_dropped_during_repush() {
    // A reorged-out tx whose expiration has elapsed by the time
    // we repush must NOT enter the pending pool — matches
    // java-tron's rePushLoop where validation rejects expired txs.
    let (state, blocks_be) = fresh_state();
    seed_alice(&state);
    let mempool = Arc::new(TxMempool::new(MempoolConfig::default()));
    let mut driver = make_driver(state.clone(), blocks_be, mempool.clone());

    // Tx with a 1ms-after-head expiration — block 2a accepts it (its
    // expiration is `head + 1`, inside the block-apply window), but by the
    // time the reorg runs wall-clock has elapsed past it, so the mempool
    // repush's wall-clock expiry check drops it.
    let (tx, tx_id_bytes) = signed_transfer(1);

    let g = empty_block(1, [0u8; 32], 1_700_000_000_000);
    let gid = block_id_from_block(&g).unwrap();
    driver.accept_block(&g, None);

    let b2a = block_with_tx(2, *gid.as_bytes(), 1_700_000_003_000, tx);
    assert!(matches!(driver.accept_block(&b2a, Some(gid)), AcceptOutcome::Accepted(_)));

    // Sleep enough to make the tx expire.
    std::thread::sleep(Duration::from_millis(50));

    let b2b = empty_block(2, *gid.as_bytes(), 1_700_000_000_999);
    let id_2b = block_id_from_block(&b2b).unwrap();
    driver.accept_block(&b2b, Some(gid));
    let b3b = empty_block(3, *id_2b.as_bytes(), 1_700_000_005_000);
    assert!(matches!(driver.accept_block(&b3b, Some(id_2b)), AcceptOutcome::Accepted(_)));

    // Expired tx must not have entered pending.
    assert_eq!(
        mempool.pending_count(),
        0,
        "expired tx must be dropped, not re-pushed"
    );
    assert!(mempool.get(&tx_id_bytes).is_none());
}

#[test]
fn repush_is_a_noop_when_no_blocks_are_reorged() {
    // Sanity: pushing a clean append-only chain (no fork-switch)
    // must NOT trigger any repush behaviour — the mempool stays
    // exactly as configured by accept_block.
    let (state, blocks_be) = fresh_state();
    seed_alice(&state);
    let mempool = Arc::new(TxMempool::new(MempoolConfig::default()));
    let mut driver = make_driver(state.clone(), blocks_be, mempool.clone());

    let g = empty_block(1, [0u8; 32], 1_700_000_000_000);
    let gid = block_id_from_block(&g).unwrap();
    driver.accept_block(&g, None);

    let b2 = empty_block(2, *gid.as_bytes(), 1_700_000_003_000);
    let id_2 = block_id_from_block(&b2).unwrap();
    driver.accept_block(&b2, Some(gid));

    let b3 = empty_block(3, *id_2.as_bytes(), 1_700_000_006_000);
    driver.accept_block(&b3, Some(id_2));

    assert_eq!(mempool.pending_count(), 0, "no reorg → mempool untouched");
}

#[test]
fn reorg_rolls_back_account_state_to_the_winning_fork() {
    // The core of "reorg-driven state rollback": prove that a block's
    // STATE effect (not just the head pointer) is undone when the block
    // is reorged off the chain. Branch A applies a real ALICE→BOB
    // transfer that creates BOB; branch B (taller, no transfer) wins.
    // After the reorg BOB's account must be gone — block 2a's writes
    // were reversed via its undo record (`rollback_block`).
    let (state, blocks_be) = fresh_state();
    seed_alice(&state); // ALICE balance = 1_000_000_000
    let mempool = Arc::new(TxMempool::new(MempoolConfig::default()));
    let mut driver = make_driver(state.clone(), blocks_be, mempool.clone());
    let accounts = AccountStore::new(state.accounts.clone());

    let mut bob = [0u8; 21];
    bob[0] = 0x41;
    bob[1..].fill(0xbb);
    let bob_addr = Address::from_raw(bob);

    // Genesis.
    let g = empty_block(1, [0u8; 32], 1_700_000_000_000);
    let gid = block_id_from_block(&g).unwrap();
    assert!(matches!(driver.accept_block(&g, None), AcceptOutcome::Accepted(_)));
    assert!(accounts.get(&bob_addr).unwrap().is_none(), "BOB absent at genesis");

    // Branch A — block 2a carries an ALICE→BOB transfer that creates BOB.
    let tx = alice_transfer(bob, 500_000, 600_000);
    let b2a = block_with_tx(2, *gid.as_bytes(), 1_700_000_003_000, tx);
    assert!(
        matches!(driver.accept_block(&b2a, Some(gid)), AcceptOutcome::Accepted(_)),
        "block 2a applied"
    );
    assert_eq!(driver.head_number(), 2);
    assert_eq!(
        accounts.get(&bob_addr).unwrap().map(|a| a.balance),
        Some(500_000),
        "branch A executed the transfer → BOB funded"
    );

    // Branch B — taller (2b + 3b), no transfer → triggers the reorg.
    let b2b = empty_block(2, *gid.as_bytes(), 1_700_000_000_999);
    let id_2b = block_id_from_block(&b2b).unwrap();
    driver.accept_block(&b2b, Some(gid));
    let b3b = empty_block(3, *id_2b.as_bytes(), 1_700_000_005_000);
    assert!(
        matches!(driver.accept_block(&b3b, Some(id_2b)), AcceptOutcome::Accepted(_)),
        "reorg to branch B succeeded"
    );

    // Head switched AND block 2a's state effect was rolled back: BOB,
    // created only on branch A, no longer exists.
    assert_eq!(driver.head_number(), 3, "head is on branch B");
    assert!(
        accounts.get(&bob_addr).unwrap().is_none(),
        "BOB's account creation was rolled back by the reorg (state, not just head)"
    );
}

#[test]
fn peer_block_apply_drops_included_txs_from_mempool() {
    // (b) Direct test: a tx in the mempool that's then included in
    // a block we apply (no reorg, no SR) gets removed from pending.
    // Before this change the tx would have stayed in pending until
    // expiration.
    let (state, blocks_be) = fresh_state();
    seed_alice(&state);
    let mempool = Arc::new(TxMempool::new(MempoolConfig::default()));
    let mut driver = make_driver(state.clone(), blocks_be, mempool.clone());

    let (tx, tx_id_bytes) = signed_transfer(600_000);
    mempool.submit(&tx.encode_to_vec()).expect("tx accepted into mempool");
    assert_eq!(mempool.pending_count(), 1);

    let g = empty_block(1, [0u8; 32], 1_700_000_000_000);
    let gid = block_id_from_block(&g).unwrap();
    driver.accept_block(&g, None);

    let b2 = block_with_tx(2, *gid.as_bytes(), 1_700_000_003_000, tx);
    let outcome = driver.accept_block(&b2, Some(gid));
    assert!(matches!(outcome, AcceptOutcome::Accepted(_)));

    assert_eq!(
        mempool.pending_count(),
        0,
        "peer-block apply must drop the tx_id from mempool"
    );
    assert!(mempool.get(&tx_id_bytes).is_none());
}


// =============================================================================
// The pool as the node builds it: what a changed branch leaves in it.
// =============================================================================

const BASE: i64 = FIXED_BLOCK_TIME_BASE_MS;
const BOB_PRIV: [u8; 32] = [7; 32];

/// A node with ALICE rich and BOB holding `bobs`, one block long.
struct Node {
    state: StateBackends,
    driver: SyncDriver,
    pool: Arc<TxMempool>,
    first: [u8; 32],
}

fn address_of(key: &[u8; 32]) -> Address {
    let public = tron_crypto::signature::public_key_from_private(key).unwrap();
    Address::from_uncompressed_pubkey(&public).unwrap()
}

fn id_of(block: &Block) -> [u8; 32] {
    *block_id_from_block(block).unwrap().as_bytes()
}

impl Node {
    fn new(bobs: i64) -> Self {
        use tron_chainbase::DynamicPropertiesStore;
        let (state, blocks) = fresh_state();
        seed_alice(&state);
        let bob = address_of(&BOB_PRIV);
        let account = Account { address: bob.as_bytes().to_vec(), balance: bobs, ..Default::default() };
        AccountStore::new(state.accounts.clone()).put(&bob, &account).unwrap();
        // So that a block can name a wrong state.
        DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"ALLOW_ACCOUNT_STATE_ROOT", 1);
        let pool = Arc::new(
            TxMempool::new(MempoolConfig::default())
                .with_properties(DynamicPropertiesStore::new(state.dyn_props.clone()))
                .with_refusals(tron_node::mempool_validator::refusals(&state))
                .with_validator(tron_node::mempool_validator::build(&state)),
        );
        let driver = make_driver(state.clone(), blocks, pool.clone());
        let genesis = empty_block(1, [0; 32], BASE);
        let mut node = Self { state, driver, pool, first: id_of(&genesis) };
        node.takes(&genesis);
        node
    }

    fn takes(&mut self, block: &Block) {
        let outcome = self.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }

    fn keeps_aside(&mut self, block: &Block) {
        let outcome = self.driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{outcome:?}");
    }

    /// A transfer that refers to the first block, good until `lives` ms after it.
    fn transfer(&self, key: &[u8; 32], to: Address, amount: i64, memo: usize, lives: i64) -> Transaction {
        let mut tx = alice_transfer(*to.as_bytes(), amount, lives);
        tx.signature.clear();
        let raw = tx.raw_data.as_mut().unwrap();
        raw.ref_block_bytes = self.first[6..8].to_vec();
        raw.ref_block_hash = self.first[8..16].to_vec();
        raw.data = vec![1; memo];
        raw.contract[0].parameter.as_mut().unwrap().value = TransferContract {
            owner_address: address_of(key).as_bytes().to_vec(),
            to_address: to.as_bytes().to_vec(),
            amount,
        }
        .encode_to_vec();
        tron_types::sign_transaction(&mut tx, key).unwrap();
        tx
    }

    /// BOB's 100 sun to ALICE with a memo above the free bytes: 62040 sun more.
    fn dear(&self) -> Transaction {
        self.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 6_000, 600_000)
    }

    fn bobs(&self) -> i64 {
        let accounts = AccountStore::new(self.state.accounts.clone());
        accounts.get(&address_of(&BOB_PRIV)).unwrap().unwrap().balance
    }

    fn pending(&self) -> Vec<[u8; 32]> {
        let mut ids = self.pool.pending_ids();
        ids.sort();
        ids
    }

    fn sent(&self, tx: &Transaction) -> Result<[u8; 32], tron_mempool::MempoolError> {
        self.pool.submit_local(&tx.encode_to_vec())
    }
}

fn sorted<const N: usize>(txs: [&Transaction; N]) -> Vec<[u8; 32]> {
    let mut ids = txs.map(|tx| tx_id(tx).unwrap()).to_vec();
    ids.sort();
    ids
}

/// What the pool tells its followers, the peers' links among them.
fn told(rx: &mut tokio::sync::broadcast::Receiver<[u8; 32]>) -> Vec<[u8; 32]> {
    let mut ids: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
    ids.sort();
    ids
}

/// java `PendingManager.close` hands the transactions of the blocks taken back to
/// `Manager.rePush` after `switchFork`: they are judged on the new head. BOB is given
/// the money for his in both branches, and between them has none.
#[test]
fn what_a_branch_took_back_is_judged_on_the_new_head() {
    let mut node = Node::new(100);
    let bob = address_of(&BOB_PRIV);
    let funding = node.transfer(&ALICE_PRIV, bob, 1_000_000, 0, 600_000);
    let a2 = block_of(2, node.first, BASE + 3_000, vec![funding.clone()]);
    node.takes(&a2);
    // Ours, and a peer's that will not live until the slot after the new head:
    // only who hands one in is asked for that.
    let dear = node.dear();
    let brief = node.transfer(&ALICE_PRIV, bob, 1, 0, 13_000);
    node.sent(&dear).unwrap();
    node.pool.submit(&brief.encode_to_vec()).unwrap();
    node.takes(&block_of(3, id_of(&a2), BASE + 6_000, vec![dear.clone(), brief.clone()]));
    assert_eq!((node.bobs(), node.pending()), (937_961, vec![]));

    let mut rx = node.pool.subscribe();
    let b2 = block_of(2, node.first, BASE + 6_000, vec![funding]);
    let b3 = empty_block(3, id_of(&b2), BASE + 9_000);
    node.keeps_aside(&b2);
    node.keeps_aside(&b3);
    node.takes(&empty_block(4, id_of(&b3), BASE + 12_000));
    assert_eq!(node.bobs(), 1_000_100);
    assert_eq!(node.pending(), sorted([&dear, &brief]));
    assert_eq!(told(&mut rx), sorted([&dear, &brief]), "each once");
    let ours = [&dear, &brief].map(|tx| node.pool.get(&tx_id(tx).unwrap()).unwrap().local);
    assert_eq!(ours, [true, false], "whose it is does not change");
    assert_eq!(node.sent(&dear), Err(tron_mempool::MempoolError::Duplicate));
    let handed_in = node.transfer(&ALICE_PRIV, bob, 2, 0, 13_000);
    assert_eq!(node.sent(&handed_in).unwrap_err().refusal_code(), tron_mempool::RefusalCode::Expiration);
}

/// The other way round: BOB could pay before the branches part, and in the new one he
/// has spent it.
#[test]
fn what_cannot_be_paid_on_the_new_head_does_not_come_back() {
    let mut node = Node::new(1_000_100);
    let dear = node.dear();
    node.takes(&block_of(2, node.first, BASE + 3_000, vec![dear.clone()]));
    assert_eq!(node.bobs(), 937_960);

    let mut rx = node.pool.subscribe();
    let spent = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 1_000_000, 0, 600_000);
    let b2 = block_of(2, node.first, BASE + 6_000, vec![spent]);
    node.keeps_aside(&b2);
    node.takes(&empty_block(3, id_of(&b2), BASE + 9_000));
    assert_eq!((node.bobs(), node.pending()), (100, vec![]));
    assert_eq!(told(&mut rx), [] as [[u8; 32]; 0]);
    // It is in no block any more, and that is what a sender is told.
    assert_eq!(node.sent(&dear).unwrap_err().refusal_code(), tron_mempool::RefusalCode::Resources);
}

/// java `rePush` leaves out what the chain has (`containsTransaction`).
#[test]
fn what_the_new_branch_has_as_well_does_not_come_back() {
    let mut node = Node::new(1_000_100);
    let shared = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 0, 600_000);
    node.takes(&block_of(2, node.first, BASE + 3_000, vec![shared.clone()]));

    let mut rx = node.pool.subscribe();
    let b2 = block_of(2, node.first, BASE + 6_000, vec![shared.clone()]);
    node.keeps_aside(&b2);
    node.takes(&empty_block(3, id_of(&b2), BASE + 9_000));
    assert_eq!((node.bobs(), node.pending()), (1_000_000, vec![]));
    assert_eq!(told(&mut rx), [] as [[u8; 32]; 0], "it is told of as in a block all the time");
    assert_eq!(node.sent(&shared), Err(tron_mempool::MempoolError::AlreadyIncluded));
}

/// A change that failed has changed nothing: the old branch keeps its transactions,
/// and the pool those of the new one.
#[test]
fn a_change_of_branch_that_failed_leaves_the_pool_as_it_was() {
    let mut node = Node::new(1_000_100);
    let dear = node.dear();
    let waiting = node.transfer(&ALICE_PRIV, address_of(&BOB_PRIV), 5, 0, 600_000);
    node.takes(&block_of(2, node.first, BASE + 3_000, vec![dear.clone()]));
    node.sent(&waiting).unwrap();

    let mut rx = node.pool.subscribe();
    let b2 = block_of(2, node.first, BASE + 6_000, vec![waiting.clone()]);
    let mut b3 = empty_block(3, id_of(&b2), BASE + 9_000);
    b3.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().account_state_root = vec![7; 32];
    sign_block(&mut b3, &ALICE_PRIV).unwrap();
    node.keeps_aside(&b2);
    let outcome = node.driver.accept_block(&b3, None);
    assert!(matches!(outcome, AcceptOutcome::RejectedExecution(_)), "{outcome:?}");
    assert_eq!((node.driver.head_number(), node.bobs()), (2, 937_960));
    assert_eq!(node.pending(), sorted([&waiting]));
    assert_eq!(told(&mut rx), [] as [[u8; 32]; 0]);
    assert_eq!(node.sent(&dear), Err(tron_mempool::MempoolError::AlreadyIncluded));
    assert_eq!(node.sent(&waiting), Err(tron_mempool::MempoolError::Duplicate));
}

// =============================================================================
// A transaction is in the chain once (java `Manager.validateDup`).
// =============================================================================

/// The pool of a process that has just begun: it knows no block.
fn new_process(state: &StateBackends) -> TxMempool {
    TxMempool::new(MempoolConfig::default())
        .with_properties(tron_chainbase::DynamicPropertiesStore::new(state.dyn_props.clone()))
        .with_refusals(tron_node::mempool_validator::refusals(state))
        .with_validator(tron_node::mempool_validator::build(state))
}

/// The code a client is told, `None` when it is taken in.
fn code(answer: Result<[u8; 32], tron_mempool::MempoolError>) -> Option<tron_mempool::RefusalCode> {
    answer.err().map(|e| e.refusal_code())
}

/// Whoever hands in one that is in a block is told so, by a node that makes no blocks
/// as well, and also when the process was not there when the block came.
#[test]
fn one_in_the_chain_is_not_admitted_again() {
    let mut node = Node::new(1_000_100);
    let paid = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 0, 23 * 3_600_000);
    node.takes(&block_of(2, node.first, BASE + 3_000, vec![paid.clone()]));
    let raw = paid.encode_to_vec();
    let known = code(node.pool.submit_local(&raw));
    let of_client = code(new_process(&node.state).submit_local(&raw));
    let of_peer = code(new_process(&node.state).submit(&raw));
    let expected = Some(tron_mempool::RefusalCode::Duplicate);
    assert_eq!([known, of_client, of_peer], [expected; 3], "the same process, a new one, a new one from a peer");
}

/// java refuses the whole block, whoever signed it.
#[test]
fn a_block_that_repeats_a_transaction_is_refused() {
    let mut wrong = Vec::new();
    for case in ["of the block before", "of an earlier block", "of its own"] {
        let mut node = Node::new(1_000_100);
        let paid = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 0, 600_000);
        let (mut parent, mut number, mut time) = (node.first, 2, BASE + 3_000);
        let mut takes = |node: &mut Node, transactions: Vec<Transaction>| {
            let block = block_of(number, parent, time, transactions);
            node.takes(&block);
            (parent, number, time) = (id_of(&block), number + 1, time + 3_000);
        };
        if case != "of its own" {
            takes(&mut node, vec![paid.clone()]);
        }
        if case == "of an earlier block" {
            takes(&mut node, vec![]);
            takes(&mut node, vec![]);
        }
        let before = (node.driver.head_number(), node.bobs());
        let again = if case == "of its own" { vec![paid.clone(), paid.clone()] } else { vec![paid.clone()] };
        let outcome = node.driver.accept_block(&block_of(number, parent, time, again), None);
        let after = (node.driver.head_number(), node.bobs());
        if !matches!(outcome, AcceptOutcome::RejectedValidation(_)) || after != before {
            wrong.push((case, outcome, before, after));
        }
    }
    assert!(wrong.is_empty(), "(the case, the outcome, head and balance before, after): {wrong:#?}");
}

/// What the blocks taken back had may be in the new branch and may come again; what the
/// common part has may not. The second is a control of the first: the names of
/// transactions change with the branch.
#[test]
fn a_change_of_branch_changes_what_the_chain_has() {
    let mut wrong = Vec::new();
    for case in ["taken back, in the new branch", "taken back, not in it", "of the common part"] {
        let mut node = Node::new(1_000_100);
        let to = Address::from_raw(ALICE);
        let common = node.transfer(&BOB_PRIV, to, 100, 0, 600_000);
        let undone = node.transfer(&BOB_PRIV, to, 1_000, 0, 600_000);
        let block = block_of(2, node.first, BASE + 3_000, vec![common.clone()]);
        node.takes(&block);
        node.takes(&block_of(3, id_of(&block), BASE + 6_000, vec![undone.clone()]));
        let old = (node.driver.head_number(), node.bobs());

        let in_new = match case {
            "taken back, in the new branch" => vec![undone.clone()],
            "of the common part" => vec![common.clone()],
            _ => vec![],
        };
        let b3 = block_of(3, id_of(&block), BASE + 9_000, in_new);
        node.keeps_aside(&b3);
        let outcome = node.driver.accept_block(&empty_block(4, id_of(&b3), BASE + 12_000), None);
        let now = (node.driver.head_number(), node.bobs());
        let codes = [&common, &undone].map(|tx| code(new_process(&node.state).submit_local(&tx.encode_to_vec())));
        let there = Some(tron_mempool::RefusalCode::Duplicate);
        let right = match case {
            "taken back, in the new branch" => ((4, 999_000), [there, there]),
            "taken back, not in it" => ((4, 1_000_000), [there, None]),
            _ => (old, [there, there]),
        };
        // A block that repeats one is no difference of results, also when the old
        // branch had to be restored first.
        let refused = matches!(outcome, AcceptOutcome::RejectedValidation(_));
        if (now, codes) != right || refused != (case == "of the common part") {
            wrong.push((case, outcome, now, codes));
        }
    }
    assert!(wrong.is_empty(), "(the case, the outcome, head and balance, answers for the common one and the undone one): {wrong:#?}");
}

/// Both branches have it, at different heights, and the change to the other fails after
/// that one had its turn: the chain has it where it was, and not where it was tried.
#[test]
fn the_way_back_to_the_old_branch_knows_its_transactions() {
    let mut node = Node::new(1_000_100);
    let paid = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 0, 600_000);
    let a2 = block_of(2, node.first, BASE + 3_000, vec![paid.clone()]);
    let a3 = empty_block(3, id_of(&a2), BASE + 6_000);
    node.takes(&a2);
    node.takes(&a3);
    let b2 = empty_block(2, node.first, BASE + 9_000);
    let b3 = block_of(3, id_of(&b2), BASE + 12_000, vec![paid.clone()]);
    let mut b4 = empty_block(4, id_of(&b3), BASE + 15_000);
    b4.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().account_state_root = vec![7; 32];
    sign_block(&mut b4, &ALICE_PRIV).unwrap();
    node.keeps_aside(&b2);
    node.keeps_aside(&b3);
    let outcome = node.driver.accept_block(&b4, None);
    assert!(matches!(outcome, AcceptOutcome::RejectedExecution(_)), "{outcome:?}");
    assert_eq!((node.driver.head_number(), node.bobs()), (3, 1_000_000), "back on the old branch");

    let admitted = code(new_process(&node.state).submit_local(&paid.encode_to_vec()));
    let again = node.driver.accept_block(&block_of(4, id_of(&a3), BASE + 18_000, vec![paid]), None);
    let after = (node.driver.head_number(), node.bobs());
    assert_eq!(admitted, Some(tron_mempool::RefusalCode::Duplicate), "a new pool");
    assert_eq!(after, (3, 1_000_000), "head and balance after the block that repeats it: {again:?}");
}

/// The chain cannot be asked: neither is the block refused nor the transaction judged,
/// and once it can be asked again both are.
#[test]
fn what_cannot_be_asked_decides_nothing() {
    let mut node = Node::new(1_000_100);
    let paid = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 0, 600_000);
    let second = block_of(2, node.first, BASE + 3_000, vec![paid.clone()]);
    node.takes(&second);
    let repeat = block_of(3, id_of(&second), BASE + 6_000, vec![paid.clone()]);
    let index = tron_chainbase::BlockIndexStore::new(node.state.block_index.clone().unwrap());

    index.delete(2).unwrap();
    for _ in 0..2 {
        let outcome = node.driver.accept_block(&repeat, None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
    }
    assert_eq!((node.driver.head_number(), node.bobs()), (2, 1_000_000));
    let answer = new_process(&node.state).submit_local(&paid.encode_to_vec());
    let not_judged = matches!(&answer, Err(tron_mempool::MempoolError::ValidationFailed(why)) if why.not_judged);
    assert!(not_judged, "{answer:?}");

    index.put(&block_id_from_block(&second).unwrap()).unwrap();
    let outcome = node.driver.accept_block(&repeat, None);
    assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{outcome:?}");
    assert_eq!(code(new_process(&node.state).submit_local(&paid.encode_to_vec())), Some(tron_mempool::RefusalCode::Duplicate));
    node.takes(&empty_block(3, id_of(&second), BASE + 9_000));
}

/// At the height of the payment the index names another block, one of the other branch or of
/// another height: whether it was so at the start or came later, nothing is paid twice.
#[test]
fn a_wrong_name_in_the_index_pays_nothing_twice() {
    let mut wrong = Vec::new();
    for case in ["a sibling", "the block above"] {
        for from_the_start in [true, false] {
            let mut node = Node::new(1_000_100);
            let paid = node.transfer(&BOB_PRIV, Address::from_raw(ALICE), 100, 0, 600_000);
            let second = block_of(2, node.first, BASE + 3_000, vec![paid.clone()]);
            node.takes(&second);
            let sibling = empty_block(2, node.first, BASE + 3_100);
            node.keeps_aside(&sibling);
            let third = empty_block(3, id_of(&second), BASE + 6_000);
            node.takes(&third);
            let fourth = empty_block(4, id_of(&third), BASE + 9_000);
            node.takes(&fourth);

            let chain = node.state.chain.clone().unwrap();
            let state = tron_chainbase::DynamicPropertiesStore::new(node.state.dyn_props.clone());
            let index = node.state.block_index.clone().unwrap();
            let name = id_of(if case == "a sibling" { &sibling } else { &third });
            chain.complete(&state).unwrap();
            index.put(&2i64.to_be_bytes(), &name).unwrap();
            let started = from_the_start.then(|| chain.complete(&state));
            let admitted = new_process(&node.state).submit_local(&paid.encode_to_vec());
            let repeat = block_of(5, id_of(&fourth), BASE + 12_000, vec![paid.clone()]);
            let outcome = node.driver.accept_block(&repeat, None);

            let not_judged =
                matches!(&admitted, Err(tron_mempool::MempoolError::ValidationFailed(why)) if why.not_judged);
            let refused = !matches!(started, Some(Ok(())));
            if !refused || !not_judged || !matches!(outcome, AcceptOutcome::StorageFailed(_)) || node.bobs() != 1_000_000 {
                wrong.push((case, started, admitted, outcome, node.bobs()));
                continue;
            }
            index.put(&2i64.to_be_bytes(), &id_of(&second)).unwrap();
            chain.complete(&state).unwrap();
            let outcome = node.driver.accept_block(&repeat, None);
            assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{outcome:?}");
        }
    }
    assert!(wrong.is_empty(), "(the name, start, a new pool, the block that repeats it, balance): {wrong:#?}");
}

/// `TRON_STOP_ON_EXECUTION_ERROR` ends the process at a block with other results. A peer
/// that repeats a transaction must not be able to end it, with a change of branch either.
#[test]
fn a_repeat_does_not_end_a_strict_node() {
    let ends = |test: &str, strict: bool| {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap());
        child.args(["--exact", test]).env_remove("TRON_STOP_ON_EXECUTION_ERROR");
        if strict {
            child.env("TRON_STOP_ON_EXECUTION_ERROR", "1");
        }
        child.output().unwrap().status.code()
    };
    for strict in [false, true] {
        for test in ["a_block_that_repeats_a_transaction_is_refused", "a_change_of_branch_changes_what_the_chain_has"] {
            assert_eq!(ends(test, strict), Some(0), "{test}, strict: {strict}");
        }
    }
    // Another state is still such a difference.
    assert_eq!(ends("a_change_of_branch_that_failed_leaves_the_pool_as_it_was", true), Some(78));
}
