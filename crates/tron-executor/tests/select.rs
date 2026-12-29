//! Block production's trial run ([`tron_executor::select_transactions`]):
//! each candidate tried on the state the accepted prefix leaves, the base
//! state untouched, the selected block applying exactly as tried.
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use hex_literal::hex;
use prost::Message;
use prost_types::Any;
use tron_chainbase::{AccountStore, DynamicPropertiesStore, KvBackend, KvError, MemBackend, WriteOp};
use tron_crypto::address::Address;
use tron_executor::{
    compute_state_root, execute_block, select_transactions, BlockDraft, Dropped, Gate, SelectError, SelectionLimits,
    StateBackends, TxOutcome,
};
use tron_proto::block_header::Raw as BlockHeaderRaw;
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::{Contract as TxContract, Raw as TxRaw};
use tron_proto::{Account, AccountType, Block, BlockHeader, Transaction, TransferContract};
use tron_types::{calc_tx_trie_root, sign_block, BlockId};

const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] = hex!("1234567890123456789012345678901234567890123456789012345678901234");
const BOB: [u8; 21] = hex!("41a614f803b6fd780986a42c78ec9c7f77e6ded13c");
const BASE: i64 = 1_700_000_000_000;

/// A store that fails its reads once told to.
struct Failing {
    inner: MemBackend,
    fail: AtomicBool,
}
impl KvBackend for Failing {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(KvError::Backend("disk gone".into()));
        }
        self.inner.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.inner.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.inner.delete(key)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.inner.write_batch(ops)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.inner.scan_all()
    }
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.inner.scan_prefix(prefix)
    }
}

struct Chain {
    state: StateBackends,
    accounts: Arc<Failing>,
    stores: Vec<Arc<dyn KvBackend>>,
}
fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
impl Chain {
    /// ALICE with `balance`, BOB with nothing; the head at block 0.
    fn new(balance: i64) -> Self {
        let accounts = Arc::new(Failing { inner: MemBackend::new(), fail: AtomicBool::new(false) });
        let mut stores: Vec<Arc<dyn KvBackend>> = vec![accounts.clone()];
        let mut m = || {
            let s = mem();
            stores.push(s.clone());
            s
        };
        let state = StateBackends {
            accounts: accounts.clone(),
            witnesses: m(),
            votes: m(),
            delegation: m(),
            delegated_resources: m(),
            delegated_resource_account_index: None,
            dyn_props: m(),
            proposals: m(),
            name_index: m(),
            id_index: m(),
            asset_v1: m(),
            asset_v2: m(),
            contracts: m(),
            abi: m(),
            exchange_v1: m(),
            exchange_v2: m(),
            market_orders: m(),
            market_account: m(),
            nullifiers: m(),
            merkle_trees: None,
            code: None,
            storage_row: None,
            contract_state: None,
            chain: None,
            block_index: None,
            witness_schedule: None,
            reward_vi: None,
            account_asset: None,
        };
        DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_block_header_timestamp(BASE);
        let chain = Self { state, accounts, stores };
        chain.put(ALICE, balance);
        chain.put(BOB, 0);
        chain
    }
    fn put(&self, address: [u8; 21], balance: i64) {
        AccountStore::new(self.state.accounts.clone())
            .put(
                &Address::from_raw(address),
                &Account { address: address.to_vec(), balance, r#type: AccountType::Normal as i32, ..Default::default() },
            )
            .unwrap();
    }
    fn balance(&self, address: [u8; 21]) -> i64 {
        AccountStore::new(self.state.accounts.clone()).get(&Address::from_raw(address)).unwrap().unwrap().balance
    }
    /// Every store, whole: what the trial must leave as it was.
    fn dump(&self) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        self.stores.iter().map(|s| s.scan_all().unwrap()).collect()
    }
    fn dyn_props(&self) -> DynamicPropertiesStore {
        DynamicPropertiesStore::new(self.state.dyn_props.clone())
    }
}

fn signed(kind: ContractType, name: &str, value: Vec<u8>, key: &[u8; 32]) -> Transaction {
    let mut tx = Transaction {
        raw_data: Some(TxRaw {
            ref_block_bytes: vec![0, 1],
            ref_block_hash: vec![0u8; 8],
            expiration: BASE + 60_000,
            contract: vec![TxContract {
                r#type: kind as i32,
                parameter: Some(Any { type_url: format!("type.googleapis.com/protocol.{name}"), value }),
                ..Default::default()
            }],
            timestamp: BASE,
            ..Default::default()
        }),
        ..Default::default()
    };
    tron_types::sign_transaction(&mut tx, key).expect("sign");
    tx
}
/// ALICE sends BOB `amount`, signed by `key`.
fn transfer_by(amount: i64, key: &[u8; 32]) -> Transaction {
    let tc = TransferContract { owner_address: ALICE.to_vec(), to_address: BOB.to_vec(), amount };
    signed(ContractType::TransferContract, "TransferContract", tc.encode_to_vec(), key)
}
fn transfer(amount: i64) -> Transaction {
    transfer_by(amount, &ALICE_PRIV)
}
/// A key of its own and its address.
fn keypair(seed: u8) -> ([u8; 32], [u8; 21]) {
    use tron_crypto::signature::RecoverableSignature;
    let mut secret = [0u8; 32];
    secret[0] = 0x10;
    secret[31] = seed;
    let dummy = [0x42u8; 32];
    let pubkey = RecoverableSignature::sign_prehash(&secret, &dummy).unwrap().recover_uncompressed_pubkey(&dummy).unwrap();
    let h = tron_crypto::hash::keccak256(&pubkey[1..]);
    let mut address = [0u8; 21];
    address[0] = 0x41;
    address[1..].copy_from_slice(&h[12..]);
    (secret, address)
}
/// ALICE hands her owner and active permissions to `to` alone.
fn hand_permissions_to(to: [u8; 21]) -> Transaction {
    use tron_proto::permission::PermissionType;
    use tron_proto::{AccountPermissionUpdateContract, Key, Permission};
    let key = || vec![Key { address: to.to_vec(), weight: 1 }];
    let mut operations = vec![0u8; 32];
    operations[0] = 1 << (ContractType::TransferContract as i32);
    let update = AccountPermissionUpdateContract {
        owner_address: ALICE.to_vec(),
        owner: Some(Permission { r#type: PermissionType::Owner as i32, threshold: 1, keys: key(), ..Default::default() }),
        witness: None,
        actives: vec![Permission {
            r#type: PermissionType::Active as i32,
            id: 2,
            threshold: 1,
            operations,
            keys: key(),
            ..Default::default()
        }],
    };
    signed(
        ContractType::AccountPermissionUpdateContract,
        "AccountPermissionUpdateContract",
        update.encode_to_vec(),
        &ALICE_PRIV,
    )
}

fn draft() -> BlockDraft {
    BlockDraft {
        parent: BlockId::from_raw([0u8; 32]),
        number: 1,
        timestamp_ms: BASE + 3_000,
        witness_address: ALICE.to_vec(),
        version: 28,
    }
}
fn limits() -> SelectionLimits {
    SelectionLimits { max_transactions: 1_000, max_pq_transactions: 1_000, empty_block_size: 200, deadline: None }
}
fn pass(_: &tron_executor::Candidate<'_>) -> Gate {
    Gate::Pass
}
/// The block the draft makes of `transactions`, signed, as the producer
/// makes it.
fn block(transactions: Vec<Transaction>, account_state_root: Vec<u8>) -> Block {
    let tx_trie_root = calc_tx_trie_root(&transactions).map(|h| h.to_vec()).unwrap_or_default();
    let mut block = Block {
        transactions,
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                timestamp: BASE + 3_000,
                tx_trie_root,
                parent_hash: vec![0u8; 32],
                number: 1,
                witness_address: ALICE.to_vec(),
                version: 28,
                account_state_root,
                ..Default::default()
            }),
            ..Default::default()
        }),
    };
    sign_block(&mut block, &ALICE_PRIV).expect("sign");
    block
}

/// Two spends that each pass on the parent and together exceed the
/// balance: the first is taken, the second let go, a third that fits
/// after it taken. The base state is untouched by the trial; the selected
/// block, applied once from the same parent, gives the trial's results.
#[test]
fn two_spends_each_fine_together_too_much_keep_the_first_and_the_one_after() {
    let chain = Chain::new(10_000_000);
    let candidates = vec![transfer(6_000_000), transfer(6_000_001), transfer(1_000_000)];
    for tx in &candidates {
        let alone = select_transactions(&chain.state, &draft(), std::slice::from_ref(tx), limits(), &Default::default(), &pass)
            .unwrap();
        assert_eq!(alone.kept, vec![0], "each passes alone on the parent");
    }
    let before = chain.dump();
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.kept, vec![0, 2]);
    assert_eq!(selection.dropped.len(), 1);
    let (index, why) = &selection.dropped[0];
    assert_eq!(*index, 1);
    assert!(matches!(why, Dropped::Outcome(TxOutcome::Invalid(_))), "{why:?}");
    assert!(selection.left.is_empty());
    assert_eq!(chain.dump(), before, "the trial wrote nothing");

    let kept: Vec<Transaction> = selection.kept.iter().map(|&i| candidates[i].clone()).collect();
    let report = execute_block(&chain.state, &block(kept, Vec::new()), None).unwrap();
    assert_eq!(report.tx_results.len(), 2);
    for (applied, tried) in report.tx_results.iter().zip(&selection.results) {
        assert_eq!((&applied.outcome, applied.receipt.net_fee, applied.receipt.net_usage), (&tried.outcome, tried.receipt.net_fee, tried.receipt.net_usage));
        assert!(applied.outcome.is_success());
    }
    assert_eq!(chain.balance(BOB), 7_000_000);
    let fees: i64 = report.tx_results.iter().map(|r| r.receipt.net_fee).sum();
    assert_eq!(chain.balance(ALICE), 10_000_000 - 7_000_000 - fees);
}

/// The second spend let go is taken alone once the balance allows it: it
/// was refused for the block, not for good.
#[test]
fn a_candidate_let_go_is_taken_once_its_conditions_hold() {
    let chain = Chain::new(10_000_000);
    let candidates = vec![transfer(6_000_000), transfer(6_000_001)];
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.kept, vec![0]);
    chain.put(ALICE, 20_000_000);
    let again = select_transactions(&chain.state, &draft(), &candidates[1..], limits(), &Default::default(), &pass).unwrap();
    assert_eq!(again.kept, vec![0]);
}

/// With ALLOW_ACCOUNT_STATE_ROOT the trial gives the root of exactly the
/// selected block, which the block applied with it verifies; without the
/// flag there is none.
#[test]
fn the_state_root_is_that_of_the_selected_block_and_only_with_the_flag() {
    let candidates = vec![transfer(6_000_000), transfer(6_000_001), transfer(1_000_000)];
    let off = Chain::new(10_000_000);
    let selection = select_transactions(&off.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.account_state_root, None);

    let on = Chain::new(10_000_000);
    on.dyn_props().put_long(b"ALLOW_ACCOUNT_STATE_ROOT", 1);
    let before_root = compute_state_root(&on.state).unwrap();
    let selection = select_transactions(&on.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    let root = selection.account_state_root.expect("a root with the flag on");
    assert_eq!(compute_state_root(&on.state).unwrap(), before_root, "the trial wrote nothing");
    assert_ne!(root, before_root);
    let kept: Vec<Transaction> = selection.kept.iter().map(|&i| candidates[i].clone()).collect();
    // The block carries the root and is verified against it as it applies.
    execute_block(&on.state, &block(kept, root.to_vec()), None).expect("the root verifies");
    assert_eq!(compute_state_root(&on.state).unwrap(), root);
}

/// A store that fails during the trial decides nothing: an error, the base
/// state as it was.
#[test]
fn a_store_failing_during_the_trial_decides_nothing() {
    let chain = Chain::new(10_000_000);
    let before = chain.dump();
    chain.accounts.fail.store(true, Ordering::SeqCst);
    let failed = select_transactions(&chain.state, &draft(), &[transfer(1)], limits(), &Default::default(), &pass);
    chain.accounts.fail.store(false, Ordering::SeqCst);
    assert!(matches!(failed, Err(SelectError::Store(_))), "{failed:?}");
    assert_eq!(chain.dump(), before);
}

/// The owner's account row that does not decode is the store failing, not
/// the owner missing: the permission check's read error is kept to the
/// trial's decision — an error, no candidate let go, the state as it was —
/// and with the row restored the same candidate is taken.
#[test]
fn an_unreadable_account_decides_nothing_and_once_restored_the_candidate_is_taken() {
    let chain = Chain::new(100_000_000);
    let good = chain.state.accounts.get(&ALICE).unwrap().unwrap();
    chain.state.accounts.put(&ALICE, &[0xff]).unwrap();
    assert!(AccountStore::new(chain.state.accounts.clone()).get(&Address::from_raw(ALICE)).is_err());
    let before = chain.dump();
    let out = select_transactions(&chain.state, &draft(), &[transfer(1_000_000)], limits(), &Default::default(), &pass);
    assert!(matches!(out, Err(SelectError::Store(_))), "{out:?}");
    assert_eq!(chain.dump(), before);

    chain.state.accounts.put(&ALICE, &good).unwrap();
    let again =
        select_transactions(&chain.state, &draft(), &[transfer(1_000_000)], limits(), &Default::default(), &pass).unwrap();
    assert_eq!(again.kept, vec![0], "{:?}", again.dropped);
}

/// The flat fees' errors are typed: an owner that cannot pay is the
/// transaction's; an account row that does not decode is the store's.
#[test]
fn a_flat_fee_tells_the_store_failing_from_the_owner_unable_to_pay() {
    let chain = Chain::new(10);
    let tx = transfer(1);
    let contract = &tx.raw_data.as_ref().unwrap().contract[0];
    let accounts = AccountStore::new(chain.state.accounts.clone());
    let short = tron_executor::charge_flat_fee(&accounts, &chain.dyn_props(), contract, ContractType::TransferContract, 11)
        .unwrap_err();
    assert!(short.store_failure().is_none(), "{short}");
    chain.state.accounts.put(&ALICE, &[0xff]).unwrap();
    let broken = tron_executor::charge_flat_fee(&accounts, &chain.dyn_props(), contract, ContractType::TransferContract, 1)
        .unwrap_err();
    assert!(broken.store_failure().is_some(), "{broken}");
}

/// The gate's word: refused is let go; a fault of the gate is the trial's.
#[test]
fn the_producer_s_gate_refuses_or_fails_the_trial() {
    let chain = Chain::new(10_000_000);
    let candidates = vec![transfer(1), transfer(2)];
    let refuse_first = |candidate: &tron_executor::Candidate<'_>| {
        if candidate.tx == &candidates[0] {
            Gate::Refuse("ref_block: elsewhere".into())
        } else {
            Gate::Pass
        }
    };
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &refuse_first).unwrap();
    assert_eq!((selection.kept, selection.dropped), (vec![1], vec![(0, Dropped::Gate("ref_block: elsewhere".into()))]));
    let fault = |_: &tron_executor::Candidate<'_>| Gate::Fault("index unreadable".into());
    assert!(matches!(
        select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &fault),
        Err(SelectError::Store(_))
    ));
}

/// Counts the reads of what is the same for all transactions of a block.
struct Counted {
    inner: Arc<dyn KvBackend>,
    reads: [AtomicUsize; 2],
}
impl KvBackend for Counted {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        if let Some(of) = [&b"CONSENSUS_LOGIC_OPTIMIZATION"[..], b"state_flag"].iter().position(|name| *name == key) {
            self.reads[of].fetch_add(1, Ordering::SeqCst);
        }
        self.inner.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.inner.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.inner.delete(key)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.inner.write_batch(ops)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.inner.scan_all()
    }
}

/// The first slot after the parent is worked out once for a block and not for each
/// of its transactions: tried, applied in their order and applied in parallel.
#[test]
fn the_first_slot_after_the_parent_is_read_once_for_a_block() {
    let reads = |way: &str, count: i64| {
        let chain = Chain::new(10_000_000);
        chain.dyn_props().put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", 1);
        let counted = Arc::new(Counted { inner: chain.state.dyn_props.clone(), reads: Default::default() });
        let state = StateBackends { dyn_props: counted.clone(), ..chain.state };
        let transactions: Vec<Transaction> = (1..=count).map(transfer).collect();
        if way == "tried" {
            let tried = select_transactions(&state, &draft(), &transactions, limits(), &Default::default(), &pass).unwrap();
            assert_eq!(tried.kept.len() as i64, count, "{:?}", tried.dropped);
        } else {
            let config = tron_executor::ExecConfig { parallel_exec: way == "parallel", ..Default::default() };
            let made = block(transactions, Vec::new());
            let report = tron_executor::execute_block_with_config_and_wire(&state, &made, None, &config, None).unwrap();
            assert!(report.tx_results.iter().all(|r| r.outcome.is_success()), "{:?}", report.tx_results);
        }
        counted.reads.each_ref().map(|reads| reads.load(Ordering::SeqCst))
    };
    for way in ["tried", "serial", "parallel"] {
        let (one, many) = (reads(way, 1), reads(way, 7));
        assert!(one[0] > 0 && one[1] > 0, "{way}: {one:?}");
        assert_eq!(one, many, "{way}: reads of the flag and of the maintenance mark, 1 transaction and 7");
    }
}

/// What the deadline or the count did not reach, and what did not fit,
/// stays for a later block — neither taken nor let go.
#[test]
fn what_is_not_reached_or_does_not_fit_stays_in_the_queue() {
    let chain = Chain::new(10_000_000);
    let candidates = vec![transfer(1), transfer(2), transfer(3)];
    let late = SelectionLimits { deadline: Some(Instant::now()), ..limits() };
    let selection = select_transactions(&chain.state, &draft(), &candidates, late, &Default::default(), &pass).unwrap();
    assert_eq!((selection.kept.len(), selection.dropped.len(), selection.left), (0, 0, vec![0, 1, 2]));
    let one = SelectionLimits { max_transactions: 1, ..limits() };
    let selection = select_transactions(&chain.state, &draft(), &candidates, one, &Default::default(), &pass).unwrap();
    assert_eq!((selection.kept, selection.left), (vec![0], vec![1, 2]));
    let full = SelectionLimits { empty_block_size: 2_000_000, ..limits() };
    let selection = select_transactions(&chain.state, &draft(), &candidates, full, &Default::default(), &pass).unwrap();
    assert_eq!((selection.kept.len(), selection.dropped.len(), selection.left), (0, 0, vec![0, 1, 2]));
}

/// A block carries one shielded transfer at most, and the count goes up when
/// one is looked at, as java's does: after one that failed the next waits for
/// a later block. Other candidates are not held back by it.
#[test]
fn only_the_first_shielded_transfer_is_tried_for_a_block() {
    let chain = Chain::new(10_000_000);
    let shielded = |n: u8| signed(ContractType::ShieldedTransferContract, "ShieldedTransferContract", vec![0x0a, 1, n], &ALICE_PRIV);
    let candidates = vec![shielded(1), shielded(2), transfer(1), shielded(3)];
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.kept, vec![2]);
    assert_eq!(selection.dropped.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![0]);
    assert_eq!(selection.left, vec![1, 3]);
}

/// Of transactions with post-quantum signatures a block takes so many and no
/// more. Only those taken are counted, as java counts them: one that failed
/// leaves its place to the next. Other candidates are not held back.
#[test]
fn a_block_takes_so_many_post_quantum_transactions() {
    let chain = Chain::new(10_000_000);
    let pq = |amount: i64| Transaction { pq_auth_sig: vec![Default::default()], ..transfer(amount) };
    let candidates = vec![pq(20_000_000), pq(1), transfer(2), pq(3), pq(4), transfer(5)];
    let limits = SelectionLimits { max_pq_transactions: 2, ..limits() };
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits, &Default::default(), &pass).unwrap();
    assert_eq!(selection.kept, vec![1, 2, 3, 5]);
    assert_eq!(selection.dropped.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![0]);
    assert_eq!(selection.left, vec![4]);
}

/// The size of a block is counted with the results it carries: a candidate
/// that fits only without its own stays for a later block, and what is taken
/// fills the block to the byte that was counted.
#[test]
fn the_size_of_a_block_is_counted_with_its_results() {
    use tron_proto::transaction::result::ContractResult;
    let chain = Chain::new(10_000_000);
    chain.dyn_props().put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
    let candidates = vec![transfer(1)];
    let bare = tron_consensus::tx_pack_size(candidates[0].encoded_len());
    let select = |room: usize| {
        let limits = SelectionLimits { empty_block_size: tron_consensus::BLOCK_SIZE - room, ..limits() };
        select_transactions(&chain.state, &draft(), &candidates, limits, &Default::default(), &pass).unwrap()
    };
    assert_eq!(select(bare).left, vec![0], "there is no room for its result");
    // `ret`: its tag, its length, and in it the tag and the code.
    assert_eq!(select(bare + 3).left, vec![0]);
    let selection = select(bare + 4);
    assert_eq!(selection.kept, vec![0], "{:?}", selection.dropped);
    assert_eq!(selection.transactions[0].ret[0].contract_ret, ContractResult::Success as i32);
    assert_eq!(tron_consensus::tx_pack_size(selection.transactions[0].encoded_len()), bare + 4);
}

/// Before the chain has contracts java writes no results, and nor do we;
/// what a sender wrote does not come into the block either way.
#[test]
fn a_block_of_a_chain_without_contracts_carries_no_results() {
    let chain = Chain::new(10_000_000);
    let plain = transfer(1);
    let mut written = plain.clone();
    written.ret = vec![tron_proto::transaction::Result { fee: 7, ..Default::default() }];
    let selection =
        select_transactions(&chain.state, &draft(), &[written], limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.transactions, vec![plain]);
}

/// A change of permissions acts on the very next candidate: once ALICE has
/// handed her permissions to K in the block, her own signature no longer
/// moves her TRX and K's does. Between the pool's door and the block alike:
/// a transfer ALICE signed, tried after the update was applied, is let go.
#[test]
fn a_change_of_permissions_acts_on_the_next_candidate_and_on_the_next_block() {
    let chain = Chain::new(1_000_000_000);
    chain.dyn_props().put_long(b"ALLOW_MULTI_SIGN", 1);
    let (k_secret, k) = keypair(0x51);
    let candidates = vec![hand_permissions_to(k), transfer(1_000), transfer_by(2_000, &k_secret)];
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.kept, vec![0, 2], "{:?}", selection.dropped);
    assert!(
        matches!(&selection.dropped[..], [(1, Dropped::Outcome(TxOutcome::Invalid(tron_actuator::ActuatorError::PermissionDenied(_))))]),
        "{:?}",
        selection.dropped
    );
    let kept: Vec<Transaction> = selection.kept.iter().map(|&i| candidates[i].clone()).collect();
    let report = execute_block(&chain.state, &block(kept, Vec::new()), None).unwrap();
    assert!(report.tx_results.iter().all(|r| r.outcome.is_success()), "{:?}", report.tx_results);
    assert_eq!(chain.balance(BOB), 2_000);

    // The next block, made on the update applied: ALICE's signature is let go.
    let mut next = draft();
    next.parent = report.block_id;
    next.number = 2;
    next.timestamp_ms = BASE + 6_000;
    let late = vec![transfer(3_000), transfer_by(4_000, &k_secret)];
    let selection = select_transactions(&chain.state, &next, &late, limits(), &Default::default(), &pass).unwrap();
    assert_eq!(selection.kept, vec![1]);
    assert_eq!(selection.dropped.iter().map(|(i, _)| *i).collect::<Vec<_>>(), vec![0]);
}

/// Under strict ECDSA validation a signature longer than 68 bytes would make
/// every peer refuse the whole block: that candidate is let go.
#[test]
fn a_signature_of_a_strict_length_breach_is_let_go() {
    let chain = Chain::new(10_000_000);
    chain.dyn_props().put_long(b"ALLOW_STRICT_ECDSA_VALIDATION", 1);
    let mut long = transfer(1);
    long.signature[0].extend_from_slice(&[0u8; 4]);
    let candidates = vec![long, transfer(2)];
    let selection = select_transactions(&chain.state, &draft(), &candidates, limits(), &Default::default(), &pass).unwrap();
    assert_eq!((selection.kept, selection.dropped), (vec![1], vec![(0, Dropped::SignatureLength(69))]));
}

/// A transaction with more results than contracts makes the whole block refused
/// once the consensus logic optimization is on (java `Manager.processBlock`),
/// and not before; a refused block changes nothing.
#[test]
fn more_results_than_contracts_refuse_the_block_only_with_the_optimization() {
    for (optimization, results, refused) in [(0, 2, false), (1, 1, false), (1, 2, true)] {
        let chain = Chain::new(10_000_000);
        chain.dyn_props().put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimization);
        let mut tx = transfer(1);
        tx.ret = vec![Default::default(); results];
        let id = hex::encode(tron_types::tx_id(&tx).unwrap());
        let before = chain.dump();
        match execute_block(&chain.state, &block(vec![tx], Vec::new()), None) {
            Err(e) => {
                assert!(refused, "{results} results, optimization {optimization}: {e}");
                let why = format!("The result count 2 of this transaction {id} is greater than its contract count 1");
                assert_eq!(e.to_string(), why);
                assert_eq!(chain.dump(), before);
            }
            Ok(_) => assert!(!refused, "{results} results, optimization {optimization}: applied"),
        }
    }
}

/// A transaction is charged in the trial what it is charged when the block is applied,
/// from the block's bytes: whatever results its sender wrote, and with a field java
/// does not know in what is signed.
#[test]
fn a_candidate_is_measured_in_the_trial_as_in_the_block() {
    const MAX: usize = 500 * 1024;
    let trial = |vm: i64, optimized: i64, clear: Option<usize>| {
        let chain = Chain::new(1_000_000_000);
        chain.dyn_props().put_long(b"ALLOW_CREATION_OF_CONTRACTS", vm);
        chain.dyn_props().put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
        let mut tx = transfer(1);
        let raw = tx.raw_data.as_mut().unwrap();
        let mut signature = Vec::new();
        let mut bytes_with = |memo: usize| {
            raw.data = vec![b'm'; memo];
            let raw_data = [raw.encode_to_vec(), hex!("a00103").to_vec()].concat();
            let id = tron_crypto::hash::sha256(&raw_data);
            signature = tron_crypto::signature::RecoverableSignature::sign_prehash(&ALICE_PRIV, &id).unwrap().to_bytes().to_vec();
            raw_data
        };
        let framed = |raw_data: &[u8]| {
            let mut out = Vec::new();
            tron_proto::wire::put_bytes(&mut out, 1, raw_data);
            tron_proto::wire::put_bytes(&mut out, 2, &[0; 65]);
            out.len()
        };
        let mut raw_data = bytes_with(0);
        if let Some(clear) = clear {
            // The lengths of a long memo and of the raw data take three bytes each.
            let more = clear - framed(&bytes_with(100_000));
            raw_data = bytes_with(100_000 + more);
        }
        let size = framed(&raw_data) as i64;
        tx.signature = vec![signature];
        let amounts = [("ENERGY".to_owned(), 0)].into();
        tx.ret = vec![tron_proto::transaction::Result { fee: 7, cancel_unfreeze_v2_amount: amounts, ..Default::default() }];
        let candidate = tron_executor::Candidate { tx: &tx, raw_data: &raw_data, tx_id: tron_crypto::hash::sha256(&raw_data) };
        let selection =
            tron_executor::select_candidates(&chain.state, &draft(), &[candidate], limits(), &Default::default(), &pass)
                .unwrap();
        (chain, size, selection)
    };
    for (vm, optimized) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        for clear in [None, Some(MAX - 128)] {
            let (chain, size, selection) = trial(vm, optimized, clear);
            assert_eq!(selection.kept, [0], "{:?}", selection.dropped);
            let mut bytes = Vec::new();
            tron_proto::wire::put_bytes(&mut bytes, 1, &selection.bytes[0]);
            let wire = tron_types::tx_wire_infos_from_block_bytes(&bytes).unwrap();
            let config = tron_executor::ExecConfig { verify_tx_trie: false, ..Default::default() };
            let made = block(selection.transactions.clone(), Vec::new());
            let report =
                tron_executor::execute_block_with_config_and_wire(&chain.state, &made, None, &config, Some(&wire)).unwrap();
            let paid = |result: &tron_executor::TxResult| {
                assert!(result.outcome.is_success(), "{:?}", result.outcome);
                (result.receipt.net_usage, result.receipt.net_fee)
            };
            let charged = size + if vm == 1 { 64 } else { 0 };
            let expected = if clear.is_none() { (charged, 0) } else { (0, charged * 10) };
            assert_eq!(paid(&selection.results[0]), expected, "tried, VM: {vm}, 88: {optimized}");
            assert_eq!(paid(&report.tx_results[0]), expected, "applied, VM: {vm}, 88: {optimized}");
        }
        let (_, _, selection) = trial(vm, optimized, Some(MAX - 127));
        let refused = matches!(selection.dropped[..], [(0, Dropped::Outcome(TxOutcome::TooBig { .. }))]);
        assert_eq!(refused, optimized == 1, "{:?}", selection.dropped);
    }
}
