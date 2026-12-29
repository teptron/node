//! What the producer puts in its block: each candidate tried
//! in its turn on the state the accepted prefix leaves; what the block would
//! fail let go from the pool unmarked, what it took marked as included, what
//! it did not reach left; a trial that fails decides nothing.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use hex_literal::hex;
use prost::Message as _;
use tron_chainbase::{
    AccountStore, BlockIndexStore, BlockStore, BlockUndoStore, DynamicPropertiesStore, KvBackend, KvError,
    MemBackend, WitnessScheduleStore, WitnessStore, WriteOp,
};
use tron_crypto::address::Address;
use tron_executor::StateBackends;
use tron_node::{SrIdentity, SrRuntime, WitnessConfig};
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::{Contract as TxContract, Raw as TxRaw};
use tron_proto::{block_header::Raw as BlockHeaderRaw, Account, Block, BlockHeader, Transaction, TransferContract, Witness};

const ALICE_PRIV: [u8; 32] = hex!("1234567890123456789012345678901234567890123456789012345678901234");
const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const BOB: [u8; 21] = hex!("41a614f803b6fd780986a42c78ec9c7f77e6ded13c");

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

/// The accounts store, failing its reads once told to.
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

/// A store that keeps the keys it was asked for.
#[derive(Default)]
struct Counted {
    inner: MemBackend,
    asked: std::sync::Mutex<Vec<Vec<u8>>>,
}
impl Counted {
    /// How many keys that are no id of a transaction were asked for since the last time.
    fn reads(&self) -> usize {
        self.asked.lock().unwrap().drain(..).filter(|key| key.len() != 32).count()
    }
}
impl KvBackend for Counted {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.asked.lock().unwrap().push(key.to_vec());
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
}

fn candidate_of<'a>(tx: &'a Transaction, raw_data: &'a [u8]) -> tron_executor::Candidate<'a> {
    tron_executor::Candidate { tx, raw_data, tx_id: tron_crypto::hash::sha256(raw_data) }
}

/// A producer that owns every slot, on head 1, with ALICE funded.
struct Producer {
    state: StateBackends,
    accounts: Arc<Failing>,
    /// Which transactions the chain has.
    trans: Arc<Counted>,
    blocks: Arc<dyn KvBackend>,
    runtime: SrRuntime,
    pool: Arc<tron_mempool::TxMempool>,
    head: [u8; 32],
}
impl Producer {
    fn new(balance: i64, users: &[[u8; 21]]) -> Self {
        let accounts = Arc::new(Failing { inner: MemBackend::new(), fail: AtomicBool::new(false) });
        let (blocks, schedule, index) = (mem(), mem(), mem());
        let trans = Arc::new(Counted::default());
        let chain = tron_chainbase::ChainTransactions::new(trans.clone(), blocks.clone(), index.clone());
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
            chain: Some(chain.clone()),
            block_index: Some(index),
            witness_schedule: Some(schedule.clone()),
            reward_vi: None,
            account_asset: None,
        };
        WitnessStore::new(state.witnesses.clone())
            .put(&Address::from_raw(ALICE), &Witness { address: ALICE.to_vec(), vote_count: 100, ..Default::default() })
            .unwrap();
        let put = |address: [u8; 21], balance: i64| {
            AccountStore::new(state.accounts.clone())
                .put(&Address::from_raw(address), &Account { address: address.to_vec(), balance, ..Default::default() })
                .unwrap();
        };
        put(ALICE, balance);
        put(BOB, 0);
        for user in users {
            put(*user, balance);
        }
        // Block 1, as the chain has it.
        let mut block = Block {
            block_header: Some(BlockHeader {
                raw_data: Some(BlockHeaderRaw {
                    number: 1,
                    parent_hash: vec![0u8; 32],
                    timestamp: 1_700_000_000_000,
                    tx_trie_root: tron_types::calc_tx_trie_root(&[]).map(|h| h.to_vec()).unwrap_or_default(),
                    witness_address: ALICE.to_vec(),
                    version: 28,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            transactions: Vec::new(),
        };
        tron_types::sign_block(&mut block, &ALICE_PRIV).unwrap();
        let id = tron_types::block_id_from_block(&block).unwrap();
        BlockStore::new(blocks.clone()).put(&id, &block).unwrap();
        let index = BlockIndexStore::new(state.block_index.clone().unwrap());
        index.put(&tron_types::BlockId::from_raw([0; 32])).unwrap();
        index.put(&id).unwrap();
        tron_executor::execute_block(&state, &block, None).unwrap();
        chain.record(&id, &tron_types::BlockId::from_raw([0; 32]), 1_700_000_000_000, &[]).unwrap();
        let khaos = Arc::new(tron_consensus::KhaosDb::new());
        khaos.start(block).unwrap();
        WitnessScheduleStore::new(schedule.clone()).save_active(&[Address::from_raw(ALICE)]).unwrap();
        // A slot past the head is due.
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        dp.save_latest_solidified_block_num(0);
        let now = now_ms();
        dp.save_latest_block_header_timestamp(now - 10_000);
        dp.save_genesis_block_timestamp(now - 1_000_000_000);
        let identity =
            SrIdentity::from_config(&WitnessConfig { key_hex: Some(hex::encode(ALICE_PRIV)), ..Default::default() }).unwrap();
        let pool = Arc::new(tron_mempool::TxMempool::new(tron_mempool::MempoolConfig {
            per_sender_cap: 10_000,
            ..Default::default()
        }));
        let runtime = SrRuntime::new(
            state.clone(),
            blocks.clone(),
            schedule,
            khaos,
            BlockUndoStore::new(mem()),
            pool.clone(),
            identity,
            5_000,
        );
        Self { trans, state, accounts, blocks, runtime, pool, head: *id.as_bytes() }
    }
    /// `owner` sends BOB `amount`, signed by `key`, made on block 1.
    fn transfer(&self, owner: [u8; 21], key: &[u8; 32], amount: i64) -> Transaction {
        let value = TransferContract { owner_address: owner.to_vec(), to_address: BOB.to_vec(), amount }.encode_to_vec();
        let now = now_ms();
        let mut tx = Transaction {
            raw_data: Some(TxRaw {
                ref_block_bytes: vec![0, 1],
                ref_block_hash: self.head[8..16].to_vec(),
                contract: vec![TxContract {
                    r#type: ContractType::TransferContract as i32,
                    parameter: Some(prost_types::Any {
                        type_url: "type.googleapis.com/protocol.TransferContract".into(),
                        value,
                    }),
                    ..Default::default()
                }],
                timestamp: now,
                expiration: now + 60_000,
                ..Default::default()
            }),
            ..Default::default()
        };
        tron_types::sign_transaction(&mut tx, key).unwrap();
        tx
    }
    /// Into the pool, one after another in time: the order they came.
    fn submit(&self, tx: &Transaction) -> [u8; 32] {
        std::thread::sleep(std::time::Duration::from_millis(2));
        self.pool.submit(&tx.encode_to_vec()).expect("submit")
    }
    fn balance(&self, address: [u8; 21]) -> i64 {
        AccountStore::new(self.state.accounts.clone()).get(&Address::from_raw(address)).unwrap().unwrap().balance
    }
    fn head_number(&self) -> Option<i64> {
        DynamicPropertiesStore::new(self.state.dyn_props.clone()).latest_block_header_number()
    }
    fn produce(&self) -> Block {
        let notice = self.runtime.try_produce_for_test(i64::MIN).expect("produce").expect("a block");
        BlockStore::new(self.blocks.clone()).get(&notice.block_id).unwrap()
    }
    fn dump(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut all = self.state.accounts.scan_all().unwrap();
        all.extend(self.state.dyn_props.scan_all().unwrap());
        all
    }
}

/// Two spends that each pass alone and together exceed the balance, a
/// third that fits after the second is let go: the block takes the first
/// and the third; the second leaves the pool unmarked — sent again once the
/// balance allows, it is taken (no false DUP_TRANSACTION_ERROR) — the two
/// taken are marked as included. The balances are those of the block.
#[tokio::test]
async fn the_block_takes_what_applies_and_lets_go_the_rest_unmarked() {
    let producer = Producer::new(10_000_000, &[]);
    let (first, second, third) = (
        producer.transfer(ALICE, &ALICE_PRIV, 6_000_000),
        producer.transfer(ALICE, &ALICE_PRIV, 6_000_001),
        producer.transfer(ALICE, &ALICE_PRIV, 1_000_000),
    );
    let ids = [producer.submit(&first), producer.submit(&second), producer.submit(&third)];
    let block = producer.produce();
    assert_eq!(block.transactions, vec![first, third]);
    assert_eq!(producer.pool.pending_count(), 0);
    assert!(producer.pool.is_recently_included(&ids[0]) && producer.pool.is_recently_included(&ids[2]));
    assert!(!producer.pool.is_recently_included(&ids[1]), "the one let go is not marked as included");
    assert_eq!(producer.balance(BOB), 7_000_000);
    // What the block moved, less any bandwidth it paid (free net may cover it).
    assert!(producer.balance(ALICE) <= 3_000_000);

    // Once the balance allows, the same transaction is taken.
    AccountStore::new(producer.state.accounts.clone())
        .put(&Address::from_raw(ALICE), &Account { address: ALICE.to_vec(), balance: 100_000_000, ..Default::default() })
        .unwrap();
    assert_eq!(producer.submit(&second), ids[1], "admitted again, no duplicate");
    let dp = DynamicPropertiesStore::new(producer.state.dyn_props.clone());
    dp.save_latest_block_header_timestamp(now_ms() - 10_000);
    let next = producer.produce();
    assert_eq!(next.transactions, vec![second]);
}

/// On a chain with contracts every transaction of the block says how it
/// ended, as in java's blocks (`Manager.processTransaction`): a java node
/// refuses a contract call that does not. What a sender wrote in its place is
/// put aside, and the root in the header is that of what the block carries.
#[tokio::test]
async fn every_transaction_of_the_block_says_how_it_ended() {
    use tron_proto::transaction::result::ContractResult;
    use tron_proto::transaction::Result as TxResult;
    let producer = Producer::new(10_000_000, &[]);
    DynamicPropertiesStore::new(producer.state.dyn_props.clone()).put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
    let first = producer.transfer(ALICE, &ALICE_PRIV, 1);
    let mut second = producer.transfer(ALICE, &ALICE_PRIV, 2);
    second.ret = vec![TxResult { fee: 7, contract_ret: ContractResult::OutOfTime as i32, ..Default::default() }];
    producer.submit(&first);
    producer.submit(&second);
    let block = producer.produce();
    let success = vec![TxResult { contract_ret: ContractResult::Success as i32, ..Default::default() }];
    let expected = [first, second].map(|tx| Transaction { ret: success.clone(), ..tx });
    assert_eq!(block.transactions, expected);
    let raw = block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap();
    assert_eq!(raw.tx_trie_root, tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec());
    assert_eq!(producer.pool.pending_count(), 0);
    assert_eq!(producer.balance(BOB), 3);
}

/// A call in its own block that ran out of time is not run again when the block is
/// applied, and its receipt says so (java `VMActuator.execute`, `generatedByMyself`).
#[tokio::test]
async fn the_receipt_of_a_call_out_of_time_in_an_own_block() {
    use tron_proto::transaction::result::ContractResult;
    let mut producer = Producer::new(10_000_000, &[]);
    let results = mem();
    let hook = Arc::new(tron_node::index_hook::IndexHook::new(results.clone()));
    producer.runtime = producer.runtime.with_index_hook(hook);
    let settings = DynamicPropertiesStore::new(producer.state.dyn_props.clone());
    settings.put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
    settings.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    settings.save_fork_stats(tron_chainbase::fork::VERSION_4_8_2_2, &[1; 27]);
    let create = tron_proto::CreateSmartContract {
        owner_address: ALICE.to_vec(),
        new_contract: Some(tron_proto::SmartContract {
            origin_address: ALICE.to_vec(),
            // RETURN(0, 1): a runtime of one STOP.
            bytecode: vec![0x60, 1, 0x60, 0, 0xf3],
            origin_energy_limit: 10_000,
            code_hash: vec![1; 32],
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut tx = producer.transfer(ALICE, &ALICE_PRIV, 1);
    let raw = tx.raw_data.as_mut().unwrap();
    raw.fee_limit = 1_000_000;
    raw.contract[0].r#type = ContractType::CreateSmartContract as i32;
    raw.contract[0].parameter = Some(prost_types::Any {
        type_url: "type.googleapis.com/protocol.CreateSmartContract".into(),
        value: create.encode_to_vec(),
    });
    tx.signature.clear();
    tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
    producer.submit(&tx);
    let block = producer.produce();
    assert_eq!(block.transactions.len(), 1);
    assert_eq!(block.transactions[0].ret[0].contract_ret, ContractResult::OutOfTime as i32);
    let infos = tron_chainbase::TransactionRetStore::new(results).get(2).unwrap().expect("the block's results");
    let info = &infos.transactioninfo[0];
    assert_eq!(String::from_utf8_lossy(&info.res_message), "Already Time Out");
    let receipt = info.receipt.as_ref().unwrap();
    assert_eq!((receipt.result, receipt.energy_usage_total), (ContractResult::OutOfTime as i32, 10_000));
}

/// The final block follows from the producer's own blocks too: alone in the
/// schedule it has made every one of them, so each is final at once. No vote
/// of PBFT is needed for it.
#[tokio::test]
async fn the_final_block_follows_the_blocks_this_node_makes() {
    let producer = Producer::new(10_000_000, &[]);
    producer.produce();
    let dp = DynamicPropertiesStore::new(producer.state.dyn_props.clone());
    assert_eq!((dp.latest_block_header_number(), dp.latest_solidified_block_num()), (Some(2), Some(2)));
}

/// A transaction made on another chain (its TAPOS names another block) is
/// let go by the producer's gate, and the block is made without it.
#[tokio::test]
async fn a_transaction_of_another_chain_is_let_go() {
    let producer = Producer::new(10_000_000, &[]);
    let mut elsewhere = producer.transfer(ALICE, &ALICE_PRIV, 1);
    elsewhere.raw_data.as_mut().unwrap().ref_block_hash = vec![9u8; 8];
    elsewhere.signature.clear();
    tron_types::sign_transaction(&mut elsewhere, &ALICE_PRIV).unwrap();
    let here = producer.transfer(ALICE, &ALICE_PRIV, 2);
    let (a, _) = (producer.submit(&elsewhere), producer.submit(&here));
    let block = producer.produce();
    assert_eq!(block.transactions, vec![here]);
    assert!(producer.pool.get(&a).is_none() && !producer.pool.is_recently_included(&a));
}

/// The producer puts no swap on an exchange into its block until proposal 98,
/// though it would apply (java `Manager.generateBlock`); from then on it does.
#[tokio::test]
async fn a_swap_goes_into_a_block_only_with_the_proposal() {
    for proposal in [0, 1] {
        let producer = Producer::new(10_000_000, &[]);
        let dp = DynamicPropertiesStore::new(producer.state.dyn_props.clone());
        dp.put_long(b" ALLOW_SAME_TOKEN_NAME", 1);
        dp.put_long(b"ALLOW_HARDEN_EXCHANGE_CALCULATION", proposal);
        tron_chainbase::ExchangeV2Store::new(producer.state.exchange_v2.clone())
            .put(
                1,
                &tron_proto::Exchange {
                    exchange_id: 1,
                    creator_address: BOB.to_vec(),
                    first_token_id: b"_".to_vec(),
                    first_token_balance: 1_000_000,
                    second_token_id: b"1000001".to_vec(),
                    second_token_balance: 1_000_000,
                    ..Default::default()
                },
            )
            .unwrap();
        let mut swap = producer.transfer(ALICE, &ALICE_PRIV, 1);
        swap.signature.clear();
        swap.raw_data.as_mut().unwrap().contract = vec![TxContract {
            r#type: ContractType::ExchangeTransactionContract as i32,
            parameter: Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.ExchangeTransactionContract".into(),
                value: tron_proto::ExchangeTransactionContract {
                    owner_address: ALICE.to_vec(),
                    exchange_id: 1,
                    token_id: b"_".to_vec(),
                    quant: 1_000,
                    expected: 1,
                }
                .encode_to_vec(),
            }),
            ..Default::default()
        }];
        tron_types::sign_transaction(&mut swap, &ALICE_PRIV).unwrap();
        let after = producer.transfer(ALICE, &ALICE_PRIV, 2);
        producer.submit(&swap);
        producer.submit(&after);
        let block = producer.produce();
        assert_eq!(block.transactions, if proposal == 1 { vec![swap, after] } else { vec![after] }, "proposal {proposal}");
        assert_eq!(producer.pool.pending_count(), 0);
    }
}

/// A trial that fails (a store unreadable) decides nothing: no block, the
/// head, the state and the pool as they were.
#[tokio::test]
async fn a_failed_trial_leaves_head_state_and_pool_as_they_were() {
    let producer = Producer::new(10_000_000, &[]);
    // Block 1 is final, which the producer writes before it makes a block.
    DynamicPropertiesStore::new(producer.state.dyn_props.clone()).put_long(b"LATEST_SOLIDIFIED_BLOCK_NUM", 1);
    producer.submit(&producer.transfer(ALICE, &ALICE_PRIV, 1));
    producer.submit(&producer.transfer(ALICE, &ALICE_PRIV, 2));
    let before = producer.dump();
    producer.accounts.fail.store(true, Ordering::SeqCst);
    let failed = producer.runtime.try_produce_for_test(i64::MIN);
    producer.accounts.fail.store(false, Ordering::SeqCst);
    assert!(failed.is_err(), "{:?}", failed.map(|n| n.map(|n| n.block_num)));
    assert_eq!(producer.head_number(), Some(1));
    assert_eq!(producer.dump(), before);
    assert_eq!(producer.pool.pending_count(), 2);
}

/// An account row that does not decode is the store failing, not the owner
/// missing: no block, the head and the pool as they were; with the row
/// restored the same candidate is taken.
#[tokio::test]
async fn an_unreadable_account_fails_the_trial_and_once_restored_the_candidate_is_taken() {
    let producer = Producer::new(10_000_000, &[]);
    let tx = producer.transfer(ALICE, &ALICE_PRIV, 1_000_000);
    let id = producer.submit(&tx);
    let good = producer.state.accounts.get(&ALICE).unwrap().unwrap();
    producer.state.accounts.put(&ALICE, &[0xff]).unwrap();
    let failed = producer.runtime.try_produce_for_test(i64::MIN);
    assert!(failed.is_err(), "{:?}", failed.map(|n| n.map(|n| n.block_num)));
    assert_eq!(producer.head_number(), Some(1));
    assert_eq!(producer.pool.pending_ids(), vec![id]);
    producer.state.accounts.put(&ALICE, &good).unwrap();
    assert_eq!(producer.produce().transactions, vec![tx]);
}

/// The next slot begins at `slot_start`: the head one slot before it, on
/// the genesis grid, not a maintenance block (no skipped slots).
fn slot_begins_at(producer: &Producer, slot_start: i64) {
    let dp = DynamicPropertiesStore::new(producer.state.dyn_props.clone());
    let head = slot_start - 3_000;
    dp.save_latest_block_header_timestamp(head);
    dp.save_genesis_block_timestamp(head - 3_000 * 100_000);
    dp.save_state_flag(0);
}

/// The share for selection is counted from when the attempt began, before
/// it waited for the writer fence. An attempt begun 1 s into its slot (half
/// a second of the share left) that then waited a second begins no
/// candidate: the block is made empty, the queue stays whole and unmarked.
/// Counted from after the wait, the half second would still be ahead. The
/// next attempt takes the candidate.
#[tokio::test]
async fn an_attempt_that_waited_past_its_share_begins_no_candidate() {
    let producer = Producer::new(10_000_000, &[]);
    let tx = producer.transfer(ALICE, &ALICE_PRIV, 1_000_000);
    let id = producer.submit(&tx);
    let started = Instant::now().checked_sub(std::time::Duration::from_secs(1)).expect("a monotonic clock 1 s old");
    // The attempt's clock reads now - 1 s; its slot began 1 s before that.
    slot_begins_at(&producer, now_ms() - 2_000);
    let notice = producer.runtime.try_produce_started_for_test(i64::MIN, started).expect("produce").expect("a block");
    let block = BlockStore::new(producer.blocks.clone()).get(&notice.block_id).unwrap();
    assert!(block.transactions.is_empty(), "{} taken past the share", block.transactions.len());
    assert_eq!(producer.pool.pending_ids(), vec![id], "left in the pool");
    assert!(!producer.pool.is_recently_included(&id));

    // A slot just begun: the whole share ahead.
    slot_begins_at(&producer, now_ms() - 100);
    assert_eq!(producer.produce().transactions, vec![tx]);
}

/// A measure, for the slot: a typical batch — 1000 transfers of 200
/// senders — tried and the block made and applied. The trial must leave
/// nothing behind it did not decide on; the times are told.
#[tokio::test]
async fn a_measure_of_selection_and_production_against_the_slot() {
    let keys: Vec<([u8; 32], [u8; 21])> = (1..=200u8).map(keypair).collect();
    let addresses: Vec<[u8; 21]> = keys.iter().map(|(_, a)| *a).collect();
    let producer = Producer::new(1_000_000_000, &addresses);
    let mut candidates = Vec::new();
    for round in 0..5 {
        for (secret, address) in &keys {
            candidates.push(producer.transfer(*address, secret, 1_000 + round));
        }
    }
    for tx in &candidates {
        producer.pool.submit(&tx.encode_to_vec()).expect("submit");
    }
    // The trial alone, on the same state, before the block is made.
    let draft = tron_executor::BlockDraft {
        parent: tron_types::BlockId::from_raw(producer.head),
        number: 2,
        timestamp_ms: now_ms(),
        witness_address: ALICE.to_vec(),
        version: 28,
    };
    let limits = tron_executor::SelectionLimits {
        max_transactions: 5_000,
        max_pq_transactions: 5_000,
        empty_block_size: 200,
        deadline: None,
    };
    let started = Instant::now();
    let selection = tron_executor::select_transactions(
        &producer.state,
        &draft,
        &candidates,
        limits,
        &Default::default(),
        &|_| tron_executor::Gate::Pass,
    )
    .unwrap();
    let trial = started.elapsed();
    assert_eq!(selection.kept.len(), candidates.len(), "{:?}", selection.dropped.first());
    let started = Instant::now();
    let block = producer.produce();
    let production = started.elapsed();
    eprintln!(
        "selection of {} transfers: {trial:?} (trial's own {:?}); whole production with selection: {production:?}, {} in the block, {} left; slot 3 s, selection share 1.5 s",
        candidates.len(),
        selection.elapsed,
        block.transactions.len(),
        producer.pool.pending_count(),
    );
    assert_eq!(block.transactions.len() + producer.pool.pending_count(), candidates.len(), "taken or left, none lost");
    // The same production with nothing to take, for what is not selection.
    DynamicPropertiesStore::new(producer.state.dyn_props.clone()).save_latest_block_header_timestamp(now_ms() - 10_000);
    let started = Instant::now();
    let empty = producer.produce();
    eprintln!("production of an empty block: {:?} ({} transactions)", started.elapsed(), empty.transactions.len());
}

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

/// A transaction with a field nobody knows in its signed part goes into a block
/// as it came: the block is stored and sent in the same bytes, the root in its
/// header is theirs, and the transaction has its own id in it. A java node takes
/// the root and the id of those bytes and would refuse any other block.
#[tokio::test]
async fn a_block_carries_the_unknown_fields_of_a_transaction() {
    let producer = Producer::new(1_000_000_000, &[]);
    let framed = |number: u8, content: &[u8]| {
        let mut out = vec![number << 3 | 2];
        prost::encoding::encode_varint(content.len() as u64, &mut out);
        out.extend_from_slice(content);
        out
    };
    let raw_data = {
        let plain = producer.transfer(ALICE, &ALICE_PRIV, 1_000).raw_data.unwrap();
        // The unknown field 20, 64 bytes.
        [plain.encode_to_vec(), vec![0xa2, 0x01, 64], vec![0x55; 64]].concat()
    };
    let id = tron_crypto::hash::sha256(&raw_data);
    let signature = tron_crypto::signature::RecoverableSignature::sign_prehash(&ALICE_PRIV, &id).unwrap();
    let tx = [framed(1, &raw_data), framed(2, &signature.to_bytes())].concat();
    assert_eq!(producer.pool.submit(&tx), Ok(id));

    let notice = producer.runtime.try_produce_for_test(i64::MIN).expect("produce").expect("a block");
    let block = Block::decode(notice.encoded.as_slice()).unwrap();
    let spans = tron_types::tx_spans_from_block_bytes(&notice.encoded).unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0], tx, "the transaction in the block");
    tron_types::verify_tx_trie_root_raw(&block, &notice.encoded).expect("the root of the bytes that are sent");
    let store = BlockStore::new(producer.blocks.clone());
    assert_eq!(store.get_raw(&notice.block_id).unwrap(), notice.encoded);
    assert_eq!(store.tx_ids_for(&notice.block_id, &block), vec![id]);

    // Applied under its own id, or ALICE would not be the one who signed; and
    // charged for all of its bytes.
    assert_eq!(producer.balance(BOB), 1_000);
    let alice = AccountStore::new(producer.state.accounts.clone()).get(&Address::from_raw(ALICE)).unwrap().unwrap();
    assert_eq!(alice.free_net_usage, tx.len() as i64);
    assert!(producer.pool.get(&id).is_none());
    assert!(producer.pool.is_recently_included(&id));
}

/// A transaction that prost refuses and java reads, with such a field in its
/// contract's parameter too: the pool takes it, the producer puts it into a block
/// in java's bytes, and a follower applies that block.
#[tokio::test]
async fn a_transaction_in_an_encoding_of_its_own_goes_through_pool_and_block_to_a_follower() {
    let field = |number: u8, content: &[u8]| {
        let mut out = vec![number << 3 | 2];
        prost::encoding::encode_varint(content.len() as u64, &mut out);
        [out, content.to_vec()].concat()
    };
    // Field 1 as a number, where java knows bytes.
    let odd = hex!("0807");
    let producer = Producer::new(1_000_000_000, &[]);
    let follower = Producer::new(1_000_000_000, &[]);
    let mut raw = producer.transfer(ALICE, &ALICE_PRIV, 1_000).raw_data.unwrap();
    let parameter = raw.contract[0].parameter.as_mut().unwrap();
    parameter.value = [&odd[..], &parameter.value].concat();
    let raw = raw.encode_to_vec();
    let signed = [&raw[..], &odd].concat();
    let id = tron_crypto::hash::sha256(&signed);
    let signature = tron_crypto::signature::RecoverableSignature::sign_prehash(&ALICE_PRIV, &id).unwrap().to_bytes();
    let sent = [field(2, &signature), field(1, &[&odd[..], &raw].concat())].concat();
    let kept = [field(1, &signed), field(2, &signature)].concat();
    assert!(Transaction::decode(sent.as_slice()).is_err(), "prost takes it: no test of anything");
    assert_eq!(producer.pool.submit(&sent), Ok(id));

    let notice = producer.runtime.try_produce_for_test(i64::MIN).expect("produce").expect("a block");
    assert_eq!(tron_types::tx_spans_from_block_bytes(&notice.encoded).unwrap(), [kept.as_slice()]);
    assert_eq!(producer.balance(BOB), 1_000);

    let (block, other) = tron_types::wire::receive_block(&notice.encoded, false).expect("a block");
    assert_eq!(other, None, "in java's bytes already");
    tron_types::verify_tx_trie_root_raw(&block, &notice.encoded).expect("the root");
    let wire = tron_types::tx_wire_infos_from_block_bytes(&notice.encoded);
    let report = tron_executor::execute_block_with_config_and_wire(
        &follower.state,
        &block,
        Some(tron_types::BlockId::from_raw(follower.head)),
        &tron_executor::ExecConfig { verify_tx_trie: false, ..Default::default() },
        wire.as_deref(),
    )
    .expect("applied by a follower");
    assert_eq!(report.tx_results[0].tx_id, id);
    assert_eq!(follower.balance(BOB), 1_000);
}

/// A producer that was started anew knows nothing of the blocks before: the same signed
/// bytes come again before they expire. They are in no second block, and nobody pays
/// twice.
#[tokio::test]
async fn a_block_takes_none_that_the_chain_has() {
    let producer = Producer::new(100_000_000, &[]);
    let paid = producer.transfer(ALICE, &ALICE_PRIV, 1_000_000);
    let id = producer.submit(&paid);
    assert_eq!(producer.produce().transactions, vec![paid.clone()]);
    let after_the_first = (producer.balance(ALICE), producer.balance(BOB));

    producer.pool.forget_included(&id);
    let answer = producer.pool.submit(&paid.encode_to_vec());
    DynamicPropertiesStore::new(producer.state.dyn_props.clone()).save_latest_block_header_timestamp(now_ms() - 10_000);
    let next = producer.produce();
    let after = (producer.balance(ALICE), producer.balance(BOB));
    assert!(
        next.transactions.is_empty() && after == after_the_first,
        "admitted: {answer:?}; in the next block: {}; ALICE and BOB had {after_the_first:?}, have {after:?}",
        next.transactions.len()
    );
}

/// If the chain cannot be asked no block is made, and the transaction stays where it is.
#[tokio::test]
async fn no_block_is_made_while_the_chain_cannot_be_asked() {
    let producer = Producer::new(100_000_000, &[]);
    let paid = producer.transfer(ALICE, &ALICE_PRIV, 1_000_000);
    let id = producer.submit(&paid);
    producer.produce();
    producer.pool.forget_included(&id);
    producer.pool.submit(&paid.encode_to_vec()).unwrap();
    DynamicPropertiesStore::new(producer.state.dyn_props.clone()).save_latest_block_header_timestamp(now_ms() - 10_000);

    let index = BlockIndexStore::new(producer.state.block_index.clone().unwrap());
    let name = index.get(2).unwrap();
    index.delete(2).unwrap();
    // The gate says so itself: without it the block would be made and only then refused.
    let signed = paid.raw_data.as_ref().unwrap().encode_to_vec();
    let gate = || {
        tron_node::sr_runtime::ProducerGate::new(&producer.state, 2).ask(&candidate_of(&paid, &signed))
    };
    assert!(matches!(gate(), tron_executor::Gate::Fault(_)));
    assert!(producer.runtime.try_produce_for_test(i64::MIN).is_err());
    assert_eq!((producer.head_number(), producer.pool.pending_count()), (Some(2), 1));

    index.put(&name).unwrap();
    assert!(matches!(gate(), tron_executor::Gate::Refuse(_)));
    assert!(producer.produce().transactions.is_empty());
    assert_eq!(producer.pool.pending_count(), 0);
}

/// What is the same for all candidates is read for the first one that comes so far, and for none
/// if none does.
#[tokio::test]
async fn the_gate_reads_the_last_block_once_for_all_candidates() {
    let producer = Producer::new(100_000_000, &[]);
    let paid = producer.transfer(ALICE, &ALICE_PRIV, 1_000);
    producer.submit(&paid);
    producer.produce();
    let properties = Arc::new(Counted::default());
    for (key, value) in producer.state.dyn_props.scan_all().unwrap() {
        properties.put(&key, &value).unwrap();
    }
    let state = StateBackends { dyn_props: properties.clone(), ..producer.state.clone() };
    let ask = |transactions: &[Transaction]| {
        (properties.reads(), producer.trans.reads());
        let gate = tron_node::sr_runtime::ProducerGate::new(&state, 2);
        let told: Vec<_> = transactions
            .iter()
            .map(|tx| {
                let raw_data = tx.raw_data.as_ref().unwrap().encode_to_vec();
                match gate.ask(&candidate_of(tx, &raw_data)) {
                    tron_executor::Gate::Pass => "pass".to_owned(),
                    tron_executor::Gate::Refuse(why) => why,
                    tron_executor::Gate::Fault(why) => panic!("{why}"),
                }
            })
            .collect();
        (told, properties.reads(), producer.trans.reads())
    };
    let mut seven: Vec<_> = (2..=8).map(|amount| producer.transfer(ALICE, &ALICE_PRIV, amount)).collect();
    seven[3] = paid;
    let (one, seven) = (ask(&seven[..1]), ask(&seven));
    assert_eq!((&one.0[..], one.2), (&["pass".to_owned()][..], 1));
    assert!(one.1 > 0);
    assert_eq!((seven.1, seven.2), (one.1, one.2), "reads of the settings and of the mark");
    let right = ["pass", "pass", "pass", "Dup transaction.", "pass", "pass", "pass"];
    assert_eq!(seven.0, right);

    let mut empty = producer.transfer(ALICE, &ALICE_PRIV, 9);
    empty.raw_data.as_mut().unwrap().contract.clear();
    for refused in [vec![], vec![empty; 3]] {
        let (told, settings, mark) = ask(&refused);
        assert_eq!((told.len(), settings, mark), (refused.len(), 0, 0));
    }
    let mut swap = producer.transfer(ALICE, &ALICE_PRIV, 10);
    swap.raw_data.as_mut().unwrap().contract[0].r#type = ContractType::ExchangeTransactionContract as i32;
    let (told, settings, mark) = ask(&vec![swap; 3]);
    assert_eq!((told, settings, mark), (vec![tron_executor::SWAP_REFUSED.to_owned(); 3], 1, 0));
}

/// The same of a producer that makes its blocks.
#[tokio::test]
async fn a_block_of_many_reads_the_mark_as_often_as_one_of_one() {
    let producer = Producer::new(100_000_000, &[]);
    let marks = |amounts: std::ops::RangeInclusive<i64>| {
        for amount in amounts.clone() {
            producer.submit(&producer.transfer(ALICE, &ALICE_PRIV, amount));
        }
        producer.trans.reads();
        assert_eq!(producer.produce().transactions.len(), amounts.count());
        DynamicPropertiesStore::new(producer.state.dyn_props.clone()).save_latest_block_header_timestamp(now_ms() - 10_000);
        producer.trans.reads()
    };
    let one = marks(1..=1);
    assert!(one > 0);
    assert_eq!(marks(2..=8), one);
}
