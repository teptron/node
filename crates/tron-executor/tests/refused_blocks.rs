//! A block with a transaction that may not be in it. java refuses the whole block (`Manager.processBlock`,
//! `processTransaction`), whatever stands beside that transaction and whatever the block says of its
//! result: nothing of the block is written, and the right block of that height is taken after it.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use prost::Message;
use prost_types::Any;
use tron_chainbase::{
    AccountStore, BlockUndoStore, CheckPointV2, CodeStore, DynamicPropertiesStore, KvBackend, MemBackend,
};
use tron_crypto::address::Address;
use tron_executor::select::{select_transactions, BlockDraft, Dropped, Gate, SelectionLimits};
use tron_executor::{
    execute_block_with_config, execute_block_with_undo_checkpoint_and_config, ApplyPipeline, BlockExecError,
    BlockExecutionReport, ExecConfig, StateBackends, TxOutcome,
};
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::result::ContractResult;
use tron_proto::transaction::{Contract as TxContract, Raw as TxRaw};
use tron_proto::{block_header, Account, AccountType, Block, BlockHeader, Transaction, TransferContract, TriggerSmartContract};
use tron_types::{calc_tx_trie_root, BlockId};

/// The time of the last block.
const NOW: i64 = 1_700_000_000_000;
const DAY: i64 = 86_400_000;
const MAX_SIZE: usize = 500 * 1024;
const MONEY: i64 = 1_000_000_000_000;

const CALLER: [u8; 32] = [7; 32];
/// Has no account.
const NOBODY: [u8; 32] = [8; 32];
const RECEIVER: u8 = 0xb0;
/// Reverts whatever it is called with.
const REVERTER: u8 = 0xc1;

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn address(byte: u8) -> [u8; 21] {
    let mut address = [byte; 21];
    address[0] = 0x41;
    address
}

fn address_of(key: &[u8; 32]) -> [u8; 21] {
    let public = tron_crypto::signature::public_key_from_private(key).unwrap();
    *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes()
}

fn signed(kind: i32, name: &str, contract: Vec<u8>, key: &[u8; 32], change: impl FnOnce(&mut TxRaw)) -> Transaction {
    let mut raw = TxRaw {
        timestamp: NOW,
        expiration: NOW + 60_000,
        fee_limit: 100_000_000,
        contract: vec![TxContract {
            r#type: kind,
            parameter: Some(Any { type_url: format!("type.googleapis.com/protocol.{name}"), value: contract }),
            ..Default::default()
        }],
        ..Default::default()
    };
    change(&mut raw);
    let mut tx = Transaction { raw_data: Some(raw), ..Default::default() };
    tron_types::sign_transaction(&mut tx, key).unwrap();
    tx
}

/// The caller sends `amount` to the receiver.
fn transfer_signed_by(key: &[u8; 32], amount: i64, change: impl FnOnce(&mut TxRaw)) -> Transaction {
    let contract = TransferContract {
        owner_address: address_of(&CALLER).to_vec(),
        to_address: address(RECEIVER).to_vec(),
        amount,
    };
    signed(ContractType::TransferContract as i32, "TransferContract", contract.encode_to_vec(), key, change)
}

fn transfer(amount: i64, change: impl FnOnce(&mut TxRaw)) -> Transaction {
    transfer_signed_by(&CALLER, amount, change)
}

/// A transfer that takes `size` bytes with its signature.
fn transfer_of_size(size: usize) -> Transaction {
    // The lengths of a long memo and of the raw data take three bytes each.
    let short = transfer(5, |raw| raw.data = vec![1; 100_000]).encoded_len();
    let tx = transfer(5, |raw| raw.data = vec![1; 100_000 + size - short]);
    assert_eq!(tx.encoded_len(), size);
    tx
}

/// A call of the contract that reverts, with `recorded` for its result.
fn call(key: &[u8; 32], recorded: ContractResult) -> Transaction {
    let trigger = TriggerSmartContract {
        owner_address: address_of(key).to_vec(),
        contract_address: address(REVERTER).to_vec(),
        ..Default::default()
    };
    let kind = ContractType::TriggerSmartContract as i32;
    let mut tx = signed(kind, "TriggerSmartContract", trigger.encode_to_vec(), key, |_| ());
    tx.ret = vec![tron_proto::transaction::Result { contract_ret: recorded as i32, ..Default::default() }];
    tx
}

/// Block 1 with `tx` between two transfers.
fn block_around(tx: Transaction) -> Block {
    let transactions = vec![transfer(1, |_| ()), tx, transfer(2, |_| ())];
    let raw_data = block_header::Raw {
        number: 1,
        parent_hash: vec![0; 32],
        timestamp: NOW + 3000,
        tx_trie_root: calc_tx_trie_root(&transactions).unwrap().to_vec(),
        witness_address: address(0x77).to_vec(),
        version: 28,
        ..Default::default()
    };
    Block { block_header: Some(BlockHeader { raw_data: Some(raw_data), ..Default::default() }), transactions }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Way {
    Alone,
    /// As a tool does it that never takes a block back.
    WithoutUndo,
    Parallel,
    Pipeline,
}
const WAYS: [Way; 4] = [Way::Alone, Way::WithoutUndo, Way::Parallel, Way::Pipeline];

struct Node {
    way: Way,
    /// Whether another result than the one the block says refuses it too.
    strict: bool,
    state: StateBackends,
    undo_rows: Arc<dyn KvBackend>,
    undo: BlockUndoStore,
    checkpoint: CheckPointV2,
    pipeline: ApplyPipeline,
    dir: PathBuf,
}

impl Drop for Node {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Node {
    /// `optimized` is proposal 88.
    fn new(way: Way, strict: bool, optimized: i64) -> Self {
        let state = StateBackends {
            accounts: mem(),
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
        let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
        settings.save_latest_block_header_timestamp(NOW);
        settings.put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
        settings.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
        // PUSH1 0, PUSH1 0, REVERT
        let code = [0x60, 0, 0x60, 0, 0xfd];
        let hash = tron_crypto::hash::keccak256(&code);
        CodeStore::new(state.code.clone().unwrap()).put(&hash, &code).unwrap();
        for (address, balance, code) in
            [(address_of(&CALLER), MONEY, &[][..]), (address(RECEIVER), 0, &[]), (address(REVERTER), 0, &code)]
        {
            let mut account = Account { address: address.to_vec(), balance, ..Default::default() };
            if !code.is_empty() {
                account.r#type = AccountType::Contract as i32;
                account.code = code.to_vec();
                account.code_hash = hash.to_vec();
            }
            AccountStore::new(state.accounts.clone()).put(&Address::from_raw(address), &account).unwrap();
        }
        static NODES: AtomicUsize = AtomicUsize::new(0);
        let name = format!("tron-refused-{}-{}", std::process::id(), NODES.fetch_add(1, Ordering::SeqCst));
        let dir = std::env::temp_dir().join(name);
        let undo_rows = mem();
        let (undo, checkpoint) = (BlockUndoStore::new(undo_rows.clone()), CheckPointV2::new(&dir));
        let pipeline = ApplyPipeline::new(&state, undo.clone(), checkpoint.clone());
        Self { way, strict, state, undo_rows, undo, checkpoint, pipeline, dir }
    }

    fn apply(&mut self, block: &Block) -> Result<BlockExecutionReport, BlockExecError> {
        let config = ExecConfig {
            parallel_exec: self.way == Way::Parallel,
            verify_contract_ret: self.strict,
            ..ExecConfig::unsigned()
        };
        if self.way == Way::Pipeline {
            let report = self.pipeline.apply(block, None, &config, None)?;
            self.pipeline.flush()?;
            return Ok(report);
        }
        if self.way == Way::WithoutUndo {
            return execute_block_with_config(&self.state, block, None, &config);
        }
        let (undo, checkpoint) = (&self.undo, &self.checkpoint);
        execute_block_with_undo_checkpoint_and_config(&self.state, block, None, undo, checkpoint, &config, None)
    }

    fn rows(&self) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        let state = &self.state;
        let rows = [&state.accounts, &state.dyn_props, &state.witnesses, &state.contracts, &state.votes, &state.delegation]
            .into_iter()
            .chain([&state.code, &state.storage_row, &state.contract_state, &state.block_index].into_iter().flatten())
            .map(|store| store.scan_all().unwrap());
        rows.collect()
    }

    /// The block is refused for `why`, and nothing of it is left.
    fn refuses(&mut self, case: &str, block: &Block, why: &str) {
        let before = self.rows();
        let error = self.apply(block).map(|report| report.tx_results).expect_err(case);
        assert!(error.is_refusal(), "{case}: {error:?}");
        assert!(error.to_string().contains(why), "{case}: {error}");
        assert!(self.rows() == before, "{case}: something of the block was written");
        assert!(self.undo_rows.scan_all().unwrap().is_empty(), "{case}: a record to take the block back was written");
        let checkpoints = std::fs::read_dir(self.checkpoint.root_path()).map_or(0, |files| files.count());
        assert_eq!(checkpoints, 0, "{case}: a checkpoint is left");
    }
}

/// A rule: the setting of proposal 88, a transaction that breaks the rule, what is said of it, and
/// one that is just within it.
type Rule = (&'static str, i64, Transaction, &'static str, Transaction);

fn rules() -> Vec<Rule> {
    let until = |time: i64| transfer(5, |raw| raw.expiration = time);
    let plain = || transfer(5, |_| ());
    let twice = transfer(5, |raw| raw.contract.push(raw.contract[0].clone()));
    let none = transfer(5, |raw| raw.contract.clear());
    let empty = Transaction::default();
    let mut short = plain();
    short.signature[0].truncate(64);
    vec![
        ("expired with the last block", 0, until(NOW), "Expired", until(NOW + 1)),
        ("without an expiry", 0, until(0), "Expired", plain()),
        ("good for more than a day", 0, until(NOW + DAY + 1), "Expired", until(NOW + DAY)),
        ("expired before the next slot", 1, until(NOW + 2999), "Expired", until(NOW + 3000)),
        ("too big", 0, transfer_of_size(MAX_SIZE + 1), "TooBig", transfer_of_size(MAX_SIZE)),
        ("too big with results", 1, transfer_of_size(MAX_SIZE - 127), "TooBig", transfer_of_size(MAX_SIZE - 128)),
        ("no contract", 0, none, "it has 0 contracts", plain()),
        ("two contracts", 0, twice, "it has 2 contracts", plain()),
        ("nothing in it", 0, empty, "it has 0 contracts", plain()),
        ("a short signature", 0, short, "signature size is 64", plain()),
        ("signed by another", 0, transfer_signed_by(&NOBODY, 5, |_| ()), "PermissionDenied", plain()),
        ("more than there is", 0, transfer(2 * MONEY, |_| ()), "balance is not sufficient", plain()),
        ("an unpaid call", 0, call(&NOBODY, ContractResult::Revert), "may not be in the block", plain()),
    ]
}

#[test]
fn one_transaction_that_may_not_be_in_it_refuses_the_block() {
    for (rule, optimized, bad, why, good) in rules() {
        let (bad, good) = (block_around(bad), block_around(good));
        let mut alone = Node::new(Way::Alone, true, optimized);
        let report = alone.apply(&good).unwrap_or_else(|e| panic!("just within: {rule}: {e}"));
        assert_eq!(report.failures(), 0, "{rule}: {:?}", report.tx_results);
        for way in WAYS {
            for strict in [false, true] {
                let case = format!("{rule}, {way:?}, strict: {strict}");
                let mut node = Node::new(way, strict, optimized);
                node.refuses(&case, &bad, why);
                node.apply(&good).unwrap_or_else(|e| panic!("{case}: the right block: {e}"));
                assert!(node.rows() == alone.rows(), "{case}: the refused block changed what comes after it");
            }
        }
    }
}

/// A call that ran and failed was paid for: it stays in its block, and only its result is compared.
#[test]
fn a_call_that_was_paid_for_stays_in_the_block() {
    for way in WAYS {
        for strict in [false, true] {
            let case = format!("{way:?}, strict: {strict}");
            let mut node = Node::new(way, strict, 0);
            let report = node.apply(&block_around(call(&CALLER, ContractResult::Revert))).unwrap();
            let call = &report.tx_results[1];
            assert!(matches!(call.outcome, TxOutcome::ExecutionFailed(_)), "{case}: {:?}", call.outcome);
            assert_eq!(call.receipt.result, ContractResult::Revert as i32, "{case}");
        }
        // Another result than the block says is a difference of execution, no broken rule.
        let error = Node::new(way, true, 0).apply(&block_around(call(&CALLER, ContractResult::Success)));
        let error = error.map(|report| report.tx_results).unwrap_err();
        assert!(matches!(error, BlockExecError::ContractRetMismatch { .. }), "{way:?}: {error:?}");
        assert!(!error.is_refusal(), "{way:?}");
    }
}

/// The network has the block, so a kind of contract that is not known here is no fault of it.
#[test]
fn a_contract_this_build_does_not_know_is_no_broken_rule() {
    for way in WAYS {
        for strict in [false, true] {
            let mut node = Node::new(way, strict, 0);
            let before = node.rows();
            let error = node.apply(&block_around(signed(99, "NewContract", Vec::new(), &CALLER, |_| ())));
            let error = error.map(|report| report.tx_results).unwrap_err();
            assert!(matches!(error, BlockExecError::UnknownRule { .. }), "{way:?}, {strict}: {error:?}");
            assert!(!error.is_refusal(), "{way:?}, {strict}");
            assert!(node.rows() == before, "{way:?}, {strict}");
        }
    }
}

/// A producer leaves out what would refuse its block, and takes what comes after it.
#[test]
fn a_producer_leaves_out_what_refuses_a_block() {
    for (rule, optimized, bad, why, good) in rules() {
        // The producer asks of the time and the size here. The others it is not given, or has its own tests of.
        if !["Expired", "TooBig"].contains(&why) {
            continue;
        }
        let node = Node::new(Way::Alone, true, optimized);
        let draft = BlockDraft {
            parent: BlockId::from_raw([0; 32]),
            number: 1,
            timestamp_ms: NOW + 3000,
            witness_address: address(0x77).to_vec(),
            version: 28,
        };
        let limits =
            SelectionLimits { max_transactions: 10, max_pq_transactions: 10, empty_block_size: 200, deadline: None };
        let candidates = [transfer(1, |_| ()), bad, good, transfer(2, |_| ())];
        let config = ExecConfig::unsigned();
        let taken = select_transactions(&node.state, &draft, &candidates, limits, &config, &|_| Gate::Pass).unwrap();
        assert_eq!(taken.kept, [0, 2, 3], "{rule}: {:?}", taken.dropped);
        let left_out = match &taken.dropped[..] {
            [(1, Dropped::Outcome(outcome))] => format!("{outcome:?}"),
            other => panic!("{rule}: {other:?}"),
        };
        assert!(left_out.starts_with(why), "{rule}: {left_out}");
    }
}
