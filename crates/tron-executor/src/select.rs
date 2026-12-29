//! Which of the pool's candidates go into a block a producer makes: each
//! tried in its turn on the state the block's accepted prefix leaves, as the
//! block will be applied — a sequential trial run on an isolated overlay.
//!
//! Two spends may each pass on the parent and together exceed the balance;
//! a change of permissions acts on the very next candidate. A check at the
//! pool's door cannot see either: only the result on the state after the
//! accepted prefix can, so the producer takes that.
//!
//! The trial is the block's own path — [`crate::block_prologue`], the
//! serial [`crate::execute_one_tx`] of each candidate, [`crate::block_epilogue`]
//! — over a block session that is never committed: nothing of it is
//! written, no receipt, undo, index or event is made, and a candidate let go
//! leaves nothing behind for the next (its own transaction session is
//! reverted, as when a block is applied). Every base store is read through a
//! watch: a store that failed during the trial, even where the executor
//! takes a failed read for absence, makes the trial an error and decides
//! nothing about the candidates; so does a write that would reach a base
//! store.
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tron_actuator::ActuatorError;
use prost::Message;
use tron_chainbase::{KvBackend, KvError, WriteOp};
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::result::ContractResult;
use tron_proto::transaction::Result as Ret;
use tron_proto::{Block, Transaction};
use tron_types::{wire::transaction_bytes, BlockId, TxWireInfo};

use crate::{
    block_epilogue, block_prologue, compute_state_root, execute_one_tx, is_shielded_transfer, out_of_frame,
    recover_all_signers_with_id, BlockExecError, BlockFrame, BlockSession, ExecConfig, StateBackends, TxOutcome,
    TxResult, SHIELDED_TRANSFERS_IN_BLOCK, STRICT_SIGNATURE_LENGTHS,
};

/// The block being made, without its transactions: what its header will
/// say. `parent` is the head it is made on.
#[derive(Clone, Debug)]
pub struct BlockDraft {
    pub parent: BlockId,
    pub number: i64,
    pub timestamp_ms: i64,
    pub witness_address: Vec<u8>,
    pub version: i32,
}

impl BlockDraft {
    /// The block unsigned, as `tron_consensus::producer::assemble_block`
    /// lays it out (the all-zero trie root of a block without transactions,
    /// as java's), with the witness address as the draft gives it — a
    /// producer's 21 bytes, or none for a chain no witness makes.
    fn block(&self, transactions: Vec<Transaction>, bytes: &[Vec<u8>]) -> Block {
        let tx_trie_root = tron_types::wire::tx_trie_root_of_bytes(bytes).unwrap_or([0u8; 32]).to_vec();
        Block {
            block_header: Some(tron_proto::BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw {
                    timestamp: self.timestamp_ms,
                    tx_trie_root,
                    parent_hash: self.parent.as_bytes().to_vec(),
                    number: self.number,
                    witness_address: self.witness_address.clone(),
                    version: self.version,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            transactions,
        }
    }
}

/// How much one block may take, and until when the producer may look.
#[derive(Clone, Copy, Debug)]
pub struct SelectionLimits {
    /// At most this many transactions in the block.
    pub max_transactions: usize,
    /// At most this many of them with post-quantum signatures.
    pub max_pq_transactions: usize,
    /// The serialized size of the block with no transactions (java seeds its
    /// running size with it); each candidate is packed by
    /// `tron_consensus::tx_pack_size` against `BLOCK_SIZE`.
    pub empty_block_size: usize,
    /// No candidate is begun after this instant; the rest stay in the queue.
    pub deadline: Option<Instant>,
}

/// What the producer's own gates say of a candidate before it is tried: the
/// node's checks of a transaction against the chain it is to be included
/// in (TAPOS against the parent, one contract, not there already), which the
/// executor does not make itself.
#[derive(Clone, Debug, PartialEq)]
pub enum Gate {
    Pass,
    /// Not for this block: let go, with why.
    Refuse(String),
    /// The gate could not tell (a store failed): the trial is an error.
    Fault(String),
}

/// Why a candidate was let go.
#[derive(Clone, Debug, PartialEq)]
pub enum Dropped {
    /// A gate of the producer refused it.
    Gate(String),
    /// java 4.8.3 strict ECDSA validation: a signature of a length outside
    /// 65..=68, which would make every peer refuse the whole block.
    SignatureLength(usize),
    /// It failed on the state after the accepted prefix and would not be
    /// charged: a validation failure (Invalid, Expired, InvalidFeeLimit,
    /// TooBig, …) or an execution that reverted everything.
    Outcome(TxOutcome),
}

/// What became of each candidate, by its index in the list it was given.
#[derive(Clone, Debug, Default)]
pub struct Selection {
    /// Taken, in block order: succeeded, or a paid VM failure (revert,
    /// transfer failed, halt) whose charges stay with the block.
    pub kept: Vec<usize>,
    /// Let go: not in the block, and not to stay in the pool.
    pub dropped: Vec<(usize, Dropped)>,
    /// Not looked at or not fitting: the deadline or the count came first,
    /// the bytes did not fit, a shielded transfer had been looked at already,
    /// or as many with post-quantum signatures were taken as a block may have.
    /// They stay in the pool for a later block.
    pub left: Vec<usize>,
    /// The block's `account_state_root` when `ALLOW_ACCOUNT_STATE_ROOT` is on:
    /// the root of exactly this block, from the same trial after its
    /// epilogue. `None` when the flag is off.
    pub account_state_root: Option<[u8; 32]>,
    /// The trial's own results of the kept transactions, in block order.
    pub results: Vec<TxResult>,
    /// The kept transactions as the block carries them: on a chain with
    /// contracts each says how it ended (see [`ret`]).
    pub transactions: Vec<Transaction>,
    /// The same in their bytes, what each candidate's signed part was made of.
    pub bytes: Vec<Vec<u8>>,
    /// How long the whole trial took, the epilogue and root included.
    pub elapsed: Duration,
}

/// The trial failed and decided nothing: no candidate is to be let go or
/// marked for it; the block is not made from it.
#[derive(Debug, thiserror::Error)]
pub enum SelectError {
    #[error("a store failed during the trial: {0}")]
    Store(String),
    #[error("the trial wrote to a base store: {0}")]
    Wrote(String),
    #[error("block step: {0}")]
    Block(#[from] BlockExecError),
}

/// A paid failure of the VM: the transaction stays in the block with what it
/// was charged (java packs a reverted call). Its session was committed with
/// the charges, and its receipt names the contract result. A VM failure
/// that reverted everything (an energy shortfall, a timeout) leaves the
/// receipt at DEFAULT and is not one.
fn paid_vm_failure(result: &TxResult) -> bool {
    let vm = matches!(
        result.contract_type,
        Some(ContractType::TriggerSmartContract | ContractType::CreateSmartContract)
    );
    let recorded = result.receipt.result;
    vm && matches!(result.outcome, TxOutcome::ExecutionFailed(_))
        && recorded != ContractResult::Default as i32
        && recorded != ContractResult::Success as i32
}

/// How a transaction ended, to hold a block applied against its trial run.
/// `None` for OUT_OF_TIME: a call the block records so is not run again, and its
/// outcome is told in other words than that of the run that found it.
/// `receipt.result` still says the same for both.
pub fn how_it_ended(result: &TxResult) -> Option<&TxOutcome> {
    (result.receipt.result != ContractResult::OutOfTime as i32).then_some(&result.outcome)
}

/// What a block says of a transaction that ended with `code`: java's
/// `TransactionCapsule.setResultCode` on a transaction without results.
/// A java node refuses the block when a contract call says nothing or
/// something else than it computes itself (`TransactionTrace.check`).
fn ret(code: ContractResult) -> Vec<Ret> {
    vec![Ret { contract_ret: code as i32, ..Default::default() }]
}

/// A failure of the store, not of the transaction, as the executor types it.
pub(crate) fn storage_failure(outcome: &TxOutcome) -> Option<&str> {
    match outcome {
        TxOutcome::Invalid(ActuatorError::Storage(e)) | TxOutcome::ExecutionFailed(ActuatorError::Storage(e)) => {
            Some(e)
        }
        _ => None,
    }
}

/// A transaction to be tried, and its signed part in the bytes it came in:
/// its id, its size and its place in the block are of these.
#[derive(Clone, Copy, Debug)]
pub struct Candidate<'a> {
    pub tx: &'a Transaction,
    pub raw_data: &'a [u8],
    /// The hash of `raw_data`.
    pub tx_id: [u8; 32],
}

/// [`select_candidates`] of transactions made here, whose bytes are their own
/// encoding.
pub fn select_transactions(
    state: &StateBackends,
    draft: &BlockDraft,
    candidates: &[Transaction],
    limits: SelectionLimits,
    config: &ExecConfig,
    gate: &dyn Fn(&Candidate<'_>) -> Gate,
) -> Result<Selection, SelectError> {
    let encoded: Vec<Vec<u8>> =
        candidates.iter().map(|tx| tx.raw_data.as_ref().map(Message::encode_to_vec).unwrap_or_default()).collect();
    let candidates: Vec<Candidate<'_>> = candidates
        .iter()
        .zip(&encoded)
        .map(|(tx, raw_data)| Candidate { tx, raw_data, tx_id: tron_crypto::hash::sha256(raw_data) })
        .collect();
    select_candidates(state, draft, &candidates, limits, config, gate)
}

/// Tries `candidates` in their order for the block `draft` describes, on
/// `state` as it stands at `draft.parent`, and tells which go in. `state`
/// is left exactly as it was. `gate` is asked of each candidate first.
pub fn select_candidates(
    state: &StateBackends,
    draft: &BlockDraft,
    candidates: &[Candidate<'_>],
    limits: SelectionLimits,
    config: &ExecConfig,
    gate: &dyn Fn(&Candidate<'_>) -> Gate,
) -> Result<Selection, SelectError> {
    let started = Instant::now();
    let watch = Watch::default();
    let watched = watch.over(state);
    let session = BlockSession::wrap(&watched);
    let trial = session.as_state_backends();

    // The block's header as it will be, without its transactions.
    let header_only = draft.block(Vec::new(), &[]);
    let raw = header_only.block_header.as_ref().and_then(|h| h.raw_data.as_ref()).ok_or(BlockExecError::NoHeader)?;
    let begun = block_prologue(&trial, raw);
    watch.check()?;
    let frame: BlockFrame = begun?;
    let strict_signatures = tron_chainbase::DynamicPropertiesStore::new(trial.dyn_props.clone())
        .get_long(b"ALLOW_STRICT_ECDSA_VALIDATION")
        == Some(1);
    // java writes the results only then (`Manager.processTransaction`).
    let with_results = tron_chainbase::DynamicPropertiesStore::new(trial.dyn_props.clone()).support_vm();

    let mut selection = Selection::default();
    let mut size = limits.empty_block_size;
    let mut shielded = 0;
    let mut pq_taken = 0;
    for (index, candidate) in candidates.iter().enumerate() {
        let Candidate { tx, raw_data, tx_id } = *candidate;
        let out_of_time = limits.deadline.is_some_and(|deadline| Instant::now() >= deadline);
        if out_of_time || selection.kept.len() >= limits.max_transactions {
            selection.left.extend(index..candidates.len());
            break;
        }
        // Its size with the result it will have: every code takes one byte.
        // Results its sender wrote are not in the block nor in the trial, as
        // java clears them when a transaction comes in (`resetResult`).
        let mut packed = Transaction {
            ret: if with_results { ret(ContractResult::Success) } else { Vec::new() },
            ..tx.clone()
        };
        let pack = tron_consensus::tx_pack_size(transaction_bytes(&mut packed, raw_data).len());
        if !tron_consensus::tx_fits_in_block(size, pack) {
            selection.left.push(index);
            continue;
        }
        // Counted when looked at, taken or not, as java does.
        if is_shielded_transfer(tx) {
            shielded += 1;
            if shielded > SHIELDED_TRANSFERS_IN_BLOCK {
                selection.left.push(index);
                continue;
            }
        }
        let with_pq = !tx.pq_auth_sig.is_empty();
        // Counted when taken, as java does.
        if with_pq && pq_taken >= limits.max_pq_transactions {
            selection.left.push(index);
            continue;
        }
        match gate(candidate) {
            Gate::Pass => {}
            Gate::Refuse(why) => {
                selection.dropped.push((index, Dropped::Gate(why)));
                continue;
            }
            Gate::Fault(why) => return Err(SelectError::Store(why)),
        }
        if strict_signatures {
            if let Some(len) = tx.signature.iter().map(Vec::len).find(|len| !STRICT_SIGNATURE_LENGTHS.contains(len)) {
                selection.dropped.push((index, Dropped::SignatureLength(len)));
                continue;
            }
        }
        packed.ret.clear();
        let wire = TxWireInfo::of_known(&transaction_bytes(&mut packed, raw_data), tx_id)
            .ok_or_else(|| SelectError::Store("a candidate whose bytes are no message".into()))?;
        let signers = recover_all_signers_with_id(tx, &tx_id).map_err(|e| e.to_string());
        if let Some(outcome) = out_of_frame(&packed, &wire.sizes, &frame) {
            selection.dropped.push((index, Dropped::Outcome(outcome)));
            continue;
        }
        let result = execute_one_tx(
            &trial,
            &packed,
            config,
            &frame,
            &signers,
            Some(wire),
        );
        watch.check()?;
        if let Some(e) = storage_failure(&result.outcome) {
            return Err(SelectError::Store(e.to_owned()));
        }
        if result.outcome.is_success() || paid_vm_failure(&result) {
            if with_results {
                // The receipt of anything but a contract call names no code.
                packed.ret = ret(if result.outcome.is_success() {
                    ContractResult::Success
                } else {
                    ContractResult::try_from(result.receipt.result).unwrap_or(ContractResult::Unknown)
                });
            }
            size += pack;
            pq_taken += usize::from(with_pq);
            selection.kept.push(index);
            selection.bytes.push(transaction_bytes(&mut packed, raw_data));
            selection.transactions.push(packed);
            selection.results.push(result);
        } else {
            selection.dropped.push((index, Dropped::Outcome(result.outcome)));
        }
    }

    // The block's own steps after its transactions, on the same trial: the
    // state the block leaves, and its root.
    let block: Block = draft.block(selection.transactions.clone(), &selection.bytes);
    let block_id = tron_types::block_id_from_block(&block).map_err(|_| BlockExecError::NoHeader)?;
    let ended = block_epilogue(&trial, &block, block_id, selection.results.clone(), config);
    watch.check()?;
    ended?;
    let root_on = tron_chainbase::DynamicPropertiesStore::new(trial.dyn_props.clone())
        .get_long(b"ALLOW_ACCOUNT_STATE_ROOT")
        .unwrap_or(0)
        == 1;
    if root_on {
        let root = compute_state_root(&trial);
        watch.check()?;
        selection.account_state_root = Some(root.map_err(BlockExecError::Kv)?);
    }
    watch.check()?;
    // The trial's session is dropped, never committed.
    drop(trial);
    drop(session);
    selection.elapsed = started.elapsed();
    Ok(selection)
}

/// Every base store of the trial, read through one watch.
#[derive(Default)]
struct Watch {
    failed: Arc<std::sync::Mutex<Option<String>>>,
    wrote: Arc<AtomicBool>,
}
impl Watch {
    fn wrap(&self, store: &Arc<dyn KvBackend>) -> Arc<dyn KvBackend> {
        Arc::new(Watched { inner: store.clone(), failed: self.failed.clone(), wrote: self.wrote.clone() })
    }
    fn over(&self, state: &StateBackends) -> StateBackends {
        let w = |b: &Arc<dyn KvBackend>| self.wrap(b);
        let o = |b: &Option<Arc<dyn KvBackend>>| b.as_ref().map(|b| self.wrap(b));
        StateBackends {
            accounts: w(&state.accounts),
            witnesses: w(&state.witnesses),
            votes: w(&state.votes),
            delegation: w(&state.delegation),
            delegated_resources: w(&state.delegated_resources),
            delegated_resource_account_index: o(&state.delegated_resource_account_index),
            dyn_props: w(&state.dyn_props),
            proposals: w(&state.proposals),
            name_index: w(&state.name_index),
            id_index: w(&state.id_index),
            asset_v1: w(&state.asset_v1),
            asset_v2: w(&state.asset_v2),
            contracts: w(&state.contracts),
            abi: w(&state.abi),
            exchange_v1: w(&state.exchange_v1),
            exchange_v2: w(&state.exchange_v2),
            market_orders: w(&state.market_orders),
            market_account: w(&state.market_account),
            nullifiers: w(&state.nullifiers),
            merkle_trees: o(&state.merkle_trees),
            code: o(&state.code),
            storage_row: o(&state.storage_row),
            contract_state: o(&state.contract_state),
            chain: state.chain.clone(),
            block_index: o(&state.block_index),
            witness_schedule: o(&state.witness_schedule),
            reward_vi: o(&state.reward_vi),
            account_asset: o(&state.account_asset),
        }
    }
    fn check(&self) -> Result<(), SelectError> {
        if self.wrote.load(Ordering::SeqCst) {
            return Err(SelectError::Wrote("a base store was written during the trial".into()));
        }
        match self.failed.lock().unwrap_or_else(|e| e.into_inner()).clone() {
            Some(e) => Err(SelectError::Store(e)),
            None => Ok(()),
        }
    }
}

/// A base store as the trial sees it: reads pass through and any failure is
/// kept; a write never reaches it.
struct Watched {
    inner: Arc<dyn KvBackend>,
    failed: Arc<std::sync::Mutex<Option<String>>>,
    wrote: Arc<AtomicBool>,
}
impl Watched {
    fn seen<T>(&self, result: Result<T, KvError>) -> Result<T, KvError> {
        if let Err(e) = &result {
            self.failed.lock().unwrap_or_else(|p| p.into_inner()).get_or_insert_with(|| e.to_string());
        }
        result
    }
    fn refuse(&self) -> Result<(), KvError> {
        self.wrote.store(true, Ordering::SeqCst);
        Err(KvError::Backend("the trial of a block never writes a base store".into()))
    }
}
impl KvBackend for Watched {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.seen(self.inner.get(key))
    }
    fn multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, KvError> {
        self.seen(self.inner.multi_get(keys))
    }
    fn contains(&self, key: &[u8]) -> Result<bool, KvError> {
        self.seen(self.inner.contains(key))
    }
    fn put(&self, _key: &[u8], _value: &[u8]) -> Result<(), KvError> {
        self.refuse()
    }
    fn delete(&self, _key: &[u8]) -> Result<(), KvError> {
        self.refuse()
    }
    fn write_batch(&self, _ops: &[WriteOp]) -> Result<(), KvError> {
        self.refuse()
    }
    fn write_batch_sync(&self, _ops: &[WriteOp]) -> Result<(), KvError> {
        self.refuse()
    }
    fn sync_wal(&self) -> Result<(), KvError> {
        Ok(())
    }
    fn checkpoint(&self) -> Result<(), KvError> {
        self.refuse()
    }
    fn checkpoint_to(&self, _destination: &std::path::Path) -> Result<(), KvError> {
        self.refuse()
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.seen(self.inner.scan_all())
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.seen(self.inner.scan_from(start, limit))
    }
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.seen(self.inner.scan_prefix(prefix))
    }
    fn scan_back_from(&self, before: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.seen(self.inner.scan_back_from(before, limit))
    }
}
