//! Apply-path hook for the address-history indexer.
//!
//! Every applied block goes through it (clean extension, both ways of a change
//! of branch, SR-produced blocks), in two steps:
//!
//! 1. **The results are stored** ([`IndexHook::store_results`]): the block's
//!    `TransactionRet` (the per-tx `TransactionInfo` list) into
//!    `transactionRetStore`, built from the executor's
//!    `BlockExecutionReport`. This is
//!    the wiring that makes "store-as-the-queue" hold for the VM-derived
//!    index kinds (TRC20 transfers, internal txs): without it those facts
//!    exist only in the in-memory report and an index that was off while the
//!    node advanced could never recover them. It happens before the state is
//!    committed, and a block whose results cannot be stored is not applied. For
//!    the firehose the changes of the TRX balances go beside them.
//! 2. **The block is announced** ([`IndexHook::announce`]) once the state is
//!    committed: to the archive, to the firehose, to the filters of JSON-RPC,
//!    and to the follower, by a payload-free signal that the head moved. The
//!    follower then reads block + transaction-info from the stores, so a
//!    dropped or coalesced wake-up costs nothing (the 3-second poll re-derives
//!    the gap from the stores). An error of the archive or the firehose is
//!    logged and the block stands: both keep what they are missing by
//!    themselves.
//!
//! The constructed `TransactionInfo` carries id, block
//! number/timestamp, result code, VM logs, internal transactions, the
//! contract address for VM txs, the full `ResourceReceipt`, the VM
//! return data (`contract_result`), and `fee` aggregated exactly as
//! java-tron does (`ret.fee + energyFee + netFee + multiSignFee +
//! memoFee`).

use std::sync::Arc;

use tron_chainbase::{KvBackend, StoreError, TransactionRetStore};
use tron_proto::transaction::contract::ContractType;
use tron_proto::{Block, TransactionInfo, TransactionRet};
use tron_types::BlockId;

/// Shared between the apply paths (writers) and the follower task
/// (waiter). Cheap to clone.
pub struct IndexHook {
    processing_stats:
        std::sync::Mutex<Option<Arc<crate::assisted_sync::processing::ProcessingStats>>>,
    ret_store: TransactionRetStore,
    /// Raw backend handle for the WAL durability barrier below.
    ret_backend: Arc<dyn KvBackend>,
    /// Blocks since the last txinfo WAL fsync (see `on_block_applied`).
    ret_since_sync: std::sync::atomic::AtomicU32,
    notify: Arc<tokio::sync::Notify>,
    /// The filters of JSON-RPC, told of a block once its results are stored.
    filters: std::sync::OnceLock<Arc<tron_rpc::FilterRegistry>>,
    /// Optional historical-state archive. When attached, every
    /// applied block's captured write-set is recorded as per-key
    /// versions — synchronously, because deltas exist only in the
    /// in-memory report (they are not re-derivable later).
    archive: Option<Arc<tron_index::ArchiveWriter>>,
    /// Optional firehose writer. When attached, every applied
    /// block appends a durable log entry for external sinks.
    firehose: Option<Arc<crate::firehose::FirehoseWriter>>,
}

/// What a block's transactions did, as it was stored, and the changes of the TRX balances
/// stored beside it; `None` where they are not known or no log asks for them.
pub(crate) struct StoredResults {
    ret: TransactionRet,
    balances: Option<tron_grpc::firehose_proto::BlockApplied>,
}

impl IndexHook {
    #[cfg(test)]
    pub(crate) fn firehose(&self) -> Option<&crate::firehose::FirehoseWriter> {
        self.firehose.as_deref()
    }

    pub(crate) fn attach_processing_stats(
        &self,
        stats: Arc<crate::assisted_sync::processing::ProcessingStats>,
    ) {
        *self.processing_stats.lock().expect("statistics attachment") = Some(stats);
    }

    pub fn new(transaction_ret_backend: Arc<dyn KvBackend>) -> Self {
        Self {
            processing_stats: std::sync::Mutex::new(None),
            ret_store: TransactionRetStore::new(transaction_ret_backend.clone()),
            ret_backend: transaction_ret_backend,
            ret_since_sync: std::sync::atomic::AtomicU32::new(0),
            notify: Arc::new(tokio::sync::Notify::new()),
            filters: std::sync::OnceLock::new(),
            archive: None,
            firehose: None,
        }
    }

    pub(crate) fn filters(&self) -> Option<&tron_rpc::FilterRegistry> {
        self.filters.get().map(|filters| &**filters)
    }

    /// The store of the results, by height.
    pub(crate) fn results(&self) -> &Arc<dyn KvBackend> {
        &self.ret_backend
    }

    pub fn attach_filters(&self, filters: Arc<tron_rpc::FilterRegistry>) {
        let _ = self.filters.set(filters);
    }

    /// Attach the historical-state archive writer.
    pub fn with_archive(mut self, writer: Arc<tron_index::ArchiveWriter>) -> Self {
        self.archive = Some(writer);
        self
    }

    /// Attach the firehose writer (the durable external-sink log).
    pub fn with_firehose(mut self, writer: Arc<crate::firehose::FirehoseWriter>) -> Self {
        self.firehose = Some(writer);
        self
    }

    /// Whether the log lets the node go back to `height` for a partner's blocks. Asked before the
    /// state is changed: afterwards it could only stop the node.
    pub(crate) fn may_align(&self, height: i64) -> Result<(), String> {
        self.firehose.as_ref().map_or(Ok(()), |firehose| firehose.may_align(height)).map_err(|e| e.to_string())
    }

    /// The same of taking a partner's block.
    pub(crate) fn may_import(&self, height: i64, id: &[u8]) -> Result<(), String> {
        self.firehose.as_ref().map_or(Ok(()), |firehose| firehose.may_import(height, id)).map_err(|e| e.to_string())
    }

    /// Whether the log takes no more blocks (see [`crate::firehose`]). A partner's need it.
    pub(crate) fn log_has_ended(&self) -> bool {
        self.firehose.as_ref().is_some_and(|firehose| firehose.has_ended())
    }

    /// Imports already contain receipts and tx references in their redo
    /// record. Only record derived archive data and append the supplied
    /// complete event; never rebuild receipts from an empty execution report.
    pub(crate) fn on_assisted_rewind(&self, height: i64) -> Result<(), String> {
        self.taken_back_to(height);
        self.firehose
            .as_ref()
            .ok_or("assisted sync requires Firehose")?
            .align_assisted_head(height)
            .map_err(|e| e.to_string())?;
        self.notify.notify_waiters();
        Ok(())
    }

    pub(crate) fn on_assisted_block(
        &self,
        block_id: &[u8],
        deltas: &[tron_executor::CapturedDelta],
        event: tron_grpc::firehose_proto::BlockApplied,
        ret: TransactionRet,
    ) -> Result<(), String> {
        let height = event.height;
        let parent = event.parent_id.clone();
        if event.block_id != block_id {
            return Err("import event ID differs".into());
        }
        if let Some(archive) = &self.archive {
            let refs: Vec<_> = deltas
                .iter()
                .map(|d| tron_index::DeltaRef {
                    store: d.store,
                    key: &d.key,
                    before: d.before.as_deref(),
                    after: d.after.as_deref(),
                })
                .collect();
            archive
                .on_block_applied(height, Some(&refs))
                .map_err(|e| e.to_string())?;
        }
        self.firehose
            .as_ref()
            .ok_or("assisted imports require Firehose")?
            .import_apply(event)
            .map_err(|e| e.to_string())?;
        if let (Some(filters), Ok(id)) = (self.filters.get(), <[u8; 32]>::try_from(block_id)) {
            filters.block_applied(BlockId::from_raw(id), &parent, ret.transactioninfo);
        }
        self.notify.notify_waiters();
        Ok(())
    }

    /// The follower parks on this between gap-closing passes.
    pub fn notify_handle(&self) -> Arc<tokio::sync::Notify> {
        self.notify.clone()
    }

    /// Both steps for a block whose state is committed already.
    pub fn on_block_applied(
        &self,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
    ) -> Result<(), StoreError> {
        let results = self.store_results(block, block_id, report)?;
        self.announce(block, block_id, report, results);
        Ok(())
    }

    /// Store what the block's transactions did.
    pub(crate) fn store_results(
        &self,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
    ) -> Result<StoredResults, StoreError> {
        let num = block_id.num() as i64;
        let ret = build_transaction_ret(block, block_id, report);
        self.ret_store.put(num, &ret)?;
        let mut balances = None;
        if let Some(firehose) = &self.firehose {
            // They name their block: until it is the last one nobody is told of them, and
            // the next block of this height writes over them.
            match firehose.persist_balances(block_id, report.state_deltas.as_deref()) {
                Ok(stored) => balances = Some(stored),
                Err(tron_index::IndexError::Kv(e)) => return Err(e.into()),
                Err(e) => tracing::error!(block = num, error = %e,
                    "index hook: TRX capture unavailable; consumers must stop at incomplete entries"),
            }
        }
        // Durability barrier for the txinfo store. It sits OUTSIDE the
        // consensus checkpoint manifest, so a power loss could keep a
        // block (manifest-recovered) while losing its txinfo — a
        // permanent gap, since VM facts are not re-derivable. fsync the
        // WAL per block near the tip and every 16 blocks during
        // catch-up (mirroring the node's own defer-fsync philosophy):
        // the worst-case power-loss hole shrinks from "everything since
        // the OS last flushed" to ≤16 catch-up blocks.
        use std::sync::atomic::Ordering;
        let since = self.ret_since_sync.fetch_add(1, Ordering::Relaxed) + 1;
        if near_tip(block) || since >= 16 {
            self.ret_backend.sync_wal()?;
            self.ret_since_sync.store(0, Ordering::Relaxed);
        }
        Ok(StoredResults { ret, balances })
    }

    /// The blocks above `height` have been taken back from the state, and none has been
    /// applied there yet.
    pub(crate) fn taken_back_to(&self, height: i64) {
        let Some(archive) = &self.archive else { return };
        if let Err(e) = archive.on_blocks_taken_back(height) {
            tracing::error!(height, error = %e, "index hook: the archive still has blocks that were taken back; it is closed until a later block mends it");
        }
    }

    /// Whether the archive and the log end with the block before `block`, so that they can be
    /// told of it by [`Self::announce_next`].
    pub(crate) fn end_before(&self, block: &Block, report: &tron_executor::BlockExecutionReport) -> bool {
        let Ok(parent) = <[u8; 32]>::try_from(parent_id(block)).map(BlockId::from_raw) else { return false };
        let of_archive = |archive: &Arc<tron_index::ArchiveWriter>| {
            report.state_deltas.is_some() && archive.ends_with(parent.num() as i64, parent.as_bytes())
        };
        self.firehose.as_ref().is_none_or(|log| log.ends_with(&parent)) && self.archive.as_ref().is_none_or(of_archive)
    }

    /// Tell everybody of a block whose state is committed. `results` is what
    /// [`Self::store_results`] stored.
    pub(crate) fn announce(
        &self,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
        results: StoredResults,
    ) {
        self.announce_next(block, block_id, report, results, None);
    }

    /// The same. With `final_num`, the final height after this block, the state is not looked at:
    /// it may be of the next block by now. [`Self::end_before`] tells whether that can be.
    pub(crate) fn announce_next(
        &self,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
        results: StoredResults,
        final_num: Option<i64>,
    ) {
        let StoredResults { ret, balances } = results;
        if let Some(filters) = self.filters.get() {
            filters.show(crate::block_commit::as_last(block_id, block));
        }
        if let Some(firehose) = &self.firehose {
            if let Err(e) = firehose.on_stored_block(block, block_id, &ret, balances, final_num) {
                tracing::error!(
                    block = block_id.num(),
                    error = %e,
                    "index hook: firehose append failed; block stands, log repairs on next apply"
                );
            }
        }
        if let Some(archive) = &self.archive {
            let deltas: Option<Vec<tron_index::DeltaRef<'_>>> =
                report.state_deltas.as_ref().map(|ds| {
                    ds.iter()
                        .map(|d| tron_index::DeltaRef {
                            store: d.store,
                            key: &d.key,
                            before: d.before.as_deref(),
                            after: d.after.as_deref(),
                        })
                        .collect()
                });
            let height = block_id.num() as i64;
            let parent = <&[u8; 32]>::try_from(parent_id(block)).ok().filter(|_| final_num.is_some());
            let written = match (parent, deltas.as_deref()) {
                (Some(parent), Some(deltas)) => archive.on_next_block(height, parent, deltas),
                (_, deltas) => archive.on_block_applied(height, deltas),
            };
            if let Err(e) = written {
                tracing::error!(
                    block = block_id.num(),
                    error = %e,
                    "index hook: archive capture failed; block stands, archive coverage may reset"
                );
            }
        }
        if let Some(filters) = self.filters.get() {
            filters.block_applied(*block_id, parent_id(block), ret.transactioninfo);
        }
        // notify_one stores a permit when no waiter is parked, so a
        // wake-up that lands mid-tick is never lost.
        if let Some(stats) = self
            .processing_stats
            .lock()
            .expect("statistics attachment")
            .clone()
        {
            if let Err(error) = stats.local(block_id.num() as i64, block_id.as_bytes()) {
                tracing::error!(%error,"processing statistics persistence failed");
            }
        }
        self.notify.notify_one();
    }
}

/// Whether the block is of the last five minutes, and not one of a long catch-up.
fn near_tip(block: &Block) -> bool {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis() as i64);
    let raw = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
    now.saturating_sub(raw.map_or(0, |raw| raw.timestamp)) < 5 * 60 * 1000
}

pub(crate) fn parent_id(block: &Block) -> &[u8] {
    let raw = block.block_header.as_ref().and_then(|header| header.raw_data.as_ref());
    raw.map_or(&[], |raw| &raw.parent_hash)
}

/// Build the block's `TransactionRet` from the execution report. Pure
/// — unit-tested directly.
pub fn build_transaction_ret(
    block: &Block,
    block_id: &BlockId,
    report: &tron_executor::BlockExecutionReport,
) -> TransactionRet {
    let block_number = block_id.num() as i64;
    let block_time_stamp = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref())
        .map(|r| r.timestamp)
        .unwrap_or(0);

    // The executor must return exactly one result per block transaction. The
    // `zip` below silently truncates to the shorter side, so a mismatch would
    // store a short `TransactionRet` with no other signal; surface it loudly
    // (and trip debug builds) instead.
    if block.transactions.len() != report.tx_results.len() {
        tracing::warn!(
            block = block_number,
            transactions = block.transactions.len(),
            tx_results = report.tx_results.len(),
            "index hook: block tx count != executor tx_results; TransactionRet will be truncated"
        );
    }
    debug_assert_eq!(
        block.transactions.len(),
        report.tx_results.len(),
        "block tx count must equal executor tx_results count"
    );

    let infos = block
        .transactions
        .iter()
        .zip(report.tx_results.iter())
        .map(|(tx, res)| {
            let result = if res.outcome.is_success() {
                tron_proto::transaction_info::Code::Sucess as i32 // java-tron typo preserved
            } else {
                tron_proto::transaction_info::Code::Failed as i32
            };
            let r = &res.receipt;
            TransactionInfo {
                id: res.tx_id.to_vec(),
                // java-tron's exact aggregation
                // (`TransactionUtil.buildTransactionInfoInstance`):
                // `ret.fee + energyFee + netFee + multiSignFee + memoFee`.
                fee: res.actuator_fee + r.energy_fee + r.net_fee + r.multi_sign_fee + r.memo_fee,
                block_number,
                block_time_stamp,
                contract_address: vm_contract_address(tx, &res.tx_id),
                // The VM's return value / revert payload. java-tron's
                // `TransactionUtil.buildTransactionInfoInstance`
                // unconditionally `addContractResult(hReturn)`, so the
                // list length is always exactly 1 — a zero-length
                // `bytes` entry when there is no return data (halts /
                // OOG / non-VM txs), never an empty list.
                contract_result: vec![res.vm_return_data.clone()],
                receipt: Some(tron_proto::ResourceReceipt {
                    energy_usage: r.energy_usage,
                    energy_fee: r.energy_fee,
                    origin_energy_usage: r.origin_energy_usage,
                    energy_usage_total: r.energy_usage_total,
                    net_usage: r.net_usage,
                    net_fee: r.net_fee,
                    result: r.result,
                    energy_penalty_total: r.energy_penalty_total,
                }),
                log: res
                    .vm_logs
                    .iter()
                    .map(|l| tron_proto::transaction_info::Log {
                        // 20-byte VM form, matching java-tron's stored
                        // logs (presentation layers re-prefix 0x41).
                        address: l.address.to_vec(),
                        topics: l.topics.iter().map(|t| t.to_vec()).collect(),
                        data: l.data.clone(),
                    })
                    .collect(),
                result,
                // java's `runtimeError`; a failure outside of the VM is told in
                // our own words.
                res_message: if res.outcome.is_success() {
                    Vec::new()
                } else if !res.runtime_error.is_empty() {
                    res.runtime_error.clone().into_bytes()
                } else {
                    format!("{:?}", res.outcome).into_bytes()
                },
                internal_transactions: res.internal_transactions.clone(),
                // The non-fee actuator `ret` fields, copied straight from the
                // tx result exactly as java's
                // `TransactionUtil.buildTransactionInfoInstance`
                // (`chainbase/.../capsule/utils/TransactionUtil.java:98-110`)
                // reads them off `programResult.getRet()`. Non-VM actuators set
                // only the field(s) they produce; everything else stays at the
                // proto default (0 / empty), matching java's unconditional set
                // of every field from a freshly-built `ret`.
                unfreeze_amount: res.ret_extras.unfreeze_amount,
                asset_issue_id: res.ret_extras.asset_issue_id.clone(),
                exchange_id: res.ret_extras.exchange_id,
                withdraw_amount: res.ret_extras.withdraw_amount,
                withdraw_expire_amount: res.ret_extras.withdraw_expire_amount,
                cancel_unfreeze_v2_amount: res.ret_extras.cancel_unfreeze_v2_amount.clone(),
                exchange_received_amount: res.ret_extras.exchange_received_amount,
                exchange_inject_another_amount: res.ret_extras.exchange_inject_another_amount,
                exchange_withdraw_another_amount: res.ret_extras.exchange_withdraw_another_amount,
                shielded_transaction_fee: res.ret_extras.shielded_transaction_fee,
                order_id: res.ret_extras.order_id.clone(),
                order_details: res.ret_extras.order_details.clone(),
                ..Default::default()
            }
        })
        .collect();

    TransactionRet {
        block_number,
        block_time_stamp,
        transactioninfo: infos,
    }
}

/// The `contract_address` java-tron stamps on a VM tx's
/// `TransactionInfo`: the called contract for a trigger, the derived
/// address (`0x41 ‖ keccak256(tx_id ‖ owner)[12..]`) for a create.
/// Empty for non-VM txs.
fn vm_contract_address(tx: &tron_proto::Transaction, tx_id: &[u8; 32]) -> Vec<u8> {
    let Some(contract) = tx.raw_data.as_ref().and_then(|r| r.contract.first()) else {
        return Vec::new();
    };
    let param = contract
        .parameter
        .as_ref()
        .map(|p| p.value.as_slice())
        .unwrap_or(&[]);
    match ContractType::try_from(contract.r#type).ok() {
        Some(ContractType::TriggerSmartContract) => {
            tron_proto::decode_lenient::<tron_proto::TriggerSmartContract>(param)
                .map(|c| c.contract_address)
                .unwrap_or_default()
        }
        Some(ContractType::CreateSmartContract) => {
            let Ok(c) = tron_proto::decode_lenient::<tron_proto::CreateSmartContract>(param) else {
                return Vec::new();
            };
            // One shared copy of the consensus-critical derivation —
            // the same function the index extractor uses.
            tron_index::created_contract_address(&c.owner_address, tx_id).to_vec()
        }
        _ => Vec::new(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use prost::Message as _;
    use tron_chainbase::MemBackend;
    use tron_executor::{TxOutcome, TxResult};

    fn block_with_transfer() -> (Block, BlockId, [u8; 32]) {
        let c = tron_proto::TransferContract {
            owner_address: vec![0x41; 21],
            to_address: vec![0x42; 21],
            amount: 9,
        };
        let tx = tron_proto::Transaction {
            raw_data: Some(tron_proto::transaction::Raw {
                contract: vec![tron_proto::transaction::Contract {
                    r#type: ContractType::TransferContract as i32,
                    parameter: Some(prost_types::Any {
                        type_url: String::new(),
                        value: c.encode_to_vec(),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let tx_id = tron_crypto::hash::sha256(&tx.raw_data.as_ref().unwrap().encode_to_vec());
        let block = Block {
            transactions: vec![tx],
            block_header: Some(tron_proto::BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw {
                    number: 7,
                    timestamp: 123_000,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let id = tron_types::block_id_from_block(&block).unwrap();
        (block, id, tx_id)
    }

    pub(crate) fn report_for(
        id: &BlockId,
        tx_id: [u8; 32],
        success: bool,
    ) -> tron_executor::BlockExecutionReport {
        tron_executor::BlockExecutionReport {
            block_id: *id,
            tx_results: vec![TxResult {
                tx_id,
                contract_type: None,
                outcome: if success {
                    TxOutcome::Success
                } else {
                    TxOutcome::InvalidFeeLimit { fee_limit: 0 }
                },
                internal_transactions: vec![],
                vm_logs: vec![tron_tvm::execute::VmLog {
                    address: [0xee; 20],
                    topics: vec![[0x11; 32]],
                    data: vec![1, 2, 3],
                }],
                receipt: tron_executor::TxReceipt {
                    net_usage: 265,
                    energy_usage_total: 13_000,
                    energy_fee: 1_000,
                    ..Default::default()
                },
                vm_return_data: vec![0xAB],
                runtime_error: String::new(),
                actuator_fee: 0,
                ret_extras: Default::default(),
            }],
            maintenance: None,
            state_deltas: None,
        }
    }

    /// Single-tx report with an explicit `TxResult`, for the
    /// `TransactionInfo` data-fidelity assertions (contractResult shape,
    /// res_message text).
    fn report_with(id: &BlockId, res: TxResult) -> tron_executor::BlockExecutionReport {
        tron_executor::BlockExecutionReport {
            block_id: *id,
            tx_results: vec![res],
            maintenance: None,
            state_deltas: None,
        }
    }

    #[test]
    fn builds_block_keyed_ret_with_logs_and_result() {
        let (block, id, tx_id) = block_with_transfer();
        let ret = build_transaction_ret(&block, &id, &report_for(&id, tx_id, true));
        assert_eq!(ret.block_number, 7);
        assert_eq!(ret.block_time_stamp, 123_000);
        assert_eq!(ret.transactioninfo.len(), 1);
        let info = &ret.transactioninfo[0];
        assert_eq!(info.id, tx_id.to_vec());
        assert_eq!(
            info.result,
            tron_proto::transaction_info::Code::Sucess as i32
        );
        assert_eq!(info.log.len(), 1);
        assert_eq!(
            info.log[0].address.len(),
            20,
            "VM 20-byte form, java-tron stored shape"
        );
        // Receipt + fee + return data ride through.
        let receipt = info.receipt.as_ref().expect("receipt present");
        assert_eq!(receipt.net_usage, 265);
        assert_eq!(receipt.energy_usage_total, 13_000);
        assert_eq!(receipt.energy_fee, 1_000);
        assert_eq!(info.fee, 1_000, "fee = net_fee + energy_fee");
        // java-tron always stores contractResult as a one-element list.
        assert_eq!(info.contract_result, vec![vec![0xAB]]);
        assert_eq!(info.contract_result.len(), 1);
        assert!(
            info.res_message.is_empty(),
            "success carries no res_message"
        );

        let failed = build_transaction_ret(&block, &id, &report_for(&id, tx_id, false));
        assert_eq!(
            failed.transactioninfo[0].result,
            tron_proto::transaction_info::Code::Failed as i32
        );
    }

    /// A halted / OOG tx carries no VM return data — java-tron still
    /// stores a length-1 `contractResult` list whose single entry is
    /// zero-length bytes, never an empty list.
    #[test]
    fn halt_yields_length_one_empty_contract_result() {
        let (block, id, tx_id) = block_with_transfer();
        let mut receipt = tron_executor::TxReceipt::default();
        receipt.result = tron_proto::transaction::result::ContractResult::OutOfEnergy as i32;
        let res = TxResult {
            tx_id,
            contract_type: None,
            outcome: TxOutcome::ExecutionFailed(tron_actuator::ActuatorError::Store(
                "VM halt".to_string(),
            )),
            internal_transactions: vec![],
            vm_logs: vec![],
            receipt,
            vm_return_data: vec![],
            runtime_error: "Unknown Exception".into(),
            actuator_fee: 0,
            ret_extras: Default::default(),
        };
        let ret = build_transaction_ret(&block, &id, &report_with(&id, res));
        let info = &ret.transactioninfo[0];
        assert_eq!(info.contract_result.len(), 1, "always a one-element list");
        assert!(
            info.contract_result[0].is_empty(),
            "single zero-length entry"
        );
        assert_eq!(info.res_message, b"Unknown Exception");
    }

    /// A reverted tx: java-tron's `runtimeError` for a REVERT opcode is
    /// exactly `"REVERT opcode executed"` (VMActuator.java:247), and the
    /// revert payload rides through as the single `contractResult` entry.
    #[test]
    fn revert_yields_java_message_and_carries_payload() {
        let (block, id, tx_id) = block_with_transfer();
        let mut receipt = tron_executor::TxReceipt::default();
        receipt.result = tron_proto::transaction::result::ContractResult::Revert as i32;
        let payload = vec![0xDE, 0xAD, 0xBE, 0xEF];
        let res = TxResult {
            tx_id,
            contract_type: None,
            outcome: TxOutcome::ExecutionFailed(tron_actuator::ActuatorError::Store(
                "VM revert".to_string(),
            )),
            internal_transactions: vec![],
            vm_logs: vec![],
            receipt,
            vm_return_data: payload.clone(),
            runtime_error: "REVERT opcode executed".into(),
            actuator_fee: 0,
            ret_extras: Default::default(),
        };
        let ret = build_transaction_ret(&block, &id, &report_with(&id, res));
        let info = &ret.transactioninfo[0];
        assert_eq!(info.res_message, b"REVERT opcode executed".to_vec());
        assert_eq!(info.contract_result.len(), 1, "always a one-element list");
        assert_eq!(
            info.contract_result[0], payload,
            "revert payload rides through"
        );
    }

    /// F4 receipt-fidelity: the non-fee actuator `ret` fields must ride from
    /// the tx result onto the stored `TransactionInfo`, matching java's
    /// `TransactionUtil.buildTransactionInfoInstance` (lines 98-110).
    #[test]
    fn carries_actuator_ret_extras_onto_transaction_info() {
        let (block, id, tx_id) = block_with_transfer();
        let mut cancel = std::collections::BTreeMap::new();
        cancel.insert("BANDWIDTH".to_string(), 11i64);
        cancel.insert("ENERGY".to_string(), 22i64);
        cancel.insert("TRON_POWER".to_string(), 0i64);
        let res = TxResult {
            tx_id,
            contract_type: None,
            outcome: TxOutcome::Success,
            internal_transactions: vec![],
            vm_logs: vec![],
            receipt: tron_executor::TxReceipt::default(),
            vm_return_data: vec![],
            runtime_error: String::new(),
            actuator_fee: 0,
            ret_extras: tron_actuator::TransactionRetExtras {
                // WithdrawBalance → withdraw_amount; AssetIssue → asset_issue_id.
                withdraw_amount: 12_345,
                asset_issue_id: "1000001".to_string(),
                // The remaining ret fields, one per producing actuator.
                unfreeze_amount: 777,
                exchange_id: 5,
                withdraw_expire_amount: 88,
                cancel_unfreeze_v2_amount: cancel,
                exchange_received_amount: 100,
                exchange_inject_another_amount: 200,
                exchange_withdraw_another_amount: 300,
                shielded_transaction_fee: 1_000_000,
                order_id: vec![0xAA, 0xBB],
                order_details: vec![],
            },
        };
        let ret = build_transaction_ret(&block, &id, &report_with(&id, res));
        let info = &ret.transactioninfo[0];
        assert_eq!(
            info.withdraw_amount, 12_345,
            "WithdrawBalance carries withdraw_amount"
        );
        assert_eq!(
            info.asset_issue_id, "1000001",
            "AssetIssue carries asset_issue_id"
        );
        assert_eq!(info.unfreeze_amount, 777);
        assert_eq!(info.exchange_id, 5);
        assert_eq!(info.withdraw_expire_amount, 88);
        assert_eq!(info.cancel_unfreeze_v2_amount.get("BANDWIDTH"), Some(&11));
        assert_eq!(info.cancel_unfreeze_v2_amount.get("ENERGY"), Some(&22));
        assert_eq!(info.cancel_unfreeze_v2_amount.get("TRON_POWER"), Some(&0));
        // In the row ENERGY, TRON_POWER with its zero and BANDWIDTH, as java has them.
        let rows = std::sync::Arc::new(tron_chainbase::MemBackend::new());
        TransactionRetStore::new(rows.clone()).put(1, &ret).unwrap();
        let row = hex::encode(&tron_chainbase::KvBackend::scan_all(rows.as_ref()).unwrap()[0].1);
        let amounts = [
            "ea010a0a06454e455247591016",
            "ea010e0a0a54524f4e5f504f5745521000",
            "ea010d0a0942414e445749445448100b",
        ];
        assert!(row.ends_with(&amounts.concat()), "{row}");
        assert_eq!(info.exchange_received_amount, 100);
        assert_eq!(info.exchange_inject_another_amount, 200);
        assert_eq!(info.exchange_withdraw_another_amount, 300);
        assert_eq!(info.shielded_transaction_fee, 1_000_000);
        assert_eq!(info.order_id, vec![0xAA, 0xBB]);
        // java gives every transaction a receipt, also one of zeros.
        assert_eq!(info.receipt, Some(tron_proto::ResourceReceipt::default()));
        // The fee aggregation must remain untouched by the extras.
        assert_eq!(info.fee, 0);
    }

    /// Clients see the block before by then, and the partner's blocks come next: the
    /// archive has none of the old ones under their numbers.
    #[test]
    fn a_rewind_to_a_partner_takes_the_blocks_back_from_the_archive() {
        let archive = Arc::new(tron_index::ArchiveWriter::new(Arc::new(MemBackend::new()), None, Vec::new()));
        for height in 1..=3 {
            archive.on_block_applied(height, Some(&[])).unwrap();
        }
        let hook = IndexHook::new(Arc::new(MemBackend::new())).with_archive(archive.clone());
        assert!(hook.on_assisted_rewind(1).is_err(), "it has no log for others");
        assert_eq!(archive.coverage().unwrap(), Some((0, 1)));
    }

    #[test]
    fn hook_persists_and_is_readable_back() {
        let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let hook = IndexHook::new(backend.clone());
        let (block, id, tx_id) = block_with_transfer();
        hook.on_block_applied(&block, &id, &report_for(&id, tx_id, true)).unwrap();
        let got = TransactionRetStore::new(backend)
            .get(7)
            .unwrap()
            .expect("persisted");
        assert_eq!(got.transactioninfo[0].id, tx_id.to_vec());
    }
}

#[cfg(test)]
mod deployment_address_tests {
    #[test]
    fn indexed_creation_address_matches_the_vm_execution_address() {
        let owner = [0x41u8; 21];
        let txid = [0xabu8; 32];
        assert_eq!(
            tron_index::created_contract_address(&owner, &txid),
            tron_tvm::execute::derive_top_level_contract_address(&txid, &owner)
        );
    }
}
