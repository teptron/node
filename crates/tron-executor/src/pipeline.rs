//! Pipelined block apply — overlap block N's commit I/O with block
//! N+1's execution.
//!
//! The per-block apply cost splits into *execution* (the dominant share)
//! and *commit* (checkpoint-manifest write + fsync, per-store write batches)
//! plus the *undo-log put* (its own fsync).
//! Execution of block N+1 doesn't need block N's writes to be DURABLE,
//! it only needs to READ them. So:
//!
//! ```text
//!  classic:    [ exec N ][ undo N ][ commit N ][ exec N+1 ][ undo N+1 ] …
//!  pipelined:  [ exec N ][ exec N+1          ][ exec N+2          ] …   (applier thread)
//!                        [undo N ][ commit N ][undo …][ commit N+1 ]    (committer thread)
//! ```
//!
//! Visibility: after block N executes, its drained write-set is parked
//! in a [`PendingOverlay`] per store. Block N+1 executes over a
//! `BlockSession` wrapped around those overlays, so its reads see N's
//! writes while the committer flushes them to the base stores in the
//! background. The pipeline is depth-1: before installing N+1's writes
//! the applier joins N's commit, so the overlay never holds more than
//! one block and the committer never runs two blocks concurrently.
//!
//! What is the same as in the classic path:
//!
//! * **Write order and content.** The committer runs the exact same
//!   sequence the classic path runs ([`commit_with_record`]), one block
//!   at a time, in block order. Manifest-before-
//!   stores (the crash-recovery invariant) is preserved per block.
//! * **Crash recovery.** A crash while a commit is in flight is
//!   the classic path's crash in the middle of a commit: the fsync'd
//!   manifest (or its absence) decides whether the block replays on
//!   restart via `replay_pending_checkpoints`.
//! * **Serialization.** Pre-images for block N+1's undo log are
//!   read through the overlay (base + N's writes) on the applier
//!   thread *before* N+1's job is handed to the committer — and the
//!   committer only ever writes blocks the applier already drained, so
//!   no concurrent writer can slip between pre-image capture and flush.
//!
//! What is not the same: `apply` returning `Ok` means the block executed
//! and its writes are visible through [`ApplyPipeline::view`]; that it is
//! committed is known when the *next* `apply` (or [`ApplyPipeline::flush`])
//! joins the background commit. A commit failure therefore surfaces one
//! block late, on the following apply, and always as
//! [`CheckpointError::Unfinished`]: that block was accepted already, so
//! nothing may follow it before a restart, which repairs the state from the
//! retained manifest. Callers that need everything durable (end of a
//! drain batch, before a reorg, before reading base stores directly)
//! call `flush`.
//!
//! Whoever tells others of a block takes `apply` in its parts:
//! [`ApplyPipeline::prepare`], [`ApplyPipeline::join`] — the block before is
//! committed now and may be told of — and [`ApplyPipeline::hand_over`].

use std::sync::mpsc;
use std::sync::Arc;
use std::time::Instant;

use tron_chainbase::{
    BlockUndoRecord, BlockUndoStore, CheckPointV2, CheckpointError, KvBackend, PendingOverlay,
    UndoStoreId, WriteOp,
};
use tron_proto::Block;
use tron_types::{BlockId, TxWireInfo};

use crate::{
    apply_timing, commit_with_record, drain_block_session_over, BlockExecError,
    BlockExecutionReport, BlockSession, ExecConfig, StateBackends,
};

/// One block's durable work, handed from the applier to the committer.
struct CommitJob {
    block_num: i64,
    stores: Vec<(UndoStoreId, Arc<dyn KvBackend>, Vec<WriteOp>)>,
    record: BlockUndoRecord,
    defer_store_fsync: bool,
    /// Execution time measured on the applier thread, so the
    /// committer can emit the same `[apply]` profiler line as the
    /// classic path (`APPLY_TIMING`).
    exec_us: u64,
    timing: bool,
}

/// A block that is executed and of which nothing is written yet.
pub struct Prepared {
    block_num: i64,
    report: BlockExecutionReport,
    drained: crate::DrainedBlock,
    defer_store_fsync: bool,
    exec_us: u64,
    timing: bool,
}

/// Handle to the lazily-spawned committer thread.
struct Committer {
    /// `Option` so `Drop` can hang up the channel before joining.
    jobs: Option<mpsc::SyncSender<CommitJob>>,
    results: mpsc::Receiver<Result<(), String>>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl Committer {
    fn spawn(base: StateBackends, undo_store: BlockUndoStore, checkpoint: CheckPointV2) -> Self {
        // Depth-1 pipeline: the applier joins the previous result
        // before sending the next job, so capacity 1 never blocks.
        let (jobs_tx, jobs_rx) = mpsc::sync_channel::<CommitJob>(1);
        let (results_tx, results_rx) = mpsc::sync_channel::<Result<(), String>>(1);
        let handle = std::thread::Builder::new()
            .name("block-committer".into())
            .spawn(move || {
                while let Ok(job) = jobs_rx.recv() {
                    let res = undo_store.changing(|| {
                        let CommitJob { block_num, stores, record, defer_store_fsync, .. } = &job;
                        let took = commit_with_record(
                            *block_num, stores, record, &undo_store, &checkpoint, &base, *defer_store_fsync,
                        )
                        .map_err(|e| format!("commit block {block_num}: {e}"))?;
                        if job.timing {
                            apply_timing::record(job.exec_us, took.commit_us, took.undo_us);
                        }
                        Ok(())
                    });
                    if results_tx.send(res).is_err() {
                        // Applier hung up — nothing left to report to.
                        return;
                    }
                }
            })
            .expect("spawn block-committer thread");
        Self {
            jobs: Some(jobs_tx),
            results: results_rx,
            handle: Some(handle),
        }
    }
}

impl Drop for Committer {
    fn drop(&mut self) {
        // Hang up the job channel, then wait for any in-flight commit
        // to finish — dropping mid-write would be no worse than a
        // crash (the manifest replays), but there's no reason to leave
        // the write racing process exit when a join is this cheap.
        self.jobs = None;
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

/// Depth-1 pipelined block applier over the undo + checkpoint commit
/// path. See the module docs for the execution model.
///
/// Single-consumer by construction: exactly one thread calls `apply` /
/// `flush` (the sync driver's apply loop), and only that thread may
/// read through [`view`](Self::view) while a block is in flight.
/// Readers of the BASE stores (RPC, other tasks) see block N's writes
/// appear as the background commit lands — at most one block behind
/// `view`, exactly like a reader racing the classic path's commit.
pub struct ApplyPipeline {
    base: StateBackends,
    /// `base` with every store wrapped in a [`PendingOverlay`] — what
    /// block execution (and the driver's between-block reads) sees.
    view: StateBackends,
    overlays: Vec<(UndoStoreId, Arc<PendingOverlay>)>,
    /// The in-flight block's account rows in the form they are being
    /// written to disk. `view.accounts` shows the same accounts as executed
    /// (TRC-10 balances inline, so they win over `account-asset` rows that
    /// have not landed yet); undo pre-images for the next block must be the
    /// stored form, and come from here.
    accounts_committed: Arc<PendingOverlay>,
    undo_store: BlockUndoStore,
    checkpoint: CheckPointV2,
    /// Spawned on the first `apply` — drivers that never lead never
    /// pay for a thread.
    committer: Option<Committer>,
    in_flight: bool,
    commit_failed: bool,
}

impl ApplyPipeline {
    pub fn new(
        base: &StateBackends,
        undo_store: BlockUndoStore,
        checkpoint: CheckPointV2,
    ) -> Self {
        let mut overlays: Vec<(UndoStoreId, Arc<PendingOverlay>)> = Vec::new();
        let mut wrap = |id: UndoStoreId, b: &Arc<dyn KvBackend>| -> Arc<dyn KvBackend> {
            let ov = Arc::new(PendingOverlay::new(b.clone()));
            overlays.push((id, ov.clone()));
            ov
        };
        let opt = |overlays: &mut Vec<(UndoStoreId, Arc<PendingOverlay>)>,
                   id: UndoStoreId,
                   b: &Option<Arc<dyn KvBackend>>|
         -> Option<Arc<dyn KvBackend>> {
            b.as_ref().map(|b| {
                let ov = Arc::new(PendingOverlay::new(b.clone()));
                overlays.push((id, ov.clone()));
                ov as Arc<dyn KvBackend>
            })
        };
        use UndoStoreId as Id;
        let view = StateBackends {
            accounts: wrap(Id::Accounts, &base.accounts),
            witnesses: wrap(Id::Witnesses, &base.witnesses),
            votes: wrap(Id::Votes, &base.votes),
            delegation: wrap(Id::Delegation, &base.delegation),
            delegated_resources: wrap(Id::DelegatedResources, &base.delegated_resources),
            dyn_props: wrap(Id::DynProps, &base.dyn_props),
            proposals: wrap(Id::Proposals, &base.proposals),
            name_index: wrap(Id::NameIndex, &base.name_index),
            id_index: wrap(Id::IdIndex, &base.id_index),
            asset_v1: wrap(Id::AssetV1, &base.asset_v1),
            asset_v2: wrap(Id::AssetV2, &base.asset_v2),
            contracts: wrap(Id::Contracts, &base.contracts),
            abi: wrap(Id::Abi, &base.abi),
            exchange_v1: wrap(Id::ExchangeV1, &base.exchange_v1),
            exchange_v2: wrap(Id::ExchangeV2, &base.exchange_v2),
            market_orders: wrap(Id::MarketOrders, &base.market_orders),
            market_account: wrap(Id::MarketAccount, &base.market_account),
            nullifiers: wrap(Id::Nullifiers, &base.nullifiers),
            delegated_resource_account_index: opt(
                &mut overlays,
                Id::DelegatedResourceAccountIndex,
                &base.delegated_resource_account_index,
            ),
            merkle_trees: opt(&mut overlays, Id::MerkleTrees, &base.merkle_trees),
            code: opt(&mut overlays, Id::Code, &base.code),
            storage_row: opt(&mut overlays, Id::StorageRow, &base.storage_row),
            contract_state: opt(&mut overlays, Id::ContractState, &base.contract_state),
            chain: base.chain.clone(),
            block_index: opt(&mut overlays, Id::BlockIndex, &base.block_index),
            witness_schedule: opt(&mut overlays, Id::WitnessSchedule, &base.witness_schedule),
            // Read-only pass-through — never in a block's write-set, so it
            // needs no pending overlay.
            reward_vi: base.reward_vi.clone(),
            // The pending block's balance rows must be visible to the next
            // block's split (row pre-images, stale-row scans).
            account_asset: opt(&mut overlays, Id::AccountAsset, &base.account_asset),
        };
        Self {
            base: base.clone(),
            view,
            overlays,
            accounts_committed: Arc::new(PendingOverlay::new(base.accounts.clone())),
            undo_store,
            checkpoint,
            committer: None,
            in_flight: false,
            commit_failed: false,
        }
    }

    /// The pipeline-consistent state view: base stores plus any
    /// not-yet-committed block. The driver must route every read that
    /// feeds block validation (executed head, block-signer account,
    /// solidified-containment gate) through this — reading base
    /// directly while a block is in flight sees the pre-block state.
    ///
    /// Read-only: writes through this view are rejected by the
    /// overlay. Driver bookkeeping writes (solidified pointer, block
    /// index) keep going to the base stores; those keys are never in
    /// a block's write-set, so the overlay can't mask them.
    pub fn view(&self) -> &StateBackends {
        &self.view
    }

    /// `true` while a block's commit is running (or queued) on the
    /// committer thread.
    pub fn is_pending(&self) -> bool {
        self.in_flight
    }

    /// A commit has failed: nobody knows how much of that block the base stores
    /// have. Only a start, which replays its manifest, puts them in order.
    pub fn commit_failed(&self) -> bool {
        self.commit_failed
    }

    /// Execute `block` against the pipeline view and hand its commit
    /// to the background committer. Equivalent to
    /// `execute_block_with_undo_checkpoint_and_config` except that
    /// durability for this block is deferred to the next
    /// `apply`/`flush` (see module docs).
    ///
    /// On an execution error the previous block's pending commit is
    /// left in flight and the overlay untouched — the failed block
    /// wrote nothing.
    pub fn apply(
        &mut self,
        block: &Block,
        expected_parent: Option<BlockId>,
        config: &ExecConfig,
        original_wire: Option<&[TxWireInfo]>,
    ) -> Result<BlockExecutionReport, BlockExecError> {
        let prepared = self.prepare(block, expected_parent, config, original_wire)?;
        self.join()?;
        self.hand_over(prepared, &|_| Ok(()))
    }

    /// Execute `block`, while the block before may still be being committed.
    pub fn prepare(
        &self,
        block: &Block,
        expected_parent: Option<BlockId>,
        config: &ExecConfig,
        original_wire: Option<&[TxWireInfo]>,
    ) -> Result<Prepared, BlockExecError> {
        let timing = apply_timing::enabled();

        // 1) Execute over the overlay view (sees the previous block's
        //    pending writes).
        let session = BlockSession::wrap(&self.view);
        let t_exec = timing.then(Instant::now);
        let mut report = session.execute(block, expected_parent, config, original_wire)?;
        let exec_us = t_exec.map(|t| t.elapsed().as_micros() as u64).unwrap_or(0);

        // 2) Drain on the applier thread: pre-images read through the
        //    overlay (the true pre-state for this block), batch targets
        //    are the real base stores.
        let mut drained = drain_block_session_over(
            session,
            &self.base,
            config.capture_state_deltas,
            Some(&self.accounts_committed),
        )?;
        report.state_deltas = drained.deltas.take();
        let raw = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
        let block_num = raw.map(|r| r.number).unwrap_or(0);
        Ok(Prepared { block_num, report, drained, defer_store_fsync: config.defer_store_fsync, exec_us, timing })
    }

    /// 3) Join the previous block's commit before retiring its overlay. (Almost
    /// always already done — commit is the short phase.) `Ok` means that every block
    /// handed over is committed. The view goes on as it is.
    pub fn join(&mut self) -> Result<(), BlockExecError> {
        self.join_in_flight()
    }

    /// Leave the commit of a prepared block to the background, after `record` has seen
    /// it. The block before must be joined.
    pub fn hand_over(
        &mut self,
        prepared: Prepared,
        record: crate::RecordBlock<'_>,
    ) -> Result<BlockExecutionReport, BlockExecError> {
        self.join_in_flight()?;
        let Prepared { block_num, report, drained, defer_store_fsync, exec_us, timing } = prepared;
        record(&report).map_err(crate::not_recorded)?;

        // 4) Park this block's writes in the overlay so the NEXT
        //    block's execution (and the driver's reads) see them while
        //    the committer works.
        for (id, ov) in &self.overlays {
            let committed = drained.stores.iter().find(|(sid, _, _)| sid == id);
            if *id == UndoStoreId::Accounts {
                match committed {
                    Some((_, _, ops)) => self.accounts_committed.replace_with(ops),
                    None => self.accounts_committed.clear(),
                }
                if let Some(as_executed) = &drained.accounts_as_executed {
                    ov.replace_with(as_executed);
                    continue;
                }
            }
            match committed {
                Some((_, _, ops)) => ov.replace_with(ops),
                None => ov.clear(),
            }
        }

        // 5) Queue the durable work.
        let committer = self.committer.get_or_insert_with(|| {
            Committer::spawn(
                self.base.clone(),
                self.undo_store.clone(),
                self.checkpoint.clone(),
            )
        });
        let job = CommitJob {
            block_num,
            stores: drained.stores,
            record: drained.record,
            defer_store_fsync,
            exec_us,
            timing,
        };
        committer
            .jobs
            .as_ref()
            .expect("committer job channel open")
            .send(job)
            .map_err(|_| commit_err("committer thread exited"))?;
        self.in_flight = true;

        Ok(report)
    }

    /// Wait for any in-flight commit and retire the overlay (view ==
    /// base again). Call at the end of an apply batch, and before any
    /// path that mutates or reads base stores directly (reorg,
    /// rollback, shutdown).
    ///
    /// An `Err` means the previous block's commit failed: its writes
    /// may be partially applied to the base stores, exactly like a
    /// classic-path commit error — the fsync'd manifest replays them
    /// to a consistent state on restart. The overlay is cleared either
    /// way so the view never wedges on a dead block.
    pub fn flush(&mut self) -> Result<(), BlockExecError> {
        let res = self.join_in_flight();
        self.clear_overlays();
        res
    }

    fn clear_overlays(&self) {
        for (_, ov) in &self.overlays {
            ov.clear();
        }
        self.accounts_committed.clear();
    }

    fn join_in_flight(&mut self) -> Result<(), BlockExecError> {
        if !self.in_flight {
            return Ok(());
        }
        self.in_flight = false;
        let committer = self
            .committer
            .as_ref()
            .expect("in_flight implies a committer");
        match committer.results.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(msg)) => {
                self.commit_failed = true;
                // The pending block is broken on disk (manifest replay
                // repairs on restart); don't keep serving its writes.
                self.clear_overlays();
                Err(commit_err(&msg))
            }
            Err(_) => {
                self.commit_failed = true;
                self.clear_overlays();
                Err(commit_err("committer thread died"))
            }
        }
    }
}

fn commit_err(msg: &str) -> BlockExecError {
    BlockExecError::Checkpoint(CheckpointError::Unfinished(format!("pipelined apply: {msg}")))
}
