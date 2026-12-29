//! What the node writes of a block, by whichever way it takes it: from a peer, on a
//! change of branch, back to the old one, or made by itself.
//!
//! The order is always the same: the block itself, its name in the index of blocks, where
//! its transactions are and what they did, and then the state, whose commit makes it the last
//! block. Only when that is known to have succeeded may clients see it
//! ([`tron_rpc::FilterRegistry::show`]), and then it is announced. So up to the last block everything is there, and whatever
//! a failure or a stop in between leaves is above it, where [`ChainNames::unname_above`]
//! takes it away.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tron_chainbase::{
    BlockIndexStore, BlockUndoStore, ChainTransactions, CheckPointV2, DynamicPropertiesStore, KvBackend, StoreError,
    TransactionRetStore,
};
use tron_executor::{BlockCommitObserver, BlockExecError, BlockExecutionReport, RecordBlock, StateBackends};
use tron_proto::Block;
use tron_rpc::LastBlock;
use tron_types::BlockId;

use crate::index_hook::IndexHook;

/// Why a block is not the last one now.
#[derive(Debug)]
pub(crate) enum NotApplied {
    /// The block breaks a rule of the chain that is judged without executing it: no
    /// difference between what it says of its results and what this node computes, but for
    /// an `OUT_OF_TIME` where no clock is looked at.
    Refused(String),
    /// The block is at fault.
    Block(String),
    /// A store is at fault, and the state is what it was.
    Store(String),
    /// The state could not be committed, and nobody knows how much of it was. The next
    /// start puts it in order from what the commit wrote down first.
    Commit(String),
}

impl std::fmt::Display for NotApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Refused(reason) | Self::Block(reason) | Self::Store(reason) | Self::Commit(reason)) = self;
        f.write_str(reason)
    }
}

/// A block that was executed and committed, and its results as they were stored.
pub(crate) type Applied = (BlockExecutionReport, Option<crate::index_hook::StoredResults>);

/// Execute `block` with `run`, which stores where its transactions are and the results
/// before it commits the state. `settings`, where the final height is stored, are synced before a maintenance.
pub(crate) fn execute(
    block: &Block,
    owed: &crate::final_height::Owed,
    settings: &Arc<dyn KvBackend>,
    chain: Option<&ChainTransactions>,
    hook: Option<&IndexHook>,
    run: impl FnOnce(RecordBlock<'_>) -> Result<BlockExecutionReport, BlockExecError>,
) -> Result<Applied, NotApplied> {
    let results = OnceLock::new();
    let stored = AtomicBool::new(false);
    let store = |report: &BlockExecutionReport| {
        if report.maintenance.is_some() {
            owed.make_durable(settings).map_err(|e| format!("the final height before a maintenance: {e}"))?;
        }
        if let Some(chain) = chain {
            enter(chain, block, report).map_err(|e| format!("transactions of the block: {e}"))?;
        }
        if let Some(hook) = hook {
            let ret = hook.store_results(block, &report.block_id, report);
            let _ = results.set(ret.map_err(|e| format!("results of the block: {e}"))?);
        }
        stored.store(true, Ordering::Relaxed);
        Ok(())
    };
    match run(&store) {
        Ok(report) => Ok((report, results.into_inner())),
        Err(e) if e.is_unfinished() || stored.load(Ordering::Relaxed) => Err(NotApplied::Commit(format!("{e:?}"))),
        Err(e) if is_store_failure(&e) => Err(NotApplied::Store(format!("{e:?}"))),
        Err(e) if e.is_refusal() => Err(NotApplied::Refused(e.to_string())),
        Err(e) => Err(NotApplied::Block(format!("{e:?}"))),
    }
}

/// Run one commit, of a block that is applied or taken back. If it fails the state is asked
/// what it is: with the same last block as before and no checkpoint left nothing was
/// written, and only a store is at fault. Otherwise nobody knows.
pub(crate) fn commit_once<T>(
    state: &StateBackends,
    undo: &BlockUndoStore,
    checkpoint: &CheckPointV2,
    commit: impl FnOnce() -> Result<T, NotApplied>,
) -> Result<T, NotApplied> {
    let props = DynamicPropertiesStore::new(state.dyn_props.clone());
    let before = props.latest_block_header_hash();
    commit().map_err(|failure| {
        let NotApplied::Commit(reason) = failure else { return failure };
        let same = matches!((before, props.latest_block_header_hash()), (Ok(before), Ok(now)) if before == now);
        if !same || !checkpoint.list().is_ok_and(|left| left.is_empty()) {
            return NotApplied::Commit(reason);
        }
        undo.not_broken();
        NotApplied::Store(reason)
    })
}

/// The chain has the transactions of `block` from now on.
pub fn enter(chain: &ChainTransactions, block: &Block, report: &BlockExecutionReport) -> Result<(), StoreError> {
    let parent = <[u8; 32]>::try_from(crate::index_hook::parent_id(block)).unwrap_or_default();
    let ids: Vec<_> = report.tx_results.iter().map(|result| result.tx_id).collect();
    chain.record(&report.block_id, &BlockId::from_raw(parent), tron_types::wire::block_time(block), &ids)
}

pub(crate) fn is_store_failure(e: &BlockExecError) -> bool {
    match e {
        BlockExecError::Checkpoint(_) | BlockExecError::Kv(_) => true,
        BlockExecError::Store(e) => e.is_store_failure(),
        _ => false,
    }
}

/// Those who are told how far clients may see the chain: the filters of the hook, or
/// without one those of the subscriptions. They are the same where there are both.
pub(crate) fn filters_of<'a>(
    hook: Option<&'a IndexHook>,
    pubsub: Option<&'a Arc<tron_rpc::PubSubBroker>>,
) -> Option<&'a tron_rpc::FilterRegistry> {
    hook.and_then(IndexHook::filters).or(pubsub.map(|broker| &**broker.filters()))
}

/// A block as clients are told of the last one.
pub(crate) fn as_last(id: &BlockId, block: &Block) -> LastBlock {
    let raw = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
    LastBlock { id: *id, time: raw.map_or(0, |raw| raw.timestamp) }
}

/// Lets the recorder for the partners of a cluster see the block before its results are
/// stored.
pub(crate) struct Recorded<'a> {
    pub partners: &'a dyn BlockCommitObserver,
    pub store: RecordBlock<'a>,
}

impl BlockCommitObserver for Recorded<'_> {
    fn prepare(
        &self,
        block: &Block,
        report: &BlockExecutionReport,
        undo: &tron_chainbase::BlockUndoRecord,
    ) -> Result<(), String> {
        self.partners.prepare(block, report, undo)?;
        (self.store)(report)
    }
}

/// How far above the last block names are looked for. No change of branch goes deeper.
const NAMES_ABOVE: i64 = 1024;

/// The blocks of the chain by height, with their results.
pub(crate) struct ChainNames<'a> {
    pub blocks: &'a Arc<dyn KvBackend>,
    pub index: Option<&'a Arc<dyn KvBackend>>,
    pub hook: Option<&'a IndexHook>,
    /// Whoever answers from both stores asks there whether a name has changed meanwhile.
    pub filters: Option<&'a tron_rpc::FilterRegistry>,
}

impl ChainNames<'_> {
    /// Let `id` be the block of its height. Results kept there for another block are
    /// taken away before, and those of `id` are stored after: whenever the node is read
    /// or stopped, results are never those of a block the index does not name. Whoever
    /// reads them relies on it (`tron_rpc::methods`).
    pub fn name(&self, id: &BlockId) -> Result<(), StoreError> {
        let Some(index) = self.index else { return Ok(()) };
        let index = BlockIndexStore::new(index.clone());
        match index.get(id.num() as i64) {
            Ok(there) if there == *id => return Ok(()),
            Ok(_) => self.forget_results(id.num() as i64)?,
            Err(StoreError::NotFound) => {}
            Err(e) => return Err(e),
        }
        index.put(id)
    }

    /// The commit of the state is durable, so the block and its name must be before it: a
    /// power loss may not leave a last block that the stores do not know.
    pub fn make_durable(&self) -> Result<(), StoreError> {
        self.blocks.sync_wal()?;
        if let Some(index) = self.index {
            index.sync_wal()?;
        }
        Ok(())
    }

    /// Take away every name above the last block `head`, with the results, from the top
    /// down, so that a stop leaves no gap below the rest. Returns the blocks they were of.
    pub fn unname_above(&self, head: i64) -> Result<Vec<BlockId>, StoreError> {
        let Some(backend) = self.index else { return Ok(Vec::new()) };
        let index = BlockIndexStore::new(backend.clone());
        let mut names = Vec::new();
        for num in head + 1..=head + NAMES_ABOVE {
            match index.get(num) {
                Ok(id) => names.push(id),
                Err(StoreError::NotFound) => break,
                Err(e) => return Err(e),
            }
        }
        for num in (head + 1..=head + names.len() as i64).rev() {
            self.forget_results(num)?;
            index.delete(num)?;
        }
        if !names.is_empty() {
            backend.sync_wal()?;
        }
        Ok(names)
    }

    /// The block of this height is about to be another one, or none.
    pub fn forget_results(&self, num: i64) -> Result<(), StoreError> {
        if let Some(filters) = self.filters {
            filters.block_renamed();
        }
        if let Some(hook) = self.hook {
            hook.results().delete(&TransactionRetStore::key_for(num))?;
            hook.results().sync_wal()?;
        }
        Ok(())
    }
}

/// How long no block is tried after a store has failed.
const STORE_PAUSE: Duration = Duration::from_secs(1);

/// A store fails, and the state is what it was.
#[derive(Debug)]
struct Failing {
    /// When a block is tried again.
    again: Instant,
    /// The block that was under commit already when it failed. That it ends says nothing.
    handed_over: Option<i64>,
    /// Whether an event has been made of it.
    told: bool,
}

fn tell_of_a_failing_store(num: i64, reason: &str) {
    crate::critical_notifications::report(
        critical_notify::CriticalEvent::new(
            "node_store_failing",
            "a store of the TRON node fails; the block is tried again until it works",
        )
        .fingerprint(reason)
        .context("block", num),
        false,
    );
}

/// Set once the stores may not agree with one another any more. No block is taken or
/// produced from then on, and nobody reads the state: only a new start puts the stores in
/// order.
#[derive(Debug, Default)]
pub(crate) struct Halt {
    stopped: AtomicBool,
    /// Ends the process, where the node is one.
    end: OnceLock<fn(&str)>,
    /// Why the last block is not known, once that has been told.
    unknown: Mutex<Option<String>>,
    /// Whether there is anything in `failing`. While the stores work a block asks this alone.
    fails: AtomicBool,
    failing: Mutex<Option<Failing>>,
    /// What those who follow the events of blocks are told to be final.
    pub final_to_tell: crate::storage::FinalToTell,
    /// The final height that is not written yet.
    pub final_owed: crate::final_height::Owed,
    /// The blocks a repair has taken back though they were final (see [`crate::final_blocks`]).
    awaited: OnceLock<crate::final_blocks::FinalBlocks>,
}

impl Halt {
    /// Asked for once, at the start: at the heights of `blocks` no other ones are taken.
    pub fn await_blocks(&self, blocks: crate::final_blocks::FinalBlocks) {
        let _ = self.awaited.set(blocks);
    }

    /// Whether another block than `id` was final at its height.
    pub fn another_was_final(&self, id: &BlockId) -> bool {
        self.awaited.get().and_then(|blocks| blocks.get(&(id.num() as i64))).is_some_and(|was_final| was_final != id)
    }

    /// Which block was final at `height`, if a repair has taken it back.
    pub fn awaited_at(&self, height: i64) -> Option<BlockId> {
        self.awaited.get()?.get(&height).copied()
    }

    /// Whether the block after `last` is one that was final: it comes from the others and is not made.
    pub fn awaits_after(&self, last: i64) -> bool {
        self.awaited.get().is_some_and(|blocks| blocks.range(last.saturating_add(1)..).next().is_some())
    }

    pub fn is_set(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// Which block is the last one was asked, before a block is taken or made, and with
    /// `Err(reason)` it cannot be told. None is taken or made then, but every one is asked for
    /// again: the node stands still, and goes on by itself if it can be told later. It is told
    /// of once, and not with every block that comes.
    pub fn last_block(&self, known: Result<(), &str>) {
        let mut unknown = self.unknown.lock().unwrap_or_else(|held| held.into_inner());
        let Err(reason) = known else {
            if unknown.take().is_some() {
                tracing::info!("the last block is known again; blocks are taken");
            }
            return;
        };
        if unknown.as_deref() == Some(reason) {
            return;
        }
        *unknown = Some(reason.into());
        tracing::error!(reason, "which block is the last one cannot be told; none is taken or produced");
        crate::critical_notifications::report(
            critical_notify::CriticalEvent::new(
                "node_last_block_unknown",
                "TRON node cannot tell which block is its last one and takes none",
            )
            .fingerprint(reason),
            false,
        );
    }

    /// Whether it stands still as [`Self::last_block`] has told.
    pub fn last_block_is_unknown(&self) -> bool {
        self.unknown.lock().unwrap_or_else(|held| held.into_inner()).is_some()
    }

    fn failing(&self) -> std::sync::MutexGuard<'_, Option<Failing>> {
        self.failing.lock().unwrap_or_else(|held| held.into_inner())
    }

    /// Block `num` was not applied for a store failed, and nothing of it was written. It is tried
    /// again after a pause, as long as it takes. Of all failures in a row only the first is told.
    /// `handed_over`: the block before it, if that is under commit still.
    pub fn store_failed(&self, num: i64, reason: &str, handed_over: Option<i64>) {
        if !self.pause(handed_over, true) {
            tell_of_a_failing_store(num, reason);
        }
    }

    /// Block `num` was not applied for the last block cannot be told, of which [`Self::last_block`] makes the
    /// event. It is tried again after the same pause.
    pub fn wait_for_the_last_block(&self, handed_over: Option<i64>) {
        self.pause(handed_over, false);
    }

    /// The pause begins anew. `telling`: an event is made of the failure now. Whether one was made before.
    fn pause(&self, handed_over: Option<i64>, telling: bool) -> bool {
        let mut failing = self.failing();
        self.fails.store(true, Ordering::Relaxed);
        let told = failing.as_ref().is_some_and(|failing| failing.told);
        *failing = Some(Failing { again: Instant::now() + STORE_PAUSE, handed_over, told: told || telling });
        told
    }

    /// The producer could not make block `num`, for a store failed. It asks every 500 ms by itself, so
    /// it does not put off when the drivers try again. Told as in [`Self::store_failed`].
    pub fn production_failed(&self, num: i64, reason: &str) {
        let first = {
            let mut failing = self.failing();
            self.fails.store(true, Ordering::Relaxed);
            let failing = failing.get_or_insert_with(|| Failing { again: Instant::now(), handed_over: None, told: false });
            !std::mem::replace(&mut failing.told, true)
        };
        if first {
            tell_of_a_failing_store(num, reason);
        }
    }

    /// Block `num` is committed.
    pub fn store_works(&self, num: i64) {
        if !self.fails.load(Ordering::Relaxed) {
            return;
        }
        let mut failing = self.failing();
        if failing.as_ref().is_some_and(|failing| failing.handed_over.is_none_or(|before| num > before)) {
            *failing = None;
            self.fails.store(false, Ordering::Relaxed);
            tracing::info!(block = num, "the stores work again; blocks are applied");
        }
    }

    /// Whether to wait before a block is tried.
    pub fn pauses(&self) -> bool {
        self.fails.load(Ordering::Relaxed)
            && self.failing().as_ref().is_some_and(|failing| Instant::now() < failing.again)
    }

    /// What is left of the pause.
    pub fn pause_left(&self) -> Duration {
        match self.fails.load(Ordering::Relaxed) {
            true => self.failing().as_ref().map_or(Duration::ZERO, |failing| failing.again.saturating_duration_since(Instant::now())),
            false => Duration::ZERO,
        }
    }

    /// Whether a store has failed and no block was committed since.
    pub fn a_store_fails(&self) -> bool {
        self.fails.load(Ordering::Relaxed)
    }

    /// When the pause ends, while a store fails.
    #[cfg(test)]
    pub fn pause_ends(&self) -> Option<Instant> {
        self.failing().as_ref().map(|failing| failing.again)
    }

    /// The pause ends `after` from now: so no test depends on how fast it runs.
    #[cfg(test)]
    pub fn end_pause(&self, after: Duration) {
        if let Some(failing) = &mut *self.failing() {
            failing.again = Instant::now() + after;
        }
    }

    pub fn then(&self, end: fn(&str)) {
        let _ = self.end.set(end);
    }

    pub fn set(&self, reason: &str) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        let end = self.end.get();
        tracing::error!(reason, "the stores cannot be written; no block is taken or produced until the node is started again");
        crate::critical_notifications::report(
            critical_notify::CriticalEvent::new(
                "node_stores_failed",
                "TRON node cannot write its stores and takes no block until it is started again",
            )
            .fingerprint(reason),
            end.is_some(),
        );
        if let Some(end) = end {
            end(reason);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Halt;

    /// How often `told` is written down at the level error while `run` runs.
    fn errors(run: impl FnOnce()) -> usize {
        use std::sync::{atomic::{AtomicUsize, Ordering}, Arc};
        struct Count(Arc<AtomicUsize>);
        impl tracing::Subscriber for Count {
            fn enabled(&self, about: &tracing::Metadata<'_>) -> bool {
                *about.level() == tracing::Level::ERROR
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, _: &tracing::Event<'_>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }
        let told = Arc::new(AtomicUsize::new(0));
        tracing::subscriber::with_default(Count(told.clone()), run);
        told.load(Ordering::SeqCst)
    }

    /// Ten failures in a row are one event. The block before, whose commit was under way already,
    /// does not end the row when it ends well, the failed one does; then the next failure is told.
    #[test]
    fn a_store_that_fails_is_told_of_once_until_a_block_is_committed() {
        use crate::critical_notifications::sent;
        let halt = Halt::default();
        sent::take();
        halt.store_works(1);
        assert!(!halt.pauses());
        for _ in 0..10 {
            halt.store_failed(3, "a full disk", Some(2));
            assert!(halt.pauses() && !halt.is_set());
            halt.store_works(2);
            assert!(halt.pauses(), "block 2 was handed over before");
        }
        assert_eq!(sent::take(), ["node_store_failing"]);
        halt.store_failed(3, "a full disk", None);
        assert_eq!(sent::take(), [""; 0]);
        halt.store_works(3);
        assert!(!halt.pauses());
        halt.store_failed(4, "a full disk", None);
        assert_eq!(sent::take(), ["node_store_failing"]);
    }

    /// A pause for a last block that is not known makes no event of a store. A failure in the same row does,
    /// once, whoever has it.
    #[test]
    fn a_wait_for_the_last_block_hides_no_failing_store() {
        use crate::critical_notifications::sent;
        for by_producer in [false, true] {
            let halt = Halt::default();
            sent::take();
            halt.wait_for_the_last_block(None);
            assert!(halt.pauses());
            assert_eq!(sent::take(), [""; 0]);
            for _ in 0..3 {
                match by_producer {
                    true => halt.production_failed(3, "a full disk"),
                    false => halt.store_failed(3, "a full disk", None),
                }
                halt.wait_for_the_last_block(None);
            }
            assert_eq!(sent::take(), ["node_store_failing"], "by the producer: {by_producer}");
            halt.store_works(3);
            assert!(!halt.pauses());
        }
    }

    /// The producer tells of a failure as the drivers do, and never moves their pause.
    #[test]
    fn a_producer_that_fails_puts_no_try_off() {
        use crate::critical_notifications::sent;
        let halt = Halt::default();
        sent::take();
        for _ in 0..3 {
            halt.production_failed(3, "a bad sector");
            assert!(!halt.pauses());
        }
        halt.store_failed(3, "a full disk", Some(2));
        let ends = halt.pause_ends();
        halt.production_failed(3, "a bad sector");
        assert_eq!((halt.pause_ends(), sent::take()), (ends, vec!["node_store_failing"]));
        halt.store_works(2);
        assert_eq!(halt.pause_ends(), ends, "block 2 was handed over before");
        halt.store_works(3);
        halt.production_failed(4, "a bad sector");
        assert_eq!(sent::take(), ["node_store_failing"]);
    }

    /// The time itself, for the other tests end the pause by hand.
    #[test]
    fn a_block_is_tried_again_a_second_after_a_failure() {
        let halt = Halt::default();
        let begun = std::time::Instant::now();
        halt.store_failed(3, "a full disk", None);
        while halt.pauses() {
            assert!(begun.elapsed() < std::time::Duration::from_secs(60), "the pause does not end");
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(begun.elapsed() >= std::time::Duration::from_secs(1));
    }

    #[test]
    fn a_last_block_that_is_not_known_is_told_of_once_until_it_is_known_again() {
        let halt = Halt::default();
        for (reason, times) in [("no name", 1), ("no name", 0), ("another name", 1)] {
            assert_eq!(errors(|| halt.last_block(Err(reason))), times, "{reason}");
            assert!(halt.last_block_is_unknown() && !halt.is_set());
        }
        halt.last_block(Ok(()));
        assert!(!halt.last_block_is_unknown());
        assert_eq!(errors(|| halt.last_block(Err("another name"))), 1);
    }
}
