//! Filters of the `eth_newFilter` family: what a program asks for again and
//! again with `eth_getFilterChanges`.
//!
//! The registry is told of every block that is applied. When a block does not
//! follow the last one, the chain has changed its branch: the blocks of the old
//! one are gone, the newest first, before those of the new one come (java
//! `Manager.reOrgLogsFilter`, `reApplyBlockEvents`). Every filter reads on from
//! the place it has reached in this list, so that it also learns of a branch that
//! came and went between two questions.
//!
//! A filter nobody has asked for five minutes is dropped.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use serde_json::Value;
use tron_chainbase::{DynamicPropertiesStore, KvBackend, StoreError};
use tron_proto::TransactionInfo;
use tron_types::BlockId;

use crate::last_block::{LastBlock, Rows, Seen};

/// Inactivity timeout for an idle filter. Matches go-ethereum's default.
pub const FILTER_TIMEOUT: Duration = Duration::from_secs(5 * 60);

/// How many filters there may be at a time, those of all clients together.
/// java-tron's defaults of `maxLogFilterNum` and `maxBlockFilterNum`.
const MAX_LOG_FILTERS: usize = 20_000;
const MAX_BLOCK_FILTERS: usize = 50_000;

/// Of how many of the last blocks the logs are kept. A change of branch goes
/// back to the last final block at most, some twenty blocks as a rule.
const KEPT_BLOCKS: usize = 100;

/// What a registered filter is watching for.
#[derive(Debug, Clone)]
pub enum FilterKind {
    /// Block-range scan, same fields as `eth_getLogs`.
    Log(LogFilter),
    /// New block hashes since last poll.
    BlockHeader,
    /// New pending transactions. Never reports any: `eth_subscribe` tells of them.
    PendingTransaction,
}

#[derive(Debug, Clone, Default)]
pub struct LogFilter {
    /// The one block it is of, whatever branch the chain takes. The range is its
    /// height then.
    pub block: Option<BlockId>,
    /// Lower bound block number, inclusive.
    pub from_block: i64,
    /// Upper bound block number, inclusive. `i64::MAX` = follow head.
    pub to_block: i64,
    /// Addresses (any-of). Empty = match any.
    pub addresses: Vec<Vec<u8>>,
    /// Position-sensitive topic filter. Empty inner = match-any at that position.
    pub topics: Vec<Vec<Vec<u8>>>,
}

impl LogFilter {
    /// Whether it asks for the logs of this block.
    pub fn takes(&self, id: &BlockId) -> bool {
        match self.block {
            Some(block) => block == *id,
            None => (self.from_block..=self.to_block).contains(&(id.num() as i64)),
        }
    }
}

/// A block that has become part of the chain, or is no part of it any more.
#[derive(Clone)]
pub struct BlockEvent {
    pub id: BlockId,
    pub removed: bool,
    /// The logs of its transactions. `None` for a block so old that it cannot be
    /// removed: they are read from the store.
    pub logs: Option<Arc<Vec<Logs>>>,
}

/// The logs of one transaction, with its place in the block. The result has nothing but them and
/// what tells whose they are.
pub type Logs = (usize, TransactionInfo);

fn logs_of(infos: Vec<TransactionInfo>) -> Vec<Logs> {
    let with_logs = infos.into_iter().enumerate().filter(|(_, info)| !info.log.is_empty());
    let alone = |info: TransactionInfo| TransactionInfo {
        id: info.id,
        block_number: info.block_number,
        block_time_stamp: info.block_time_stamp,
        log: info.log,
        ..Default::default()
    };
    with_logs.map(|(place, info)| (place, alone(info))).collect()
}

struct Entry {
    kind: FilterKind,
    /// The number of the next event to report.
    next: u64,
    /// Last time the filter was made or asked for.
    last_seen: Instant,
}

#[derive(Default)]
struct Inner {
    filters: HashMap<u128, Entry>,
    /// The last blocks of the chain, whether there are filters or not: a filter is
    /// told of the removal of blocks older than itself too.
    chain: VecDeque<BlockEvent>,
    /// What the filters have not all been told yet.
    events: VecDeque<BlockEvent>,
    /// The number of the first of `events`.
    first: u64,
}

impl Inner {
    fn end(&self) -> u64 {
        self.first + self.events.len() as u64
    }

    /// Drops filters nobody asks for any more, and what all others have been told.
    fn clean(&mut self) {
        self.filters.retain(|_, entry| entry.last_seen.elapsed() < FILTER_TIMEOUT);
        let end = self.end();
        let first = self.filters.values().map(|entry| entry.next).min().unwrap_or(end);
        self.events.drain(..(first - self.first) as usize);
        self.first = first;
    }

    fn tell(&mut self, event: BlockEvent) {
        if !self.filters.is_empty() {
            self.events.push_back(event);
        }
    }
}

/// Where java-tron would begin a sync: the last block less the layers of its store
/// (`Manager.fetchSyncBeginNumber`). A node that has just started has no layer, and
/// every block puts one more there. Before it does, the lowest are written down as
/// far as the final block allows that was known after the block before
/// (`SnapshotManager.buildSession`, `Manager.updateDynamicProperties`): two are kept
/// below the blocks above that one. A block taken back takes its layer away.
struct SyncBegin {
    props: Arc<DynamicPropertiesStore>,
    /// Where it begins, and the final block after the last block applied. `None` as
    /// long as the start could not be read.
    now: Mutex<Option<(i64, i64)>>,
}

impl SyncBegin {
    fn new(props: Arc<DynamicPropertiesStore>) -> Self {
        let now = Mutex::new(Self::read(&props).ok());
        Self { props, now }
    }

    /// The last block and the last final one.
    fn read(props: &DynamicPropertiesStore) -> Result<(i64, i64), StoreError> {
        let head = props.try_latest_block_header_number()?.unwrap_or(0);
        Ok((head, props.try_latest_solidified_block_num()?.unwrap_or(0)))
    }

    fn now(&self) -> MutexGuard<'_, Option<(i64, i64)>> {
        self.now.lock().unwrap_or_else(|held| held.into_inner())
    }

    fn block_applied(&self) {
        // What this block cannot say the next one does.
        let Ok((head, last_final)) = Self::read(&self.props) else { return };
        let mut now = self.now();
        let begin = now.map_or(head, |(begin, before)| begin.max(before - 1));
        *now = Some((begin, last_final));
    }

    fn begin(&self) -> Result<i64, StoreError> {
        if let Some((begin, _)) = *self.now() {
            return Ok(begin);
        }
        let read = Self::read(&self.props)?;
        Ok(self.now().get_or_insert(read).0)
    }
}

/// The filters of all clients, shared by whoever applies blocks and whoever
/// answers.
#[derive(Default)]
pub struct FilterRegistry {
    /// See [`FilterRegistry::branch`].
    renamed: AtomicU64,
    /// See [`FilterRegistry::show`].
    shown: RwLock<Option<LastBlock>>,
    inner: Mutex<Inner>,
    sync_begin: OnceLock<SyncBegin>,
}

impl FilterRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// How often a height of the chain has changed its block. Whoever reads the index
    /// of blocks and then something else that is kept by height asks before and after:
    /// if it is the same, no height was given to another block and back in between.
    pub fn branch(&self) -> u64 {
        self.renamed.load(Ordering::SeqCst)
    }

    /// Told by whoever applies blocks when a height that has a block is about to have
    /// another one or none, before anything of the old one is taken away.
    pub fn block_renamed(&self) {
        self.renamed.fetch_add(1, Ordering::SeqCst);
    }

    /// Clients may see the chain up to `last` and nothing above it. Told by whoever applies
    /// blocks: when the node starts, once a commit is known to have succeeded and before
    /// anybody is told of the block, and before the first block of a branch is taken back,
    /// with the one below it.
    pub fn show(&self, last: LastBlock) {
        let mut shown = self.shown.write().unwrap_or_else(PoisonError::into_inner);
        let before = shown.replace(last);
        // Counted under the lock: whoever sees that the chain ends lower finds the new count as well.
        if before.is_some_and(|before| before.id != last.id && last.num() <= before.num()) {
            self.block_renamed();
        }
    }

    /// The last block clients may see, `None` before the first [`Self::show`].
    pub fn last_shown(&self) -> Option<LastBlock> {
        *self.shown.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// `rows` as clients may see them, see [`crate::last_block`].
    pub fn seen(self: &Arc<Self>, rows: Arc<dyn KvBackend>, what: Rows) -> Arc<dyn KvBackend> {
        Arc::new(Seen::new(rows, what, self.clone()))
    }

    /// The node starts with the chain as `props` has it. Later calls change nothing.
    pub fn start(&self, props: &Arc<DynamicPropertiesStore>) {
        self.sync_begin.get_or_init(|| SyncBegin::new(props.clone()));
    }

    /// `startingBlock` of `eth_syncing`.
    pub fn sync_begin(&self) -> Result<i64, StoreError> {
        self.sync_begin.get().map_or(Ok(0), SyncBegin::begin)
    }

    /// A panic of whoever held the lock may have left the filters half changed. They
    /// are forgotten then, as after a start, and blocks are applied all the same.
    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|held| {
            let mut inner = held.into_inner();
            *inner = Inner::default();
            self.inner.clear_poison();
            inner
        })
    }

    /// The block `id` after `parent` is the last one now, and its results can be
    /// read. A block that is in the chain already changes nothing.
    pub fn block_applied(&self, id: BlockId, parent: &[u8], infos: Vec<TransactionInfo>) {
        if let Some(begin) = self.sync_begin.get() {
            begin.block_applied();
        }
        let mut inner = self.lock();
        if inner.chain.iter().any(|block| block.id == id) {
            return;
        }
        inner.clean();
        while let Some(mut gone) = inner.chain.pop_back() {
            if gone.id.as_bytes().as_slice() == parent {
                inner.chain.push_back(gone);
                break;
            }
            // Blocks were left out in between. Nothing is known of those before.
            if gone.id.num() < id.num() {
                inner.chain.clear();
                break;
            }
            gone.removed = true;
            inner.tell(gone);
        }
        let block = BlockEvent { id, removed: false, logs: Some(Arc::new(logs_of(infos))) };
        inner.tell(block.clone());
        inner.chain.push_back(block);
        if inner.chain.len() > KEPT_BLOCKS {
            let old = inner.chain.pop_front().map(|block| block.id);
            // It is among the last events, if it is there at all.
            let event = inner.events.iter_mut().rev().find(|e| !e.removed && Some(e.id) == old);
            if let Some(event) = event {
                event.logs = None;
            }
        }
    }

    /// A new filter. It is told of all that happens from now on. The error is the
    /// text of java-tron.
    pub fn create(&self, kind: FilterKind) -> Result<u128, String> {
        let (limit, what) = match kind {
            FilterKind::Log(_) => (MAX_LOG_FILTERS, "log"),
            FilterKind::BlockHeader | FilterKind::PendingTransaction => (MAX_BLOCK_FILTERS, "block"),
        };
        self.create_within(limit, what, kind)
    }

    fn create_within(&self, limit: usize, what: &str, kind: FilterKind) -> Result<u128, String> {
        let is_log = |kind: &FilterKind| matches!(kind, FilterKind::Log(_));
        // Random, so that nobody finds the filter of another by counting.
        let mut id = [0u8; 16];
        getrandom::getrandom(&mut id).map_err(|e| format!("CSPRNG: {e}"))?;
        let id = u128::from_be_bytes(id);

        let mut inner = self.lock();
        inner.clean();
        let same = inner.filters.values().filter(|e| is_log(&e.kind) == is_log(&kind)).count();
        if same >= limit {
            return Err(format!("exceed max {what} filters: {limit}, try again later"));
        }
        let next = inner.end();
        inner.filters.insert(id, Entry { kind, next, last_seen: Instant::now() });
        Ok(id)
    }

    /// Remove a filter. Returns `true` if it was present.
    pub fn uninstall(&self, id: u128) -> bool {
        self.lock().filters.remove(&id).is_some()
    }

    /// The filter and all that has happened since it was asked for last. `None`
    /// if there is no such filter.
    pub fn changes(&self, id: u128) -> Option<(FilterKind, Vec<BlockEvent>)> {
        let (kind, events, upto) = self.news(id)?;
        self.told(id, upto);
        Some((kind, events))
    }

    /// [`Self::changes`] that will be given again until [`Self::told`] is called with
    /// the place that comes last here: an answer may fail for want of the results.
    pub fn news(&self, id: u128) -> Option<(FilterKind, Vec<BlockEvent>, u64)> {
        let mut inner = self.lock();
        inner.clean();
        let (first, end) = (inner.first, inner.end());
        let entry = inner.filters.get_mut(&id)?;
        entry.last_seen = Instant::now();
        let (kind, from) = (entry.kind.clone(), entry.next);
        let events = inner.events.range((from - first) as usize..).cloned().collect();
        Some((kind, events, end))
    }

    /// Whoever asks for the filter knows of all before the place `upto`.
    pub fn told(&self, id: u128, upto: u64) {
        if let Some(entry) = self.lock().filters.get_mut(&id) {
            entry.next = entry.next.max(upto);
        }
    }

    /// The filter alone, for `eth_getFilterLogs`.
    pub fn peek(&self, id: u128) -> Option<FilterKind> {
        let mut inner = self.lock();
        inner.clean();
        let entry = inner.filters.get_mut(&id)?;
        entry.last_seen = Instant::now();
        Some(entry.kind.clone())
    }
}

/// The id of a filter as java-tron writes it: 16 bytes in hex.
pub fn encode_filter_id(id: u128) -> Value {
    Value::String(format!("0x{id:032x}"))
}

/// The filter an id names, with `0x` or without.
pub fn decode_filter_id(s: &str) -> Option<u128> {
    u128::from_str_radix(s.strip_prefix("0x").unwrap_or(s), 16).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_of_a_kind_are_limited_and_have_ids_of_their_own() {
        let filters = FilterRegistry::new();
        let log = || filters.create_within(2, "log", FilterKind::Log(LogFilter::default()));
        let (one, two) = (log().unwrap(), log().unwrap());
        assert_ne!(one, two);
        assert_eq!(log().unwrap_err(), "exceed max log filters: 2, try again later");
        // The others are counted by themselves, and a place can be free again.
        filters.create(FilterKind::BlockHeader).unwrap();
        assert!(filters.uninstall(one));
        assert!(!filters.uninstall(one));
        log().unwrap();

        let text = encode_filter_id(two);
        let text = text.as_str().unwrap();
        assert_eq!(text.len(), 34);
        assert_eq!((decode_filter_id(text), decode_filter_id(&text[2..])), (Some(two), Some(two)));
        assert_eq!(decode_filter_id("zz"), None);
    }

    fn id(num: u8, branch: u8) -> BlockId {
        let mut id = [branch; 32];
        id[..8].copy_from_slice(&u64::from(num).to_be_bytes());
        BlockId::from_raw(id)
    }

    fn told(filters: &FilterRegistry, filter: u128) -> Vec<(u64, u8, bool)> {
        let (_, events) = filters.changes(filter).unwrap();
        events.iter().map(|e| (e.id.num(), e.id.as_bytes()[31], e.removed)).collect()
    }

    /// Whoever applies blocks tells the filters of them.
    #[test]
    fn an_answer_that_panics_does_not_stop_the_applier() {
        let filters = FilterRegistry::new();
        let before = filters.create(FilterKind::BlockHeader).unwrap();
        let held = filters.clone();
        let answer = std::thread::spawn(move || {
            let _held = held.inner.lock().unwrap();
            panic!("a test of a panic");
        });
        assert!(answer.join().is_err());

        filters.block_applied(id(1, 0), id(0, 0).as_bytes(), Vec::new());
        assert!(filters.peek(before).is_none(), "nobody knows how far it got");
        let after = filters.create(FilterKind::BlockHeader).unwrap();
        filters.block_applied(id(2, 0), id(1, 0).as_bytes(), Vec::new());
        assert_eq!(told(&filters, after), [(2, 0, false)]);
    }

    #[test]
    fn every_filter_reads_on_from_its_own_place() {
        let filters = FilterRegistry::new();
        let apply = |num: u8, branch: u8, parent: u8| {
            filters.block_applied(id(num, branch), id(num - 1, parent).as_bytes(), Vec::new());
        };
        apply(1, 0, 0);
        assert_eq!(filters.inner.lock().unwrap().events.len(), 0, "nobody to be told");
        let one = filters.create(FilterKind::BlockHeader).unwrap();
        apply(2, 0, 0);
        let two = filters.create(FilterKind::BlockHeader).unwrap();
        apply(3, 0, 0);
        // Applied a second time, as after a branch that failed at its first block.
        apply(2, 0, 0);
        assert_eq!(told(&filters, one), [(2, 0, false), (3, 0, false)]);
        assert_eq!(told(&filters, one), []);

        apply(2, 7, 0);
        assert_eq!(told(&filters, one), [(3, 0, true), (2, 0, true), (2, 7, false)]);
        assert_eq!(told(&filters, two), [(3, 0, false), (3, 0, true), (2, 0, true), (2, 7, false)]);
        filters.changes(one);
        assert_eq!(filters.inner.lock().unwrap().events.len(), 0, "all have been told");

        // A gap is no change of branch.
        apply(9, 0, 0);
        assert_eq!(told(&filters, one), [(9, 0, false)]);
    }

    #[test]
    fn logs_are_kept_for_the_last_blocks_only() {
        let filters = FilterRegistry::new();
        let filter = filters.create(FilterKind::BlockHeader).unwrap();
        for num in 1..=KEPT_BLOCKS as u8 + 5 {
            filters.block_applied(id(num, 0), id(num - 1, 0).as_bytes(), Vec::new());
        }
        assert_eq!(filters.inner.lock().unwrap().chain.len(), KEPT_BLOCKS);
        let (_, events) = filters.changes(filter).unwrap();
        let without = events.iter().take_while(|e| e.logs.is_none()).count();
        assert_eq!((events.len(), without), (KEPT_BLOCKS + 5, 5));
        assert!(events[5..].iter().all(|e| e.logs.is_some()));
    }

    /// Of the results of a block only the logs stay, each with the place of its transaction.
    #[test]
    fn of_the_results_only_the_logs_are_kept() {
        let filters = FilterRegistry::new();
        let filter = filters.create(FilterKind::BlockHeader).unwrap();
        let info = |place: u8, logs: usize| TransactionInfo {
            id: vec![place; 32],
            fee: 5,
            block_number: 1,
            block_time_stamp: 3000,
            contract_result: vec![vec![1; 1000]],
            receipt: Some(Default::default()),
            log: vec![Default::default(); logs],
            internal_transactions: vec![Default::default(); 9],
            ..Default::default()
        };
        filters.block_applied(id(1, 0), id(0, 0).as_bytes(), vec![info(0, 0), info(1, 2), info(2, 0), info(3, 1)]);
        let (_, events) = filters.changes(filter).unwrap();
        let logs = |place: u8, logs: usize| {
            let alone = TransactionInfo {
                fee: 0,
                contract_result: Vec::new(),
                receipt: None,
                internal_transactions: Vec::new(),
                ..info(place, logs)
            };
            (usize::from(place), alone)
        };
        assert_eq!(events[0].logs.as_deref(), Some(&vec![logs(1, 2), logs(3, 1)]));
    }
}
