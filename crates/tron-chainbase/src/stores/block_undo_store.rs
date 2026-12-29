//! `BlockUndoStore` — per-block undo logs, from which a reorg rolls the
//! state back.
//!
//! When the executor applies a block, every per-store `SessionBackend`
//! commit captures `(key, before_image)` pairs via
//! [`SessionBackend::commit_with_undo_and_ops`]. The executor aggregates those
//! pairs across all stores and all txs in the block into one
//! [`BlockUndoRecord`] and writes it here, keyed by the block number.
//!
//! On reorg, [`tron_executor::rollback_block`] reads the record and
//! replays it: every `before == Some(v)` puts the old value back; every
//! `before == None` deletes the key (because the block was what first
//! created it). The corresponding entries on the stores' base backends
//! are restored to their pre-block values exactly.
//!
//! ## Why a single blob per block, not per (block, store)?
//!
//! Reorg cost is bounded: the whole record loads in one read, replays
//! in one pass. Writing it back at the end of execute_block is also
//! one `put`. Storage cost is modest (a typical mainnet block touches
//! ~hundreds of keys; the encoded blob is a few KB). Pruning is
//! trivial: a single `delete(block_num)` clears the record once the
//! block is solidified beyond the reorg horizon.
//!
//! ## Wire format
//!
//! ```text
//! u32 BE  entry_count
//! for each entry:
//!   u8       store_id (matches StoreId enum)
//!   u32 BE   key_len
//!   bytes    key
//!   u8       has_before (0 = tombstone / 1 = value follows)
//!   if has_before == 1:
//!     u32 BE   value_len
//!     bytes    value
//! ```
//! Nothing follows the last entry.
//!
//! Hand-rolled to keep zero deps; encoder + decoder are exercised by
//! the round-trip tests below.

use std::collections::BTreeMap;
use std::ops::{Range, RangeInclusive};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::backend::KvBackend;
use crate::stores::StoreError;

/// Stable per-store identifier used inside [`BlockUndoRecord`]. The
/// numeric values are part of the on-disk wire format — **never
/// renumber an existing variant**. Add new stores at the end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum StoreId {
    Accounts = 0,
    Witnesses = 1,
    Votes = 2,
    Delegation = 3,
    DelegatedResources = 4,
    DynProps = 5,
    Proposals = 6,
    NameIndex = 7,
    IdIndex = 8,
    AssetV1 = 9,
    AssetV2 = 10,
    Contracts = 11,
    Abi = 12,
    ExchangeV1 = 13,
    ExchangeV2 = 14,
    MarketOrders = 15,
    Nullifiers = 16,
    MerkleTrees = 17,
    Code = 18,
    StorageRow = 19,
    ContractState = 20,
    BlockIndex = 21,
    WitnessSchedule = 22,
    DelegatedResourceAccountIndex = 23,
    MarketAccount = 24,
    /// Per-account TRC-10 balance rows split out of `Account` when asset
    /// optimization is active (java-tron `AccountAssetStore`).
    AccountAsset = 25,
}

impl StoreId {
    /// Try to convert a raw byte back to a variant. `None` on unknown
    /// — the on-disk record was produced by a later version of the node that
    /// added more stores. Caller policy: refuse rollback (return an
    /// error) rather than silently misinterpret.
    pub fn from_u8(b: u8) -> Option<Self> {
        Some(match b {
            0 => Self::Accounts,
            1 => Self::Witnesses,
            2 => Self::Votes,
            3 => Self::Delegation,
            4 => Self::DelegatedResources,
            5 => Self::DynProps,
            6 => Self::Proposals,
            7 => Self::NameIndex,
            8 => Self::IdIndex,
            9 => Self::AssetV1,
            10 => Self::AssetV2,
            11 => Self::Contracts,
            12 => Self::Abi,
            13 => Self::ExchangeV1,
            14 => Self::ExchangeV2,
            15 => Self::MarketOrders,
            16 => Self::Nullifiers,
            17 => Self::MerkleTrees,
            18 => Self::Code,
            19 => Self::StorageRow,
            20 => Self::ContractState,
            21 => Self::BlockIndex,
            22 => Self::WitnessSchedule,
            23 => Self::DelegatedResourceAccountIndex,
            24 => Self::MarketAccount,
            25 => Self::AccountAsset,
            _ => return None,
        })
    }

    /// Canonical on-disk DB directory name for this store. Used by
    /// the cross-store checkpoint manifest (CheckPointV2) so replay
    /// can route each entry back to its store. Matches the
    /// `DB_NAME` constant in the corresponding stores/ module.
    pub fn db_name(self) -> &'static str {
        match self {
            Self::Accounts => "account",
            Self::Witnesses => "witness",
            Self::Votes => "votes",
            Self::Delegation => "delegation",
            Self::DelegatedResources => "DelegatedResource",
            Self::DynProps => "properties",
            Self::Proposals => "proposal",
            Self::NameIndex => "account-index",
            Self::IdIndex => "accountid-index",
            Self::AssetV1 => "asset-issue",
            Self::AssetV2 => "asset-issue-v2",
            Self::Contracts => "contract",
            Self::Abi => "abi",
            Self::ExchangeV1 => "exchange",
            Self::ExchangeV2 => "exchange-v2",
            Self::MarketOrders => "market_order",
            Self::Nullifiers => "nullifier",
            Self::MerkleTrees => "IncrementalMerkleTree",
            Self::Code => "code",
            Self::StorageRow => "storage-row",
            Self::ContractState => "contract-state",
            Self::BlockIndex => "block-index",
            Self::WitnessSchedule => "witness_schedule",
            Self::DelegatedResourceAccountIndex => "DelegatedResourceAccountIndex",
            Self::MarketAccount => "market_account",
            Self::AccountAsset => "account-asset",
        }
    }
}

/// One `(key, before_image)` pair captured from a session commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndoEntry {
    pub store: StoreId,
    pub key: Vec<u8>,
    /// `None` means "the key didn't exist before this block" — rollback
    /// must delete it. `Some(v)` means rollback must restore `v`.
    pub before: Option<Vec<u8>>,
}

/// One block's complete undo log.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockUndoRecord {
    pub entries: Vec<UndoEntry>,
}

impl BlockUndoRecord {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, e: UndoEntry) {
        self.entries.push(e);
    }

    /// Serialize to the wire format described in the module doc.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + self.entries.len() * 40);
        out.extend_from_slice(&(self.entries.len() as u32).to_be_bytes());
        for e in &self.entries {
            out.push(e.store as u8);
            out.extend_from_slice(&(e.key.len() as u32).to_be_bytes());
            out.extend_from_slice(&e.key);
            match &e.before {
                Some(v) => {
                    out.push(1);
                    out.extend_from_slice(&(v.len() as u32).to_be_bytes());
                    out.extend_from_slice(v);
                }
                None => out.push(0),
            }
        }
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, DecodeError> {
        let mut entries = Vec::new();
        for_each_entry(bytes, |store, key, before| {
            entries.push(UndoEntry { store, key: bytes[key].to_vec(), before: before.map(|at| bytes[at].to_vec()) });
        })?;
        Ok(Self { entries })
    }
}

/// Calls `entry` with the store, the place of the key and the place of the
/// prior value of every entry of an encoded record.
fn for_each_entry(
    bytes: &[u8],
    mut entry: impl FnMut(StoreId, Range<usize>, Option<Range<usize>>),
) -> Result<(), DecodeError> {
    let mut p = 0;
    let mut take = |len: usize| -> Result<Range<usize>, DecodeError> {
        let end = p + len;
        if bytes.len() < end {
            return Err(DecodeError::Truncated);
        }
        let taken = p..end;
        p = end;
        Ok(taken)
    };
    let number = |at: Range<usize>| u32::from_be_bytes(bytes[at].try_into().expect("four bytes")) as usize;
    for _ in 0..number(take(4)?) {
        let store = bytes[take(1)?.start];
        let store = StoreId::from_u8(store).ok_or(DecodeError::UnknownStoreId(store))?;
        let len = number(take(4)?);
        let key = take(len)?;
        let before = match bytes[take(1)?.start] {
            0 => None,
            1 => {
                let len = number(take(4)?);
                Some(take(len)?)
            }
            other => return Err(DecodeError::BadHasFlag(other)),
        };
        entry(store, key, before);
    }
    if p != bytes.len() {
        return Err(DecodeError::Trailing(bytes.len() - p));
    }
    Ok(())
}

/// One block's undo record as reads of an earlier state use it: the encoded
/// bytes and the places in them, by store and key.
pub struct BlockBefore {
    bytes: Vec<u8>,
    rows: Vec<Row>,
}

struct Row {
    store: u8,
    key: Range<u32>,
    before: Option<Range<u32>>,
}

impl BlockBefore {
    pub fn decode(bytes: Vec<u8>) -> Result<Self, DecodeError> {
        let mut rows = Vec::new();
        let place = |at: Range<usize>| at.start as u32..at.end as u32;
        for_each_entry(&bytes, |store, key, before| {
            rows.push(Row { store: store as u8, key: place(key), before: before.map(place) });
        })?;
        rows.shrink_to_fit();
        let mut block = Self { bytes, rows };
        let mut rows = std::mem::take(&mut block.rows);
        rows.sort_by(|a, b| (a.store, block.at(&a.key)).cmp(&(b.store, block.at(&b.key))));
        block.rows = rows;
        Ok(block)
    }

    fn at(&self, place: &Range<u32>) -> &[u8] {
        &self.bytes[place.start as usize..place.end as usize]
    }

    /// The value of `key` before the block; `Some(None)`: there was none;
    /// `None`: the block did not change it.
    pub fn before(&self, store: StoreId, key: &[u8]) -> Option<Option<&[u8]>> {
        self.rows_from(store, key).next().filter(|(changed, _)| *changed == key).map(|(_, before)| before)
    }

    /// What the block changed in `store`, from `key` on, in the order of keys.
    pub fn rows_from<'a>(
        &'a self,
        store: StoreId,
        key: &[u8],
    ) -> impl Iterator<Item = (&'a [u8], Option<&'a [u8]>)> + 'a {
        let store = store as u8;
        let first = self.rows.partition_point(|row| (row.store, self.at(&row.key)) < (store, key));
        self.rows[first..]
            .iter()
            .take_while(move |row| row.store == store)
            .map(|row| (self.at(&row.key), row.before.as_ref().map(|at| self.at(at))))
    }

    /// Memory held.
    pub fn size(&self) -> usize {
        self.bytes.capacity() + self.rows.capacity() * std::mem::size_of::<Row>()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    #[error("undo record truncated")]
    Truncated,
    #[error("undo record has {0} bytes after its last entry")]
    Trailing(usize),
    #[error("unknown store id {0} in undo record (written by a newer node?)")]
    UnknownStoreId(u8),
    #[error("bad 'has before' flag {0} (must be 0 or 1)")]
    BadHasFlag(u8),
    /// Wraps a [`crate::KvError`] surfaced from the underlying backend
    /// while reading or scanning undo records.
    #[error("kv backend: {0}")]
    Backend(String),
}

impl From<crate::KvError> for DecodeError {
    fn from(e: crate::KvError) -> Self {
        DecodeError::Backend(e.to_string())
    }
}

/// Why the state before some blocks cannot be told.
#[derive(Debug, thiserror::Error)]
pub enum BeforeBlocksError {
    #[error("block {0} has no undo record")]
    NoRecord(i64),
    #[error("what the blocks above the last final one changed takes more than {0} MiB")]
    TooLarge(usize),
    #[error(transparent)]
    Record(#[from] DecodeError),
}

/// Typed wrapper over the raw KvBackend holding the per-block undo
/// logs. Keys are 8-byte big-endian block numbers; values are encoded
/// [`BlockUndoRecord`]s.
///
/// Clones share the count of changes of the state, so a node has one of these
/// for all who write the state and all who read an earlier one.
#[derive(Clone)]
pub struct BlockUndoStore {
    backend: Arc<dyn KvBackend>,
    changes: StateChanges,
    shared: Arc<Shared>,
}

/// Counts the changes of the state. A change writes several stores. A reader that sees
/// the same count, and none under way, before and after has read one state. The count
/// makes no writer wait; a lock the reader takes besides may. Clones share the count.
#[derive(Clone, Default)]
pub struct StateChanges(Arc<Counts>);

#[derive(Default)]
struct Counts {
    begun: AtomicU64,
    ended: AtomicU64,
    /// A change stopped half way: the stores fit no block until the next start.
    broken: AtomicBool,
    /// How many wait for the state to be at rest, and how often they were called.
    waiting: Mutex<(usize, u64)>,
    changed: Condvar,
}

/// Somebody waits for the state to be at rest, or reads it now that it is. Whoever applies
/// blocks leaves him a moment for that, see [`StateChanges::give_way`].
pub struct Waiting {
    of: StateChanges,
    /// The calls he knows of.
    known: std::cell::Cell<u64>,
}

impl Waiting {
    /// Wait until he is called, `at_most` so long.
    pub fn pause(&self, at_most: Duration) {
        let waiting = self.of.waiting();
        let known = self.known.get();
        let woken = self.of.0.changed.wait_timeout_while(waiting, at_most, |(_, calls)| *calls == known);
        let (waiting, _) = woken.unwrap_or_else(|e| e.into_inner());
        self.known.set(waiting.1);
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.of.waiting().0 -= 1;
        self.of.0.changed.notify_all();
    }
}

impl StateChanges {
    fn waiting(&self) -> MutexGuard<'_, (usize, u64)> {
        self.0.waiting.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Wait for the state to be at rest, until what is given back is dropped.
    pub fn wait(&self) -> Waiting {
        let mut waiting = self.waiting();
        waiting.0 += 1;
        Waiting { of: self.clone(), known: waiting.1.into() }
    }

    pub fn waited_for(&self) -> bool {
        self.waiting().0 > 0
    }

    /// The state is at rest: call all who wait for that, and let them read, `at_most` so long.
    pub fn give_way(&self, at_most: Duration) {
        let mut waiting = self.waiting();
        waiting.1 += 1;
        self.0.changed.notify_all();
        drop(self.0.changed.wait_timeout_while(waiting, at_most, |(left, _)| *left > 0));
    }

    /// Everything that writes the state does it inside this. May be nested.
    pub fn changing<T, E>(&self, write: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        self.0.begun.fetch_add(1, SeqCst);
        let written = write();
        if written.is_err() {
            self.0.broken.store(true, SeqCst);
        }
        self.0.ended.fetch_add(1, SeqCst);
        written
    }

    /// The count of changes if none is under way and none has broken off. The mark of a
    /// broken one is looked at last: it is set before the change ends, so a change that is
    /// counted as ended here is known to be whole.
    pub fn at_rest(&self) -> Option<u64> {
        let ended = self.0.ended.load(SeqCst);
        (self.0.begun.load(SeqCst) == ended && !self.is_broken()).then_some(ended)
    }

    /// Whether nothing has changed since `at_rest` told `count`.
    pub fn unchanged_since(&self, count: u64) -> bool {
        std::sync::atomic::fence(SeqCst);
        self.0.begun.load(SeqCst) == count
    }

    pub fn is_broken(&self) -> bool {
        self.0.broken.load(SeqCst)
    }
}

#[derive(Default)]
struct Shared {
    kept: Mutex<Kept>,
    loading: Mutex<()>,
}

/// Decoded records, while someone asks for them.
#[derive(Default)]
struct Kept {
    blocks: BTreeMap<i64, Arc<BlockBefore>>,
    asked: Option<Instant>,
}

/// How long decoded records are kept after the last question.
const KEPT_FOR: Duration = Duration::from_secs(60);

impl BlockUndoStore {
    pub fn new(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend, changes: StateChanges::default(), shared: Arc::default() }
    }

    pub fn backend(&self) -> &Arc<dyn KvBackend> {
        &self.backend
    }

    /// Everything that writes the state or an undo record does it inside this.
    /// May be nested.
    pub fn changing<T, E>(&self, write: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
        self.changes.changing(write)
    }

    /// The count this store shares with its clones.
    pub fn changes(&self) -> &StateChanges {
        &self.changes
    }

    /// See [`StateChanges::at_rest`].
    pub fn at_rest(&self) -> Option<u64> {
        self.changes.at_rest()
    }

    /// See [`StateChanges::unchanged_since`].
    pub fn unchanged_since(&self, count: u64) -> bool {
        self.changes.unchanged_since(count)
    }

    /// The change that failed has changed nothing of the state after all.
    pub fn not_broken(&self) {
        self.changes.0.broken.store(false, SeqCst);
    }

    pub fn is_broken(&self) -> bool {
        self.changes.is_broken()
    }

    /// The records of the blocks `numbers`, lowest first, if together they take
    /// no more than `most` bytes of memory. Decoded records stay in memory until
    /// the range has passed them. `count` is what [`Self::at_rest`] told: a record
    /// read while its block was being replaced is not kept.
    pub fn before_blocks(
        &self,
        numbers: RangeInclusive<i64>,
        count: u64,
        most: usize,
    ) -> Result<Vec<Arc<BlockBefore>>, BeforeBlocksError> {
        {
            let mut kept = self.kept();
            kept.asked = Some(Instant::now());
            kept.blocks = kept.blocks.split_off(numbers.start());
        }
        let mut blocks = Vec::new();
        let mut size = 0;
        for number in numbers {
            let known = self.kept().blocks.get(&number).cloned();
            let block = match known {
                Some(block) => block,
                None => self.load(number, count, most - size)?,
            };
            size += block.size();
            if size > most {
                return Err(BeforeBlocksError::TooLarge(most >> 20));
            }
            blocks.push(block);
        }
        Ok(blocks)
    }

    /// One reader decodes a record; the others wait for it instead of holding
    /// the same again. A writer does not take this lock.
    fn load(&self, number: i64, count: u64, room: usize) -> Result<Arc<BlockBefore>, BeforeBlocksError> {
        let _loading = self.shared.loading.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(block) = self.kept().blocks.get(&number) {
            return Ok(block.clone());
        }
        let bytes = self.backend.get(&num_key(number)).map_err(DecodeError::from)?;
        let block = Arc::new(BlockBefore::decode(bytes.ok_or(BeforeBlocksError::NoRecord(number))?)?);
        let mut kept = self.kept();
        if self.unchanged_since(count) && block.size() <= room {
            kept.blocks.insert(number, block.clone());
        }
        Ok(block)
    }

    /// Memory held by decoded records.
    pub fn kept_size(&self) -> usize {
        self.kept().blocks.values().map(|block| block.size()).sum()
    }

    fn kept(&self) -> std::sync::MutexGuard<'_, Kept> {
        self.shared.kept.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The record of `number` is another one now.
    fn forget(&self, number: i64) {
        let mut kept = self.kept();
        kept.blocks.remove(&number);
        if kept.asked.is_some_and(|asked| asked.elapsed() > KEPT_FOR) {
            *kept = Kept::default();
        }
    }

    /// Persist the undo log for `block_num`. Overwrites any prior
    /// entry — which only happens during a reorg where we're
    /// re-applying a block we previously rolled back, and the new
    /// log supersedes the old one.
    ///
    /// Uses [`KvBackend::write_batch_sync`] (single-op batch) so the
    /// fsync runs before this returns. Without that, a power loss
    /// between block-apply and the next checkpoint can lose the
    /// rollback log — meaning a later reorg has no way to undo a
    /// block whose state writes did survive. The single-op batch is
    /// the cheapest API on `KvBackend` that exposes the sync option;
    /// the cost of one extra heap allocation per block is dwarfed
    /// by the fsync itself.
    pub fn put(&self, block_num: i64, record: &BlockUndoRecord) -> Result<(), StoreError> {
        self.put_encoded(block_num, record.encode())
    }

    /// [`Self::put`] of a record already encoded.
    pub fn put_encoded(&self, block_num: i64, record: Vec<u8>) -> Result<(), StoreError> {
        self.changing(|| {
            let ops = [crate::backend::WriteOp::Put(num_key(block_num).to_vec(), record)];
            self.backend.write_batch_sync(&ops)?;
            self.forget(block_num);
            Ok(())
        })
    }

    /// Read the undo log for `block_num`. `None` when there's no
    /// record (typically: block was never applied, or the record was
    /// pruned because the block is now beyond the reorg horizon).
    pub fn get(&self, block_num: i64) -> Result<Option<BlockUndoRecord>, DecodeError> {
        match self.backend.get(&num_key(block_num))? {
            Some(bytes) => BlockUndoRecord::decode(&bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Drop the record for `block_num`. Idempotent.
    pub fn delete(&self, block_num: i64) -> Result<(), StoreError> {
        self.changing(|| {
            self.backend.delete(&num_key(block_num))?;
            self.forget(block_num);
            Ok(())
        })
    }

    /// Drop every record with `block_num < threshold`. Used after a
    /// block is solidified beyond the reorg window — once a block is
    /// PBFT-confirmed by 2/3 of SRs, no reorg can pull it back, so the
    /// undo log is dead weight.
    pub fn prune_below(&self, threshold: i64) -> Result<(), StoreError> {
        // Scan keys via the backend's scan_all() — fine for the
        // expected sizes (a few thousand block_num entries at most;
        // pruning runs lazily, not in the hot path).
        for (k, _) in self.backend.scan_all()? {
            if k.len() != 8 {
                continue;
            }
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&k);
            let n = i64::from_be_bytes(buf);
            if n < threshold {
                self.backend.delete(&k)?;
            }
        }
        Ok(())
    }
}

fn num_key(block_num: i64) -> [u8; 8] {
    block_num.to_be_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemBackend;

    #[test]
    fn round_trip_empty_record() {
        let rec = BlockUndoRecord::new();
        let bytes = rec.encode();
        let decoded = BlockUndoRecord::decode(&bytes).unwrap();
        assert_eq!(rec, decoded);
    }

    #[test]
    fn round_trip_mixed_entries() {
        let rec = BlockUndoRecord {
            entries: vec![
                UndoEntry {
                    store: StoreId::Accounts,
                    key: vec![1, 2, 3],
                    before: Some(vec![0xff, 0xee]),
                },
                UndoEntry {
                    store: StoreId::DynProps,
                    key: b"LATEST_BLOCK_HEADER_NUMBER".to_vec(),
                    before: None,
                },
                UndoEntry {
                    store: StoreId::StorageRow,
                    key: vec![0; 64],
                    before: Some(vec![0; 32]),
                },
            ],
        };
        let bytes = rec.encode();
        let decoded = BlockUndoRecord::decode(&bytes).unwrap();
        assert_eq!(rec, decoded);
    }

    #[test]
    fn truncated_record_errors_cleanly() {
        let rec = BlockUndoRecord {
            entries: vec![UndoEntry {
                store: StoreId::Accounts,
                key: vec![1, 2, 3, 4, 5],
                before: Some(vec![9, 9, 9]),
            }],
        };
        let bytes = rec.encode();
        // Truncate halfway through.
        let truncated = &bytes[..bytes.len() / 2];
        assert!(matches!(
            BlockUndoRecord::decode(truncated),
            Err(DecodeError::Truncated)
        ));
    }

    /// Entries that are passed over would leave their rows as the block made them.
    #[test]
    fn a_record_with_more_than_its_entries_is_an_error() {
        let entries = [1, 2, 3].map(|key| wrote(StoreId::Accounts, &[key], Some(b"before"))).to_vec();
        let whole = BlockUndoRecord { entries }.encode();
        let one_counted = [&1u32.to_be_bytes(), &whole[4..]].concat();
        for bytes in [one_counted, [&whole[..], &[0]].concat()] {
            let told = BlockUndoRecord::decode(&bytes);
            assert!(told.is_err(), "{told:?}");
            assert!(BlockBefore::decode(bytes).is_err());
        }
    }

    #[test]
    fn unknown_store_id_errors_with_actual_byte() {
        // Hand-build a record whose first entry claims store_id = 99.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&1u32.to_be_bytes()); // 1 entry
        bytes.push(99); // bogus store id
        bytes.extend_from_slice(&0u32.to_be_bytes()); // 0-length key
        bytes.push(0); // no before
        let err = BlockUndoRecord::decode(&bytes).unwrap_err();
        assert!(matches!(err, DecodeError::UnknownStoreId(99)));
    }

    #[test]
    fn store_put_get_delete_round_trip() {
        let be: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let s = BlockUndoStore::new(be);
        let rec = BlockUndoRecord {
            entries: vec![UndoEntry {
                store: StoreId::Accounts,
                key: vec![1, 2],
                before: Some(vec![9]),
            }],
        };
        s.put(42, &rec).unwrap();
        let got = s.get(42).unwrap().unwrap();
        assert_eq!(got, rec);
        s.delete(42).unwrap();
        assert!(s.get(42).unwrap().is_none());
    }

    #[test]
    fn prune_below_drops_old_entries() {
        let be: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let s = BlockUndoStore::new(be);
        let rec = BlockUndoRecord::new();
        for n in 1..=10i64 {
            s.put(n, &rec).unwrap();
        }
        s.prune_below(6).unwrap();
        for n in 1..=5 {
            assert!(s.get(n).unwrap().is_none(), "block {n} should be pruned");
        }
        for n in 6..=10 {
            assert!(s.get(n).unwrap().is_some(), "block {n} should remain");
        }
    }

    fn wrote(store: StoreId, key: &[u8], before: Option<&[u8]>) -> UndoEntry {
        UndoEntry { store, key: key.to_vec(), before: before.map(<[u8]>::to_vec) }
    }

    #[test]
    fn a_block_tells_what_was_before_it_by_store_and_key() {
        let record = BlockUndoRecord {
            entries: vec![
                wrote(StoreId::Votes, b"a", Some(b"votes")),
                wrote(StoreId::Accounts, b"b", None),
                wrote(StoreId::Accounts, b"a", Some(b"")),
            ],
        };
        let block = BlockBefore::decode(record.encode()).unwrap();
        assert_eq!(block.before(StoreId::Accounts, b"a"), Some(Some(&b""[..])));
        assert_eq!(block.before(StoreId::Accounts, b"b"), Some(None));
        assert_eq!(block.before(StoreId::Accounts, b"c"), None);
        assert_eq!(block.before(StoreId::Witnesses, b"a"), None);
        assert_eq!(block.before(StoreId::Votes, b"a"), Some(Some(&b"votes"[..])));
        let from = |key: &[u8]| block.rows_from(StoreId::Accounts, key).map(|(key, _)| key.to_vec()).collect::<Vec<_>>();
        assert_eq!(from(b""), [b"a", b"b"]);
        assert_eq!(from(b"aa"), [b"b"]);
        let mut short = record.encode();
        short.pop();
        assert!(matches!(BlockBefore::decode(short), Err(DecodeError::Truncated)));
    }

    #[test]
    fn a_change_under_way_or_ended_is_seen_by_every_clone() {
        let store = BlockUndoStore::new(Arc::new(MemBackend::new()));
        let reader = store.clone();
        let before = reader.at_rest().unwrap();
        store
            .changing(|| {
                assert_eq!(reader.at_rest(), None);
                assert!(!reader.unchanged_since(before));
                store.put(1, &BlockUndoRecord::new())
            })
            .unwrap();
        assert!(!reader.unchanged_since(before));
        let after = reader.at_rest().unwrap();
        assert!(reader.unchanged_since(after) && !reader.is_broken());
        // A change that breaks off while a reader waits: it is found broken or under
        // way, and no count is given for what it left.
        let broke = store.changing(|| {
            assert!(reader.at_rest().is_none() && !reader.is_broken());
            Err::<(), _>("half way")
        });
        assert_eq!(broke, Err("half way"));
        assert_eq!((reader.at_rest(), reader.is_broken()), (None, true), "nobody takes what is there for a state");
        store.changing(|| Ok::<_, ()>(())).unwrap();
        assert_eq!((reader.at_rest(), reader.is_broken()), (None, true), "a later change does not mend it");
    }

    /// Whoever waits is called and has read before the next block is written. He is waited for
    /// no longer than he may be, and not at all when he is gone, however he went.
    #[test]
    fn who_waits_for_the_state_is_called_and_left_the_time_to_read() {
        let changes = StateChanges::default();
        let long = Duration::from_secs(10);
        let began = Instant::now();
        changes.give_way(long);
        assert!(!changes.waited_for());
        let read = AtomicBool::new(false);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let waiting = changes.wait();
                waiting.pause(long);
                read.store(true, SeqCst);
                drop(waiting);
            });
            while !changes.waited_for() {
                std::thread::yield_now();
            }
            changes.give_way(long);
            assert!(read.load(SeqCst));
        });
        let waiting = changes.wait();
        changes.give_way(Duration::from_millis(1));
        assert!(changes.waited_for());
        // A call that came before he paused is not missed.
        waiting.pause(long);
        drop(waiting);
        let gone = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _waiting = changes.wait();
            panic!("a test of a panic");
        }));
        assert!(gone.is_err() && !changes.waited_for());
        assert!(began.elapsed() < long);
    }

    #[test]
    fn records_are_kept_until_their_block_is_final_or_replaced() {
        let store = BlockUndoStore::new(Arc::new(MemBackend::new()));
        let record = |value: &[u8]| BlockUndoRecord { entries: vec![wrote(StoreId::Accounts, b"a", Some(value))] };
        for number in 1..=4 {
            store.put(number, &record(b"old")).unwrap();
        }
        assert_eq!(store.kept_size(), 0, "nothing is kept while nobody asks");
        let ask = |numbers| {
            let count = store.at_rest().unwrap();
            store.before_blocks(numbers, count, 1 << 20).map(|blocks| {
                blocks.iter().map(|b| b.before(StoreId::Accounts, b"a").unwrap().unwrap().to_vec()).collect::<Vec<_>>()
            })
        };
        let held = |numbers: &[i64]| assert_eq!(store.kept().blocks.keys().copied().collect::<Vec<_>>(), numbers);
        assert_eq!(ask(2..=4).unwrap(), [b"old"; 3]);
        held(&[2, 3, 4]);
        // Another branch: the same number, another block.
        store.delete(4).unwrap();
        assert!(matches!(ask(2..=4), Err(BeforeBlocksError::NoRecord(4))));
        store.put(4, &record(b"new")).unwrap();
        assert_eq!(ask(3..=4).unwrap(), [b"old", b"new"]);
        held(&[3, 4]);
        // What was read before a change that has begun since is not kept.
        let count = store.at_rest().unwrap();
        store.put(4, &record(b"newer")).unwrap();
        store.before_blocks(4..=4, count, 1 << 20).unwrap();
        held(&[]);
        ask(4..=4).unwrap();
        store.kept().asked = Instant::now().checked_sub(KEPT_FOR * 2);
        store.put(5, &record(b"next")).unwrap();
        held(&[]);
    }

    #[test]
    fn no_more_is_held_than_the_reader_allows() {
        let store = BlockUndoStore::new(Arc::new(MemBackend::new()));
        for number in 1..=8 {
            let entries = vec![wrote(StoreId::Accounts, b"a", Some(&[0; 300_000]))];
            store.put(number, &BlockUndoRecord { entries }).unwrap();
        }
        let ask = |numbers| store.before_blocks(numbers, store.at_rest().unwrap(), 1 << 20);
        assert_eq!(ask(1..=3).unwrap().len(), 3);
        for _ in 0..2 {
            let refused = ask(1..=8).err().unwrap().to_string();
            assert!(refused.ends_with("takes more than 1 MiB"), "{refused}");
            assert!(store.kept_size() <= 1 << 20);
        }
        assert_eq!(ask(6..=8).unwrap().len(), 3);
    }
}
