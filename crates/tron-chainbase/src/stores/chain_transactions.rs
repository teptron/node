//! Which transactions the chain has: java `Manager.containsTransaction`.
//!
//! `trans` keeps the height of every transaction. A height alone proves nothing: the block
//! it was of may have been taken back since. So the answer is given by the block that the
//! index names at that height, which has the transaction or has not. The next block must
//! follow that one: a wrong name in the index is no answer.
//!
//! No row is an answer only as long as every block is known to have its rows. A mark beside
//! them says from when on that is so and up to which block. It is written in one batch with
//! the rows of a block and never goes over a block that has none. A transaction lives for
//! 24 hours at most, so what the chain had before that need not be known.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use prost::Message as _;
use tron_proto::{Block, BlockHeader};
use tron_types::BlockId;

use crate::backend::{KvBackend, WriteOp};
use crate::stores::{last_block, BlockIndexStore, DynamicPropertiesStore, StoreError};

/// java `Constant.MAXIMUM_TIME_UNTIL_EXPIRATION`: how long a transaction can be taken.
const LIFE_MS: i64 = 24 * 60 * 60 * 1000;

/// The key of the mark. No transaction has it: an id has 32 bytes.
const MARK: &[u8] = b"node-covered";
const MARK_VERSION: u8 = 1;

/// How many blocks get their rows in one batch when a start writes them.
const BLOCKS_AT_ONCE: usize = 500;

/// Whether it has been told that the rows are not complete.
static UNKNOWN: AtomicBool = AtomicBool::new(false);

/// Every block after the time `since` up to `last`, on the branch of `last`, has its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Mark {
    /// `i64::MIN`: every block there is.
    since: i64,
    last: BlockId,
}

impl Mark {
    /// Whatever cannot be read as a mark is none, and the rows are written again.
    fn read(row: &[u8]) -> Option<Self> {
        let (version, row) = row.split_first()?;
        if *version != MARK_VERSION || row.len() != 40 {
            return None;
        }
        let since = i64::from_be_bytes(row[..8].try_into().ok()?);
        Some(Self { since, last: BlockId::from_raw(row[8..].try_into().ok()?) })
    }

    fn write(&self) -> WriteOp {
        let row = [&[MARK_VERSION][..], &self.since.to_be_bytes(), self.last.as_bytes()].concat();
        WriteOp::Put(MARK.to_vec(), row)
    }

    /// Whether what could still be taken on a state of this time has its rows.
    fn reaches(&self, time: i64) -> bool {
        self.since == i64::MIN || self.since.saturating_add(LIFE_MS) <= time
    }
}

/// What is asked of a stored block.
struct Stored {
    parent: BlockId,
    time: i64,
}

/// The blocks that must have their rows when the node starts.
struct Window {
    /// The last block that need not have them, 0 if there is none.
    below: i64,
    /// When that block was made, `i64::MIN` if there is none.
    since: i64,
    /// The time of the oldest state a transaction may still be judged on.
    earliest: i64,
}

/// The last block of a state, whose transactions are all known: what every question on that
/// state begins with. Good for as long as no block is applied or taken back.
pub struct AsOf {
    last: BlockId,
    time: i64,
}

impl AsOf {
    /// `mark`: the row of the mark. It must reach the block, and go back from it for as long as
    /// a transaction lives.
    fn proven(last: BlockId, time: i64, mark: Option<Vec<u8>>) -> Result<Self, StoreError> {
        let head = last.num() as i64;
        let mark = mark.and_then(|row| Mark::read(&row));
        if !mark.is_some_and(|mark| mark.last.num() as i64 >= head && mark.reaches(time)) {
            let why = format!(
                "not all transactions of the 24 hours before block {head} are in `trans`; the next start writes them"
            );
            // Asked for every transaction there is, and told once.
            if !UNKNOWN.swap(true, Ordering::Relaxed) {
                tracing::error!("{why}. Until then no transaction is taken into the pool or a block, and no block that has any");
            }
            return Err(StoreError::Incomplete(why));
        }
        if UNKNOWN.load(Ordering::Relaxed) && UNKNOWN.swap(false, Ordering::Relaxed) {
            tracing::info!(head, "the transactions of the last 24 hours are known again");
        }
        Ok(Self { last, time })
    }
}

/// See the module. Cheap to clone.
#[derive(Clone)]
pub struct ChainTransactions {
    trans: Arc<dyn KvBackend>,
    blocks: Arc<dyn KvBackend>,
    index: Arc<dyn KvBackend>,
}

impl ChainTransactions {
    /// Over the stores `trans`, `block` and `block-index`. The first must write a batch
    /// whole or not at all.
    pub fn new(trans: Arc<dyn KvBackend>, blocks: Arc<dyn KvBackend>, index: Arc<dyn KvBackend>) -> Self {
        Self { trans, blocks, index }
    }

    /// The first of `ids` that the chain has, up to the last block of `state`. An error is
    /// no answer: neither may the transaction be taken then nor its block be refused.
    pub fn has(&self, state: &DynamicPropertiesStore, ids: &[[u8; 32]]) -> Result<Option<[u8; 32]>, StoreError> {
        let ids: Vec<&[u8; 32]> = ids.iter().filter(|id| **id != [0; 32]).collect();
        if ids.is_empty() {
            return Ok(None);
        }
        let Some((last, time)) = self.last_and_time(state)? else { return Ok(None) };
        let keys: Vec<&[u8]> = std::iter::once(MARK).chain(ids.iter().map(|id| &id[..])).collect();
        let mut rows = self.trans.multi_get(&keys)?.into_iter();
        let at = AsOf::proven(last, time, rows.next().flatten())?;
        self.first_there(&at, ids, rows)
    }

    /// The last block of `state`, if the rows tell of all that could still be taken on it.
    /// `None` before the first block: nothing is in the chain then.
    pub fn as_of_last(&self, state: &DynamicPropertiesStore) -> Result<Option<AsOf>, StoreError> {
        let Some((last, time)) = self.last_and_time(state)? else { return Ok(None) };
        AsOf::proven(last, time, self.trans.get(MARK)?).map(Some)
    }

    /// [`Self::has`] up to the block of `at`.
    pub fn has_at(&self, at: &AsOf, ids: &[[u8; 32]]) -> Result<Option<[u8; 32]>, StoreError> {
        let ids: Vec<&[u8; 32]> = ids.iter().filter(|id| **id != [0; 32]).collect();
        let keys: Vec<&[u8]> = ids.iter().map(|id| &id[..]).collect();
        let rows = self.trans.multi_get(&keys)?;
        self.first_there(at, ids, rows)
    }

    /// The first of `ids` that is in the chain by its row, up to the block of `at`.
    fn first_there(
        &self,
        at: &AsOf,
        ids: Vec<&[u8; 32]>,
        rows: impl IntoIterator<Item = Option<Vec<u8>>>,
    ) -> Result<Option<[u8; 32]>, StoreError> {
        for (id, row) in ids.into_iter().zip(rows) {
            let Some(row) = row else { continue };
            if self.is_there(id, &row, &at.last, at.time)? {
                return Ok(Some(*id));
            }
        }
        Ok(None)
    }

    /// [`Self::last_block`] and its time.
    fn last_and_time(&self, state: &DynamicPropertiesStore) -> Result<Option<(BlockId, i64)>, StoreError> {
        let Some(last) = self.last_block(state)? else { return Ok(None) };
        let time = state.try_latest_block_header_timestamp()?.ok_or_else(|| {
            StoreError::Incomplete(format!("the time of the last block {} is not known", last.num()))
        })?;
        Ok(Some((last, time)))
    }

    /// The last block of `state` above the genesis block, `None` if there is none yet.
    /// Whoever asks reads it once: number and id are always of one block.
    fn last_block(&self, state: &DynamicPropertiesStore) -> Result<Option<BlockId>, StoreError> {
        Ok(last_block(state, Some(&self.index))?.filter(|last| last.num() > 0))
    }

    fn is_there(&self, id: &[u8; 32], row: &[u8], last: &BlockId, time: i64) -> Result<bool, StoreError> {
        let Ok(height) = <[u8; 8]>::try_from(row) else {
            // java writes the transaction itself while it has no block.
            return match tron_types::tx_id_from_tx_bytes(row) {
                Some(of_row) if of_row == *id => Ok(true),
                _ => Err(StoreError::Decode(format!(
                    "the row of transaction {} in `trans` is neither a height nor that transaction",
                    hex::encode(id)
                ))),
            };
        };
        let height = i64::from_be_bytes(height);
        if height > last.num() as i64 {
            return Ok(false);
        }
        if height == 0 {
            return Ok(true);
        }
        let index = BlockIndexStore::new(self.index.clone());
        match index.get(height) {
            Ok(name) => {
                self.belongs(&name, last)?;
                Ok(self.block_with_ids(&name)?.1.contains(id))
            }
            // Blocks older than a transaction can live may be cut off, its row stays.
            Err(StoreError::NotFound) => match index.lowest_after_genesis()? {
                Some(first)
                    if height < first && self.time(first, last)?.saturating_add(LIFE_MS) <= time =>
                {
                    Ok(true)
                }
                _ => Err(missing(height)),
            },
            Err(e) => Err(e),
        }
    }

    /// The transactions of `block` are in the chain once the state of `block` is. Written
    /// before that, and also for a block without any. On a change of branch each block is
    /// written again, also on the way back: a transaction may have been in both branches.
    pub fn record(&self, block: &BlockId, parent: &BlockId, time: i64, ids: &[[u8; 32]]) -> Result<(), StoreError> {
        let since = match self.mark()? {
            _ if block.num() <= 1 => i64::MIN,
            Some(mark) if self.leads_to(mark.last, parent)? => mark.since,
            // Whether the blocks before have their rows is not known.
            _ => time,
        };
        let mut rows = rows_of(block, ids);
        rows.push(Mark { since, last: *block }.write());
        Ok(self.trans.write_batch(&rows)?)
    }

    /// The blocks above `to` are taken back, and will not be the way to a next one.
    pub fn rewind_to(&self, to: &BlockId) -> Result<(), StoreError> {
        let Some(mark) = self.mark()? else { return Ok(()) };
        if mark.last.num() <= to.num() {
            return Ok(());
        }
        let change = match self.leads_to(mark.last, to)? {
            true => Mark { last: *to, ..mark }.write(),
            false => WriteOp::Delete(MARK.to_vec()),
        };
        Ok(self.trans.write_batch(&[change])?)
    }

    /// At a start, before anybody asks: every block that can still matter gets its rows,
    /// if it has none. No state older than that of the last final block will be judged on,
    /// so it is the 24 hours before that block and all after it. All of them are read each
    /// time: with one missing, or another one named in its place, the node would take a
    /// transaction twice, and it does not start.
    pub fn complete(&self, state: &DynamicPropertiesStore) -> Result<(), StoreError> {
        let Some((head, window)) = self.window(state)? else { return Ok(()) };
        let names = self.names(window.below, head)?;
        let mark = self.mark()?;
        let kept = match mark {
            Some(mark) if mark.reaches(window.earliest) => {
                self.meets(mark.last, window.below, &names)?.map(|done| (mark.since, done))
            }
            _ => None,
        };
        let (since, done) = kept.unwrap_or((window.since, 0));
        // The first one follows the block below the window, which was asked for the border.
        let mut before = None;
        let mut rows = Vec::new();
        for (at, name) in names.iter().enumerate() {
            let (block, ids) = self.read(name, at >= done)?;
            if before.replace(*name).is_some_and(|before| before != block.parent) {
                return Err(apart(name.num() as i64 - 1));
            }
            if at < done {
                continue;
            }
            rows.extend(rows_of(name, &ids));
            let last = at + 1 == names.len();
            if last || (at + 1 - done) % BLOCKS_AT_ONCE == 0 {
                // Written anew, the rows count only when they are all there.
                if last || kept.is_some() {
                    rows.push(Mark { since, last: *name }.write());
                }
                self.trans.write_batch(&rows)?;
                rows.clear();
            }
        }
        // Entered above the last block and never committed: those blocks may be removed, and
        // the way down to the next one must not begin there.
        if let Some(last) = names.last().filter(|last| done == names.len() && mark.is_some_and(|mark| mark.last != **last)) {
            self.trans.write_batch(&[Mark { since, last: *last }.write()])?;
        }
        if done < names.len() {
            self.trans.sync_wal()?;
            tracing::info!(blocks = names.len() - done, head, "transactions of the last day entered in `trans`");
        }
        Ok(())
    }

    /// The oldest block a start of this node reads, `None` while there is no chain. What is
    /// cut off must be below it.
    pub fn oldest_needed(&self, state: &DynamicPropertiesStore) -> Result<Option<i64>, StoreError> {
        Ok(self.window(state)?.map(|(_, window)| window.below.max(1)))
    }

    fn window(&self, state: &DynamicPropertiesStore) -> Result<Option<(i64, Window)>, StoreError> {
        let Some(last) = self.last_block(state)? else { return Ok(None) };
        let head = last.num() as i64;
        self.belongs(&self.name(head)?, &last)?;
        let first = BlockIndexStore::new(self.index.clone()).lowest_after_genesis()?.unwrap_or(head);
        let last_final = state.try_latest_solidified_block_num()?.unwrap_or(0).min(head);
        let earliest = match last_final {
            ..=0 => i64::MIN,
            last_final => self.time(last_final, &last)?,
        };
        let old = |time: i64| time.saturating_add(LIFE_MS) <= earliest;
        let first_time = self.time(first, &last)?;
        if !old(first_time) {
            return match first {
                1 => Ok(Some((head, Window { below: 0, since: i64::MIN, earliest }))),
                first => Err(missing(first - 1)),
            };
        }
        // `below` is old and `above` is not: the final block itself never is.
        let (mut below, mut since, mut above) = (first, first_time, last_final);
        while above - below > 1 {
            let middle = below + (above - below) / 2;
            let time = self.time(middle, &last)?;
            match old(time) {
                true => (below, since) = (middle, time),
                false => above = middle,
            }
        }
        Ok(Some((head, Window { below, since, earliest })))
    }

    /// The block of the chain at this height.
    pub fn block_at(&self, state: &DynamicPropertiesStore, height: i64) -> Result<BlockId, StoreError> {
        let last = self.last_block(state)?.ok_or_else(|| StoreError::Incomplete("the chain has not begun".into()))?;
        self.named_at(height, &last)
    }

    fn named_at(&self, height: i64, last: &BlockId) -> Result<BlockId, StoreError> {
        let name = self.name(height)?;
        self.belongs(&name, last)?;
        Ok(name)
    }

    /// The block that the index names is the last one, or below it and the next one follows.
    /// What is named above the last block proves nothing.
    fn belongs(&self, name: &BlockId, last: &BlockId) -> Result<(), StoreError> {
        let height = name.num() as i64;
        match name.num().cmp(&last.num()) {
            std::cmp::Ordering::Less => match self.block(&self.name(height + 1)?)?.parent == *name {
                true => Ok(()),
                false => Err(apart(height)),
            },
            std::cmp::Ordering::Equal if name == last => Ok(()),
            std::cmp::Ordering::Equal => {
                Err(StoreError::Decode(format!("`block-index` names another block than the last one at {height}")))
            }
            std::cmp::Ordering::Greater => {
                Err(StoreError::Decode(format!("block {height} is above the last one, which is {}", last.num())))
            }
        }
    }

    /// The names of the blocks above `below` up to `head`, without a gap.
    fn names(&self, below: i64, head: i64) -> Result<Vec<BlockId>, StoreError> {
        let mut names = Vec::new();
        let mut next = below + 1;
        while next <= head {
            let rows = self.index.scan_from(&BlockIndexStore::key_for(next), 4096)?;
            if rows.is_empty() {
                return Err(missing(next));
            }
            for (key, name) in rows {
                if next > head {
                    break;
                }
                if key != BlockIndexStore::key_for(next) {
                    return Err(missing(next));
                }
                names.push(BlockIndexStore::name_at(next, &name)?);
                next += 1;
            }
        }
        Ok(names)
    }

    /// How many of `names`, which begin above `below`, are on the way down from `last`.
    /// `None` if it does not meet them, or not known to: then all are written.
    fn meets(&self, mut last: BlockId, below: i64, names: &[BlockId]) -> Result<Option<usize>, StoreError> {
        loop {
            let at = last.num() as i64 - below;
            if at <= 0 {
                return Ok(None);
            }
            if names.get(at as usize - 1) == Some(&last) {
                return Ok(Some(at as usize));
            }
            last = match self.block(&last) {
                Ok(block) => block.parent,
                Err(StoreError::Backend(e)) => return Err(StoreError::Backend(e)),
                Err(_) => return Ok(None),
            };
        }
    }

    /// Whether `block` is known to be `last` or before it on its branch. It is not if a block between
    /// them is lost, as after a power loss: then the next start enters all again.
    fn leads_to(&self, mut last: BlockId, block: &BlockId) -> Result<bool, StoreError> {
        while last.num() > block.num() {
            last = match self.block(&last) {
                Ok(block) => block.parent,
                Err(StoreError::Backend(e)) => return Err(StoreError::Backend(e)),
                Err(_) => return Ok(false),
            };
        }
        Ok(last == *block)
    }

    fn mark(&self) -> Result<Option<Mark>, StoreError> {
        Ok(self.trans.get(MARK)?.and_then(|row| Mark::read(&row)))
    }

    fn name(&self, height: i64) -> Result<BlockId, StoreError> {
        BlockIndexStore::new(self.index.clone()).get(height).map_err(|e| match e {
            StoreError::NotFound => missing(height),
            e => e,
        })
    }

    fn time(&self, height: i64, last: &BlockId) -> Result<i64, StoreError> {
        Ok(self.block(&self.named_at(height, last)?)?.time)
    }

    fn block(&self, id: &BlockId) -> Result<Stored, StoreError> {
        Ok(self.read(id, false)?.0)
    }

    fn block_with_ids(&self, id: &BlockId) -> Result<(Stored, Vec<[u8; 32]>), StoreError> {
        self.read(id, true)
    }

    /// The block of the store, proven to be that one and to have the transactions of its
    /// header. Their ids are left out unless asked for: there are none then.
    fn read(&self, id: &BlockId, with_ids: bool) -> Result<(Stored, Vec<[u8; 32]>), StoreError> {
        #[cfg(test)]
        tests::WITH_IDS.set(tests::WITH_IDS.get() + usize::from(with_ids));
        let row = self.blocks.get(id.as_bytes())?.ok_or_else(|| missing(id.num() as i64))?;
        // The root is over the bytes as they lie, as where a block comes in.
        let same_transactions = |header: &Block| {
            tron_types::verify_tx_trie_root_raw(header, &row).map_err(|e| {
                StoreError::Decode(format!("the row of block {} has not the transactions of its header: {e}", id.num()))
            })
        };
        if let Some((stored, ids, header)) = read_plain(id, &row, with_ids) {
            same_transactions(&header)?;
            return Ok((stored, ids));
        }
        let block = tron_types::wire::read_block(&row)
            .map_err(|e| StoreError::Decode(format!("the row of block {} cannot be read: {e}", id.num())))?;
        if !tron_types::block_id_from_block(&block).is_ok_and(|of_row| of_row == *id) {
            return Err(StoreError::Decode(format!("the row of block {} holds something else", id.num())));
        }
        same_transactions(&block)?;
        let parent = block.block_header.as_ref().and_then(|header| header.raw_data.as_ref());
        let stored = Stored {
            parent: parent_id(parent.map_or(&[], |raw| &raw.parent_hash)),
            time: tron_types::wire::block_time(&block),
        };
        Ok((stored, if with_ids { tron_types::tx_ids(&block, Some(&row)) } else { Vec::new() }))
    }
}

/// The block without decoding its transactions, if its row is plain and is that block's, and
/// a block with its header alone.
fn read_plain(id: &BlockId, row: &[u8], with_ids: bool) -> Option<(Stored, Vec<[u8; 32]>, Block)> {
    let header = tron_types::wire::spans(row, 2)?;
    let raw = tron_types::wire::spans(header.first()?, 1)?;
    let raw = raw.first()?;
    if tron_crypto::hash::sha256(raw)[8..] != id.as_bytes()[8..] {
        return None;
    }
    let block = tron_types::wire::plain_block(row)?;
    let raw = tron_proto::block_header::Raw::decode(*raw).ok()?;
    if raw.number as u64 != id.num() {
        return None;
    }
    let stored = Stored { parent: parent_id(&raw.parent_hash), time: block.time };
    let ids = if with_ids { block.tx_ids() } else { Vec::new() };
    let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
    Some((stored, ids, Block { block_header: Some(header), ..Default::default() }))
}

/// Nothing follows a hash of another length.
fn parent_id(hash: &[u8]) -> BlockId {
    BlockId::from_raw(hash.try_into().unwrap_or_default())
}

fn rows_of(block: &BlockId, ids: &[[u8; 32]]) -> Vec<WriteOp> {
    let height = &block.as_bytes()[..8];
    ids.iter().filter(|id| **id != [0; 32]).map(|id| WriteOp::Put(id.to_vec(), height.to_vec())).collect()
}

fn apart(height: i64) -> StoreError {
    StoreError::Decode(format!(
        "block {} does not follow the block that `block-index` names at {height}, so block {height} may be another one",
        height + 1
    ))
}

fn missing(height: i64) -> StoreError {
    StoreError::Incomplete(format!(
        "block {height} is not in `block` or not in `block-index`, and without it the node cannot tell which \
         transactions the chain has already: it needs every block of the 24 hours before the last final one. \
         Copy both stores from a stopped node that has them, or begin from a snapshot that does"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::MemBackend;
    use crate::stores::{dynamic_properties_keys as keys, BlockStore};
    use std::sync::atomic::AtomicUsize;
    use tron_proto::{block_header, transaction, Transaction};

    thread_local! {
        /// How many blocks were read with the ids of their transactions.
        pub(super) static WITH_IDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    const HOUR: i64 = 60 * 60 * 1000;
    const START: i64 = 1_700_000_000_000;

    /// Fails when asked for a chosen key, and at a chosen write from now on.
    #[derive(Default)]
    struct Failing {
        inner: MemBackend,
        unreadable: std::sync::Mutex<Option<Vec<u8>>>,
        writes_left: AtomicUsize,
    }
    impl Failing {
        fn new() -> Self {
            Self { writes_left: AtomicUsize::new(usize::MAX), ..Self::default() }
        }
    }
    impl KvBackend for Failing {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, crate::KvError> {
            if self.unreadable.lock().unwrap().as_deref() == Some(key) {
                return Err(crate::KvError::Backend("unreadable".into()));
            }
            self.inner.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), crate::KvError> {
            self.write_batch(&[WriteOp::Put(key.to_vec(), value.to_vec())])
        }
        fn delete(&self, key: &[u8]) -> Result<(), crate::KvError> {
            self.write_batch(&[WriteOp::Delete(key.to_vec())])
        }
        fn write_batch(&self, ops: &[WriteOp]) -> Result<(), crate::KvError> {
            let left = self.writes_left.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| left.checked_sub(1));
            left.map_err(|_| crate::KvError::Backend("broken off".into()))?;
            self.inner.write_batch(ops)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, crate::KvError> {
            self.inner.scan_all()
        }
        fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, crate::KvError> {
            self.inner.scan_from(start, limit)
        }
    }

    /// Settings that change right after the number of the last block is read, once for each
    /// step that is left.
    #[derive(Default)]
    struct Moving {
        inner: MemBackend,
        steps: std::sync::Mutex<Vec<Vec<WriteOp>>>,
    }
    impl KvBackend for Moving {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, crate::KvError> {
            let value = self.inner.get(key);
            if key == keys::LATEST_BLOCK_HEADER_NUMBER {
                if let Some(step) = self.steps.lock().unwrap().pop() {
                    self.inner.write_batch(&step)?;
                }
            }
            value
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), crate::KvError> {
            self.inner.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), crate::KvError> {
            self.inner.delete(key)
        }
        fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, crate::KvError> {
            self.inner.scan_from(start, limit)
        }
    }

    fn tx(n: i64) -> Transaction {
        let raw = transaction::Raw { timestamp: n, ..Default::default() };
        Transaction { raw_data: Some(raw), ..Default::default() }
    }

    fn id_of(n: i64) -> [u8; 32] {
        tron_types::tx_id(&tx(n)).unwrap()
    }

    /// The stores of a node and what it does with them, block by block.
    struct Node {
        trans: Arc<Failing>,
        blocks: Arc<Failing>,
        index: Arc<Failing>,
        settings: Arc<Moving>,
        state: DynamicPropertiesStore,
        chain: ChainTransactions,
    }

    impl Node {
        fn new() -> Self {
            let (trans, blocks, index) = (Arc::new(Failing::new()), Arc::new(Failing::new()), Arc::new(Failing::new()));
            let chain = ChainTransactions::new(trans.clone(), blocks.clone(), index.clone());
            let settings = Arc::new(Moving::default());
            Self { trans, blocks, index, state: DynamicPropertiesStore::new(settings.clone()), settings, chain }
        }

        /// A block on `parent`, stored. `n` are its transactions.
        fn block(&self, parent: BlockId, number: i64, time: i64, n: &[i64]) -> BlockId {
            let transactions: Vec<_> = n.iter().map(|n| tx(*n)).collect();
            let raw = block_header::Raw {
                number,
                timestamp: time,
                parent_hash: parent.as_bytes().to_vec(),
                tx_trie_root: tron_types::calc_tx_trie_root(&transactions).map_or(Vec::new(), |root| root.to_vec()),
                ..Default::default()
            };
            let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
            let block = Block { transactions, block_header: Some(header) };
            let id = tron_types::block_id_from_block(&block).unwrap();
            BlockStore::new(self.blocks.clone()).put(&id, &block).unwrap();
            id
        }

        fn head(&self) -> BlockId {
            BlockId::from_raw(self.state.latest_block_header_hash().unwrap().unwrap_or_default())
        }

        fn stand_on(&self, id: BlockId) {
            BlockIndexStore::new(self.index.clone()).put(&id).unwrap();
            self.state.save_latest_block_header_number(id.num() as i64);
            self.state.save_latest_block_header_timestamp(self.chain.block(&id).unwrap().time);
            self.state.save_latest_block_header_hash(id.as_bytes());
        }

        fn stand_on_unread(&self, id: BlockId) {
            BlockIndexStore::new(self.index.clone()).put(&id).unwrap();
            self.state.save_latest_block_header_number(id.num() as i64);
            self.state.save_latest_block_header_timestamp(START + HOUR);
            self.state.save_latest_block_header_hash(id.as_bytes());
        }

        /// As a build that knows nothing of the mark takes the block: rows and no mark.
        fn apply_as_before(&self, id: BlockId) {
            self.trans.write_batch(&rows_of(&id, &self.chain.block_with_ids(&id).unwrap().1)).unwrap();
            self.stand_on(id);
        }

        fn apply(&self, id: BlockId) {
            let (block, ids) = self.chain.block_with_ids(&id).unwrap();
            self.chain.record(&id, &block.parent, block.time, &ids).unwrap();
            self.stand_on(id);
        }

        /// Blocks on the last one, each with the transaction of its number, the last at `hours`.
        fn grow(&self, hours: &[i64]) {
            for hour in hours {
                let number = self.head().num() as i64 + 1;
                self.apply(self.block(self.head(), number, START + hour * HOUR, &[number]));
            }
        }

        fn has(&self, n: i64) -> Result<bool, StoreError> {
            Ok(self.chain.has(&self.state, &[id_of(n)])?.is_some())
        }

        fn drop_block(&self, number: i64) {
            let index = BlockIndexStore::new(self.index.clone());
            self.blocks.delete(index.get(number).unwrap().as_bytes()).unwrap();
            index.delete(number).unwrap();
        }

        /// An empty block beside the one at `number`, on the same parent. Its name is not entered.
        fn sibling(&self, number: i64) -> BlockId {
            let block = self.chain.block(&self.name(number)).unwrap();
            self.block(block.parent, number, block.time - 1, &[])
        }

        fn name(&self, number: i64) -> BlockId {
            BlockId::from_raw(self.index.get(&number.to_be_bytes()).unwrap().unwrap().try_into().unwrap())
        }

        fn enter_at(&self, height: i64, name: &BlockId) {
            self.index.put(&height.to_be_bytes(), name.as_bytes()).unwrap();
        }

        fn lose_the_mark(&self) {
            self.trans.delete(MARK).unwrap();
        }

        fn lose_all_rows(&self) {
            for (key, _) in self.trans.inner.scan_all().unwrap() {
                self.trans.delete(&key).unwrap();
            }
        }
    }

    fn names_height(result: Result<impl std::fmt::Debug, StoreError>, height: i64) {
        match result {
            Err(StoreError::Incomplete(text)) => {
                assert!(text.starts_with(&format!("block {height} ")) && text.contains("snapshot"), "{text}");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn the_block_at_the_height_answers() {
        let node = Node::new();
        assert_eq!(node.has(1), Ok(false), "nothing before the first block");
        node.grow(&[0, 1, 2]);
        for n in 1..=3 {
            assert_eq!(node.has(n), Ok(true), "{n}");
        }
        assert_eq!(node.has(4), Ok(false));
        let ids = [[0; 32], id_of(9), id_of(3), id_of(1)];
        assert_eq!(node.chain.has(&node.state, &ids), Ok(Some(id_of(3))), "the first one there");
        assert_eq!(node.chain.has(&node.state, &[[0; 32]]), Ok(None), "no id is no transaction");

        // On the way to the next block its rows are there, and it is not.
        let next = node.block(node.head(), 4, START + 3 * HOUR, &[4]);
        let (block, ids) = node.chain.block_with_ids(&next).unwrap();
        node.chain.record(&next, &block.parent, block.time, &ids).unwrap();
        assert_eq!(node.has(4), Ok(false));
        node.stand_on(next);
        assert_eq!(node.has(4), Ok(true));
    }

    /// How many keys each call asked for.
    struct Calls(Arc<Failing>, std::sync::Mutex<Vec<usize>>);

    impl KvBackend for Calls {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, crate::KvError> {
            self.1.lock().unwrap().push(1);
            self.0.get(key)
        }
        fn multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, crate::KvError> {
            self.1.lock().unwrap().push(keys.len());
            self.0.multi_get(keys)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), crate::KvError> {
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), crate::KvError> {
            self.0.delete(key)
        }
    }

    /// Who asks once has the mark and the rows in one call; who asks for one after another
    /// reads the mark once.
    #[test]
    fn the_mark_comes_with_the_rows_of_a_single_question() {
        let node = Node::new();
        node.grow(&[0, 1, 2]);
        let trans = Arc::new(Calls(node.trans.clone(), Default::default()));
        let chain = ChainTransactions::new(trans.clone(), node.blocks.clone(), node.index.clone());
        let calls = || std::mem::take(&mut *trans.1.lock().unwrap());

        assert_eq!(chain.has(&node.state, &[id_of(9), id_of(8), [0; 32]]), Ok(None));
        assert_eq!(calls(), [3]);
        assert_eq!(chain.has(&node.state, &[id_of(2)]), Ok(Some(id_of(2))));
        assert_eq!(calls(), [2]);
        assert_eq!(chain.has(&node.state, &[[0; 32]]), Ok(None));
        assert!(calls().is_empty());

        let at = chain.as_of_last(&node.state).unwrap().unwrap();
        assert_eq!([9, 2].map(|n| chain.has_at(&at, &[id_of(n)])), [Ok(None), Ok(Some(id_of(2)))]);
        assert_eq!(calls(), [1, 1, 1]);
    }

    #[test]
    fn a_change_of_branch_and_the_way_back() {
        let node = Node::new();
        node.grow(&[0, 1]);
        let fork = node.head();
        let old = node.block(fork, 3, START + 2 * HOUR, &[10, 20]);
        node.apply(old);

        // Taken back: what the old block had is free, on whatever is made next.
        node.stand_on(fork);
        assert_eq!((node.has(10), node.has(2)), (Ok(false), Ok(true)));
        let new = node.block(fork, 3, START + 3 * HOUR, &[30]);
        node.apply(new);
        assert_eq!((node.has(10), node.has(20), node.has(30)), (Ok(false), Ok(false), Ok(true)));
        let newer = node.block(new, 4, START + 4 * HOUR, &[10]);
        node.apply(newer);
        assert_eq!((node.has(10), node.has(20)), (Ok(true), Ok(false)));

        // And back again. The row of 10 is of the other branch until the block is written.
        node.stand_on(fork);
        node.apply(old);
        assert_eq!((node.has(10), node.has(20), node.has(30)), (Ok(true), Ok(true), Ok(false)));
        assert_eq!(node.chain.mark().unwrap(), Some(Mark { since: i64::MIN, last: old }), "nothing was left out");
    }

    #[test]
    fn a_whole_transaction_in_the_row_is_there_if_it_is_that_one() {
        let node = Node::new();
        node.grow(&[0]);
        node.trans.put(&id_of(50), &tx(50).encode_to_vec()).unwrap();
        assert_eq!(node.has(50), Ok(true));
        for wrong in [tx(51).encode_to_vec(), Vec::new(), vec![1, 2, 3]] {
            node.trans.put(&id_of(50), &wrong).unwrap();
            assert!(matches!(node.has(50), Err(StoreError::Decode(_))), "{wrong:?}");
        }
    }

    /// Whatever cannot be read is an error, never "not there" and never "there".
    #[test]
    fn what_cannot_be_read_is_an_error() {
        let fails = |what: &str, break_it: &dyn Fn(&Node)| {
            let node = Node::new();
            node.grow(&[0, 1, 2, 3]);
            break_it(&node);
            let error = node.has(3).expect_err(what);
            assert!(error.is_store_failure(), "{what}: {error}");
        };
        let name = |node: &Node| *BlockIndexStore::new(node.index.clone()).get(3).unwrap().as_bytes();
        fails("the mark", &|node| *node.trans.unreadable.lock().unwrap() = Some(MARK.to_vec()));
        fails("no mark", &|node| node.lose_the_mark());
        fails("a mark of another build", &|node| node.trans.put(MARK, &[2; 41]).unwrap());
        fails("the row", &|node| *node.trans.unreadable.lock().unwrap() = Some(id_of(3).to_vec()));
        fails("the index", &|node| *node.index.unreadable.lock().unwrap() = Some(3i64.to_be_bytes().to_vec()));
        fails("a gap in the index", &|node| node.index.delete(&3i64.to_be_bytes()).unwrap());
        fails("the block", &|node| *node.blocks.unreadable.lock().unwrap() = Some(name(node).to_vec()));
        fails("no block", &|node| node.blocks.delete(&name(node)).unwrap());
        fails("half a block", &|node| {
            let row = node.blocks.get(&name(node)).unwrap().unwrap();
            node.blocks.put(&name(node), &row[..row.len() / 2]).unwrap();
        });
        fails("an empty row", &|node| node.blocks.put(&name(node), &[]).unwrap());
        fails("another block", &|node| {
            let other = node.block(node.head(), 5, START, &[7]);
            let row = node.blocks.get(other.as_bytes()).unwrap().unwrap();
            node.blocks.put(&name(node), &row).unwrap();
        });
    }

    #[test]
    fn older_than_every_block_kept_is_there_only_if_the_day_is_kept() {
        let node = Node::new();
        node.grow(&[0, 1, 2, 30, 31]);
        node.drop_block(1);
        assert_eq!(node.has(1), Ok(true), "older than a day, and its block is cut off");
        node.drop_block(2);
        node.drop_block(3);
        names_height(node.has(1), 1);
        // A gap above the first block kept is one, however old.
        let node = Node::new();
        node.grow(&[0, 1, 2, 30, 31]);
        node.drop_block(2);
        names_height(node.has(2), 2);
    }

    /// The first start of this build on a chain that has no mark, and rows or not.
    #[test]
    fn a_start_writes_what_is_missing() {
        for final_block in [0, 1, 2, 3] {
            let node = Node::new();
            node.grow(&[0, 1, 2]);
            node.state.save_latest_solidified_block_num(final_block);
            node.lose_all_rows();
            assert!(node.has(1).is_err());
            node.chain.complete(&node.state).unwrap();
            for n in 1..=3 {
                assert_eq!(node.has(n), Ok(true), "final {final_block}: {n}");
            }
            let rows = node.trans.inner.scan_all().unwrap();
            node.trans.writes_left.store(0, Ordering::SeqCst);
            node.chain.complete(&node.state).unwrap();
            assert_eq!(node.trans.inner.scan_all().unwrap(), rows, "the next start has nothing to write");
        }
        Node::new().chain.complete(&Node::new().state).unwrap();
    }

    /// A start reads every block of the day, and makes out the ids of those it writes alone.
    #[test]
    fn a_start_makes_the_ids_of_what_it_writes() {
        let node = Node::new();
        node.grow(&[0, 1, 2, 3, 4]);
        let made = || {
            WITH_IDS.set(0);
            node.chain.complete(&node.state).unwrap();
            WITH_IDS.get()
        };
        assert_eq!(made(), 0, "all are marked");
        node.trans.put(MARK, &row_of(Mark { since: i64::MIN, last: node.name(3) })).unwrap();
        assert_eq!((made(), made()), (2, 0));
        node.lose_all_rows();
        assert_eq!(made(), 5);
        assert!((1..=5).all(|n| node.has(n) == Ok(true)));
        // One behind the mark is read all the same.
        node.blocks.delete(node.name(2).as_bytes()).unwrap();
        names_height(node.chain.complete(&node.state), 2);
    }

    /// The day counts from the final block, for a change of branch may go down to it. Here
    /// the network stood for twenty hours after it. A day behind the last block would not do.
    #[test]
    fn after_a_jump_of_time_a_rewind_finds_its_day_known() {
        let node = Node::new();
        node.grow(&[0, 5, 10, 20, 26, 27]);
        node.state.save_latest_solidified_block_num(4);
        let last_final = BlockIndexStore::new(node.index.clone()).get(4).unwrap();
        node.grow(&[47, 48]);
        node.lose_all_rows();
        node.chain.complete(&node.state).unwrap();
        assert_eq!(node.has(8), Ok(true));

        node.stand_on(last_final);
        node.apply(node.block(last_final, 5, START + 48 * HOUR, &[60]));
        node.stand_on(last_final);
        for n in 1..=4 {
            assert_eq!(node.has(n), Ok(true), "{n}, at the time of the final block");
        }
        assert_eq!((node.has(5), node.has(60)), (Ok(false), Ok(false)));
    }

    #[test]
    fn the_window_is_cut_by_time_and_every_block_of_it_must_be_there() {
        // Blocks 1 to 3 are a day before the final one or more, 3 to the very moment.
        let grown = || {
            let node = Node::new();
            node.grow(&[0, 1, 6, 7, 20, 30, 31]);
            node.state.save_latest_solidified_block_num(6);
            node.lose_all_rows();
            node
        };
        let node = grown();
        assert_eq!(node.chain.oldest_needed(&node.state), Ok(Some(3)));
        node.chain.complete(&node.state).unwrap();
        assert_eq!((node.has(3), node.has(4), node.has(7)), (Ok(false), Ok(true), Ok(true)));

        // Everything below may be gone, and nothing else.
        let node = grown();
        node.drop_block(1);
        node.drop_block(2);
        node.chain.complete(&node.state).unwrap();
        for gone in 4..=6 {
            let node = grown();
            node.drop_block(gone);
            names_height(node.chain.complete(&node.state), gone);
            assert_eq!(node.chain.mark(), Ok(None));
        }
        let node = grown();
        for number in 1..=3 {
            node.drop_block(number);
        }
        names_height(node.chain.complete(&node.state), 3);
        // The mark is no replacement for the blocks: rows are read by them.
        let node = grown();
        node.chain.complete(&node.state).unwrap();
        for number in 1..=4 {
            node.drop_block(number);
        }
        names_height(node.chain.complete(&node.state), 4);
        let node = grown();
        let other = node.block(BlockId::from_raw([0; 32]), 5, START + 20 * HOUR, &[]);
        BlockIndexStore::new(node.index.clone()).put(&other).unwrap();
        assert!(matches!(node.chain.complete(&node.state), Err(StoreError::Decode(_))), "no chain");
    }

    /// Whether there is something to write or not, each block of the day must be there, be
    /// the one it is named, and follow the one before it; the first follows the last old one.
    #[test]
    fn a_start_proves_every_block_of_the_day() {
        let mut wrong = Vec::new();
        for marked in [true, false] {
            // 3 is the last old block, 6 the final one, 7 the last.
            for at in 3..=6 {
                for case in ["a sibling", "the block above", "no body", "half a body", "a body of another number", "a transaction lost"] {
                    let node = Node::new();
                    node.grow(&[0, 1, 6, 7, 20, 30, 31]);
                    node.state.save_latest_solidified_block_num(6);
                    if !marked {
                        node.lose_all_rows();
                    }
                    let name = node.name(at);
                    let row = node.blocks.get(name.as_bytes()).unwrap().unwrap();
                    match case {
                        "a sibling" => node.enter_at(at, &node.sibling(at)),
                        "the block above" => node.enter_at(at, &node.name(at + 1)),
                        "no body" => node.blocks.delete(name.as_bytes()).unwrap(),
                        "half a body" => node.blocks.put(name.as_bytes(), &row[..row.len() / 2]).unwrap(),
                        "a transaction lost" => {
                            let mut block = tron_types::wire::read_block(&row).unwrap();
                            block.transactions.clear();
                            BlockStore::new(node.blocks.clone()).put(&name, &block).unwrap();
                        }
                        _ => {
                            // Block 2 with the number of this one in its name.
                            let mut other = *node.name(2).as_bytes();
                            let row = node.blocks.get(&other).unwrap().unwrap();
                            other[..8].copy_from_slice(&at.to_be_bytes());
                            node.blocks.put(&other, &row).unwrap();
                            node.enter_at(at, &BlockId::from_raw(other));
                        }
                    }
                    let mark = node.trans.get(MARK).unwrap();
                    let answer = node.chain.complete(&node.state);
                    let named = matches!(&answer, Err(e) if e.is_store_failure() && e.to_string().contains(&format!("block {at} ")));
                    if !named || node.trans.get(MARK).unwrap() != mark {
                        wrong.push((marked, at, case, answer));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "(marked, height, what is wrong there, the start): {wrong:#?}");
    }

    /// The number and the id of the last block are two rows, and the next block may be stored
    /// and named already. Unless the two are of one block nothing is answered or written.
    #[test]
    fn a_last_block_of_two_minds_is_no_answer() {
        type Broken<'a> = (&'a str, &'a dyn Fn(&Node));
        let cases: [Broken; 11] = [
            ("the id of the block before", &|node| node.state.save_latest_block_header_hash(node.name(3).as_bytes())),
            ("the id of the next one", &|node| node.state.save_latest_block_header_hash(node.name(5).as_bytes())),
            ("no id", &|node| node.settings.delete(keys::LATEST_BLOCK_HEADER_HASH).unwrap()),
            ("java's zero byte for an id", &|node| node.settings.put(keys::LATEST_BLOCK_HEADER_HASH, &[0]).unwrap()),
            ("no number", &|node| node.settings.delete(keys::LATEST_BLOCK_HEADER_NUMBER).unwrap()),
            ("number 0", &|node| node.state.save_latest_block_header_number(0)),
            ("the number of the block before", &|node| node.state.save_latest_block_header_number(3)),
            ("the number of the next one", &|node| node.state.save_latest_block_header_number(5)),
            ("a number below 0", &|node| node.state.save_latest_block_header_number(-1)),
            ("a number of two bytes", &|node| node.settings.put(keys::LATEST_BLOCK_HEADER_NUMBER, &[0, 4]).unwrap()),
            ("neither", &|node| {
                node.settings.delete(keys::LATEST_BLOCK_HEADER_NUMBER).unwrap();
                node.settings.delete(keys::LATEST_BLOCK_HEADER_HASH).unwrap();
            }),
        ];
        let mut wrong = Vec::new();
        for (what, break_it) in cases {
            for marked in [true, false] {
                let node = Node::new();
                node.grow(&[0, 1, 2, 3]);
                node.enter_at(5, &node.block(node.head(), 5, START + 4 * HOUR, &[]));
                if !marked {
                    node.lose_the_mark();
                }
                let rows = node.trans.inner.scan_all().unwrap();
                break_it(&node);
                let told = |e: StoreError| if e.is_store_failure() { "an error" } else { "not of the store" };
                let answers = [
                    node.chain.oldest_needed(&node.state).map_or_else(told, |_| "ok"),
                    node.chain.complete(&node.state).map_or_else(told, |_| "ok"),
                    node.has(4).map_or_else(told, |_| "ok"),
                    node.has(99).map_or_else(told, |_| "ok"),
                    node.chain.block_at(&node.state, 3).map_or_else(told, |_| "ok"),
                ];
                if answers != ["an error"; 5] || node.trans.inner.scan_all().unwrap() != rows {
                    wrong.push((what, marked, answers));
                }
            }
        }
        assert!(wrong.is_empty(), "(…, oldest needed, a start, two questions, the block at 3): {wrong:#?}");
    }

    /// Nothing at all, the settings alone, and the genesis block with the next one named.
    #[test]
    fn before_the_first_block_there_is_nothing_to_ask() {
        for begun in ["empty", "settings", "genesis", "genesis and a name"] {
            let node = Node::new();
            if begun != "empty" {
                node.state.save_latest_block_header_number(0);
                node.settings.put(keys::LATEST_BLOCK_HEADER_HASH, &[0]).unwrap();
            }
            if begun.starts_with("genesis") {
                let genesis = node.block(BlockId::from_raw([0; 32]), 0, 0, &[7]);
                node.enter_at(0, &genesis);
                node.state.save_latest_block_header_hash(genesis.as_bytes());
                if begun.ends_with("name") {
                    node.enter_at(1, &node.block(genesis, 1, START, &[1]));
                }
            }
            assert_eq!(node.chain.oldest_needed(&node.state), Ok(None), "{begun}");
            assert_eq!(node.chain.complete(&node.state), Ok(()), "{begun}");
            assert_eq!(node.has(1), Ok(false), "{begun}");
        }
    }

    /// A block is committed between the reading of the number and of the id: both are read
    /// again. If they never fit that is an error, and no waiting without end.
    #[test]
    fn a_last_block_that_moves_is_read_again() {
        let node = Node::new();
        node.grow(&[0, 1, 2, 3]);
        let (fourth, fifth) = (node.head(), node.block(node.head(), 5, START + 3 * HOUR, &[5]));
        let (block, ids) = node.chain.block_with_ids(&fifth).unwrap();
        node.chain.record(&fifth, &block.parent, block.time, &ids).unwrap();
        node.enter_at(5, &fifth);
        let to = |id: BlockId| {
            vec![
                WriteOp::Put(keys::LATEST_BLOCK_HEADER_NUMBER.to_vec(), id.as_bytes()[..8].to_vec()),
                WriteOp::Put(keys::LATEST_BLOCK_HEADER_HASH.to_vec(), id.as_bytes().to_vec()),
            ]
        };
        let ask = |steps: Vec<Vec<WriteOp>>| {
            node.settings.write_batch(&to(fourth)).unwrap();
            *node.settings.steps.lock().unwrap() = steps;
            node.has(5)
        };
        assert_eq!(ask(vec![]), Ok(false), "before");
        assert_eq!(ask(vec![to(fifth)]), Ok(true), "meanwhile");
        assert_eq!(ask(vec![to(fourth), to(fifth)]), Ok(false), "there and back");
        let endless = ask((0..40).map(|n| to(if n % 2 == 0 { fourth } else { fifth })).collect());
        assert!(matches!(&endless, Err(e) if e.is_store_failure()), "{endless:?}");
        assert!(node.settings.steps.lock().unwrap().len() > 30, "asked a few times and no more");
    }

    /// The rows of the index that a start scans are held to the same rule as one that is
    /// asked for. It does not ask for 6 by itself.
    #[test]
    fn a_scanned_name_is_of_its_height() {
        for marked in [true, false] {
            let node = Node::new();
            node.grow(&[0, 1, 6, 7, 8, 9, 20, 30, 31]);
            node.state.save_latest_solidified_block_num(8);
            if !marked {
                node.lose_all_rows();
            }
            node.enter_at(6, &node.name(7));
            assert!(node.chain.window(&node.state).is_ok());
            let expected = StoreError::Decode("the name of block 6 is of block 7".into());
            assert_eq!(node.chain.complete(&node.state), Err(expected), "marked: {marked}");
        }
    }

    /// The row of a block with these transactions, and its id.
    fn row_with(parent: BlockId, root: Vec<u8>, transactions: &[Vec<u8>], form: &str) -> (BlockId, Vec<u8>) {
        use tron_proto::wire::{put_bytes, put_varint};
        let raw = block_header::Raw {
            number: parent.num() as i64 + 1,
            timestamp: START + HOUR,
            parent_hash: parent.as_bytes().to_vec(),
            tx_trie_root: root,
            ..Default::default()
        };
        let header = BlockHeader { raw_data: Some(raw), ..Default::default() }.encode_to_vec();
        let mut row = Vec::new();
        if form.contains("header first") {
            put_bytes(&mut row, 2, &header);
        }
        transactions.iter().for_each(|tx| put_bytes(&mut row, 1, tx));
        if !form.contains("header first") {
            put_bytes(&mut row, 2, &header);
        }
        // Such a row cannot be read without decoding it.
        if form.contains("unknown field") {
            put_varint(&mut row, 20, 1);
        }
        (tron_types::block_id_from_block(&tron_types::wire::read_block(&row).unwrap()).unwrap(), row)
    }

    /// The header can be whole and a transaction lost. The root in it tells, over the bytes
    /// as they lie: in whatever order they are, and not as they would be encoded here.
    #[test]
    fn a_body_has_the_transactions_of_its_header() {
        use tron_proto::wire::put_bytes;
        let mut wrong = Vec::new();
        for form in [
            "java's",
            "header first",
            "unknown field",
            "signature first",
            "signature first, unknown field, header first",
        ] {
            let node = Node::new();
            node.grow(&[0]);
            let (signed, signature) = (tx(2).raw_data.unwrap().encode_to_vec(), [7; 65]);
            let mut transaction = Vec::new();
            if form.contains("signature first") {
                put_bytes(&mut transaction, 2, &signature);
                put_bytes(&mut transaction, 1, &signed);
            } else {
                put_bytes(&mut transaction, 1, &signed);
                put_bytes(&mut transaction, 2, &signature);
            }
            let transactions = [transaction];
            let root = tron_types::wire::tx_trie_root_of_bytes(&transactions).unwrap().to_vec();
            let (id, row) = row_with(node.head(), root.clone(), &transactions, form);
            assert_eq!(tron_types::wire::time_and_tx_ids(&row).is_none(), form.contains("unknown field"), "{form}");
            let (same, lost) = row_with(node.head(), root, &[], form);
            assert_eq!(id, same);
            node.blocks.put(id.as_bytes(), &row).unwrap();
            node.apply(id);
            node.grow(&[2]);
            node.chain.complete(&node.state).unwrap();
            assert_eq!(node.has(2), Ok(true), "{form}");

            let mut bad = vec![("lost", lost)];
            if form.contains("signature first") {
                // As a store that kept no bytes would have written it.
                let decoded = tron_types::wire::read_block(&row).unwrap();
                bad.push(("encoded anew", tron_types::wire::encode_block(&decoded)));
            }
            let rows = node.trans.inner.scan_all().unwrap();
            for (what, bad) in bad {
                node.blocks.put(id.as_bytes(), &bad).unwrap();
                let told = |e: &StoreError| e.is_store_failure() && e.to_string().contains("block 2 ");
                let asked = node.has(2);
                let marked = node.chain.complete(&node.state);
                assert_eq!(node.trans.inner.scan_all().unwrap(), rows);
                node.lose_all_rows();
                let unmarked = node.chain.complete(&node.state);
                let mark = node.chain.mark().unwrap();
                node.trans.write_batch(&rows.iter().map(|(k, v)| WriteOp::Put(k.clone(), v.clone())).collect::<Vec<_>>()).unwrap();
                if !asked.as_ref().is_err_and(told) || !marked.as_ref().is_err_and(told) || !unmarked.as_ref().is_err_and(told) || mark.is_some() {
                    wrong.push((form, what, asked, marked, unmarked, mark));
                }
            }
        }
        assert!(wrong.is_empty(), "(form, row, asked, a start with the mark, one without, its mark): {wrong:#?}");
    }

    /// java writes 32 zeros where there is no transaction, and nothing is as good.
    #[test]
    fn a_body_without_transactions_has_one_of_two_roots() {
        for form in ["java's", "unknown field"] {
            for (root, good) in [(vec![], true), (vec![0; 32], true), (vec![1; 32], false), (vec![0; 31], false)] {
                let node = Node::new();
                node.grow(&[0]);
                let (id, row) = row_with(node.head(), root.clone(), &[], form);
                node.blocks.put(id.as_bytes(), &row).unwrap();
                node.stand_on_unread(id);
                assert_eq!(node.chain.complete(&node.state).is_ok(), good, "{form}, {root:?}");
            }
        }
    }

    /// A row is the block of its key only if the number is the same as well, whatever comes
    /// before and after it.
    #[test]
    fn a_row_of_another_number_is_not_that_block() {
        let node = Node::new();
        node.grow(&[0, 1]);
        let name = node.name(2);
        let row = node.blocks.get(name.as_bytes()).unwrap().unwrap();
        let mut other = *name.as_bytes();
        other[..8].copy_from_slice(&3i64.to_be_bytes());
        node.blocks.put(&other, &row).unwrap();
        assert!(node.chain.block(&name).is_ok());
        assert!(matches!(node.chain.block(&BlockId::from_raw(other)), Err(StoreError::Decode(_))));
    }

    /// The name of a block is replaced while the node runs. What a row says of that height
    /// is in doubt then, and nobody is told that the transaction is not there.
    #[test]
    fn a_name_replaced_after_the_start_is_no_answer() {
        let mut wrong = Vec::new();
        for at in 1..=4 {
            for case in ["a sibling", "another number"] {
                let node = Node::new();
                node.grow(&[0, 1, 2, 3]);
                node.chain.complete(&node.state).unwrap();
                let name = node.name(at);
                let other = if case == "a sibling" { node.sibling(at) } else { node.name(at % 4 + 1) };
                node.enter_at(at, &other);
                let answer = node.has(at);
                if !matches!(&answer, Err(e) if e.is_store_failure()) {
                    wrong.push((at, case, answer));
                }
                node.enter_at(at, &name);
                assert_eq!(node.has(at), Ok(true));
            }
        }
        assert!(wrong.is_empty(), "(height, its name, the answer): {wrong:?}");
    }

    #[test]
    fn broken_off_it_is_done_again() {
        let node = Node::new();
        let hours: Vec<i64> = vec![0; 2 * BLOCKS_AT_ONCE + 10];
        node.grow(&hours);
        node.lose_all_rows();
        node.trans.writes_left.store(1, Ordering::SeqCst);
        assert!(node.chain.complete(&node.state).is_err());
        assert_eq!(node.trans.inner.len(), BLOCKS_AT_ONCE, "a part of the rows, and no mark");
        assert!(node.has(1).is_err());
        node.trans.writes_left.store(usize::MAX, Ordering::SeqCst);
        node.chain.complete(&node.state).unwrap();
        assert_eq!((node.has(1), node.has(hours.len() as i64)), (Ok(true), Ok(true)));

        // Behind a mark each part counts for itself.
        let first = BlockIndexStore::new(node.index.clone()).get(5).unwrap();
        node.trans.put(MARK, &row_of(Mark { since: i64::MIN, last: first })).unwrap();
        node.trans.writes_left.store(1, Ordering::SeqCst);
        assert!(node.chain.complete(&node.state).is_err());
        assert_eq!(node.chain.mark().unwrap().unwrap().last.num() as usize, 5 + BLOCKS_AT_ONCE);
    }

    fn row_of(mark: Mark) -> Vec<u8> {
        match mark.write() {
            WriteOp::Put(_, row) => row,
            WriteOp::Delete(_) => unreachable!(),
        }
    }

    /// A build without the mark took blocks between two starts, also on another branch.
    #[test]
    fn blocks_of_an_older_build_are_caught_up_with() {
        let node = Node::new();
        node.grow(&[0, 1]);
        let fork = node.head();
        let left = node.block(fork, 3, START + 2 * HOUR, &[10]);
        node.apply(left);
        node.stand_on(fork);
        let mut on = fork;
        for (number, n) in [(3, vec![30]), (4, vec![20]), (5, vec![10])] {
            on = node.block(on, number, START + (number + 1) * HOUR, &n);
            node.apply_as_before(on);
        }
        // Even without the rows.
        node.trans.delete(&id_of(20)).unwrap();
        node.trans.delete(&id_of(30)).unwrap();
        assert!(node.has(20).is_err(), "the mark does not reach the last block");
        node.chain.complete(&node.state).unwrap();
        for n in [1, 2, 10, 20, 30] {
            assert_eq!(node.has(n), Ok(true), "{n}");
        }
        assert_eq!(node.chain.mark(), Ok(Some(Mark { since: i64::MIN, last: on })));
    }

    /// Whoever writes a block that does not follow the last one written says so.
    #[test]
    fn the_mark_goes_over_no_hole_and_over_empty_blocks() {
        let node = Node::new();
        node.grow(&[0, 1]);
        node.apply(node.block(node.head(), 3, START + 2 * HOUR, &[]));
        assert_eq!(node.chain.mark().unwrap(), Some(Mark { since: i64::MIN, last: node.head() }));
        assert_eq!(node.has(1), Ok(true));

        node.stand_on(node.block(node.head(), 4, START + 3 * HOUR, &[4]));
        node.apply(node.block(node.head(), 5, START + 4 * HOUR, &[5]));
        assert_eq!(node.chain.mark().unwrap().unwrap().since, START + 4 * HOUR);
        assert!(node.has(5).is_err());
        // A day later nothing of before can come again.
        node.apply(node.block(node.head(), 6, START + 28 * HOUR, &[6]));
        assert_eq!((node.has(5), node.has(7)), (Ok(true), Ok(false)));
    }

    #[test]
    fn a_rewind_moves_the_mark_or_drops_it() {
        let node = Node::new();
        node.grow(&[0, 1, 2, 3]);
        let index = BlockIndexStore::new(node.index.clone());
        let to = index.get(2).unwrap();
        node.chain.rewind_to(&to).unwrap();
        assert_eq!(node.chain.mark().unwrap(), Some(Mark { since: i64::MIN, last: to }));
        node.chain.rewind_to(&index.get(3).unwrap()).unwrap();
        assert_eq!(node.chain.mark().unwrap().unwrap().last, to, "never forward");
        let elsewhere = node.block(BlockId::from_raw([0; 32]), 1, START + 1, &[90]);
        node.chain.rewind_to(&elsewhere).unwrap();
        assert_eq!(node.chain.mark(), Ok(None));
    }

    /// A power loss took the last block, but not what was entered of it. The start puts the state
    /// back and may enter or take back blocks below before it completes the rows: that does not
    /// fail, and proves nothing either. A store that cannot be asked is an error all the same.
    #[test]
    fn a_block_entered_and_lost_is_in_nobodys_way() {
        for rewind in [false, true] {
            let node = Node::new();
            node.grow(&[0, 1, 2, 3]);
            let index = BlockIndexStore::new(node.index.clone());
            let (to, lost) = (index.get(3).unwrap(), index.get(4).unwrap());
            node.stand_on(to);
            BlockStore::new(node.blocks.clone()).delete(&lost).unwrap();
            index.delete(4).unwrap();
            if rewind {
                node.chain.rewind_to(&to).unwrap();
                assert_eq!(node.chain.mark(), Ok(None));
            } else {
                node.chain.record(&to, &index.get(2).unwrap(), START + 2 * HOUR, &[id_of(3)]).unwrap();
                assert_eq!(node.chain.mark().unwrap(), Some(Mark { since: START + 2 * HOUR, last: to }));
            }
            assert!(node.has(1).is_err(), "nothing is known until the start has completed them");
            node.chain.complete(&node.state).unwrap();
            assert_eq!((node.has(1), node.has(9)), (Ok(true), Ok(false)));
        }
    }

    /// The rows of a block and the mark are one batch.
    #[test]
    fn a_failed_write_leaves_neither_rows_nor_a_mark() {
        let node = Node::new();
        node.grow(&[0]);
        let before = node.trans.inner.scan_all().unwrap();
        let next = node.block(node.head(), 2, START + HOUR, &[2, 3]);
        node.trans.writes_left.store(0, Ordering::SeqCst);
        assert!(node.chain.record(&next, &node.head(), START + HOUR, &[id_of(2), id_of(3)]).is_err());
        assert_eq!(node.trans.inner.scan_all().unwrap(), before);
    }
}
