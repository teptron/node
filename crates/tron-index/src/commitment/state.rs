//! The state as it was after one of the last blocks.
//!
//! The stores hold the state of the head, and beside them lies for every block
//! what it wrote over ([`BlockUndoRecord`]). So the value a row had after block `b`
//! is what the first block above `b` that changed it wrote over; if none did, the
//! one it has now.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use tron_chainbase::dynamic_properties_keys as keys;
use tron_chainbase::{
    is_state, BlockIndexStore, BlockUndoRecord, Frozen, KvBackend, KvError, StateRows, StoredRows, UndoStoreId,
};

use crate::commitment::tree::CommitmentError;

/// The node's stores, as the hash of the state reads them.
pub struct StateSource {
    /// The stores the executor writes to, the index of blocks among them.
    pub stores: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
    /// What each block wrote over, by its height.
    pub undo: Arc<dyn KvBackend>,
    /// Runs what it is given while no block is being applied or taken back. If one was
    /// left half way, since the stores failed, it does not run it.
    pub between_blocks: Box<dyn Fn(&mut dyn FnMut()) + Send + Sync>,
}
impl StateSource {
    /// Everything as it is between two blocks. The blocks after that go on.
    pub(super) fn now(&self) -> Result<Now<'_>, CommitmentError> {
        let mut now = None;
        (self.between_blocks)(&mut || {
            let stores = self.stores.iter().map(|(id, store)| Ok((*id as u8, store.frozen()?)));
            now = Some(stores.collect::<Result<_, KvError>>().and_then(|stores| Ok((stores, self.undo.frozen()?))));
        });
        let now = now.ok_or_else(|| damaged("the last block is there in part, until the next start".into()))?;
        let (stores, undo) = now?;
        Ok(Now { stores, undo })
    }
}

type Row = (UndoStoreId, Vec<u8>);

/// The stores as they were at one moment between two blocks.
pub(super) struct Now<'a> {
    stores: HashMap<u8, Box<dyn Frozen + 'a>>,
    undo: Box<dyn Frozen + 'a>,
}
impl<'a> Now<'a> {
    fn store(&self, store: UndoStoreId) -> Option<&(dyn Frozen + 'a)> {
        self.stores.get(&(store as u8)).map(|store| &**store)
    }
    /// A store that the hash cannot do without.
    fn needed(&self, store: UndoStoreId) -> Result<&(dyn Frozen + 'a), CommitmentError> {
        self.store(store).ok_or_else(|| damaged(format!("no store {}", store.db_name())))
    }
    /// A height among the settings, `None` if there is no such row.
    fn height(&self, key: &[u8]) -> Result<Option<i64>, CommitmentError> {
        let Some(value) = self.needed(UndoStoreId::DynProps)?.get(key)? else { return Ok(None) };
        let height = <[u8; 8]>::try_from(&value[..]).ok().map(i64::from_be_bytes);
        match height.filter(|height| *height >= 0) {
            Some(height) => Ok(Some(height)),
            None => Err(damaged(format!("{} is no height: {value:?}", String::from_utf8_lossy(key)))),
        }
    }
    /// The head and the last final block. Everything is said of the state by them, so
    /// a row that is missing or cannot be right is an error and not another number.
    pub fn heights(&self) -> Result<(i64, i64), CommitmentError> {
        let head = self.height(keys::LATEST_BLOCK_HEADER_NUMBER)?;
        let last_final = self.height(keys::LATEST_SOLIDIFIED_BLOCK_NUM)?;
        let index = self.needed(UndoStoreId::BlockIndex)?;
        match (head, last_final) {
            // A chain that has its genesis block alone: a row can be missing still, and
            // there is no block after it, be it the first or a later one.
            (None | Some(0), None | Some(0)) if index.scan_from(&BlockIndexStore::key_for(1), 1)?.is_empty() => Ok((0, 0)),
            (Some(head @ 1..), Some(last_final)) if last_final <= head => Ok((head, last_final)),
            _ => Err(damaged(format!("the head is {head:?} and the last final block {last_final:?}"))),
        }
    }
    /// The id of the block at this height, if the node still has it.
    pub fn block(&self, height: i64) -> Result<Option<[u8; 32]>, CommitmentError> {
        let Some(id) = self.needed(UndoStoreId::BlockIndex)?.get(&BlockIndexStore::key_for(height))? else {
            return Ok(None);
        };
        // An id begins with the height.
        let id = <[u8; 32]>::try_from(id).ok().filter(|id| id[..8] == height.to_be_bytes());
        id.map(Some).ok_or_else(|| damaged(format!("the id of block {height} is not one of that height")))
    }
    /// What the block at this height wrote over, if that is still known.
    fn record(&self, height: i64) -> Result<Option<BlockUndoRecord>, CommitmentError> {
        let Some(bytes) = self.undo.get(&height.to_be_bytes())? else { return Ok(None) };
        BlockUndoRecord::decode(&bytes).map(Some).map_err(|e| CommitmentError::Backend(format!("block {height}: {e}")))
    }

    /// The state after `block`, or the block above it of which it is not known what
    /// it wrote over.
    pub fn after(&self, block: i64) -> Result<Result<After<'_, 'a>, i64>, CommitmentError> {
        let mut before: HashMap<u8, BTreeMap<Vec<u8>, Option<Vec<u8>>>> = HashMap::new();
        for height in block + 1..=self.heights()?.0 {
            let Some(record) = self.record(height)? else { return Ok(Err(height)) };
            for entry in record.entries {
                before.entry(entry.store as u8).or_default().entry(entry.key).or_insert(entry.before);
            }
        }
        Ok(Ok(After { now: self, before }))
    }

    /// Whether it is known of every block after `from` up to `to` what it wrote over.
    pub fn is_known(&self, from: i64, to: i64) -> Result<bool, CommitmentError> {
        for height in from + 1..=to {
            if self.record(height)?.is_none() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// The rows that the blocks after `from` wrote, each with the value it had after
    /// `from`: block by block up to `to` or until they take `enough` bytes. With them
    /// the last block they are of. Or the first of the blocks of which it is not known.
    pub fn written(&self, from: i64, to: i64, enough: usize) -> Result<Result<(Written, i64), i64>, CommitmentError> {
        let (mut rows, mut bytes, mut last) = (BTreeMap::new(), 0, from);
        while last < to && bytes < enough {
            let Some(record) = self.record(last + 1)? else { return Ok(Err(last + 1)) };
            for entry in record.entries.into_iter().filter(|entry| is_state(entry.store)) {
                let size = entry.key.len() + entry.before.as_ref().map_or(0, Vec::len);
                rows.entry((entry.store as u8, entry.key)).or_insert_with(|| {
                    bytes += size;
                    entry.before
                });
            }
            last += 1;
        }
        let store = |id| UndoStoreId::from_u8(id).expect("a store's number");
        Ok(Ok((rows.into_iter().map(|((id, key), before)| ((store(id), key), before)).collect(), last)))
    }
}
fn damaged(what: String) -> CommitmentError {
    CommitmentError::Backend(format!("the node's database: {what}"))
}
/// Rows that were written, and what was there before.
pub(super) type Written = Vec<(Row, Option<Vec<u8>>)>;

/// The state after a block.
pub(super) struct After<'n, 'a> {
    now: &'n Now<'a>,
    /// What rows changed since had then, by store and key.
    before: HashMap<u8, BTreeMap<Vec<u8>, Option<Vec<u8>>>>,
}
impl StateRows for After<'_, '_> {
    fn get(&self, store: UndoStoreId, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        match self.before.get(&(store as u8)).and_then(|rows| rows.get(key)) {
            Some(before) => Ok(before.clone()),
            None => self.now.store(store).map_or(Ok(None), |rows| rows.get(key)),
        }
    }
    fn for_each(
        &self,
        store: UndoStoreId,
        row: &mut dyn FnMut(&[u8], &[u8]) -> Result<(), KvError>,
    ) -> Result<(), KvError> {
        let none = BTreeMap::new();
        let before = self.before.get(&(store as u8)).unwrap_or(&none);
        let mut changed = before.iter().filter_map(|(key, value)| Some((key, value.as_ref()?))).peekable();
        if let Some(rows) = self.now.store(store) {
            rows.for_each(&mut |key, value| {
                while let Some((key, value)) = changed.next_if(|(changed, _)| changed[..] < *key) {
                    row(key, value)?;
                }
                if before.contains_key(key) { Ok(()) } else { row(key, value) }
            })?;
        }
        changed.try_for_each(|(key, value)| row(key, value))
    }
    fn rows_from<'s>(&'s self, store: UndoStoreId, start: &[u8]) -> StoredRows<'s> {
        let before = self.before.get(&(store as u8)).map(|rows| rows.range(start.to_vec()..));
        let stored = self.now.store(store).map(|rows| in_portions(rows, start.to_vec()));
        let (mut changed, mut stored) = (before.into_iter().flatten().peekable(), stored.into_iter().flatten().peekable());
        Box::new(std::iter::from_fn(move || loop {
            let is_changed = match (stored.peek(), changed.peek()) {
                (Some(Ok((stored, _))), Some((changed, _))) => *changed <= stored,
                (stored, changed) => stored.is_none() && changed.is_some(),
            };
            if !is_changed {
                return stored.next();
            }
            let (key, value) = changed.next()?;
            // As it is now it does not count.
            stored.next_if(|row| row.as_ref().is_ok_and(|(stored, _)| stored == key));
            if let Some(value) = value {
                return Some(Ok((key.clone(), value.clone())));
            }
        }))
    }
}

/// The rows of a store from `next` on. They are read a few at first, for mostly the
/// rows of one account are wanted, and then more at once.
fn in_portions<'s>(rows: &'s dyn Frozen, mut next: Vec<u8>) -> impl Iterator<Item = <StoredRows<'s> as Iterator>::Item> + 's {
    let (mut portion, mut limit) = (Vec::new().into_iter(), 16);
    let mut more = true;
    std::iter::from_fn(move || {
        if portion.as_slice().is_empty() && more {
            let read = match rows.scan_from(&next, limit) {
                Ok(read) => read,
                Err(e) => {
                    more = false;
                    return Some(Err(e));
                }
            };
            more = read.len() == limit;
            if let Some((last, _)) = read.last() {
                next = [&last[..], &[0]].concat();
            }
            limit = (limit * 4).min(4096);
            portion = read.into_iter();
        }
        portion.next().map(Ok)
    })
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::Mutex;
    use tron_chainbase::{BlockUndoStore, MemBackend, UndoEntry};

    pub(in crate::commitment) type State = BTreeMap<(u8, Vec<u8>), Vec<u8>>;

    /// A node's stores and the blocks applied to them.
    #[derive(Default)]
    pub(in crate::commitment) struct Node {
        stores: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
        undo: Arc<MemBackend>,
        applying: Arc<Mutex<()>>,
        /// The state after each block, and the block's id.
        pub states: Vec<(State, [u8; 32])>,
    }
    impl Node {
        /// At block 0, with nothing in its state but the two heights.
        pub fn new() -> Self {
            let stores = (0..=u8::MAX).map_while(UndoStoreId::from_u8);
            let mut node = Self { stores: stores.map(|id| (id, Arc::new(MemBackend::new()) as _)).collect(), ..Self::default() };
            node.set_final(0);
            node.block(&[]);
            node
        }
        pub fn source(&self) -> StateSource {
            let applying = self.applying.clone();
            StateSource {
                stores: self.stores.clone(),
                undo: self.undo.clone(),
                between_blocks: Box::new(move |run| {
                    let _quiet = applying.lock().unwrap();
                    run()
                }),
            }
        }
        pub fn head(&self) -> i64 {
            self.states.len() as i64 - 1
        }
        fn write(&self, store: UndoStoreId, key: &[u8], value: Option<&[u8]>) -> Option<Vec<u8>> {
            let store = &self.stores[store as usize].1;
            let before = store.get(key).unwrap();
            match value {
                Some(value) => store.put(key, value).unwrap(),
                None => store.delete(key).unwrap(),
            }
            before
        }
        /// The next block, with what it writes.
        pub fn block(&mut self, rows: &[(UndoStoreId, &[u8], Option<&[u8]>)]) {
            self.block_of(0, rows)
        }
        /// The same on a branch of its own.
        pub fn block_of(&mut self, branch: u8, rows: &[(UndoStoreId, &[u8], Option<&[u8]>)]) {
            let applying = self.applying.clone();
            let _applying = applying.lock().unwrap();
            let height = self.states.len() as i64;
            let mut id = [branch; 32];
            id[..8].copy_from_slice(&height.to_be_bytes());
            let heights = [
                (UndoStoreId::BlockIndex, &height.to_be_bytes()[..], Some(&id[..])),
                (UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_NUMBER, Some(&height.to_be_bytes()[..])),
            ];
            let entries = rows.iter().chain(&heights).map(|(store, key, value)| UndoEntry {
                store: *store,
                key: key.to_vec(),
                before: self.write(*store, key, *value),
            });
            let record = BlockUndoRecord { entries: entries.collect() };
            assert_eq!(record.entries.iter().map(|e| (e.store as u8, &e.key)).collect::<BTreeSet<_>>().len(), record.entries.len());
            BlockUndoStore::new(self.undo.clone()).put(height, &record).unwrap();
            let state = self.stores.iter().flat_map(|(id, store)| {
                store.scan_all().unwrap().into_iter().map(|(key, value)| ((*id as u8, key), value))
            });
            self.states.push((state.collect(), id));
        }
        /// The last block taken back, as a change of branch does it.
        pub fn unwind(&mut self) {
            let applying = self.applying.clone();
            let _applying = applying.lock().unwrap();
            let undo = BlockUndoStore::new(self.undo.clone());
            for entry in undo.get(self.head()).unwrap().unwrap().entries {
                self.write(entry.store, &entry.key, entry.before.as_deref());
            }
            undo.delete(self.head()).unwrap();
            self.states.pop();
        }
        /// The final block is written beside the blocks, not by one.
        pub fn set_final(&self, height: i64) {
            self.write(UndoStoreId::DynProps, keys::LATEST_SOLIDIFIED_BLOCK_NUM, Some(&height.to_be_bytes()));
        }
        /// A setting the node writes at its start, beside the blocks as well.
        pub fn set(&self, setting: &[u8], value: &[u8]) {
            self.write(UndoStoreId::DynProps, setting, Some(value));
        }
        /// A row is another one, or gone, without a block that did it.
        pub fn damage(&self, store: UndoStoreId, key: &[u8], value: Option<&[u8]>) {
            self.write(store, key, value);
        }
        pub fn forget_record(&self, height: i64) -> BlockUndoRecord {
            let undo = BlockUndoStore::new(self.undo.clone());
            let record = undo.get(height).unwrap().unwrap();
            undo.delete(height).unwrap();
            record
        }
        pub fn recall_record(&self, height: i64, record: &BlockUndoRecord) {
            BlockUndoStore::new(self.undo.clone()).put(height, record).unwrap();
        }
    }

    /// The whole state through [`StateRows`], read in every way.
    fn whole(state: &After<'_, '_>) -> State {
        let mut rows = State::new();
        for store in (0..=u8::MAX).map_while(UndoStoreId::from_u8) {
            state
                .for_each(store, &mut |key, value| {
                    assert_eq!(state.get(store, key), Ok(Some(value.to_vec())));
                    assert_eq!(rows.insert((store as u8, key.to_vec()), value.to_vec()), None, "each once");
                    Ok(())
                })
                .unwrap();
            // The same in the order of the keys, from any of them on.
            let of_it: Vec<_> = rows.range((store as u8, vec![])..).map(|((_, key), value)| (key.clone(), value.clone())).collect();
            let mut in_order = Vec::new();
            state.for_each(store, &mut |key, value| Ok(in_order.push((key.to_vec(), value.to_vec())))).unwrap();
            assert_eq!(in_order, of_it);
            for start in [&b""[..], b"a", b"a\0", b"b", b"c"] {
                let from: Vec<_> = state.rows_from(store, start).map(Result::unwrap).collect();
                assert_eq!(from, of_it.iter().filter(|(key, _)| key[..] >= *start).cloned().collect::<Vec<_>>());
            }
        }
        rows
    }

    const ACCOUNTS: UndoStoreId = UndoStoreId::Accounts;
    const CODE: UndoStoreId = UndoStoreId::Code;

    #[test]
    fn the_state_after_an_earlier_block_is_the_one_it_was() {
        let mut node = Node::new();
        node.block(&[(ACCOUNTS, b"a", Some(b"1")), (ACCOUNTS, b"b", Some(b"1")), (CODE, b"a", Some(b"x"))]);
        node.block(&[(ACCOUNTS, b"a", Some(b"2")), (CODE, b"a", None)]);
        node.block(&[(ACCOUNTS, b"a", None), (CODE, b"b", Some(b"y"))]);
        node.block(&[]);
        node.block(&[(ACCOUNTS, b"a", Some(b"5")), (CODE, b"a", Some(b"x")), (CODE, b"b", None)]);
        let source = node.source();
        let now = source.now().unwrap();
        // What comes later, on this branch or on another, changes nothing in it.
        let states = node.states.clone();
        node.unwind();
        node.unwind();
        node.block_of(1, &[(ACCOUNTS, b"b", None)]);
        node.set_final(4);
        assert_eq!(now.heights(), Ok((5, 0)));
        for (height, (state, id)) in states.iter().enumerate() {
            let after = now.after(height as i64).unwrap().ok().expect("every record is there");
            assert!(whole(&after) == *state, "after block {height}");
            assert_eq!(after.get(ACCOUNTS, b"none"), Ok(None));
            assert_eq!(now.block(height as i64), Ok(Some(*id)));
        }
        assert_eq!(now.block(6), Ok(None));
        let now = source.now().unwrap();
        assert_eq!((now.heights(), now.block(4)), (Ok((4, 4)), Ok(Some(node.states[4].1))));

        // Without the record of block 3 the states before it are not known.
        node.forget_record(3);
        let now = source.now().unwrap();
        let known = |height| now.after(height).unwrap().err();
        assert_eq!([0, 2, 3, 4].map(known), [Some(3), Some(3), None, None]);
    }

    /// More rows than are read at once, some of them changed since or gone.
    #[test]
    fn rows_are_read_in_order_however_many_there_are() {
        let keys: Vec<[u8; 2]> = (0..300u16).map(|n| (n * 2).to_be_bytes()).collect();
        let mut node = Node::new();
        node.block(&keys.iter().map(|key| (CODE, &key[..], Some(&b"1"[..]))).collect::<Vec<_>>());
        let new = 7u16.to_be_bytes();
        let mut later: Vec<_> = keys.iter().step_by(16).map(|key| (CODE, &key[..], None)).collect();
        later.extend(keys[1..].iter().step_by(16).map(|key| (CODE, &key[..], Some(&b"2"[..]))));
        later.push((CODE, &new, Some(b"3")));
        node.block(&later);
        let source = node.source();
        let now = source.now().unwrap();
        for height in [1, 2] {
            let state = now.after(height).unwrap().ok().unwrap();
            assert!(whole(&state) == node.states[height as usize].0, "after block {height}");
        }
    }

    #[test]
    fn what_blocks_wrote_comes_with_what_was_there_before_the_first() {
        let mut node = Node::new();
        node.block(&[(ACCOUNTS, b"a", Some(b"1"))]);
        node.block(&[(ACCOUNTS, b"a", Some(b"2")), (CODE, b"a", Some(b"x"))]);
        node.block(&[(ACCOUNTS, b"a", None), (ACCOUNTS, b"b", Some(b"3"))]);
        let source = node.source();
        let now = source.now().unwrap();
        let row = |store, key: &[u8], before: Option<&[u8]>| ((store, key.to_vec()), before.map(<[u8]>::to_vec));
        let head = |before: i64| row(UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_NUMBER, Some(&before.to_be_bytes()));
        let all = vec![row(ACCOUNTS, b"a", Some(b"1")), row(ACCOUNTS, b"b", None), head(1), row(CODE, b"a", None)];
        assert_eq!(now.written(1, 3, 1_000), Ok(Ok((all.clone(), 3))));
        assert_eq!(now.written(2, 2, 1_000), Ok(Ok((vec![], 2))));
        // Block 2 wrote over the number of the head, eight bytes, and two rows more.
        let of_block_2 = 2 + 1 + keys::LATEST_BLOCK_HEADER_NUMBER.len() + 8;
        assert_eq!(now.written(1, 3, of_block_2 + 1), Ok(Ok((all, 3))));
        let first = vec![row(ACCOUNTS, b"a", Some(b"1")), head(1), row(CODE, b"a", None)];
        assert_eq!(now.written(1, 3, of_block_2), Ok(Ok((first, 2))), "enough of them");
        assert_eq!(now.written(2, 3, 1).map(|written| written.unwrap().1), Ok(3), "one block at least");
        node.forget_record(2);
        assert_eq!(source.now().unwrap().written(0, 3, 1_000), Ok(Err(2)));
        assert_eq!(source.now().unwrap().written(2, 3, 1_000).map(|written| written.is_ok()), Ok(true));
    }
}
