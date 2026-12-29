//! The last block readers may see.
//!
//! What a block's transactions did is stored before the state is committed, and the
//! index names the block before that: until the commit has succeeded nobody knows whether
//! the block will be the last one. A commit that fails leaves these rows where they are,
//! for the next start may need them. So whoever applies blocks says how far the chain may
//! be seen ([`crate::FilterRegistry::show`]), and every store that is read for clients is
//! read through [`Seen`], which has nothing above that block, whatever is written there.
//!
//! The number of the last block in the state is no such boundary: a commit writes one
//! store after the other.

use std::sync::Arc;

use tron_chainbase::{dynamic_properties_keys as keys, DynamicPropertiesStore, KvBackend, KvError, StoreError, WriteOp};
use tron_types::BlockId;

use crate::FilterRegistry;

/// The last block of the chain as it is told to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LastBlock {
    pub id: BlockId,
    /// Its time in milliseconds.
    pub time: i64,
}

impl LastBlock {
    /// The last block of a state that no block is being written to. `None` of a chain
    /// without any.
    pub fn of_state(props: &DynamicPropertiesStore) -> Result<Option<Self>, StoreError> {
        let Some(id) = props.latest_block_header_hash()? else { return Ok(None) };
        let time = props.try_get_long(keys::LATEST_BLOCK_HEADER_TIMESTAMP)?.unwrap_or(0);
        Ok(Some(Self { id: BlockId::from_raw(id), time }))
    }

    pub fn num(&self) -> i64 {
        self.id.num() as i64
    }
}

/// What the rows of a store say of blocks.
#[derive(Debug, Clone, Copy)]
pub enum Rows {
    /// The key begins with the height: blocks by their id, the index of blocks, results.
    ByHeight,
    /// A transaction and the height of its block.
    Heights,
    /// The properties of the chain, the last block among them.
    Properties,
}

type Row = (Vec<u8>, Vec<u8>);

/// A store as clients may read it. Before the first block is shown it is as it is, and
/// what is written through it is written.
pub(crate) struct Seen {
    rows: Arc<dyn KvBackend>,
    what: Rows,
    filters: Arc<FilterRegistry>,
}

impl Seen {
    pub fn new(rows: Arc<dyn KvBackend>, what: Rows, filters: Arc<FilterRegistry>) -> Self {
        Self { rows, what, filters }
    }

    /// The row as it may be seen. The boundary is asked for after the row is read: it goes
    /// down before anything of another branch is written.
    fn row(&self, key: &[u8], value: Option<Vec<u8>>) -> Option<Vec<u8>> {
        let Some(last) = self.filters.last_shown() else { return value };
        let above = |height: Option<&[u8]>| {
            height.and_then(|bytes| bytes.try_into().ok()).is_some_and(|bytes| i64::from_be_bytes(bytes) > last.num())
        };
        match self.what {
            Rows::ByHeight => value.filter(|_| !above(key.get(..8))),
            Rows::Heights => value.filter(|value| !above(Some(value))),
            Rows::Properties if key == keys::LATEST_BLOCK_HEADER_NUMBER => Some(last.num().to_be_bytes().to_vec()),
            Rows::Properties if key == keys::LATEST_BLOCK_HEADER_HASH => Some(last.id.as_bytes().to_vec()),
            Rows::Properties if key == keys::LATEST_BLOCK_HEADER_TIMESTAMP => Some(last.time.to_be_bytes().to_vec()),
            Rows::Properties if key == keys::LATEST_SOLIDIFIED_BLOCK_NUM && above(value.as_deref()) => {
                Some(last.num().to_be_bytes().to_vec())
            }
            Rows::Properties => value,
        }
    }

    fn seen(&self, rows: Vec<Row>) -> Vec<Row> {
        rows.into_iter().filter_map(|(key, value)| Some((key.clone(), self.row(&key, Some(value))?))).collect()
    }
}

impl KvBackend for Seen {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        Ok(self.row(key, self.rows.get(key)?))
    }

    fn multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, KvError> {
        let values = self.rows.multi_get(keys)?;
        Ok(keys.iter().zip(values).map(|(key, value)| self.row(key, value)).collect())
    }

    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.rows.put(key, value)
    }

    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.rows.delete(key)
    }

    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.rows.write_batch(ops)
    }

    fn write_batch_sync(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.rows.write_batch_sync(ops)
    }

    fn sync_wal(&self) -> Result<(), KvError> {
        self.rows.sync_wal()
    }

    fn checkpoint(&self) -> Result<(), KvError> {
        self.rows.checkpoint()
    }

    fn scan_all(&self) -> Result<Vec<Row>, KvError> {
        Ok(self.seen(self.rows.scan_all()?))
    }

    /// What is hidden is behind all the rest where the keys are heights, so that fewer
    /// rows than asked for mean the end here too.
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<Row>, KvError> {
        Ok(self.seen(self.rows.scan_from(start, limit)?))
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Row>, KvError> {
        Ok(self.seen(self.rows.scan_prefix(prefix)?))
    }

    fn scan_back_from(&self, before: &[u8], limit: usize) -> Result<Vec<Row>, KvError> {
        let end = match (self.what, self.filters.last_shown()) {
            (Rows::ByHeight, Some(last)) => (last.num() + 1).to_be_bytes().to_vec(),
            _ => return Ok(self.seen(self.rows.scan_back_from(before, limit)?)),
        };
        Ok(self.seen(self.rows.scan_back_from(before.min(&end[..]), limit)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tron_chainbase::MemBackend;

    fn last(num: u8) -> LastBlock {
        let mut id = [num; 32];
        id[..8].copy_from_slice(&u64::from(num).to_be_bytes());
        LastBlock { id: BlockId::from_raw(id), time: i64::from(num) * 3000 }
    }

    #[test]
    fn nothing_above_the_last_block_is_seen_in_any_way() {
        let filters = FilterRegistry::new();
        let rows: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let seen = filters.seen(rows.clone(), Rows::ByHeight);
        let key = |num: i64| num.to_be_bytes();
        for num in 1..=4 {
            rows.put(&key(num), b"row").unwrap();
            // A block's id is longer than its height.
            rows.put(&[&key(num)[..], b"id"].concat(), b"row").unwrap();
        }
        assert_eq!(seen.scan_all().unwrap().len(), 8, "nothing is hidden before the start");
        filters.show(last(2));

        let heights = |found: Result<Vec<Row>, KvError>| -> Vec<u8> { found.unwrap().iter().map(|(k, _)| k[7]).collect() };
        assert_eq!(heights(seen.scan_all()), [1, 1, 2, 2]);
        assert_eq!(heights(seen.scan_from(&key(2), 10)), [2, 2]);
        assert!(seen.scan_prefix(&key(3)).unwrap().is_empty());
        assert_eq!(heights(seen.scan_back_from(&key(9), 1)), [2]);
        assert_eq!(heights(seen.scan_back_from(&key(2), 1)), [1]);
        assert!(seen.get(&key(2)).unwrap().is_some() && seen.get(&key(3)).unwrap().is_none());
        assert!(!seen.contains(&key(3)).unwrap());
        assert_eq!(seen.multi_get(&[&key(4), &key(1)]).unwrap(), [None, Some(b"row".to_vec())]);
        assert!(rows.get(&key(3)).unwrap().is_some(), "it is still there");
    }

    #[test]
    fn the_last_block_is_the_one_shown_whatever_is_being_written() {
        let filters = FilterRegistry::new();
        let rows: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let raw = DynamicPropertiesStore::new(rows.clone());
        let props = DynamicPropertiesStore::new(filters.seen(rows, Rows::Properties));
        assert_eq!(LastBlock::of_state(&props).unwrap(), None);
        for of in [last(2), last(3)] {
            raw.save_latest_block_header_number(of.num());
            raw.save_latest_block_header_hash(of.id.as_bytes());
            raw.save_latest_block_header_timestamp(of.time);
            raw.save_latest_solidified_block_num(of.num());
            if of == last(2) {
                filters.show(of);
            }
        }
        assert_eq!(LastBlock::of_state(&props).unwrap(), Some(last(2)));
        assert_eq!((props.latest_block_header_number(), props.latest_solidified_block_num()), (Some(2), Some(2)));
        filters.show(last(3));
        assert_eq!(LastBlock::of_state(&props).unwrap(), Some(last(3)));
        assert_eq!(props.latest_solidified_block_num(), Some(3));

        let places: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let seen = filters.seen(places.clone(), Rows::Heights);
        places.put(b"a", &3i64.to_be_bytes()).unwrap();
        places.put(b"b", &4i64.to_be_bytes()).unwrap();
        // An old database has the whole transaction there.
        places.put(b"c", b"a whole transaction").unwrap();
        let known = |key: &[u8]| seen.get(key).unwrap().is_some();
        assert_eq!((known(b"a"), known(b"b"), known(b"c")), (true, false, true));
    }

    /// Whoever reads two stores one after the other asks whether a height has changed its
    /// block meanwhile.
    #[test]
    fn going_back_or_to_another_block_is_a_change_of_branch() {
        let filters = FilterRegistry::new();
        filters.show(last(2));
        filters.show(last(3));
        filters.show(last(3));
        assert_eq!(filters.branch(), 0);
        filters.show(last(2));
        assert_eq!(filters.branch(), 1);
    }
}
