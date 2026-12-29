//! One store as it was before the latest blocks: today's values, and over them
//! those the blocks' undo records say were there before.

use std::sync::Arc;

use tron_chainbase::{BlockBefore, KvBackend, KvError, UndoStoreId, WriteOp};

use crate::archive::{merge_over_live, AtHeight};

/// A read-only `KvBackend` of `store` as it was before `blocks`, the latest
/// ones, lowest first. A key that several of them changed had the value the
/// lowest of them found.
///
/// Keys are in byte order, as in every store a block can change. The one store
/// with an order of its own, the market's index of prices, is not among them.
pub struct FinalStateBackend {
    live: Arc<dyn KvBackend>,
    store: UndoStoreId,
    blocks: Arc<Vec<Arc<BlockBefore>>>,
}

impl FinalStateBackend {
    pub fn new(live: Arc<dyn KvBackend>, store: UndoStoreId, blocks: Arc<Vec<Arc<BlockBefore>>>) -> Self {
        Self { live, store, blocks }
    }

    fn merged_from(&self, from: &[u8], visit: impl FnMut(&[u8], Vec<u8>) -> bool) -> Result<(), KvError> {
        let mut changed: Vec<_> =
            self.blocks.iter().map(|block| block.rows_from(self.store, from).peekable()).collect();
        let older = || {
            let Some(key) = changed.iter_mut().filter_map(|rows| rows.peek().map(|(key, _)| *key)).min() else {
                return Ok(None);
            };
            let mut found = None;
            for rows in &mut changed {
                if let Some((_, before)) = rows.next_if(|(changed, _)| *changed == key) {
                    found.get_or_insert(before);
                }
            }
            let before = match found.flatten() {
                Some(value) => AtHeight::Value(value.to_vec()),
                None => AtHeight::Deleted,
            };
            Ok(Some((key.to_vec(), before)))
        };
        merge_over_live(&self.live, from, older, visit)
    }

    fn read_only<T>(&self) -> Result<T, KvError> {
        Err(KvError::Backend("the final state is read-only".into()))
    }
}

impl KvBackend for FinalStateBackend {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        match self.blocks.iter().find_map(|block| block.before(self.store, key)) {
            Some(before) => Ok(before.map(<[u8]>::to_vec)),
            None => self.live.get(key),
        }
    }

    fn put(&self, _key: &[u8], _value: &[u8]) -> Result<(), KvError> {
        self.read_only()
    }

    fn delete(&self, _key: &[u8]) -> Result<(), KvError> {
        self.read_only()
    }

    fn write_batch(&self, _ops: &[WriteOp]) -> Result<(), KvError> {
        self.read_only()
    }

    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.scan_prefix(&[])
    }

    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        let mut out = Vec::new();
        if limit > 0 {
            self.merged_from(start, |key, value| {
                out.push((key.to_vec(), value));
                out.len() < limit
            })?;
        }
        Ok(out)
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        let mut out = Vec::new();
        self.merged_from(prefix, |key, value| {
            let inside = key.starts_with(prefix);
            if inside {
                out.push((key.to_vec(), value));
            }
            inside
        })?;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tron_chainbase::{BlockUndoRecord, BlockUndoStore, MemBackend, UndoEntry};

    type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
    const STORES: [UndoStoreId; 2] = [UndoStoreId::Accounts, UndoStoreId::StorageRow];

    /// The same numbers in every run.
    struct Random(u64);
    impl Random {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
        /// Few and short keys, so that blocks meet on them and prefixes hold some.
        fn key(&mut self) -> Vec<u8> {
            (0..=self.below(3)).map(|_| self.below(4) as u8).collect()
        }
    }

    /// Two stores, their undo records and, beside them, a plain copy of the
    /// state after every block.
    struct Chain {
        live: [Arc<dyn KvBackend>; 2],
        undo: BlockUndoStore,
        after: Vec<[Rows; 2]>,
    }

    impl Chain {
        fn new(random: &mut Random) -> Self {
            let mut rows = [Rows::new(), Rows::new()];
            for rows in &mut rows {
                for _ in 0..random.below(30) {
                    rows.insert(random.key(), vec![0]);
                }
            }
            let live = [0, 1].map(|store| {
                let backend: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
                rows[store].iter().for_each(|(key, value): (&Vec<u8>, &Vec<u8>)| backend.put(key, value).unwrap());
                backend
            });
            Self { live, undo: BlockUndoStore::new(Arc::new(MemBackend::new())), after: vec![rows] }
        }

        fn head(&self) -> i64 {
            self.after.len() as i64 - 1
        }

        fn apply(&mut self, random: &mut Random) {
            let old = self.after.last().unwrap().clone();
            let mut new = old.clone();
            for rows in &mut new {
                for _ in 0..random.below(8) {
                    let key = random.key();
                    if random.below(3) == 0 {
                        rows.remove(&key);
                    } else {
                        rows.insert(key, vec![random.below(256) as u8; random.below(3) as usize]);
                    }
                }
            }
            let mut record = BlockUndoRecord::new();
            for store in 0..2 {
                let keys: std::collections::BTreeSet<_> = old[store].keys().chain(new[store].keys()).collect();
                for key in keys {
                    if old[store].get(key) != new[store].get(key) {
                        let before = old[store].get(key).cloned();
                        record.push(UndoEntry { store: STORES[store], key: key.clone(), before });
                        match new[store].get(key) {
                            Some(value) => self.live[store].put(key, value).unwrap(),
                            None => self.live[store].delete(key).unwrap(),
                        }
                    }
                }
            }
            // A record says nothing about its order.
            record.entries.reverse();
            self.after.push(new);
            self.undo.put(self.head(), &record).unwrap();
        }

        fn take_back(&mut self) {
            let number = self.head();
            for entry in self.undo.get(number).unwrap().unwrap().entries {
                let store = STORES.iter().position(|store| *store == entry.store).unwrap();
                match entry.before {
                    Some(value) => self.live[store].put(&entry.key, &value).unwrap(),
                    None => self.live[store].delete(&entry.key).unwrap(),
                }
            }
            self.undo.delete(number).unwrap();
            self.after.pop();
        }

        /// Every kind of read of the state after `number` is what the copy says.
        fn check(&self, number: i64, random: &mut Random) {
            let count = self.undo.at_rest().unwrap();
            let blocks = self.undo.before_blocks(number + 1..=self.head(), count, 1 << 20).unwrap();
            let blocks = Arc::new(blocks);
            let pairs = |rows: &mut dyn Iterator<Item = (&Vec<u8>, &Vec<u8>)>| {
                rows.map(|(key, value)| (key.clone(), value.clone())).collect::<Vec<_>>()
            };
            for store in 0..2 {
                let model = &self.after[number as usize][store];
                let view = FinalStateBackend::new(self.live[store].clone(), STORES[store], blocks.clone());
                assert_eq!(view.scan_all().unwrap(), pairs(&mut model.iter()));
                for _ in 0..20 {
                    let (key, limit) = (random.key(), random.below(6) as usize);
                    assert_eq!(view.get(&key).unwrap(), model.get(&key).cloned());
                    assert_eq!(view.contains(&key).unwrap(), model.contains_key(&key));
                    assert_eq!(view.multi_get(&[&key, &[9]]).unwrap(), [model.get(&key).cloned(), None]);
                    assert_eq!(view.scan_from(&key, limit).unwrap(), pairs(&mut model.range(key.clone()..).take(limit)));
                    let mut inside = model.iter().filter(|(k, _)| k.starts_with(&key));
                    assert_eq!(view.scan_prefix(&key).unwrap(), pairs(&mut inside));
                    let mut below: Vec<_> = pairs(&mut model.range(..key.clone()));
                    below.reverse();
                    below.truncate(limit);
                    assert_eq!(view.scan_back_from(&key, limit).unwrap(), below);
                }
            }
        }
    }

    #[test]
    fn every_read_is_that_of_the_state_the_blocks_were_applied_to() {
        for seed in 0..200 {
            let mut random = Random(seed);
            let mut chain = Chain::new(&mut random);
            let mut last_final = 0;
            for _ in 0..30 {
                chain.apply(&mut random);
                // Another branch above the final block, at the same numbers.
                if random.below(4) == 0 {
                    let taken = random.below((chain.head() - last_final) as u64 + 1);
                    (0..taken).for_each(|_| chain.take_back());
                    (0..taken).for_each(|_| chain.apply(&mut random));
                }
                last_final += random.below((chain.head() - last_final) as u64 + 1) as i64 / 2;
                chain.check(last_final, &mut random);
            }
        }
    }

    /// More of the live store than one chunk of the scan is deleted since.
    #[test]
    fn a_scan_goes_on_behind_many_changed_keys() {
        let live: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let mut record = BlockUndoRecord::new();
        for n in 0..2_000u16 {
            live.put(&n.to_be_bytes(), b"new").unwrap();
            if n != 1_500 {
                record.push(UndoEntry { store: STORES[0], key: n.to_be_bytes().to_vec(), before: None });
            }
        }
        let blocks = Arc::new(vec![Arc::new(BlockBefore::decode(record.encode()).unwrap())]);
        let view = FinalStateBackend::new(live, STORES[0], blocks);
        assert_eq!(view.scan_from(&[], 5).unwrap(), [(1_500u16.to_be_bytes().to_vec(), b"new".to_vec())]);
        assert!(view.put(b"a", b"b").is_err() && view.delete(b"a").is_err() && view.write_batch(&[]).is_err());
    }
}
