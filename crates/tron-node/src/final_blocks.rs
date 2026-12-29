//! Blocks that were final and that the repair of a start has taken back. The final height stays
//! where it was, so up to it the chain has to get the very same blocks again: another one would be
//! final at a height where partners, consumers and neighbours were told a different one.
//!
//! Which they were is written down before anything is taken back, in a file of the node's own
//! beside the data. While it is there no other block is taken at these heights and none is made.
//! It goes when the chain has come to the last of them again and has the same ones, which is seen at
//! a start, or before the names of old blocks are given up: without them it could not be. A chain
//! that contradicts it is left as it is, and the record too.

use crate::assisted_sync::journal::{atomic_write, remove_durable};
use crate::storage::{final_height, last_block, OpenedStores, StorageError};
use crate::sync::SyncLeadership;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path, sync::Arc};
use tron_chainbase::{BlockIndexStore, DynamicPropertiesStore, KvBackend, StoreError};
use tron_executor::RollbackError;
use tron_types::BlockId;

pub(crate) const FILE: &str = "final-blocks.json";
const FORMAT: u32 = 1;

#[derive(Serialize, Deserialize)]
struct Record {
    format: u32,
    /// The ids in hex, by height.
    blocks: BTreeMap<i64, String>,
}

pub(crate) type FinalBlocks = BTreeMap<i64, BlockId>;

fn not_known(height: i64) -> String {
    format!("block {height} was final, and which one it was cannot be told; {GO_ON}")
}
pub(crate) const GO_ON: &str = "begin from a snapshot or from a copy of a node that is whole";

fn read(data_dir: &Path) -> Result<FinalBlocks, String> {
    let bytes = match std::fs::read(data_dir.join(FILE)) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(FinalBlocks::new()),
        Err(e) => return Err(format!("{FILE}: {e}")),
    };
    let record: Record = serde_json::from_slice(&bytes).map_err(|e| format!("{FILE}: {e}"))?;
    if record.format != FORMAT {
        return Err(format!("{FILE} is of format {}, this build reads {FORMAT}", record.format));
    }
    let blocks = record.blocks.into_iter().map(|(height, id)| {
        let raw = hex::decode(&id).ok().and_then(|raw| <[u8; 32]>::try_from(raw).ok());
        let block = raw.map(BlockId::from_raw).filter(|block| block.num() as i64 == height);
        block.map(|block| (height, block)).ok_or_else(|| format!("{FILE} has {id} at height {height}"))
    });
    blocks.collect()
}

/// Refuses if anything else that is still there names another block at a height of `up_to`, which are about to be written
/// down as final by the undo records. A wrong one would keep the right block out for good, and the repair deletes what
/// tells better. `known`: these ids, that of the block to go back to and that of the block above the last of them.
///
/// These are asked: the names in the index, the end of the branch in the note of a change that was cut, and the parent in
/// the header of each block, which its own id proves. What is not there says nothing: an earlier repair may have been
/// cut after it took it away. Nor does a block that is not whole.
///
/// For blocks above the final one nothing is written down and the network brings the right ones, so a wrong id is no
/// reason to refuse there. Up to it no loss of power leaves a contradiction: a block and its name are on the disk before
/// the commit of its state, in the place of those of a branch that was left ([`crate::block_commit`]), and the file of an
/// import, by which both are put back before the repair, goes after them.
fn refuse_what_is_contradicted(
    stores: &OpenedStores,
    up_to: std::ops::RangeInclusive<i64>,
    known: &FinalBlocks,
    left: Option<&crate::cut_change::Left>,
) -> Result<(), String> {
    let hold = |height: i64, other: Option<BlockId>, by: &str| match known.get(&height) {
        Some(id) if other != Some(*id) => {
            let other = other.map_or("none".into(), |other| hex::encode(other.as_bytes()));
            let id = hex::encode(id.as_bytes());
            Err(format!("which block {height} was cannot be told: {id} by the undo records or {FILE}, {other} by {by}; {GO_ON}"))
        }
        _ => Ok(()),
    };
    let index = BlockIndexStore::new(stores.block_index.clone());
    for height in up_to.clone() {
        match index.get(height) {
            Ok(named) => hold(height, Some(named), "the index")?,
            Err(StoreError::NotFound) => {}
            Err(e) => return Err(format!("the name of block {height}: {e}")),
        }
    }
    if let Some(to) = left.and_then(|left| left.to).filter(|to| up_to.contains(&(to.num() as i64))) {
        hold(to.num() as i64, Some(to), "the note of the change of branch that was cut")?;
    }
    for height in *up_to.start()..=*up_to.end() + 1 {
        let Some(id) = known.get(&height) else { continue };
        let raw = stores.blocks.get(id.as_bytes()).map_err(|e| format!("block {height}: {e}"))?;
        if let Some(block) = raw.and_then(|raw| tron_executor::stored_block(id, &raw).ok()) {
            hold(height - 1, crate::sync::parent_of(&block), &format!("the header of block {height}"))?;
        }
    }
    Ok(())
}

/// [`tron_executor::repair_head_ahead_of_blocks`], which takes no final block back before it is
/// written down. What an earlier repair has kept stays.
///
/// If a stop had cut a change of branch the start goes back to the branch it was leaving, after this. So
/// the blocks of that branch stay stored, though they lose their names. But if the repair goes below the
/// block the branches part at, neither of them is left, and the note of the change goes before anything is
/// taken back. That it does go below is proven by what the undo records name. Cut after that, the hole is
/// still there, and the next start repairs it.
///
/// If the final height is above the block the branches part at, a block of the other branch is final, and the start
/// will not go back. That the state is of that branch is proven first, or nothing is changed.
///
/// `goes_on_from`, of [`crate::assisted_sync::before_the_repair`]: a block, and the file of an unfinished change that
/// goes on from it. A repair that would go below that block is refused before it changes anything.
pub(crate) fn repair(
    stores: &OpenedStores,
    data_dir: &Path,
    goes_on_from: Option<(i64, String)>,
) -> Result<Option<(i64, i64)>, RollbackError> {
    let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let keep_final = |target: i64, taken_back: &FinalBlocks, left: Option<&crate::cut_change::Left>| {
        let final_num = final_height(&settings).map_err(|e| format!("{e}; {GO_ON}"))?;
        let mut blocks = read(data_dir)?;
        if let Some(height) = blocks.keys().next_back().filter(|height| **height > final_num) {
            return Err(format!("block {height} was final, and the final height is {final_num}; {GO_ON}"));
        }
        if final_num <= target {
            return Ok(());
        }
        for (height, id) in taken_back.range(..=final_num) {
            let kept = *blocks.entry(*height).or_insert(*id);
            if kept != *id {
                let [kept, id] = [kept, *id].map(|id| hex::encode(id.as_bytes()));
                return Err(format!("block {height} is {id}, but {kept} was final; {GO_ON}"));
            }
        }
        if let Some(height) = (target + 1..=final_num).find(|height| !blocks.contains_key(height)) {
            return Err(not_known(height));
        }
        let mut known = blocks.clone();
        known.extend(taken_back.get(&(final_num + 1)).map(|id| (final_num + 1, *id)));
        let to = BlockIndexStore::new(stores.block_index.clone()).get(target).map_err(|e| format!("block {target}: {e}"))?;
        known.insert(target, to);
        refuse_what_is_contradicted(stores, target + 1..=final_num, &known, left)?;
        let blocks = blocks.iter().map(|(height, id)| (*height, hex::encode(id.as_bytes()))).collect();
        let record = serde_json::to_vec(&Record { format: FORMAT, blocks }).map_err(|e| e.to_string())?;
        atomic_write(&data_dir.join(FILE), &record)
    };
    let keep = |target: i64, taken_back: &FinalBlocks| {
        if let Some((from, file)) = goes_on_from.filter(|(from, _)| target < *from) {
            return Err(format!(
                "block {} or its name is lost, and {file} goes on from block {from}. Put back what is lost, or a whole \
                 copy of the data directory, or start with an empty one",
                target + 1
            ));
        }
        let left = crate::cut_change::left(data_dir)?;
        let below = left.as_ref().map(|left| left.common).filter(|common| target < common.num() as i64);
        if let Some(common) = below {
            let there = taken_back.get(&(common.num() as i64));
            if there != Some(&common) {
                return Err(format!("a change of branch was cut above block {common:?}, and the state had {there:?} there"));
            }
        }
        if let Some(left) = &left {
            let final_num = final_height(&settings).map_err(|e| format!("{e}; {GO_ON}"))?;
            let common = left.common.num() as i64;
            if final_num > common {
                let taken_at = |height: i64| taken_back.get(&height).copied();
                let proven = if target < common {
                    left.is_left_by(taken_at(common + 1))
                } else {
                    let index = BlockIndexStore::new(stores.block_index.clone());
                    let last = index.get(target).map_err(|e| format!("block {target}: {e}"))?;
                    left.is_left_by_the_chain(last, taken_at(target + 1), &index, &stores.blocks)
                };
                proven.map_err(|why| {
                    format!("block {final_num} is final, and a change of branch was cut above block {common}: {why}; {GO_ON}")
                })?;
            }
        }
        keep_final(target, taken_back, left.as_ref())?;
        if below.is_some() {
            crate::cut_change::end(data_dir)?;
            return Ok(Vec::new());
        }
        Ok(left.map(|left| left.blocks).unwrap_or_default())
    };
    let checkpoint = tron_chainbase::CheckPointV2::new(data_dir);
    let state = stores.to_state_backends();
    tron_executor::repair_head_ahead_of_blocks(&state, &stores.blocks, &stores.block_undo, &checkpoint, keep)
}

/// What all that take or make blocks in a node share, with the blocks it awaits already in it.
pub(crate) fn leadership(stores: &OpenedStores, data_dir: &Path) -> Result<Arc<SyncLeadership>, StorageError> {
    let leadership = SyncLeadership::new();
    leadership.await_final_blocks(awaited(stores, data_dir)?);
    Ok(Arc::new(leadership))
}

/// The record, once it is compared with the chain: it goes if the chain has come to the last block of
/// it and has the same ones, and what has to come again is returned. Of a chain that contradicts it, or
/// of which that cannot be told, nothing more may be taken or removed.
pub(crate) fn settle(
    settings: &Arc<dyn KvBackend>,
    index: &Arc<dyn KvBackend>,
    data_dir: &Path,
) -> Result<FinalBlocks, StorageError> {
    let blocks = read(data_dir).map_err(StorageError::Incomplete)?;
    let Some(reached) = blocks.keys().next_back().copied() else { return Ok(blocks) };
    let contradicts = |what: String| {
        StorageError::Incomplete(format!(
            "{what}, which contradicts {FILE}. If the database was replaced by another one, remove that file; if not, {GO_ON}"
        ))
    };
    let store = DynamicPropertiesStore::new(settings.clone());
    let final_num = final_height(&store).map_err(|e| contradicts(e.to_string()))?;
    let last = last_block(&store, None)?.ok_or_else(|| contradicts("the chain has not begun".into()))?;
    let head = last.num() as i64;
    if final_num < reached {
        return Err(contradicts(format!("block {reached} was final, and the final height is {final_num}")));
    }
    let names = BlockIndexStore::new(index.clone());
    for (height, id) in blocks.range(..=head) {
        let named = match names.get(*height) {
            Ok(named) => Some(named),
            Err(StoreError::NotFound) => None,
            Err(e) => return Err(contradicts(format!("block {height}: {e}"))),
        };
        if named != Some(*id) || (*height == head && last != *id) {
            return Err(contradicts(format!("block {height} is not the one that was final")));
        }
    }
    if head < reached {
        return Ok(blocks);
    }
    settings.sync_wal()?;
    remove_durable(&data_dir.join(FILE)).map_err(|e| StorageError::Incomplete(format!("{FILE}: {e}")))?;
    tracing::info!(reached, "the blocks that were final have come again");
    Ok(FinalBlocks::new())
}

/// The blocks up to the final height that have to come again, asked at a start after the repair.
/// If there are any and one of them is not known, nobody may go on from here.
pub(crate) fn awaited(stores: &OpenedStores, data_dir: &Path) -> Result<FinalBlocks, StorageError> {
    let blocks = settle(&stores.dyn_props, &stores.block_index, data_dir)?;
    let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let Some(last) = last_block(&settings, None)? else { return Ok(blocks) };
    // Without a record a height that cannot be told is no reason to stop: blocks set it right.
    let Ok(final_num) = final_height(&settings) else { return Ok(blocks) };
    let head = last.num() as i64;
    if final_num <= head {
        return Ok(blocks);
    }
    if let Some(height) = (head + 1..=final_num).find(|height| !blocks.contains_key(height)) {
        return Err(StorageError::Incomplete(not_known(height)));
    }
    let next = blocks.get(&(head + 1)).map(|id| hex::encode(id.as_bytes()));
    tracing::warn!(head, final_num, next, "on the way back to the final block: only the blocks that were final are taken");
    Ok(blocks)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tron_chainbase::{dynamic_properties_keys as keys, MemBackend};

    /// A store on a disk that refuses the write, deletion or sync of this number, counted down, and works
    /// again after it.
    struct OnDisk(MemBackend, Arc<std::sync::atomic::AtomicUsize>);

    impl OnDisk {
        fn ask(&self) -> Result<(), tron_chainbase::KvError> {
            use std::sync::atomic::Ordering::SeqCst;
            match self.1.fetch_update(SeqCst, SeqCst, |left| left.checked_sub(1)) {
                Ok(1) => Err(tron_chainbase::KvError::Backend("a full disk".into())),
                _ => Ok(()),
            }
        }
    }

    impl KvBackend for OnDisk {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.ask()?;
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.ask()?;
            self.0.delete(key)
        }
        fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
            self.ask()?;
            self.0.write_batch(ops)
        }
        fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
            self.ask()
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
    }

    fn block(height: i64) -> tron_proto::Block {
        let parent_hash = if height > 0 { id(height - 1).as_bytes().to_vec() } else { Vec::new() };
        let raw = tron_proto::block_header::Raw { number: height, parent_hash, ..Default::default() };
        let header = tron_proto::BlockHeader { raw_data: Some(raw), ..Default::default() };
        tron_proto::Block { block_header: Some(header), ..Default::default() }
    }

    fn id(height: i64) -> BlockId {
        tron_types::block_id_from_block(&block(height)).unwrap()
    }

    fn long(height: i64) -> Vec<u8> {
        height.to_be_bytes().to_vec()
    }

    /// Five blocks, of which the third is lost and the fourth was final.
    fn without_block_3(store: impl Fn() -> Arc<dyn KvBackend>) -> OpenedStores {
        use tron_chainbase::{BlockUndoRecord, BlockUndoStore, UndoEntry, UndoStoreId};
        let mut stores = OpenedStores::in_memory();
        for place in [&mut stores.dyn_props, &mut stores.accounts, &mut stores.blocks, &mut stores.block_index] {
            *place = store();
        }
        stores.block_undo = BlockUndoStore::new(store());
        let names = BlockIndexStore::new(stores.block_index.clone());
        for height in 1..=5 {
            let mut record = BlockUndoRecord::new();
            for (store, key, before) in [
                (UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_NUMBER, long(height - 1)),
                (UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_HASH, id(height - 1).as_bytes().to_vec()),
                (UndoStoreId::Accounts, &b"row"[..], long(height - 1)),
            ] {
                record.push(UndoEntry { store, key: key.to_vec(), before: Some(before) });
            }
            stores.block_undo.put(height, &record).unwrap();
            names.put(&id(height)).unwrap();
            if height != 3 {
                stores.blocks.put(id(height).as_bytes(), &prost::Message::encode_to_vec(&block(height))).unwrap();
            }
        }
        stores.dyn_props.put(keys::LATEST_BLOCK_HEADER_NUMBER, &long(5)).unwrap();
        stores.dyn_props.put(keys::LATEST_BLOCK_HEADER_HASH, id(5).as_bytes()).unwrap();
        stores.dyn_props.put(keys::LATEST_SOLIDIFIED_BLOCK_NUM, &long(4)).unwrap();
        stores.accounts.put(b"row", &long(5)).unwrap();
        stores
    }

    /// All a repair writes.
    fn rows_of(stores: &OpenedStores) -> [Vec<(Vec<u8>, Vec<u8>)>; 5] {
        let undo = stores.block_undo.backend();
        [&stores.dyn_props, &stores.accounts, &stores.blocks, &stores.block_index, undo].map(|store| {
            let mut rows = store.scan_all().unwrap();
            rows.sort();
            rows
        })
    }

    /// The record of the final blocks is written before anything is taken back, or nothing is. Wherever the
    /// repair breaks off after that, the next start ends it, and blocks 3 and 4 are awaited.
    #[test]
    fn a_repair_broken_off_anywhere_awaits_the_same_final_blocks() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        for number in 1.. {
            let dir = tempfile::tempdir().unwrap();
            let left = Arc::new(AtomicUsize::new(0));
            let store = || -> Arc<dyn KvBackend> { Arc::new(OnDisk(MemBackend::new(), left.clone())) };
            let mut stores = without_block_3(store);

            let before = rows_of(&stores);
            let in_the_way = dir.path().join(FILE).with_extension("tmp");
            std::fs::create_dir(&in_the_way).unwrap();
            assert!(matches!(repair(&stores, dir.path(), None), Err(RollbackError::RepairRefused(_))));
            assert!(rows_of(&stores) == before, "something was changed without a record");
            std::fs::remove_dir(&in_the_way).unwrap();

            left.store(number, SeqCst);
            let told = repair(&stores, dir.path(), None);
            let refused = left.swap(0, SeqCst) == 0;
            assert!(refused || matches!(told, Ok(Some((5, 2)))), "{number}: {told:?}");
            // The next start.
            stores.block_undo = tron_chainbase::BlockUndoStore::new(stores.block_undo.backend().clone());
            let names = BlockIndexStore::new(stores.block_index.clone());
            let checkpoints = tron_chainbase::CheckPointV2::new(dir.path());
            crate::runtime::recover_own_checkpoints(&stores, &checkpoints).unwrap();
            repair(&stores, dir.path(), None).unwrap_or_else(|e| panic!("{number}: {e}"));
            let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
            assert_eq!(last_block(&settings, None).unwrap(), Some(id(2)), "{number}");
            assert_eq!(stores.accounts.get(b"row").unwrap(), Some(long(2)), "{number}");
            let named: Vec<i64> = (1..=5).filter(|height| names.get(*height).is_ok()).collect();
            assert_eq!(named, [1, 2], "{number}");
            assert_eq!(awaited(&stores, dir.path()).unwrap(), FinalBlocks::from([(3, id(3)), (4, id(4))]), "{number}");
            if !refused {
                assert!(number > 15, "only {number} writes");
                break;
            }
        }
    }

    /// A stop had cut a change of branch too. If the repair goes below the block the branches part at, the
    /// note goes, before anything is taken back; but only if it is whole and the state is of a chain with
    /// that block. A repair that stays above leaves the note to the start.
    #[test]
    fn a_repair_below_both_branches_takes_the_note_of_their_change_away() {
        use crate::cut_change::{self, Left};
        let another = |height: i64| BlockId::from_raw([&height.to_be_bytes()[..], &[8; 24]].concat().try_into().unwrap());
        for (what, common, repaired, note_stays) in [
            ("below", id(3), true, false),
            ("down to the common block", id(2), true, true),
            ("another block there", another(3), false, true),
            ("a note that is not whole", id(3), false, true),
            ("a note whose removal is not on the disk", id(3), false, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let note = dir.path().join(cut_change::FILE);
            let stores = without_block_3(|| Arc::new(MemBackend::new()));
            let blocks = vec![another(common.num() as i64 + 1), another(common.num() as i64 + 2)];
            cut_change::write(dir.path(), &Left { common, blocks, to: None }).unwrap();
            if what == "a note that is not whole" {
                std::fs::write(&note, &std::fs::read(&note).unwrap()[..64]).unwrap();
            }
            if what == "a note whose removal is not on the disk" {
                crate::assisted_sync::journal::faults::set("unlink", &note);
            }
            let before = rows_of(&stores);
            let told = repair(&stores, dir.path(), None);
            match repaired {
                true => assert!(matches!(told, Ok(Some((5, 2)))), "{what}: {told:?}"),
                false => {
                    assert!(matches!(told, Err(RollbackError::RepairRefused(_))), "{what}: {told:?}");
                    assert!(rows_of(&stores) == before, "{what}: something was changed");
                }
            }
            assert_eq!(note.exists(), note_stays, "{what}");
        }
    }

    /// A chain that has lost its final height, or its beginning, says nothing of the blocks in the
    /// record: that is no reason to forget them, and nobody goes on.
    #[test]
    fn a_chain_that_has_lost_its_heights_keeps_the_record() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(FILE);
        let id = |height: i64| [&height.to_be_bytes()[..], &[7; 24]].concat();
        std::fs::write(&file, format!(r#"{{"format":1,"blocks":{{"2":"{}"}}}}"#, hex::encode(id(2)))).unwrap();
        let long = |height: i64| Some(height.to_be_bytes().to_vec());
        for (final_row, head, why) in [
            (None, Some(2), "lost"),
            (Some(vec![2]), Some(2), "final height"),
            (long(1), Some(2), "final height is 1"),
            (long(2), None, "has not begun"),
        ] {
            let [settings, index] = [(); 2].map(|()| Arc::new(MemBackend::default()) as Arc<dyn KvBackend>);
            index.put(&2i64.to_be_bytes(), &id(2)).unwrap();
            if let Some(row) = final_row {
                settings.put(keys::LATEST_SOLIDIFIED_BLOCK_NUM, &row).unwrap();
            }
            if let Some(head) = head {
                settings.put(keys::LATEST_BLOCK_HEADER_NUMBER, &long(head).unwrap()).unwrap();
                settings.put(keys::LATEST_BLOCK_HEADER_HASH, &id(head)).unwrap();
            }
            for _ in 0..2 {
                let ended = settle(&settings, &index, dir.path()).map_err(|e| e.to_string());
                assert!(matches!(&ended, Err(e) if e.contains(why)), "{why}: {ended:?}");
                assert!(file.exists(), "{why}");
            }
        }
    }
}
