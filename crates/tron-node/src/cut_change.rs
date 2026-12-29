//! The note of a change of branch, for the start after a stop that has cut it.
//!
//! Each block of a branch is taken back or applied by one commit, so a stop leaves a whole state,
//! but maybe one between the two branches: it looks like any other, and is of no chain the network
//! has. The note is on the disk before the first block is taken back and goes when the chain stands
//! on a whole branch again. It names the branch that is being left, and the last block of the other one. The start
//! goes back to the first (`SyncDriver::end_cut_change`), unless a block of the other one is final; whoever cannot do
//! that refuses the data directory.
//!
//! java keeps a change of branch in memory: a stop leaves it at the last block it had flushed,
//! which is below both branches.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tron_chainbase::{BlockIndexStore, BlockStore, KvBackend};
use tron_types::BlockId;

use crate::assisted_sync::journal::{atomic_write, present, remove_durable};

/// Beside the stores, and of them alone: whoever replaces these takes it away with them.
pub(crate) const FILE: &str = "change-of-branch";

/// The branch that is being left.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Left {
    /// The last block that both branches have.
    pub common: BlockId,
    /// The blocks above it, oldest first.
    pub blocks: Vec<BlockId>,
    /// The last block of the other branch. A note of an earlier version does not name it, and such a version cannot read
    /// one that does: it would go back over a final block.
    pub to: Option<BlockId>,
}

impl Left {
    /// Refuses the branch that was being left. `first`: the block of the chain right above the common one.
    pub fn is_left_by(&self, first: Option<BlockId>) -> Result<(), String> {
        match first {
            None => Err(format!("which block came after block {} is not known", self.common.num())),
            Some(first) if self.blocks.first() == Some(&first) => Err("the chain is on the branch that was being left".into()),
            Some(_) => Ok(()),
        }
    }

    /// Proves that the chain which ends with `last` is on the other branch: by the names in the index and the bytes of
    /// each block, down to the common one. `next`: the block that was above `last` and has been taken back.
    pub fn is_left_by_the_chain(
        &self,
        last: BlockId,
        next: Option<BlockId>,
        index: &BlockIndexStore,
        blocks: &Arc<dyn KvBackend>,
    ) -> Result<(), String> {
        let store = BlockStore::new(blocks.clone());
        let (mut id, mut above) = (last, next);
        loop {
            let told = |why: String| format!("block {}: {why}", id.num());
            if index.get(id.num() as i64).map_err(|e| told(e.to_string()))? != id {
                return Err(told("the index names another one".into()));
            }
            if id.num() <= self.common.num() {
                break;
            }
            let raw = store.get_raw(&id).map_err(|e| told(e.to_string()))?;
            let block = tron_executor::stored_block(&id, &raw).map_err(told)?;
            let parent = crate::sync::parent_of(&block).filter(|parent| parent.num() + 1 == id.num());
            let parent = parent.ok_or_else(|| format!("block {} names no parent", id.num()))?;
            (id, above) = (parent, Some(id));
        }
        if id != self.common {
            return Err(format!("the branches part at {:?}, but the chain has {id:?} there", self.common));
        }
        self.is_left_by(above)
    }
}

fn path(data_dir: &Path) -> PathBuf {
    data_dir.join(FILE)
}

/// The ids one after the other and the SHA-256 of them all: the last block of the other branch, which is higher than
/// the next one, then the common block and the branch that is left.
pub(crate) fn write(data_dir: &Path, left: &Left) -> Result<(), String> {
    let mut bytes: Vec<u8> = left.to.iter().chain([&left.common]).chain(&left.blocks).flat_map(|id| *id.as_bytes()).collect();
    let sum = tron_crypto::hash::sha256(&bytes);
    bytes.extend_from_slice(&sum);
    atomic_write(&path(data_dir), &bytes)
}

/// What a stop has left.
pub(crate) fn left(data_dir: &Path) -> Result<Option<Left>, String> {
    let path = path(data_dir);
    let told = |why: String| format!("{}: {why}", path.display());
    // Not by the error of the read: a link that leads nowhere is something too.
    if !present(&path)? {
        return Ok(None);
    }
    let bytes = std::fs::read(&path).map_err(|e| told(e.to_string()))?;
    let Some((ids, _)) = bytes.split_last_chunk::<32>().filter(|(ids, sum)| tron_crypto::hash::sha256(ids) == **sum) else {
        return Err(told("it is not whole".into()));
    };
    let (ids, rest) = ids.as_chunks::<32>();
    let mut ids: Vec<BlockId> = ids.iter().map(|id| BlockId::from_raw(*id)).collect();
    let to = ids.first().zip(ids.get(1)).is_some_and(|(to, common)| to.num() > common.num()).then(|| ids.remove(0));
    if ids.len() < 2 || !rest.is_empty() || ids.windows(2).any(|two| two[0].num() + 1 != two[1].num()) {
        return Err(told("it names no branch".into()));
    }
    Ok(Some(Left { common: ids[0], blocks: ids[1..].to_vec(), to }))
}

pub(crate) fn end(data_dir: &Path) -> Result<(), String> {
    remove_durable(&path(data_dir))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A note of an earlier version, which does not name the other branch, is read as before.
    #[test]
    fn a_note_is_read_with_the_other_branch_and_without() {
        let id = |height: u64, tail: u8| BlockId::from_raw([&height.to_be_bytes()[..], &[tail; 24]].concat().try_into().unwrap());
        let dir = tempfile::tempdir().unwrap();
        for to in [None, Some(id(6, 2))] {
            let noted = Left { common: id(3, 1), blocks: vec![id(4, 1), id(5, 1)], to };
            write(dir.path(), &noted).unwrap();
            assert_eq!(left(dir.path()), Ok(Some(noted)));
        }
        let bytes = [&id(3, 1).as_bytes()[..], id(4, 1).as_bytes()].concat();
        let sum = tron_crypto::hash::sha256(&bytes);
        std::fs::write(dir.path().join(FILE), [&bytes[..], &sum].concat()).unwrap();
        assert_eq!(left(dir.path()), Ok(Some(Left { common: id(3, 1), blocks: vec![id(4, 1)], to: None })));
    }
}

/// For one who does not end it.
pub(crate) fn refuse(data_dir: &Path) -> Result<(), String> {
    match left(data_dir)? {
        None => Ok(()),
        Some(left) => Err(format!(
            "a stop has cut a change of branch above block {}: start the node, which goes back to the branch it was \
             leaving, and stop it again. Nothing is touched",
            left.common.num()
        )),
    }
}
