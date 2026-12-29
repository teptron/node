//! The tree for those who ask for its hash and its proofs.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;

use tron_chainbase::UndoStoreId;
use tron_crypto::keccak256;

use crate::commitment::builder::CommitmentProgress;
use crate::commitment::store::{Checkpoint, CommitmentStore, Kept};
use crate::commitment::tree::{prove, CommitmentError, LeafPath, Proof};

/// Where a row stands in the tree: `keccak256(store ‖ key)`, the store as one byte.
pub fn leaf_path_for(store: UndoStoreId, key: &[u8]) -> LeafPath {
    keccak256(&[&[store as u8][..], key].concat())
}

/// Where the tree is and what the node is at with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitmentStatus {
    pub head: Option<i64>,
    pub last_final: Option<i64>,
    /// The block the tree is of; none before the first pass over the state is done.
    pub at: Option<Checkpoint>,
    /// How many rows the pass that is under way has read.
    pub pass_rows: Option<u64>,
}

/// Reads the tree. Cheap to clone.
#[derive(Clone)]
pub struct CommitmentReader {
    store: CommitmentStore,
    progress: Arc<CommitmentProgress>,
}
impl CommitmentReader {
    pub(super) fn new(store: CommitmentStore, progress: Arc<CommitmentProgress>) -> Self {
        Self { store, progress }
    }
    pub fn progress(&self) -> &CommitmentProgress {
        &self.progress
    }

    /// Whatever `read` reads, it reads of the tree of one block, however the tree
    /// goes on meanwhile. `None` while there is no tree of a block, or its block was
    /// not found on the node's chain.
    pub fn view<T>(
        &self,
        read: impl FnOnce(&TreeView<'_>) -> Result<T, CommitmentError>,
    ) -> Result<Option<T>, CommitmentError> {
        let db = self.store.db();
        let Some(db) = db.as_ref().filter(|_| self.store.is_confirmed()) else { return Ok(None) };
        let kept = Kept::now(&**db)?;
        match kept.meta()? {
            Some(meta) if meta.going.is_none() => read(&TreeView { at: meta.at, kept }).map(Some),
            _ => Ok(None),
        }
    }

    pub fn status(&self) -> Result<CommitmentStatus, CommitmentError> {
        let known = |height: &std::sync::atomic::AtomicI64| Some(height.load(Relaxed)).filter(|height| *height >= 0);
        let passing = self.progress.passing.load(Relaxed);
        Ok(CommitmentStatus {
            head: known(&self.progress.head),
            last_final: known(&self.progress.last_final),
            at: self.view(|tree| Ok(tree.at))?,
            pass_rows: passing.then(|| self.progress.pass_rows.load(Relaxed)),
        })
    }
}

/// The tree of one block, see [`CommitmentReader::view`].
pub struct TreeView<'a> {
    pub at: Checkpoint,
    kept: Kept<'a>,
}
impl TreeView<'_> {
    /// Whether the tree has this row just so: with this value or, for `None`, not
    /// at all. For a row that is compared as it is stored.
    pub fn has(&self, store: UndoStoreId, key: &[u8], value: Option<&[u8]>) -> Result<bool, CommitmentError> {
        Ok(self.kept.leaf(&leaf_path_for(store, key))? == value.map(keccak256))
    }
    /// The proof that the row is in the tree or, if it is not, of that.
    pub fn prove(&self, store: UndoStoreId, key: &[u8]) -> Result<Proof, CommitmentError> {
        let proof = prove(&self.kept, self.at.tree, &leaf_path_for(store, key))?;
        if proof.root() != Some(self.at.tree.hash) {
            return Err(CommitmentError::Corrupt("a proof does not lead to the root".into()));
        }
        Ok(proof)
    }
    /// The blocks that [`Self::root_after`] has a hash for, from the earliest on.
    pub fn heights(&self) -> Result<Vec<i64>, CommitmentError> {
        self.kept.heights(self.at.height)
    }
    /// The hash after this block or an earlier one, if it was made and is still kept.
    pub fn root_after(&self, height: i64) -> Result<Option<Checkpoint>, CommitmentError> {
        self.kept.root_after(self.at.height, height)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commitment::builder::{Advance, CommitmentBuilder};
    use crate::commitment::state::tests::Node;
    use crate::commitment::store::tests::on_disk;
    use crate::commitment::tree::End;

    const ROWS: UndoStoreId = UndoStoreId::StorageRow;

    /// After a long way the old hashes are deleted in several writes. What is told of
    /// them does not depend on how far that is.
    #[test]
    fn a_hash_that_is_not_listed_is_not_told() {
        use crate::commitment::store::{write, Meta, ROOTS_KEPT};
        use crate::commitment::tree::Group;
        let dir = tempfile::tempdir().unwrap();
        let store = on_disk(dir.path());
        let tree = store.begin().unwrap();
        tree.complete(Vec::new(), Checkpoint { height: 20, block: [0; 32], tree: Group::EMPTY }).unwrap();
        store.finish(tree);
        for height in (40..=2_020).step_by(20).chain([ROOTS_KEPT + 2_000]) {
            let at = Checkpoint { height, block: [0; 32], tree: Group::EMPTY };
            write(&**store.db().as_ref().unwrap(), Vec::new(), Meta { going: None, at }).unwrap();
        }
        let reader = CommitmentReader::new(store, Arc::default());
        let told = |tree: &TreeView<'_>| {
            let all = (0..=ROOTS_KEPT + 2_040).step_by(20);
            let there = all.filter_map(|height| tree.root_after(height).transpose().map(|at| at.map(|at| at.height)));
            Ok((tree.heights()?, there.collect::<Result<Vec<_>, _>>()?))
        };
        let (listed, told) = reader.view(told).unwrap().unwrap();
        assert_eq!(listed, [2_020, ROOTS_KEPT + 2_000]);
        assert_eq!(told, listed);
    }

    #[test]
    fn what_is_read_together_is_of_one_block() {
        let dir = tempfile::tempdir().unwrap();
        let mut node = Node::new();
        let mut builder = CommitmentBuilder::new(node.source(), on_disk(dir.path()), Arc::default());
        let reader = builder.reader();
        let nothing = CommitmentStatus { head: None, last_final: None, at: None, pass_rows: None };
        assert_eq!(reader.status(), Ok(nothing));
        assert_eq!(reader.view(|_| Ok(())), Ok(None));

        // The row lies under one key up to block 20 and under another from then on.
        node.block(&[(ROWS, b"old", Some(&[7]))]);
        for height in 2..=60 {
            let moved: &[(_, &[u8], Option<&[u8]>)] = if height == 21 { &[(ROWS, b"old", None), (ROWS, b"new", Some(&[7]))] } else { &[] };
            node.block(moved);
        }
        node.set_final(20);
        assert!(matches!(builder.advance(true), Ok(Advance::Passed(at)) if at.height == 20));
        node.set_final(41);
        let found = |tree: &TreeView<'_>, key: &[u8]| {
            let proof = tree.prove(ROWS, key)?;
            assert_eq!(proof.root(), Some(tree.at.tree.hash));
            Ok::<bool, CommitmentError>(proof.end == End::Row(keccak256(&[7])))
        };
        let both = reader.view(|tree| {
            let new = found(tree, b"new")?;
            assert!(matches!(builder.advance(false), Ok(Advance::Stepped(at)) if at.height == 40));
            Ok((tree.at.height, new, found(tree, b"old")?))
        });
        assert_eq!(both, Ok(Some((20, false, true))));
        let both = reader.view(|tree| Ok((tree.at.height, found(tree, b"new")?, found(tree, b"old")?)));
        assert_eq!(both, Ok(Some((40, true, false))));

        // A row just so, another value, none.
        let has = |key: &[u8], value: Option<&[u8]>| reader.view(|tree| tree.has(ROWS, key, value)).unwrap().unwrap();
        assert!(has(b"new", Some(&[7])) && has(b"old", None));
        assert!(!has(b"new", Some(&[8])) && !has(b"new", None) && !has(b"old", Some(&[7])));

        let status = reader.status().unwrap();
        assert_eq!((status.head, status.last_final, status.pass_rows), (Some(60), Some(41), None));
        assert_eq!(status.at.map(|at| (at.height, at.block)), Some((40, node.states[40].1)));
        let root = |height| reader.view(|tree| tree.root_after(height)).unwrap().unwrap();
        assert_eq!((root(40), root(20).map(|at| at.height), root(60)), (status.at, Some(20), None));
        assert_eq!(reader.view(|tree| tree.heights()), Ok(Some(vec![20, 40])));
    }
}
