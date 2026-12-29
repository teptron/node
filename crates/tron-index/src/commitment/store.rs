//! The database the tree is kept in, one of its own under the data directory.
//!
//! | Key | Value |
//! | --- | --- |
//! | `0` | the format, the block it is on the way to; the block the tree is of, its hash |
//! | `1 ‖ height` | the hash after that block, kept for [`ROOTS_KEPT`] blocks |
//! | `2 ‖ level ‖ prefix` | a group: its hash, how many rows it has |
//! | `3 ‖ path` | a row: the hash of its value |
//!
//! It has one writer, the builder, and says nothing that cannot be made again
//! from the state. So a database of another format, or one whose making was
//! interrupted, is thrown away and not mended.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::sync::{Arc, RwLock, RwLockReadGuard};

use tron_chainbase::{Frozen, KvBackend, KvError, WriteOp};

use crate::commitment::builder::EVERY;
use crate::commitment::tree::{mask_prefix, CommitmentError, Group, Leaf, LeafPath, NodeHash, RowOp, Rows, FAN, STEP};

/// Another number with every change of the rows above, of the tree or of what the
/// hash of a row is of.
const FORMAT: u32 = 6;

const META: &[u8] = &[0];
const NOWHERE: (i64, [u8; 32]) = (-1, [0; 32]);
const ROOT: u8 = 1;
const GROUP: u8 = 2;
const LEAF: u8 = 3;

/// For so many blocks back the hash can be asked for: a day of them.
pub const ROOTS_KEPT: i64 = 28_800;

/// The state after a block, as the tree has it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Checkpoint {
    pub height: i64,
    /// The block's id, which has to be the same in two nodes that are compared.
    pub block: [u8; 32],
    pub tree: Group,
}

/// What the row `0` says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Meta {
    /// The block the tree is on its way to, its height and id, if a part of that is
    /// written already: the rows are those of neither block then, and `at.tree` is the
    /// hash of them as they are. It can be brought to that block and to no other.
    pub going: Option<(i64, [u8; 32])>,
    pub at: Checkpoint,
}
impl Meta {
    fn encode(&self) -> Vec<u8> {
        let Checkpoint { height, block, tree } = &self.at;
        let (to, id) = self.going.unwrap_or(NOWHERE);
        [&FORMAT.to_be_bytes()[..], &to.to_be_bytes(), &id, &height.to_be_bytes(), block, &encode(tree)].concat()
    }
    /// `None` for the row of another format.
    fn decode(bytes: &[u8]) -> Option<Self> {
        let rest = bytes.strip_prefix(&FORMAT.to_be_bytes())?;
        let (to, rest) = rest.split_first_chunk()?;
        let (id, rest) = rest.split_first_chunk()?;
        let (height, rest) = rest.split_first_chunk()?;
        let (block, tree) = rest.split_first_chunk()?;
        let at = Checkpoint { height: i64::from_be_bytes(*height), block: *block, tree: decode(tree)? };
        Some(Self { going: Some((i64::from_be_bytes(*to), *id)).filter(|going| *going != NOWHERE), at })
    }
}
pub(super) fn encode(group: &Group) -> [u8; 40] {
    let mut out = [0; 40];
    out[..32].copy_from_slice(&group.hash);
    out[32..].copy_from_slice(&group.rows.to_be_bytes());
    out
}
pub(super) fn decode(bytes: &[u8]) -> Option<Group> {
    let (hash, rows) = bytes.split_first_chunk()?;
    Some(Group { hash: *hash, rows: u64::from_be_bytes(rows.try_into().ok()?) })
}
fn corrupt(what: &str) -> CommitmentError {
    CommitmentError::Corrupt(format!("{what} that cannot be read"))
}

fn root_key(height: i64) -> Vec<u8> {
    [&[ROOT][..], &height.to_be_bytes()].concat()
}
fn group_key(level: usize, prefix: &LeafPath) -> Vec<u8> {
    [&[GROUP, level as u8][..], &prefix[..level.div_ceil(8)]].concat()
}
fn leaf_key(path: &LeafPath) -> Vec<u8> {
    [&[LEAF][..], path].concat()
}
fn write_op(op: RowOp) -> WriteOp {
    match op {
        RowOp::Leaf(path, Some(value)) => WriteOp::Put(leaf_key(&path), value.to_vec()),
        RowOp::Leaf(path, None) => WriteOp::Delete(leaf_key(&path)),
        RowOp::Group { level, prefix, group: Some(group) } => {
            WriteOp::Put(group_key(level, &prefix), encode(&group).to_vec())
        }
        RowOp::Group { level, prefix, group: None } => WriteOp::Delete(group_key(level, &prefix)),
    }
}

/// The tree as it was in its database at one moment.
pub(super) struct Kept<'a>(Box<dyn Frozen + 'a>);
impl<'a> Kept<'a> {
    pub fn now(db: &'a dyn KvBackend) -> Result<Self, CommitmentError> {
        Ok(Self(db.frozen()?))
    }
    /// `None` if there is no tree, or one of another format.
    pub fn meta(&self) -> Result<Option<Meta>, CommitmentError> {
        Ok(self.0.get(META)?.as_deref().and_then(Meta::decode))
    }
    /// The hash after an earlier block, if it is one of [`Self::heights`]. Older ones
    /// can still lie there, for they are deleted a few at a time.
    pub fn root_after(&self, last: i64, height: i64) -> Result<Option<Checkpoint>, CommitmentError> {
        if !(last - ROOTS_KEPT + 1..=last).contains(&height) {
            return Ok(None);
        }
        let Some(row) = self.0.get(&root_key(height))? else { return Ok(None) };
        let (block, tree) = row.split_first_chunk().ok_or_else(|| corrupt("a hash"))?;
        Ok(Some(Checkpoint { height, block: *block, tree: decode(tree).ok_or_else(|| corrupt("a hash"))? }))
    }
    /// The blocks there is a hash for, from the earliest on, when the tree is of the
    /// block `last`.
    pub fn heights(&self, last: i64) -> Result<Vec<i64>, CommitmentError> {
        let first = root_key((last - ROOTS_KEPT + 1).max(0));
        let most = (ROOTS_KEPT / EVERY) as usize;
        let rows = self.0.scan_from(&first, most)?.into_iter().take_while(|(key, _)| key[0] == ROOT);
        rows.map(|(key, _)| key[1..].try_into().map(i64::from_be_bytes).map_err(|_| corrupt("a hash"))).collect()
    }
    pub fn leaf(&self, path: &LeafPath) -> Result<Option<NodeHash>, CommitmentError> {
        let value = self.0.get(&leaf_key(path))?;
        value.map(|value| value.try_into().map_err(|_| corrupt("a row"))).transpose()
    }
}
impl Rows for Kept<'_> {
    fn groups_below(&self, level: usize, prefix: &LeafPath) -> Result<[Group; FAN], CommitmentError> {
        let mut groups = [Group::EMPTY; FAN];
        let first = group_key(level + STEP, &mask_prefix(prefix, level));
        // They lie side by side: the last byte of their keys says which one it is, by
        // its upper half or by its lower.
        let (shift, others) = if level % 8 == 0 { (4, 0x0f) } else { (0, 0xf0) };
        for (key, value) in self.0.scan_from(&first, FAN)? {
            let same = key.len() == first.len() && key[..key.len() - 1] == first[..first.len() - 1];
            let last = key.last().copied().unwrap_or(0);
            if !same || last & others != first[first.len() - 1] & others {
                break;
            }
            groups[usize::from(last >> shift & 15)] = decode(&value).ok_or_else(|| corrupt("a group"))?;
        }
        Ok(groups)
    }
    fn leaves(&self, level: usize, prefix: &LeafPath, limit: usize) -> Result<Vec<Leaf>, CommitmentError> {
        let from = mask_prefix(prefix, level);
        let mut leaves = Vec::new();
        for (key, value) in self.0.scan_from(&leaf_key(&from), limit)? {
            let path: LeafPath = key[1..].try_into().map_err(|_| corrupt("a row"))?;
            if mask_prefix(&path, level) != from {
                break;
            }
            leaves.push((path, value.try_into().map_err(|_| corrupt("a row"))?));
        }
        Ok(leaves)
    }
}

/// Opens, or makes, the database in this directory.
pub type Open = dyn Fn(&Path) -> Result<Arc<dyn KvBackend>, KvError> + Send + Sync;

/// The tree on disk, shared by its builder and those who read it.
#[derive(Clone)]
pub struct CommitmentStore {
    shared: Arc<Shared>,
}
struct Shared {
    /// It holds the database and what the builder puts aside, and nothing else.
    dir: PathBuf,
    open: Box<Open>,
    /// None while there is no tree to be read. Whoever reads holds the lock for
    /// that one reading, so that the database can be closed and thrown away.
    db: RwLock<Option<Arc<dyn KvBackend>>>,
    /// Whether its block was found among the final ones of the chain the node has
    /// now. What lay on disk at the start can be of another chain, or of a block that
    /// is not final here, and is told to nobody before.
    confirmed: AtomicBool,
}
impl CommitmentStore {
    /// The tree in `dir`, if there is one that can be gone on with.
    pub fn new(
        dir: PathBuf,
        open: impl Fn(&Path) -> Result<Arc<dyn KvBackend>, KvError> + Send + Sync + 'static,
    ) -> Result<Self, CommitmentError> {
        let (db, confirmed) = Default::default();
        let store = Self { shared: Arc::new(Shared { dir, open: Box::new(open), db, confirmed }) };
        if store.db_dir().exists() {
            let db = (store.shared.open)(&store.db_dir())?;
            if Kept::now(&*db)?.meta()?.is_some() {
                store.set(Some(db));
            }
        }
        Ok(store)
    }
    fn db_dir(&self) -> PathBuf {
        self.shared.dir.join("db")
    }
    fn set(&self, db: Option<Arc<dyn KvBackend>>) {
        *self.shared.db.write().expect("the tree's lock") = db;
    }
    /// The open database for one reading or, for the builder, one write.
    pub(super) fn db(&self) -> RwLockReadGuard<'_, Option<Arc<dyn KvBackend>>> {
        self.shared.db.read().expect("the tree's lock")
    }

    /// Whether the tree may be told to those who ask.
    pub(super) fn is_confirmed(&self) -> bool {
        self.shared.confirmed.load(SeqCst)
    }
    pub(super) fn confirm(&self, confirmed: bool) {
        self.shared.confirmed.store(confirmed, SeqCst);
    }

    /// The tree cannot be used any more, and is not read either.
    pub(super) fn close(&self) {
        self.set(None);
    }
    /// Gives the database another name before it is deleted. A stop in the middle of
    /// that leaves a part of its files, and by its own name the next start would open it.
    fn put_away(&self) -> std::io::Result<()> {
        let gone = self.shared.dir.join("gone");
        unless_missing(std::fs::remove_dir_all(&gone))?;
        unless_missing(std::fs::rename(self.db_dir(), gone))
    }
    /// Throws away what there is and begins an empty database, which nobody sees
    /// until [`Self::finish`].
    pub(super) fn begin(&self) -> Result<Beginning, CommitmentError> {
        self.confirm(false);
        self.set(None);
        let failed = |e: std::io::Error| CommitmentError::Backend(format!("{}: {e}", self.shared.dir.display()));
        self.put_away().map_err(failed)?;
        unless_missing(std::fs::remove_dir_all(&self.shared.dir)).map_err(failed)?;
        std::fs::create_dir_all(self.db_dir()).map_err(failed)?;
        Ok(Beginning { db: (self.shared.open)(&self.db_dir())?, dir: self.shared.dir.clone() })
    }
    /// The whole tree is there, made of the chain the node has: it can be read from
    /// now on.
    pub(super) fn finish(&self, tree: Beginning) {
        self.set(Some(tree.db));
        self.confirm(true);
    }
}

fn unless_missing(done: std::io::Result<()>) -> std::io::Result<()> {
    done.or_else(|e| if e.kind() == std::io::ErrorKind::NotFound { Ok(()) } else { Err(e) })
}

/// A tree that is being made.
pub(super) struct Beginning {
    db: Arc<dyn KvBackend>,
    pub dir: PathBuf,
}
impl Beginning {
    pub fn write(&self, ops: impl IntoIterator<Item = RowOp>) -> Result<(), CommitmentError> {
        let ops: Vec<_> = ops.into_iter().map(write_op).collect();
        Ok(self.db.write_batch(&ops)?)
    }
    /// The last rows, and what makes a tree of them all.
    pub fn complete(&self, ops: Vec<RowOp>, at: Checkpoint) -> Result<(), CommitmentError> {
        self.write(ops)?;
        // On disk before the row that says so is.
        self.db.checkpoint()?;
        write(&*self.db, Vec::new(), Meta { going: None, at })
    }
}

/// The next part of the way from one checkpoint to another; all of it is there
/// afterwards, or nothing.
pub(super) fn write(db: &dyn KvBackend, ops: Vec<RowOp>, meta: Meta) -> Result<(), CommitmentError> {
    let mut ops: Vec<_> = ops.into_iter().map(write_op).collect();
    ops.push(WriteOp::Put(META.to_vec(), meta.encode()));
    if meta.going.is_none() {
        let Checkpoint { height, block, tree } = &meta.at;
        ops.push(WriteOp::Put(root_key(*height), [&block[..], &encode(tree)].concat()));
        if *height >= ROOTS_KEPT {
            let too_old = root_key(height - ROOTS_KEPT);
            let oldest = db.scan_from(&root_key(0), 64)?.into_iter().map(|(key, _)| key);
            ops.extend(oldest.take_while(|key| *key <= too_old).map(WriteOp::Delete));
        }
    }
    Ok(db.write_batch_sync(&ops)?)
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::commitment::tree::tests::Chance;
    use crate::commitment::tree::{of_parts, part_of, plant, prove, update, End, EMPTY_ROOT, PARTS, PART_LEVEL};
    use std::collections::BTreeMap;
    use tron_chainbase::{KvProvider, MemBackend};

    /// A tree's database as the node has it, in a directory of the test's own.
    pub(in crate::commitment) fn on_disk(dir: &Path) -> CommitmentStore {
        let provider = KvProvider::default();
        CommitmentStore::new(dir.join("commitment"), move |dir| provider.open(dir, "commitment")).unwrap()
    }
    fn at(height: i64, tree: Group) -> Checkpoint {
        Checkpoint { height, block: [height as u8; 32], tree }
    }
    fn whole(height: i64, tree: Group) -> Meta {
        Meta { going: None, at: at(height, tree) }
    }

    /// The tree kept in a database is the tree: made whole there, and changed there.
    #[test]
    fn the_tree_is_the_same_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let store = on_disk(dir.path());
        assert!(store.db().is_none(), "nothing there yet");
        let mut chance = Chance::new(3_000_000);
        let mut rows: BTreeMap<LeafPath, NodeHash> = (0..3000).map(|_| (chance.hash(), chance.hash())).collect();
        // Many together, down to the last level.
        for n in 0..=255 {
            rows.insert([&[7; 31][..], &[n]].concat().try_into().unwrap(), chance.hash());
        }
        let made = |rows: &BTreeMap<LeafPath, NodeHash>| {
            let mut parts = vec![Vec::new(); PARTS];
            rows.iter().for_each(|(path, value)| parts[part_of(path)].push((*path, *value)));
            let mut ops = Vec::new();
            let groups = parts.iter().map(|leaves| plant(PART_LEVEL, leaves, &mut ops)).collect();
            let root = of_parts(groups, &mut ops);
            ops.extend(rows.iter().map(|(path, value)| RowOp::Leaf(*path, Some(*value))));
            (root, ops)
        };
        let (mut root, ops) = made(&rows);
        let beginning = store.begin().unwrap();
        beginning.write(ops).unwrap();
        assert!(store.db().is_none(), "not to be read before it is whole");
        beginning.complete(Vec::new(), at(20, root)).unwrap();
        store.finish(beginning);

        for height in [40, 60, 80] {
            let changes: BTreeMap<_, _> = (0..200)
                .map(|n| {
                    let old = *rows.keys().nth(chance.below(rows.len())).unwrap();
                    (if n % 3 == 0 { chance.hash() } else { old }, (n % 4 > 0).then(|| chance.hash()))
                })
                .collect();
            for (path, value) in &changes {
                match value {
                    Some(value) => drop(rows.insert(*path, *value)),
                    None => drop(rows.remove(path)),
                }
            }
            let db = store.db();
            let db = &**db.as_ref().unwrap();
            let mut ops = Vec::new();
            let changes: Vec<_> = changes.into_iter().collect();
            root = update(&Kept::now(db).unwrap(), root, &changes, &mut ops).unwrap();
            assert_eq!(root, made(&rows).0);
            write(db, ops, whole(height, root)).unwrap();
        }
        drop(store);

        let store = on_disk(dir.path());
        let db = store.db();
        let db = &**db.as_ref().expect("still there after a restart");
        let kept = Kept::now(db).unwrap();
        assert_eq!(kept.meta(), Ok(Some(whole(80, root))));
        for (path, value) in rows.iter().step_by(17) {
            let proof = prove(&kept, root, path).unwrap();
            assert_eq!((proof.end.clone(), proof.root()), (End::Row(*value), Some(root.hash)));
            assert_eq!(kept.leaf(path), Ok(Some(*value)));
        }
        assert_eq!(kept.leaf(&[9; 32]), Ok(None));
        // Nothing is left of what went: the database is that of a tree made anew.
        let other = MemBackend::new();
        write(&other, made(&rows).1, whole(80, root)).unwrap();
        let without_roots = |db: &dyn KvBackend| {
            let mut rows = db.scan_all().unwrap();
            rows.retain(|(key, _)| key[0] != ROOT);
            rows
        };
        assert!(without_roots(db) == without_roots(&other));
    }

    #[test]
    fn hashes_are_kept_for_a_day_of_blocks() {
        let db = MemBackend::new();
        for height in (20..=ROOTS_KEPT + 100).step_by(20) {
            let tree = Group { hash: [height as u8; 32], rows: height as u64 };
            write(&db, Vec::new(), whole(height, tree)).unwrap();
        }
        let kept = Kept::now(&db).unwrap();
        for (height, there) in [(20, false), (100, false), (120, true), (121, false), (ROOTS_KEPT + 100, true)] {
            let root = kept.root_after(ROOTS_KEPT + 100, height).unwrap();
            assert_eq!(root.is_some(), there, "{height}");
            if let Some(root) = root {
                assert_eq!(root, at(height, Group { hash: [height as u8; 32], rows: height as u64 }));
            }
        }
        assert_eq!(db.len(), 1 + ROOTS_KEPT as usize / 20);
        let listed = kept.heights(ROOTS_KEPT + 100).unwrap();
        assert!(listed.iter().copied().eq((120..=ROOTS_KEPT + 100).step_by(20)));
        // After a long way those that are too old go in several writes, and are not listed.
        assert_eq!(kept.heights(ROOTS_KEPT * 2).unwrap().first(), Some(&(ROOTS_KEPT + 20)));
        // Not of a block that the rows are not of.
        let half = Meta { going: Some((ROOTS_KEPT + 140, [7; 32])), at: at(ROOTS_KEPT + 120, Group::EMPTY) };
        write(&db, Vec::new(), half).unwrap();
        let kept = Kept::now(&db).unwrap();
        assert_eq!((kept.meta(), kept.root_after(ROOTS_KEPT + 120, ROOTS_KEPT + 120)), (Ok(Some(half)), Ok(None)));
    }

    /// To delete a database takes a while. If the node stops meanwhile, what is left
    /// of it is not opened at the next start, but deleted.
    #[test]
    fn a_tree_that_was_being_deleted_is_not_opened() {
        let dir = tempfile::tempdir().unwrap();
        let store = on_disk(dir.path());
        for _ in 0..2 {
            let tree = store.begin().unwrap();
            let rows = (0..100u8).map(|n| RowOp::Leaf([n; 32], Some([n; 32])));
            tree.complete(rows.collect(), at(20, Group::EMPTY)).unwrap();
            store.finish(tree);
            store.close();
            store.put_away().unwrap();
            let commitment = dir.path().join("commitment");
            assert_eq!(std::fs::read_dir(&commitment).unwrap().count(), 1);
            assert!(on_disk(dir.path()).db().is_none());
        }
        // Before the first pass there is nothing to put away.
        std::fs::remove_dir_all(dir.path().join("commitment")).unwrap();
        store.put_away().unwrap();
    }

    /// What is no tree of this format is thrown away with everything beside it.
    #[test]
    fn a_database_of_another_format_is_not_gone_on_with() {
        let mut other = whole(20, Group { hash: EMPTY_ROOT, rows: 0 }).encode();
        assert!(Meta::decode(&other).is_some() && Meta::decode(&other[..other.len() - 1]).is_none());
        other[3] -= 1;
        // The formats 4 and 5 did not say which block 40 a step was on its way to.
        let before = |format: u8, to: i64| {
            [&[0, 0, 0, format][..], &to.to_be_bytes(), &20i64.to_be_bytes(), &[1; 32], &encode(&Group::EMPTY)].concat()
        };
        let [whole_4, half_4, whole_5, half_5] = [before(4, -1), before(4, 40), before(5, -1), before(5, 40)];
        for (key, value) in [
            (META, &other[..]),
            (META, &whole_4),
            (META, &half_4),
            (META, &whole_5),
            (META, &half_5),
            (b"format", &[0, 0, 0, 3]),
            (META, &[]),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let commitment = dir.path().join("commitment");
            std::fs::create_dir_all(commitment.join("db")).unwrap();
            KvProvider::default().open(&commitment.join("db"), "commitment").unwrap().put(key, value).unwrap();
            std::fs::write(commitment.join("aside"), [1]).unwrap();
            let store = on_disk(dir.path());
            assert!(store.db().is_none());
            let beginning = store.begin().unwrap();
            assert_eq!(beginning.db.scan_all(), Ok(Vec::new()));
            assert!(!commitment.join("aside").exists());
        }
    }
}
