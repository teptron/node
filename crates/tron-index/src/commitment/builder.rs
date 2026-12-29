//! Makes the tree and keeps it up with the chain.
//!
//! It goes from one final block whose number divides by [`EVERY`] to another, so
//! that all nodes have the hash of the same blocks, and no change of branch reaches
//! it. A step takes the rows that the blocks since wrote, from what each block wrote
//! over ([`StateSource::undo`]), and the values they had after the block it goes
//! to. Without a tree to go on from, or with one of long ago, there is a pass over
//! the whole state, which is read as of one moment while the node goes on.
//!
//! Nothing here is on the way of a block: the builder is not told of blocks, it
//! looks where the chain is, and what it needs of them lies in the stores anyway.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use tron_chainbase::{comparable_rows, rows_changed_by, KvError, StateRows, UndoStoreId};
use tron_crypto::keccak256;

use crate::commitment::reader::{leaf_path_for, CommitmentReader};
use crate::commitment::state::{Now, StateSource};
use crate::commitment::store::{decode, encode, write, Checkpoint, CommitmentStore, Kept, Meta};
use crate::commitment::tree::{
    of_parts, part_of, plant, update, CommitmentError, Leaf, LeafPath, NodeHash, RowOp, PARTS, PART_LEVEL, STEP,
};

/// The number of the block that the tree is of divides by this.
pub const EVERY: i64 = 20;
/// A day of blocks. To bring a tree up with more of them takes longer than to make
/// it anew.
const MOST_STEPPED: i64 = 28_800;
/// When the tree could not go on from a pass at all, or the pass failed, the next
/// one is begun so many blocks later: an hour of them. It reads the whole state, and
/// may be of as little use on a node that keeps no records.
const FIRST_WAIT: i64 = 1_200;
/// Each time that is so again the wait is twice as long, up to this: a day.
const LONGEST_WAIT: i64 = 28_800;
/// A step takes the written rows in portions of so many bytes.
const AT_ONCE: usize = 64 << 20;
/// What the blocks above the one the tree goes to wrote over is held in memory, so
/// there may not be more of them.
const MOST_ABOVE: i64 = 200;
/// Why there is a pass after a step that was left in the middle.
const BROKEN_OFF: &str = "a step was broken off, and its block is not one it can be ended at now";
/// Rows of the tree written at once.
const PORTION: usize = 250_000;

/// Where the builder is, for whoever asks. The heights are -1 before they are known.
#[derive(Debug)]
pub struct CommitmentProgress {
    pub head: AtomicI64,
    pub last_final: AtomicI64,
    /// The block the tree is of.
    pub height: AtomicI64,
    /// Whether the state is being gone through, and how many rows were read so far.
    pub passing: AtomicBool,
    pub pass_rows: AtomicU64,
    /// Since the node was started: the passes, the steps, the rows these looked at.
    pub passes: AtomicU64,
    pub steps: AtomicU64,
    pub step_rows: AtomicU64,
}
impl Default for CommitmentProgress {
    fn default() -> Self {
        let none = || AtomicI64::new(-1);
        Self {
            head: none(),
            last_final: none(),
            height: none(),
            passing: AtomicBool::default(),
            pass_rows: AtomicU64::default(),
            passes: AtomicU64::default(),
            steps: AtomicU64::default(),
            step_rows: AtomicU64::default(),
        }
    }
}

/// What one call of [`CommitmentBuilder::advance`] came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Advance {
    /// The tree is of the last block it can be of.
    Current,
    /// It went on to this block.
    Stepped(Checkpoint),
    /// It was made anew of the state after this block.
    Passed(Checkpoint),
    /// The state has to be gone through, for this reason, once the node is not busy
    /// catching up.
    PassWanted(&'static str),
    /// So it has, but the last pass was of no use, and the next one is begun when the
    /// last final block is `from`.
    PassLater { why: &'static str, from: i64 },
    /// The state after the last final block cannot be told yet, for this reason.
    NotYet(&'static str),
}

/// The one writer of the tree.
pub struct CommitmentBuilder {
    source: StateSource,
    store: CommitmentStore,
    progress: Arc<CommitmentProgress>,
    /// The node is stopping: what is begun is given up.
    stop: Arc<AtomicBool>,
    /// There was a pass and no step since: another one has to wait.
    passed: bool,
    /// For how many blocks, counted from where it is found that one is wanted.
    wait: i64,
    /// Until which final block, once that is found, and why another is wanted.
    again: Option<(i64, &'static str)>,
    /// [`MOST_STEPPED`] and [`AT_ONCE`].
    most_stepped: i64,
    at_once: usize,
}

impl CommitmentBuilder {
    pub fn new(source: StateSource, store: CommitmentStore, stop: Arc<AtomicBool>) -> Self {
        let (most_stepped, at_once) = (MOST_STEPPED, AT_ONCE);
        let progress = Arc::default();
        Self { source, store, progress, stop, passed: false, wait: FIRST_WAIT, again: None, most_stepped, at_once }
    }
    pub fn reader(&self) -> CommitmentReader {
        CommitmentReader::new(self.store.clone(), self.progress.clone())
    }

    /// One look at the chain, and what it takes to bring the tree up with it.
    /// `calm`: the node is not catching up, so a pass may be begun.
    pub fn advance(&mut self, calm: bool) -> Result<Advance, CommitmentError> {
        let made = self.go(calm);
        if self.progress.passing.swap(false, Relaxed) {
            self.wait = if self.passed { (self.wait * 2).min(LONGEST_WAIT) } else { FIRST_WAIT };
            (self.passed, self.again) = (true, None);
        }
        match &made {
            Ok(Advance::Stepped(_)) => (self.passed, self.again) = (false, None),
            Ok(Advance::PassLater { why, from }) => self.again = Some((*from, why)),
            Err(CommitmentError::Corrupt(_)) => self.store.close(),
            _ => {}
        }
        let height = match &made {
            Ok(Advance::Passed(at) | Advance::Stepped(at)) => Some(at.height),
            Err(CommitmentError::Corrupt(_)) => Some(-1),
            _ => None,
        };
        if let Some(height) = height {
            self.progress.height.store(height, Relaxed);
        }
        made
    }

    fn go(&self, calm: bool) -> Result<Advance, CommitmentError> {
        let now = self.source.now()?;
        let (head, last_final) = now.heights()?;
        self.progress.head.store(head, Relaxed);
        self.progress.last_final.store(last_final, Relaxed);
        let to = last_final.div_euclid(EVERY) * EVERY;
        let tree = match self.meta()? {
            None => Err("there is no tree yet"),
            Some(Meta { at, .. }) if now.block(at.height)? != Some(at.block) => Err("its block is not on this node's chain"),
            Some(meta) => Ok(meta),
        };
        // It is told if it is of a final block of this chain, however far behind.
        let told = tree.ok().filter(|meta| meta.at.height <= last_final);
        self.store.confirm(told.is_some());
        let whole = told.filter(|meta| meta.going.is_none());
        self.progress.height.store(whole.map_or(-1, |meta| meta.at.height), Relaxed);
        if head - to > MOST_ABOVE {
            return Ok(Advance::NotYet("the last final block is far below the head"));
        }
        let why = match tree {
            Err(why) => why,
            Ok(Meta { at, going: None }) if last_final < at.height => {
                return Ok(Advance::NotYet("its block is not final on this node yet"));
            }
            Ok(Meta { at, going: None }) if to <= at.height => return Ok(Advance::Current),
            Ok(Meta { at, going }) => {
                let target = match going {
                    None => Some(to),
                    // Some of the rows are as after that block already. What came and
                    // went again before it is not among them, and no later step would
                    // know of it. So it is this very block or none.
                    Some((height, id)) => {
                        let can_be_told = height <= last_final && head - height <= MOST_ABOVE;
                        (can_be_told && now.block(height)? == Some(id)).then_some(height)
                    }
                };
                match (self.again, target) {
                    // What it lacked does not come back.
                    (Some((from, why)), _) if to < from => why,
                    (_, None) => BROKEN_OFF,
                    (_, Some(target)) => match self.step(&now, at, target)? {
                        Ok(Advance::NotYet(_)) if going.is_some() => BROKEN_OFF,
                        Ok(advance) => return Ok(advance),
                        Err(why) => why,
                    },
                }
            }
        };
        if self.passed {
            let from = self.again.map_or(to + self.wait, |(from, _)| from);
            if to < from {
                return Ok(Advance::PassLater { why, from });
            }
        }
        if !calm {
            return Ok(Advance::PassWanted(why));
        }
        tracing::info!(block = to, reason = why, "state hash: going through the whole state");
        self.pass(now, to)
    }
    fn meta(&self) -> Result<Option<Meta>, CommitmentError> {
        match &*self.store.db() {
            Some(db) => Kept::now(&**db)?.meta(),
            None => Ok(None),
        }
    }
    fn stopping(&self) -> Result<(), CommitmentError> {
        if self.stop.load(Relaxed) { Err(CommitmentError::Stopped) } else { Ok(()) }
    }

    /// From one checkpoint to the block `to`, or why that is not possible.
    fn step(&self, now: &Now<'_>, from: Checkpoint, to: i64) -> Result<Result<Advance, &'static str>, CommitmentError> {
        if to - from.height > self.most_stepped {
            return Ok(Err("it is more than a day behind"));
        }
        let (Ok(state), Some(block)) = (now.after(to)?, now.block(to)?) else {
            return Ok(Ok(Advance::NotYet("it is not known of a block above the last final one what it wrote")));
        };
        let db = self.store.db();
        let db = &**db.as_ref().expect("the tree that is stepped from");
        let (mut at, mut done) = (from, from.height);
        loop {
            let written = now.written(done, to, self.at_once)?;
            // Of the blocks after the first portion too, before anything is written: a
            // tree that is left between two blocks is of no use to anybody.
            let known = match &written {
                Ok((_, last)) if done == from.height => now.is_known(*last, to)?,
                written => written.is_ok(),
            };
            let (Ok((mut written, last)), true) = (written, known) else {
                return Ok(Err("it is not known of every block since what it wrote"));
            };
            done = last;
            if done == to {
                // And all the settings: a node also writes some at its start, beside
                // the blocks, when it is the first of a version that knows them.
                state.for_each(UndoStoreId::DynProps, &mut |key, _| {
                    written.push(((UndoStoreId::DynProps, key.to_vec()), None));
                    Ok(())
                })?;
            }
            let mut changes: BTreeMap<LeafPath, Option<NodeHash>> = BTreeMap::new();
            for (n, ((store, key), before)) in written.into_iter().enumerate() {
                if n % 1024 == 0 {
                    self.stopping()?;
                }
                rows_changed_by(&state, (store, &key), before.as_deref(), &mut |store, key, value| {
                    changes.insert(leaf_path_for(store, key), value.map(keccak256));
                    Ok(())
                })?;
            }
            self.progress.step_rows.fetch_add(changes.len() as u64, Relaxed);

            let mut ops = Vec::new();
            at.tree = update(&Kept::now(db)?, at.tree, &changes.into_iter().collect::<Vec<_>>(), &mut ops)?;
            if done == to {
                at = Checkpoint { height: to, block, tree: at.tree };
                write(db, ops, Meta { going: None, at })?;
                self.progress.steps.fetch_add(1, Relaxed);
                return Ok(Ok(Advance::Stepped(at)));
            }
            write(db, ops, Meta { going: Some((to, block)), at })?;
        }
    }

    /// The tree of the state after block `to`, made of every row of it. It is written in
    /// the order of its keys, the rows first and then the groups level by level. Given
    /// in another order, the database would write it several times over to sort it.
    fn pass(&self, now: Now<'_>, to: i64) -> Result<Advance, CommitmentError> {
        let (Ok(state), Some(block)) = (now.after(to)?, now.block(to)?) else {
            return Ok(Advance::NotYet("it is not known of a block above the last final one what it wrote"));
        };
        self.progress.pass_rows.store(0, Relaxed);
        self.progress.passing.store(true, Relaxed);
        self.progress.height.store(-1, Relaxed);
        let tree = self.store.begin()?;
        let mut rows = Piles::new(&tree.dir, PARTS)?;
        let read = comparable_rows(&state, &mut |store, key, value| {
            if self.progress.pass_rows.fetch_add(1, Relaxed) % 1024 == 0 && self.stop.load(Relaxed) {
                return Err(KvError::Backend("stopped".into()));
            }
            let path = leaf_path_for(store, key);
            rows.put(part_of(&path), &path, &keccak256(value))
        });
        self.stopping()?;
        read?;
        // The node need not keep what is overwritten any longer.
        drop(state);
        drop(now);

        let (mut parts, mut ops) = (Vec::with_capacity(PARTS), Vec::new());
        let (mut groups, mut above) = (Piles::<40>::new(&tree.dir, LEVELS)?, Vec::new());
        for part in 0..PARTS {
            self.stopping()?;
            let mut leaves: Vec<Leaf> = Vec::new();
            for block in rows.take(part) {
                leaves.extend(block?);
            }
            leaves.sort_unstable();
            debug_assert!(leaves.windows(2).all(|two| two[0].0 < two[1].0), "every row once");
            parts.push(plant(PART_LEVEL, &leaves, &mut above));
            groups.put_groups(&mut above)?;
            ops.extend(leaves.into_iter().map(|(path, value)| RowOp::Leaf(path, Some(value))));
            if ops.len() >= PORTION {
                tree.write(ops.drain(..))?;
            }
        }
        drop(rows);
        let at = Checkpoint { height: to, block, tree: of_parts(parts, &mut above) };
        groups.put_groups(&mut above)?;
        for level in 0..LEVELS {
            for block in groups.take(level) {
                self.stopping()?;
                let group = |(prefix, group): (LeafPath, [u8; 40])| {
                    RowOp::Group { level: level * STEP, prefix, group: decode(&group) }
                };
                ops.extend(block?.into_iter().map(group));
                if ops.len() >= PORTION {
                    tree.write(ops.drain(..))?;
                }
            }
        }
        tree.complete(ops, at)?;
        self.store.finish(tree);
        self.progress.passes.fetch_add(1, Relaxed);
        Ok(Advance::Passed(at))
    }
}

/// The levels that groups are kept of.
const LEVELS: usize = 256 / STEP + 1;

/// What is put aside, on several piles in one file: a path, and `LEN` bytes with it.
struct Piles<const LEN: usize> {
    file: File,
    blocks: u64,
    piles: Vec<Pile>,
}
#[derive(Default)]
struct Pile {
    /// What is not in the file yet.
    rest: Vec<u8>,
    /// The blocks of the file that are this pile's.
    blocks: Vec<u64>,
}
/// So many of a pile go to the file at once.
const BLOCK: usize = 256;

impl<const LEN: usize> Piles<LEN> {
    const BYTES: usize = 32 + LEN;

    /// The file has no name: it is gone with the node, however that ends.
    fn new(dir: &Path, piles: usize) -> Result<Self, CommitmentError> {
        let path = dir.join("aside");
        let file = File::options().read(true).write(true).create_new(true).open(&path);
        let file = file.and_then(|file| std::fs::remove_file(&path).map(|()| file)).map_err(failed)?;
        Ok(Self { file, blocks: 0, piles: std::iter::repeat_with(Pile::default).take(piles).collect() })
    }
    fn put(&mut self, pile: usize, path: &LeafPath, with: &[u8; LEN]) -> Result<(), KvError> {
        let pile = &mut self.piles[pile];
        pile.rest.extend_from_slice(path);
        pile.rest.extend_from_slice(with);
        if pile.rest.len() == BLOCK * Self::BYTES {
            self.file.write_all(&pile.rest).map_err(|e| KvError::Backend(format!("rows put aside: {e}")))?;
            pile.rest.clear();
            pile.blocks.push(self.blocks);
            self.blocks += 1;
        }
        Ok(())
    }
    /// A pile block by block, in the order in which it was put there. It is empty
    /// afterwards.
    fn take(&mut self, pile: usize) -> impl Iterator<Item = Result<Vec<(LeafPath, [u8; LEN])>, CommitmentError>> + '_ {
        let Pile { rest, blocks } = std::mem::take(&mut self.piles[pile]);
        let file = &self.file;
        let read = move |block| {
            let mut bytes = vec![0; BLOCK * Self::BYTES];
            file.read_exact_at(&mut bytes, block * (BLOCK * Self::BYTES) as u64).map_err(failed)?;
            Ok(bytes)
        };
        let one = |row: &[u8]| (row[..32].try_into().unwrap(), row[32..].try_into().unwrap());
        let blocks = blocks.into_iter().map(read).chain([Ok(rest)]);
        blocks.map(move |bytes| bytes.map(|bytes: Vec<u8>| bytes.chunks_exact(Self::BYTES).map(one).collect()))
    }
}
impl Piles<40> {
    /// Groups that are to be written, each on the pile of its level.
    fn put_groups(&mut self, ops: &mut Vec<RowOp>) -> Result<(), KvError> {
        ops.drain(..).try_for_each(|op| match op {
            RowOp::Group { level, prefix, group: Some(group) } => self.put(level / STEP, &prefix, &encode(&group)),
            other => unreachable!("a tree made whole has groups alone above its rows: {other:?}"),
        })
    }
}
fn failed(e: std::io::Error) -> CommitmentError {
    CommitmentError::Backend(format!("rows put aside: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::commitment::state::tests::{Node, State};
    use crate::commitment::store::tests::on_disk;
    use crate::commitment::tree::tests::Chance;
    use crate::commitment::tree::Group;

    /// A builder over a node, its tree in a directory of the test's own.
    struct Stand {
        node: Node,
        builder: CommitmentBuilder,
        stop: Arc<AtomicBool>,
        dir: tempfile::TempDir,
    }
    impl Stand {
        fn new() -> Self {
            let (node, dir, stop) = (Node::new(), tempfile::tempdir().unwrap(), Arc::default());
            let builder = CommitmentBuilder::new(node.source(), on_disk(dir.path()), Arc::clone(&stop));
            Self { node, builder, stop, dir }
        }
        /// The node stopped and started again.
        fn restart(&mut self) {
            self.stop.store(false, Relaxed);
            // The database is closed before it is opened again.
            let aside = tempfile::tempdir().unwrap();
            self.builder.store = on_disk(aside.path());
            self.builder = CommitmentBuilder::new(self.node.source(), on_disk(self.dir.path()), self.stop.clone());
        }
        /// Blocks that write some rows of a few, with the final one 19 below the head.
        fn blocks(&mut self, chance: &mut Chance, n: usize) {
            for _ in 0..n {
                some_block(&mut self.node, chance, 0);
                self.node.set_final((self.node.head() - 19).max(0));
            }
        }
        /// The tree a pass over this block's state would make.
        fn expected(&self, height: i64) -> Checkpoint {
            let (state, block) = &self.node.states[height as usize];
            Checkpoint { height, block: *block, tree: tree_of(state) }
        }
    }
    /// A block that writes some rows of a few hundred in several stores: accounts
    /// with balances of issued assets inside among them, and the ring of slots.
    fn some_block(node: &mut Node, chance: &mut Chance, branch: u8) {
        let mut rows: BTreeMap<(u8, Vec<u8>), Option<Vec<u8>>> = BTreeMap::new();
        for _ in 0..chance.below(12) {
            let owner = [[0x41; 20].as_slice(), &[chance.below(40) as u8]].concat();
            let asset = 1_000_001 + chance.below(3);
            let balance = chance.below(3) as i64;
            let (store, key, value) = match chance.below(5) {
                0 => {
                    let account = tron_proto::Account {
                        address: owner.clone(),
                        balance,
                        asset_optimized: chance.below(4) > 0,
                        asset_v2: (0..chance.below(3)).map(|n| ((1_000_001 + n).to_string(), balance)).collect(),
                        ..Default::default()
                    };
                    (UndoStoreId::Accounts, owner, prost::Message::encode_to_vec(&account))
                }
                1 => {
                    let key = [&owner[..], asset.to_string().as_bytes()].concat();
                    (UndoStoreId::AccountAsset, key, balance.to_be_bytes().to_vec())
                }
                2 => (UndoStoreId::DynProps, b"BLOCK_FILLED_SLOTS".to_vec(), chance.hash()[..8].to_vec()),
                3 => (UndoStoreId::DynProps, b"BLOCK_FILLED_SLOTS_INDEX".to_vec(), (balance as i32).to_be_bytes().to_vec()),
                _ => (UndoStoreId::StorageRow, chance.hash()[..1].to_vec(), chance.hash().to_vec()),
            };
            rows.insert((store as u8, key), (chance.below(4) > 0).then_some(value));
        }
        let state = &node.states.last().unwrap().0;
        rows.retain(|row, value| value.is_some() || state.contains_key(row));
        let store = |id: &u8| UndoStoreId::from_u8(*id).unwrap();
        let rows: Vec<_> = rows.iter().map(|((id, key), value)| (store(id), &key[..], value.as_deref())).collect();
        node.block_of(branch, &rows);
    }
    struct Held<'a>(&'a State);
    impl StateRows for Held<'_> {
        fn rows_from<'s>(&'s self, store: UndoStoreId, start: &[u8]) -> tron_chainbase::StoredRows<'s> {
            let rows = self.0.range((store as u8, start.to_vec())..).take_while(move |((id, _), _)| *id == store as u8);
            Box::new(rows.map(|((_, key), value)| Ok((key.clone(), value.clone()))))
        }
        fn get(&self, store: UndoStoreId, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
            Ok(self.0.get(&(store as u8, key.to_vec())).cloned())
        }
        fn for_each(
            &self,
            store: UndoStoreId,
            row: &mut dyn FnMut(&[u8], &[u8]) -> Result<(), KvError>,
        ) -> Result<(), KvError> {
            self.0.iter().filter(|((id, _), _)| *id == store as u8).try_for_each(|((_, key), value)| row(key, value))
        }
    }
    fn tree_of(state: &State) -> Group {
        let mut leaves = Vec::new();
        comparable_rows(&Held(state), &mut |store, key, value| {
            leaves.push((leaf_path_for(store, key), keccak256(value)));
            Ok(())
        })
        .unwrap();
        leaves.sort_unstable();
        plant(0, &leaves, &mut Vec::new())
    }

    /// Whatever the blocks write and however many are gone over at once, the tree is
    /// that of the state after its block.
    #[test]
    fn steps_come_to_what_a_pass_makes() {
        let mut stand = Stand::new();
        let mut chance = Chance::new(4_000_000);
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(0))));
        let mut height = 0;
        for blocks in [1, 18, 20, 1, 7, 20, 40, 3, 100, 20, 0, 260, 25] {
            stand.blocks(&mut chance, blocks);
            // A block or a few in a portion, or all of them.
            stand.builder.at_once = [1, 300, AT_ONCE][blocks % 3];
            let to = (stand.node.head() - 19).max(0) / 20 * 20;
            let expected = if to > height { Advance::Stepped(stand.expected(to)) } else { Advance::Current };
            assert_eq!(stand.builder.advance(false), Ok(expected), "at {}", stand.node.head());
            height = to;
            if blocks == 40 {
                stand.restart();
                assert_eq!(stand.builder.advance(false), Ok(Advance::Current));
                assert_eq!(stand.builder.progress.height.load(Relaxed), height);
            }
        }
        assert!(height >= 480 && stand.node.states[height as usize].0.len() > 100);
        assert_eq!(stand.builder.progress.passes.load(Relaxed), 0, "none since the restart");
        // The hash after an earlier block can still be asked for, if the tree was at it.
        let root = |height| stand.builder.reader().view(|at| at.root_after(height)).unwrap().unwrap();
        for height in [height, height - 20] {
            assert_eq!(root(height), Some(stand.expected(height)));
        }
        assert_eq!((root(height - 40), root(height - 10)), (None, None), "stepped over, and no checkpoint");
    }

    /// Blocks are applied, and the last ones taken back for others, while the state
    /// is gone through: none of it shows.
    #[test]
    fn a_change_of_branch_above_the_final_block_does_not_reach_the_tree() {
        let mut stand = Stand::new();
        let mut chance = Chance::new(5_000_000);
        stand.blocks(&mut chance, 47);
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(20))));
        for branch in 1..30 {
            for _ in 0..chance.below(18) {
                stand.node.unwind();
            }
            while stand.node.head() < 47 + branch {
                some_block(&mut stand.node, &mut chance, branch as u8);
            }
            stand.node.set_final(stand.node.head() - 19);
            let advance = stand.builder.advance(true).unwrap();
            let to = (stand.node.head() - 19) / 20 * 20;
            assert!(advance == Advance::Current || advance == Advance::Stepped(stand.expected(to)), "{advance:?}");
        }
        assert_eq!(stand.builder.progress.height.load(Relaxed), 40);
        assert_eq!(stand.builder.meta().unwrap().unwrap().at, stand.expected(40));
    }

    /// When the tree cannot be gone on with it is made anew, but not while the node
    /// is catching up, and not over and over.
    #[test]
    fn a_pass_is_made_when_there_is_nothing_to_go_on_from() {
        let mut chance = Chance::new(6_000_000);
        let mut stand = Stand::new();
        stand.blocks(&mut chance, 100);
        assert_eq!(stand.builder.advance(false), Ok(Advance::PassWanted("there is no tree yet")));
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(80))));

        // What a block wrote over is not known; the tree of before stays to be read.
        stand.blocks(&mut chance, 20);
        stand.restart();
        let record = stand.node.forget_record(93);
        let wanted = Advance::PassWanted("it is not known of every block since what it wrote");
        assert_eq!(stand.builder.advance(false), Ok(wanted));
        let height = |stand: &Stand| stand.builder.reader().view(|at| Ok(at.at.height)).unwrap();
        assert_eq!(height(&stand), Some(80));
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(100))));

        // With it back again the tree could have been gone on with to the same.
        stand.node.recall_record(93, &record);
        // Not known of a block after the pass either: the next one has to wait.
        stand.node.forget_record(107);
        assert_eq!(stand.builder.advance(true), Ok(Advance::Current));
        stand.blocks(&mut chance, 20);
        let why = "it is not known of every block since what it wrote";
        assert_eq!(stand.builder.advance(true), Ok(Advance::PassLater { why, from: 120 + FIRST_WAIT }));
        assert_eq!(height(&stand), Some(100));
        stand.restart();
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(120))));

        // Not known of one above the final block: it is waited for.
        stand.blocks(&mut chance, 20);
        stand.node.forget_record(150);
        let not_yet = Advance::NotYet("it is not known of a block above the last final one what it wrote");
        assert_eq!(stand.builder.advance(true), Ok(not_yet));
        assert_eq!(height(&stand), Some(120));

        // The node was given another database, whose chain has not that block.
        let mut other = Node::new();
        for _ in 0..130 {
            some_block(&mut other, &mut chance, 7);
        }
        other.set_final(125);
        stand.node = other;
        stand.restart();
        assert_eq!(stand.builder.advance(false), Ok(Advance::PassWanted("its block is not on this node's chain")));
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(120))));

        // No block is final for long.
        for _ in 0..200 {
            stand.node.block(&[]);
        }
        let not_yet = Advance::NotYet("the last final block is far below the head");
        assert_eq!(stand.builder.advance(true), Ok(not_yet));
        // The node was long without its tree.
        stand.node.set_final(320);
        stand.restart();
        stand.builder.most_stepped = 199;
        assert_eq!(stand.builder.advance(false), Ok(Advance::PassWanted("it is more than a day behind")));
        stand.builder.most_stepped = 200;
        assert_eq!(stand.builder.advance(false), Ok(Advance::Stepped(stand.expected(320))));
    }

    /// The block whose tree is told to those who ask, if there is one.
    fn shown(stand: &Stand) -> Option<i64> {
        stand.builder.reader().view(|tree| Ok(tree.at.height)).unwrap()
    }

    /// A height that is none, or two that contradict each other, end the look at the
    /// chain before anything is made of them.
    #[test]
    fn nothing_is_told_by_heights_that_cannot_be_right() {
        use tron_chainbase::dynamic_properties_keys::{LATEST_BLOCK_HEADER_NUMBER as HEAD, LATEST_SOLIDIFIED_BLOCK_NUM as FINAL};
        let mut stand = Stand::new();
        (1..40).for_each(|_| stand.node.block(&[]));
        stand.node.block(&[(UndoStoreId::Witnesses, b"written by the last block", Some(b"1"))]);
        let height = |height: i64| Some(height.to_be_bytes().to_vec());
        let wrong = [
            (Some(vec![40]), height(20)),
            (Some(vec![]), height(20)),
            (Some([&[0][..], &40i64.to_be_bytes()].concat()), height(20)),
            (height(-1), height(20)),
            (None, height(20)),
            (None, height(0)),
            (None, None),
            (height(40), Some(vec![20])),
            (height(40), Some(vec![0; 9])),
            (height(40), height(-20)),
            (height(40), None),
            (height(0), None),
            (height(0), height(0)),
            (height(40), height(41)),
            (height(40), height(60)),
        ];
        let damage = |stand: &Stand, [head, last_final]: [&Option<Vec<u8>>; 2]| {
            stand.node.damage(UndoStoreId::DynProps, HEAD, head.as_deref());
            stand.node.damage(UndoStoreId::DynProps, FINAL, last_final.as_deref());
        };
        let mut told = Vec::new();
        for tree in [None, Some(20)] {
            for (head, last_final) in &wrong {
                damage(&stand, [head, last_final]);
                let advance = stand.builder.advance(true);
                let at = stand.builder.reader().status().unwrap();
                let seen = if tree.is_some() { Some(40) } else { None };
                if !matches!(advance, Err(CommitmentError::Backend(_))) || shown(&stand) != tree || at.head != seen {
                    told.push(format!("{head:?}, {last_final:?}: {advance:?}"));
                }
            }
            assert!(told.is_empty(), "{told:#?}");
            damage(&stand, [&height(40), &height(20)]);
            let expected = if tree.is_none() { Advance::Passed(stand.expected(20)) } else { Advance::Current };
            assert_eq!(stand.builder.advance(true), Ok(expected));
        }

        // A chain that has its genesis block alone may have no heights yet. One with a
        // later block is no such chain, whichever of its blocks the index still has.
        for (head, last_final) in [(None, None), (height(0), None), (None, height(0)), (height(0), height(0))] {
            for left in [None, Some(1), Some(2), Some(3)] {
                let mut stand = Stand::new();
                (0..if left.is_some() { 3 } else { 0 }).for_each(|_| stand.node.block(&[]));
                damage(&stand, [&head, &last_final]);
                for gone in (1..=3i64).filter(|height| Some(*height) != left) {
                    stand.node.damage(UndoStoreId::BlockIndex, &gone.to_be_bytes(), None);
                }
                let advance = stand.builder.advance(true);
                let right = match left {
                    None => matches!(advance, Ok(Advance::Passed(at)) if at.height == 0),
                    Some(_) => matches!(advance, Err(CommitmentError::Backend(_))),
                };
                assert!(right, "{head:?}, {last_final:?}, block {left:?}: {advance:?}");
            }
        }
    }

    /// After a commit that failed the stores have a part of a block, and no record of
    /// it. Nothing is made of them until the next start has ended that block.
    #[test]
    fn stores_that_have_failed_are_not_looked_at() {
        let mut stand = Stand::new();
        (0..60).for_each(|_| stand.node.block(&[]));
        stand.node.set_final(20);
        stand.builder.advance(true).unwrap();
        stand.node.set_final(40);
        stand.builder.source.between_blocks = Box::new(|_| ());
        assert!(matches!(stand.builder.advance(true), Err(CommitmentError::Backend(_))));
        assert_eq!(shown(&stand), Some(20));
        stand.restart();
        assert_eq!(stand.builder.advance(true), Ok(Advance::Stepped(stand.expected(40))));
    }

    /// An id begins with the height of its block. Of another length or another height
    /// it is a damaged row, and not a block that is missing or another one.
    #[test]
    fn nothing_is_told_by_an_id_that_is_not_of_its_height() {
        for tree in [None, Some(20)] {
            for of in [19, 21, 40] {
                let mut stand = Stand::new();
                (0..40).for_each(|_| stand.node.block(&[]));
                stand.node.set_final(20);
                if tree.is_some() {
                    stand.builder.advance(true).unwrap();
                }
                let id = stand.node.states[of].1;
                for id in [&id[..], &id[..31], &[]] {
                    stand.node.damage(UndoStoreId::BlockIndex, &20i64.to_be_bytes(), Some(id));
                    let advance = stand.builder.advance(true);
                    assert!(matches!(advance, Err(CommitmentError::Backend(_))), "{id:?}: {advance:?}");
                    assert_eq!(shown(&stand), tree);
                }
            }
        }
    }

    /// The tree of before a start is told only when its block is found to be a final
    /// one of the chain the node has now.
    #[test]
    fn a_tree_is_told_when_the_chain_has_its_block_and_not_before() {
        let node = |branch: u8, blocks: i64, last_final: i64| {
            let mut node = Node::new();
            (0..blocks).for_each(|_| node.block_of(branch, &[]));
            node.set_final(last_final);
            node
        };
        let far = Advance::NotYet("the last final block is far below the head");
        let foreign = Advance::PassWanted("its block is not on this node's chain");
        let mut told = Vec::new();
        for (what, node_now, advance, then) in [
            ("nothing new", node(0, 60, 40), Advance::Current, Some(40)),
            ("the final block stands still", node(0, 300, 50), far.clone(), Some(40)),
            ("another chain", node(7, 60, 40), foreign.clone(), None),
            ("another chain whose final block stands still", node(7, 300, 50), far.clone(), None),
            ("another chain below the block", node(7, 60, 20), foreign.clone(), None),
            ("a head below the block", node(0, 30, 20), foreign, None),
            ("not final", node(0, 60, 39), Advance::NotYet("its block is not final on this node yet"), None),
            ("not final, and the final block stands still", node(0, 300, 39), far, None),
        ] {
            let mut stand = Stand::new();
            stand.node = node(0, 60, 40);
            stand.restart();
            assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(40))));
            assert_eq!(shown(&stand), Some(40));
            stand.node = node_now;
            stand.restart();
            let before = shown(&stand);
            let advanced = stand.builder.advance(false).unwrap();
            let told_height = stand.builder.progress.height.load(Relaxed);
            let is = (before, advanced, shown(&stand), told_height);
            if is != (None, advance, then, then.unwrap_or(-1)) {
                told.push(format!("{what}: {is:?}"));
            }
            // What was hidden for not being final is told when it is.
            if what == "not final" {
                stand.node.set_final(40);
                assert_eq!((stand.builder.advance(false), shown(&stand)), (Ok(Advance::Current), Some(40)));
            }
        }
        assert!(told.is_empty(), "{told:#?}");
    }

    /// One balance of a token has one hash wherever the account has it, on the way
    /// of a pass and on that of a step, and another balance has another.
    #[test]
    fn a_balance_has_one_hash_wherever_it_lies() {
        const TOKEN: &[u8] = b"1000001";
        let owner = [0x41; 21];
        let key = [&owner[..], TOKEN].concat();
        // An account by its mark and by what is inside it; none for no account.
        type Form = Option<(bool, Option<i64>)>;
        let account = |form: Form| {
            form.map(|(marked, inside)| {
                let mut account =
                    tron_proto::Account { address: owner.to_vec(), asset_optimized: marked, ..Default::default() };
                account.asset_v2.extend(inside.map(|balance| ("1000001".to_string(), balance)));
                prost::Message::encode_to_vec(&account)
            })
        };
        // The forms, the row beside the account, and the balance the chain reads.
        let forms: [(Form, Option<i64>, Option<i64>); 15] = [
            (Some((true, None)), Some(5), Some(5)),
            (Some((true, Some(5))), None, Some(5)),
            (Some((true, Some(5))), Some(9), Some(5)),
            (Some((false, Some(5))), None, Some(5)),
            (Some((false, Some(5))), Some(5), Some(5)),
            (Some((false, Some(5))), Some(9), Some(5)),
            (Some((true, None)), Some(9), Some(9)),
            (Some((false, Some(9))), Some(5), Some(9)),
            (Some((true, None)), None, None),
            (Some((true, None)), Some(0), None),
            (Some((true, Some(0))), Some(5), None),
            (Some((false, None)), None, None),
            (Some((false, None)), Some(5), None),
            (Some((false, Some(0))), Some(5), None),
            (None, Some(5), None),
        ];
        let mut roots: BTreeMap<(bool, Option<i64>), Group> = BTreeMap::new();
        let mut wrong = Vec::new();
        for (form, beside, read) in forms {
            // By a pass, and by a step from each of the forms.
            for from in std::iter::once(None).chain(forms.into_iter().map(Some)) {
                let mut stand = Stand::new();
                let write = |stand: &mut Stand, form: Form, beside: Option<i64>| {
                    let (account, beside) = (account(form), beside.map(i64::to_be_bytes));
                    let state = &stand.node.states.last().unwrap().0;
                    let mut rows = vec![
                        (UndoStoreId::Accounts, &owner[..], account.as_deref()),
                        (UndoStoreId::AccountAsset, &key[..], beside.as_ref().map(|balance| &balance[..])),
                    ];
                    // What stays as it is no block writes.
                    rows.retain(|(store, key, value)| {
                        state.get(&(*store as u8, key.to_vec())).map(|value| &value[..]) != *value
                    });
                    stand.node.block(&rows);
                };
                if let Some((form, beside, _)) = from {
                    write(&mut stand, form, beside);
                }
                while stand.node.head() < 20 {
                    stand.node.block(&[]);
                }
                if from.is_some() {
                    stand.node.set_final(20);
                    stand.builder.advance(true).unwrap();
                }
                write(&mut stand, form, beside);
                while stand.node.head() < 40 {
                    stand.node.block(&[]);
                }
                stand.node.set_final(40);
                let tree = match stand.builder.advance(true).unwrap() {
                    Advance::Passed(at) if from.is_none() => at.tree,
                    Advance::Stepped(at) if from.is_some() => at.tree,
                    other => panic!("{other:?}"),
                };
                let is = stand.builder.reader().view(|tree| {
                    tree.has(UndoStoreId::AccountAsset, &key, read.map(i64::to_be_bytes).as_ref().map(|b| &b[..]))
                });
                let same = *roots.entry((form.is_some(), read)).or_insert(tree) == tree;
                if is != Ok(Some(true)) || !same {
                    wrong.push(format!("{form:?} beside {beside:?} from {from:?}: {is:?}, the same root {same}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{} of them: {:#?}", wrong.len(), &wrong[..wrong.len().min(20)]);
        let different: std::collections::BTreeSet<_> = roots.values().map(|tree| tree.hash).collect();
        assert_eq!((roots.len(), different.len()), (4, 4), "5, 9 and none; no account");
    }

    /// When a pass was of no use, for the next step was not possible either, there is
    /// another after some blocks, and each time after more of them.
    #[test]
    fn a_pass_is_made_again_after_a_while_and_not_over_and_over() {
        // The blocks whose records are not kept, the longest step, and the passes made.
        for (lost, most_stepped, expected) in [
            (41..=41, MOST_STEPPED, vec![40, 1260]),
            (0..=i64::MAX, MOST_STEPPED, vec![40, 1260, 3680]),
            (1..=0, 10, vec![40, 1260, 3680]),
        ] {
            let mut stand = Stand::new();
            stand.builder.most_stepped = most_stepped;
            let (mut passes, mut steps) = (Vec::new(), 0);
            while stand.node.head() < 3_800 {
                stand.node.block(&[]);
                let head = stand.node.head();
                if lost.contains(&head) {
                    stand.node.forget_record(head);
                }
                if head < 40 || head % 20 > 0 {
                    continue;
                }
                stand.node.set_final(head);
                match stand.builder.advance(true) {
                    Ok(Advance::Passed(at)) => passes.push(at.height),
                    Ok(Advance::Stepped(_)) => steps += 1,
                    _ => {}
                }
                let height = if steps > 0 { Some(head) } else { passes.last().copied() };
                assert_eq!(shown(&stand), height, "the last tree is told meanwhile");
            }
            assert_eq!((passes, steps), (expected, if lost == (41..=41) { 127 } else { 0 }), "{lost:?}");
        }
    }

    /// A step that cannot come to its end writes nothing, so the tree is still told.
    #[test]
    fn a_step_in_portions_is_not_begun_when_a_later_block_is_not_known() {
        let mut stand = Stand::new();
        stand.blocks(&mut Chance::new(7_500_000), 60);
        stand.builder.advance(true).unwrap();
        stand.blocks(&mut Chance::new(7_600_000), 60);
        stand.node.forget_record(75);
        stand.builder.at_once = 1;
        assert!(!matches!(stand.builder.advance(false), Ok(Advance::Stepped(_))));
        assert_eq!(shown(&stand), Some(40));
        assert_eq!(stand.builder.meta().unwrap().map(|meta| (meta.going, meta.at)), Some((None, stand.expected(40))));
    }

    /// A node of a new version writes settings it is the first to know into its
    /// database at the start. The tree has them after the next step as after a pass.
    #[test]
    fn a_setting_written_beside_the_blocks_is_in_the_tree() {
        let mut chance = Chance::new(6_500_000);
        let mut stand = Stand::new();
        stand.blocks(&mut chance, 60);
        stand.builder.advance(true).unwrap();
        stand.node.set(b"ALLOW_SOMETHING_NEW", &[0; 8]);
        stand.restart();
        assert_eq!(stand.builder.advance(true), Ok(Advance::Current));
        stand.blocks(&mut chance, 20);
        let Ok(Advance::Stepped(stepped)) = stand.builder.advance(true) else { panic!() };
        let without = stand.expected(60);
        assert_eq!((stepped.height, stepped.tree.rows), (60, without.tree.rows + 1));
        let aside = tempfile::tempdir().unwrap();
        let mut other = CommitmentBuilder::new(stand.node.source(), on_disk(aside.path()), Arc::default());
        assert_eq!(other.advance(true), Ok(Advance::Passed(stepped)));
    }

    /// A tree's database that takes only so many writes more.
    struct Fills {
        db: Arc<dyn tron_chainbase::KvBackend>,
        left: Arc<AtomicI64>,
    }
    impl Fills {
        fn room(&self) -> Result<(), KvError> {
            let is_full = self.left.fetch_sub(1, Relaxed) <= 0;
            if is_full { Err(KvError::Backend("the disk is full".into())) } else { Ok(()) }
        }
    }
    impl tron_chainbase::KvBackend for Fills {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
            self.db.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
            self.room().and_then(|()| self.db.put(key, value))
        }
        fn delete(&self, key: &[u8]) -> Result<(), KvError> {
            self.room().and_then(|()| self.db.delete(key))
        }
        fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), KvError> {
            self.room().and_then(|()| self.db.write_batch(ops))
        }
        fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
            self.db.scan_from(start, limit)
        }
        fn frozen(&self) -> Result<Box<dyn tron_chainbase::Frozen + '_>, KvError> {
            self.db.frozen()
        }
    }
    impl Stand {
        /// The node started again with room for so many writes of its tree.
        fn restart_with_room(&mut self, writes: i64) -> Arc<AtomicI64> {
            self.restart();
            // The database is closed before it is opened again.
            self.builder.store.close();
            let left = Arc::new(AtomicI64::new(writes));
            let (provider, room) = (tron_chainbase::KvProvider::default(), left.clone());
            let store = CommitmentStore::new(self.dir.path().join("commitment"), move |dir| {
                Ok(Arc::new(Fills { db: provider.open(dir, "commitment")?, left: room.clone() }))
            });
            self.builder = CommitmentBuilder::new(self.node.source(), store.unwrap(), self.stop.clone());
            left
        }
    }

    /// A step that is written in portions and broken off in the middle is not read,
    /// and is gone on with from where it stands.
    #[test]
    fn a_step_broken_off_in_the_middle_is_gone_on_with() {
        let mut chance = Chance::new(7_000_000);
        let mut stand = Stand::new();
        stand.blocks(&mut chance, 60);
        stand.builder.advance(true).unwrap();
        let from = stand.expected(40);
        stand.blocks(&mut chance, 60);
        // Each block a portion of its own, and room for some of them.
        stand.restart_with_room(30);
        stand.builder.at_once = 1;
        assert!(matches!(stand.builder.advance(false), Err(CommitmentError::Backend(_))));
        let meta = stand.builder.meta().unwrap().unwrap();
        assert_eq!((meta.going, meta.at.height, meta.at.block), (Some((100, stand.node.states[100].1)), from.height, from.block));
        assert!(meta.at.tree != from.tree);
        assert_eq!(shown(&stand), None, "of no block");
        stand.restart();
        // The last blocks of before were lost with the power: not to an earlier one.
        stand.node.set_final(99);
        assert_eq!(stand.builder.advance(false), Ok(Advance::PassWanted(BROKEN_OFF)));
        assert_eq!((shown(&stand), stand.builder.progress.height.load(Relaxed)), (None, -1));
        stand.node.set_final(101);
        assert_eq!(stand.builder.advance(true), Ok(Advance::Stepped(stand.expected(100))));
        assert_eq!(shown(&stand), Some(100));
    }

    /// The rows of a step that was broken off are as after the block it went to, and
    /// what came and went on the way there is known of no other block. So it is ended
    /// at that block, or there is a pass.
    #[test]
    fn a_step_broken_off_is_ended_at_its_own_block_or_not_at_all() {
        let account = |balance: Option<i64>| {
            let mut account = tron_proto::Account { address: vec![0x41; 21], ..Default::default() };
            account.asset_v2.extend(balance.map(|balance| ("1000001".to_string(), balance)));
            prost::Message::encode_to_vec(&account)
        };
        // A chain that has a balance from block 21 to 40 only.
        let chain = |branch: u8, blocks: i64, last_final: i64| {
            let mut node = Node::new();
            for height in 1..=blocks {
                let row = account(if height == 21 && branch == 1 { Some(7) } else { None });
                let written = [(UndoStoreId::Accounts, &[0x41; 21][..], Some(&row[..]))];
                node.block_of(if height > 20 { branch } else { 0 }, if [21, 41].contains(&height) { &written } else { &[] });
            }
            node.set_final(last_final);
            node
        };
        let mut wrong = Vec::new();
        for (what, node, lost, expected) in [
            ("the same block", chain(1, 40, 40), None, vec![("step", 40)]),
            ("later blocks", chain(1, 60, 60), None, vec![("step", 40), ("step", 60)]),
            ("the most blocks above it", chain(1, 240, 240), None, vec![("step", 40), ("step", 240)]),
            ("too many above it", chain(1, 241, 241), None, vec![("pass", 240)]),
            ("another chain", chain(2, 40, 40), None, vec![("pass", 40)]),
            ("another chain, later", chain(2, 60, 60), None, vec![("pass", 60)]),
            ("its block is gone", chain(1, 39, 39), None, vec![("pass", 20)]),
            ("its block is not final", chain(1, 59, 39), None, vec![("pass", 20)]),
            ("a record on the way is lost", chain(1, 60, 60), Some(30), vec![("pass", 60)]),
            ("a record above it is lost", chain(1, 60, 60), Some(45), vec![("pass", 60)]),
        ] {
            let mut stand = Stand::new();
            stand.node = chain(1, 40, 20);
            stand.restart();
            assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(20))));
            stand.node.set_final(40);
            stand.restart_with_room(1);
            stand.builder.at_once = 1;
            assert!(matches!(stand.builder.advance(false), Err(CommitmentError::Backend(_))));
            assert_eq!(shown(&stand), None);

            stand.node = node;
            lost.map(|height| stand.node.forget_record(height));
            stand.restart();
            let mut made = Vec::new();
            loop {
                assert!(!made.is_empty() || shown(&stand).is_none(), "{what}: told before it is whole");
                let (how, at) = match stand.builder.advance(true).unwrap() {
                    Advance::Stepped(at) => ("step", at),
                    Advance::Passed(at) => ("pass", at),
                    Advance::Current => break,
                    other => {
                        wrong.push(format!("{what}: {other:?}"));
                        break;
                    }
                };
                made.push((how, at.height));
                if at != stand.expected(at.height) || shown(&stand) != Some(at.height) {
                    wrong.push(format!("{what}: another hash than that of the state after block {}", at.height));
                }
            }
            if made != expected {
                wrong.push(format!("{what}: {made:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Wherever steps are broken off and however far the chain is by then, every
    /// hash is that of the state after its block.
    #[test]
    fn no_hash_shows_that_a_step_was_broken_off() {
        let mut chance = Chance::new(7_700_000);
        let mut stand = Stand::new();
        stand.blocks(&mut chance, 40);
        stand.builder.advance(true).unwrap();
        let mut broken = 0;
        for round in 0..60 {
            let blocks = 20 + chance.below(60);
            stand.blocks(&mut chance, blocks);
            stand.restart_with_room(chance.below(50) as i64);
            stand.builder.at_once = [1, 300][round % 2];
            broken += usize::from(stand.builder.advance(false).is_err() && shown(&stand).is_none());
            let blocks = chance.below(50);
            stand.blocks(&mut chance, blocks);
            stand.restart();
            loop {
                match stand.builder.advance(true).unwrap() {
                    Advance::Stepped(at) => assert_eq!(at, stand.expected(at.height), "round {round}"),
                    Advance::Current => break,
                    other => panic!("round {round}: {other:?}"),
                }
            }
            let last = stand.builder.reader().view(|tree| Ok(tree.at)).unwrap().unwrap();
            assert_eq!(last, stand.expected((stand.node.head() - 19) / 20 * 20));
        }
        assert!(broken > 20, "{broken}");
    }

    /// Nor is a pass that fails begun again at once, or one after which the tree
    /// turned out to be broken.
    #[test]
    fn a_pass_that_failed_is_not_made_over_and_over() {
        let mut stand = Stand::new();
        (0..60).for_each(|_| stand.node.block(&[]));
        stand.node.set_final(40);
        let room = stand.restart_with_room(0);
        assert!(matches!(stand.builder.advance(true), Err(CommitmentError::Backend(_))));
        let later = |from| Ok(Advance::PassLater { why: "there is no tree yet", from });
        assert_eq!(stand.builder.advance(true), later(40 + FIRST_WAIT));
        (0..FIRST_WAIT - 1).for_each(|_| stand.node.block(&[]));
        stand.node.set_final(39 + FIRST_WAIT);
        assert_eq!(stand.builder.advance(true), later(40 + FIRST_WAIT));
        stand.node.set_final(40 + FIRST_WAIT);
        room.store(1_000, Relaxed);
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(40 + FIRST_WAIT))));

        stand.builder.store.close();
        assert_eq!(stand.builder.advance(true), later(40 + 3 * FIRST_WAIT));
    }

    /// A stop in the middle leaves nothing that would be taken for a tree, and one
    /// that is broken on disk is made anew.
    #[test]
    fn a_pass_broken_off_is_begun_anew() {
        let mut chance = Chance::new(8_000_000);
        let mut stand = Stand::new();
        stand.blocks(&mut chance, 60);
        stand.stop.store(true, Relaxed);
        assert_eq!(stand.builder.advance(true), Err(CommitmentError::Stopped));
        assert_eq!(stand.builder.reader().view(|at| Ok(at.at)), Ok(None));
        stand.restart();
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(40))));
        assert_eq!(std::fs::read_dir(stand.dir.path().join("commitment")).unwrap().count(), 1, "the database alone");

        stand.blocks(&mut chance, 20);
        assert_eq!(stand.builder.advance(true), Ok(Advance::Stepped(stand.expected(60))));
        let rows = stand.expected(60).tree.rows;
        let wrong = Checkpoint { tree: Group { hash: [1; 32], rows: rows + 1 }, ..stand.expected(60) };
        write(&**stand.builder.store.db().as_ref().unwrap(), Vec::new(), Meta { going: None, at: wrong }).unwrap();
        stand.blocks(&mut chance, 20);
        assert!(matches!(stand.builder.advance(true), Err(CommitmentError::Corrupt(_))));
        assert_eq!(stand.builder.reader().view(|at| Ok(at.at)), Ok(None));
        assert_eq!(stand.builder.advance(true), Ok(Advance::Passed(stand.expected(80))));
    }

    #[test]
    fn what_is_put_aside_comes_back_by_its_pile() {
        let dir = tempfile::tempdir().unwrap();
        let mut piles = Piles::new(dir.path(), 70).unwrap();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "it has no name");
        let mut chance = Chance::new(9_000_000);
        let mut expected = vec![Vec::new(); 70];
        for n in 0..5_000 {
            // Most of them on three of the piles, over several blocks of the file.
            let pile = if n % 10 > 0 { [0, 40, 69][n % 3] } else { chance.below(70) };
            let row: (LeafPath, [u8; 40]) = (chance.hash(), [chance.below(256) as u8; 40]);
            piles.put(pile, &row.0, &row.1).unwrap();
            expected[pile].push(row);
        }
        assert!(piles.blocks > 10);
        for (pile, expected) in expected.into_iter().enumerate().rev() {
            assert_eq!(piles.take(pile).collect::<Result<Vec<_>, _>>().unwrap().concat(), expected);
            assert_eq!(piles.take(pile).flat_map(Result::unwrap).count(), 0, "only once");
        }
    }

    /// The database gets what a pass makes in the order of the keys, first all rows and
    /// then the groups, so it has nothing to sort.
    #[test]
    fn a_pass_writes_in_the_order_of_the_keys() {
        use tron_chainbase::{Frozen, KvBackend, MemBackend};
        #[derive(Default)]
        struct Noted {
            rows: MemBackend,
            keys: std::sync::Mutex<Vec<Vec<u8>>>,
        }
        impl KvBackend for Noted {
            fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
                self.rows.get(key)
            }
            fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
                self.keys.lock().unwrap().push(key.to_vec());
                self.rows.put(key, value)
            }
            fn delete(&self, key: &[u8]) -> Result<(), KvError> {
                self.rows.delete(key)
            }
            fn frozen(&self) -> Result<Box<dyn Frozen + '_>, KvError> {
                self.rows.frozen()
            }
        }
        let mut node = Node::new();
        // In few parts, so that these have groups below them.
        let rows: Vec<_> = (0..200_000u32).map(|n| n.to_be_bytes()).collect();
        let part = |key: &[u8]| part_of(&leaf_path_for(UndoStoreId::StorageRow, key));
        let rows: Vec<_> = rows.iter().filter(|key| part(&key[..]) % 64 < 2).map(|key| &key[..]).collect();
        let value = Chance::new(10_000_000).hash();
        node.block(&rows.iter().map(|key| (UndoStoreId::StorageRow, *key, Some(&value[..]))).collect::<Vec<_>>());
        (2..=20).for_each(|_| node.block(&[]));
        node.set_final(20);

        let (dir, noted) = (tempfile::tempdir().unwrap(), Arc::new(Noted::default()));
        let db = noted.clone();
        let store = CommitmentStore::new(dir.path().join("commitment"), move |_| Ok(db.clone())).unwrap();
        let mut builder = CommitmentBuilder::new(node.source(), store, Arc::default());
        assert_eq!(builder.advance(true), Ok(Advance::Passed(Checkpoint {
            height: 20,
            block: node.states[20].1,
            tree: tree_of(&node.states[20].0),
        })));
        let keys = noted.keys.lock().unwrap();
        let kinds: Vec<u8> = keys.chunk_by(|a, b| a[0] == b[0]).map(|same| same[0][0]).collect();
        assert_eq!(kinds, [3, 2, 0, 1], "rows, groups, and what makes a tree of them");
        assert!(keys.chunk_by(|a, b| a[0] == b[0]).all(|same| same.is_sorted()));
        let levels: std::collections::BTreeSet<u8> = keys.iter().filter(|key| key[0] == 2).map(|key| key[1]).collect();
        assert!(levels.len() > 3, "{levels:?}");
    }
}
