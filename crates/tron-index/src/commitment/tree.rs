//! The tree over the rows of the state, and its hash.
//!
//! A row stands at its path, 256 bits that follow from its key. The tree splits
//! the rows by the first bit of their paths, each half by the second, and so on
//! until a row is alone:
//!
//! ```text
//! no row      32 zero bytes
//! one row     keccak256(0x00 ‖ path ‖ value hash)      at whatever height it is alone
//! more rows   keccak256(0x01 ‖ left half ‖ right half)
//! ```
//!
//! So the hash follows from the rows alone and never from the way they came.
//! With 200 million rows one is alone some 28 levels down.
//!
//! **What is kept.** The rows, and of the inner hashes one level in four: a group
//! of more than [`FEW`] rows keeps the hash and the number of rows of each of the
//! up to sixteen groups four levels below it. A group of [`FEW`] rows or less
//! keeps nothing, for its rows lie side by side and are read at once. A changed
//! row costs one read for each of these steps (six or seven of them in a tree of
//! 200 million rows, and the upper ones are the same for all rows of a block),
//! one for the rows of the last group, and as many writes.

use tron_crypto::keccak256;

/// A keccak256 digest: of a value, of a row, of an inner node.
pub type NodeHash = [u8; 32];
/// Where a row stands: `keccak256(store ‖ key)`.
pub type LeafPath = [u8; 32];
/// A row in the tree: its path and the hash of its value.
pub type Leaf = (LeafPath, NodeHash);

/// The hash of a tree without rows, and of every half without rows.
pub const EMPTY_ROOT: NodeHash = [0; 32];

/// Levels between two that are kept.
pub const STEP: usize = 4;
/// Groups below a group, [`STEP`] levels further down.
pub const FAN: usize = 1 << STEP;
/// A group of so many rows is worked out from them.
pub const FEW: u64 = 32;

/// A whole tree is made in so many parts, by the first [`PART_LEVEL`] bits: in a
/// tree of a billion rows one has 16 MB of them.
pub const PARTS: usize = 1 << PART_LEVEL;
pub const PART_LEVEL: usize = 12;

/// What went wrong with the tree, its database or its builder.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum CommitmentError {
    /// Reading or writing failed.
    #[error("state hash: {0}")]
    Backend(String),
    /// What is on disk does not fit together.
    #[error("state hash: its database is broken: {0}")]
    Corrupt(String),
    /// The node is stopping.
    #[error("state hash: stopped")]
    Stopped,
}
impl From<tron_chainbase::KvError> for CommitmentError {
    fn from(e: tron_chainbase::KvError) -> Self {
        Self::Backend(e.to_string())
    }
}

pub fn hash_leaf(path: &LeafPath, value_hash: &NodeHash) -> NodeHash {
    hash_of(0, path, value_hash)
}
pub fn hash_node(left: &NodeHash, right: &NodeHash) -> NodeHash {
    hash_of(1, left, right)
}
fn hash_of(kind: u8, a: &[u8; 32], b: &[u8; 32]) -> NodeHash {
    let mut bytes = [0u8; 65];
    bytes[0] = kind;
    bytes[1..33].copy_from_slice(a);
    bytes[33..].copy_from_slice(b);
    keccak256(&bytes)
}

/// Bit `level` of a path, the highest first: `true` is the right half.
#[inline]
pub fn path_bit(path: &LeafPath, level: usize) -> bool {
    path[level / 8] >> (7 - level % 8) & 1 == 1
}
/// The first `level` bits of a path, the rest zero.
pub fn mask_prefix(path: &LeafPath, level: usize) -> LeafPath {
    let mut out = [0u8; 32];
    let whole = level / 8;
    out[..whole].copy_from_slice(&path[..whole]);
    if level % 8 > 0 {
        out[whole] = path[whole] & !(0xff >> (level % 8));
    }
    out
}
/// Which of the [`PARTS`] a path is in.
#[inline]
pub fn part_of(path: &LeafPath) -> usize {
    usize::from(path[0]) << 4 | usize::from(path[1] >> 4)
}
/// Which of the groups below a group at `level` a path goes to.
#[inline]
fn branch(path: &LeafPath, level: usize) -> usize {
    let byte = path[level / 8];
    usize::from(if level % 8 == 0 { byte >> 4 } else { byte & 15 })
}
/// The prefix of group number `branch` below the group of `prefix` at `level`.
fn below(prefix: &LeafPath, level: usize, branch: usize) -> LeafPath {
    let mut out = mask_prefix(prefix, level);
    out[level / 8] |= (branch as u8) << if level % 8 == 0 { 4 } else { 0 };
    out
}

/// Some rows as a part of the tree: their hash and how many there are.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Group {
    pub hash: NodeHash,
    pub rows: u64,
}
impl Group {
    pub const EMPTY: Self = Self { hash: EMPTY_ROOT, rows: 0 };

    /// Two halves as one. A row that is alone stands as it is.
    fn join(left: Self, right: Self) -> Self {
        match (left.rows, right.rows) {
            (0, 0) | (1, 0) => left,
            (0, 1) => right,
            (a, b) => Self { hash: hash_node(&left.hash, &right.hash), rows: a + b },
        }
    }
    /// Neighbouring groups of one level as one; their number is a power of two.
    fn join_all(groups: &[Self]) -> Self {
        match groups {
            [one] => *one,
            _ if groups.iter().all(|g| g.rows == 0) => Self::EMPTY,
            _ => {
                let (left, right) = groups.split_at(groups.len() / 2);
                Self::join(Self::join_all(left), Self::join_all(right))
            }
        }
    }
    /// All the rows under one prefix of `level` bits, in order.
    fn of(level: usize, leaves: &[Leaf]) -> Self {
        match leaves {
            [] => Self::EMPTY,
            [(path, value)] => Self { hash: hash_leaf(path, value), rows: 1 },
            _ => {
                let (left, right) = halves(level, leaves);
                Self::join(Self::of(level + 1, left), Self::of(level + 1, right))
            }
        }
    }
}
fn halves(level: usize, leaves: &[Leaf]) -> (&[Leaf], &[Leaf]) {
    leaves.split_at(leaves.partition_point(|(path, _)| !path_bit(path, level)))
}

/// The tree as it is kept.
pub trait Rows {
    /// The groups [`STEP`] levels below the group of `prefix` at `level`, one that
    /// has more than [`FEW`] rows.
    fn groups_below(&self, level: usize, prefix: &LeafPath) -> Result<[Group; FAN], CommitmentError>;
    /// The rows under the first `level` bits of `prefix`, in order, `limit` at most.
    fn leaves(&self, level: usize, prefix: &LeafPath, limit: usize) -> Result<Vec<Leaf>, CommitmentError>;
}

/// A row of the tree to be written, or to be deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowOp {
    Leaf(LeafPath, Option<NodeHash>),
    Group { level: usize, prefix: LeafPath, group: Option<Group> },
}

/// All rows of a small group, or an error if there are not as many as it says.
fn few(rows: &impl Rows, level: usize, prefix: &LeafPath, group: Group) -> Result<Vec<Leaf>, CommitmentError> {
    if group.rows == 0 {
        return Ok(Vec::new());
    }
    let leaves = rows.leaves(level, prefix, FEW as usize + 1)?;
    if leaves.len() as u64 != group.rows {
        return Err(CommitmentError::Corrupt(format!("{} rows in a group of {}", leaves.len(), group.rows)));
    }
    Ok(leaves)
}
/// The groups below one of more than [`FEW`] rows, or an error if they have not
/// as many together.
fn many(rows: &impl Rows, level: usize, prefix: &LeafPath, group: Group) -> Result<[Group; FAN], CommitmentError> {
    let groups = rows.groups_below(level, prefix)?;
    match groups.iter().map(|g| g.rows).sum::<u64>() {
        sum if sum == group.rows => Ok(groups),
        sum => Err(CommitmentError::Corrupt(format!("{sum} rows in the groups below one of {}", group.rows))),
    }
}

/// The tree after `changes`, `None` taking a row away; what has to be written for
/// it goes to `ops`, in the order in which it has to be done. The changes are in
/// the order of their paths, one for a path.
pub fn update(
    rows: &impl Rows,
    root: Group,
    changes: &[(LeafPath, Option<NodeHash>)],
    ops: &mut Vec<RowOp>,
) -> Result<Group, CommitmentError> {
    debug_assert!(changes.windows(2).all(|two| two[0].0 < two[1].0), "changes in order, one for a path");
    update_group(rows, 0, &EMPTY_ROOT, root, changes, ops)
}
fn update_group(
    rows: &impl Rows,
    level: usize,
    prefix: &LeafPath,
    group: Group,
    changes: &[(LeafPath, Option<NodeHash>)],
    ops: &mut Vec<RowOp>,
) -> Result<Group, CommitmentError> {
    if changes.is_empty() {
        return Ok(group);
    }
    if group.rows <= FEW {
        let leaves = changed(&few(rows, level, prefix, group)?, changes, ops);
        return Ok(plant(level, &leaves, ops));
    }
    let mut groups = many(rows, level, prefix, group)?;
    let mut rest = changes;
    for (n, one) in groups.iter_mut().enumerate() {
        let (mine, others) = rest.split_at(rest.partition_point(|(path, _)| branch(path, level) == n));
        rest = others;
        let at = below(prefix, level, n);
        let now = update_group(rows, level + STEP, &at, *one, mine, ops)?;
        if now != *one {
            ops.push(RowOp::Group { level: level + STEP, prefix: at, group: (now.rows > 0).then_some(now) });
            *one = now;
        }
    }
    let now = Group::join_all(&groups);
    if now.rows <= FEW {
        for (n, _) in groups.iter().enumerate().filter(|(_, one)| one.rows > 0) {
            ops.push(RowOp::Group { level: level + STEP, prefix: below(prefix, level, n), group: None });
        }
    }
    Ok(now)
}
/// Rows with changes, both in order, put together; what differs goes to `ops`.
fn changed(leaves: &[Leaf], changes: &[(LeafPath, Option<NodeHash>)], ops: &mut Vec<RowOp>) -> Vec<Leaf> {
    let mut out = Vec::with_capacity(leaves.len() + changes.len());
    let mut rest = leaves;
    for (path, value) in changes {
        let (before, after) = rest.split_at(rest.partition_point(|(at, _)| at < path));
        out.extend_from_slice(before);
        let (old, after) = match after {
            [(at, old), more @ ..] if at == path => (Some(*old), more),
            _ => (None, after),
        };
        rest = after;
        if *value != old {
            ops.push(RowOp::Leaf(*path, *value));
        }
        out.extend(value.map(|value| (*path, value)));
    }
    out.extend_from_slice(rest);
    out
}
/// The group of these rows, all there are under their first `level` bits; the
/// groups that have to be kept below it go to `ops`.
pub fn plant(level: usize, leaves: &[Leaf], ops: &mut Vec<RowOp>) -> Group {
    if leaves.len() as u64 <= FEW {
        return Group::of(level, leaves);
    }
    let mut groups = [Group::EMPTY; FAN];
    let mut rest = leaves;
    for (n, one) in groups.iter_mut().enumerate() {
        let (mine, others) = rest.split_at(rest.partition_point(|(path, _)| branch(path, level) == n));
        rest = others;
        if let Some((path, _)) = mine.first() {
            *one = plant(level + STEP, mine, ops);
            ops.push(RowOp::Group { level: level + STEP, prefix: mask_prefix(path, level + STEP), group: Some(*one) });
        }
    }
    Group::join_all(&groups)
}
/// The whole tree of its [`PARTS`], each planted at [`PART_LEVEL`]; the groups
/// that have to be kept above them, and they themselves, go to `ops`.
pub fn of_parts(parts: Vec<Group>, ops: &mut Vec<RowOp>) -> Group {
    assert_eq!(parts.len(), PARTS);
    let mut groups = parts;
    for level in (0..PART_LEVEL).step_by(STEP).rev() {
        let above = groups.chunks(FAN).enumerate().map(|(number, groups)| {
            let one = Group::join_all(groups);
            if one.rows > FEW {
                for (n, group) in groups.iter().enumerate().filter(|(_, group)| group.rows > 0) {
                    let mut prefix = [0u8; 32];
                    prefix[..2].copy_from_slice(&(((number * FAN + n) << (16 - level - STEP)) as u16).to_be_bytes());
                    ops.push(RowOp::Group { level: level + STEP, prefix, group: Some(*group) });
                }
            }
            one
        });
        groups = above.collect();
    }
    groups[0]
}

/// What stands where the way of a path ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum End {
    /// The row itself: the hash of its value.
    Row(NodeHash),
    /// Another row, alone there. So there is none at the path.
    Other(Leaf),
    /// Nothing.
    Nothing,
}
/// That a row is in the tree, or that it is not.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proof {
    pub path: LeafPath,
    pub end: End,
    /// The other half at every level, from the root down to the end.
    pub siblings: Vec<NodeHash>,
}
impl Proof {
    /// The hash of the tree the proof speaks of, which has to be the one it is held
    /// against. `None` if it says nothing of its path: the row it ends at belongs
    /// elsewhere.
    pub fn root(&self) -> Option<NodeHash> {
        let depth = self.siblings.len();
        let end = match &self.end {
            End::Row(value) if depth <= 256 => hash_leaf(&self.path, value),
            End::Nothing if depth <= 256 => EMPTY_ROOT,
            End::Other((at, value))
                if depth < 256 && *at != self.path && mask_prefix(at, depth) == mask_prefix(&self.path, depth) =>
            {
                hash_leaf(at, value)
            }
            _ => return None,
        };
        let up = |hash, (level, other): (usize, &NodeHash)| match path_bit(&self.path, level) {
            true => hash_node(other, &hash),
            false => hash_node(&hash, other),
        };
        Some(self.siblings.iter().enumerate().rev().fold(end, up))
    }
}

/// The proof for `path` in the tree of `root`.
pub fn prove(rows: &impl Rows, root: Group, path: &LeafPath) -> Result<Proof, CommitmentError> {
    let mut siblings = Vec::new();
    let (mut level, mut here) = (0, root);
    // The groups of the next kept level that make up `here`.
    let mut groups = Vec::new();
    while here.rows > FEW {
        if level % STEP == 0 {
            groups = many(rows, level, path, here)?.to_vec();
        }
        let right = groups.split_off(groups.len() / 2);
        let (mine, other) = if path_bit(path, level) { (right, groups) } else { (groups, right) };
        siblings.push(Group::join_all(&other).hash);
        here = Group::join_all(&mine);
        groups = mine;
        level += 1;
    }
    let leaves = few(rows, level, path, here)?;
    let mut leaves = &leaves[..];
    while leaves.len() > 1 {
        let (left, right) = halves(level, leaves);
        let (mine, other) = if path_bit(path, level) { (right, left) } else { (left, right) };
        siblings.push(Group::of(level + 1, other).hash);
        leaves = mine;
        level += 1;
    }
    let end = match leaves {
        [] => End::Nothing,
        [(at, value)] if at == path => End::Row(*value),
        [other, ..] => End::Other(*other),
    };
    Ok(Proof { path: *path, end, siblings })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// The tree as it is kept, in memory.
    #[derive(Default, Clone, Debug, PartialEq)]
    pub(crate) struct Held {
        pub(crate) leaves: BTreeMap<LeafPath, NodeHash>,
        pub(crate) groups: BTreeMap<(usize, LeafPath), Group>,
    }
    impl Held {
        fn take(&mut self, ops: Vec<RowOp>) {
            for op in ops {
                match op {
                    RowOp::Leaf(path, Some(value)) => drop(self.leaves.insert(path, value)),
                    RowOp::Leaf(path, None) => assert!(self.leaves.remove(&path).is_some(), "only what is there"),
                    RowOp::Group { level, prefix, group: Some(group) } => {
                        assert!(group.rows > 0 && prefix == mask_prefix(&prefix, level) && level % STEP == 0);
                        self.groups.insert((level, prefix), group);
                    }
                    RowOp::Group { level, prefix, group: None } => {
                        assert!(self.groups.remove(&(level, prefix)).is_some(), "only what is there");
                    }
                }
            }
        }
        /// The tree of these rows, made whole in its parts.
        fn of(leaves: &BTreeMap<LeafPath, NodeHash>) -> (Self, Group) {
            let mut parts = vec![Vec::new(); PARTS];
            for (path, value) in leaves {
                parts[part_of(path)].push((*path, *value));
            }
            let mut ops = Vec::new();
            let parts = parts.iter().map(|leaves| plant(PART_LEVEL, leaves, &mut ops)).collect();
            let root = of_parts(parts, &mut ops);
            let mut tree = Self { leaves: leaves.clone(), ..Self::default() };
            tree.take(ops);
            (tree, root)
        }
    }
    impl Rows for Held {
        fn groups_below(&self, level: usize, prefix: &LeafPath) -> Result<[Group; FAN], CommitmentError> {
            Ok(std::array::from_fn(|n| {
                self.groups.get(&(level + STEP, below(prefix, level, n))).copied().unwrap_or(Group::EMPTY)
            }))
        }
        fn leaves(&self, level: usize, prefix: &LeafPath, limit: usize) -> Result<Vec<Leaf>, CommitmentError> {
            let from = mask_prefix(prefix, level);
            let under = |(path, _): &(&LeafPath, &NodeHash)| mask_prefix(path, level) == from;
            Ok(self.leaves.range(from..).take_while(under).take(limit).map(|(p, v)| (*p, *v)).collect())
        }
    }

    /// The hash as the module's first lines say it, and nothing more.
    fn by_definition(level: usize, rows: &[Leaf]) -> NodeHash {
        match rows {
            [] => [0; 32],
            [(path, value)] => keccak256(&[&[0][..], path, value].concat()),
            _ => {
                let half = |right| {
                    let rows: Vec<Leaf> = rows.iter().copied().filter(|(path, _)| path_bit(path, level) == right).collect();
                    by_definition(level + 1, &rows)
                };
                keccak256(&[&[1][..], &half(false), &half(true)].concat())
            }
        }
    }

    /// Numbers that look like chance and are the same every time.
    pub(crate) struct Chance(u64);
    impl Chance {
        pub(crate) fn new(from: u64) -> Self {
            Self(from)
        }
        pub(crate) fn hash(&mut self) -> [u8; 32] {
            self.0 += 1;
            keccak256(&self.0.to_be_bytes())
        }
        pub(crate) fn below(&mut self, n: usize) -> usize {
            u64::from_be_bytes(self.hash()[..8].try_into().unwrap()) as usize % n
        }
        /// A path of its own, or one that goes with `other` for a while and then
        /// the other way.
        fn path(&mut self, other: Option<&LeafPath>) -> LeafPath {
            let own = self.hash();
            let Some(other) = other else { return own };
            let level = self.below(256);
            let mut path = mask_prefix(other, level);
            for bit in level..256 {
                let one = if bit == level { !path_bit(other, bit) } else { path_bit(&own, bit) };
                path[bit / 8] |= u8::from(one) << (7 - bit % 8);
            }
            path
        }
    }

    /// Whatever is changed, the hash is the one of the definition, and what is kept
    /// is what a tree made anew of the same rows keeps.
    #[test]
    fn the_hash_follows_from_the_rows_alone() {
        let mut chance = Chance::new(0);
        for size in [1, 2, 5, 31, 32, 33, 60, 400, 3000] {
            let (mut tree, mut root) = (Held::default(), Group::EMPTY);
            for round in 0..12 {
                let mut changes = BTreeMap::new();
                for _ in 0..chance.below(size) + 1 {
                    let some = (!tree.leaves.is_empty())
                        .then(|| *tree.leaves.keys().nth(chance.below(tree.leaves.len())).unwrap());
                    // Rounds in which rows are rather added, and such in which they rather go.
                    let (path, value) = match (chance.below(6), some) {
                        (0, Some(path)) => (path, Some(chance.hash())),
                        (1, Some(path)) => (path, tree.leaves.get(&path).copied()),
                        (2, _) => (chance.hash(), None),
                        (n, Some(path)) if round % 4 > 1 && n < 6 => (path, None),
                        (3, other) => (chance.path(other.as_ref()), Some(chance.hash())),
                        _ => (chance.path(None), Some(chance.hash())),
                    };
                    changes.insert(path, value);
                }
                if round == 11 {
                    changes = tree.leaves.keys().map(|path| (*path, None)).collect();
                }
                let changes: Vec<_> = changes.into_iter().collect();
                let mut ops = Vec::new();
                root = update(&tree, root, &changes, &mut ops).unwrap();
                tree.take(ops);
                let rows: Vec<Leaf> = tree.leaves.iter().map(|(p, v)| (*p, *v)).collect();
                for (path, value) in &changes {
                    assert_eq!(tree.leaves.get(path), value.as_ref());
                }
                assert_eq!(root, Group { hash: by_definition(0, &rows), rows: rows.len() as u64 });
                assert_eq!((tree.clone(), root), Held::of(&tree.leaves));
                // Nothing to write where nothing is another.
                let mut ops = Vec::new();
                assert_eq!(update(&tree, root, &changes, &mut ops), Ok(root));
                assert_eq!(ops, []);
            }
            assert_eq!((tree, root), (Held::default(), Group::EMPTY));
        }
    }

    #[test]
    fn a_proof_leads_to_the_root_and_a_changed_one_does_not() {
        let mut chance = Chance::new(1_000_000);
        for size in [0, 1, 2, 20, 33, 2000] {
            let mut leaves = BTreeMap::new();
            while leaves.len() < size {
                let other = (leaves.len() % 5 == 1).then(|| *leaves.keys().nth(chance.below(leaves.len())).unwrap());
                leaves.insert(chance.path(other.as_ref()), chance.hash());
            }
            let (tree, root) = Held::of(&leaves);
            let mut ends = [0; 3];
            for n in 0..400 {
                let path = match (n % 3, leaves.keys().nth(chance.below(size.max(1)))) {
                    (0, Some(path)) => *path,
                    (1, Some(path)) => chance.path(Some(path)),
                    _ => chance.hash(),
                };
                let proof = prove(&tree, root, &path).unwrap();
                assert_eq!(proof.root(), Some(root.hash));
                ends[match proof.end {
                    End::Row(value) => {
                        assert_eq!(leaves.get(&path), Some(&value));
                        0
                    }
                    End::Other((at, value)) => {
                        assert!(!leaves.contains_key(&path) && leaves.get(&at) == Some(&value));
                        1
                    }
                    End::Nothing => {
                        assert!(!leaves.contains_key(&path));
                        2
                    }
                }] += 1;
                // Another value, a row said to be missing, one said to be there.
                let mut others = vec![
                    Proof { end: End::Row(chance.hash()), ..proof.clone() },
                    Proof { end: End::Other((chance.path(Some(&path)), chance.hash())), ..proof.clone() },
                    Proof { siblings: [&proof.siblings[..], &[EMPTY_ROOT]].concat(), ..proof.clone() },
                ];
                if !matches!(proof.end, End::Nothing) {
                    others.push(Proof { end: End::Nothing, ..proof.clone() });
                }
                if let End::Row(value) = proof.end {
                    // The row itself as another that would show its own absence.
                    others.push(Proof { end: End::Other((path, value)), ..proof.clone() });
                }
                if !proof.siblings.is_empty() {
                    let mut siblings = proof.siblings.clone();
                    siblings[chance.below(proof.siblings.len())][chance.below(32)] ^= 1;
                    others.push(Proof { siblings, ..proof.clone() });
                    others.push(Proof { siblings: proof.siblings[1..].to_vec(), ..proof.clone() });
                }
                for (n, other) in others.iter().enumerate() {
                    // One row, or none, below a half of nothing is not said twice.
                    assert_ne!(other.root(), Some(root.hash), "{n}: {other:?}");
                }
            }
            assert!(size < 33 || ends.iter().all(|n| *n > 20), "{size}: {ends:?}");
        }
        // Longer than a path is.
        let long = Proof { path: [0; 32], end: End::Nothing, siblings: vec![[1; 32]; 257] };
        assert_eq!(long.root(), None);
    }

    /// The numbers a program of one's own can be tried with; docs/state-root.md
    /// has them too.
    #[test]
    fn the_hash_of_some_rows_is_the_one_written_down() {
        let row = |n: u8| (keccak256(&[n]), keccak256(&[n, n]));
        let of = |rows: &[Leaf]| hex::encode(Held::of(&rows.iter().copied().collect()).1.hash);
        assert_eq!(of(&[]), "0".repeat(64));
        assert_eq!(of(&[row(1)]), hex::encode(keccak256(&[&[0][..], &keccak256(&[1]), &keccak256(&[1, 1])].concat())));
        // The first bits of these paths: 0101, 1111.
        let (one, two) = (row(1), row(2));
        assert_eq!([one.0[0] >> 4, two.0[0] >> 4], [0b0101, 0b1111]);
        assert_eq!(of(&[one, two]), hex::encode(hash_node(&hash_leaf(&one.0, &one.1), &hash_leaf(&two.0, &two.1))));
    }

    /// A row or a group that is not there, or not the one its group was made of, is
    /// found out and nothing made of it.
    #[test]
    fn a_tree_that_does_not_fit_together_is_not_gone_on_with() {
        let mut chance = Chance::new(2_000_000);
        let leaves: BTreeMap<_, _> = (0..5000).map(|_| (chance.hash(), chance.hash())).collect();
        let (tree, root) = Held::of(&leaves);
        let path = *leaves.keys().nth(77).unwrap();
        let tried = |tree: &Held| {
            let update = update(tree, root, &[(path, Some([7; 32]))], &mut Vec::new());
            let proof = prove(tree, root, &path);
            assert!(matches!(proof, Err(CommitmentError::Corrupt(_))), "{proof:?}");
            assert!(matches!(update, Err(CommitmentError::Corrupt(_))), "{update:?}");
        };
        let mut without_a_row = tree.clone();
        without_a_row.leaves.remove(&path);
        tried(&without_a_row);
        let mut with_one_more = tree.clone();
        let mut near = path;
        near[31] ^= 1;
        with_one_more.leaves.insert(near, [1; 32]);
        tried(&with_one_more);
        for level in [4, 8] {
            let mut without_a_group = tree.clone();
            assert!(without_a_group.groups.remove(&(level, mask_prefix(&path, level))).is_some());
            tried(&without_a_group);
        }
    }
}
