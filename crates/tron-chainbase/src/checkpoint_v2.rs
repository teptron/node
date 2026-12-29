//! Cross-store atomic-flush primitive.
//!
//! Mirrors java-tron's `CheckPointV2` flow:
//!
//! 1. The SnapshotManager accumulates per-block writes in memory.
//! 2. Every `maxFlushCount` blocks it builds a flat batch over every
//!    store (`(db_name, key, value)` triples).
//! 3. The batch is written to a single timestamp-named file
//!    under `checkpoint/` — the on-disk appearance is atomic
//!    (write-temp + rename). If the process dies between the snapshot
//!    flush and the per-store flush, the next startup replays the
//!    checkpoint over each underlying store and resumes from a
//!    consistent point.
//! 4. After the per-store flush succeeds, the checkpoint is deleted.
//! 5. A pruner keeps the last few checkpoints so a partial-recovery
//!    can be re-attempted against the prior generation.
//!
//! In this node each store is its own RocksDB instance; RocksDB's
//! internal WAL gives intra-store atomicity but **cross-store**
//! atomicity needs this layer. Without it, a crash mid-flush can
//! leave one store ahead of the others.
//!
//! ## On-disk layout
//!
//! ```text
//! <data_dir>/checkpoint/
//!   1700000123456       ← entries for that timestamp
//!   1700000125678
//!   1700000128901.tmp   ← being written or being deleted
//!   ...
//! ```
//!
//! Earlier builds made a directory of that name with the entries in `manifest.bin`. One that a
//! crash has left is still read.
//!
//! The manifest is a length-prefixed format described in
//! [`encode_manifest`].

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::backend::{KvBackend, KvError};

/// Subdirectory name under the operator's data dir.
pub const CHECKPOINT_DIR_NAME: &str = "checkpoint";

/// The file in the directory an earlier build made for a checkpoint.
const MANIFEST_NAME: &str = "manifest.bin";

/// One pending write captured in a checkpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointEntry {
    /// Target store directory name (`account`, `block`, etc.).
    pub db_name: String,
    /// Raw key bytes.
    pub key: Vec<u8>,
    /// `Some(bytes)` for puts; `None` for deletes (tombstone).
    pub value: Option<Vec<u8>>,
}

/// A timestamp id naming one checkpoint subdirectory.
pub type CheckpointId = u64;

/// Errors from the checkpoint API.
#[derive(Debug, thiserror::Error)]
pub enum CheckpointError {
    #[error("io: {0}")]
    Io(String),
    #[error("manifest decode: {0}")]
    Decode(String),
    #[error("checkpoint not found: {0}")]
    NotFound(CheckpointId),
    #[error("checkpoint {id} writes to the store `{store}`, which this node does not know; nothing of it was written")]
    UnknownStore { id: CheckpointId, store: String },
    /// The manifest is written, and what it tells is in the stores wholly, in part or not at all.
    /// Nothing may be written over it: the next start replays the manifest.
    #[error("the commit did not end: {0}")]
    Unfinished(String),
}

/// An error that names the path, for whoever has to look at it.
fn at(path: &Path) -> impl Fn(io::Error) -> CheckpointError + '_ {
    move |e| CheckpointError::Io(format!("{}: {e}", path.display()))
}

impl From<io::Error> for CheckpointError {
    fn from(e: io::Error) -> Self {
        CheckpointError::Io(e.to_string())
    }
}

/// Filesystem-backed checkpoint manager. Cheap to clone.
#[derive(Debug, Clone)]
pub struct CheckPointV2 {
    /// `<data_dir>/checkpoint/` — created lazily.
    root: PathBuf,
    /// Whether it is on disk that the root is there.
    placed: Arc<AtomicBool>,
}

impl CheckPointV2 {
    pub fn new(data_dir: &Path) -> Self {
        Self {
            root: data_dir.join(CHECKPOINT_DIR_NAME),
            placed: Arc::default(),
        }
    }

    /// Directory the checkpoints live under.
    pub fn root_path(&self) -> &Path {
        &self.root
    }

    /// Atomically write `entries` into a new timestamped checkpoint.
    /// Internally: write to `<root>/<id>.tmp`, fsync, then rename to `<root>/<id>` and
    /// fsync the root. The rename is the atomic commit point — a partial write never
    /// appears under the live name.
    ///
    /// It is a file and no directory with a file: so one sync of the root puts on disk both
    /// that the file is there and what it is called.
    pub fn write(&self, entries: &[CheckpointEntry]) -> Result<CheckpointId, CheckpointError> {
        self.place()?;
        let id = unique_ms();
        let staging = self.root.join(format!("{id}.tmp"));
        let mut f = std::fs::File::create(&staging).map_err(at(&staging))?;
        f.write_all(&encode_manifest(entries)).and_then(|()| f.sync_all()).map_err(at(&staging))?;
        std::fs::rename(&staging, self.root.join(id.to_string())).map_err(at(&staging))?;
        // From here on the next start may find it: an error does not mean that nothing was written.
        sync_dir(&self.root).map_err(|e| CheckpointError::Unfinished(format!("{}: {e}", self.root.display())))?;
        Ok(id)
    }

    /// The root is there, and that it is there is on disk. This is asked until it has succeeded
    /// once: a directory made by a call that failed may be on no disk.
    fn place(&self) -> Result<(), CheckpointError> {
        if self.placed.load(Ordering::Acquire) && self.root.is_dir() {
            return Ok(());
        }
        // One that was there and is gone is made anew, and that is on no disk yet.
        self.placed.store(false, Ordering::Release);
        std::fs::create_dir_all(&self.root).map_err(at(&self.root))?;
        self.sync_place()?;
        self.placed.store(true, Ordering::Release);
        Ok(())
    }

    fn sync_place(&self) -> Result<(), CheckpointError> {
        match self.root.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            Some(parent) => sync_dir(parent).map_err(at(parent)),
            None => sync_dir(Path::new(".")).map_err(at(&self.root)),
        }
    }

    /// The file with the entries of a checkpoint.
    fn manifest(&self, id: CheckpointId) -> PathBuf {
        let there = self.root.join(id.to_string());
        if there.is_dir() { there.join(MANIFEST_NAME) } else { there }
    }

    /// Read a checkpoint without applying it. Useful for tests +
    /// diagnostic tooling.
    pub fn read(&self, id: CheckpointId) -> Result<Vec<CheckpointEntry>, CheckpointError> {
        let manifest = self.manifest(id);
        let mut f = match std::fs::File::open(&manifest) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(CheckpointError::NotFound(id)),
            file => file.map_err(at(&manifest))?,
        };
        let mut bytes = Vec::new();
        f.read_to_end(&mut bytes).map_err(at(&manifest))?;
        decode_manifest(&bytes)
    }

    /// Writes every checkpoint that was left into the stores, oldest first, puts the
    /// stores on disk and deletes the checkpoints. A start does this before anything
    /// reads the stores. Rows that are in them already are written again to the same.
    ///
    /// `store_of` gives a store by its name. All the names are looked up before the first
    /// row is written: a store that is not known is an error, and nothing has changed.
    ///
    /// After any error the caller must not go on. A checkpoint that is left is written
    /// again by the next start, over whatever blocks came in between.
    ///
    /// Deletions that a crash broke off are finished here too. Their rows are in the
    /// stores, or they would not have begun.
    ///
    /// Returns the numbers of checkpoints and of rows.
    pub fn recover(
        &self,
        store_of: impl Fn(&str) -> Option<Arc<dyn KvBackend>>,
    ) -> Result<(usize, usize), CheckpointError> {
        // The process that made the root may have ended before this was on disk.
        if self.root.is_dir() {
            self.place()?;
        }
        // An empty directory is such a deletion by an earlier build, which did not rename.
        let mut ids = Vec::new();
        let mut emptied = Vec::new();
        for id in self.list()? {
            let dir = self.root.join(id.to_string());
            let empty = dir.is_dir() && std::fs::read_dir(&dir).map_err(at(&dir))?.next().is_none();
            if empty { emptied.push(dir) } else { ids.push(id) }
        }
        let mut stores: HashMap<String, Arc<dyn KvBackend>> = HashMap::new();
        for id in &ids {
            for entry in self.read(*id)? {
                if !stores.contains_key(&entry.db_name) {
                    let store = store_of(&entry.db_name)
                        .ok_or_else(|| CheckpointError::UnknownStore { id: *id, store: entry.db_name.clone() })?;
                    stores.insert(entry.db_name, store);
                }
            }
        }
        let failed = |store: &str, e: KvError| CheckpointError::Io(format!("store {store}: {e}"));
        let mut rows = 0;
        for id in &ids {
            for CheckpointEntry { db_name, key, value } in self.read(*id)? {
                match value {
                    Some(value) => stores[&db_name].put(&key, &value),
                    None => stores[&db_name].delete(&key),
                }
                .map_err(|e| failed(&db_name, e))?;
                rows += 1;
            }
        }
        for (name, store) in &stores {
            store.sync_wal().map_err(|e| failed(name, e))?;
        }
        // Oldest first: those that are left still end in the last state.
        for id in &ids {
            self.delete(*id)?;
        }
        // Nor may a power cut bring one back.
        if !ids.is_empty() {
            std::fs::File::open(&self.root)?.sync_all()?;
        }
        for dir in emptied {
            std::fs::remove_dir(&dir).map_err(at(&dir))?;
        }
        let of_a_checkpoint = |name: &str| name.strip_suffix(".tmp").is_some_and(|id| id.parse::<CheckpointId>().is_ok());
        for name in self.names()?.iter().filter(|name| of_a_checkpoint(name)) {
            // Nobody reads it: what cannot be removed only takes room.
            if let Err(e) = remove(&self.root.join(name)) {
                tracing::warn!(name, error = %e, "a leftover of a checkpoint was not removed");
            }
        }
        Ok((ids.len(), rows))
    }

    /// Drop one checkpoint. The rename takes the whole of it out of the list at once:
    /// a crash after it leaves only what the next start clears away.
    pub fn delete(&self, id: CheckpointId) -> Result<(), CheckpointError> {
        let dir = self.root.join(format!("{id}"));
        let leaving = self.root.join(format!("{id}.tmp"));
        match std::fs::rename(&dir, &leaving) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(CheckpointError::NotFound(id)),
            renamed => renamed.map_err(at(&dir))?,
        }
        remove(&leaving).map_err(at(&leaving))
    }

    /// List every checkpoint, sorted oldest → newest. Skips the
    /// `*.tmp` ones: their names are no numbers.
    pub fn list(&self) -> Result<Vec<CheckpointId>, CheckpointError> {
        let mut out: Vec<CheckpointId> = self.names()?.iter().filter_map(|name| name.parse().ok()).collect();
        out.sort_unstable();
        Ok(out)
    }

    /// The names under the root. Without a root there are none; one that cannot be looked
    /// at is an error, also a link whose target is not found.
    fn names(&self) -> Result<Vec<String>, CheckpointError> {
        let not_found = |e: &io::Error| e.kind() == io::ErrorKind::NotFound;
        let entries = match std::fs::read_dir(&self.root) {
            Err(e) if not_found(&e) && std::fs::symlink_metadata(&self.root).is_err_and(|e| not_found(&e)) => {
                return Ok(Vec::new());
            }
            entries => entries.map_err(at(&self.root))?,
        };
        let mut names = Vec::new();
        for entry in entries {
            names.extend(entry.map_err(at(&self.root))?.file_name().into_string());
        }
        Ok(names)
    }

    /// Keep the most-recent `retain_last` checkpoints; delete the
    /// rest, oldest first, up to the first that cannot be deleted:
    /// what is left has to end in the last state. Returns the count
    /// deleted.
    pub fn prune_keep_last(&self, retain_last: usize) -> Result<usize, CheckpointError> {
        let all = self.list()?;
        if all.len() <= retain_last {
            return Ok(0);
        }
        let (to_drop, retained) = all.split_at(all.len() - retain_last);
        // Integrity gate: only delete the older fallback generation
        // once every retained (newer) checkpoint reads back cleanly. If a
        // retained manifest is corrupt, keep the older ones as a recovery
        // fallback instead of dropping our last good copy.
        for &id in retained {
            if let Err(e) = self.read(id) {
                tracing::error!(
                    checkpoint = id,
                    error = %e,
                    "checkpoint integrity check failed; skipping prune to preserve older fallback"
                );
                return Ok(0);
            }
        }
        for id in to_drop {
            self.delete(*id)?;
        }
        Ok(to_drop.len())
    }
}

/// Monotonic, process-unique checkpoint id. A plain millisecond timestamp
/// collided when two checkpoints were written within the same ms (or under
/// a backwards clock step) — the second silently overwrote the first's
/// directory. We hand out `max(now_ms, last + 1)` so ids never repeat
/// and stay ordered, while staying ~timestamp-valued under normal load.
fn unique_ms() -> u64 {
    use std::sync::atomic::AtomicU64;
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let mut prev = LAST.load(Ordering::Relaxed);
    loop {
        let next = now.max(prev.wrapping_add(1));
        match LAST.compare_exchange_weak(prev, next, Ordering::SeqCst, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(actual) => prev = actual,
        }
    }
}

/// Puts the entries of a directory on disk. Does nothing where a directory cannot be
/// synced (Windows).
fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(test)]
    tests::syncs::ask(dir)?;
    if cfg!(unix) {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Remove a file, or a directory with all that is in it.
fn remove(path: &Path) -> io::Result<()> {
    if path.is_dir() { std::fs::remove_dir_all(path) } else { std::fs::remove_file(path) }
}

/// Length-prefixed binary encoding for a checkpoint manifest.
///
/// Format:
/// ```text
///   magic: 4 bytes "CKV2"
///   entry_count: u32 LE
///   for each entry:
///     db_name_len: u16 LE
///     db_name: utf-8 bytes
///     key_len: u32 LE
///     key bytes
///     value_present: u8 (1 = Some, 0 = None/tombstone)
///     if present:
///       value_len: u32 LE
///       value bytes
/// ```
/// Nothing follows the last entry.
pub fn encode_manifest(entries: &[CheckpointEntry]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + entries.len() * 32);
    out.extend_from_slice(b"CKV2");
    out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for e in entries {
        let name_bytes = e.db_name.as_bytes();
        out.extend_from_slice(&(name_bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(&(e.key.len() as u32).to_le_bytes());
        out.extend_from_slice(&e.key);
        match &e.value {
            Some(v) => {
                out.push(1);
                out.extend_from_slice(&(v.len() as u32).to_le_bytes());
                out.extend_from_slice(v);
            }
            None => {
                out.push(0);
            }
        }
    }
    out
}

pub fn decode_manifest(bytes: &[u8]) -> Result<Vec<CheckpointEntry>, CheckpointError> {
    fn read_slice<'a>(
        c: &mut usize,
        n: usize,
        src: &'a [u8],
    ) -> Result<&'a [u8], CheckpointError> {
        if n > src.len() - *c {
            return Err(CheckpointError::Decode(format!(
                "short read at {c} (want {n}, have {})",
                src.len() - *c
            )));
        }
        let s = &src[*c..*c + n];
        *c += n;
        Ok(s)
    }
    let mut cursor = 0usize;
    if read_slice(&mut cursor, 4, bytes)? != b"CKV2" {
        return Err(CheckpointError::Decode("bad magic".into()));
    }
    let count_bytes: [u8; 4] = read_slice(&mut cursor, 4, bytes)?
        .try_into()
        .expect("len-4 slice");
    let count = u32::from_le_bytes(count_bytes) as usize;
    // No row is shorter than its two lengths and its tag. Asked before memory is taken.
    let left = bytes.len() - cursor;
    if count > left / 7 {
        return Err(CheckpointError::Decode(format!("{count} rows cannot be in {left} bytes")));
    }
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let name_len_bytes: [u8; 2] = read_slice(&mut cursor, 2, bytes)?
            .try_into()
            .expect("len-2 slice");
        let name_len = u16::from_le_bytes(name_len_bytes) as usize;
        let name = std::str::from_utf8(read_slice(&mut cursor, name_len, bytes)?)
            .map_err(|e| CheckpointError::Decode(format!("db_name utf-8: {e}")))?
            .to_string();
        let key_len_bytes: [u8; 4] = read_slice(&mut cursor, 4, bytes)?
            .try_into()
            .expect("len-4 slice");
        let key_len = u32::from_le_bytes(key_len_bytes) as usize;
        let key = read_slice(&mut cursor, key_len, bytes)?.to_vec();
        let value_present_bytes = read_slice(&mut cursor, 1, bytes)?;
        let value = match value_present_bytes[0] {
            0 => None,
            1 => {
                let v_len_bytes: [u8; 4] = read_slice(&mut cursor, 4, bytes)?
                    .try_into()
                    .expect("len-4 slice");
                let v_len = u32::from_le_bytes(v_len_bytes) as usize;
                Some(read_slice(&mut cursor, v_len, bytes)?.to_vec())
            }
            other => {
                return Err(CheckpointError::Decode(format!(
                    "bad value_present tag {other}"
                )));
            }
        };
        out.push(CheckpointEntry {
            db_name: name,
            key,
            value,
        });
    }
    if cursor != bytes.len() {
        return Err(CheckpointError::Decode(format!("{} bytes after the last row", bytes.len() - cursor)));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(db: &str, k: &[u8], v: Option<&[u8]>) -> CheckpointEntry {
        CheckpointEntry {
            db_name: db.into(),
            key: k.to_vec(),
            value: v.map(|x| x.to_vec()),
        }
    }

    #[test]
    fn manifest_encode_decode_roundtrips() {
        let entries = vec![
            entry("account", b"alice", Some(b"100")),
            entry("block", b"\x00\x00\x00\x01", Some(b"BLOCKBYTES")),
            entry("transactions", b"deadbeef", None), // tombstone
        ];
        let bytes = encode_manifest(&entries);
        let back = decode_manifest(&bytes).unwrap();
        assert_eq!(back, entries);
    }

    #[test]
    fn manifest_empty_round_trips() {
        let bytes = encode_manifest(&[]);
        assert_eq!(decode_manifest(&bytes).unwrap(), vec![]);
    }

    /// The rows end where the bytes end, or it is not known what the rest was.
    #[test]
    fn a_manifest_of_another_number_of_rows_is_an_error() {
        let rows = [1, 2, 3].map(|key| entry("account", &[key], Some(b"value")));
        let whole = encode_manifest(&rows);
        let with_count = |count: u32| [&whole[..4], &count.to_le_bytes(), &whole[8..]].concat();
        assert_eq!(decode_manifest(&with_count(3)).unwrap(), rows);
        let mut wrong = Vec::new();
        for (what, bytes, word) in [
            ("none", with_count(0), "after the last row"),
            ("one", with_count(1), "after the last row"),
            ("a byte more", [&whole[..], &[0]].concat(), "after the last row"),
            ("four", with_count(4), "short read"),
            // Told by the count itself, before memory is taken for so many.
            ("more than can be there", with_count(0xff_ffff), "16777215 rows"),
        ] {
            match decode_manifest(&bytes) {
                Err(CheckpointError::Decode(why)) if why.contains(word) => {}
                told => wrong.push(format!("{what}: {told:?}")),
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        let smallest = [0; 3].map(|_| entry("", b"", None));
        assert_eq!(decode_manifest(&encode_manifest(&smallest)).unwrap(), smallest);
    }

    #[test]
    fn manifest_bad_magic_rejected() {
        let bytes = b"XXXX\x00\x00\x00\x00";
        assert!(matches!(
            decode_manifest(bytes),
            Err(CheckpointError::Decode(_))
        ));
    }

    #[test]
    fn rapid_writes_get_distinct_ids_without_overwriting() {
        // Many writes in a tight loop land in the same millisecond,
        // but each must get a distinct, monotonic, still-readable id.
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        let mut ids = Vec::new();
        for i in 0..50u8 {
            ids.push(cpv2.write(&[entry("account", &[i], Some(b"v"))]).unwrap());
        }
        let unique: std::collections::HashSet<_> = ids.iter().copied().collect();
        assert_eq!(unique.len(), ids.len(), "checkpoint ids collided: {ids:?}");
        assert!(ids.windows(2).all(|w| w[0] < w[1]), "ids not monotonic: {ids:?}");
        assert_eq!(cpv2.list().unwrap().len(), ids.len());
    }

    #[test]
    fn prune_keeps_old_fallback_when_a_retained_manifest_is_corrupt() {
        // Prune must not drop the older generation if a retained
        // (newer) checkpoint is unreadable — that's our recovery fallback.
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        let id0 = cpv2.write(&[entry("account", b"a", Some(b"0"))]).unwrap();
        let _id1 = cpv2.write(&[entry("account", b"a", Some(b"1"))]).unwrap();
        let id2 = cpv2.write(&[entry("account", b"a", Some(b"2"))]).unwrap();
        // Corrupt the newest (retained) manifest.
        std::fs::write(
            cpv2.root_path().join(format!("{id2}")),
            b"GARBAGE",
        )
        .unwrap();
        assert_eq!(cpv2.prune_keep_last(1).unwrap(), 0, "pruned despite corrupt newest");
        assert!(
            cpv2.root_path().join(format!("{id0}")).exists(),
            "old fallback was dropped"
        );
    }

    #[test]
    fn prune_keeps_last_n_when_all_readable() {
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        for i in 0..4u8 {
            cpv2.write(&[entry("account", &[i], Some(b"v"))]).unwrap();
        }
        assert_eq!(cpv2.prune_keep_last(2).unwrap(), 2);
        assert_eq!(cpv2.list().unwrap().len(), 2);
    }

    #[test]
    fn write_then_read_roundtrips() {
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        let entries = vec![entry("account", b"k", Some(b"v"))];
        let id = cpv2.write(&entries).unwrap();
        let back = cpv2.read(id).unwrap();
        assert_eq!(back, entries);
    }

    #[test]
    fn list_returns_sorted_ids() {
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        let id1 = cpv2.write(&[entry("a", b"1", Some(b"x"))]).unwrap();
        // Bump 1ms so the IDs differ.
        std::thread::sleep(std::time::Duration::from_millis(2));
        let id2 = cpv2.write(&[entry("b", b"2", Some(b"y"))]).unwrap();
        let listed = cpv2.list().unwrap();
        assert_eq!(listed, vec![id1, id2]);
    }

    #[test]
    fn delete_removes_dir() {
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        let id = cpv2.write(&[entry("a", b"k", Some(b"v"))]).unwrap();
        cpv2.delete(id).unwrap();
        assert_eq!(std::fs::read_dir(cpv2.root_path()).unwrap().count(), 0);
        assert!(matches!(cpv2.read(id), Err(CheckpointError::NotFound(_))));
        assert!(matches!(cpv2.delete(id), Err(CheckpointError::NotFound(_))));
    }

    #[test]
    fn prune_keep_last_drops_oldest() {
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        let mut ids = Vec::new();
        for i in 0..5 {
            let v = format!("{i}");
            ids.push(cpv2.write(&[entry("a", v.as_bytes(), Some(b"x"))]).unwrap());
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        // Keep last 2 → drops 3 oldest.
        let dropped = cpv2.prune_keep_last(2).unwrap();
        assert_eq!(dropped, 3);
        let remaining = cpv2.list().unwrap();
        assert_eq!(remaining.len(), 2);
        assert_eq!(remaining[1], ids[4]); // most-recent retained
    }

    #[test]
    fn prune_keep_last_no_op_when_under_threshold() {
        let root = tempfile::tempdir().unwrap();
        let cpv2 = CheckPointV2::new(root.path());
        cpv2.write(&[entry("a", b"k", Some(b"v"))]).unwrap();
        assert_eq!(cpv2.prune_keep_last(5).unwrap(), 0);
    }

    /// Which syncs of directories on this thread fail, and which were done.
    pub(super) mod syncs {
        use std::cell::RefCell;
        use std::path::{Path, PathBuf};

        thread_local! {
            static FAIL: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
            static DONE: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
        }

        /// The next `times` syncs of `dir`.
        pub fn fail(dir: &Path, times: usize) {
            FAIL.with_borrow_mut(|fail| fail.extend(std::iter::repeat_n(dir.to_path_buf(), times)));
        }
        /// Since the last time.
        pub fn done() -> Vec<PathBuf> {
            DONE.take()
        }
        pub fn ask(dir: &Path) -> std::io::Result<()> {
            let fails = FAIL.with_borrow_mut(|fail| fail.iter().position(|of| of == dir).map(|at| fail.remove(at)));
            if fails.is_some() {
                return Err(std::io::Error::other("the directory cannot be synced"));
            }
            DONE.with_borrow_mut(|done| done.push(dir.to_path_buf()));
            Ok(())
        }
    }

    /// The checkpoint `live` as an earlier build has written it.
    fn put_in_a_directory(live: &Path) {
        let aside = live.with_extension("aside");
        std::fs::rename(live, &aside).unwrap();
        std::fs::create_dir(live).unwrap();
        std::fs::rename(aside, live.join(MANIFEST_NAME)).unwrap();
    }

    /// The next ids, one after the other: the last one given is far before the clock from here on.
    fn next_ids() -> std::ops::RangeInclusive<CheckpointId> {
        let last = (0..100_000).fold(0, |_, _| unique_ms());
        last + 1..=last + 1000
    }

    /// Up to its new name nothing of a checkpoint is there for a start, and the error is that of a store
    /// that fails. After it nobody knows, and that is what the error says. Once the fault is gone the
    /// same checkpoint is written.
    #[test]
    fn an_error_tells_whether_a_checkpoint_may_be_there() {
        let rows = [entry("account", b"key", Some(b"value"))];
        let mut wrong = Vec::new();
        for step in ["the directory", "the sync of the data directory", "the file", "the name", "the sync of the directory"] {
            let dir = tempfile::tempdir().unwrap();
            let checkpoints = CheckPointV2::new(dir.path());
            let root = checkpoints.root_path();
            let mut in_the_way = Vec::new();
            match step {
                "the directory" => std::fs::write(root, b"no directory").unwrap(),
                "the sync of the data directory" => syncs::fail(dir.path(), 1),
                "the sync of the directory" => syncs::fail(root, 1),
                _ => {
                    let ending = if step == "the file" { ".tmp" } else { "" };
                    in_the_way.extend(next_ids().map(|id| root.join(format!("{id}{ending}"))));
                }
            }
            in_the_way.iter().for_each(|path| std::fs::create_dir_all(path).unwrap());
            let told = checkpoints.write(&rows);
            let may_be_there = step == "the sync of the directory";
            let right = match &told {
                Err(CheckpointError::Unfinished(_)) => may_be_there,
                Err(CheckpointError::Io(_)) => !may_be_there,
                _ => false,
            };
            in_the_way.iter().for_each(|path| std::fs::remove_dir(path).unwrap());
            if step == "the directory" {
                std::fs::remove_file(root).unwrap();
            }
            let there = checkpoints.list().unwrap().len();
            if !right || there != usize::from(may_be_there) {
                wrong.push(format!("{step}: {told:?}, {there} are there"));
            }
            let id = checkpoints.write(&rows).unwrap();
            assert_eq!(checkpoints.read(id).unwrap(), rows, "{step}");
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Before the first checkpoint it must be on the disk that their directory is there. The data
    /// directory is synced until that has succeeded once, by whoever writes, and nothing is written
    /// before; after that it is not synced again, unless the directory is gone. A start does not know what
    /// the process before it has done.
    #[test]
    fn no_checkpoint_is_written_before_its_directory_is_on_disk() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoints = CheckPointV2::new(dir.path());
        let other = checkpoints.clone();
        let (data, root) = (dir.path().to_path_buf(), checkpoints.root_path().to_path_buf());
        let rows = [entry("account", b"key", Some(b"value"))];
        for gone in [false, true] {
            if gone {
                std::fs::remove_dir_all(&root).unwrap();
            }
            syncs::fail(&data, 2);
            for checkpoints in [&checkpoints, &other] {
                let told = checkpoints.write(&rows);
                assert!(matches!(told, Err(CheckpointError::Io(_))), "gone {gone}: {told:?}");
                assert_eq!(checkpoints.names().unwrap(), [""; 0], "gone {gone}");
            }
            syncs::done();
            checkpoints.write(&rows).unwrap();
            assert_eq!(syncs::done(), [data.clone(), root.clone()], "gone {gone}");
            other.write(&rows).unwrap();
            assert_eq!(syncs::done(), [root.clone()], "gone {gone}: more than one sync of a directory for a block");
        }

        let next = CheckPointV2::new(dir.path());
        let store: Arc<dyn KvBackend> = Arc::new(crate::MemBackend::new());
        syncs::fail(&data, 1);
        let told = recover(&next, &store);
        assert!(matches!(told, Err(CheckpointError::Io(_))), "{told:?}");
        assert_eq!((next.list().unwrap().len(), store.get(b"key").unwrap()), (2, None));
        assert_eq!(recover(&next, &store).unwrap(), (2, 2));
        syncs::done();
        next.write(&rows).unwrap();
        assert_eq!(syncs::done(), [root.clone()]);
    }

    /// A node that crashed is upgraded: what the earlier build has left is written into the stores, in its
    /// order among the others.
    #[test]
    fn a_checkpoint_of_an_earlier_build_is_recovered() {
        for of_an_earlier_build in [[true, true], [true, false], [false, true]] {
            let dir = tempfile::tempdir().unwrap();
            let checkpoints = CheckPointV2::new(dir.path());
            for (value, earlier) in [b"1", b"2"].into_iter().zip(of_an_earlier_build) {
                let rows = [entry("account", b"key", Some(value)), entry("account", b"gone", None)];
                let id = checkpoints.write(&rows).unwrap();
                if earlier {
                    put_in_a_directory(&checkpoints.root_path().join(id.to_string()));
                }
                assert_eq!(checkpoints.read(id).unwrap(), rows, "{of_an_earlier_build:?}");
            }
            let store: Arc<dyn KvBackend> = Arc::new(crate::MemBackend::new());
            store.put(b"gone", b"0").unwrap();
            assert_eq!(recover(&checkpoints, &store).unwrap(), (2, 4), "{of_an_earlier_build:?}");
            let rows = [&b"key"[..], b"gone"].map(|key| store.get(key).unwrap());
            assert_eq!(rows, [Some(b"2".to_vec()), None], "{of_an_earlier_build:?}");
            assert_eq!(checkpoints.names().unwrap(), [""; 0], "{of_an_earlier_build:?}");
        }
    }

    /// Lets `<id>.tmp` stand in the way of the deletion of `id`.
    fn make_undeletable(checkpoints: &CheckPointV2, id: CheckpointId) {
        std::fs::create_dir_all(checkpoints.root_path().join(format!("{id}.tmp")).join("x")).unwrap();
    }

    fn recover(checkpoints: &CheckPointV2, store: &Arc<dyn KvBackend>) -> Result<(usize, usize), CheckpointError> {
        checkpoints.recover(|name| (name == "account").then(|| store.clone()))
    }

    /// Nobody has to remove by hand what a process that died has left.
    #[test]
    fn a_deletion_broken_off_at_any_step_is_finished_by_the_next_start() {
        let steps: [(&str, fn(&Path, &Path)); 5] = [
            ("after the rename", |live, tmp| std::fs::rename(live, tmp).unwrap()),
            ("a write that did not come to its rename", |live, tmp| {
                std::fs::remove_file(live).unwrap();
                std::fs::write(tmp, b"CK").unwrap();
            }),
            ("after the rename, by an earlier build", |live, tmp| {
                put_in_a_directory(live);
                std::fs::rename(live, tmp).unwrap();
            }),
            ("after the manifest, by an earlier build", |live, tmp| {
                put_in_a_directory(live);
                std::fs::rename(live, tmp).unwrap();
                std::fs::remove_file(tmp.join(MANIFEST_NAME)).unwrap();
            }),
            ("after the manifest, by a build that did not rename", |live, _| {
                put_in_a_directory(live);
                std::fs::remove_file(live.join(MANIFEST_NAME)).unwrap();
            }),
        ];
        let mut wrong = Vec::new();
        for (what, stop) in steps {
            for later in [0, 1] {
                let dir = tempfile::tempdir().unwrap();
                let checkpoints = CheckPointV2::new(dir.path());
                let first = checkpoints.write(&[entry("account", b"first", Some(b"1"))]).unwrap();
                if later == 1 {
                    checkpoints.write(&[entry("account", b"later", Some(b"2"))]).unwrap();
                }
                let root = checkpoints.root_path();
                stop(&root.join(first.to_string()), &root.join(format!("{first}.tmp")));
                let store: Arc<dyn KvBackend> = Arc::new(crate::MemBackend::new());
                let told = recover(&checkpoints, &store).map_err(|e| e.to_string());
                let left = std::fs::read_dir(root).unwrap().count();
                let rows = [&b"first"[..], b"later"].map(|key| store.get(key).unwrap().is_some());
                if (told.as_ref(), left, rows) != (Ok(&(later, later)), 0, [false, later == 1]) {
                    wrong.push(format!("{what}, {later} later: {told:?}, left {left}, rows {rows:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Only an empty directory is a deletion that was broken off. Anything else without
    /// a whole manifest may be a checkpoint that was lost.
    #[test]
    fn a_checkpoint_that_cannot_be_read_stops_the_recovery_and_stays() {
        type Spoil = fn(&Path);
        type Told = fn(&CheckpointError) -> bool;
        let cases: [(&str, Spoil, Told); 6] = [
            ("a row that is not counted", |live| {
                let mut bytes = std::fs::read(live).unwrap();
                bytes[4] -= 1;
                std::fs::write(live, bytes).unwrap();
            }, |e| matches!(e, CheckpointError::Decode(_))),
            ("cut short", |live| std::fs::write(live, b"CK").unwrap(), |e| matches!(e, CheckpointError::Decode(_))),
            ("empty", |live| std::fs::write(live, []).unwrap(), |e| matches!(e, CheckpointError::Decode(_))),
            ("a directory with another file and no manifest", |live| {
                put_in_a_directory(live);
                std::fs::rename(live.join(MANIFEST_NAME), live.join("other")).unwrap();
            }, |e| matches!(e, CheckpointError::NotFound(_))),
            ("a directory with a manifest cut short", |live| {
                put_in_a_directory(live);
                std::fs::write(live.join(MANIFEST_NAME), b"CK").unwrap();
            }, |e| matches!(e, CheckpointError::Decode(_))),
            ("a directory with a manifest that cannot be read", |live| {
                std::fs::remove_file(live).unwrap();
                std::fs::create_dir_all(live.join(MANIFEST_NAME)).unwrap();
            }, |e| matches!(e, CheckpointError::Io(_))),
        ];
        let mut wrong = Vec::new();
        for (what, spoil, expected) in cases {
            let dir = tempfile::tempdir().unwrap();
            let checkpoints = CheckPointV2::new(dir.path());
            let ids = [b"1", b"2"].map(|value| checkpoints.write(&[entry("account", b"key", Some(value))]).unwrap());
            spoil(&checkpoints.root_path().join(ids[1].to_string()));
            let store: Arc<dyn KvBackend> = Arc::new(crate::MemBackend::new());
            let (read, told) = (checkpoints.read(ids[1]), recover(&checkpoints, &store));
            let (left, written) = (checkpoints.list().unwrap(), store.get(b"key").unwrap());
            if !read.as_ref().is_err_and(expected) || !told.as_ref().is_err_and(expected) || left != ids || written.is_some() {
                wrong.push(format!("{what}: {read:?}, {told:?}, left {left:?}, written {written:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// No checkpoints is what a missing directory means, not one that cannot be looked at.
    #[test]
    fn checkpoints_that_cannot_be_listed_are_not_taken_for_none() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(CheckPointV2::new(dir.path()).list().unwrap(), []);
        let file = dir.path().join("file");
        std::fs::write(&file, []).unwrap();
        let told = CheckPointV2::new(&file).list();
        assert!(matches!(told, Err(CheckpointError::Io(_))), "{told:?}");

        // Linked to another disk, which is not mounted. And mounted again.
        let checkpoints = CheckPointV2::new(dir.path());
        let target = dir.path().join("target");
        std::os::unix::fs::symlink(&target, checkpoints.root_path()).unwrap();
        let path = checkpoints.root_path().display().to_string();
        let told = checkpoints.list();
        assert!(matches!(&told, Err(CheckpointError::Io(why)) if why.contains(&path)), "{told:?}");
        std::fs::create_dir(&target).unwrap();
        assert_eq!(checkpoints.list().unwrap(), []);
        checkpoints.write(&[entry("account", b"key", Some(b"value"))]).unwrap();
        let store: Arc<dyn KvBackend> = Arc::new(crate::MemBackend::new());
        assert_eq!(recover(&checkpoints, &store).unwrap(), (1, 1));
        assert_eq!(checkpoints.list().unwrap(), []);
    }

    #[test]
    fn a_checkpoint_that_cannot_be_deleted_is_still_whole() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoints = CheckPointV2::new(dir.path());
        let rows = [entry("account", b"key", Some(b"value"))];
        let id = checkpoints.write(&rows).unwrap();
        make_undeletable(&checkpoints, id);
        let told = checkpoints.delete(id);
        assert!(matches!(told, Err(CheckpointError::Io(_))), "{told:?}");
        assert_eq!(checkpoints.read(id).unwrap(), rows);
    }

    /// Those that are left are written again, oldest first, and have to end in the last
    /// state.
    #[test]
    fn pruning_stops_at_the_first_that_cannot_be_deleted() {
        let dir = tempfile::tempdir().unwrap();
        let checkpoints = CheckPointV2::new(dir.path());
        let ids = [0; 4].map(|_| checkpoints.write(&[]).unwrap());
        make_undeletable(&checkpoints, ids[1]);
        assert!(checkpoints.prune_keep_last(1).is_err());
        assert_eq!(checkpoints.list().unwrap(), ids[1..]);
    }
}
