//! Replay a java-tron on-disk checkpoint into per-store backends.
//!
//! java-tron persists a redo log of the most-recent flush batch so a
//! crash between writing the checkpoint and flushing the per-store
//! RocksDB instances is recoverable. On every startup java replays
//! the checkpoint over the stores (`SnapshotManager.recover`), and the
//! LiteFullNode snapshot tool replays it into the snapshot it produces
//! (`DbLite.mergeCheckpoint2Snapshot`). A raw filesystem copy of a
//! java data dir — the common way mainnet snapshots are distributed —
//! carries that checkpoint un-merged, so anything consuming such a
//! copy must replay it or it boots from a base that is up to one flush
//! batch behind the head pointer.
//!
//! ## On-disk layouts
//!
//! Two checkpoint versions exist; both encode the same row format.
//!
//! * **V1** — a single RocksDB store named `tmp` directly under the
//!   database directory (`database/tmp/`).
//! * **V2** — one RocksDB store per flush batch under
//!   `database/checkpoint/<timestamp>/`, replayed oldest-first. Which of
//!   them, [`JavaBatches`] says.
//!
//! ## Row format
//!
//! Each checkpoint row keys the target store and the real key together,
//! and tags the value with an operator byte:
//!
//! ```text
//!   key   = [4-byte BE name length][db_name utf-8][real key bytes]
//!   value = [1-byte operator][real value bytes]
//! ```
//!
//! The operator byte is one of java's `Value.Operator` values:
//! `0=CREATE`, `1=MODIFY`, `2=DELETE`, `3=PUT`. A value of length 1
//! (operator only, no payload) is a tombstone: a `DELETE` removes the
//! key, any other operator writes an empty value (java's
//! `recover`/`DbLite.recover` both special-case this exactly). The
//! `trans-cache` store is skipped — it is a rebuildable bloom cache,
//! never base state, and java skips it on replay.
//!
//! ## What cannot be read
//!
//! The stores behind a checkpoint may be written by half, and only its rows
//! make them whole. So all that a replay needs is read before the first row is
//! written, and if a part of it is missing or damaged nothing is replayed at
//! all: no older batch and no V1 store takes its place.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::backend::{KvBackend, KvError, WriteOp};
use crate::rocksdb_backend::{RocksDbBackend, RocksDbError};
use crate::stores::{
    deleted_account_asset_ops, split_account_assets, AccountAssetStore, AccountStore, DynamicPropertiesStore,
    StoreError,
};

/// java's `DbLite.recover` skips this store — it is a rebuildable
/// transaction-id bloom cache, not consensus base state.
const TRANS_CACHE_DB_NAME: &str = "trans-cache";

/// V1 checkpoint store directory name (`database/tmp/`).
pub const JAVA_CHECKPOINT_V1_DIR: &str = "tmp";

/// V2 checkpoint parent directory name (`database/checkpoint/`).
pub const JAVA_CHECKPOINT_V2_DIR: &str = "checkpoint";

/// How long before its latest V2 batch java still replays one at a start
/// (`ONE_MINUTE_MILLS * 2` in `SnapshotManager`).
const START_WINDOW_MS: i64 = 120_000;

/// Which of the V2 batches are replayed. The two differ only where an old batch
/// was left behind: its rows are in the stores already, or were changed since.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JavaBatches {
    /// Those a java node starts from, the latest and what is at most two
    /// minutes older (`SnapshotManager.checkV2`).
    OfStart,
    /// Every one, as java's snapshot tool does (`DbLite.mergeCheckpoint`).
    All,
}

/// Errors from java-checkpoint detection / replay.
#[derive(Debug, thiserror::Error)]
pub enum JavaCheckpointError {
    #[error("open checkpoint store {0:?}: {1}")]
    Open(PathBuf, RocksDbError),
    #[error("checkpoint store {0:?} is incomplete: it has files but no CURRENT")]
    Incomplete(PathBuf),
    #[error("{0:?} lies among the checkpoint batches, but its name is not a time")]
    NotABatch(PathBuf),
    #[error("the order of the checkpoint batches {0:?} and {1:?} is not clear: by time and by name it differs")]
    UnclearOrder(PathBuf, PathBuf),
    #[error("scan checkpoint store {0:?}: {1}")]
    Scan(PathBuf, String),
    #[error("apply to store {db_name}: {source}")]
    Apply {
        db_name: String,
        #[source]
        source: KvError,
    },
    #[error("look for checkpoint stores in {0:?}: {1}")]
    List(PathBuf, std::io::Error),
    #[error("set the replayed checkpoint {0:?} aside: {1}")]
    SetAside(PathBuf, std::io::Error),
}

/// Decode a java checkpoint key into `(db_name, real_key)`.
///
/// Returns `None` for a key that does not carry a valid
/// `[4-byte BE length][name][real key]` envelope, or whose name is empty: java
/// writes no such row.
fn decode_key(key: &[u8]) -> Option<(&str, &[u8])> {
    let (name_len, rest) = key.split_first_chunk::<4>()?;
    let (name, real_key) = rest.split_at_checked(u32::from_be_bytes(*name_len) as usize)?;
    let name = std::str::from_utf8(name).ok().filter(|name| !name.is_empty())?;
    Some((name, real_key))
}

/// One decoded checkpoint operation.
enum Op<'a> {
    /// Write `value` (possibly empty) at the real key.
    Put(&'a [u8]),
    /// Remove the real key.
    Delete,
}

/// Decode a java checkpoint value into an operation.
///
/// Mirrors `SnapshotManager.recover`: a value longer than one byte is a
/// PUT of the bytes after the operator tag; a one-byte value is the
/// operator alone — `DELETE` (2) removes the key, anything else writes
/// an empty value. `None` for a value without an operator, on which java
/// throws.
fn decode_value(value: &[u8]) -> Option<Op<'_>> {
    match value {
        [] => None,
        // java Value.Operator.DELETE
        [2] => Some(Op::Delete),
        [_, payload @ ..] => Some(Op::Put(payload)),
    }
}

/// Reads every row of a checkpoint store, those of `trans-cache` left out. A
/// row that cannot be decoded is an error like one that cannot be read.
fn for_each_row(
    path: &Path,
    mut visit: impl FnMut(&str, &[u8], Op<'_>),
) -> Result<(), JavaCheckpointError> {
    open_ro(path)?
        .for_each(|key, value| {
            let (name, real_key) =
                decode_key(key).ok_or_else(|| format!("key {} names no store", hex::encode(key)))?;
            if name != TRANS_CACHE_DB_NAME {
                let op = decode_value(value)
                    .ok_or_else(|| format!("the value of key {} is empty", hex::encode(key)))?;
                visit(name, real_key, op);
            }
            Ok(())
        })
        .map_err(|e| JavaCheckpointError::Scan(path.to_path_buf(), e.to_string()))
}

/// Whether a java-format checkpoint that we would replay exists under
/// `db_root` and carries at least one row for a store other than the
/// rebuildable `trans-cache`.
///
/// Returns `Ok(false)` when no checkpoint store is present or every
/// present checkpoint is empty (a clean, fully-flushed base — the
/// common case for a tool-produced snapshot).
pub fn has_pending_java_checkpoint(db_root: &Path, batches: JavaBatches) -> Result<bool, JavaCheckpointError> {
    let mut pending = false;
    for store in java_checkpoint_stores(db_root, batches)? {
        for_each_row(&store, |_, _, _| pending = true)?;
    }
    Ok(pending)
}

/// Replay the java-format checkpoint found under `db_root`, of V2 the `batches`
/// asked for, into the matching per-store backends, as java's `recover` does.
///
/// `resolve` maps a checkpoint `db_name` to the destination backend.
/// Returning `None` skips the row (a store this node does not open —
/// e.g. `recent-block`, `account-trace`); returning `Some(backend)`
/// applies the put/delete to it. `trans-cache` rows are always skipped.
///
/// Rows go in as they are but for accounts: with the asset optimization on,
/// java's root keeps their balances of issued assets in `account-asset`
/// (`SnapshotRoot.processAccount`), and a checkpoint has them inside.
///
/// V2 checkpoints replay oldest-first (timestamp order) so a later
/// batch's overwrite wins, matching java. Returns the number of rows
/// applied (skipped rows are not counted).
pub fn replay_java_checkpoint<F>(
    db_root: &Path,
    batches: JavaBatches,
    mut resolve: F,
) -> Result<usize, JavaCheckpointError>
where
    F: FnMut(&str) -> Option<Arc<dyn KvBackend>>,
{
    let stores = java_checkpoint_stores(db_root, batches)?;
    // All of them can be read, or no row is written.
    for path in &stores {
        for_each_row(path, |_, _, _| {})?;
    }
    let mut applied = 0usize;
    let mut touched: BTreeMap<String, Arc<dyn KvBackend>> = BTreeMap::new();
    for path in &stores {
        // Buffer this batch's rows so the read handle is dropped before
        // any write handle to the same logical store could be opened by
        // the caller; checkpoint batches are bounded (one flush window),
        // so the memory cost is small.
        let mut batch: Vec<(String, Vec<u8>, Option<Vec<u8>>)> = Vec::new();
        for_each_row(path, |name, real_key, op| {
            let value = match op {
                Op::Put(value) => Some(value.to_vec()),
                Op::Delete => None,
            };
            batch.push((name.to_string(), real_key.to_vec(), value));
        })?;

        // Accounts last: java brings `properties` into its root before them,
        // so the flag it asks is the one this batch leaves.
        batch.sort_by_key(|(name, ..)| name == AccountStore::DB_NAME);
        let mut asset_rows = None;
        for (name, real_key, op) in batch {
            let Some(dst) = resolve(&name) else { continue };
            let result = if name == AccountStore::DB_NAME {
                let rows = asset_rows.get_or_insert_with(|| optimized_asset_rows(&mut resolve));
                put_account(dst.as_ref(), rows.as_deref(), &real_key, op)
            } else {
                put(dst.as_ref(), &real_key, op)
            };
            result.map_err(|e| JavaCheckpointError::Apply {
                db_name: name.clone(),
                source: e,
            })?;
            touched.entry(name).or_insert(dst);
            applied += 1;
        }
        if let Some(rows) = asset_rows.flatten() {
            touched.insert(AccountAssetStore::DB_NAME.into(), rows);
        }
    }
    for (db_name, store) in touched {
        store.sync_wal().map_err(|source| JavaCheckpointError::Apply { db_name, source })?;
    }
    Ok(applied)
}

/// [`replay_java_checkpoint`], and the checkpoint gone if it had rows: this
/// node keeps none of java's form, and one left behind would be replayed at a
/// later start, old rows over newer ones. Until the rows are on disk it stays,
/// so a replay that was cut short is made again.
pub fn merge_java_checkpoint<F>(
    db_root: &Path,
    batches: JavaBatches,
    resolve: F,
) -> Result<usize, JavaCheckpointError>
where
    F: FnMut(&str) -> Option<Arc<dyn KvBackend>>,
{
    let applied = replay_java_checkpoint(db_root, batches, resolve)?;
    if applied == 0 {
        return Ok(0);
    }
    // V1 first: with the V2 batches gone and it still there, it would be taken
    // for the newest.
    for name in [JAVA_CHECKPOINT_V1_DIR, JAVA_CHECKPOINT_V2_DIR] {
        let path = db_root.join(name);
        let gone = exists(&path).and_then(|there| if there { set_aside(db_root, name) } else { Ok(()) });
        gone.map_err(|e| JavaCheckpointError::SetAside(path, e))?;
    }
    Ok(applied)
}

/// Takes the checkpoint `name` out of the way at once, whatever becomes of the
/// removal, into a directory made for it: nothing else can be in there. One
/// that an earlier start left is not told from somebody else's and stays.
fn set_aside(db_root: &Path, name: &str) -> std::io::Result<()> {
    let mut aside = db_root.join(format!("{name}.replayed"));
    let mut taken = 0u32;
    while let Err(e) = std::fs::create_dir(&aside) {
        if e.kind() != std::io::ErrorKind::AlreadyExists {
            return Err(e);
        }
        taken += 1;
        aside = db_root.join(format!("{name}.replayed.{taken}"));
    }
    let moved = std::fs::rename(db_root.join(name), aside.join(name));
    if moved.is_err() {
        let _ = std::fs::remove_dir(&aside);
        return moved;
    }
    std::fs::File::open(&aside)?.sync_all()?;
    std::fs::File::open(db_root)?.sync_all()?;
    // Of a checkpoint an import only linked the link goes, not what it leads to.
    // What cannot be removed only takes room.
    let _ = std::fs::remove_dir_all(&aside);
    Ok(())
}

/// Whether anything has this name, be it a link to nothing. A failure to look
/// is not absence.
fn exists(path: &Path) -> std::io::Result<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

fn put(dst: &dyn KvBackend, key: &[u8], value: Option<Vec<u8>>) -> Result<(), KvError> {
    match value {
        Some(value) => dst.put(key, &value),
        None => dst.delete(key),
    }
}

/// The `account-asset` store, when balances of issued assets are kept in it
/// (java `SnapshotRoot.needOptAsset`).
fn optimized_asset_rows(
    resolve: &mut impl FnMut(&str) -> Option<Arc<dyn KvBackend>>,
) -> Option<Arc<dyn KvBackend>> {
    let properties = DynamicPropertiesStore::new(resolve(DynamicPropertiesStore::DB_NAME)?);
    if properties.get_long(b"ALLOW_ASSET_OPTIMIZATION") != Some(1) {
        return None;
    }
    resolve(AccountAssetStore::DB_NAME)
}

/// One account row of a checkpoint, `None` a deleted account, with its asset
/// balances in `asset_rows` if they are kept there. Replayed again it leaves
/// the same.
fn put_account(
    accounts: &dyn KvBackend,
    asset_rows: Option<&dyn KvBackend>,
    key: &[u8],
    value: Option<Vec<u8>>,
) -> Result<(), KvError> {
    let Some(asset_rows) = asset_rows else {
        return put(accounts, key, value);
    };
    let store_err = |e: StoreError| KvError::Backend(format!("account-asset split: {e}"));
    let (value, asset_ops) = match value {
        Some(value) if !value.is_empty() => {
            match split_account_assets(key, &value, true, asset_rows).map_err(store_err)? {
                Some(split) => (Some(split.account), split.asset_ops),
                None => (Some(value), Vec::<WriteOp>::new()),
            }
        }
        gone => (gone, deleted_account_asset_ops(key, asset_rows).map_err(store_err)?),
    };
    put(accounts, key, value)?;
    asset_rows.write_batch(&asset_ops)
}

/// The checkpoint stores under `db_root` that a replay reads, in the order java
/// replays them: the V2 `batches` (`checkpoint/<timestamp>`, oldest-first), or V1
/// (`tmp/`) when there is no V2 batch — the same precedence as
/// `DbLite.mergeCheckpoint` and `SnapshotManager.checkV2`.
///
/// None of them is opened, so whoever is to take a checkpoint elsewhere asks
/// here first whether it can be placed at all.
pub fn java_checkpoint_stores(db_root: &Path, batches: JavaBatches) -> Result<Vec<PathBuf>, JavaCheckpointError> {
    let there = |path: &Path| exists(path).map_err(|e| JavaCheckpointError::List(path.to_path_buf(), e));
    let v2_parent = db_root.join(JAVA_CHECKPOINT_V2_DIR);
    let mut found: Vec<(i64, PathBuf)> = Vec::new();
    if there(&v2_parent)? {
        let list = |e| JavaCheckpointError::List(v2_parent.clone(), e);
        for entry in std::fs::read_dir(&v2_parent).map_err(list)? {
            let path = entry.map_err(list)?.path();
            // java reads every name as a `long` and does not start over one that
            // is none. It may be a batch, even the latest, under another name.
            let time = path.file_name().and_then(|n| n.to_str()).and_then(|n| n.parse::<i64>().ok());
            match time {
                Some(time) if time >= 0 => found.push((time, path)),
                _ => return Err(JavaCheckpointError::NotABatch(path)),
            }
        }
    }
    found.sort();
    // java replays them in the order of the names as text. Where the times say
    // another one, which batch is the latest is anybody's guess.
    for pair in found.windows(2) {
        if pair[0].1 > pair[1].1 {
            return Err(JavaCheckpointError::UnclearOrder(pair[0].1.clone(), pair[1].1.clone()));
        }
    }
    let mut stores = Vec::new();
    if let Some(&(latest, _)) = found.last() {
        for (ts, path) in found {
            let wanted = batches == JavaBatches::All || latest - ts <= START_WINDOW_MS;
            if wanted && has_database(&path)? {
                stores.push(path);
            }
        }
    } else {
        let v1 = db_root.join(JAVA_CHECKPOINT_V1_DIR);
        if there(&v1)? && has_database(&v1)? {
            stores.push(v1);
        }
    }
    Ok(stores)
}

/// Whether there is a database in the directory `path`. An empty directory has
/// none: java makes it before the first file. Files without CURRENT are a
/// database that lost a part.
fn has_database(path: &Path) -> Result<bool, JavaCheckpointError> {
    let look = |e| JavaCheckpointError::List(path.to_path_buf(), e);
    let empty = std::fs::read_dir(path).map_err(look)?.next().is_none();
    if !empty && !exists(&path.join("CURRENT")).map_err(look)? {
        return Err(JavaCheckpointError::Incomplete(path.to_path_buf()));
    }
    Ok(!empty)
}

/// Open a checkpoint store read-only. The checkpoint stores (`tmp`,
/// `checkpoint/<ts>`) carry the flat flush-batch envelope under the
/// default byte comparator — never the custom market-order comparator —
/// so a plain read-only open is correct.
fn open_ro(path: &Path) -> Result<RocksDbBackend, JavaCheckpointError> {
    RocksDbBackend::open_read_only(path).map_err(|e| JavaCheckpointError::Open(path.to_path_buf(), e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rocksdb_backend::RocksDbBackend;
    use std::sync::Arc;

    fn simple_encode(name: &str) -> Vec<u8> {
        let b = name.as_bytes();
        let mut r = (b.len() as u32).to_be_bytes().to_vec();
        r.extend_from_slice(b);
        r
    }

    fn cp_key(db: &str, key: &[u8]) -> Vec<u8> {
        let mut k = simple_encode(db);
        k.extend_from_slice(key);
        k
    }

    /// PUT value: operator byte 3 (java PUT) followed by payload.
    fn put_val(payload: &[u8]) -> Vec<u8> {
        let mut v = vec![3u8];
        v.extend_from_slice(payload);
        v
    }

    #[test]
    fn decode_key_extracts_name_and_real_key() {
        let k = cp_key("account", b"alice");
        let (name, real) = decode_key(&k).unwrap();
        assert_eq!(name, "account");
        assert_eq!(real, b"alice");
    }

    #[test]
    fn decode_key_rejects_truncated_envelope() {
        // Length says 10 bytes of name but only 3 present.
        let mut k = 10u32.to_be_bytes().to_vec();
        k.extend_from_slice(b"abc");
        assert!(decode_key(&k).is_none());
    }

    #[test]
    fn decode_value_put_and_delete_and_empty() {
        assert!(matches!(decode_value(&put_val(b"hello")), Some(Op::Put(b)) if b == b"hello"));
        assert!(matches!(decode_value(&[2u8]), Some(Op::Delete)));
        // Operator-only PUT (op 3, no payload) → empty value, not delete.
        assert!(matches!(decode_value(&[3u8]), Some(Op::Put(b)) if b.is_empty()));
        // CREATE (0) operator-only → empty value.
        assert!(matches!(decode_value(&[0u8]), Some(Op::Put(b)) if b.is_empty()));
    }

    #[test]
    fn replay_v1_tmp_applies_puts_and_deletes() {
        let root = tempfile::tempdir().unwrap();
        let db_root = root.path().join("database");
        let tmp = db_root.join(JAVA_CHECKPOINT_V1_DIR);
        std::fs::create_dir_all(&tmp).unwrap();
        {
            let cp = RocksDbBackend::open(&tmp).unwrap();
            cp.put(&cp_key("account", b"alice"), &put_val(b"100")).unwrap();
            cp.put(&cp_key("witness", b"w1"), &put_val(b"prod")).unwrap();
            // A tombstone for a pre-existing account key.
            cp.put(&cp_key("account", b"bob"), &[2u8]).unwrap();
            // trans-cache row must be skipped.
            cp.put(&cp_key("trans-cache", b"tx"), &put_val(b"x")).unwrap();
        }

        let accounts: Arc<dyn KvBackend> = Arc::new(crate::backend::MemBackend::new());
        let witnesses: Arc<dyn KvBackend> = Arc::new(crate::backend::MemBackend::new());
        // Pre-seed the key the tombstone should remove.
        accounts.put(b"bob", b"stale").unwrap();

        let accounts_c = accounts.clone();
        let witnesses_c = witnesses.clone();
        let applied = replay_java_checkpoint(&db_root, JavaBatches::OfStart, |name| match name {
            "account" => Some(accounts_c.clone()),
            "witness" => Some(witnesses_c.clone()),
            _ => None,
        })
        .unwrap();

        // alice put, bob delete, w1 put = 3 applied; trans-cache skipped.
        assert_eq!(applied, 3);
        assert_eq!(accounts.get(b"alice").unwrap().as_deref(), Some(b"100".as_ref()));
        assert_eq!(accounts.get(b"bob").unwrap(), None);
        assert_eq!(witnesses.get(b"w1").unwrap().as_deref(), Some(b"prod".as_ref()));
    }

    #[test]
    fn has_pending_detects_non_trans_cache_rows() {
        let root = tempfile::tempdir().unwrap();
        let db_root = root.path().join("database");
        let tmp = db_root.join(JAVA_CHECKPOINT_V1_DIR);
        std::fs::create_dir_all(&tmp).unwrap();
        {
            let cp = RocksDbBackend::open(&tmp).unwrap();
            cp.put(&cp_key("account", b"k"), &put_val(b"v")).unwrap();
        }
        assert!(has_pending_java_checkpoint(&db_root, JavaBatches::OfStart).unwrap());
    }

    #[test]
    fn has_pending_false_for_only_trans_cache() {
        let root = tempfile::tempdir().unwrap();
        let db_root = root.path().join("database");
        let tmp = db_root.join(JAVA_CHECKPOINT_V1_DIR);
        std::fs::create_dir_all(&tmp).unwrap();
        {
            let cp = RocksDbBackend::open(&tmp).unwrap();
            cp.put(&cp_key("trans-cache", b"k"), &put_val(b"v")).unwrap();
        }
        assert!(!has_pending_java_checkpoint(&db_root, JavaBatches::OfStart).unwrap());
    }

    #[test]
    fn has_pending_false_when_no_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let db_root = root.path().join("database");
        std::fs::create_dir_all(&db_root).unwrap();
        assert!(!has_pending_java_checkpoint(&db_root, JavaBatches::OfStart).unwrap());
    }

    #[test]
    fn replay_v2_applies_oldest_first_so_latest_wins() {
        let root = tempfile::tempdir().unwrap();
        let db_root = root.path().join("database");
        let cp_parent = db_root.join(JAVA_CHECKPOINT_V2_DIR);
        // Two timestamped batches: the newer one overwrites the key.
        for (ts, val) in [(100u64, b"old".as_ref()), (200u64, b"new".as_ref())] {
            let dir = cp_parent.join(ts.to_string());
            std::fs::create_dir_all(&dir).unwrap();
            let cp = RocksDbBackend::open(&dir).unwrap();
            cp.put(&cp_key("account", b"k"), &put_val(val)).unwrap();
        }
        let accounts: Arc<dyn KvBackend> = Arc::new(crate::backend::MemBackend::new());
        let accounts_c = accounts.clone();
        let applied = replay_java_checkpoint(&db_root, JavaBatches::OfStart, |name| {
            (name == "account").then(|| accounts_c.clone())
        })
        .unwrap();
        assert_eq!(applied, 2);
        assert_eq!(accounts.get(b"k").unwrap().as_deref(), Some(b"new".as_ref()));
    }

    /// A database directory with the checkpoints `batches`, each a path in it and
    /// its rows.
    fn root_with(batches: &[(&str, &[(Vec<u8>, Vec<u8>)])]) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        for (name, rows) in batches {
            let path = root.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            let checkpoint = RocksDbBackend::open(&path).unwrap();
            for (key, value) in *rows {
                checkpoint.put(key, value).unwrap();
            }
        }
        root
    }

    fn row(key: &[u8], value: &[u8]) -> (Vec<u8>, Vec<u8>) {
        (cp_key("account", key), put_val(value))
    }

    /// Merge into `accounts`, the only store there is.
    fn merge(root: &Path, accounts: &Arc<dyn KvBackend>) -> Result<usize, JavaCheckpointError> {
        merge_java_checkpoint(root, JavaBatches::OfStart, |name| (name == "account").then(|| accounts.clone()))
    }

    /// Adds to `wrong` whatever a merge does with `root` but refuse it and leave
    /// everything as it is, at a start and at an import.
    fn note_unless_refused(what: &str, root: &Path, wrong: &mut Vec<String>) {
        for batches in [JavaBatches::OfStart, JavaBatches::All] {
            // Each on a copy of its own: a wrong merge takes the checkpoints away.
            let copy = tempfile::tempdir().unwrap();
            for path in tree(root).iter().rev() {
                let to = copy.path().join(path.strip_prefix(root).unwrap());
                std::fs::create_dir_all(to.parent().unwrap()).unwrap();
                let kind = std::fs::symlink_metadata(path).unwrap().file_type();
                if kind.is_symlink() {
                    std::os::unix::fs::symlink(std::fs::read_link(path).unwrap(), to).unwrap();
                } else if kind.is_dir() {
                    std::fs::create_dir_all(to).unwrap();
                } else {
                    std::fs::copy(path, to).unwrap();
                }
            }
            let before = tree(copy.path());
            let accounts = mem();
            let result = merge_java_checkpoint(copy.path(), batches, |name| {
                (name == "account").then(|| accounts.clone())
            });
            let written = accounts.scan_all().unwrap().len();
            let kept = tree(copy.path()) == before;
            if result.is_ok() || written > 0 || !kept {
                wrong.push(format!("{what}, {batches:?}: {result:?}, {written} rows written, all kept: {kept}"));
            }
        }
    }

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(crate::backend::MemBackend::new())
    }

    /// Every path under `dir`, links not followed.
    fn tree(dir: &Path) -> Vec<std::path::PathBuf> {
        let mut all = Vec::new();
        for entry in std::fs::read_dir(dir).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                all.extend(tree(&entry.path()));
            }
            all.push(entry.path());
        }
        all.sort();
        all
    }

    /// Whatever cannot be read of the checkpoints a replay needs stops it before
    /// its first row: no earlier batch and no V1 store is taken instead, and
    /// nothing is removed.
    #[test]
    fn a_checkpoint_that_cannot_be_read_stops_the_replay_before_its_first_row() {
        let (older, latest) = ("checkpoint/1700000000000", "checkpoint/1700000001000");
        let whole = [row(b"k", b"v")];
        let no_operator = [row(b"a", b"v"), (cp_key("account", b"k"), Vec::new())];
        let no_store_name = [(b"abc".to_vec(), put_val(b"v"))];
        let empty_store_name = [(cp_key("", b"k"), put_val(b"v"))];
        let without_current = |path: &Path| std::fs::remove_file(path.join("CURRENT")).unwrap();
        let without_manifest = |path: &Path| {
            for file in std::fs::read_dir(path).unwrap().map(|entry| entry.unwrap().path()) {
                if file.file_name().unwrap().to_str().unwrap().starts_with("MANIFEST") {
                    std::fs::remove_file(file).unwrap();
                }
            }
        };
        let a_file_in_its_place = |path: &Path| {
            std::fs::remove_dir_all(path).unwrap();
            std::fs::write(path, b"not a directory").unwrap();
        };
        let a_link_to_nothing = |path: &Path| {
            std::fs::remove_dir_all(path).unwrap();
            std::os::unix::fs::symlink("nowhere", path).unwrap();
        };
        let nothing = |_: &Path| {};
        type Damage<'a> = &'a dyn Fn(&Path);
        let damages: [(&str, &[(Vec<u8>, Vec<u8>)], Damage); 7] = [
            ("no CURRENT", &whole, &without_current),
            ("no MANIFEST", &whole, &without_manifest),
            ("a file", &whole, &a_file_in_its_place),
            ("a dangling link", &whole, &a_link_to_nothing),
            ("a value without its operator", &no_operator, &nothing),
            ("a key without a store name", &no_store_name, &nothing),
            ("a key with an empty store name", &empty_store_name, &nothing),
        ];
        let mut wrong = Vec::new();
        for (what, rows, damage) in damages {
            // The damaged one is the latest of two, the older, the only one
            // beside a V1 store, or the V1 store itself.
            for (damaged, sound) in [(latest, Some(older)), (older, Some(latest)), (latest, Some("tmp")), ("tmp", None)] {
                let mut batches: Vec<(&str, &[(Vec<u8>, Vec<u8>)])> = vec![(damaged, rows)];
                batches.extend(sound.map(|name| (name, &whole[..])));
                let root = root_with(&batches);
                damage(&root.path().join(damaged));
                note_unless_refused(&format!("{what}, {damaged} beside {sound:?}"), root.path(), &mut wrong);
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // The control: both whole, both replayed, but for the row of a store
        // this node does not use.
        let unused = (cp_key("recent-block", b"k"), put_val(b"v"));
        let root = root_with(&[(older, &[row(b"k", b"old"), unused]), (latest, &[row(b"k", b"new")])]);
        let accounts = mem();
        assert_eq!(merge(root.path(), &accounts).unwrap(), 2);
        assert_eq!(accounts.get(b"k").unwrap().as_deref(), Some(b"new".as_ref()));
        assert!(tree(root.path()).is_empty());
    }

    /// java reads every name among its batches as a time and does not start over
    /// one that is none (`SnapshotManager.checkV2`). It may be the latest batch
    /// under another name, so nothing else is taken for the latest.
    #[test]
    fn a_name_among_the_batches_that_is_no_time_stops_the_replay() {
        let sound = [row(b"k", b"old")];
        let mut wrong = Vec::new();
        for name in ["1700000001000.tmp", "1700000001000 ", "-1", "batch"] {
            for beside in ["checkpoint/1700000000000", "tmp"] {
                let strange = format!("checkpoint/{name}");
                let root = root_with(&[(&strange, &[row(b"k", b"new")]), (beside, &sound)]);
                note_unless_refused(&format!("{name:?} beside {beside}"), root.path(), &mut wrong);
            }
        }
        // A file is no more a batch than a directory of that name.
        let root = root_with(&[("checkpoint/1700000000000", &sound)]);
        std::fs::write(root.path().join("checkpoint/1700000001000.tmp"), b"").unwrap();
        note_unless_refused("a file", root.path(), &mut wrong);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A batch's time is a java `long`, and java replays the batches in the order
    /// of their names as text. Where that is not the order of the times, nobody
    /// can say which batch is the latest.
    #[test]
    fn batches_whose_order_is_not_clear_stop_the_replay() {
        let (first, last) = ([row(b"k", b"first")], [row(b"k", b"last")]);
        let usual = "checkpoint/1700000000000";
        let mut wrong = Vec::new();

        let beyond = "checkpoint/9223372036854775808";
        let root = root_with(&[(usual, &first), (beyond, &last)]);
        note_unless_refused("a time beyond a long", root.path(), &mut wrong);
        let root = root_with(&[(usual, &first)]);
        std::fs::create_dir(root.path().join(beyond)).unwrap();
        note_unless_refused("a time beyond a long, empty", root.path(), &mut wrong);

        let root = root_with(&[(usual, &first), ("checkpoint/170000000001", &last)]);
        note_unless_refused("a shorter time", root.path(), &mut wrong);
        assert!(wrong.is_empty(), "{wrong:#?}");

        // The control: the largest time there is.
        let root = root_with(&[(usual, &first), ("checkpoint/9223372036854775807", &last)]);
        let accounts = mem();
        assert_eq!(merge(root.path(), &accounts).unwrap(), 1);
        assert_eq!(accounts.get(b"k").unwrap().as_deref(), Some(b"last".as_ref()));
    }

    /// Absence is no failure, and a failure to look is no absence.
    #[test]
    fn only_a_missing_checkpoint_counts_as_none() {
        let root = tempfile::tempdir().unwrap();
        assert_eq!(merge(root.path(), &mem()).unwrap(), 0);
        assert_eq!(merge(&root.path().join("no such directory"), &mem()).unwrap(), 0);
        // java makes the directory of a batch before the database in it.
        std::fs::create_dir_all(root.path().join("checkpoint/1700000000000")).unwrap();
        assert_eq!(merge(root.path(), &mem()).unwrap(), 0);
        // Under a plain file nothing can be looked up.
        let file = root.path().join("file");
        std::fs::write(&file, b"").unwrap();
        assert!(merge(&file, &mem()).is_err());
    }

    /// What stands where a replayed checkpoint is put aside is somebody else's:
    /// it stays as it is, and the checkpoint goes all the same.
    #[test]
    fn setting_a_checkpoint_aside_removes_nothing_of_others() {
        let batch = "checkpoint/1700000000000";
        for name in ["tmp", "checkpoint"] {
            for foreign in ["a directory", "a file", "a dangling link", "a checkpoint"] {
                let root = root_with(&[("tmp", &[row(b"k", b"v1")]), (batch, &[row(b"k", b"v2")])]);
                let taken = root.path().join(format!("{name}.replayed"));
                match foreign {
                    "a directory" => {
                        std::fs::create_dir(&taken).unwrap();
                        std::fs::write(taken.join("other.txt"), b"other").unwrap();
                    }
                    "a file" => std::fs::write(&taken, b"other").unwrap(),
                    "a dangling link" => std::os::unix::fs::symlink("nowhere", &taken).unwrap(),
                    // What a node leaves that was stopped before it removed it.
                    _ => {
                        std::fs::create_dir(&taken).unwrap();
                        std::fs::create_dir(taken.join(name)).unwrap();
                        std::fs::write(taken.join(name).join("CURRENT"), b"MANIFEST-000001\n").unwrap();
                    }
                }
                let of_others = |root: &Path| -> Vec<_> {
                    tree(root).into_iter().filter(|path| path.starts_with(&taken)).collect()
                };
                let before = of_others(root.path());
                let accounts = mem();
                assert_eq!(merge(root.path(), &accounts).unwrap(), 1, "{name}, {foreign}");
                assert_eq!(accounts.get(b"k").unwrap().as_deref(), Some(b"v2".as_ref()));
                assert_eq!(tree(root.path()), before, "{name}, {foreign}");
                assert_eq!(merge(root.path(), &accounts).unwrap(), 0, "{name}, {foreign}: gone for good");
            }
        }
    }

    /// The checkpoint an import only linked is its source's: the link goes, what
    /// it leads to stays.
    #[test]
    fn a_linked_checkpoint_is_let_go_and_not_deleted() {
        let source = root_with(&[("checkpoint/1700000000000", &[row(b"k", b"v")])]);
        let root = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(source.path().join("checkpoint"), root.path().join("checkpoint")).unwrap();
        let before = tree(source.path());
        assert_eq!(merge(root.path(), &mem()).unwrap(), 1);
        assert!(tree(root.path()).is_empty());
        assert_eq!(tree(source.path()), before);
    }

    /// Account rows go into the stores as java's recovery puts them
    /// (`SnapshotRoot.processAccount`): with the asset optimization on, in the
    /// stores already or from this checkpoint on, the balances of issued assets
    /// move out of the account into rows of their own; without it nothing moves.
    #[test]
    fn replayed_accounts_keep_their_asset_balances_where_java_does() {
        use prost::Message;
        use tron_proto::Account;
        let address = |n: u8| [&[0x41u8][..], &[n; 20]].concat();
        let row = |n: u8, asset: &str| [&address(n)[..], asset.as_bytes()].concat();
        let account = |n: u8, optimized: bool, inline: &[(&str, i64)]| {
            Account {
                address: address(n),
                balance: n as i64,
                asset_optimized: optimized,
                asset_v2: inline.iter().map(|(asset, balance)| (asset.to_string(), *balance)).collect(),
                ..Default::default()
            }
            .encode_to_vec()
        };
        // Each account: what the checkpoint has of it, its rows before and after.
        type Rows = Vec<(&'static str, i64)>;
        let cases: Vec<(&str, Option<(bool, Rows)>, Rows, Rows)> = vec![
            ("a balance beside an older row", Some((true, vec![("1", 5)])), vec![("1", 9), ("2", 3)], vec![("1", 5), ("2", 3)]),
            ("a balance without a row", Some((true, vec![("1", 7)])), vec![], vec![("1", 7)]),
            ("a balance of zero", Some((true, vec![("1", 0)])), vec![("1", 9), ("2", 3)], vec![("2", 3)]),
            ("an account not marked yet", Some((false, vec![("1", 4)])), vec![("1", 9), ("2", 3)], vec![("1", 4)]),
            ("nothing inside", Some((true, vec![])), vec![("1", 9)], vec![("1", 9)]),
            ("a deleted account", None, vec![("1", 9)], vec![]),
        ];
        // The flag as the stores have it, and as the checkpoint sets it.
        for (stored, replayed, on) in [(0, None, false), (1, None, true), (0, Some(1), true)] {
            let root = tempfile::tempdir().unwrap();
            let db_root = root.path().join("database");
            let tmp = db_root.join(JAVA_CHECKPOINT_V1_DIR);
            std::fs::create_dir_all(&tmp).unwrap();
            let mem = || -> Arc<dyn KvBackend> { Arc::new(crate::backend::MemBackend::new()) };
            let (accounts, assets, properties) = (mem(), mem(), mem());
            properties.put(b"ALLOW_ASSET_OPTIMIZATION", &i64::to_be_bytes(stored)).unwrap();
            {
                let cp = RocksDbBackend::open(&tmp).unwrap();
                if let Some(flag) = replayed {
                    cp.put(&cp_key("properties", b"ALLOW_ASSET_OPTIMIZATION"), &put_val(&i64::to_be_bytes(flag))).unwrap();
                }
                for (n, (_, now, before, _)) in (1u8..).zip(&cases) {
                    accounts.put(&address(n), &account(n, true, &[])).unwrap();
                    for (asset, balance) in before {
                        assets.put(&row(n, asset), &balance.to_be_bytes()).unwrap();
                    }
                    let value = match now {
                        Some((optimized, inline)) => put_val(&account(n, *optimized, inline)),
                        None => vec![2u8],
                    };
                    cp.put(&cp_key("account", &address(n)), &value).unwrap();
                }
            }
            // A node stopped before it set the checkpoint aside replays it again,
            // over what the first time left.
            for time in ["once", "and once more"] {
                replay_java_checkpoint(&db_root, JavaBatches::OfStart, |name| match name {
                    "account" => Some(accounts.clone()),
                    "account-asset" => Some(assets.clone()),
                    "properties" => Some(properties.clone()),
                    _ => None,
                })
                .unwrap();
                for (n, (what, now, before, after)) in (1u8..).zip(&cases) {
                    let at = format!("{what}, flag {stored} then {replayed:?}, {time}");
                    let expected = now.as_ref().map(|(optimized, inline)| {
                        if on { account(n, true, &[]) } else { account(n, *optimized, inline) }
                    });
                    assert_eq!(accounts.get(&address(n)).unwrap(), expected, "{at}");
                    let rows: Vec<_> = (if on { after } else { before })
                        .iter()
                        .map(|(asset, balance)| (row(n, asset), balance.to_be_bytes().to_vec()))
                        .collect();
                    assert_eq!(assets.scan_prefix(&address(n)).unwrap(), rows, "{at}");
                }
            }
        }
    }
}
