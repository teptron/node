//! Import a java-tron snapshot into our `data_dir/database/`.
//!
//! Mainnet TRON is too large to bootstrap from genesis in any
//! reasonable time, and the public peer pool is saturated for new
//! sync clients (see the live-sync notes in [`crate::sync`]). The
//! standard way to stand up a usable node is to fetch a pre-built
//! snapshot tarball and import it.
//!
//! `--from` accepts either:
//!
//! * A **directory** of per-store subdirs (account/, witness/, ...),
//! * A **tarball** (`.tar`, `.tar.gz`, `.tgz`) — auto-extracted to a
//!   temp dir, then imported.
//!
//! Snapshot layout — what we expect at `--from` (or inside the
//! tarball):
//!
//! ```text
//! /path/to/snapshot/
//!   account/            ← RocksDB / LevelDB directory
//!   witness/
//!   properties/
//!   block/
//!   block-index/
//!   ...                 ← every store java-tron writes
//! ```
//!
//! Stores this node never reads ([`tron_chainbase::UNUSED_STORE_NAMES`]) are
//! left where they are; of a tarball they are not even unpacked, unless it has
//! the stores in a directory not called `database`.
//!
//! Tarballs that wrap the per-store dirs one level deeper (e.g., a
//! single `database/` subdirectory at the root) are auto-detected and
//! descended into.
//!
//! Import modes:
//!
//! * [`ImportMode::Copy`] — recursive `std::fs::copy`. Slow but safest.
//!   Use when the snapshot will be deleted after import.
//! * [`ImportMode::Symlink`] — one symlink per per-store subdir.
//!   Instant; the snapshot directory must stay where it is for the
//!   life of the node.
//! * [`ImportMode::Move`] — `std::fs::rename`, at once on one file system;
//!   to another one each store is copied and then deleted at the source.

use std::path::{Path, PathBuf};

use crate::storage::OpenedStores;
use tron_chainbase::data_dir::{links_and_homes_of, links_of};

/// How to plant the snapshot's per-store subdirs at the destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportMode {
    /// Deep-copy each subdir. Source can be deleted after.
    Copy,
    /// `std::fs::rename`; across file systems a copy, then a delete.
    Move,
    /// `std::os::unix::fs::symlink` per subdir. Source must persist.
    Symlink,
}

impl ImportMode {
    pub fn from_str(s: &str) -> Option<Self> {
        match s {
            "copy" => Some(Self::Copy),
            "move" => Some(Self::Move),
            "symlink" | "symbol-link" | "link" => Some(Self::Symlink),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ImportReport {
    /// Number of per-store subdirs successfully planted.
    pub stores_imported: usize,
    /// Total bytes copied (only meaningful for [`ImportMode::Copy`];
    /// `0` for Move/Symlink).
    pub bytes_copied: u64,
    /// Head block number read from the imported properties store.
    /// `0` if the snapshot doesn't have a head pointer (unusual).
    pub head_block_number: i64,
    /// Head block hash (lowercase hex, no `0x`). Empty if missing.
    pub head_block_hash_hex: String,
    /// Solidified head number from `LATEST_SOLIDIFIED_BLOCK_NUM`.
    pub solidified_block_number: i64,
    /// Number of witnesses in the imported witness store.
    pub witness_count: usize,
    /// Per-store subdir names planted, in import order.
    pub stores: Vec<String>,
    /// Stores of the source that were not taken: this node never reads them.
    pub left_out: Vec<String>,
    /// Stores a lite snapshot may lack and this source did: they are empty now.
    pub missing: Vec<String>,
    /// Cross-store consistency problems detected in the imported state
    /// (empty = clean). A non-empty list means the snapshot's stores
    /// reflect *different heights* — the hallmark of a snapshot copied
    /// from a LIVE node without a quiescent flush. Such a base silently
    /// diverges from consensus once the node applies blocks on top of
    /// it, so the caller should refuse to run on it and re-import from a
    /// consistent snapshot.
    pub consistency_warnings: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("source does not exist: {0}")]
    SourceMissing(PathBuf),
    #[error("source is not a directory: {0}")]
    SourceNotDir(PathBuf),
    #[error("source has no per-store subdirectories")]
    SourceEmpty,
    #[error("destination already populated; pass --force to replace")]
    DestinationPopulated,
    #[error("io error at {path:?}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("post-import verification: {0}")]
    Verification(String),
    #[error("unsupported archive extension (expected .tar, .tar.gz, .tgz): {0:?}")]
    UnsupportedArchive(PathBuf),
    #[error("refusing unsafe archive entry (absolute path, `..` traversal, or symlink/hardlink): {0:?}")]
    UnsafeArchiveEntry(PathBuf),
    #[error("could not locate per-store subdirs inside extracted archive at {0:?}")]
    SnapshotLayout(PathBuf),
    #[error("rocksdb live-import failed for {store}: {source}")]
    RocksDb {
        store: String,
        #[source]
        source: tron_chainbase::RocksDbError,
    },
    #[error("live-import scan error for {store}: {source}")]
    LiveScan {
        store: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("{0} was written to while the source was read, so its stores are not of one moment: \
             stop java-tron and import again")]
    SourceWritten(String),
    #[error("the stores of the source do not agree with each other, nothing was replaced: {0}")]
    Inconsistent(String),
    #[error("{0}")]
    CutReplacement(String),
    #[error(transparent)]
    Source(#[from] tron_chainbase::data_dir::SourceError),
    #[error("{0:?} names its target from where it is, which a move changes: import with --mode copy")]
    RelativeLink(PathBuf),
    #[error("{0:?} could not be read any more in the new database: {1}: import with --mode copy")]
    LinkInPlace(PathBuf, std::io::Error),
    #[error("{0:?} is missing or has no CURRENT: without this store the source is not a whole state")]
    StoreMissing(PathBuf),
    #[error("nothing was replaced: {0}")]
    InUse(std::io::Error),
    #[error("java checkpoint: {0}")]
    JavaCheckpoint(#[from] tron_chainbase::JavaCheckpointError),
    #[error(transparent)]
    Storage(#[from] crate::storage::StorageError),
}

/// Unified import entry point — accepts a directory OR a tarball.
///
/// Dispatch:
///
/// * **Directory** → calls [`import_from_directory`] directly.
/// * **Tarball** (`.tar`, `.tar.gz`, `.tgz`) → extracts to a temp
///   dir under `data_dir`, auto-detects whether
///   the per-store subdirs are at the root or wrapped one level
///   deeper, then moves the stores to their place, whatever `mode` says:
///   what has just been unpacked beside the database needs no second copy.
///   The temp dir is removed on completion (success or failure).
pub fn import_snapshot(
    from: &Path,
    data_dir: &Path,
    mode: ImportMode,
    force: bool,
) -> Result<ImportReport, ImportError> {
    let (_lock, cleared) = begin(data_dir, None, force)?;
    if from.is_dir() {
        return plant(from, data_dir, mode, force, &cleared);
    }
    links_of(from, &cleared, None)?;
    if !from.exists() {
        return Err(ImportError::SourceMissing(from.to_path_buf()));
    }

    // Tarball path. Extract to a temp dir under data_dir, descend
    // into the snapshot root, import, clean up.
    if force {
        drop(lock_replaced_stores(data_dir)?);
    }
    let extract_root = scratch_dir(data_dir, ".snapshot-extract")?;

    let extract_result = extract_archive(from, &extract_root);
    let cleanup = || {
        let _ = std::fs::remove_dir_all(&extract_root);
    };
    let result = extract_result.and_then(|left_out| {
        let root = find_snapshot_root(&extract_root)?;
        let mut report = plant(&root, data_dir, ImportMode::Move, force, &cleared)?;
        report.left_out.extend(left_out);
        report.left_out.sort();
        Ok(report)
    });
    cleanup();
    result
}

/// Whether this node never reads the store of this name.
fn is_unused(name: &str) -> bool {
    tron_chainbase::UNUSED_STORE_NAMES.contains(&name)
}

/// The per-store subdirs of a source: those to take, the names of those to leave,
/// and the names of those it lacks and may lack.
struct Source {
    stores: Vec<PathBuf>,
    left_out: Vec<String>,
    missing: Vec<String>,
}

fn stores_of(from: &Path) -> Result<Source, ImportError> {
    if !from.exists() {
        return Err(ImportError::SourceMissing(from.to_path_buf()));
    }
    if !from.is_dir() {
        return Err(ImportError::SourceNotDir(from.to_path_buf()));
    }
    let io = |source| ImportError::Io { path: from.to_path_buf(), source };
    let (mut taken, mut left_out) = (Vec::new(), Vec::new());
    for entry in std::fs::read_dir(from).map_err(io)? {
        let path = entry.map_err(io)?.path();
        // A link that leads nowhere is a store that is missing, not a file.
        let meta = std::fs::metadata(&path).map_err(|source| ImportError::Io { path: path.clone(), source })?;
        match path.file_name().and_then(|n| n.to_str()) {
            // Rows of the state are missing, and only their place is left.
            Some(tron_chainbase::JAVA_CHECKPOINT_V1_DIR | tron_chainbase::JAVA_CHECKPOINT_V2_DIR)
                if !meta.is_dir() =>
            {
                return Err(ImportError::SourceNotDir(path));
            }
            _ if !meta.is_dir() => {}
            Some(name) if is_unused(name) => left_out.push(name.to_string()),
            _ => taken.push(path),
        }
    }
    if taken.is_empty() {
        return Err(ImportError::SourceEmpty);
    }
    // A checkpoint that cannot be placed is refused while all is where it was.
    tron_chainbase::java_checkpoint_stores(from, tron_chainbase::JavaBatches::All)?;
    let mut missing = Vec::new();
    for name in tron_chainbase::NODE_STORE_NAMES {
        let path = from.join(name);
        if path.join("CURRENT").exists() {
            continue;
        }
        if path.exists() || !tron_chainbase::HISTORY_STORE_NAMES.contains(name) {
            return Err(ImportError::StoreMissing(path));
        }
        missing.push(name.to_string());
    }
    left_out.sort();
    Ok(Source { stores: taken, left_out, missing })
}

/// Extract a `.tar` / `.tar.gz` / `.tgz` archive into `dest`, but not the
/// stores this node never reads; returns their names. Errors out cleanly on
/// unsupported extensions.
fn extract_archive(archive: &Path, dest: &Path) -> Result<Vec<String>, ImportError> {
    let file = std::fs::File::open(archive).map_err(|e| ImportError::Io {
        path: archive.to_path_buf(),
        source: e,
    })?;
    let name_lower = archive
        .file_name()
        .and_then(|n| n.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    if name_lower.ends_with(".tar.gz") || name_lower.ends_with(".tgz") {
        let decoder = tron_chainbase::GzipFile::new(file);
        unpack_safely(tar::Archive::new(decoder), dest)
    } else if name_lower.ends_with(".tar") {
        unpack_safely(tar::Archive::new(file), dest)
    } else {
        Err(ImportError::UnsupportedArchive(archive.to_path_buf()))
    }
}

/// Unpack `archive` into `dest`, refusing any entry that could plant
/// something outside it. A snapshot is just RocksDB data dirs, so
/// we reject:
///
/// * absolute paths and `..` / root traversal components, and
/// * symlink and hardlink entries.
///
/// The library already skips `..` and blocks writes that resolve outside
/// `dest`, but it would still *create* a symlink entry inside `dest` —
/// which the subsequent directory import (copy / symlink / move) then
/// follows, escaping the data dir after the fact. Refusing link entries
/// outright closes that. We also stop preserving archive permissions and
/// ownerships (no suid / foreign-UID files) and never overwrite existing
/// files. Failures are explicit errors rather than silent skips.
fn unpack_safely<R: std::io::Read>(
    mut archive: tar::Archive<R>,
    dest: &Path,
) -> Result<Vec<String>, ImportError> {
    use std::path::Component;
    let mut left_out = std::collections::BTreeSet::new();

    archive.set_preserve_permissions(false);
    archive.set_preserve_ownerships(false);
    archive.set_overwrite(false);

    let io_err = |e: std::io::Error| ImportError::Io {
        path: dest.to_path_buf(),
        source: e,
    };

    let entries = archive.entries().map_err(io_err)?;
    for entry in entries {
        let mut entry = entry.map_err(io_err)?;
        let path = entry.path().map_err(io_err)?.into_owned();

        // Reject absolute paths and any parent-dir / root traversal.
        if path.components().any(|c| {
            matches!(
                c,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        }) {
            return Err(ImportError::UnsafeArchiveEntry(path));
        }

        // Reject symlink / hardlink entries outright — never legitimate
        // in a store snapshot, and the escape primitive.
        let kind = entry.header().entry_type();
        if kind.is_symlink() || kind.is_hard_link() {
            return Err(ImportError::UnsafeArchiveEntry(path));
        }

        // The stores lie in java's `database`, or are the archive itself. In a
        // directory of another name they are told only once it is unpacked.
        // Below a checkpoint there are none, whatever a name says.
        let names = path.components().filter(|c| matches!(c, Component::Normal(_)));
        let mut names = names.take_while(|c| {
            let name = c.as_os_str();
            name != tron_chainbase::JAVA_CHECKPOINT_V1_DIR && name != tron_chainbase::JAVA_CHECKPOINT_V2_DIR
        });
        let first = names.clone().next();
        let store = if names.any(|c| c.as_os_str() == "database") { names.next() } else { first };
        if let Some(name) = store.and_then(|c| c.as_os_str().to_str()).filter(|name| is_unused(name)) {
            left_out.insert(name.to_string());
            continue;
        }

        // `unpack_in` re-validates containment within `dest` and returns
        // false if the entry would still escape — treat that as unsafe.
        if !entry.unpack_in(dest).map_err(io_err)? {
            return Err(ImportError::UnsafeArchiveEntry(path));
        }
    }
    tron_chainbase::expect_archive_end(archive.into_inner()).map_err(io_err)?;
    Ok(left_out.into_iter().collect())
}

/// After unpacking, locate the directory that contains the per-store
/// subdirs. Two common layouts:
///
/// 1. **Flat**: per-store subdirs live at the root of the extraction
///    (`extract/account`, `extract/witness`, ...). Use root as-is.
/// 2. **Wrapped**: the tarball contains a single top-level dir (e.g.,
///    `extract/database/account`, `extract/database/witness`, ...).
///    Descend into the single dir.
///
/// Heuristic: if the root contains a `properties` subdir (mandatory
/// for any real snapshot — it holds the head pointer), use the root.
/// Otherwise, if the root has exactly one subdirectory and that
/// subdirectory contains `properties`, descend.
fn find_snapshot_root(extract_root: &Path) -> Result<PathBuf, ImportError> {
    if extract_root.join("properties").is_dir() {
        return Ok(extract_root.to_path_buf());
    }
    let entries: Vec<PathBuf> = std::fs::read_dir(extract_root)
        .map_err(|e| ImportError::Io {
            path: extract_root.to_path_buf(),
            source: e,
        })?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect();
    if entries.len() == 1 && entries[0].join("properties").is_dir() {
        return Ok(entries[0].clone());
    }
    // Two-level wrap (e.g. `output-directory/database/`): try walking
    // one more level under the single dir.
    if entries.len() == 1 {
        let inner: Vec<PathBuf> = std::fs::read_dir(&entries[0])
            .map_err(|e| ImportError::Io {
                path: entries[0].clone(),
                source: e,
            })?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        if inner.len() == 1 && inner[0].join("properties").is_dir() {
            return Ok(inner[0].clone());
        }
    }
    Err(ImportError::SnapshotLayout(extract_root.to_path_buf()))
}

/// Import a snapshot. Returns an [`ImportReport`] describing what was
/// imported plus the verified head pointer.
///
/// Steps:
///
/// 1. Validate `from` exists, is a directory, contains at least one
///    per-store subdir.
/// 2. If `data_dir/database/` exists and contains entries, refuse unless
///    `force == true`. With `force`, the old contents are wiped first.
/// 3. Plant each store this node reads at `data_dir/database/<store>`
///    via the chosen [`ImportMode`].
/// 4. Open the imported stores and read the head pointer + witness
///    count for the report. A snapshot that opens but has no head
///    pointer is reported (not erored) — it's a valid early-state
///    snapshot, just unusual.
pub fn import_from_directory(
    from: &Path,
    data_dir: &Path,
    mode: ImportMode,
    force: bool,
) -> Result<ImportReport, ImportError> {
    let (_lock, cleared) = begin(data_dir, None, force)?;
    plant(from, data_dir, mode, force, &cleared)
}

/// [`import_from_directory`] for one who has the lock of `data_dir`, whose places
/// to be cleared are `cleared`.
fn plant(
    from: &Path,
    data_dir: &Path,
    mode: ImportMode,
    force: bool,
    cleared: &[PathBuf],
) -> Result<ImportReport, ImportError> {
    let (links, homes) = links_and_homes_of(from, cleared, (mode == ImportMode::Move).then_some("--mode copy"))?;
    // Until all is moved: who has a store open would lose it, and nobody begins to
    // change them.
    let source_held = match mode {
        ImportMode::Move if from.is_dir() => tron_chainbase::data_dir::lock_stores(from).map_err(ImportError::InUse)?,
        _ => Default::default(),
    };
    refuse_an_unfinished_source(&homes)?;
    // We accept anything that looks like a directory; the per-store typed
    // wrappers in `OpenedStores` will reject anything malformed when we open
    // them at the end.
    let Source { stores: subdirs, left_out, missing } = stores_of(from)?;

    // Compute destination root: data_dir/database. Wipe if force.
    let db_root = crate::storage::resolve_db_root(data_dir);
    let there = db_root.exists();
    if there && !force {
        let mut entries =
            std::fs::read_dir(&db_root).map_err(|source| ImportError::Io { path: db_root.clone(), source })?;
        if entries.next().is_some() {
            return Err(ImportError::DestinationPopulated);
        }
    }
    if mode != ImportMode::Copy {
        // An empty database stays, and can be a link itself.
        let beside: &Path = if there && !force { &db_root } else { data_dir };
        try_links_in_place(from, &links, &subdirs, mode, beside)?;
    }
    if there && force {
        let _held = lock_replaced_stores(data_dir)?;
        std::fs::remove_dir_all(&db_root).map_err(|e| ImportError::Io {
            path: db_root.clone(),
            source: e,
        })?;
    }
    if force {
        drop_records_of_the_replaced_state(data_dir)?;
    }
    drop_records_of_the_former_stores(data_dir)?;
    std::fs::create_dir_all(&db_root).map_err(|e| ImportError::Io {
        path: db_root.clone(),
        source: e,
    })?;

    let mut bytes_copied: u64 = 0;
    let mut store_names: Vec<String> = Vec::with_capacity(subdirs.len());

    for src in &subdirs {
        let name = src
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| ImportError::Io {
                path: src.clone(),
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "subdir has non-UTF8 name",
                ),
            })?
            .to_string();
        let dest = db_root.join(&name);
        match mode {
            ImportMode::Copy => {
                bytes_copied += copy_dir_recursive(src, &dest)?;
            }
            // The link goes, what it leads to stays where it is.
            ImportMode::Move if src.is_symlink() => src
                .canonicalize()
                .and_then(|real| std::os::unix::fs::symlink(real, &dest))
                .and_then(|()| std::fs::remove_file(src))
                .map_err(|e| ImportError::Io { path: src.clone(), source: e })?,
            ImportMode::Move => match std::fs::rename(src, &dest) {
                Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                    bytes_copied += copy_dir_recursive(src, &dest)?;
                    std::fs::remove_dir_all(src)
                }
                moved => moved,
            }
            .map_err(|e| ImportError::Io {
                path: dest.clone(),
                source: e,
            })?,
            ImportMode::Symlink => {
                let abs_src = src.canonicalize().map_err(|e| ImportError::Io {
                    path: src.clone(),
                    source: e,
                })?;
                #[cfg(unix)]
                std::os::unix::fs::symlink(&abs_src, &dest).map_err(|e| ImportError::Io {
                    path: dest.clone(),
                    source: e,
                })?;
                #[cfg(windows)]
                std::os::windows::fs::symlink_dir(&abs_src, &dest).map_err(|e| {
                    ImportError::Io {
                        path: dest.clone(),
                        source: e,
                    }
                })?;
            }
        }
        store_names.push(name);
    }

    drop(source_held);

    // Verify: open every store the daemon would touch, read the head
    // pointer. Don't error on missing head — empty / pre-genesis
    // snapshots are valid input for a `tron-node init` followed by a
    // subsequent import. Do bubble up `OpenedStores::open` errors
    // (RocksDB corruption etc.) as `Storage`.
    let stores = OpenedStores::open_locked(data_dir, &Default::default())?;
    // Replay any java-format checkpoint planted alongside the stores so
    // the imported base is fully flushed (see `merge_java_checkpoint`).
    merge_java_checkpoint(&stores, data_dir)?;
    let mut report = build_report(&stores, store_names, bytes_copied)?;
    report.left_out = left_out;
    report.missing = missing;
    Ok(report)
}

/// The stores of a data directory are no state while a change of the cluster is
/// unfinished in it, and what would tell of it does not come with them. `homes` are the
/// directories the stores of the source belong to. `force` is about the destination and
/// has no say here.
fn refuse_an_unfinished_source(homes: &std::collections::BTreeSet<PathBuf>) -> Result<(), ImportError> {
    homes.iter().try_for_each(|home| crate::storage::refuse_an_unfinished_change(home))?;
    Ok(())
}

/// That the system still follows each of `links` when the stores are in their
/// new place, where another link can be in front of it: that of its store, or one
/// in the path of the data directory. The links are put into a directory in
/// `beside` as they will be in the database, and tried there.
fn try_links_in_place(
    from: &Path,
    links: &[PathBuf],
    stores: &[PathBuf],
    mode: ImportMode,
    beside: &Path,
) -> Result<(), ImportError> {
    if links.is_empty() {
        return Ok(());
    }
    let place = scratch_dir(beside, ".snapshot-extract")?;
    let try_link = |link: &PathBuf| {
        let io = |source| ImportError::Io { path: link.clone(), source };
        let in_place = |path: &Path| place.join(path.strip_prefix(from).unwrap_or(path));
        let Some(store) = stores.iter().find(|store| link.starts_with(store)) else {
            return Ok(());
        };
        let at = in_place(link);
        // One behind another link is there with that.
        if std::fs::symlink_metadata(&at).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
            if mode == ImportMode::Symlink || store.is_symlink() {
                std::os::unix::fs::symlink(store.canonicalize().map_err(io)?, in_place(store)).map_err(io)?;
            } else {
                let to = std::fs::read_link(link).map_err(io)?;
                if to.is_relative() {
                    return Err(ImportError::RelativeLink(link.clone()));
                }
                std::fs::create_dir_all(at.parent().unwrap_or(&place)).map_err(io)?;
                std::os::unix::fs::symlink(to, &at).map_err(io)?;
            }
        }
        std::fs::metadata(&at).map(drop).map_err(|e| ImportError::LinkInPlace(link.clone(), e))
    };
    let tried = links.iter().try_for_each(try_link);
    let _ = std::fs::remove_dir_all(&place);
    tried
}

/// What the node keeps beside the stores and that describes the state being
/// replaced, not the chain:
///
/// * `checkpoint` — pending writes of the old state, replayed over the stores
///   at start; left in place they would overwrite imported rows;
/// * `assisted-sync` — the window of recent state changes and the receiver
///   cursor, both counted from the old head;
/// * `archive`, `commitment` — per-block versions of the old state;
/// * `index` — a projection with its own cursor, rebuilt from the stores.
///
/// The firehose log and the history boundary are records of the chain
/// itself; they stay, and the node checks them against the imported head
/// when it starts.
///
/// So do the [`RECORDS`], but they go with their stores also when these are gone already and nothing is
/// forced: see [`drop_records_of_the_former_stores`].
pub const REPLACED_STATE_DIRS: [&str; 5] =
    ["checkpoint", "assisted-sync", "archive", "commitment", "index"];

/// Which blocks the former stores had as final and lost, and the branch they were leaving when a stop cut
/// the change.
const RECORDS: [&str; 2] = [crate::final_blocks::FILE, crate::cut_change::FILE];

/// They say nothing of the imported ones. Asked when the former are gone, whoever removed them.
fn drop_records_of_the_former_stores(data_dir: &Path) -> Result<(), ImportError> {
    for name in RECORDS {
        let path = data_dir.join(name);
        match std::fs::remove_file(&path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(ImportError::Io { path, source: e }),
            _ => {}
        }
    }
    Ok(())
}

fn drop_records_of_the_replaced_state(data_dir: &Path) -> Result<(), ImportError> {
    for name in REPLACED_STATE_DIRS {
        let path = data_dir.join(name);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.is_dir() => std::fs::remove_dir_all(&path),
            Ok(_) => std::fs::remove_file(&path),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => Err(e),
        }
        .map_err(|e| ImportError::Io {
            path: path.clone(),
            source: e,
        })?;
        tracing::info!(dir = %path.display(), "import: removed a record of the replaced state");
    }
    Ok(())
}

/// Replay a java-tron on-disk checkpoint (`database/tmp` V1 or
/// `database/checkpoint/<ts>` V2) into the freshly-opened stores, then
/// drop it so it is not replayed again.
///
/// java-tron persists the most-recent flush batch as a redo log and
/// replays it over the per-store databases on every startup
/// (`SnapshotManager.recover`); its LiteFullNode snapshot tool does the
/// same when producing a snapshot (`DbLite.mergeCheckpoint2Snapshot`).
/// A raw filesystem copy of a java data dir — the usual mainnet
/// snapshot form — carries that checkpoint un-merged. Without this
/// replay the imported base would sit up to one flush batch behind the
/// head pointer recorded in `properties`: a silent, permanent
/// divergence from consensus that no per-store decode check would
/// catch. Replaying is idempotent for an already-flushed base (the rows
/// re-write the same final state), so it is safe to run unconditionally.
///
/// Every V2 batch is replayed, as the snapshot tool does; one that cannot be
/// read fails the import.
///
/// The replayed checkpoint store is removed afterwards: this node uses
/// its own checkpoint format and never reads the java one again, so
/// leaving it would only mislead a later re-import.
fn merge_java_checkpoint(
    stores: &OpenedStores,
    data_dir: &Path,
) -> Result<(), ImportError> {
    let db_root = crate::storage::resolve_db_root(data_dir);
    tron_chainbase::merge_java_checkpoint(&db_root, tron_chainbase::JavaBatches::All, |name| {
        stores.backend_for_store_name(name)
    })
    .map_err(|e| ImportError::Verification(format!("java checkpoint replay: {e}")))?;
    Ok(())
}

/// `std::fs::rename`, a step of the replacement of a database.
fn move_to(from: &Path, to: &Path) -> std::io::Result<()> {
    #[cfg(test)]
    before_step(to)?;
    std::fs::rename(from, to)
}

#[cfg(test)]
fn before_step(to: &Path) -> std::io::Result<()> {
    BEFORE_STEP.with_borrow_mut(|act| act.as_mut().map_or(Ok(()), |act| act(to)))
}

#[cfg(test)]
thread_local! {
    /// What a test does before a step of the replacement: it can refuse it.
    #[allow(clippy::type_complexity)]
    static BEFORE_STEP: std::cell::RefCell<Option<Box<dyn FnMut(&Path) -> std::io::Result<()>>>> =
        const { std::cell::RefCell::new(None) };
    /// What a test does to the source just before the store of this name is
    /// copied out of it.
    static BEFORE_COPY: std::cell::RefCell<Option<Box<dyn FnMut(&str)>>> = const { std::cell::RefCell::new(None) };
}

/// Import from a java-tron RocksDB tree without a copy of its files, also while
/// java-tron has it open.
///
/// Each store under `from`, and each batch of the java checkpoint, is a RocksDB
/// of its own. It is opened as a **secondary** (RocksDB allows many beside the
/// one that writes), and every row goes into the store of the same name at the
/// destination. It takes about as long as `--mode copy`.
///
/// The stores are read one after another, but make a state only if they are of
/// one moment. So the source is looked at before the first store and after the
/// last: the batches there are, and of every database the number of its last
/// write, which only grows. A flush of java writes into the stores, whatever
/// becomes of its batch. If anything differs, java-tron wrote meanwhile and the
/// import is refused; a store that has changed when its turn comes ends it there.
///
/// All goes into a directory of its own in `data_dir` first. What was in `data_dir` is
/// replaced when the import is complete and its stores agree with each other
/// ([`replace_state`]).
///
/// RocksDB needs a local writable area for per-secondary metadata: it is a new
/// directory in `secondary_cache_dir`, or in `data_dir` when `None`.
pub fn import_live(
    from: &Path,
    data_dir: &Path,
    secondary_cache_dir: Option<&Path>,
    force: bool,
) -> Result<ImportReport, ImportError> {
    let (_lock, cleared) = begin(data_dir, secondary_cache_dir, force)?;
    refuse_an_unfinished_source(&links_and_homes_of(from, &cleared, None)?.1)?;
    let Source { stores, left_out, missing } = live_source(from)?;

    let io = |path: &Path, source| ImportError::Io { path: path.to_path_buf(), source };
    let db_root = crate::storage::resolve_db_root(data_dir);
    let populated = match std::fs::read_dir(&db_root) {
        Ok(mut entries) => entries.next().is_some(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => return Err(io(&db_root, e)),
    };
    if populated && !force {
        return Err(ImportError::DestinationPopulated);
    }

    drop(lock_replaced_stores(data_dir)?);

    let staging = scratch_dir(data_dir, ".live-import")?;
    let cache_parent = secondary_cache_dir.unwrap_or(data_dir);
    let made = !cache_parent.exists();
    let cache_root = scratch_dir(cache_parent, ".live-import-cache")?;

    let result = copy_live(from, &stores, &staging, &cache_root).and_then(|mut report| {
        if !report.consistency_warnings.is_empty() {
            return Err(ImportError::Inconsistent(report.consistency_warnings.join("; ")));
        }
        // Neither is a source that was linked here since, nor whoever came since
        // robbed of an open store. Nor has a change begun at the source.
        refuse_an_unfinished_source(&links_and_homes_of(from, &cleared, None)?.1)?;
        let _held = lock_replaced_stores(data_dir)?;
        let built = crate::storage::resolve_db_root(&staging);
        if force {
            replace_state(data_dir, &built)?;
        } else {
            place_new(data_dir, &built)?;
        }
        report.left_out = left_out;
        report.missing = missing;
        Ok(report)
    });
    let _ = std::fs::remove_dir_all(&staging);
    let _ = std::fs::remove_dir_all(&cache_root);
    if made {
        // Only if there is nothing else in it.
        let _ = std::fs::remove_dir(cache_parent);
    }
    result
}

/// The start of every import: the lock of `data_dir`, for as long as it lasts, if
/// no earlier import was cut while it replaced the database, and the places that
/// are cleared or replaced: the source must have nothing to do with them
/// ([`links_of`]).
fn begin(
    data_dir: &Path,
    secondary_cache_dir: Option<&Path>,
    force: bool,
) -> Result<(tron_chainbase::DataDirLock, Vec<PathBuf>), ImportError> {
    use tron_chainbase::data_dir::{leftovers, UNFINISHED};
    let lock = tron_chainbase::DataDirLock::take(data_dir).map_err(ImportError::InUse)?;
    if let Some(what) = tron_chainbase::cut_replacement(data_dir) {
        return Err(ImportError::CutReplacement(what));
    }
    // Of a state that is replaced it goes with the rest. The source is asked for its
    // own: [`refuse_an_unfinished_source`].
    if !force {
        crate::storage::refuse_an_unfinished_change(data_dir)?;
    }
    for left in leftovers(data_dir) {
        tracing::warn!("{} was left by an import or a conversion that was cut, and only takes room", left.display());
    }
    let names = [crate::storage::DB_DIR].into_iter().chain(RECORDS).chain(REPLACED_STATE_DIRS).chain(UNFINISHED);
    let mut cleared: Vec<PathBuf> = names.map(|name| data_dir.join(name)).collect();
    cleared.extend(secondary_cache_dir.map(|dir| dir.join(".live-import-cache")));
    Ok((lock, cleared))
}

fn scratch_dir(parent: &Path, name: &str) -> Result<PathBuf, ImportError> {
    let io = |source| ImportError::Io { path: parent.join(name), source };
    tron_chainbase::data_dir::own_dir(parent, name).map_err(io)
}

/// [`tron_chainbase::data_dir::lock_stores`] of the database that is in `data_dir`.
fn lock_replaced_stores(data_dir: &Path) -> Result<tron_chainbase::data_dir::StoreLocks, ImportError> {
    let database = crate::storage::resolve_db_root(data_dir);
    tron_chainbase::data_dir::lock_stores(&database).map_err(ImportError::InUse)
}

/// Puts the database `built` where there is none. A rename does that by itself
/// only over an empty directory, so what has come there since stays, and its [`RECORDS`]
/// too. Those that were left by stores that are gone go after the rename: cut
/// between the two, the next start refuses them and says so.
fn place_new(data_dir: &Path, built: &Path) -> Result<(), ImportError> {
    let sync = |dir: &Path| std::fs::File::open(dir)?.sync_all();
    let database = crate::storage::resolve_db_root(data_dir);
    match sync(built).and_then(|()| move_to(built, &database)) {
        Err(e) if e.kind() == std::io::ErrorKind::DirectoryNotEmpty => return Err(ImportError::DestinationPopulated),
        done => done.map_err(|source| ImportError::Io { path: database, source })?,
    }
    drop_records_of_the_former_stores(data_dir)?;
    sync(data_dir).map_err(|source| ImportError::Io { path: data_dir.to_path_buf(), source })
}

/// Puts the database `built` in the place of the one in `data_dir`, and takes away
/// the [`REPLACED_STATE_DIRS`] and the [`RECORDS`] that belong to the old one.
///
/// All of the old state is first moved aside, the database before the rest, then
/// the new one to its place, and only then the old is deleted. So wherever this
/// is cut, the old state is whole, if in two places, until the new database is
/// there. An error moves everything back; if that fails too, it stays aside.
fn replace_state(data_dir: &Path, built: &Path) -> Result<(), ImportError> {
    let sync = |dir: &Path| std::fs::File::open(dir)?.sync_all();
    let aside = data_dir.join(tron_chainbase::REPLACED_DIR);
    let io = |path: &Path, source| ImportError::Io { path: path.to_path_buf(), source };
    let kit = [crate::storage::DB_DIR].into_iter().chain(RECORDS).chain(REPLACED_STATE_DIRS);

    sync(built).map_err(|e| io(built, e))?;
    std::fs::create_dir(&aside).map_err(|e| io(&aside, e))?;
    let mut moved = Vec::new();
    let replace = || {
        for name in kit {
            let path = data_dir.join(name);
            match move_to(&path, &aside.join(name)) {
                Ok(()) => moved.push(name),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io(&path, e)),
            }
        }
        sync(&aside).and_then(|()| sync(data_dir)).map_err(|e| io(&aside, e))?;
        move_to(built, &data_dir.join(crate::storage::DB_DIR)).map_err(|e| io(built, e))
    };
    let undecided = |e: String| {
        let what = tron_chainbase::cut_replacement(data_dir).unwrap_or_default();
        ImportError::CutReplacement(format!("{e}; {what}"))
    };
    if let Err(refused) = replace() {
        for name in moved.iter().rev() {
            if let Err(e) = move_to(&aside.join(name), &data_dir.join(name)) {
                return Err(undecided(format!("{refused}, and {name} could not be moved back: {e}")));
            }
        }
        // Empty by now, and if it stays the next import tells of it.
        let _ = std::fs::remove_dir(&aside);
        let _ = sync(data_dir);
        return Err(refused);
    }
    // The new database is there for good before the old one goes.
    sync(data_dir).map_err(|e| undecided(e.to_string()))?;
    #[cfg(test)]
    before_step(&aside).map_err(|e| io(&aside, e))?;
    if let Err(e) = std::fs::remove_dir_all(&aside) {
        tracing::warn!(dir = %aside.display(), "import: the replaced state is not deleted, do it by hand: {e}");
    }
    Ok(())
}

/// [`stores_of`] a live source, and after the stores the batches of its java
/// checkpoint.
fn live_source(from: &Path) -> Result<Source, ImportError> {
    let mut source = stores_of(from)?;
    let checkpoints = [tron_chainbase::JAVA_CHECKPOINT_V1_DIR, tron_chainbase::JAVA_CHECKPOINT_V2_DIR];
    source.stores.retain(|path| !checkpoints.iter().any(|name| path.ends_with(name)));
    source.stores.extend(tron_chainbase::java_checkpoint_stores(from, tron_chainbase::JavaBatches::All)?);
    Ok(source)
}

/// Opens a database of a live source as a secondary; its name is its path in
/// `from`, of a batch `checkpoint/<time>`.
fn open_live(
    from: &Path,
    path: &Path,
    cache_root: &Path,
) -> Result<(String, tron_chainbase::RocksDbBackend), ImportError> {
    use tron_chainbase::RocksDbBackend;
    let name = path
        .strip_prefix(from)
        .ok()
        .and_then(|n| n.to_str())
        .ok_or_else(|| ImportError::SnapshotLayout(path.to_path_buf()))?
        .to_string();
    let secondary_meta = cache_root.join(&name);
    std::fs::create_dir_all(&secondary_meta).map_err(|e| ImportError::Io {
        path: secondary_meta.clone(),
        source: e,
    })?;
    // `market_pair_price_to_order` is written with a custom comparator;
    // both the secondary read handle and the read-write destination must
    // register it or RocksDB refuses the open (MANIFEST name check).
    let store = match tron_chainbase::comparator_for_store(&name) {
        Some((cmp_name, cmp_fn)) => {
            RocksDbBackend::open_as_secondary_with_comparator(path, &secondary_meta, cmp_name, cmp_fn)
        }
        None => RocksDbBackend::open_as_secondary(path, &secondary_meta),
    };
    // What the primary has written up to now, and not only what was in its
    // tables when this one opened.
    let store = store.and_then(|store| store.try_catch_up_with_primary().map(|()| store));
    match store {
        Ok(store) => Ok((name, store)),
        Err(source) => Err(ImportError::RocksDb { store: name, source }),
    }
}

/// [`open_live`] of a database that could be opened before: an error if it was
/// written to since, or is gone, as the batches are that java needs no more.
fn open_unwritten(
    from: &Path,
    path: &Path,
    cache_root: &Path,
    before: &std::collections::BTreeMap<String, u64>,
) -> Result<(String, tron_chainbase::RocksDbBackend), ImportError> {
    let written = || ImportError::SourceWritten(path.display().to_string());
    // Asked before too: to open what is gone would make its directory again.
    let gone = || !path.join("CURRENT").exists();
    if gone() {
        return Err(written());
    }
    let (name, store) = open_live(from, path, cache_root).map_err(|e| if gone() { written() } else { e })?;
    if before.get(&name) != Some(&store.latest_sequence_number()) {
        return Err(written());
    }
    Ok((name, store))
}

/// Copies the databases `stores` of `from` into `data_dir`, which has none yet,
/// and writes the java checkpoint into them. An error if one of them was
/// written to before the last was read.
fn copy_live(
    from: &Path,
    stores: &[PathBuf],
    data_dir: &Path,
    cache_root: &Path,
) -> Result<ImportReport, ImportError> {
    use tron_chainbase::RocksDbBackend;
    let mut before = std::collections::BTreeMap::new();
    for path in stores {
        let (name, store) = open_live(from, path, cache_root)?;
        before.insert(name, store.latest_sequence_number());
    }
    let db_root = crate::storage::resolve_db_root(data_dir);
    let mut store_names = Vec::with_capacity(stores.len());
    let mut total_bytes = 0u64;
    for path in stores {
        #[cfg(test)]
        BEFORE_COPY.with_borrow_mut(|act| {
            if let Some(act) = act {
                act(path.strip_prefix(from).unwrap().to_str().unwrap());
            }
        });
        let (name, src) = open_unwritten(from, path, cache_root, &before)?;
        let dest = db_root.join(&name);
        let dst = match tron_chainbase::comparator_for_store(&name) {
            Some((cmp_name, cmp_fn)) => {
                RocksDbBackend::open_with_comparator(&dest, None, cmp_name, cmp_fn)
            }
            None => RocksDbBackend::open(&dest),
        }
        .map_err(|e| ImportError::RocksDb {
            store: name.clone(),
            source: e,
        })?;

        // Stream the secondary's key-space into the destination via the
        // shared chainbase helper — the same batched-write path the
        // standalone `tron-snapshot-convert` uses (its source is LevelDB;
        // ours is this RocksDB secondary). Keeps the two from drifting.
        let mut source = tron_chainbase::RocksDbSource {
            store_name: &name,
            backend: &src,
        };
        let stats = tron_chainbase::stream_source_into_dest(&name, &mut source, &dst)
            .map_err(|e| ImportError::LiveScan {
                store: name.clone(),
                source: Box::new(e),
            })?;

        // The old database is deleted for this one: it has to be on disk.
        dst.flush_and_sync().map_err(|e| ImportError::RocksDb {
            store: name.clone(),
            source: e,
        })?;

        total_bytes += stats.byte_volume;
        store_names.push(name);
        // Both handles close here: the destination is opened again below.
    }

    for path in stores {
        open_unwritten(from, path, cache_root, &before)?;
    }
    use tron_chainbase::JavaCheckpointError::Incomplete;
    let now = match live_source(from) {
        // One more batch, and java is not done with it.
        Err(ImportError::JavaCheckpoint(Incomplete(path))) => vec![path],
        now => now?.stores,
    };
    if let Some(new) = now.iter().find(|path| !stores.contains(path)) {
        return Err(ImportError::SourceWritten(new.display().to_string()));
    }

    // Open the freshly-imported tree to verify + build the report.
    let stores = OpenedStores::open_locked(data_dir, &Default::default())?;
    merge_java_checkpoint(&stores, data_dir)?;
    build_report(&stores, store_names, total_bytes)
}

/// Verify an already-populated `data_dir/database/`. Doesn't move any files;
/// just opens the stores and reads the head pointer + witness count.
pub fn verify_snapshot(data_dir: &Path) -> Result<ImportReport, ImportError> {
    let stores = OpenedStores::open(data_dir)?;
    // Enumerate what's actually on disk for the report.
    let db_root = crate::storage::resolve_db_root(data_dir);
    let mut names: Vec<String> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&db_root) {
        for entry in entries.flatten() {
            if entry.path().is_dir() {
                if let Some(name) = entry.file_name().to_str() {
                    names.push(name.to_string());
                }
            }
        }
    }
    names.sort();
    build_report(&stores, names, 0)
}

fn build_report(
    stores: &OpenedStores,
    store_names: Vec<String>,
    bytes_copied: u64,
) -> Result<ImportReport, ImportError> {
    use tron_chainbase::{DynamicPropertiesStore, WitnessStore};

    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let head_num = dp.latest_block_header_number().unwrap_or(0);
    let head_hash_hex = dp
        .latest_block_header_hash()
        .ok()
        .flatten()
        .map(hex_encode)
        .unwrap_or_default();
    let solid_num = dp.latest_solidified_block_num().unwrap_or(0);

    let ws = WitnessStore::new(stores.witnesses.clone());
    let witness_count = ws
        .all()
        .map_err(|e| ImportError::Verification(format!("witness scan: {e}")))?
        .len();

    let consistency_warnings = check_cross_store_consistency(stores, head_num);

    Ok(ImportReport {
        stores_imported: store_names.len(),
        bytes_copied,
        head_block_number: head_num,
        head_block_hash_hex: head_hash_hex,
        solidified_block_number: solid_num,
        witness_count,
        stores: store_names,
        left_out: Vec::new(),
        missing: Vec::new(),
        consistency_warnings,
    })
}

/// Cheap cross-store consistency probe — catches a snapshot whose stores
/// were captured at *different heights* (a live-node copy without a
/// quiescent flush). Such a snapshot opens and reads fine but silently
/// diverges from consensus the moment the node applies a block on top,
/// because the head pointer (in `properties`) describes one height while
/// the account / block stores hold another.
///
/// We check the head pointer (`properties`) against the block stores,
/// which is robust and O(1):
///   * the block at the head NUMBER (`block_index[head]`) must resolve to
///     the head HASH stored in `properties`, and
///   * that block must actually exist in the block store.
///
/// A mismatch means `properties` is at a different height than
/// `block-index` / `block` — definitive cross-store skew. (It can't prove
/// `account` is consistent too, but in practice the same copy that skews
/// the block stores skews the account store, and this is the cheap,
/// false-positive-free signal.) Returns a human-readable warning per
/// problem found; empty means the head is internally consistent.
/// Public entry for the daemon startup guard — same probe
/// [`check_cross_store_consistency`] runs after an import, exposed so
/// `runtime` can re-check on every boot (an operator may have imported
/// with an older binary, or copied a data dir in by hand).
pub fn startup_consistency_warnings(
    stores: &crate::storage::OpenedStores,
    head_num: i64,
) -> Vec<String> {
    check_cross_store_consistency(stores, head_num)
}

fn check_cross_store_consistency(
    stores: &crate::storage::OpenedStores,
    head_num: i64,
) -> Vec<String> {
    use tron_chainbase::{
        BlockIndexStore, BlockStore, DynamicPropertiesStore,
    };

    let mut warnings = Vec::new();
    if head_num <= 0 {
        return warnings; // pre-genesis / empty snapshot — nothing to cross-check.
    }
    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let Some(head_hash) = dp.latest_block_header_hash().ok().flatten() else {
        warnings.push(format!(
            "properties says head #{head_num} but carries no head hash (skewed/partial snapshot)"
        ));
        return warnings;
    };
    let head_id = tron_types::BlockId::from_raw(head_hash);

    let index = BlockIndexStore::new(stores.block_index.clone());
    match index.get(head_num) {
        Ok(indexed) if indexed == head_id => {}
        Ok(indexed) => warnings.push(format!(
            "head pointer skew: properties head #{head_num} = {} but block-index[#{head_num}] = {} \
             — the snapshot's stores are at DIFFERENT heights (likely a live-node copy without a \
             quiescent flush); the node will diverge from consensus. Re-import from a consistent \
             snapshot (stop the source node before copying, or use its snapshot export).",
            hex_encode(*head_id.as_bytes()),
            hex_encode(*indexed.as_bytes()),
        )),
        Err(e) => warnings.push(format!(
            "head pointer skew: properties head #{head_num} but block-index[#{head_num}] is \
             unreadable ({e}) — cross-store-inconsistent snapshot; re-import from a consistent source."
        )),
    }

    let block_store = BlockStore::new(stores.blocks.clone());
    if block_store.get(&head_id).is_err() {
        warnings.push(format!(
            "head pointer skew: properties head #{head_num} ({}) is absent from the block store \
             — cross-store-inconsistent snapshot; re-import from a consistent source.",
            hex_encode(*head_id.as_bytes()),
        ));
    }
    warnings
}

/// Recursive `std::fs::copy` walk. Returns the total bytes copied so
/// the report can surface "imported 14.2 GiB in 2m13s".
fn copy_dir_recursive(src: &Path, dest: &Path) -> Result<u64, ImportError> {
    std::fs::create_dir_all(dest).map_err(|e| ImportError::Io {
        path: dest.to_path_buf(),
        source: e,
    })?;
    let mut total: u64 = 0;
    let entries = std::fs::read_dir(src).map_err(|e| ImportError::Io {
        path: src.to_path_buf(),
        source: e,
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| ImportError::Io {
            path: src.to_path_buf(),
            source: e,
        })?;
        let src_path = entry.path();
        let dest_path = dest.join(entry.file_name());
        let ty = entry.file_type().map_err(|e| ImportError::Io {
            path: src_path.clone(),
            source: e,
        })?;
        if ty.is_dir() {
            total += copy_dir_recursive(&src_path, &dest_path)?;
        } else if ty.is_file() {
            total += std::fs::copy(&src_path, &dest_path).map_err(|e| ImportError::Io {
                path: dest_path.clone(),
                source: e,
            })?;
        } else if ty.is_symlink() {
            // Resolve the symlink and copy the target file. We don't
            // re-create the symlink — the snapshot's internal symlinks
            // would point at paths that don't exist in the destination.
            let target = std::fs::read_link(&src_path).map_err(|e| ImportError::Io {
                path: src_path.clone(),
                source: e,
            })?;
            let resolved = if target.is_absolute() {
                target
            } else {
                src.join(target)
            };
            let meta = std::fs::metadata(&resolved).map_err(|e| ImportError::Io {
                path: src_path.clone(),
                source: e,
            })?;
            if meta.is_dir() {
                total += copy_dir_recursive(&resolved, &dest_path)?;
            } else if meta.is_file() {
                total += std::fs::copy(&resolved, &dest_path).map_err(|e| ImportError::Io {
                    path: dest_path.clone(),
                    source: e,
                })?;
            }
        }
    }
    Ok(total)
}

fn hex_encode(b: [u8; 32]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in &b {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(label: &str) -> PathBuf {
        let mut p = std::env::temp_dir();
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        p.push(format!("tron-snap-{label}-{nanos}"));
        p
    }

    fn cleanup(p: &Path) {
        let _ = std::fs::remove_dir_all(p);
    }

    /// Build a `.tar` at `path` from a builder closure.
    fn build_tar(path: &Path, f: impl FnOnce(&mut tar::Builder<std::fs::File>)) {
        let file = std::fs::File::create(path).unwrap();
        let mut b = tar::Builder::new(file);
        f(&mut b);
        b.finish().unwrap();
    }

    /// A `..` entry must be refused with an explicit error, not
    /// silently skipped, and must not land outside the destination.
    #[test]
    fn extract_archive_rejects_parent_dir_traversal() {
        let dir = temp_dir("evil-dotdot");
        std::fs::create_dir_all(&dir).unwrap();
        let tar_path = dir.join("evil.tar");
        build_tar(&tar_path, |b| {
            let data = b"pwned";
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_entry_type(tar::EntryType::Regular);
            // Write the `..` path straight into the header's name field,
            // bypassing `set_path`'s own `..` guard — i.e. a hand-rolled
            // malicious archive, which is exactly the threat here.
            let name = b"../escape.txt";
            h.as_mut_bytes()[..name.len()].copy_from_slice(name);
            h.set_cksum();
            b.append(&h, &data[..]).unwrap();
        });
        let dest = dir.join("out");
        std::fs::create_dir_all(&dest).unwrap();

        let err = extract_archive(&tar_path, &dest).unwrap_err();
        assert!(matches!(err, ImportError::UnsafeArchiveEntry(_)), "got {err:?}");
        // `dest/../escape.txt` would be `dir/escape.txt` — must not exist.
        assert!(!dir.join("escape.txt").exists());
        cleanup(&dir);
    }

    /// A symlink entry is the escape primitive (the directory import
    /// that runs next would follow it out of the data dir). Refuse it.
    #[test]
    fn extract_archive_rejects_symlink_entry() {
        let dir = temp_dir("evil-symlink");
        std::fs::create_dir_all(&dir).unwrap();
        let tar_path = dir.join("evil.tar");
        build_tar(&tar_path, |b| {
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(tar::EntryType::Symlink);
            h.set_size(0);
            h.set_mode(0o777);
            b.append_link(&mut h, "db-link", "/tmp").unwrap();
        });
        let dest = dir.join("out");
        std::fs::create_dir_all(&dest).unwrap();

        let err = extract_archive(&tar_path, &dest).unwrap_err();
        assert!(matches!(err, ImportError::UnsafeArchiveEntry(_)), "got {err:?}");
        assert!(!dest.join("db-link").exists());
        cleanup(&dir);
    }

    /// A normal nested file extracts intact — the guard must not be
    /// overzealous.
    #[test]
    fn extract_archive_accepts_benign_nested_files() {
        let dir = temp_dir("benign-tar");
        std::fs::create_dir_all(&dir).unwrap();
        let tar_path = dir.join("ok.tar");
        build_tar(&tar_path, |b| {
            let mut dh = tar::Header::new_gnu();
            dh.set_entry_type(tar::EntryType::Directory);
            dh.set_size(0);
            dh.set_mode(0o755);
            b.append_data(&mut dh, "properties/", std::io::empty()).unwrap();
            let data = b"properties-data";
            let mut fh = tar::Header::new_gnu();
            fh.set_size(data.len() as u64);
            fh.set_mode(0o644);
            b.append_data(&mut fh, "properties/CURRENT", &data[..]).unwrap();
        });
        let dest = dir.join("out");
        std::fs::create_dir_all(&dest).unwrap();

        extract_archive(&tar_path, &dest).expect("benign archive extracts");
        let extracted = dest.join("properties").join("CURRENT");
        assert!(extracted.is_file());
        assert_eq!(std::fs::read(&extracted).unwrap(), b"properties-data");
        cleanup(&dir);
    }

    /// Build a minimum-viable "snapshot" by running `tron-node init`
    /// against a fresh data dir. Returns the path to the `database/`
    /// directory that's now populated with all the per-store RocksDB
    /// folders + the genesis-init state.
    fn build_minimal_snapshot() -> PathBuf {
        // The first account-asset store of a process is kept open until it ends:
        // let that be none of the databases made here, which are opened again.
        tron_chainbase::set_account_asset_backend(std::sync::Arc::new(tron_chainbase::MemBackend::new()));
        let data = temp_dir("source");
        std::fs::create_dir_all(&data).unwrap();
        let stores = OpenedStores::open(&data).expect("open stores");
        // Apply genesis so the snapshot has a head pointer + 27 SRs.
        use tron_chainbase::DynamicPropertiesStore;
        let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
        if dp.latest_block_header_number().is_none() {
            // Mirrors runtime::initialize_genesis — minimal version.
            use tron_chainbase::{BlockIndexStore, BlockStore};
            use tron_types::{build_genesis_block, genesis_block_id, mainnet_inputs};
            let inputs = mainnet_inputs();
            let block = build_genesis_block(&inputs);
            let id = genesis_block_id(&inputs);
            BlockStore::new(stores.blocks.clone()).put(&id, &block).unwrap();
            BlockIndexStore::new(stores.block_index.clone()).put(&id).unwrap();
            dp.save_latest_block_header_number(0);
            dp.save_latest_block_header_hash(id.as_bytes());
            dp.save_latest_solidified_block_num(0);
            // Apply allocations so witness_count > 0.
            let state = stores.to_state_backends();
            tron_executor::apply_genesis_allocations(
                &state,
                inputs.assets,
                tron_types::mainnet_witnesses(),
            ).unwrap();
        }
        // Drop the stores so RocksDB releases its locks before we copy.
        drop(stores);
        // Return the actual store root the node created (now `database/`).
        crate::storage::resolve_db_root(&data)
    }

    /// The cross-store consistency guard must PASS a snapshot whose head
    /// pointer agrees with the block stores, and FLAG one where the head
    /// pointer (properties) is at a different height than block-index —
    /// the signature of a live-node copy captured mid-write.
    #[serial_test::serial(snapshot)]
    #[test]
    fn consistency_check_flags_head_store_skew() {
        use tron_chainbase::{BlockIndexStore, BlockStore, DynamicPropertiesStore};
        use tron_types::{build_genesis_block, genesis_block_id, mainnet_inputs};

        let data = temp_dir("consistency");
        std::fs::create_dir_all(&data).unwrap();
        let stores = OpenedStores::open(&data).expect("open");
        let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
        let bi = BlockIndexStore::new(stores.block_index.clone());
        let bs = BlockStore::new(stores.blocks.clone());

        // A block id whose encoded height is 7 (first 8 bytes BE).
        let mut raw7 = [0u8; 32];
        raw7[..8].copy_from_slice(&7u64.to_be_bytes());
        raw7[8] = 0xab;
        let id7 = tron_types::BlockId::from_raw(raw7);
        // Store a real block under that id + index it at height 7.
        let inputs = mainnet_inputs();
        let block = build_genesis_block(&inputs);
        let _ = (genesis_block_id(&inputs),); // keep import used
        bs.put(&id7, &block).unwrap();
        bi.put(&id7).unwrap(); // indexes at id7.num() == 7

        // CONSISTENT: properties head #7 == block-index[7] == stored block.
        dp.save_latest_block_header_number(7);
        dp.save_latest_block_header_hash(id7.as_bytes());
        let clean = startup_consistency_warnings(&stores, 7);
        assert!(clean.is_empty(), "consistent snapshot wrongly flagged: {clean:?}");

        // SKEWED: bump the head pointer to #9 but leave block-index/block
        // at #7 — exactly what a mid-write live copy produces.
        dp.save_latest_block_header_number(9);
        let skewed = startup_consistency_warnings(&stores, 9);
        assert!(
            !skewed.is_empty(),
            "head-store skew not detected (head #9 but block-index has no #9)"
        );
        assert!(
            skewed.iter().any(|w| w.contains("skew") || w.contains("DIFFERENT heights") || w.contains("unreadable")),
            "warning lacks a skew explanation: {skewed:?}"
        );

        drop(stores);
        cleanup(&data);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_copy_round_trips_head_pointer_and_witnesses() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest");

        let report =
            import_from_directory(&snap_db, &dest, ImportMode::Copy, false).expect("import");

        assert!(report.stores_imported >= 20, "imported {}", report.stores_imported);
        assert_eq!(report.head_block_number, 0);
        assert_eq!(report.head_block_hash_hex.len(), 64);
        // mainnet_witnesses() seeds 27 SRs at genesis.
        assert_eq!(report.witness_count, 27);

        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// A java-tron data dir copied straight from a node carries a redo
    /// log (`tmp` V1 checkpoint) of its most-recent flush batch. Import
    /// must replay that batch into the planted stores — exactly as
    /// java's startup `recover` and its LiteFullNode tool do — or the
    /// base sits a flush behind the head pointer. Verify the replay
    /// lands the row and removes the merged checkpoint afterwards.
    #[serial_test::serial(snapshot)]
    #[test]
    fn import_replays_java_tmp_checkpoint_into_stores() {
        use tron_chainbase::{KvBackend, RocksDbBackend};

        let snap_db = build_minimal_snapshot();

        // Plant a java-format V1 checkpoint (`tmp`) inside the snapshot's
        // database dir with one PUT for the `account` store and one for
        // the skippable `trans-cache` store. Key envelope is
        // `[4-byte BE name length][db_name][real key]`; value is
        // `[operator byte][payload]` with operator 3 = java PUT.
        let simple_encode = |name: &str| -> Vec<u8> {
            let b = name.as_bytes();
            let mut r = (b.len() as u32).to_be_bytes().to_vec();
            r.extend_from_slice(b);
            r
        };
        let cp_key = |db: &str, key: &[u8]| -> Vec<u8> {
            let mut k = simple_encode(db);
            k.extend_from_slice(key);
            k
        };
        let put_val = |payload: &[u8]| -> Vec<u8> {
            let mut v = vec![3u8];
            v.extend_from_slice(payload);
            v
        };
        let mut acct_addr = [0u8; 21];
        acct_addr[0] = 0x41;
        acct_addr[20] = 0x7c;
        {
            let tmp = snap_db.join("tmp");
            std::fs::create_dir_all(&tmp).unwrap();
            let cp = RocksDbBackend::open(&tmp).unwrap();
            cp.put(&cp_key("account", &acct_addr), &put_val(b"checkpoint-account-row"))
                .unwrap();
            cp.put(&cp_key("trans-cache", b"txid"), &put_val(b"ignored"))
                .unwrap();
        }

        let dest = temp_dir("dest-java-cp");
        import_from_directory(&snap_db, &dest, ImportMode::Copy, false).expect("import");

        // The account row from the checkpoint must be present in the
        // imported account store.
        let stores = OpenedStores::open(&dest).expect("open imported");
        assert_eq!(
            stores.accounts.get(&acct_addr).unwrap().as_deref(),
            Some(b"checkpoint-account-row".as_ref()),
            "java checkpoint account row was not merged on import"
        );
        // The merged checkpoint store must be gone so a re-import does
        // not re-detect it.
        drop(stores);
        assert!(
            !crate::storage::resolve_db_root(&dest).join("tmp").exists(),
            "merged java tmp checkpoint should be removed after import"
        );

        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// An import takes the V2 batches as java's snapshot tool does, every one.
    /// One that is not whole, or is a link to nothing, fails the import; the
    /// batch before it is not taken for the latest.
    #[serial_test::serial(snapshot)]
    #[test]
    fn import_replays_every_java_batch_or_fails() {
        use tron_chainbase::{KvBackend, RocksDbBackend};
        let row = |key: &[u8]| [&[0, 0, 0, 10][..], b"properties", key].concat();
        for damage in ["none", "no CURRENT", "a linked batch", "a linked checkpoint"] {
            for mode in [ImportMode::Copy, ImportMode::Symlink, ImportMode::Move] {
                let snap_db = build_minimal_snapshot();
                let checkpoint = snap_db.join("checkpoint");
                let latest = checkpoint.join("1700000200001");
                for (batch, key) in [(checkpoint.join("1700000000000"), b"OLDER"), (latest.clone(), b"NEWER")] {
                    std::fs::create_dir_all(&batch).unwrap();
                    RocksDbBackend::open(&batch).unwrap().put(&row(key), &[3, 1]).unwrap();
                }
                let link_to_nothing = |path: &Path| {
                    std::fs::remove_dir_all(path).unwrap();
                    std::os::unix::fs::symlink("nowhere", path).unwrap();
                };
                match damage {
                    "no CURRENT" => std::fs::remove_file(latest.join("CURRENT")).unwrap(),
                    "a linked batch" => link_to_nothing(&latest),
                    "a linked checkpoint" => link_to_nothing(&checkpoint),
                    _ => {}
                }
                let dest = temp_dir("dest-java-batches");
                let result = import_from_directory(&snap_db, &dest, mode, false);
                assert_eq!(result.is_ok(), damage == "none", "{damage}, {mode:?}: {result:?}");
                let properties = crate::storage::resolve_db_root(&dest).join("properties");
                // An import that failed before it took this store has none.
                if properties.exists() {
                    let properties = RocksDbBackend::open_read_only(&properties).unwrap();
                    let replayed = (damage == "none").then(|| vec![1]);
                    for key in [b"OLDER", b"NEWER"] {
                        assert_eq!(properties.get(key).unwrap(), replayed, "{damage}, {mode:?}");
                    }
                }
                cleanup(snap_db.parent().unwrap());
                cleanup(&dest);
            }
        }
    }

    /// A file where a java checkpoint belongs is a checkpoint that was lost, not
    /// one that is not there. It is found before anything is moved or replaced.
    #[serial_test::serial(snapshot)]
    #[test]
    fn import_refuses_a_file_in_place_of_a_java_checkpoint() {
        use tron_chainbase::{KvBackend, RocksDbBackend};
        let mut wrong = Vec::new();
        for file in ["checkpoint", "tmp"] {
            for way in ["copy", "symlink", "move", "archive", "live"] {
                let snap_db = build_minimal_snapshot();
                if file == "checkpoint" {
                    // A sound V1 store must not take its place.
                    let v1 = RocksDbBackend::open(snap_db.join("tmp")).unwrap();
                    v1.put(&[&[0, 0, 0, 10][..], b"properties", b"OLD"].concat(), &[3, 1]).unwrap();
                }
                std::fs::write(snap_db.join(file), b"not a directory").unwrap();
                let archive = temp_dir("checkpoint-file").with_extension("tar");
                if way == "archive" {
                    build_tar(&archive, |builder| tar_dir(builder, &snap_db, "database").unwrap());
                }
                let dest = temp_dir("dest-checkpoint-file");
                let present = crate::storage::resolve_db_root(&dest).join("present");
                std::fs::create_dir_all(&present).unwrap();

                let result = match way {
                    "copy" => import_snapshot(&snap_db, &dest, ImportMode::Copy, true),
                    "symlink" => import_snapshot(&snap_db, &dest, ImportMode::Symlink, true),
                    "move" => import_snapshot(&snap_db, &dest, ImportMode::Move, true),
                    "archive" => import_snapshot(&archive, &dest, ImportMode::Copy, true),
                    _ => import_live(&snap_db, &dest, None, true),
                };
                if result.is_ok() {
                    wrong.push(format!("{file}, {way}: imported"));
                }
                if !present.exists() {
                    wrong.push(format!("{file}, {way}: the destination was replaced"));
                }
                if !snap_db.join("account").exists() || !snap_db.join(file).exists() {
                    wrong.push(format!("{file}, {way}: the source was moved"));
                }
                let _ = std::fs::remove_file(&archive);
                cleanup(snap_db.parent().unwrap());
                cleanup(&dest);
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// An unused store is one by its name and its place. Under `checkpoint` the
    /// same name is a batch that cannot be placed, and an import from anywhere
    /// refuses it before it moves or replaces anything.
    #[serial_test::serial(snapshot)]
    #[test]
    fn import_leaves_out_unused_stores_but_nothing_of_a_checkpoint() {
        use tron_chainbase::{KvBackend, RocksDbBackend};
        let store = |path: PathBuf, value: u8| {
            std::fs::create_dir_all(&path).unwrap();
            let key = [&[0, 0, 0, 10][..], b"properties", b"PROBE_KEY"].concat();
            RocksDbBackend::open(path).unwrap().put(&key, &[3, value]).unwrap();
        };
        let ways =
            ["copy", "symlink", "move", "live", "", "database", "output-directory/database", "./database", "other"];
        let mut wrong = Vec::new();
        for way in ways {
            for (first, latest) in [
                ("checkpoint/1700000000000", "checkpoint/1700000001000"),
                ("checkpoint/1700000000000", "checkpoint/recent-block"),
                ("tmp", "checkpoint/recent-block"),
                ("checkpoint/1700000000000", "checkpoint/database/recent-block"),
            ] {
                let sound = !latest.ends_with("recent-block");
                let batch = latest.trim_end_matches("/recent-block");
                let snap_db = build_minimal_snapshot();
                store(snap_db.join(first), 1);
                store(snap_db.join(latest), 2);
                store(snap_db.join("recent-block"), 3);
                let dest = temp_dir("dest-unused-batch");
                let database = crate::storage::resolve_db_root(&dest);
                std::fs::create_dir_all(database.join("present")).unwrap();
                let archive = temp_dir("unused-batch").with_extension("tar");
                let result = match way {
                    "copy" => import_snapshot(&snap_db, &dest, ImportMode::Copy, true),
                    "symlink" => import_snapshot(&snap_db, &dest, ImportMode::Symlink, true),
                    "move" => import_snapshot(&snap_db, &dest, ImportMode::Move, true),
                    "live" => import_live(&snap_db, &dest, None, true),
                    // The directories the archive has around the stores.
                    around => {
                        build_tar(&archive, |builder| tar_dir(builder, &snap_db, around).unwrap());
                        import_snapshot(&archive, &dest, ImportMode::Copy, true)
                    }
                };
                let what = format!("{way:?}, {first} and {latest}");
                match result {
                    Ok(_) if !sound => wrong.push(format!("{what}: imported")),
                    Ok(report) => {
                        assert_eq!(report.left_out, ["recent-block"], "{what}");
                        assert!(!database.join("recent-block").exists(), "{what}");
                        let properties = RocksDbBackend::open_read_only(database.join("properties")).unwrap();
                        assert_eq!(properties.get(b"PROBE_KEY").unwrap(), Some(vec![2]), "{what}");
                    }
                    Err(e) if sound => wrong.push(format!("{what}: {e}")),
                    Err(e) if !e.to_string().contains(batch) => {
                        wrong.push(format!("{what}: {e}"));
                    }
                    Err(_) => {}
                }
                if !sound && !database.join("present").exists() {
                    wrong.push(format!("{what}: the destination was replaced"));
                }
                if !sound && !snap_db.join("account").exists() {
                    wrong.push(format!("{what}: the source was moved"));
                }
                let _ = std::fs::remove_file(&archive);
                cleanup(snap_db.parent().unwrap());
                cleanup(&dest);
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The stores of a source that java-tron writes to are of different
    /// moments, and a batch that would make up for it can be gone before it is
    /// read. Whatever was written after the copy began, the import is refused,
    /// and the database that was there stays.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_written_to_during_a_live_import_is_refused() {
        use tron_chainbase::{KvBackend, RocksDbBackend};
        fn put(store: PathBuf, key: &[u8], value: &[u8]) {
            std::fs::create_dir_all(&store).unwrap();
            RocksDbBackend::open(store).unwrap().put(key, value).unwrap();
        }
        let row = |key: &[u8]| [&[0, 0, 0, 10][..], b"properties", key].concat();
        let (first, second) = ("checkpoint/1700000000000", "checkpoint/1700000001000");
        let mut wrong = Vec::new();
        for change in [
            "nothing",
            "a store is opened",
            "the first batch goes into the stores",
            "a batch comes and goes",
            "a batch comes",
            "a batch goes",
            "a batch is written to",
            "a batch is half removed",
            "a batch is half made",
            "a batch is damaged",
        ] {
            let snap_db = build_minimal_snapshot();
            put(snap_db.join("properties"), b"PROBE_KEY", b"base");
            put(snap_db.join(first), &row(b"PROBE_KEY"), b"\x03first");
            put(snap_db.join(second), &row(b"OTHER_KEY"), b"\x03other");
            let dest = temp_dir("dest-live-change");
            let database = crate::storage::resolve_db_root(&dest);
            std::fs::create_dir_all(database.join("present")).unwrap();

            let (from, mut copied, mut done) = (snap_db.clone(), Vec::new(), false);
            BEFORE_COPY.set(Some(Box::new(move |name| {
                if !done && copied.iter().any(|store| store == "properties") {
                    done = true;
                    let third = from.join("checkpoint/1700000002000");
                    match change {
                        "a store is opened" => drop(RocksDbBackend::open(from.join("properties")).unwrap()),
                        "the first batch goes into the stores" => {
                            put(from.join("properties"), b"PROBE_KEY", b"first");
                            std::fs::remove_dir_all(from.join(first)).unwrap();
                        }
                        "a batch comes and goes" => {
                            put(third.clone(), &row(b"PROBE_KEY"), b"\x03third");
                            put(from.join("properties"), b"PROBE_KEY", b"third");
                            std::fs::remove_dir_all(third).unwrap();
                        }
                        "a batch comes" => put(third, &row(b"PROBE_KEY"), b"\x03third"),
                        "a batch goes" => std::fs::remove_dir_all(from.join(first)).unwrap(),
                        "a batch is half removed" => std::fs::remove_file(from.join(first).join("CURRENT")).unwrap(),
                        "a batch is half made" => {
                            std::fs::create_dir_all(&third).unwrap();
                            std::fs::write(third.join("LOCK"), b"").unwrap();
                        }
                        "a batch is damaged" => std::fs::write(from.join(second).join("CURRENT"), b"x").unwrap(),
                        "a batch is written to" => put(from.join(second), &row(b"PROBE_KEY"), b"\x03second"),
                        _ => {}
                    }
                }
                copied.push(name.to_string());
            })));
            let result = import_live(&snap_db, &dest, None, true);
            BEFORE_COPY.set(None);

            let still = change == "nothing" || change == "a store is opened";
            match &result {
                Ok(_) if !still => wrong.push(format!("{change}: imported")),
                Err(e) if still => wrong.push(format!("{change}: {e}")),
                // Damage is not told as something java wrote.
                Err(e) if e.to_string().contains("was written to") == (change == "a batch is damaged") => {
                    wrong.push(format!("{change}: {e}"));
                }
                _ => {}
            }
            if database.join("present").exists() == still {
                wrong.push(format!("{change}: the destination was {}", if still { "kept" } else { "replaced" }));
            }
            if result.is_err() {
                let mut left: Vec<_> = std::fs::read_dir(&dest).unwrap().map(|e| e.unwrap().file_name()).collect();
                left.retain(|name| name != ".lock");
                if left != ["database"] {
                    wrong.push(format!("{change}: left behind {left:?}"));
                }
            }
            let goes = change == "the first batch goes into the stores" || change == "a batch goes";
            if snap_db.join(first).exists() == goes {
                wrong.push(format!("{change}: the import itself changed the source"));
            }
            if change.contains("half") || change.contains("damaged") {
                cleanup(snap_db.parent().unwrap());
                cleanup(&dest);
                continue;
            }
            // The source is still now: once more, and it is whole.
            import_live(&snap_db, &dest, None, true).unwrap();
            let probe = RocksDbBackend::open_read_only(database.join("properties")).unwrap().get(b"PROBE_KEY").unwrap();
            let expected: &[u8] = match change {
                "a batch comes and goes" | "a batch comes" => {
                    // The first batch is still there and goes over a third that is not.
                    if change == "a batch comes" { b"third" } else { b"first" }
                }
                "a batch goes" => b"base",
                "a batch is written to" => b"second",
                _ => b"first",
            };
            if probe.as_deref() != Some(expected) {
                wrong.push(format!("{change}: the second import has {probe:?}"));
            }
            cleanup(snap_db.parent().unwrap());
            cleanup(&dest);
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The replaced state in a data directory: a file in the database and in
    /// each directory beside it, and the record of the final blocks it has lost.
    fn put_state(data_dir: &Path) -> Vec<&'static str> {
        let kit: Vec<_> = ["database"].into_iter().chain(RECORDS).chain(REPLACED_STATE_DIRS).collect();
        for name in &kit {
            let control = control_of(data_dir, name);
            std::fs::create_dir_all(control.parent().unwrap()).unwrap();
            std::fs::write(control, name).unwrap();
        }
        kit
    }

    /// The file that says whether this part of the state is in `at`.
    fn control_of(at: &Path, name: &str) -> PathBuf {
        if RECORDS.contains(&name) { at.join(name) } else { at.join(name).join("control") }
    }

    /// Those whose file is in `at`.
    fn state_in(at: &Path, kit: &[&'static str]) -> Vec<&'static str> {
        let there = |name: &&&str| std::fs::read(control_of(at, name)).is_ok_and(|b| b == name.as_bytes());
        kit.iter().filter(there).copied().collect()
    }

    /// Puts a new database of one file in the place of the state in `data_dir`.
    fn replace_with_new(data_dir: &Path) -> Result<(), ImportError> {
        let built = data_dir.join(".live-import/database");
        std::fs::create_dir_all(&built).unwrap();
        std::fs::write(built.join("new"), b"new").unwrap();
        replace_state(data_dir, &built)
    }

    /// Every way to import from `from`, over what `data_dir` has.
    fn import_as(way: &str, from: &Path, data_dir: &Path, force: bool) -> Result<ImportReport, ImportError> {
        match ImportMode::from_str(way) {
            Some(mode) => import_snapshot(from, data_dir, mode, force),
            None => import_live(from, data_dir, None, force),
        }
    }

    fn import_by(way: &str, from: &Path, data_dir: &Path) -> Result<ImportReport, ImportError> {
        match way {
            "archive" => {
                let archive = temp_dir("by").with_extension("tar");
                build_tar(&archive, |builder| tar_dir(builder, from, "database").unwrap());
                let result = import_snapshot(&archive, data_dir, ImportMode::Copy, true);
                let _ = std::fs::remove_file(&archive);
                result
            }
            _ => import_as(way, from, data_dir, true),
        }
    }

    /// Without `force` a database is not replaced, also when it came while the
    /// source was read.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_database_that_came_late_is_not_replaced() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-late");
        let late = dest.join("database/LATE");
        let to_come = late.clone();
        BEFORE_COPY.set(Some(Box::new(move |_| {
            std::fs::create_dir_all(to_come.parent().unwrap()).unwrap();
            std::fs::write(&to_come, b"late").unwrap();
            for name in RECORDS {
                std::fs::write(to_come.parent().unwrap().with_file_name(name), b"{}").unwrap();
            }
        })));
        let result = import_live(&snap_db, &dest, None, false);
        BEFORE_COPY.set(None);
        assert!(late.exists(), "{result:?}");
        for name in RECORDS {
            assert!(dest.join(name).exists(), "{name} is of the database that came");
        }
        assert!(matches!(result, Err(ImportError::DestinationPopulated)), "{result:?}");
        assert!(!dest.join(".replaced").exists());
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// Nobody imports where another works: a node of any version that has a store
    /// of the database open, or a second import.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_data_directory_in_use_is_not_imported_into() {
        use tron_chainbase::RocksDbBackend;
        let snap_db = build_minimal_snapshot();
        let mut wrong = Vec::new();
        for way in ["copy", "symlink", "archive", "live", "live, opened late", "live, a second", "move"] {
            let dest = temp_dir("dest-in-use");
            let kit = put_state(&dest);
            let account = dest.join("database/account");
            drop(RocksDbBackend::open(&account).unwrap());
            let result = match way {
                "live, opened late" => {
                    let mut held = None;
                    BEFORE_COPY.set(Some(Box::new(move |_| {
                        held.get_or_insert_with(|| RocksDbBackend::open(&account).unwrap());
                    })));
                    let result = import_live(&snap_db, &dest, None, true);
                    BEFORE_COPY.set(None);
                    result.map(|_| ()).map_err(|e| e.to_string())
                }
                "live, a second" => {
                    // The second one's answer is the one looked at.
                    let (from, to) = (snap_db.clone(), dest.clone());
                    let answers = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
                    let said = answers.clone();
                    BEFORE_COPY.set(Some(Box::new(move |_| {
                        for way in ["copy", "archive"] {
                            said.lock().unwrap().push(import_by(way, &from, &to).map(|_| ()).map_err(|e| e.to_string()));
                        }
                        said.lock().unwrap().push(OpenedStores::open(&to).map(|_| ()).map_err(|e| e.to_string()));
                        // Once is enough.
                        panic!("the first import ends here");
                    })));
                    let ended = std::panic::catch_unwind(|| import_live(&snap_db, &dest, None, true).map(|_| ()));
                    BEFORE_COPY.set(None);
                    assert!(ended.is_err());
                    let answers = answers.lock().unwrap();
                    assert_eq!(answers.len(), 3);
                    answers.iter().find(|answer| answer.is_ok()).unwrap_or(&answers[0]).clone()
                }
                _ => {
                    let held = RocksDbBackend::open(&account).unwrap();
                    let result = import_by(way, &snap_db, &dest).map(|_| ()).map_err(|e| e.to_string());
                    drop(held);
                    result
                }
            };
            let expected = if way == "live, a second" { "works in" } else { "account" };
            if !result.as_ref().is_err_and(|e| e.contains(expected)) {
                wrong.push(format!("{way}: {result:?}"));
            }
            if state_in(&dest, &kit) != kit || !dest.join("database/account/CURRENT").exists() {
                wrong.push(format!("{way}: of the old state only {:?} is left", state_in(&dest, &kit)));
            }
            if !snap_db.join("account/CURRENT").exists() {
                wrong.push(format!("{way}: the source was moved"));
                break;
            }
            cleanup(&dest);
        }
        cleanup(snap_db.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A move takes the stores away from whoever has them open.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_in_use_is_not_moved() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-source-in-use");
        let kit = put_state(&dest);
        let held = tron_chainbase::RocksDbBackend::open(snap_db.join("account")).unwrap();
        let result = import_by("move", &snap_db, &dest);
        drop(held);
        assert!(result.as_ref().is_err_and(|e| e.to_string().contains("account")), "{result:?}");
        assert!(snap_db.join("account/CURRENT").exists() && snap_db.join("block/CURRENT").exists());
        assert_eq!(state_in(&dest, &kit), kit);
        import_by("move", &snap_db, &dest).unwrap();
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// An empty store in the place of one that is missing is another state. Only
    /// the history a lite snapshot of java leaves out may be missing.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_without_a_store_is_refused_by_its_name() {
        let mut wrong = Vec::new();
        for way in ["copy", "symlink", "archive", "live", "move"] {
            let snap_db = build_minimal_snapshot();
            for (store, what) in [("account", ""), ("properties", ""), ("witness", "CURRENT"), ("balance-trace", "CURRENT")] {
                let (path, aside) = (snap_db.join(store).join(what), snap_db.parent().unwrap().join("aside"));
                std::fs::rename(&path, &aside).unwrap();
                let dest = temp_dir("dest-missing");
                let kit = put_state(&dest);
                let result = import_by(way, &snap_db, &dest).map(|_| ()).map_err(|e| e.to_string());
                // An archive without `properties` is not found to be a snapshot.
                let named = |e: &String| e.contains(store) || (way == "archive" && store == "properties");
                if !result.as_ref().is_err_and(named) {
                    wrong.push(format!("{way} without {store}/{what}: {result:?}"));
                }
                if state_in(&dest, &kit) != kit {
                    wrong.push(format!("{way} without {store}/{what}: the old state is gone"));
                }
                if path.exists() || !snap_db.join("block/CURRENT").exists() {
                    wrong.push(format!("{way} without {store}/{what}: the source was changed"));
                    cleanup(&path);
                }
                cleanup(&dest);
                if !snap_db.join("block/CURRENT").exists() {
                    break;
                }
                std::fs::rename(&aside, &path).unwrap();
            }
            if snap_db.join("block/CURRENT").exists() {
                let history = ["transactionRetStore", "transactionHistoryStore", "balance-trace"];
                history.iter().for_each(|name| cleanup(&snap_db.join(name)));
                let dest = temp_dir("dest-lite");
                let report = format!("{:?}", import_by(way, &snap_db, &dest));
                if !report.starts_with("Ok") || !history.iter().all(|name| report.contains(name)) {
                    wrong.push(format!("{way} without history: {report}"));
                }
                cleanup(&dest);
            }
            cleanup(snap_db.parent().unwrap());
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The slim copy this node makes of its database is a whole source.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_lite_copy_of_this_node_is_imported() {
        let snap_db = build_minimal_snapshot();
        let (lite, dest) = (temp_dir("lite"), temp_dir("dest-of-lite"));
        crate::admin::db_lite(snap_db.parent().unwrap(), &lite, 10).unwrap();
        for way in ["live", "copy"] {
            assert_eq!(import_by(way, &lite.join("database"), &dest).unwrap().witness_count, 27, "{way}");
        }
        cleanup(snap_db.parent().unwrap());
        cleanup(&lite);
        cleanup(&dest);
    }

    /// Nothing an import clears or replaces is taken for its source, and what an
    /// earlier one left is not deleted.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_among_what_is_cleared_stays() {
        let mut wrong = Vec::new();
        let mut data = build_minimal_snapshot().parent().unwrap().to_path_buf();
        for way in ["live", "live, its cache", "copy", "move"] {
            for place in [
                ".live-import/database",
                ".live-import-cache/database",
                ".snapshot-extract/database",
                "archive/snap/database",
                "index",
            ] {
                // The only snapshot goes there and comes back.
                let from = data.join(place);
                std::fs::create_dir_all(from.parent().unwrap()).unwrap();
                std::fs::rename(data.join("database"), &from).unwrap();
                let result = if way == "live, its cache" {
                    // The data directory of another node, this one only for the scratch files.
                    let other = temp_dir("dest-other");
                    let result = import_live(&from, &other, Some(&data), true);
                    cleanup(&other);
                    result
                } else {
                    import_by(way, &from, &data)
                };
                let allowed = way == "live, its cache" && place != ".live-import-cache/database";
                if result.is_ok() != allowed {
                    wrong.push(format!("{way} from {place}: {:?}", result.map(|r| r.stores_imported)));
                }
                if from.join("account/CURRENT").exists() && from.join("block/CURRENT").exists() {
                    cleanup(&data.join("database"));
                    std::fs::rename(&from, data.join("database")).unwrap();
                } else {
                    wrong.push(format!("{way} from {place}: the source is gone"));
                    cleanup(&data);
                    data = build_minimal_snapshot().parent().unwrap().to_path_buf();
                }
            }
        }
        // What an import that was killed left.
        let dest = temp_dir("dest-leftover");
        for left in [".live-import", ".live-import-cache", ".snapshot-extract"] {
            std::fs::create_dir_all(dest.join(left)).unwrap();
            std::fs::write(dest.join(left).join("control"), b"left").unwrap();
        }
        for way in ["live", "archive"] {
            import_by(way, &data.join("database"), &dest).unwrap();
            for left in [".live-import", ".live-import-cache", ".snapshot-extract"] {
                if !dest.join(left).join("control").exists() {
                    wrong.push(format!("{way}: {left} was deleted"));
                }
            }
        }
        cleanup(&data);
        cleanup(&dest);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The head and the witnesses of the database in `data_dir`.
    fn state_of(data_dir: &Path) -> (String, usize) {
        let report = verify_snapshot(data_dir).map(|r| (r.head_block_hash_hex, r.witness_count));
        report.unwrap_or_else(|e| (e.to_string(), 0))
    }

    /// Everything in `dirs`: what is in each file and where each link leads.
    fn all_in(dirs: &[&Path]) -> std::collections::BTreeMap<PathBuf, Vec<u8>> {
        use std::os::unix::ffi::OsStringExt;
        let mut all = std::collections::BTreeMap::new();
        let mut ahead: Vec<PathBuf> = dirs.iter().map(|dir| dir.to_path_buf()).collect();
        while let Some(path) = ahead.pop() {
            let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
            let what = if kind.is_symlink() {
                std::fs::read_link(&path).unwrap().into_os_string().into_vec()
            } else if kind.is_dir() {
                ahead.extend(std::fs::read_dir(&path).unwrap().map(|entry| entry.unwrap().path()));
                Vec::new()
            } else {
                std::fs::read(&path).unwrap()
            };
            all.insert(path, what);
        }
        all
    }

    /// A data directory with a copy of `database`, sooner made than a new one.
    fn copy_of(database: &Path, label: &str) -> PathBuf {
        let data = temp_dir(label);
        copy_dir_recursive(database, &data.join("database")).unwrap();
        data
    }

    fn link(to: &Path, at: &Path) {
        std::fs::create_dir_all(at.parent().unwrap()).unwrap();
        std::os::unix::fs::symlink(to, at).unwrap();
    }

    /// Moves `entry` to `to` and leaves a link in its place, which leads there
    /// through each of `hops`.
    fn put_behind(entry: &Path, hops: &[PathBuf], to: &Path) {
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::rename(entry, to).unwrap();
        let mut at = entry;
        for next in hops.iter().map(PathBuf::as_path).chain([to]) {
            link(next, at);
            at = next;
        }
    }

    /// A table of `store`. Its other files are made anew by every opening, and
    /// are no links then.
    fn table_of(store: &Path) -> PathBuf {
        let mut files = std::fs::read_dir(store).unwrap().map(|entry| entry.unwrap().path());
        files.find(|path| path.extension().is_some_and(|e| e == "sst")).unwrap()
    }

    /// Two databases, `data` and `source`, and a directory beside them, `other`:
    /// the source is linked to what an import into `data` clears.
    fn linked_source(case: &str, database: &Path) -> [PathBuf; 3] {
        let [data, source, other] = [copy_of(database, "data"), copy_of(database, "linked"), temp_dir("other")];
        std::fs::create_dir_all(&other).unwrap();
        let stores = source.join("database");
        let witness = stores.join("witness");
        let replaced = data.join("database/witness");
        let record = data.join("archive/witness");
        let table = table_of(&witness);
        let name = table.file_name().unwrap();
        match case {
            "imported by symlink" => {
                cleanup(&source);
                import_snapshot(&data.join("database"), &source, ImportMode::Symlink, false).unwrap();
            }
            "a store" => {
                cleanup(&witness);
                link(&replaced, &witness);
            }
            "a store beside" => put_behind(&witness, &[], &record),
            "a file" => put_behind(&table, &[], &data.join("index").join(name)),
            "through a store" => {
                cleanup(&replaced);
                put_behind(&witness, &[replaced], &other.join("witness"));
            }
            "through a store beside" => put_behind(&witness, &[record], &other.join("witness")),
            "through a relative link" => {
                let hop = other.join("hop");
                put_behind(&witness, &[hop.clone(), record], &other.join("witness"));
                std::fs::remove_file(&hop).unwrap();
                link(&Path::new("..").join(data.file_name().unwrap()).join("archive/witness"), &hop);
            }
            "through a directory" => {
                std::fs::create_dir_all(other.join("stores")).unwrap();
                std::fs::rename(&witness, other.join("stores/witness")).unwrap();
                link(&other.join("stores"), &data.join("archive/stores"));
                link(&data.join("archive/stores/witness"), &witness);
            }
            "through a file" => put_behind(&table, &[data.join("index").join(name)], &other.join(name)),
            "the source itself" => put_behind(&stores, &[data.join("archive/source")], &other.join("database")),
            "a link to nothing" => link(Path::new("nowhere"), &witness.join("extra")),
            "a link in a circle" => link(&stores, &witness.join("extra")),
            _ => unreachable!(),
        }
        [data, source, other]
    }

    /// A store can be a link, and so can a file of one, as an import by
    /// `symlink` makes them: what counts is where the rows really are, and every
    /// link on the way there.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_linked_to_what_is_replaced_is_refused() {
        let database = build_minimal_snapshot();
        assert_eq!(state_of(database.parent().unwrap()).1, 27);
        let mut wrong = Vec::new();
        for case in [
            "imported by symlink",
            "a store",
            "a store beside",
            "a file",
            "through a store",
            "through a store beside",
            "through a relative link",
            "through a directory",
            "through a file",
            "the source itself",
            "a link to nothing",
            "a link in a circle",
        ] {
            // What one way leaves as it was is good for the next.
            let mut ready = None;
            for way in ["copy", "symlink", "move", "live"] {
                let (dirs, states, before) = ready.take().unwrap_or_else(|| {
                    let dirs = linked_source(case, &database);
                    let states = [state_of(&dirs[0]), state_of(&dirs[1])];
                    assert!(states.iter().all(|state| state.1 == 27), "{case}: {states:?}");
                    let before = all_in(&dirs.each_ref().map(PathBuf::as_path));
                    (dirs, states, before)
                });
                let says = if case.starts_with("a link") { "extra" } else { "cleared or replaced" };
                match import_by(way, &dirs[1].join("database"), &dirs[0]) {
                    Ok(report) => wrong.push(format!("{case}, {way}: imported, {} witnesses", report.witness_count)),
                    Err(e) if !e.to_string().contains(says) => wrong.push(format!("{case}, {way}: {e}")),
                    Err(_) => {}
                }
                let same = all_in(&dirs.each_ref().map(PathBuf::as_path)) == before;
                if !same || way == "live" {
                    let after = [state_of(&dirs[0]), state_of(&dirs[1])];
                    if !same || after != states {
                        wrong.push(format!("{case}, {way}: not as it was, {after:?}"));
                    }
                    dirs.iter().for_each(|dir| cleanup(dir));
                } else {
                    ready = Some((dirs, states, before));
                }
            }
        }
        cleanup(database.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// What a cut change of branch leaves in `data_dir`.
    fn cut_a_change_in(data_dir: &Path) -> PathBuf {
        let id = |height: u64| tron_types::BlockId::from_raw([&height.to_be_bytes()[..], &[7; 24]].concat().try_into().unwrap());
        let left = crate::cut_change::Left { common: id(1), blocks: vec![id(2)], to: None };
        crate::cut_change::write(data_dir, &left).unwrap();
        data_dir.join(crate::cut_change::FILE)
    }

    /// Whoever's stores are read has to have finished with them, however the way to
    /// them goes. `force` gives up the destination, not the source.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_with_an_unfinished_change_is_refused_and_stays() {
        let database = build_minimal_snapshot();
        let mut wrong = Vec::new();
        for case in [
            "its database, to an empty place",
            "its database",
            "its database, by dots",
            "through a link to the data directory",
            "a link to its database",
            "its database is a link",
            "a link to that link",
            "one store of it by a link",
        ] {
            for way in ["copy", "symlink", "live", "move"] {
                let (src, other) = (copy_of(&database, "unfinished"), temp_dir("beside"));
                let (of_src, stores) = (src.join("database"), other.join("stores"));
                std::fs::create_dir_all(&other).unwrap();
                let from = match case {
                    "its database, by dots" => of_src.join("witness/.."),
                    "through a link to the data directory" => {
                        link(&src, &other.join("data"));
                        other.join("data/database")
                    }
                    "a link to its database" => {
                        link(&of_src, &stores);
                        stores
                    }
                    "its database is a link" => {
                        put_behind(&of_src, &[], &stores);
                        of_src
                    }
                    "a link to that link" => {
                        put_behind(&of_src, &[], &stores);
                        link(&of_src, &other.join("again"));
                        other.join("again")
                    }
                    "one store of it by a link" => {
                        copy_dir_recursive(&database, &other.join("database")).unwrap();
                        cleanup(&other.join("database/witness"));
                        link(&of_src.join("witness"), &other.join("database/witness"));
                        other.join("database")
                    }
                    _ => of_src,
                };
                let force = case != "its database, to an empty place";
                let dest = temp_dir("dest-unfinished");
                std::fs::create_dir_all(&dest).unwrap();
                if force {
                    copy_dir_recursive(&database, &dest.join("database")).unwrap();
                    put_state(&dest);
                }
                std::fs::write(dest.join(".lock"), b"").unwrap();
                let marker = src.join("assisted-sync").join(if way == "copy" { "incoming.pb" } else { "rewind.json" });
                if way == "move" {
                    cut_a_change_in(&src);
                } else {
                    std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
                    std::fs::write(&marker, b"unfinished").unwrap();
                }

                let before = all_in(&[&src, &other, &dest]);
                // To read all of it first would take hours.
                let read = std::rc::Rc::new(std::cell::Cell::new(false));
                let of_copy = read.clone();
                BEFORE_COPY.set(Some(Box::new(move |_| of_copy.set(true))));
                let result = import_as(way, &from, &dest, force).map(|r| r.witness_count).map_err(|e| e.to_string());
                BEFORE_COPY.set(None);
                let told = |why: &String| match way {
                    "move" => why.contains("a stop has cut a change of branch above block 1"),
                    _ => why.contains(marker.to_str().unwrap()) && why.contains("not finished"),
                };
                let same = all_in(&[&src, &other, &dest]) == before;
                if !result.as_ref().is_err_and(told) || !same || read.get() {
                    wrong.push(format!("{case}, {way}: {result:?}, all as it was: {same}, rows were read: {}", read.get()));
                }
                [&src, &other, &dest].into_iter().for_each(|dir| cleanup(dir));
            }
        }
        cleanup(database.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The change can begin while the rows are read.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_change_begun_at_the_source_during_a_live_import_is_seen() {
        let database = build_minimal_snapshot();
        let dest = copy_of(&database, "dest-begun");
        let kit = put_state(&dest);
        let marker = database.parent().unwrap().join("assisted-sync/incoming.pb");
        let to_come = marker.clone();
        BEFORE_COPY.set(Some(Box::new(move |_| {
            std::fs::create_dir_all(to_come.parent().unwrap()).unwrap();
            std::fs::write(&to_come, b"unfinished").unwrap();
        })));
        let result = import_live(&database, &dest, None, true).map(|r| r.witness_count).map_err(|e| e.to_string());
        BEFORE_COPY.set(None);
        assert!(result.as_ref().is_err_and(|why| why.contains(marker.to_str().unwrap())), "{result:?}");
        assert_eq!(state_in(&dest, &kit), kit);
        cleanup(database.parent().unwrap());
        cleanup(&dest);
    }

    /// What is unfinished at the destination goes with the state that is replaced,
    /// also when the source lies in the same data directory.
    #[serial_test::serial(snapshot)]
    #[test]
    fn an_unfinished_change_of_the_destination_does_not_count_as_the_sources() {
        let database = build_minimal_snapshot();
        let mut wrong = Vec::new();
        for way in ["copy", "symlink", "live", "move", "archive"] {
            for within in [false, true] {
                let (dest, src) = (copy_of(&database, "dest-of-force"), temp_dir("finished"));
                let source = if within { dest.join("unpacked") } else { src.clone() };
                std::fs::create_dir_all(source.join("assisted-sync")).unwrap();
                copy_dir_recursive(&database, &source.join("database")).unwrap();
                let marker = dest.join("assisted-sync/rewind.json");
                std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
                std::fs::write(&marker, b"unfinished").unwrap();
                let note = cut_a_change_in(&dest);
                let result = if way == "archive" {
                    let archive = source.join("snapshot.tar");
                    build_tar(&archive, |builder| tar_dir(builder, &source.join("database"), "database").unwrap());
                    import_snapshot(&archive, &dest, ImportMode::Copy, true)
                } else {
                    import_as(way, &source.join("database"), &dest, true)
                };
                let result = result.map(|r| r.witness_count).map_err(|e| e.to_string());
                if result != Ok(27) || marker.exists() || note.exists() {
                    let left = [marker.exists(), note.exists()];
                    wrong.push(format!("{way}, within {within}: {result:?}, still there: {left:?}"));
                }
                cleanup(&dest);
                cleanup(&src);
            }
        }
        cleanup(database.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Links to anywhere else are followed, also those that name their target
    /// from where they are.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_linked_to_elsewhere_is_imported() {
        let elsewhere = build_minimal_snapshot();
        let expected = state_of(elsewhere.parent().unwrap());
        assert_eq!(expected.1, 27, "{expected:?}");
        let mut wrong = Vec::new();
        for relative in [false, true] {
            for way in ["copy", "symlink", "live", "move"] {
                let source = temp_dir("links");
                for store in std::fs::read_dir(&elsewhere).unwrap() {
                    let store = store.unwrap();
                    let up = Path::new("../..").join(elsewhere.strip_prefix(source.parent().unwrap()).unwrap());
                    let to = if relative { up } else { elsewhere.clone() }.join(store.file_name());
                    link(&to, &source.join("database").join(store.file_name()));
                }
                let dest = temp_dir("dest-of-links");
                let kit = put_state(&dest);
                let result = import_by(way, &source.join("database"), &dest).map(|r| r.witness_count);
                let state = state_of(&dest);
                if !matches!(result, Ok(27)) || state != expected || !state_in(&dest, &kit).is_empty() {
                    wrong.push(format!("{way}, relative {relative}: {result:?}, {state:?}"));
                }
                if state_of(elsewhere.parent().unwrap()) != expected {
                    wrong.push(format!("{way}, relative {relative}: what the links led to is not as it was"));
                }
                cleanup(&source);
                cleanup(&dest);
            }
        }
        cleanup(elsewhere.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A link that leads to what is moved with it, or that names its target from
    /// where it is, would lead nowhere after a move. A copy has no such trouble.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_source_linked_to_itself_is_copied_and_not_moved() {
        let database = build_minimal_snapshot();
        let expected = state_of(database.parent().unwrap());
        assert_eq!(expected.1, 27, "{expected:?}");
        let mut wrong = Vec::new();
        for case in [
            "a table of the same store",
            "a table of another store",
            "another store",
            "through another store",
            "from outside",
            "a relative link",
        ] {
            let dirs = [copy_of(&database, "data"), copy_of(&database, "itself"), temp_dir("other")];
            let [data, source, other] = &dirs;
            std::fs::create_dir_all(other).unwrap();
            let stores = source.join("database");
            let witness = stores.join("witness");
            let table = table_of(&witness);
            let name = table.file_name().unwrap();
            match case {
                "a table of the same store" => put_behind(&table, &[], &witness.join("real-table")),
                "a table of another store" => put_behind(&table, &[], &stores.join("account/real-table")),
                "another store" => put_behind(&witness, &[], &stores.join("witness-2")),
                "through another store" => put_behind(&table, &[stores.join("account/hop")], &other.join(name)),
                "from outside" => {
                    put_behind(&witness, &[], &other.join("witness"));
                    put_behind(&other.join("witness").join(name), &[], &stores.join("account/real-table"));
                }
                _ => {
                    std::fs::rename(&table, stores.join("real-table")).unwrap();
                    link(Path::new("../real-table"), &table);
                }
            }
            assert_eq!([state_of(data), state_of(source)], [expected.clone(), expected.clone()], "{case}");
            let before = all_in(&[data, source, other]);
            match import_by("move", &stores, data) {
                Ok(report) => wrong.push(format!("{case}: moved, {} witnesses", report.witness_count)),
                Err(e) if !e.to_string().contains("--mode copy") => wrong.push(format!("{case}: {e}")),
                Err(_) => {}
            }
            if all_in(&[data, source, other]) == before {
                let copied = import_by("copy", &stores, data).map(|r| r.witness_count);
                let states = [state_of(data), state_of(source)];
                if !matches!(copied, Ok(27)) || states != [expected.clone(), expected.clone()] {
                    wrong.push(format!("{case}, copy: {copied:?}, {states:?}"));
                }
            } else {
                wrong.push(format!("{case}: not as it was, {:?}", [state_of(data), state_of(source)]));
            }
            dirs.iter().for_each(|dir| cleanup(dir));
        }
        cleanup(database.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Whether a link leads anywhere is for the system to say, and by the name the
    /// file has in the end: with a link in front of its store there is one more to
    /// follow, and 40 are the most.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_link_the_system_does_not_follow_is_refused_before_anything_is_replaced() {
        let database = build_minimal_snapshot();
        let expected = state_of(database.parent().unwrap());
        assert_eq!(expected.1, 27, "{expected:?}");
        let source_ways = "cannot be read";
        let from_its_place = "--mode copy";
        let mut wrong = Vec::new();
        for (case, links, refused) in [
            ("a slash", 1, [Some(source_ways); 4]),
            ("a dot", 1, [Some(source_ways); 4]),
            ("41 links", 41, [Some(source_ways); 4]),
            ("40 links, the source by a link", 40, [Some(source_ways); 4]),
            // The store in the new database is a link itself.
            ("40 links", 40, [Some(from_its_place), None, None, None]),
            ("40 links, a store by a link", 39, [None, None, None, None]),
            ("40 links, into a directory by a link", 40, [Some(from_its_place), None, None, Some(from_its_place)]),
        ] {
            let prepare = || {
                let dirs = [copy_of(&database, "data"), copy_of(&database, "links"), temp_dir("other")];
                let [data, source, other] = &dirs;
                std::fs::create_dir_all(other).unwrap();
                // Every import leaves the file of its lock there.
                drop(tron_chainbase::DataDirLock::take(data).unwrap());
                let witness = source.join("database/witness");
                let table = table_of(&witness);
                let file = other.join("file");
                let hops: Vec<PathBuf> = (1..links).map(|i| other.join(format!("link-{i}"))).collect();
                put_behind(&table, &hops, &file);
                let (mut from, mut into) = (source.join("database"), data.clone());
                match case {
                    "a slash" | "a dot" => {
                        std::fs::remove_file(&table).unwrap();
                        let end = if case == "a dot" { "/." } else { "/" };
                        link(Path::new(&format!("{}{end}", file.display())), &table);
                    }
                    "40 links, the source by a link" => {
                        link(source, &other.join("source"));
                        from = other.join("source/database");
                    }
                    "40 links, a store by a link" => put_behind(&witness, &[], &other.join("witness")),
                    "40 links, into a directory by a link" => {
                        into = other.join("data");
                        link(data, &into);
                    }
                    _ => {}
                }
                (dirs, from, into)
            };
            // What went as it should is good for the next way, but the last one
            // uses the source up.
            let mut ready = None;
            for (way, says) in ["symlink", "copy", "live", "move"].into_iter().zip(refused) {
                let (dirs, from, into) = ready.take().unwrap_or_else(prepare);
                let found = wrong.len();
                let before = all_in(&dirs.each_ref().map(PathBuf::as_path));
                let result = import_by(way, &from, &into).map(|r| r.witness_count).map_err(|e| e.to_string());
                match (&result, says) {
                    (Ok(27), None) => {
                        let state = state_of(&into);
                        if state != expected {
                            wrong.push(format!("{case}, {way}: {state:?}"));
                        }
                    }
                    (Err(e), Some(says)) if e.contains(says) => {}
                    _ => wrong.push(format!("{case}, {way}: {result:?}")),
                }
                let after = all_in(&dirs.each_ref().map(PathBuf::as_path));
                let names = before.keys().chain(after.keys());
                let differs: std::collections::BTreeSet<_> = names.filter(|at| before.get(*at) != after.get(*at)).collect();
                if says.is_some() && !differs.is_empty() {
                    wrong.push(format!("{case}, {way}: {} differ, {:?}", differs.len(), differs.first()));
                }
                if wrong.len() > found || way == "move" {
                    dirs.iter().for_each(|dir| cleanup(dir));
                } else {
                    ready = Some((dirs, from, into));
                }
            }
        }
        cleanup(database.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Stores of different heights are no state to put in the place of one, and
    /// none to begin with.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_live_import_of_stores_that_do_not_agree_replaces_nothing() {
        let snap_db = build_minimal_snapshot();
        let properties = tron_chainbase::RocksDbBackend::open(snap_db.join("properties")).unwrap();
        tron_chainbase::DynamicPropertiesStore::new(std::sync::Arc::new(properties)).save_latest_block_header_number(7);
        let mut wrong = Vec::new();
        for force in [true, false] {
            let dest = temp_dir("dest-live-skew");
            let kit = if force { put_state(&dest) } else { Vec::new() };
            match import_live(&snap_db, &dest, None, force) {
                Ok(_) => wrong.push(format!("force {force}: imported")),
                Err(e) if !e.to_string().contains("#7") => wrong.push(format!("force {force}: {e}")),
                Err(_) => {}
            }
            if state_in(&dest, &kit) != kit {
                wrong.push(format!("force {force}: of the old state only {:?} is left", state_in(&dest, &kit)));
            }
            if !force && dest.join("database").exists() {
                wrong.push("a database was published".into());
            }
            cleanup(&dest);
        }
        cleanup(snap_db.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The database and what lies beside it are replaced together or not at all:
    /// whichever step is refused, all goes back, and if it cannot, all of it is
    /// kept and nothing begins over it.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_replacement_that_is_refused_loses_nothing() {
        let snap_db = build_minimal_snapshot();
        let mut wrong = Vec::new();
        for back_too in [false, true] {
            for refused in 0..9 {
                let what = format!("step {refused} refused, the way back {}", if back_too { "too" } else { "not" });
                let dest = temp_dir("dest-refused");
                let kit = put_state(&dest);
                let mut step = 0;
                BEFORE_STEP.set(Some(Box::new(move |_| {
                    step += 1;
                    if step == refused + 1 || (back_too && step > refused) {
                        return Err(std::io::Error::other("refused"));
                    }
                    Ok(())
                })));
                // Once through the whole import.
                let whole = refused == 8 && !back_too;
                let result = if whole {
                    import_live(&snap_db, &dest, None, true).map(|_| ())
                } else {
                    replace_with_new(&dest)
                };
                BEFORE_STEP.set(None);
                let error = result.err().map(|e| e.to_string()).unwrap_or_default();
                if !error.contains("refused") {
                    wrong.push(format!("{what}: {error:?}"));
                }
                let (here, aside) = (state_in(&dest, &kit), state_in(&dest.join(".replaced"), &kit));
                if back_too && refused > 0 {
                    if here.len() + aside.len() != kit.len() || !error.contains(".replaced") {
                        wrong.push(format!("{what}: {here:?} and {aside:?} are left, {error}"));
                    }
                    if import_live(&snap_db, &dest, None, true).is_ok() || OpenedStores::open(&dest).is_ok() {
                        wrong.push(format!("{what}: begun over it"));
                    }
                } else {
                    if here != kit || dest.join(".replaced").exists() || (whole && dest.join(".live-import").exists()) {
                        wrong.push(format!("{what}: {here:?} is left"));
                    }
                    replace_with_new(&dest).unwrap();
                    cleanup(&dest.join(".live-import"));
                    let mut left: Vec<_> = std::fs::read_dir(&dest).unwrap().map(|e| e.unwrap().file_name()).collect();
                    left.retain(|name| name != ".lock");
                    if left != ["database"] || !dest.join("database/new").exists() || !state_in(&dest, &kit).is_empty() {
                        wrong.push(format!("{what}: after a replacement there is {left:?}"));
                    }
                }
                cleanup(&dest);
            }
        }
        cleanup(snap_db.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A replacement cut between two steps is found by whoever comes next, and
    /// everything it had moved is still there to be moved back.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_replacement_that_was_cut_is_not_gone_over() {
        let snap_db = build_minimal_snapshot();
        let mut wrong = Vec::new();
        for cut in 0..10 {
            let dest = temp_dir("dest-replacement-cut");
            let kit = put_state(&dest);
            let mut step = 0;
            BEFORE_STEP.set(Some(Box::new(move |_| {
                step += 1;
                assert!(step != cut + 1, "the process ends here");
                Ok(())
            })));
            let ended = std::panic::catch_unwind(|| replace_with_new(&dest));
            BEFORE_STEP.set(None);
            if ended.is_ok() {
                wrong.push(format!("cut {cut}: there is no such step"));
            }
            let published = cut == 9;
            let whole = |when: &str| {
                let (here, aside) = (state_in(&dest, &kit), state_in(&dest.join(".replaced"), &kit));
                (here.len() + aside.len() != kit.len()).then(|| format!("cut {cut}, {when}: {here:?} and {aside:?}"))
            };
            wrong.extend(whole("at once"));
            let broken = temp_dir("broken-source");
            std::fs::create_dir_all(broken.join("properties")).unwrap();
            std::fs::write(broken.join("properties/CURRENT"), b"x").unwrap();
            let next: [(&str, Result<(), String>); 5] = [
                ("live", import_live(&snap_db, &dest, None, true).map(|_| ()).map_err(|e| e.to_string())),
                ("live, broken", import_live(&broken, &dest, None, true).map(|_| ()).map_err(|e| e.to_string())),
                (
                    "directory",
                    import_snapshot(&snap_db, &dest, ImportMode::Copy, true).map(|_| ()).map_err(|e| e.to_string()),
                ),
                ("no force", import_live(&snap_db, &dest, None, false).map(|_| ()).map_err(|e| e.to_string())),
                // With its database in place a node has all it needs.
                (
                    "open",
                    if (1..9).contains(&cut) {
                        OpenedStores::open(&dest).map(|_| ()).map_err(|e| e.to_string())
                    } else {
                        Err(".replaced".into())
                    },
                ),
            ];
            for (way, result) in next {
                let error = result.err().unwrap_or_default();
                if !error.contains(".replaced") {
                    wrong.push(format!("cut {cut}, then {way}: {error:?}"));
                }
                let database = dest.join("database").exists();
                if database != (cut == 0 || published) {
                    wrong.push(format!("cut {cut}, then {way}: a database {database}"));
                }
            }
            wrong.extend(whole("after the next ones"));
            // The way back the error tells of.
            let aside = dest.join(".replaced");
            if !published {
                for entry in std::fs::read_dir(&aside).into_iter().flatten() {
                    let entry = entry.unwrap();
                    let _ = std::fs::rename(entry.path(), dest.join(entry.file_name()));
                }
                if state_in(&dest, &kit) != kit {
                    wrong.push(format!("cut {cut}: moved back it is {:?}", state_in(&dest, &kit)));
                }
            }
            cleanup(&aside);
            if let Err(e) = replace_with_new(&dest) {
                wrong.push(format!("cut {cut}, moved back: {e}"));
            }
            cleanup(&broken);
            cleanup(&dest);
        }
        cleanup(snap_db.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The database to be replaced is no source, nor is what lies in it or
    /// around it: it would be deleted before it is read.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_data_directory_is_not_imported_from_itself() {
        let data = build_minimal_snapshot().parent().unwrap().to_path_buf();
        std::fs::create_dir_all(data.join("database/inner/store")).unwrap();
        std::os::unix::fs::symlink("database", data.join("linked")).unwrap();
        let mut wrong = Vec::new();
        for way in ["copy", "symlink", "move", "live"] {
            for source in ["database", "database/inner", "", "linked"] {
                let from = data.join(source);
                let result = match way {
                    "copy" => import_snapshot(&from, &data, ImportMode::Copy, true),
                    "symlink" => import_snapshot(&from, &data, ImportMode::Symlink, true),
                    "move" => import_snapshot(&from, &data, ImportMode::Move, true),
                    _ => import_live(&from, &data, None, true),
                };
                let error = result.err().map(|e| e.to_string()).unwrap_or_default();
                if !error.contains("cleared or replaced") {
                    wrong.push(format!("{way} from {source:?}: {error:?}"));
                }
                if !data.join("database/account/CURRENT").exists() || !data.join("database/inner/store").exists() {
                    wrong.push(format!("{way} from {source:?}: the database is gone"));
                }
            }
        }
        cleanup(&data);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// What is no empty directory is not taken for one, and of a directory
    /// named for the scratch files only those go.
    #[serial_test::serial(snapshot)]
    #[test]
    fn a_live_import_removes_only_what_it_made() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-live-file");
        std::fs::create_dir_all(&dest).unwrap();
        std::fs::write(dest.join("database"), b"a file").unwrap();
        let refused = import_live(&snap_db, &dest, None, false).is_err();
        assert!(refused && dest.join("database").is_file(), "refused {refused}");
        std::fs::remove_file(dest.join("database")).unwrap();
        let scratch = temp_dir("live-scratch");
        std::fs::create_dir_all(&scratch).unwrap();
        std::fs::write(scratch.join("other"), b"other").unwrap();
        import_live(&snap_db, &dest, Some(&scratch), false).unwrap();
        let left: Vec<_> = std::fs::read_dir(&scratch).into_iter().flatten().map(|e| e.unwrap().file_name()).collect();
        assert_eq!(left, ["other"]);
        cleanup(&scratch);
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// An archive that ends too early may lack the latest batch, and nothing
    /// else shows it: it is refused before anything is replaced.
    #[serial_test::serial(snapshot)]
    #[test]
    fn an_archive_that_was_cut_is_not_imported() {
        use std::io::Write;
        let snap_db = build_minimal_snapshot();
        let mut builder = tar::Builder::new(Vec::new());
        tar_dir(&mut builder, &snap_db, "database").unwrap();
        let border = builder.get_ref().len();
        tar_dir(&mut builder, &snap_db.join("votes"), "database/checkpoint/1700000000000").unwrap();
        let whole = builder.into_inner().unwrap();
        let gzip = |tar: &[u8]| {
            let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(tar).unwrap();
            encoder.finish().unwrap()
        };
        let zipped = gzip(&whole);
        let mut wrong = Vec::new();
        for (what, name, bytes) in [
            ("whole", "tar", &whole[..]),
            ("whole, gzip", "tar.gz", &zipped[..]),
            ("cut at an entry", "tar", &whole[..border]),
            ("cut at an entry, gzip", "tar.gz", &gzip(&whole[..border])[..]),
            ("one end block", "tar", &whole[..whole.len() - 512]),
            ("no trailer", "tar.gz", &zipped[..zipped.len() - 8]),
            ("whole, padded", "tar", &[&whole[..], &[0; 10240]].concat()[..]),
            ("bytes after the end", "tar", &[&whole[..], b"more"].concat()[..]),
            ("a second part", "tar.gz", &[&zipped[..], &gzip(b"more")].concat()[..]),
            ("a second part, cut", "tar.gz", &[&zipped[..], &gzip(b"more")[..16]].concat()[..]),
        ] {
            let archive = temp_dir("cut").with_extension(name);
            std::fs::write(&archive, bytes).unwrap();
            let dest = temp_dir("dest-cut");
            let present = crate::storage::resolve_db_root(&dest).join("present");
            std::fs::create_dir_all(&present).unwrap();
            let result = import_snapshot(&archive, &dest, ImportMode::Copy, true);
            let sound = what.starts_with("whole");
            if result.is_ok() != sound || present.exists() == sound {
                wrong.push(format!("{what}: {:?}", result.map(|r| r.stores_imported)));
            }
            let _ = std::fs::remove_file(&archive);
            cleanup(&dest);
        }
        cleanup(snap_db.parent().unwrap());
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_into_populated_dir_without_force_errors() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-populated");
        // First import succeeds.
        import_from_directory(&snap_db, &dest, ImportMode::Copy, false).unwrap();
        // Second import without --force is rejected.
        let err =
            import_from_directory(&snap_db, &dest, ImportMode::Copy, false).unwrap_err();
        assert!(matches!(err, ImportError::DestinationPopulated));

        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_with_force_replaces_existing_data() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-force");
        import_from_directory(&snap_db, &dest, ImportMode::Copy, false).unwrap();
        // Force re-import.
        let report =
            import_from_directory(&snap_db, &dest, ImportMode::Copy, true).expect("force");
        assert!(report.stores_imported >= 20);

        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// A node that has run leaves records of its state beside the stores.
    /// Pending checkpoint writes in particular are replayed over the stores
    /// at the next start, so they must not outlive the state they belong to.
    /// The chain's own records (firehose log, history boundary) stay.
    #[serial_test::serial(snapshot)]
    #[test]
    fn import_with_force_drops_records_of_the_replaced_state_only() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-force-records");
        import_from_directory(&snap_db, &dest, ImportMode::Copy, false).unwrap();
        let pending = tron_chainbase::CheckPointV2::new(&dest);
        pending
            .write(&[tron_chainbase::CheckpointEntry {
                db_name: "account".into(),
                key: b"k".to_vec(),
                value: Some(b"old state".to_vec()),
            }])
            .unwrap();
        assert!(pending.root_path().exists());
        let kept = ["firehose", "history-pruning"];
        for name in REPLACED_STATE_DIRS.iter().chain(&kept) {
            std::fs::create_dir_all(dest.join(name).join("sub")).unwrap();
            std::fs::write(dest.join(name).join("sub/file"), b"x").unwrap();
        }
        std::fs::write(dest.join("peer_state.json"), b"{}").unwrap();
        let put_records = || RECORDS.iter().for_each(|name| std::fs::write(dest.join(name), b"{}").unwrap());
        let records = || RECORDS.iter().filter(|name| dest.join(name).exists()).count();
        put_records();

        import_from_directory(&snap_db, &dest, ImportMode::Copy, true).expect("force");

        for name in REPLACED_STATE_DIRS {
            assert!(!dest.join(name).exists(), "{name} describes the replaced state");
        }
        for name in kept {
            assert!(dest.join(name).join("sub/file").exists(), "{name} is the chain's record");
        }
        assert!(dest.join("peer_state.json").exists());
        assert_eq!(records(), 0, "of blocks the replaced state had");

        // The stores were removed by hand, and what was beside them was left.
        for live in [false, true] {
            std::fs::remove_dir_all(crate::storage::resolve_db_root(&dest)).unwrap();
            // One of the stores that are gone, and not of a change that is to be ended.
            std::fs::write(dest.join(crate::final_blocks::FILE), b"{}").unwrap();
            match live {
                false => import_from_directory(&snap_db, &dest, ImportMode::Copy, false).unwrap(),
                true => import_live(&snap_db, &dest, None, false).unwrap(),
            };
            assert_eq!(records(), 0, "live: {live}");
            // An import that is refused leaves the stores, and the records with them.
            put_records();
            assert!(import_from_directory(&snap_db, &dest, ImportMode::Copy, false).is_err());
            assert!(import_live(&snap_db, &dest, None, false).is_err());
            assert_eq!(records(), 2);
            // Forced it takes them away, whichever way.
            match live {
                false => import_from_directory(&snap_db, &dest, ImportMode::Copy, true).unwrap(),
                true => import_live(&snap_db, &dest, None, true).unwrap(),
            };
            assert_eq!(records(), 0, "live: {live}, forced");
        }

        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    /// What java-tron keeps and this node never reads stays at the source,
    /// whichever way the rest is taken, and is named.
    #[serial_test::serial(snapshot)]
    #[test]
    fn stores_this_node_never_reads_are_not_taken() {
        let snap_db = build_minimal_snapshot();
        let unused = ["pbft-sign-data", "trans-cache"];
        for name in unused {
            std::fs::create_dir_all(snap_db.join(name)).unwrap();
            std::fs::write(snap_db.join(name).join("000001.sst"), b"votes").unwrap();
        }
        let tarball = temp_dir("unused").with_extension("tar");
        let mut builder = tar::Builder::new(std::fs::File::create(&tarball).unwrap());
        tar_dir(&mut builder, &snap_db, "output-directory/database").unwrap();
        builder.finish().unwrap();

        let ways: [(&str, &dyn Fn(&Path) -> ImportReport); 5] = [
            ("copy", &|to| import_snapshot(&snap_db, to, ImportMode::Copy, false).unwrap()),
            ("symlink", &|to| import_snapshot(&snap_db, to, ImportMode::Symlink, false).unwrap()),
            ("live", &|to| import_live(&snap_db, to, None, false).unwrap()),
            ("archive", &|to| import_snapshot(&tarball, to, ImportMode::Copy, false).unwrap()),
            // The last one: it takes the source apart.
            ("move", &|to| import_snapshot(&snap_db, to, ImportMode::Move, false).unwrap()),
        ];
        for (way, import) in ways {
            let dest = temp_dir(&format!("dest-unused-{way}"));
            let report = import(&dest);
            assert_eq!(report.left_out, unused, "{way}");
            assert_eq!(report.witness_count, 27, "{way}");
            assert!(report.stores.iter().any(|s| s == "account"), "{way}");
            for name in unused {
                assert!(!report.stores.iter().any(|s| s == name), "{way}");
                assert!(!crate::storage::resolve_db_root(&dest).join(name).exists(), "{way}: {name}");
                assert!(snap_db.join(name).join("000001.sst").exists(), "{way}: {name} is the source's");
            }
            assert!(!dest.join(".snapshot-extract").exists(), "{way}");
            cleanup(&dest);
        }
        assert!(!snap_db.join("account").exists(), "moved");
        let _ = std::fs::remove_file(&tarball);
        cleanup(snap_db.parent().unwrap());
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_from_nonexistent_source_errors_cleanly() {
        let dest = temp_dir("dest-no-src");
        let err = import_from_directory(
            Path::new("/nonexistent-source-9999"),
            &dest,
            ImportMode::Copy,
            false,
        )
        .unwrap_err();
        assert!(matches!(err, ImportError::SourceMissing(_)));
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_from_empty_source_errors() {
        let empty = temp_dir("dest-empty-src");
        std::fs::create_dir_all(&empty).unwrap();
        let dest = temp_dir("dest-empty-out");
        let err = import_from_directory(&empty, &dest, ImportMode::Copy, false).unwrap_err();
        assert!(matches!(err, ImportError::SourceEmpty));
        cleanup(&empty);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn verify_returns_same_report_shape() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-verify");
        import_from_directory(&snap_db, &dest, ImportMode::Copy, false).unwrap();
        let report = verify_snapshot(&dest).expect("verify");
        assert_eq!(report.witness_count, 27);
        assert_eq!(report.head_block_number, 0);

        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_mode_from_str_accepts_documented_forms() {
        assert_eq!(ImportMode::from_str("copy"), Some(ImportMode::Copy));
        assert_eq!(ImportMode::from_str("move"), Some(ImportMode::Move));
        assert_eq!(ImportMode::from_str("symlink"), Some(ImportMode::Symlink));
        assert_eq!(ImportMode::from_str("link"), Some(ImportMode::Symlink));
        assert_eq!(ImportMode::from_str("bogus"), None);
    }

    /// Walk `dir` into an existing `tar::Builder`, packing every file
    /// + dir relative to `dir`. Used by the tarball-round-trip test.
    fn tar_dir<W: std::io::Write>(
        builder: &mut tar::Builder<W>,
        dir: &Path,
        prefix: &str,
    ) -> std::io::Result<()> {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let name = entry.file_name();
            let archive_path = if prefix.is_empty() {
                name.to_string_lossy().to_string()
            } else {
                format!("{prefix}/{}", name.to_string_lossy())
            };
            if path.is_dir() {
                tar_dir(builder, &path, &archive_path)?;
            } else if path.is_file() {
                let mut f = std::fs::File::open(&path)?;
                builder.append_file(&archive_path, &mut f)?;
            }
        }
        Ok(())
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_from_tar_gz_extracts_and_round_trips() {
        let snap_db = build_minimal_snapshot();
        // Build a .tar.gz of the snapshot db dir.
        let tarball_path = std::env::temp_dir()
            .join(format!("tron-snap-tarball-{}.tar.gz", std::process::id()));
        {
            let f = std::fs::File::create(&tarball_path).unwrap();
            let enc = flate2::write::GzEncoder::new(f, flate2::Compression::default());
            let mut builder = tar::Builder::new(enc);
            tar_dir(&mut builder, &snap_db, "").unwrap();
            builder.finish().unwrap();
        }

        let dest = temp_dir("dest-tar");
        let report =
            import_snapshot(&tarball_path, &dest, ImportMode::Copy, false).expect("import .tar.gz");

        assert_eq!(report.witness_count, 27);
        assert_eq!(report.head_block_number, 0);
        // Temp extract dir was cleaned up.
        assert!(!dest.join(".snapshot-extract").exists());

        let _ = std::fs::remove_file(&tarball_path);
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_snapshot_directory_dispatch_works() {
        // Sanity check: passing a directory to import_snapshot is
        // identical to calling import_from_directory.
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-dispatch");
        let report =
            import_snapshot(&snap_db, &dest, ImportMode::Copy, false).expect("import");
        assert_eq!(report.witness_count, 27);
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_snapshot_rejects_unknown_extension() {
        let bogus = std::env::temp_dir().join(format!(
            "tron-snap-bogus-{}.zip",
            std::process::id()
        ));
        std::fs::write(&bogus, b"not a tarball").unwrap();
        let dest = temp_dir("dest-bogus");
        let err =
            import_snapshot(&bogus, &dest, ImportMode::Copy, false).unwrap_err();
        assert!(matches!(err, ImportError::UnsupportedArchive(_)), "got {err:?}");
        let _ = std::fs::remove_file(&bogus);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_live_round_trips_head_pointer_and_witnesses() {
        // Setup: build a minimal snapshot, then leave the source
        // intact (don't `drop` and remove). `import_live` opens it as
        // a RocksDB secondary — that works whether the primary is
        // currently open or not. Here we test the not-currently-open
        // case (simpler to set up than racing a live writer).
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-live");
        let report =
            import_live(&snap_db, &dest, None, false).expect("live import");
        assert!(report.stores_imported > 0);
        assert_eq!(report.witness_count, 27);
        assert!(
            report.bytes_copied > 0,
            "should have streamed at least the witness rows"
        );
        // Secondary cache should be cleaned up.
        assert!(
            !dest.join(".live-import-cache").exists(),
            "secondary cache should be cleaned up on success"
        );
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_live_rejects_populated_destination_without_force() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-live-conflict");
        // Plant something at the destination first.
        let import1 = import_live(&snap_db, &dest, None, false).expect("first import");
        assert!(import1.stores_imported > 0);
        // Second import without --force must refuse.
        let err = import_live(&snap_db, &dest, None, false).unwrap_err();
        assert!(
            matches!(err, ImportError::DestinationPopulated),
            "got {err:?}"
        );
        // With --force it succeeds.
        let import2 =
            import_live(&snap_db, &dest, None, true).expect("forced import");
        assert!(import2.stores_imported > 0);
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_live_uses_explicit_secondary_cache_when_provided() {
        let snap_db = build_minimal_snapshot();
        let dest = temp_dir("dest-live-cache");
        let cache = temp_dir("live-secondary-scratch");
        let _ = import_live(&snap_db, &dest, Some(&cache), false).expect("live import");
        // On success the cache should be cleaned up regardless of
        // whether it was caller-specified or default.
        assert!(
            !cache.exists(),
            "explicit secondary cache should also be cleaned up"
        );
        cleanup(snap_db.parent().unwrap());
        cleanup(&dest);
    }

    #[serial_test::serial(snapshot)]
    #[test]
    fn import_live_rejects_missing_source() {
        let phantom = std::env::temp_dir().join(format!(
            "tron-snap-phantom-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let dest = temp_dir("dest-live-missing");
        let err = import_live(&phantom, &dest, None, false).unwrap_err();
        assert!(matches!(err, ImportError::SourceMissing(_)), "got {err:?}");
    }
}
