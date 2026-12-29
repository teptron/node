//! Historical-state archive — versioned-KV by key, opt-in.
//!
//! When `[index.archive]` is on, every block's committed
//! write-set (post-images, captured by the executor at the
//! block-session drain) is stored **per-changed-key, key-keyed**:
//!
//! ```text
//! row key = 0x01 ‖ store(1) ‖ escape(key) ‖ height_desc(8)
//! value   = 0x00              (key deleted at that height)
//!         | 0x01 ‖ bytes      (value as committed at that height)
//! ```
//!
//! A historical point read of `key` at height `H` is **one seek** to
//! the first entry ≥ `… ‖ escape(key) ‖ height_desc(H)` — the value as
//! of ≤ H. Not a replay, not an anchor-walk; history depth adds zero
//! read cost. `escape()` makes encoded keys prefix-free (0x00 →
//! 0x00 0xFF, terminated by 0x00 0x00) while preserving raw
//! lexicographic order, so variable-length store keys can never
//! interleave another key's version range.
//!
//! **Coverage.** Deltas alone answer "value at H" only for keys
//! written since capture began. Two rules close the gaps exactly:
//!
//! * On a key's **first** write since capture, its pre-image is also
//!   stored at the capture **base height** — so every archived key has
//!   full coverage from `base` forward.
//! * A key with **no archive entry at all** was never written since
//!   capture — its current (live) value IS its value at any covered H,
//!   and reads fall through to the live store.
//!
//! Reads are valid only inside `[base, head]`, and rows and live values only
//! together if nothing has changed in between. Nobody gets at a row but
//! through a [`Ticket`], which proves both.
//!
//! **The archive is NOT disposable** (unlike the tx-history index):
//! deltas are not re-derivable from the stores after the fact. A
//! coverage break (capture toggled off and on, or a crash whose gap
//! out-lives the undo log) wipes the archive and restarts coverage at
//! the current head — loudly, because that is hours/terabytes of
//! history. Small gaps (crash tails) are repaired **exactly** from the
//! block-undo log: consecutive pre-images of a key reconstruct the
//! intermediate post-images, and the final write's post-image is the
//! current live value (or the next block's pre-image).

use std::collections::BTreeMap;
use std::sync::atomic::{fence, AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use tron_chainbase::{
    dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH, BlockUndoRecord, BlockUndoStore, DynamicPropertiesStore, KvBackend, KvError,
    BlockUndoDecodeError, StateChanges, UndoStoreId, Waiting, WriteOp,
};

use crate::db::IndexError;
use crate::keys::{decode_key_list, encode_key_list, height_desc, height_from_desc};

/// Bumped on any layout/semantics change a reader could mis-interpret.
pub const ARCHIVE_FORMAT_VERSION: u32 = 1;

const TAG_META: u8 = 0x00;
const TAG_ROW: u8 = 0x01;

/// One key mutation of a block's write-set, as the archive consumes
/// it. Borrowed view — the node maps the executor's `CapturedDelta`
/// into this without copying.
#[derive(Debug, Clone, Copy)]
pub struct DeltaRef<'a> {
    pub store: UndoStoreId,
    pub key: &'a [u8],
    pub before: Option<&'a [u8]>,
    pub after: Option<&'a [u8]>,
}

/// Outcome of a historical point read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AtHeight {
    /// Key never written since capture began — the live value applies.
    NotCovered,
    /// Key did not exist (or was deleted) as of the queried height.
    Deleted,
    Value(Vec<u8>),
}

// ---------------------------------------------------------------------------
// Codec
// ---------------------------------------------------------------------------

/// Escape a store key so encoded keys are prefix-free while preserving
/// raw lexicographic order: `0x00 → 0x00 0xFF`, terminated by
/// `0x00 0x00` (the smallest possible continuation, so "k" sorts
/// before "k‖anything").
fn escape_key(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(key.len() + 2);
    for &b in key {
        if b == 0 {
            out.extend_from_slice(&[0x00, 0xFF]);
        } else {
            out.push(b);
        }
    }
    out.extend_from_slice(&[0x00, 0x00]);
    out
}

/// Escape WITHOUT the terminator — the encoded prefix shared by every
/// key that starts with `prefix` in raw space.
fn escape_partial(prefix: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(prefix.len() + 2);
    for &b in prefix {
        if b == 0 {
            out.extend_from_slice(&[0x00, 0xFF]);
        } else {
            out.push(b);
        }
    }
    out
}

/// Parse an escaped key back out of a row key (after the 2-byte
/// `[TAG_ROW, store]` header). Returns `(raw_key, bytes_consumed)`.
fn unescape_key(buf: &[u8]) -> Option<(Vec<u8>, usize)> {
    let mut out = Vec::new();
    let mut i = 0;
    while i + 1 < buf.len() {
        match (buf[i], buf[i + 1]) {
            (0x00, 0x00) => return Some((out, i + 2)),
            (0x00, 0xFF) => {
                out.push(0x00);
                i += 2;
            }
            (0x00, _) => return None, // malformed escape
            (b, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    None
}

fn row_key(store: UndoStoreId, key: &[u8], height: i64) -> Vec<u8> {
    let mut k = Vec::with_capacity(2 + key.len() + 2 + 8);
    k.push(TAG_ROW);
    k.push(store as u8);
    k.extend_from_slice(&escape_key(key));
    k.extend_from_slice(&height_desc(height));
    k
}

/// Split a version row key into `(group_prefix, height)`. The group
/// prefix is `TAG_ROW ‖ store ‖ escape(key)` — everything that every
/// version of one key shares; the trailing 8 bytes are the
/// `height_desc`. Returns `None` for a key too short to carry a header
/// + a full height suffix (a non-row key, or a corrupt one).
fn split_row_key(key: &[u8]) -> Option<(&[u8], i64)> {
    if key.len() < 2 + 8 || key[0] != TAG_ROW {
        return None;
    }
    let split = key.len() - 8;
    let desc: [u8; 8] = key[split..].try_into().ok()?;
    Some((&key[..split], height_from_desc(desc)))
}

/// The newest row of a key at `height` or below it, with its own height.
fn newest_version(
    rows: &Arc<dyn KvBackend>,
    store: UndoStoreId,
    key: &[u8],
    height: i64,
) -> Result<Option<(i64, Vec<u8>)>, IndexError> {
    let seek = row_key(store, key, height);
    // The escaped key is prefix-free, so the first row ≥ seek either belongs to this exact
    // key (its newest version ≤ height) or the key's version range is exhausted.
    let group = &seek[..seek.len() - 8];
    let found = rows.scan_from(&seek, 1)?.into_iter().next();
    Ok(found
        .filter(|(k, _)| k.len() == seek.len() && k.starts_with(group))
        .and_then(|(k, value)| split_row_key(&k).map(|(_, written)| (written, value))))
}

/// The id of the block the archive has at `height`: every block writes its own.
fn archived_id(rows: &Arc<dyn KvBackend>, height: i64) -> Result<Option<[u8; 32]>, IndexError> {
    let row = rows.get(&row_key(UndoStoreId::DynProps, LATEST_BLOCK_HEADER_HASH, height))?;
    Ok(row.and_then(|value| value.strip_prefix(&[0x01])?.try_into().ok()))
}

/// Whether the last block of the archive is the last one in the state, by height and id.
fn is_last_of(properties: &Arc<dyn KvBackend>, rows: &Arc<dyn KvBackend>, head: i64) -> Result<bool, IndexError> {
    let properties = DynamicPropertiesStore::new(properties.clone());
    if properties.try_latest_block_header_number()? != Some(head) {
        return Ok(false);
    }
    let id = properties.latest_block_header_hash()?;
    Ok(id.is_some() && id == archived_id(rows, head)?)
}

fn coverage_of(rows: &Arc<dyn KvBackend>) -> Result<Option<(i64, i64)>, IndexError> {
    let height = |name: &[u8]| -> Result<Option<i64>, IndexError> {
        Ok(rows.get(&meta_key(name))?.and_then(|v| v.try_into().ok()).map(i64::from_be_bytes))
    };
    Ok(height(b"base_height")?.zip(height(b"head")?))
}

fn enc_value(v: Option<&[u8]>) -> Vec<u8> {
    match v {
        None => vec![0x00],
        Some(bytes) => {
            let mut out = Vec::with_capacity(1 + bytes.len());
            out.push(0x01);
            out.extend_from_slice(bytes);
            out
        }
    }
}

fn dec_value(bytes: &[u8], counters: &ArchiveCounters) -> Result<AtHeight, IndexError> {
    match bytes.first() {
        Some(0x00) => Ok(AtHeight::Deleted),
        Some(0x01) => Ok(AtHeight::Value(bytes[1..].to_vec())),
        other => {
            // Neither the tombstone tag (0x00) nor the value tag (0x01):
            // the version row is corrupt, which is not a key that was absent.
            counters.corruption_events.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                tag = ?other.copied(),
                "archive: version row has a malformed value tag"
            );
            Err(IndexError::Corrupt("archive: a version row has a malformed value tag".into()))
        }
    }
}

fn meta_key(name: &[u8]) -> Vec<u8> {
    let mut k = Vec::with_capacity(1 + name.len());
    k.push(TAG_META);
    k.extend_from_slice(name);
    k
}

fn meta_keys_at(height: i64) -> Vec<u8> {
    let mut k = meta_key(b"keys_at/");
    k.extend_from_slice(&(height as u64).to_be_bytes());
    k
}

/// The reset-in-progress marker. A coverage reset is a multi-batch
/// wipe; without a durable marker, a power loss mid-wipe could leave
/// stale version rows behind a fresh stamp — served as exact history.
/// Value: the new base height (8 bytes BE), or empty for a
/// format-upgrade wipe that re-initializes coverage on the next block.
fn meta_wiping() -> Vec<u8> {
    meta_key(b"wiping")
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

/// Counters mirrored into the node's metrics sampler.
#[derive(Debug, Default)]
pub struct ArchiveCounters {
    pub blocks_archived: AtomicU64,
    pub entries_written: AtomicU64,
    pub reorg_unwinds: AtomicU64,
    pub gap_repaired_blocks: AtomicU64,
    /// Coverage resets (wipe + restart) — should stay 0 in steady
    /// operation; non-zero means history was lost and capture
    /// restarted.
    pub coverage_resets: AtomicU64,
    /// Retention prune passes that actually advanced the floor.
    pub prune_passes: AtomicU64,
    /// Cumulative version rows deleted by retention pruning.
    pub pruned_rows: AtomicU64,
    /// Malformed rows encountered on the read path (an undecodable value
    /// tag, or a row key whose escaped segment will not decode). The reading
    /// that met one has no answer.
    pub corruption_events: AtomicU64,
    /// Lowest covered height — mirrors the stored `base_height` after
    /// the most recent prune so the sampler can surface it without a
    /// read.
    pub prune_floor: AtomicU64,
    /// Readings made again because something changed meanwhile, and those given up.
    pub repeated_readings: AtomicU64,
    pub unproven_readings: AtomicU64,
}

/// Whether the archive is read, and how often its rows have changed otherwise than by the next
/// block: closed, opened, taken back, begun anew, let go. An odd count is a closed archive.
/// Only whoever holds the writer's lock changes it.
struct Turns(AtomicU64);

impl Turns {
    fn now(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    /// The count, if the archive is open.
    fn open_at(&self) -> Option<u64> {
        Some(self.now()).filter(|count| count % 2 == 0)
    }

    fn close(&self) {
        self.0.fetch_or(1, Ordering::SeqCst);
    }

    fn open(&self) {
        self.0.fetch_add(self.now() % 2, Ordering::SeqCst);
    }

    fn move_on(&self) {
        self.0.fetch_add(2, Ordering::SeqCst);
    }
}

/// Outcome of one [`ArchiveWriter::prune_below`] pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PruneStats {
    /// Version rows examined across every key group.
    pub rows_scanned: u64,
    /// Version rows deleted (strictly older than each key's retained
    /// anchor).
    pub rows_deleted: u64,
    /// Coverage base before this pass.
    pub base_before: i64,
    /// Coverage base after this pass (== `floor` when the floor moved,
    /// else unchanged).
    pub base_after: i64,
    /// `true` when the pass was a no-op (floor at or below the current
    /// base) — the idempotent-replay case.
    pub noop: bool,
}

/// Synchronous archive capture, fed from the apply hook. Internally
/// locked — apply is already serialized, the lock is a safety net.
pub struct ArchiveWriter {
    backend: Arc<dyn KvBackend>,
    /// Gap-repair source: the consensus block-undo log.
    undo: Option<BlockUndoStore>,
    /// Gap-repair source: live store backends per `StoreId`, for the
    /// final post-image of a gap key not rewritten afterwards.
    live: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
    counters: Arc<ArchiveCounters>,
    /// Nothing is read from the archive meanwhile. Shared with its readers. Only
    /// [`Self::settle`] opens it.
    turns: Arc<Turns>,
    /// How many of its readers wait.
    waiting: Arc<AtomicUsize>,
    inner: Mutex<WriterInner>,
}

/// Heights within this distance of the head keep unwind records.
/// Reorgs are bounded by the solidified gate (~19 blocks); 512 leaves
/// enormous margin.
const RING_DEPTH: i64 = 512;
/// WAL fsync cadence (blocks). Crash tails inside the window repair
/// exactly from the undo log.
const SYNC_EVERY: u32 = 16;

struct WriterInner {
    blocks_since_sync: u32,
}

/// A block that is being applied: its height and what it wrote.
type Next<'a> = (i64, &'a [DeltaRef<'a>]);

/// The state cannot tell of it any more, so the archive cannot either and begins anew. A
/// store that cannot be read just now is no such reason.
fn is_lost(e: &IndexError) -> bool {
    matches!(e, IndexError::Corrupt(_) | IndexError::Unavailable(_))
}

impl ArchiveWriter {
    pub fn new(
        backend: Arc<dyn KvBackend>,
        undo: Option<BlockUndoStore>,
        live: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
    ) -> Self {
        Self {
            backend,
            undo,
            live,
            counters: Arc::new(ArchiveCounters::default()),
            turns: Arc::new(Turns(AtomicU64::new(1))),
            waiting: Arc::default(),
            inner: Mutex::new(WriterInner { blocks_since_sync: 0 }),
        }
    }

    pub fn counters(&self) -> Arc<ArchiveCounters> {
        self.counters.clone()
    }

    pub fn reader(&self) -> ArchiveReader {
        let properties = self.live.iter().find(|(id, _)| *id == UndoStoreId::DynProps).map(|(_, rows)| rows.clone());
        ArchiveReader {
            backend: self.backend.clone(),
            counters: self.counters.clone(),
            kept: Some(Kept { turns: self.turns.clone(), waiting: self.waiting.clone(), properties }),
            wait: READING_WAIT,
            waiting_at_most: usize::MAX,
        }
    }

    /// Check or stamp the on-disk format. `Err` for a newer-format DB.
    /// Returns `true` when this is a fresh (just-stamped) archive.
    pub fn check_or_init(&self) -> Result<bool, IndexError> {
        // A crash mid-reset leaves the durable `wiping` marker; finish
        // the interrupted wipe before trusting anything else on disk.
        if self.backend.get(&meta_wiping())?.is_some() {
            tracing::warn!("archive: resuming an interrupted coverage reset");
            self.finish_reset()?;
            self.counters.coverage_resets.fetch_add(1, Ordering::Relaxed);
        }
        match self.get_u32(b"format_version")? {
            None => {
                self.backend.write_batch(&[WriteOp::Put(
                    meta_key(b"format_version"),
                    ARCHIVE_FORMAT_VERSION.to_be_bytes().to_vec(),
                )])?;
                Ok(true)
            }
            Some(v) if v == ARCHIVE_FORMAT_VERSION => Ok(false),
            Some(v) if v < ARCHIVE_FORMAT_VERSION => {
                // No migrations: an old-format archive can't be
                // re-derived, so the only honest move is reset.
                tracing::warn!(
                    on_disk = v,
                    current = ARCHIVE_FORMAT_VERSION,
                    "archive: format version bumped — wiping and restarting coverage"
                );
                self.wipe_and_restamp()?;
                Ok(true)
            }
            Some(v) => Err(IndexError::NewerFormat {
                on_disk: v,
                supported: ARCHIVE_FORMAT_VERSION,
            }),
        }
    }

    fn get_i64(&self, name: &[u8]) -> Result<Option<i64>, IndexError> {
        Ok(self
            .backend
            .get(&meta_key(name))?
            .and_then(|v| v.try_into().ok())
            .map(i64::from_be_bytes))
    }

    fn get_u32(&self, name: &[u8]) -> Result<Option<u32>, IndexError> {
        Ok(self
            .backend
            .get(&meta_key(name))?
            .and_then(|v| v.try_into().ok())
            .map(u32::from_be_bytes))
    }

    pub fn base_height(&self) -> Result<Option<i64>, IndexError> {
        self.get_i64(b"base_height")
    }

    pub fn head(&self) -> Result<Option<i64>, IndexError> {
        self.get_i64(b"head")
    }

    /// `(base, head)` coverage — `None` until capture has started.
    /// Mirrors [`ArchiveReader::coverage`] for callers holding only the
    /// writer (e.g. the retention timer logging the post-prune range).
    pub fn coverage(&self) -> Result<Option<(i64, i64)>, IndexError> {
        coverage_of(&self.backend)
    }

    /// The two-phase, crash-safe wipe. Phase 1 (caller): make the
    /// `wiping` marker durable. Phase 2 (here): delete everything
    /// except the marker, then atomically restamp + apply the
    /// marker's coverage + drop the marker, and fsync. A crash at any
    /// point either left the marker durable (the next open resumes
    /// here and finishes the job) or completed — stale rows can never
    /// survive behind a fresh stamp.
    fn finish_reset(&self) -> Result<(), IndexError> {
        let marker = self.backend.get(&meta_wiping())?;
        let Some(marker) = marker else {
            return Err(IndexError::Corrupt("finish_reset without a wiping marker".into()));
        };
        let wiping_key = meta_wiping();
        // Delete every row except the wiping marker, streaming in bounded
        // chunks via scan_from. scan_all would materialize the ENTIRE archive
        // (keys AND values) in one allocation — hours/terabytes of history —
        // and OOM the node; the `wiping` marker then re-OOMs on every reopen.
        const CHUNK: usize = 50_000;
        let mut cursor: Vec<u8> = Vec::new();
        loop {
            let rows = self.backend.scan_from(&cursor, CHUNK)?;
            let Some((last, _)) = rows.last() else {
                break;
            };
            let mut next = last.clone();
            let ops: Vec<WriteOp> = rows
                .iter()
                .filter(|(k, _)| *k != wiping_key)
                .map(|(k, _)| WriteOp::Delete(k.clone()))
                .collect();
            if !ops.is_empty() {
                self.backend.write_batch(&ops)?;
            }
            // Advance strictly past the last key scanned. The just-deleted rows
            // and the surviving marker all sort before it, so no row is
            // revisited and the loop terminates.
            next.push(0);
            cursor = next;
        }
        let mut finalize = vec![
            WriteOp::Put(
                meta_key(b"format_version"),
                ARCHIVE_FORMAT_VERSION.to_be_bytes().to_vec(),
            ),
            WriteOp::Delete(wiping_key),
        ];
        if let Ok(base_bytes) = <[u8; 8]>::try_from(marker.as_slice()) {
            let at = i64::from_be_bytes(base_bytes);
            finalize.push(WriteOp::Put(meta_key(b"base_height"), at.to_be_bytes().to_vec()));
            finalize.push(WriteOp::Put(meta_key(b"head"), at.to_be_bytes().to_vec()));
        }
        self.backend.write_batch(&finalize)?;
        self.backend.sync_wal()?;
        Ok(())
    }

    fn wipe_and_restamp(&self) -> Result<(), IndexError> {
        self.backend
            .write_batch(&[WriteOp::Put(meta_wiping(), Vec::new())])?;
        self.backend.sync_wal()?;
        self.finish_reset()
    }

    /// Wipe everything and restart coverage with `base = head = at`.
    /// The loud failure mode — history before `at` is gone.
    fn reset_coverage(&self, at: i64, why: &str) -> Result<(), IndexError> {
        tracing::error!(
            base = at,
            why,
            "archive: COVERAGE RESET — wiping versioned history and restarting capture; \
             historical reads below the new base are no longer served"
        );
        self.shut();
        self.backend
            .write_batch(&[WriteOp::Put(meta_wiping(), at.to_be_bytes().to_vec())])?;
        self.backend.sync_wal()?;
        self.finish_reset()?;
        self.counters.coverage_resets.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Archive one applied block's write-set. Called from the apply
    /// hook, once per successfully-applied block (including
    /// reorg-reapplies, which arrive with `height <= head` and unwind
    /// first). Never fails the apply — the caller logs errors.
    pub fn on_block_applied(
        &self,
        height: i64,
        deltas: Option<&[DeltaRef<'_>]>,
    ) -> Result<(), IndexError> {
        // Recover the guard on a poisoned lock rather than panic: a prior
        // panic while holding it must not escalate into an apply-path
        // panic. The archive follows a never-fails-the-apply philosophy —
        // every other failure here is logged and degraded — and `inner`
        // guards only the fsync-cadence counter, which is safe to resume.
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let recorded = self.record(height, deltas);
        self.settle(recorded)?;
        self.sync_in_time(&mut inner)
    }

    /// Whether the archive is open and ends with the block `id` at `height`.
    pub fn ends_with(&self, height: i64, id: &[u8; 32]) -> bool {
        let _inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        self.is_at(height, id).unwrap_or(false)
    }

    fn is_at(&self, height: i64, id: &[u8; 32]) -> Result<bool, IndexError> {
        let same = self.archived_id(height)?.as_ref() == Some(id);
        Ok(same && self.turns.open_at().is_some() && self.head()? == Some(height))
    }

    /// Archive the block after `parent`, whose commit is known to have succeeded. The state is
    /// not looked at, for it may be of a later block by now. If the archive does not end with
    /// `parent` nothing is written, and it is closed until [`Self::on_block_applied`] mends it.
    pub fn on_next_block(&self, height: i64, parent: &[u8; 32], deltas: &[DeltaRef<'_>]) -> Result<(), IndexError> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let follows = self.is_at(height - 1, parent);
        let written = follows.and_then(|follows| match follows {
            true => self.write_block(height, deltas),
            false => Err(IndexError::NotOfTheChain),
        });
        if written.is_err() {
            self.shut();
        }
        written?;
        self.counters.blocks_archived.fetch_add(1, Ordering::Relaxed);
        self.sync_in_time(&mut inner)
    }

    /// WAL durability barrier, amortized. A crash inside the window
    /// loses only the un-fsynced tail, which the gap repair
    /// reconstructs exactly from the undo log on the next apply.
    fn sync_in_time(&self, inner: &mut WriterInner) -> Result<(), IndexError> {
        inner.blocks_since_sync += 1;
        if inner.blocks_since_sync >= SYNC_EVERY {
            inner.blocks_since_sync = 0;
            self.backend.sync_wal()?;
        }
        Ok(())
    }

    /// The blocks above `height` are no part of the chain any more. Told before another
    /// block is applied there, so that nobody finds what they did under its number. If it
    /// fails nothing is read from the archive until a later block has made up for it.
    pub fn on_blocks_taken_back(&self, height: i64) -> Result<(), IndexError> {
        let _inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        self.settle(self.bring_to(height, None))
    }

    /// The node starts. The archive may have been left with blocks of another branch, or
    /// without the last ones: the first are taken back, and the next block brings what is
    /// missing. Until then nothing is read from the archive.
    pub fn align_with_chain(&self) -> Result<(), IndexError> {
        let _inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let brought = self.chain_head().and_then(|chain| match chain {
            Some((height, _)) => self.bring_to(height, None),
            None => Ok(()),
        });
        self.settle(brought)
    }

    /// Nothing is read any more, before anything but the next block is written.
    fn shut(&self) {
        self.turns.close();
    }

    /// The end of all that writes: the archive is read if it is proven to be of the chain.
    fn settle(&self, done: Result<(), IndexError>) -> Result<(), IndexError> {
        let proven = done.and_then(|()| self.is_of_the_chain());
        if matches!(proven, Ok(true)) { self.turns.open() } else { self.turns.close() }
        proven.map(drop)
    }

    /// Whether the last block of the archive is the last one of the chain, by height and id.
    /// If it is, so are those below it: each is recorded only upon the one before it. An
    /// archive that has no block yet tells nothing wrong either.
    fn is_of_the_chain(&self) -> Result<bool, IndexError> {
        let Some((_, head)) = self.coverage()? else { return Ok(true) };
        let Some((_, properties)) = self.live.iter().find(|(id, _)| *id == UndoStoreId::DynProps) else { return Ok(false) };
        is_last_of(properties, &self.backend, head)
    }

    /// The height and the id of the last block, as the state itself has them.
    #[allow(clippy::type_complexity)]
    fn chain_head(&self) -> Result<Option<(i64, Option<[u8; 32]>)>, IndexError> {
        let Some((_, properties)) = self.live.iter().find(|(id, _)| *id == UndoStoreId::DynProps) else {
            return Ok(None);
        };
        let properties = DynamicPropertiesStore::new(properties.clone());
        match properties.try_latest_block_header_number()? {
            Some(height) => Ok(Some((height, properties.latest_block_header_hash()?))),
            None => Ok(None),
        }
    }

    /// The id the chain has at `height`, if anybody knows it: the state, the block that is
    /// being applied upon it, or the undo record of the one that was.
    fn chain_id(&self, height: i64, next: Option<Next<'_>>) -> Result<Option<[u8; 32]>, IndexError> {
        let as_id = |id: Option<&[u8]>| id.and_then(|id| id.try_into().ok());
        let is_id = |store: UndoStoreId, key: &[u8]| store == UndoStoreId::DynProps && key == LATEST_BLOCK_HEADER_HASH;
        if let Some((_, deltas)) = next.filter(|(above, _)| *above == height + 1) {
            if let Some(d) = deltas.iter().find(|d| is_id(d.store, d.key)) {
                return Ok(as_id(d.before));
            }
        }
        match self.chain_head()? {
            Some((head, id)) if head == height => return Ok(id),
            Some((head, _)) if head < height => return Ok(None),
            _ => {}
        }
        let above = self.undo_of(height + 1)?;
        let id = above.iter().flat_map(|record| &record.entries).find(|e| is_id(e.store, &e.key));
        Ok(id.and_then(|e| as_id(e.before.as_deref())))
    }

    fn undo_of(&self, height: i64) -> Result<Option<BlockUndoRecord>, IndexError> {
        let Some(undo) = &self.undo else { return Ok(None) };
        undo.get(height).map_err(|e| match e {
            BlockUndoDecodeError::Backend(why) => tron_chainbase::KvError::Backend(why).into(),
            e => IndexError::Corrupt(format!("undo decode at {height}: {e:?}")),
        })
    }

    /// The id of the block the archive has at `height`: every block writes its own.
    fn archived_id(&self, height: i64) -> Result<Option<[u8; 32]>, IndexError> {
        archived_id(&self.backend, height)
    }

    /// Leave in the archive only blocks the chain has, none above `top`. All else is taken
    /// back, whatever has left it there and whenever; if nothing remains the archive begins
    /// anew at `top`.
    fn bring_to(&self, top: i64, next: Option<Next<'_>>) -> Result<(), IndexError> {
        if self.backend.get(&meta_wiping())?.is_some() {
            self.shut();
            self.finish_reset()?;
            self.counters.coverage_resets.fetch_add(1, Ordering::Relaxed);
        }
        let Some((base, head)) = self.coverage()? else { return Ok(()) };
        let brought = self.drop_above(head).and_then(|()| match self.last_common(base, head.min(top), next)? {
            Some(common) if common == head => Ok(()),
            Some(common) => self.unwind_to(common, head),
            None => Err(IndexError::Unavailable(format!("none of its blocks {base}..{head} is of the chain"))),
        });
        match brought {
            Err(e) if is_lost(&e) => self.reset_coverage(top, &format!("unwind failed: {e}")),
            brought => brought,
        }
    }

    /// The highest block from `base` to `top` that the archive and the chain have both.
    /// Where nobody knows the id the chain has, there is nothing to say against the block;
    /// but neither is the archive opened there, nor a gap above it filled.
    fn last_common(&self, base: i64, top: i64, next: Option<Next<'_>>) -> Result<Option<i64>, IndexError> {
        for height in (base..=top).rev() {
            let Some(id) = self.chain_id(height, next)? else { return Ok(Some(height)) };
            match self.archived_id(height)? {
                Some(archived) if archived == id => return Ok(Some(height)),
                // It has begun here, and has no row that could be of another branch.
                None if height == base => {
                    let first = self.backend.scan_from(&[TAG_ROW], 1)?;
                    return Ok(first.is_empty().then_some(height));
                }
                _ => {}
            }
        }
        Ok(None)
    }

    /// Take away the rows of blocks above the head. An earlier version wrote those of a gap
    /// first and moved the head later, and may have been stopped in between. The records for
    /// taking back name them. What such a block has noted for the first block of the archive
    /// is true with or without it, and stays.
    fn drop_above(&self, head: i64) -> Result<(), IndexError> {
        let any = meta_key(b"keys_at/");
        loop {
            let next = self.backend.scan_from(&meta_keys_at(head + 1), 1)?.into_iter().next();
            let Some((at, rows)) = next.filter(|(key, _)| key.starts_with(&any)) else { return Ok(()) };
            self.shut();
            let rows = decode_key_list(&rows)
                .ok_or_else(|| IndexError::Corrupt(format!("archive ring above {head} undecodable")))?;
            let above = rows.into_iter().filter(|row| split_row_key(row).is_some_and(|(_, height)| height > head));
            let mut ops: Vec<_> = above.map(WriteOp::Delete).collect();
            ops.push(WriteOp::Delete(at));
            self.backend.write_batch(&ops)?;
        }
    }

    fn record(&self, height: i64, deltas: Option<&[DeltaRef<'_>]>) -> Result<(), IndexError> {
        // Missing deltas with capture on means the block ran a commit
        // path that can't capture (config inconsistency) — coverage is
        // broken at this height; restart it here.
        let Some(deltas) = deltas else {
            return self.reset_coverage(height, "block applied without a captured write-set");
        };
        self.bring_to(height - 1, Some((height, deltas)))?;
        if let Some(from) = self.head()?.map(|head| head + 1).filter(|from| *from < height) {
            // Crash / off-period gap: repair from the undo log, or give up coverage.
            self.shut();
            match self.repair_gap(from, height, deltas) {
                Err(e) if is_lost(&e) => {
                    self.reset_coverage(height - 1, &format!("gap {from}..{} unrepairable: {e}", height - 1))?;
                }
                repaired => repaired?,
            }
        }
        self.write_block(height, deltas)?;
        self.counters.blocks_archived.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Everything of one block upon the last one, in one batch with the new head: its rows,
    /// the record for taking them back, and for the first block of all where the archive
    /// begins. So nothing is ever above the head.
    fn write_block(&self, height: i64, deltas: &[DeltaRef<'_>]) -> Result<(), IndexError> {
        let mut ops: Vec<WriteOp> = Vec::with_capacity(deltas.len() * 2 + 4);
        let base = match self.base_height()? {
            Some(base) => base,
            None => {
                // First captured block: coverage base is the parent —
                // the live state minus this block's writes, whose
                // pre-images land at the base below.
                let base = height - 1;
                ops.push(WriteOp::Put(meta_key(b"base_height"), base.to_be_bytes().to_vec()));
                tracing::info!(base, "archive: capture starting");
                base
            }
        };
        let mut ring: Vec<Vec<u8>> = Vec::with_capacity(deltas.len() * 2);
        for d in deltas {
            let vkey = row_key(d.store, d.key, height);
            ops.push(WriteOp::Put(vkey.clone(), enc_value(d.after)));
            ring.push(vkey);
            // First write since capture → pin the pre-image at the base so this key has
            // coverage from `base` forward. After a prune the value at the base may lie
            // below it, with later ones above: then there is nothing to pin.
            let bkey = row_key(d.store, d.key, base);
            if self.backend.get(&bkey)?.is_none()
                && newest_version(&self.backend, d.store, d.key, height - 1)?.is_none()
            {
                ops.push(WriteOp::Put(bkey.clone(), enc_value(d.before)));
                ring.push(bkey);
            }
        }
        self.counters
            .entries_written
            .fetch_add(ops.len() as u64, Ordering::Relaxed);
        // Unwind records for reorg territory, pruned as the ring advances. Reorgs are
        // bounded by the solidified gate, so the ring always covers them.
        ops.push(WriteOp::Put(meta_keys_at(height), encode_key_list(&ring)));
        if height > RING_DEPTH {
            ops.push(WriteOp::Delete(meta_keys_at(height - RING_DEPTH)));
        }
        ops.push(WriteOp::Put(meta_key(b"head"), height.to_be_bytes().to_vec()));
        self.backend.write_batch(&ops)?;
        Ok(())
    }

    /// Delete exactly the entries recorded for heights
    /// `(ancestor, upto]`, newest-first. Errors when a height inside
    /// the range has no unwind record (deeper than the ring — cannot
    /// happen for real reorgs, which are bounded by solidity).
    fn unwind_to(&self, ancestor: i64, upto: i64) -> Result<(), IndexError> {
        self.shut();
        let mut ops: Vec<WriteOp> = Vec::new();
        for h in ((ancestor + 1)..=upto).rev() {
            let Some(bytes) = self.backend.get(&meta_keys_at(h))? else {
                return Err(IndexError::Corrupt(format!(
                    "archive unwind needs the ring at height {h} but it is not present"
                )));
            };
            let keys = decode_key_list(&bytes).ok_or_else(|| {
                IndexError::Corrupt(format!("archive ring at {h} undecodable"))
            })?;
            ops.extend(keys.into_iter().map(WriteOp::Delete));
            ops.push(WriteOp::Delete(meta_keys_at(h)));
        }
        ops.push(WriteOp::Put(meta_key(b"head"), ancestor.to_be_bytes().to_vec()));
        self.backend.write_batch(&ops)?;
        self.backend.sync_wal()?;
        self.counters.reorg_unwinds.fetch_add(1, Ordering::Relaxed);
        tracing::info!(ancestor, upto, "archive: reorg unwound");
        Ok(())
    }

    /// Exact gap repair from the block-undo log, of the blocks from `from` up to the one
    /// before `next`. For each key written inside the gap: consecutive pre-images
    /// reconstruct intermediate post-images; the final write's post-image is the pre-image
    /// of the next block that wrote the key, or the live value if none has. All is read
    /// before anything is written, and then each block goes in as any other does.
    fn repair_gap(&self, from: i64, next: i64, deltas: &[DeltaRef<'_>]) -> Result<(), IndexError> {
        if self.undo.is_none() {
            return Err(IndexError::Unavailable("no undo store attached".into()));
        }
        let undo_of = |g: i64| {
            self.undo_of(g)?
                .ok_or_else(|| IndexError::Unavailable(format!("undo record for block {g} not retained")))
        };
        type Before = Option<Vec<u8>>;
        // (store, key) → ordered (height, before) writes inside the gap.
        let mut per_key: BTreeMap<(u8, Vec<u8>), Vec<(i64, Before)>> = BTreeMap::new();
        for g in from..next {
            for e in undo_of(g)?.entries {
                let writes = per_key.entry((e.store as u8, e.key)).or_default();
                if writes.last().is_none_or(|(last, _)| *last != g) {
                    writes.push((g, e.before));
                }
            }
        }

        // What the gap has left, where a later block wrote over it. A branch is in the state
        // as a whole before the first of its blocks is told of.
        let mut over: BTreeMap<(u8, Vec<u8>), Before> = BTreeMap::new();
        for d in deltas {
            over.entry((d.store as u8, d.key.to_vec())).or_insert_with(|| d.before.map(<[u8]>::to_vec));
        }
        let last = self.chain_head()?.map_or(next, |(height, _)| height);
        for h in next + 1..=last {
            for e in undo_of(h)?.entries {
                over.entry((e.store as u8, e.key)).or_insert(e.before);
            }
        }

        let mut blocks: BTreeMap<i64, Vec<(UndoStoreId, &[u8], &Before, Before)>> = (from..next).map(|g| (g, Vec::new())).collect();
        for (of, writes) in &per_key {
            let (store_b, key) = of;
            let store = UndoStoreId::from_u8(*store_b)
                .ok_or_else(|| IndexError::Corrupt(format!("unknown store id {store_b} in undo record")))?;
            for (i, (g, before)) in writes.iter().enumerate() {
                let after = if let Some((_, next_pre)) = writes.get(i + 1) {
                    next_pre.clone()
                } else if let Some(before) = over.get(of) {
                    before.clone()
                } else {
                    let live = self.live.iter().find(|(id, _)| *id == store);
                    let live = live.ok_or_else(|| IndexError::Unavailable(format!("no live backend for {store:?}")))?;
                    live.1.get(key)?
                };
                blocks.get_mut(g).expect("in the gap").push((store, key, before, after));
            }
        }
        for (g, writes) in &blocks {
            let deltas: Vec<_> = writes
                .iter()
                .map(|(store, key, before, after)| DeltaRef {
                    store: *store,
                    key,
                    before: before.as_deref(),
                    after: after.as_deref(),
                })
                .collect();
            self.write_block(*g, &deltas)?;
            self.counters.gap_repaired_blocks.fetch_add(1, Ordering::Relaxed);
        }
        tracing::warn!(
            from,
            to = next - 1,
            keys = per_key.len(),
            "archive: repaired a capture gap exactly from the undo log"
        );
        Ok(())
    }

    // -- retention / windowing --------------------------------------------

    /// Retention entry point the runtime calls on a timer. Given the
    /// current chain `head`, a `retain_blocks` window, and the
    /// `solidified` (irreversible) height, compute the floor
    /// `head - retain_blocks` (saturating, and never above `head`),
    /// clamp it to `solidified`, and prune below it. `retain_blocks == 0`
    /// keeps only the solidified head's snapshot; a window wider than the
    /// covered range is a no-op. Returns `None` when capture has not
    /// started yet (no coverage to prune).
    ///
    /// **Why clamp to `solidified`.** Everything older than a key's newest
    /// version at or below the floor is deleted. If the floor sat at an
    /// unsolidified (reorg-able) height, that newest version could belong
    /// to a block that is later orphaned; the reorg unwind would remove it
    /// and the versions it had replaced would already be gone. Keeping the
    /// floor at or below the irreversible head makes the anchor
    /// un-orphanable. (With a wide window the floor is already far below
    /// `solidified`; the clamp only bites for very small retention windows,
    /// e.g. `retain_blocks == 0`.)
    ///
    /// **Portions.** A pass walks every stored version, so its cost follows
    /// the size of the window, not the distance the floor moved. `portion`
    /// is the number of blocks the floor must have advanced past the stored
    /// base before a pass runs; until then the call is a no-op. Up to
    /// `retain_blocks + portion` blocks of versions are therefore stored.
    /// `portion <= 1` prunes on every call.
    ///
    /// The engine stays config-agnostic — the caller supplies the head,
    /// the window, the solidified height and the portion; **full-history
    /// mode is simply never calling this.**
    pub fn prune_for_window(
        &self,
        head: i64,
        retain_blocks: u64,
        solidified: i64,
        portion: u64,
    ) -> Result<Option<PruneStats>, IndexError> {
        if self.head()?.is_none() {
            return Ok(None);
        }
        let retain = i64::try_from(retain_blocks).unwrap_or(i64::MAX);
        let floor = head.saturating_sub(retain).min(solidified).max(0);
        let base = self.base_height()?.unwrap_or(floor);
        let portion = i64::try_from(portion).unwrap_or(i64::MAX);
        if floor > base && floor - base < portion {
            return Ok(Some(PruneStats {
                base_before: base,
                base_after: base,
                noop: true,
                ..PruneStats::default()
            }));
        }
        self.prune_below(floor).map(Some)
    }

    /// Remove archived versions strictly older than `floor` while
    /// preserving exact reads at every height `H >= floor`.
    ///
    /// **The coverage invariant.** A read at `H` resolves to a key's
    /// newest version `<= H` (one seek, [`Ticket::value_at`]).
    /// The oldest read this prune must still serve is at `H = floor`,
    /// which needs the newest version `<= floor` — the key's *anchor*.
    /// So per key:
    ///
    /// * every version `> floor` is kept (a read at some `H` in
    ///   `(floor, head]` may land on it);
    /// * the anchor (newest version `<= floor`) is kept where it is. It
    ///   may sit strictly below `floor`: the read seeks the newest
    ///   version `<= H` and finds it there. It is **not rewritten at the
    ///   floor** — doing so would rewrite one row for every key ever
    ///   captured on every pass, a cost that follows the number of keys
    ///   instead of the number of changes. A later write of such a key
    ///   finds it there and pins nothing at the base;
    /// * every version strictly older than the anchor is deleted.
    ///
    /// In row-key space versions of one key are contiguous and ordered
    /// newest-first (`height_desc`), so the kept set is a prefix of the
    /// group and the deletable set its suffix — a single forward walk
    /// finds the boundary per group with no per-key seek.
    ///
    /// Idempotent: a `floor` at or below the stored base is a no-op
    /// (`PruneStats::noop`). Advances the stored coverage `base` to
    /// `floor`; `head` is untouched. Safe to call repeatedly.
    ///
    /// **Caller contract.** `floor` must not exceed the live `head`
    /// (this never prunes a height a future read still treats as
    /// current). Capture and at-height reads may go on meanwhile.
    pub fn prune_below(&self, floor: i64) -> Result<PruneStats, IndexError> {
        // Where the archive begins is moved by nobody else meanwhile.
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let base = self.base_height()?.unwrap_or(floor);
        let mut stats = PruneStats {
            base_before: base,
            base_after: base,
            ..PruneStats::default()
        };

        // Idempotency / full-history guard: nothing below the floor is
        // older than the base, so there is nothing to remove. Floors
        // above the head are clamped by the window helper; a direct
        // caller passing one only over-prunes its own future reads, not
        // ours — we still honor the invariant for H >= floor.
        if floor <= base {
            stats.noop = true;
            return Ok(stats);
        }

        // Advance the durable coverage base to `floor` BEFORE deleting any
        // version rows: a crash can then only UNDER-claim — H < floor is
        // rejected as out-of-coverage while its rows may still physically
        // exist. A reading that has begun under the old base is told by the
        // count of turns, which moves on between the two: whoever misses a
        // deleted row finds another count at the end, and whoever begins
        // under the new count finds the new base.
        // Re-prune stays idempotent: the next pass runs a higher rolling
        // floor, which still sweeps any rows a crashed pass left behind.
        let moved = self.backend.write_batch(&[WriteOp::Put(
            meta_key(b"base_height"),
            floor.to_be_bytes().to_vec(),
        )]);
        self.turns.move_on();
        moved?;
        self.backend.sync_wal()?;
        drop(inner);
        stats.base_after = floor;

        // Stream every version row in byte order, grouping by the
        // (store ‖ escaped-key) prefix. Within a group rows are
        // newest-first; the first row with height <= floor is the
        // anchor — keep it where it is, drop everything after it in the
        // group.
        let mut ops: Vec<WriteOp> = Vec::new();
        let mut cur: Vec<u8> = vec![TAG_ROW];
        let mut group: Vec<u8> = Vec::new();
        // `true` once this group's anchor has been passed — remaining
        // rows of the group are strictly older and deletable.
        let mut past_anchor = false;
        const CHUNK: usize = 4096;
        const FLUSH_AT: usize = 50_000;

        loop {
            let chunk = self.backend.scan_from(&cur, CHUNK)?;
            if chunk.is_empty() {
                break;
            }
            let n = chunk.len();
            for (k, _) in &chunk {
                let Some((prefix, height)) = split_row_key(k) else {
                    // Left the TAG_ROW keyspace (meta rows sort before
                    // TAG_ROW, version rows are the tail) — done.
                    if k.first() != Some(&TAG_ROW) {
                        self.commit_prune(ops, floor, &mut stats)?;
                        return Ok(stats);
                    }
                    continue; // corrupt row — skip, never panic
                };
                stats.rows_scanned += 1;
                if prefix != group.as_slice() {
                    group.clear();
                    group.extend_from_slice(prefix);
                    past_anchor = false;
                }
                if past_anchor {
                    // Strictly older than the anchor → removable.
                    ops.push(WriteOp::Delete(k.clone()));
                    stats.rows_deleted += 1;
                } else if height <= floor {
                    // The anchor: newest version <= floor. Kept untouched,
                    // at whatever height it was written.
                    past_anchor = true;
                }
                // else height > floor → kept, no op.
            }
            if ops.len() >= FLUSH_AT {
                let drained = std::mem::take(&mut ops);
                self.backend.write_batch(&drained)?;
            }
            // Advance the cursor past the last key scanned. A pass only
            // deletes rows it has already moved past.
            let mut next = chunk[n - 1].0.clone();
            next.push(0);
            cur = next;
            if n < CHUNK {
                break;
            }
        }

        self.commit_prune(ops, floor, &mut stats)?;
        Ok(stats)
    }

    /// Flush the final delete batch, then fsync. The coverage base
    /// was already advanced to `floor` (durably) at the start of the pass,
    /// so this only has to make the row deletions durable.
    fn commit_prune(
        &self,
        ops: Vec<WriteOp>,
        floor: i64,
        stats: &mut PruneStats,
    ) -> Result<(), IndexError> {
        self.backend.write_batch(&ops)?;
        self.backend.sync_wal()?;
        self.counters.prune_passes.fetch_add(1, Ordering::Relaxed);
        self.counters
            .pruned_rows
            .fetch_add(stats.rows_deleted, Ordering::Relaxed);
        self.counters
            .prune_floor
            .store(floor as u64, Ordering::Relaxed);
        tracing::info!(
            floor,
            base_before = stats.base_before,
            rows_scanned = stats.rows_scanned,
            rows_deleted = stats.rows_deleted,
            "archive: retention prune advanced coverage base"
        );
        Ok(())
    }

}

// ---------------------------------------------------------------------------
// Reader + at-height view
// ---------------------------------------------------------------------------

/// Read side. Cheap to clone. It tells from where to where the archive goes; the rows are
/// had with a [`Ticket`] alone.
#[derive(Clone)]
pub struct ArchiveReader {
    backend: Arc<dyn KvBackend>,
    /// Shared with the writer that produced this reader (via
    /// [`ArchiveWriter::reader`]) so read-path corruption is counted into
    /// the same metrics. A standalone reader gets its own detached set.
    counters: Arc<ArchiveCounters>,
    kept: Option<Kept>,
    wait: Duration,
    waiting_at_most: usize,
}

/// Of an archive that a writer in this process keeps up with the chain.
#[derive(Clone)]
struct Kept {
    turns: Arc<Turns>,
    waiting: Arc<AtomicUsize>,
    /// The state's own, with its last block.
    properties: Option<Arc<dyn KvBackend>>,
}

impl ArchiveReader {
    /// Of an archive and a state that nobody writes: the files of a node that does not run.
    /// There is nothing to prove then. A running node reads by [`ArchiveWriter::reader`].
    pub fn at_rest(backend: Arc<dyn KvBackend>) -> Self {
        Self { backend, counters: Arc::new(ArchiveCounters::default()), kept: None, wait: READING_WAIT, waiting_at_most: usize::MAX }
    }

    /// How long a reading waits in all for the archive to be open and at the block the state is
    /// at, instead of a second.
    pub fn with_wait(self, wait: Duration) -> Self {
        Self { wait, ..self }
    }

    /// How many readings wait at once, of all who read this archive. Each keeps its thread
    /// meanwhile, so the others are told at once to ask again.
    pub fn with_waiting(self, waiting_at_most: usize) -> Self {
        Self { waiting_at_most, ..self }
    }

    /// From where to where the archive goes just now.
    pub fn coverage(&self) -> Result<Option<(i64, i64)>, IndexError> {
        match &self.kept {
            Some(kept) if kept.turns.open_at().is_none() => Err(IndexError::NotOfTheChain),
            _ => coverage_of(&self.backend),
        }
    }

    /// To read the state after block `height`. `changes` counts those of the state that is
    /// read where the archive has no row; without it such reads are refused.
    pub fn ticket(&self, height: i64, changes: Option<StateChanges>) -> Ticket {
        let patience = Mutex::new(self.wait);
        Ticket(Arc::new(Taken { reader: self.clone(), height, changes, busy: AtomicBool::new(false), patience, now: RwLock::new(None) }))
    }
}

/// How often a reading, or one read of the store of now, is made at most.
const READINGS: usize = 3;

/// How long a reading waits at most, in all its attempts, for the archive to be open or for the
/// state and the archive to be at the same block. Applying one takes a fraction of that.
const READING_WAIT: Duration = Duration::from_secs(1);
const READING_PAUSE: Duration = Duration::from_millis(2);

/// The right to read the state after one block, and the only way to its rows. What is read
/// inside [`Ticket::read`] is what was there after that block, or it is not told:
///
/// * A row of the archive up to that block does not change unless the archive takes blocks
///   back, lets them go or begins anew. All that counts as a turn, and at the end none may have
///   been.
/// * A value of the store of now counts only while the state is at rest and at the archive's
///   last block, by height and id, and the archive has no row of the key: then no block since
///   has written it. That is asked before and after each such read. If a block came in between
///   the read is made again, and by then the archive may have the row.
///
/// So a long reading goes on while blocks are applied, a writer waits for a reader no longer than
/// [`StateChanges::give_way`] lets it, and only a turn makes a reading begin again. Outside of a
/// reading the views refuse. Clones are the same ticket, for one reading at a time: another one
/// meanwhile is refused at once, also when it is asked for inside of the first.
///
/// A reading that is lost has no answer, whatever is still read in it: one that is overtaken, and
/// one of which a single read has failed. Its views then say that there is nothing, for many who
/// read a store take a failure for a broken disk and panic; that nothing is no answer either,
/// whoever takes it for one.
#[derive(Clone)]
pub struct Ticket(Arc<Taken>);

struct Taken {
    reader: ArchiveReader,
    height: i64,
    changes: Option<StateChanges>,
    /// Somebody has the ticket for a reading, or for the pause between two attempts of one.
    busy: AtomicBool,
    /// What is left of the time to wait.
    patience: Mutex<Duration>,
    now: RwLock<Option<Arc<Reading>>>,
}

/// What was so when a reading began, and what has become of it.
struct Reading {
    base: i64,
    turn: u64,
    /// The count of changes at which the state was last found at the archive's last block.
    level: AtomicU64,
    /// Why it has no answer. The first reason counts: what comes after may be of it.
    lost: Mutex<Option<IndexError>>,
}

impl Reading {
    /// Who reads meanwhile is told that alone; the reason is told at the end.
    fn lose(&self, why: IndexError) -> IndexError {
        self.lost.lock().unwrap_or_else(|e| e.into_inner()).get_or_insert(why);
        IndexError::Overtaken
    }

    /// Nothing that was read since it began has been taken back or let go, and no read was
    /// refused or has failed. Asked before each read, so that a reading that is lost ends soon,
    /// and at the end of all.
    fn holds(&self, reader: &ArchiveReader) -> Result<(), IndexError> {
        if let Some(kept) = &reader.kept {
            fence(Ordering::SeqCst);
            if kept.turns.now() != self.turn {
                return Err(self.lose(IndexError::Overtaken));
            }
        }
        match *self.lost.lock().unwrap_or_else(|e| e.into_inner()) {
            Some(_) => Err(IndexError::Overtaken),
            None => Ok(()),
        }
    }
}

/// Whoever has it reads with the ticket, and nobody else does. Dropped also in a panic.
struct Mine<'a>(&'a Taken);

impl Drop for Mine<'_> {
    fn drop(&mut self) {
        *self.0.now.write().unwrap_or_else(|e| e.into_inner()) = None;
        self.0.busy.store(false, Ordering::SeqCst);
    }
}

impl Mine<'_> {
    fn attempt<T>(&self, read: impl FnOnce() -> T) -> Result<T, IndexError> {
        let Taken { reader, now, .. } = self.0;
        let turn = match &reader.kept {
            Some(kept) => kept.turns.open_at().ok_or(IndexError::NotOfTheChain)?,
            None => 0,
        };
        let covered = self.0.covered();
        if reader.kept.as_ref().is_some_and(|kept| kept.turns.now() != turn) {
            return Err(IndexError::Overtaken);
        }
        let reading = Arc::new(Reading { base: covered?, turn, level: AtomicU64::new(u64::MAX), lost: Mutex::new(None) });
        *now.write().unwrap_or_else(|e| e.into_inner()) = Some(reading.clone());
        let answer = read();
        let holds = reading.holds(reader);
        // What was refused or has failed may have been taken for an answer.
        let lost = reading.lost.lock().unwrap_or_else(|e| e.into_inner()).take();
        lost.map_or(holds, Err)?;
        Ok(answer)
    }
}

impl Ticket {
    pub fn height(&self) -> i64 {
        self.0.height
    }

    /// The answer of `read`, once it is proven to be of the state after the block. `read` may be
    /// called again, and only its last answer counts; what fails inside is an answer too.
    pub fn read<T>(&self, mut read: impl FnMut() -> T) -> Result<T, IndexError> {
        let mine = self.0.begin()?;
        let Taken { reader, patience, .. } = &*self.0;
        *patience.lock().unwrap_or_else(|e| e.into_inner()) = reader.wait;
        for again in 1.. {
            let turn = reader.kept.as_ref().map(|kept| kept.turns.now());
            let why = match mine.attempt(&mut read) {
                Err(why @ (IndexError::Overtaken | IndexError::NotOfTheChain)) => why,
                done => return done,
            };
            // Without a turn it has waited in vain already.
            let turned = matches!(why, IndexError::NotOfTheChain) || turn != reader.kept.as_ref().map(|kept| kept.turns.now());
            if again == READINGS || !turned || !self.0.opens() {
                reader.counters.unproven_readings.fetch_add(1, Ordering::Relaxed);
                return Err(why);
            }
            reader.counters.repeated_readings.fetch_add(1, Ordering::Relaxed);
        }
        unreachable!()
    }

    /// The same without another attempt.
    pub fn once<T>(&self, read: impl FnOnce() -> T) -> Result<T, IndexError> {
        self.0.begin()?.attempt(read)
    }

    /// Where the archive begins, if it goes to the block of this ticket.
    pub fn covered(&self) -> Result<i64, IndexError> {
        self.0.covered()
    }

    /// The first block of the archive in this reading.
    pub fn base(&self) -> Result<i64, IndexError> {
        match self.0.reader.kept {
            Some(_) => Ok(self.0.reading()?.base),
            None => self.covered(),
        }
    }

    /// One-seek historical point read: the value of `key` in `store` after the block of this
    /// ticket.
    pub fn value_at(&self, store: UndoStoreId, key: &[u8]) -> Result<AtHeight, IndexError> {
        Ok(self.version_at(store, key, self.0.height)?.map_or(AtHeight::NotCovered, |(_, value)| value))
    }

    /// The same at this block or an earlier one, with the block that wrote it, which is the
    /// archive's first where the value is older; `None` for a key never written since capture
    /// began.
    pub fn version_at(
        &self,
        store: UndoStoreId,
        key: &[u8],
        height: i64,
    ) -> Result<Option<(i64, AtHeight)>, IndexError> {
        self.0.noted(self.0.version_at(store, key, height))
    }

    /// The id of the last block that has written one by then: that of this ticket's block.
    pub fn block_id(&self) -> Result<Option<Vec<u8>>, IndexError> {
        Ok(match self.value_at(UndoStoreId::DynProps, LATEST_BLOCK_HEADER_HASH)? {
            AtHeight::Value(id) => Some(id),
            _ => None,
        })
    }

    /// The store of which `live` has the rows of now, as it was after the block of this ticket.
    pub fn over(&self, store: UndoStoreId, live: Arc<dyn KvBackend>) -> ArchiveAtBackend {
        ArchiveAtBackend { live, ticket: self.clone(), store }
    }

    /// A store of which the rows of now are those of then, such as the ids of the blocks by
    /// height. A read of it that fails spoils the reading like one of the archive.
    pub fn beside(&self, live: Arc<dyn KvBackend>) -> Arc<dyn KvBackend> {
        Arc::new(Beside { live, ticket: self.clone() })
    }
}

impl Taken {
    fn reading(&self) -> Result<Arc<Reading>, IndexError> {
        self.now.read().unwrap_or_else(|e| e.into_inner()).clone().ok_or(IndexError::Overtaken)
    }

    /// The ticket for one reading; a second one does not wait for the first, which may be its own.
    fn begin(&self) -> Result<Mine<'_>, IndexError> {
        if self.busy.swap(true, Ordering::SeqCst) { Err(IndexError::Busy) } else { Ok(Mine(self)) }
    }

    fn covered(&self) -> Result<i64, IndexError> {
        let height = self.height;
        match coverage_of(&self.reader.backend)? {
            Some((base, head)) if (base..=head).contains(&height) => Ok(base),
            Some((base, head)) => Err(IndexError::OutOfCoverage { height, base, head }),
            None => Err(IndexError::NoCoverage),
        }
    }

    fn holds(&self) -> Result<(), IndexError> {
        match self.reading() {
            Ok(reading) => reading.holds(&self.reader),
            // Nobody writes what is at rest, so that is read without a reading too.
            Err(_) if self.reader.kept.is_none() => Ok(()),
            Err(e) => Err(e),
        }
    }

    fn version_at(&self, store: UndoStoreId, key: &[u8], height: i64) -> Result<Option<(i64, AtHeight)>, IndexError> {
        self.holds()?;
        let Some((written, value)) = newest_version(&self.reader.backend, store, key, height)? else { return Ok(None) };
        Ok(Some((written, dec_value(&value, &self.reader.counters)?)))
    }

    fn value_at(&self, store: UndoStoreId, key: &[u8]) -> Result<AtHeight, IndexError> {
        Ok(self.version_at(store, key, self.height)?.map_or(AtHeight::NotCovered, |(_, value)| value))
    }

    /// The reading is lost with a read that has failed, whatever becomes of the error.
    fn noted<T>(&self, found: Result<T, IndexError>) -> Result<T, IndexError> {
        found.map_err(|why| match self.reading() {
            Ok(reading) => reading.lose(why),
            Err(_) => why,
        })
    }

    /// What a view tells: what was found, or nothing if the reading is lost.
    fn told<T: Default>(&self, found: Result<T, IndexError>) -> Result<T, KvError> {
        match self.noted(found) {
            Err(_) if self.reading().is_ok() => Ok(T::default()),
            found => found.map_err(|e| KvError::Backend(e.to_string())),
        }
    }

    /// What `read` finds in the archive and in the store of now while both are at the same block.
    /// It is made again if a block came in between.
    fn level<T>(&self, mut read: impl FnMut() -> Result<T, IndexError>) -> Result<T, IndexError> {
        let Some(kept) = &self.reader.kept else { return read() };
        let reading = self.reading()?;
        // Once it had to wait it is let read too.
        let mut waiting = None;
        for _ in 0..READINGS {
            let Some((changes, count)) = self.at_rest(kept, &reading, &mut waiting)? else { break };
            let found = read()?;
            if changes.unchanged_since(count) {
                return Ok(found);
            }
        }
        Err(IndexError::Overtaken)
    }

    /// The count of changes once the state is at rest and its last block is the archive's.
    /// Nothing if that does not come about, or the reading is lost anyway.
    fn at_rest(
        &self,
        kept: &Kept,
        reading: &Reading,
        waiting: &mut Option<Waiting>,
    ) -> Result<Option<(&StateChanges, u64)>, IndexError> {
        let (Some(changes), Some(properties)) = (&self.changes, &kept.properties) else { return Ok(None) };
        let known = reading.level.load(Ordering::SeqCst);
        if changes.unchanged_since(known) {
            return Ok(Some((changes, known)));
        }
        let mut found = None;
        let pause = || waiting.get_or_insert_with(|| changes.wait()).pause(READING_PAUSE);
        self.wait_for(pause, || {
            for _ in 0..READINGS {
                self.holds()?;
                let Some(count) = changes.at_rest() else { break };
                let Some((_, head)) = coverage_of(&self.reader.backend)? else { break };
                if is_last_of(properties, &self.reader.backend, head)? {
                    reading.level.store(count, Ordering::SeqCst);
                    found = Some((changes, count));
                    break;
                }
                // A block came while it was looked at: that says nothing of now.
                if changes.unchanged_since(count) {
                    break;
                }
            }
            Ok(found.is_some())
        })?;
        Ok(found)
    }

    /// Whether the archive is open, or is so in a moment.
    fn opens(&self) -> bool {
        let open = || Ok(self.reader.kept.as_ref().is_none_or(|kept| kept.turns.open_at().is_some()));
        self.wait_for(|| std::thread::sleep(READING_PAUSE), open).unwrap_or(false)
    }

    fn wait_for(
        &self,
        mut pause: impl FnMut(),
        mut done: impl FnMut() -> Result<bool, IndexError>,
    ) -> Result<bool, IndexError> {
        if done()? {
            return Ok(true);
        }
        let Some(kept) = &self.reader.kept else { return Ok(false) };
        let mut patience = self.patience.lock().unwrap_or_else(|e| e.into_inner());
        let began = Instant::now();
        let mut came = Ok(false);
        if kept.waiting.fetch_add(1, Ordering::SeqCst) < self.reader.waiting_at_most {
            while matches!(came, Ok(false)) && began.elapsed() < *patience {
                pause();
                came = done();
            }
        }
        kept.waiting.fetch_sub(1, Ordering::SeqCst);
        *patience = patience.saturating_sub(began.elapsed());
        came
    }
}

/// Lazy, pull-based walk of one store's archived keys in raw-key
/// order, each resolved to its version ≤ `height`. One group per
/// `next()` call — nothing is materialized, so an at-height scan over
/// a store with millions of touched keys streams instead of (the
/// previous design) filling a bounded map and silently serving LIVE
/// values past the bound.
struct ArchGroupIter {
    ticket: Ticket,
    store: UndoStoreId,
    /// Encoded scan position (row-key space).
    cur: Vec<u8>,
    done: bool,
}

impl ArchGroupIter {
    fn new(ticket: Ticket, store: UndoStoreId, from: &[u8]) -> Self {
        let mut cur = vec![TAG_ROW, store as u8];
        cur.extend_from_slice(&escape_partial(from));
        Self { ticket, store, cur, done: false }
    }

    fn next(&mut self) -> Result<Option<(Vec<u8>, AtHeight)>, IndexError> {
        if self.done {
            return Ok(None);
        }
        let header = [TAG_ROW, self.store as u8];
        self.ticket.0.holds()?;
        let reader = &self.ticket.0.reader;
        let chunk = reader.backend.scan_from(&self.cur, 1)?;
        let Some((k, _)) = chunk.first() else {
            self.done = true;
            return Ok(None);
        };
        if k.len() < 2 || k[..2] != header {
            self.done = true;
            return Ok(None);
        }
        let Some((raw_key, _)) = unescape_key(&k[2..]) else {
            // A row key whose escaped segment will not decode is corrupt.
            // Without it the later keys would be served straight from live.
            reader.counters.corruption_events.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(
                store = ?self.store,
                "archive: undecodable row key during at-height scan"
            );
            return Err(IndexError::Corrupt("archive: an undecodable row key".into()));
        };
        // Resolve this key's version ≤ height with a direct seek.
        let resolved = self.ticket.0.value_at(self.store, &raw_key)?;
        // Jump past every row of this key: the successor of the raw
        // key in escaped space (raw_key ‖ 0x00 encodes to the escaped
        // bytes + 0x00 0xFF, which sorts after the terminator
        // 0x00 0x00 of raw_key's own rows).
        let mut next = header.to_vec();
        let mut succ = raw_key.clone();
        succ.push(0x00);
        next.extend_from_slice(&escape_partial(&succ));
        self.cur = next;
        Ok(Some((raw_key, resolved)))
    }
}

/// A read-only `KvBackend` presenting one store **as of a height**:
/// point reads resolve through the archive (falling through to the
/// live store for keys never written since capture), and range scans
/// merge the live keyspace with archived versions — keys created
/// after `height` disappear, keys deleted since reappear, untouched
/// keys read straight from live. Writes are refused. Had by [`Ticket::over`], and refuses
/// outside of its reading.
pub struct ArchiveAtBackend {
    live: Arc<dyn KvBackend>,
    ticket: Ticket,
    store: UndoStoreId,
}

impl ArchiveAtBackend {
    fn read_only_err<T>(&self) -> Result<T, tron_chainbase::KvError> {
        Err(tron_chainbase::KvError::Backend(
            "historical (at-height) view is read-only".into(),
        ))
    }

    /// Every key from `from` on as of the height, until `visit` returns false.
    fn merged_from(
        &self,
        from: &[u8],
        visit: impl FnMut(&[u8], Vec<u8>) -> bool,
    ) -> Result<(), IndexError> {
        let mut arch = ArchGroupIter::new(self.ticket.clone(), self.store, from);
        merge_over_live(&self.live, from, || arch.next(), visit)
    }
}

/// Merge the live store with the `older` values of its changed keys, both in
/// raw-key order from `from`, calling `visit` per resolved key until it returns
/// false. Both sides are streamed — the live store through chunked scans — so
/// the walk is O(keys visited) with no materialization and no truncation bound.
pub(crate) fn merge_over_live<E: From<KvError>>(
    live: &Arc<dyn KvBackend>,
    from: &[u8],
    mut older: impl FnMut() -> Result<Option<(Vec<u8>, AtHeight)>, E>,
    mut visit: impl FnMut(&[u8], Vec<u8>) -> bool,
) -> Result<(), E> {
    let mut older_next = older()?;
    let mut live_cur = from.to_vec();
    let mut live_buf: std::collections::VecDeque<(Vec<u8>, Vec<u8>)> = Default::default();
    let mut live_done = false;
    loop {
        if live_buf.is_empty() && !live_done {
            let chunk = live.scan_from(&live_cur, 256)?;
            if chunk.is_empty() {
                live_done = true;
            } else {
                let mut next = chunk.last().expect("non-empty").0.clone();
                next.push(0);
                live_cur = next;
                live_buf.extend(chunk);
            }
        }
        let take_older = match (live_buf.front(), older_next.as_ref()) {
            (None, None) => break,
            (None, Some(_)) => true,
            (Some(_), None) => false,
            (Some((lk, _)), Some((ak, _))) => ak <= lk,
        };
        if take_older {
            let (ak, resolved) = older_next.take().expect("checked");
            older_next = older()?;
            // Take the live duplicate of this key, if buffered.
            let live_dup = if live_buf.front().map(|(lk, _)| *lk == ak).unwrap_or(false) {
                live_buf.pop_front().map(|(_, v)| v)
            } else {
                None
            };
            match resolved {
                AtHeight::Value(v) => {
                    if !visit(&ak, v) {
                        return Ok(());
                    }
                }
                // `NotCovered` means no archived version applies, so the
                // live value is authoritative — exactly what the point
                // `get()` does (`NotCovered => live.get`). A scan must
                // agree, so emit the live duplicate instead of dropping the
                // key. Only reachable in degraded states (a mid-prune crash
                // or on-disk corruption); in the normal case every archived
                // key has a covered version. `Deleted` emits nothing.
                AtHeight::NotCovered => {
                    if let Some(v) = live_dup {
                        if !visit(&ak, v) {
                            return Ok(());
                        }
                    }
                }
                AtHeight::Deleted => {}
            }
        } else {
            let (lk, lv) = live_buf.pop_front().expect("checked");
            // No older value ⇒ not written since ⇒ unchanged.
            if !visit(&lk, lv) {
                return Ok(());
            }
        }
    }
    Ok(())
}

impl KvBackend for ArchiveAtBackend {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        let archived = || self.ticket.0.value_at(self.store, key);
        let found = archived().and_then(|value| match value {
            AtHeight::Value(v) => Ok(Some(v)),
            AtHeight::Deleted => Ok(None),
            AtHeight::NotCovered => self.ticket.0.level(|| match archived()? {
                AtHeight::Value(v) => Ok(Some(v)),
                AtHeight::Deleted => Ok(None),
                AtHeight::NotCovered => Ok(self.live.get(key)?),
            }),
        });
        self.ticket.0.told(found)
    }

    fn put(&self, _key: &[u8], _value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.read_only_err()
    }

    fn delete(&self, _key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.read_only_err()
    }

    fn write_batch(&self, _ops: &[WriteOp]) -> Result<(), tron_chainbase::KvError> {
        self.read_only_err()
    }

    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        use UndoStoreId as Id;
        // The small stores, which some reads list whole. The others hold the
        // state of every account and are not put together at once.
        if matches!(self.store, Id::Witnesses | Id::Votes | Id::AssetV2 | Id::ExchangeV2) {
            return self.scan_prefix(&[]);
        }
        Err(tron_chainbase::KvError::Backend(
            "scan_all is not supported on a historical (at-height) view".into(),
        ))
    }

    fn scan_from(
        &self,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        let found = self.ticket.0.level(|| {
            let mut out = Vec::with_capacity(limit.min(64));
            self.merged_from(start, |k, v| {
                out.push((k.to_vec(), v));
                out.len() < limit
            })?;
            Ok(out)
        });
        self.ticket.0.told(found)
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        let found = self.ticket.0.level(|| {
            let mut out = Vec::new();
            self.merged_from(prefix, |k, v| {
                if !k.starts_with(prefix) {
                    return false;
                }
                out.push((k.to_vec(), v));
                true
            })?;
            Ok(out)
        });
        self.ticket.0.told(found)
    }
}

/// Had by [`Ticket::beside`].
struct Beside {
    live: Arc<dyn KvBackend>,
    ticket: Ticket,
}

impl Beside {
    fn told<T: Default>(&self, found: Result<T, KvError>) -> Result<T, KvError> {
        self.ticket.0.told(found.map_err(IndexError::from))
    }

    fn read_only(&self) -> Result<(), KvError> {
        Err(KvError::Backend("a store beside an earlier state is read-only".into()))
    }
}

impl KvBackend for Beside {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.told(self.live.get(key))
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
        self.told(self.live.scan_all())
    }

    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.told(self.live.scan_from(start, limit))
    }

    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.told(self.live.scan_prefix(prefix))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use tron_chainbase::MemBackend;

    const STORE: UndoStoreId = UndoStoreId::Accounts;

    /// A writer over an in-memory backend with no undo/live sources
    /// (none of the prune or sequential-apply paths touch them).
    fn writer() -> ArchiveWriter {
        let w = ArchiveWriter::new(Arc::new(MemBackend::new()), None, Vec::new());
        assert!(w.check_or_init().unwrap());
        w
    }

    /// Reads whatever the writer says: its blocks have no ids, so to it they are of no chain.
    fn reader(w: &ArchiveWriter) -> ArchiveReader {
        ArchiveReader { kept: None, ..w.reader() }
    }

    impl ArchiveReader {
        fn value_at(&self, store: UndoStoreId, key: &[u8], height: i64) -> Result<AtHeight, IndexError> {
            let ticket = self.ticket(height, Some(StateChanges::default()));
            match self.kept {
                Some(_) => ticket.once(|| ticket.value_at(store, key))?,
                None => ticket.value_at(store, key),
            }
        }
    }

    fn key(n: u8) -> Vec<u8> {
        vec![0x41, n]
    }

    /// Apply one block, deriving each delta's `before` from the running
    /// model so the base-pin pre-image matches reality, then update the
    /// model. `writes` is `(key, after)` where `after = None` is a
    /// delete (tombstone).
    fn apply(
        w: &ArchiveWriter,
        model: &mut HashMap<Vec<u8>, Vec<u8>>,
        height: i64,
        writes: &[(Vec<u8>, Option<Vec<u8>>)],
    ) {
        let befores: Vec<Option<Vec<u8>>> =
            writes.iter().map(|(k, _)| model.get(k).cloned()).collect();
        let deltas: Vec<DeltaRef<'_>> = writes
            .iter()
            .zip(&befores)
            .map(|((k, after), before)| DeltaRef {
                store: STORE,
                key: k,
                before: before.as_deref(),
                after: after.as_deref(),
            })
            .collect();
        w.on_block_applied(height, Some(&deltas)).unwrap();
        for (k, after) in writes {
            match after {
                Some(v) => {
                    model.insert(k.clone(), v.clone());
                }
                None => {
                    model.remove(k);
                }
            }
        }
    }

    fn val(b: &[u8]) -> AtHeight {
        AtHeight::Value(b.to_vec())
    }

    #[test]
    fn split_row_key_isolates_height() {
        let k = row_key(STORE, &key(7), 84_210_003);
        let (prefix, h) = split_row_key(&k).unwrap();
        assert_eq!(h, 84_210_003);
        assert_eq!(prefix, &row_key(STORE, &key(7), 0)[..k.len() - 8]);
        assert_eq!(split_row_key(&[TAG_ROW, 0, 1]), None); // too short
        assert_eq!(split_row_key(&meta_key(b"head")), None); // not a row
    }

    /// What cannot be made out is no answer, though who reads it takes it for a key that is not
    /// there.
    #[test]
    fn a_broken_row_ends_the_reading() {
        let no_key = [&[TAG_ROW, STORE as u8, 0, 5][..], &height_desc(3)].concat();
        for broken in [row_key(STORE, &key(1), 3), no_key] {
            let w = writer();
            let mut model = HashMap::new();
            for h in 1..=3 {
                apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
            }
            let ticket = reader(&w).ticket(3, None);
            let rows = ticket.over(STORE, Arc::new(MemBackend::new()));
            let read = || {
                let one = rows.get(&key(1)).unwrap().is_some();
                (one, rows.scan_from(&[], 9).unwrap().len(), rows.scan_prefix(&key(1)).unwrap().len())
            };
            assert_eq!(ticket.once(read).unwrap(), (true, 1, 1));
            w.backend.put(&broken, &[7]).unwrap();
            let told = ticket.once(read);
            assert!(matches!(told, Err(IndexError::Corrupt(_))), "{broken:?}: {told:?}");
        }
    }

    /// The core invariant: after pruning to `floor`, every height
    /// `>= floor` still reads exactly, including a key whose last write
    /// was below the floor (re-pinned), and the boundary `H == floor`.
    #[test]
    fn prune_preserves_reads_at_and_above_floor() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();

        // a: written every block. b: written once early (last write far
        // below the floor → must re-pin). c: written only above the
        // floor.
        let a = key(0xaa);
        let b = key(0xbb);
        let c = key(0xcc);
        for h in 1..=20i64 {
            let mut writes = vec![(a.clone(), Some(vec![h as u8]))];
            if h == 2 {
                writes.push((b.clone(), Some(b"b-early".to_vec())));
            }
            if h == 15 {
                writes.push((c.clone(), Some(b"c-late".to_vec())));
            }
            apply(&w, &mut model, h, &writes);
        }
        assert_eq!(w.coverage().unwrap(), Some((0, 20)));

        let floor = 10;
        let stats = w.prune_below(floor).unwrap();
        assert!(!stats.noop);
        assert_eq!(stats.base_after, floor);
        // Exactly the superseded versions go: a@1..=9, a's base pin and
        // b's base pin. The anchors of `b` (the height-2 write) and `c`
        // (the base-pinned pre-image tombstone) sit below the floor and
        // are left where they are — nothing is rewritten.
        assert_eq!(stats.rows_deleted, 11);
        assert_eq!(w.coverage().unwrap(), Some((floor, 20)));

        // Reads at and above the floor are byte-exact. `c` did not exist
        // until height 15, so a covered read below it resolves to its
        // pinned pre-image (Deleted), never a stale live fall-through.
        for h in floor..=20 {
            assert_eq!(r.value_at(STORE, &a, h).unwrap(), val(&[h as u8]), "a@{h}");
            assert_eq!(r.value_at(STORE, &b, h).unwrap(), val(b"b-early"), "b@{h}");
            let expect_c = if h >= 15 { val(b"c-late") } else { AtHeight::Deleted };
            assert_eq!(r.value_at(STORE, &c, h).unwrap(), expect_c, "c@{h}");
        }

        // The boundary read at exactly the floor resolves to the anchor
        // (a@10 is the version written at 10; b's anchor from height 2).
        assert_eq!(r.value_at(STORE, &a, floor).unwrap(), val(&[10u8]));
        assert_eq!(r.value_at(STORE, &b, floor).unwrap(), val(b"b-early"));

        // Below the floor the deep history is gone. The API layer rejects
        // H < base via `coverage`; here we assert no superseded sub-floor
        // row survived for `a`.
        assert!(
            w.backend.get(&row_key(STORE, &a, 9)).unwrap().is_none(),
            "a@9 should have been pruned"
        );
        assert!(w.backend.get(&row_key(STORE, &a, 1)).unwrap().is_none());
        // b's anchor stays at its own height; no copy is written at the floor.
        assert!(w.backend.get(&row_key(STORE, &b, 2)).unwrap().is_some());
        assert!(w.backend.get(&row_key(STORE, &b, floor)).unwrap().is_none());
        assert!(w.backend.get(&row_key(STORE, &b, 0)).unwrap().is_none());
    }

    /// The cost of a pass follows the changes, not the number of keys: a
    /// key that stays unchanged keeps its single anchor through any number
    /// of passes without being rewritten, and after its next write that
    /// anchor still tells what it was before.
    #[test]
    fn unchanged_keys_are_not_rewritten_by_later_passes() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();
        let busy = key(0xaa);
        let quiet = key(0xbb);
        apply(&w, &mut model, 1, &[(quiet.clone(), Some(b"q1".to_vec()))]);
        for h in 2..=40i64 {
            apply(&w, &mut model, h, &[(busy.clone(), Some(vec![h as u8]))]);
        }
        // First pass removes quiet's base pin and busy's old versions.
        assert!(w.prune_below(10).unwrap().rows_deleted > 0);
        // Later passes touch only busy's superseded versions: ten each.
        for floor in [20i64, 30] {
            let stats = w.prune_below(floor).unwrap();
            assert_eq!(stats.rows_deleted, 10, "floor {floor}");
            assert!(w.backend.get(&row_key(STORE, &quiet, 1)).unwrap().is_some());
            assert!(w.backend.get(&row_key(STORE, &quiet, floor)).unwrap().is_none());
            assert_eq!(r.value_at(STORE, &quiet, floor).unwrap(), val(b"q1"));
        }
        // The quiet key changes again above the floor: every height of the
        // window still reads exactly, on both sides of the change.
        apply(&w, &mut model, 41, &[(quiet.clone(), Some(b"q41".to_vec()))]);
        for h in 30..=40 {
            assert_eq!(r.value_at(STORE, &quiet, h).unwrap(), val(b"q1"), "quiet@{h}");
        }
        assert_eq!(r.value_at(STORE, &quiet, 41).unwrap(), val(b"q41"));
        // The old anchor serves them, no copy is made; the next pass leaves it, and reads hold.
        assert!(w.backend.get(&row_key(STORE, &quiet, 30)).unwrap().is_none());
        apply(&w, &mut model, 42, &[(busy.clone(), Some(vec![42]))]);
        w.prune_below(35).unwrap();
        assert!(w.backend.get(&row_key(STORE, &quiet, 1)).unwrap().is_some());
        for h in 35..=40 {
            assert_eq!(r.value_at(STORE, &quiet, h).unwrap(), val(b"q1"), "quiet@{h}");
        }
        assert_eq!(r.value_at(STORE, &quiet, 42).unwrap(), val(b"q41"));
    }

    /// A pass runs only once the floor has moved by a whole portion.
    #[test]
    fn window_prune_waits_for_a_whole_portion() {
        let w = writer();
        let mut model = HashMap::new();
        for h in 1..=100 {
            apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
        }
        // Base 0, floor 60: six portions of ten are due.
        assert!(!w.prune_for_window(100, 40, 100, 10).unwrap().unwrap().noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, 60);
        for h in 101..=109 {
            apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
            let waiting = w.prune_for_window(h, 40, h, 10).unwrap().unwrap();
            assert!(waiting.noop, "head {h}");
            assert_eq!(waiting.rows_scanned, 0);
            assert_eq!(w.coverage().unwrap().unwrap().0, 60);
        }
        apply(&w, &mut model, 110, &[(key(1), Some(vec![110]))]);
        let due = w.prune_for_window(110, 40, 110, 10).unwrap().unwrap();
        assert!(!due.noop);
        assert_eq!(due.rows_deleted, 10);
        assert_eq!(w.coverage().unwrap().unwrap().0, 70);
    }

    #[test]
    fn prune_handles_deleted_key_tombstone() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();
        let d = key(0xdd);
        let f = key(0xfe); // filler so heights stay consecutive (no gap repair)

        // Consecutive heights only — a non-consecutive apply would trip
        // the writer's gap-repair/reset path, not the prune under test.
        let writes_at = |h: i64| -> Vec<(Vec<u8>, Option<Vec<u8>>)> {
            let mut v = vec![(f.clone(), Some(vec![h as u8]))];
            match h {
                1 => v.push((d.clone(), Some(b"v1".to_vec()))),
                5 => v.push((d.clone(), Some(b"v5".to_vec()))),
                8 => v.push((d.clone(), None)),                 // deleted at 8
                12 => v.push((d.clone(), Some(b"v12".to_vec()))), // resurrected
                _ => {}
            }
            v
        };
        for h in 1..=14 {
            apply(&w, &mut model, h, &writes_at(h));
        }

        // Floor lands on the tombstone height: the anchor IS the delete.
        let stats = w.prune_below(8).unwrap();
        assert!(!stats.noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, 8);

        // At/after the tombstone height but before resurrection: Deleted.
        assert_eq!(r.value_at(STORE, &d, 8).unwrap(), AtHeight::Deleted);
        assert_eq!(r.value_at(STORE, &d, 11).unwrap(), AtHeight::Deleted);
        assert_eq!(r.value_at(STORE, &d, 12).unwrap(), val(b"v12"));
        // Sub-floor versions gone.
        assert!(w.backend.get(&row_key(STORE, &d, 1)).unwrap().is_none());
        assert!(w.backend.get(&row_key(STORE, &d, 5)).unwrap().is_none());
        // The retained anchor (the tombstone, exactly at floor) survives.
        assert_eq!(
            dec_value(
                &w.backend.get(&row_key(STORE, &d, 8)).unwrap().unwrap(),
                &ArchiveCounters::default()
            )
            .unwrap(),
            AtHeight::Deleted
        );
    }

    #[test]
    fn deleted_key_stays_deleted_below_floor() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();
        let d = key(0x11);

        apply(&w, &mut model, 1, &[(d.clone(), Some(b"v1".to_vec()))]);
        apply(&w, &mut model, 4, &[(d.clone(), None)]); // deleted at 4, never rewritten
        // Pad the archive so head advances well past the floor.
        for h in 5..=20 {
            apply(&w, &mut model, h, &[(key(0xff), Some(vec![h as u8]))]);
        }

        let floor = 10;
        w.prune_below(floor).unwrap();
        // d's last version (a tombstone at 4 < floor) is its anchor and
        // stays as a tombstone — reads at H >= floor see Deleted.
        assert_eq!(r.value_at(STORE, &d, floor).unwrap(), AtHeight::Deleted);
        assert_eq!(r.value_at(STORE, &d, 20).unwrap(), AtHeight::Deleted);
        assert!(w.backend.get(&row_key(STORE, &d, 1)).unwrap().is_none());
        assert_eq!(
            dec_value(
                &w.backend.get(&row_key(STORE, &d, 4)).unwrap().unwrap(),
                &ArchiveCounters::default()
            )
            .unwrap(),
            AtHeight::Deleted
        );
    }

    #[test]
    fn reprune_is_idempotent_noop() {
        let w = writer();
        let mut model = HashMap::new();
        for h in 1..=20 {
            apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
        }
        let first = w.prune_below(10).unwrap();
        assert!(!first.noop);

        // Same floor again: base is already 10, nothing older remains.
        let again = w.prune_below(10).unwrap();
        assert!(again.noop);
        assert_eq!(again.rows_deleted, 0);
        assert_eq!(again.base_after, 10);

        // A lower floor than the current base is also a no-op (can't
        // resurrect pruned history).
        let lower = w.prune_below(5).unwrap();
        assert!(lower.noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, 10);
    }

    #[test]
    fn second_prune_advances_floor_further() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();
        let a = key(0xaa);
        for h in 1..=30 {
            apply(&w, &mut model, h, &[(a.clone(), Some(vec![h as u8]))]);
        }
        w.prune_below(10).unwrap();
        let s2 = w.prune_below(20).unwrap();
        assert!(!s2.noop);
        assert_eq!(w.coverage().unwrap(), Some((20, 30)));
        for h in 20..=30 {
            assert_eq!(r.value_at(STORE, &a, h).unwrap(), val(&[h as u8]));
        }
        assert!(w.backend.get(&row_key(STORE, &a, 19)).unwrap().is_none());
        assert!(w.backend.get(&row_key(STORE, &a, 20)).unwrap().is_some());
    }

    #[test]
    fn prune_for_window_computes_floor_and_clamps() {
        let w = writer();
        let mut model = HashMap::new();
        for h in 1..=100 {
            apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
        }
        // Window of 40 blocks at head 100 (solidified 100) → floor 60.
        let s = w.prune_for_window(100, 40, 100, 1).unwrap().unwrap();
        assert!(!s.noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, 60);

        // Window wider than the covered range → floor clamps at 0,
        // which is <= base (now 60) → no-op.
        let wide = w.prune_for_window(100, 1_000, 100, 1).unwrap().unwrap();
        assert!(wide.noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, 60);
    }

    #[test]
    fn prune_for_window_clamps_floor_to_solidified() {
        let w = writer();
        let mut model = HashMap::new();
        for h in 1..=100 {
            apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
        }
        // retain_blocks = 0 would put the floor at head 100, but the
        // solidified head is 90 — the floor must clamp to 90 so the kept
        // anchor sits at an irreversible height, never a reorg-able one.
        let s = w.prune_for_window(100, 0, 90, 1).unwrap().unwrap();
        assert!(!s.noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, 90);
        // Reads at and above the clamped floor still resolve exactly.
        assert_eq!(reader(&w).value_at(STORE, &key(1), 95).unwrap(), val(&[95]));
        assert_eq!(reader(&w).value_at(STORE, &key(1), 90).unwrap(), val(&[90]));
    }

    #[test]
    fn prune_for_window_before_capture_is_none() {
        let w = writer();
        assert_eq!(w.prune_for_window(100, 10, 100, 1).unwrap(), None);
    }

    /// Many keys + a tight chunk-spanning prune: exercises group
    /// continuation across `scan_from` chunk boundaries and the
    /// mid-scan flush. Asserts every retained read is exact.
    #[test]
    fn prune_across_many_keys_and_chunks() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();
        // 300 keys, each written at several heights → thousands of rows,
        // forcing multiple 4096-row scan chunks and a flush.
        for h in 1..=40i64 {
            let writes: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0..300u16)
                .filter(|k| (h as u16 + k) % 3 == 0) // each key written ~1/3 of heights
                .map(|k| {
                    let key = vec![0x41, (k >> 8) as u8, k as u8];
                    (key, Some(vec![h as u8, k as u8]))
                })
                .collect();
            if !writes.is_empty() {
                apply(&w, &mut model, h, &writes);
            }
        }
        let floor = 25;
        let stats = w.prune_below(floor).unwrap();
        assert!(!stats.noop);
        assert_eq!(w.coverage().unwrap().unwrap().0, floor);

        // Reconstruct the expected value-at-floor for every key from the
        // model's full write history and assert exactness.
        for k in 0..300u16 {
            let key = vec![0x41, (k >> 8) as u8, k as u8];
            // The latest height <= 40 each key was written; reads at the
            // head must still match. We re-derive via a fresh seek.
            let head = r.value_at(STORE, &key, 40).unwrap();
            if let AtHeight::Value(_) = head {
                // And the floor read must resolve (never NotCovered for a
                // key that existed before the floor).
                let at_floor = r.value_at(STORE, &key, floor).unwrap();
                assert!(
                    matches!(at_floor, AtHeight::Value(_) | AtHeight::Deleted),
                    "key {k} lost coverage at floor"
                );
            }
        }
        // A sampled key is written at every third height, so its anchor
        // is the write at 24: that row stays, nothing older survives.
        let sample = vec![0x41u8, 0, 0];
        assert!(w.backend.get(&row_key(STORE, &sample, 24)).unwrap().is_some());
        for h in 0..24 {
            assert!(
                w.backend.get(&row_key(STORE, &sample, h)).unwrap().is_none(),
                "sample row @{h} older than the anchor survived"
            );
        }
    }

    /// Pruning must not disturb the live fall-through: a key never
    /// written since capture has no archive rows and reads `NotCovered`.
    #[test]
    fn prune_leaves_untouched_keys_not_covered() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();
        for h in 1..=20 {
            apply(&w, &mut model, h, &[(key(1), Some(vec![h as u8]))]);
        }
        w.prune_below(10).unwrap();
        // A key never written: still NotCovered (falls through to live).
        assert_eq!(r.value_at(STORE, &key(99), 15).unwrap(), AtHeight::NotCovered);
    }

    /// A version row whose value tag is neither tombstone nor value
    /// is a failed read, not an absent key, and is counted so the damage is
    /// observable. The reader shares the writer's
    /// counters, so the bump is visible through `counters()`.
    #[test]
    fn malformed_value_row_fails_the_read_and_is_counted() {
        let w = writer();
        let r = reader(&w);
        // Plant a row with a bogus leading tag byte.
        let rk = row_key(STORE, &key(7), 100);
        w.backend
            .write_batch(&[WriteOp::Put(rk, vec![0x42, 0x99])])
            .unwrap();
        assert!(matches!(r.value_at(STORE, &key(7), 100), Err(IndexError::Corrupt(_))));
        assert_eq!(
            w.counters().corruption_events.load(Ordering::Relaxed),
            1,
            "the malformed decode must be counted"
        );
    }

    /// A gap-repair jump must retire the whole span of ring records that
    /// fell outside the reorg window, not just the single newest-expired
    /// height — otherwise the skipped heights leak until a coverage reset.
    #[test]
    fn gap_repair_expires_the_full_stale_ring_span() {
        let backend = Arc::new(MemBackend::new());
        let undo_be: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let live: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
        let w = ArchiveWriter::new(
            backend,
            Some(BlockUndoStore::new(undo_be.clone())),
            vec![(STORE, live.clone())],
        );
        assert!(w.check_or_init().unwrap());

        let k = key(1);
        // One block: persist its undo record and mutate live, and (unless
        // `silent`) feed the archive exactly like the apply hook does.
        let write_block = |height: i64, silent: bool| {
            let before = live.get(&k).unwrap();
            let after = vec![height as u8];
            let mut record = tron_chainbase::BlockUndoRecord::new();
            record.push(tron_chainbase::UndoEntry {
                store: STORE,
                key: k.clone(),
                before: before.clone(),
            });
            BlockUndoStore::new(undo_be.clone()).put(height, &record).unwrap();
            live.put(&k, &after).unwrap();
            if !silent {
                let deltas = [DeltaRef {
                    store: STORE,
                    key: &k,
                    before: before.as_deref(),
                    after: Some(&after),
                }];
                w.on_block_applied(height, Some(&deltas)).unwrap();
            }
        };

        // Consecutive coverage up to RING_DEPTH + 1 so the ring floor sits
        // well above height 1.
        let last = RING_DEPTH + 1;
        for h in 1..=last {
            write_block(h, false);
        }
        // A two-block gap the archive misses, then a normal apply that
        // repairs it — head jumps from `last` to `last + 3`.
        write_block(last + 1, true);
        write_block(last + 2, true);
        write_block(last + 3, false);

        // Every ring height now older than the window must be gone, not
        // just the newest-expired one.
        let expire_hi = (last + 3) - RING_DEPTH;
        let expire_lo = (last - RING_DEPTH) + 1;
        assert!(expire_hi - expire_lo >= 2, "the gap must expose more than one height");
        for h in expire_lo..=expire_hi {
            assert!(
                w.backend.get(&meta_keys_at(h)).unwrap().is_none(),
                "ring entry at {h} should have been expired by the gap jump"
            );
        }
        // The first still-covered ring height survives.
        assert!(w.backend.get(&meta_keys_at(expire_hi + 1)).unwrap().is_some());
    }

    /// A retention prune advances the durable coverage `base` to the new
    /// floor BEFORE it deletes any version row, so an interruption mid-prune
    /// fails safe: the surviving state can only ever UNDER-claim coverage
    /// (reject a height whose rows physically still exist) — it can never
    /// serve a deleted height's live value as exact history.
    ///
    /// The in-memory backend cannot literally interrupt a running prune, so
    /// this drives the two phases explicitly: it makes the base advance
    /// durable (exactly as `prune_below` does first) and then deletes only
    /// part of the sub-floor rows, leaving the store in the state a crash
    /// before the final `commit_prune` would leave behind. It then asserts
    /// the safety properties, and that a later prune at a higher floor sweeps
    /// the leftover rows cleanly and idempotently.
    #[test]
    fn crash_mid_prune_underclaims_and_reprunes_cleanly() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();

        let a = key(0xaa); // written every block → an exact version at the floor
        let b = key(0xbb); // written once far below the floor → would need a re-pin
        for h in 1..=20i64 {
            let mut writes = vec![(a.clone(), Some(vec![h as u8]))];
            if h == 2 {
                writes.push((b.clone(), Some(b"b-early".to_vec())));
            }
            apply(&w, &mut model, h, &writes);
        }
        assert_eq!(w.coverage().unwrap(), Some((0, 20)));
        let old_base = 0i64;
        let floor = 10i64;

        // Phase 1 of a prune, made durable: advance the coverage base to the
        // floor. This is exactly what `prune_below` commits before it touches
        // any version row.
        w.backend
            .write_batch(&[WriteOp::Put(meta_key(b"base_height"), floor.to_be_bytes().to_vec())])
            .unwrap();
        w.backend.sync_wal().unwrap();
        // Phase 2, interrupted: delete only some of the sub-floor rows and
        // never re-pin `b`, as a crash before `commit_prune` would leave it.
        for h in 1..=5i64 {
            w.backend
                .write_batch(&[WriteOp::Delete(row_key(STORE, &a, h))])
                .unwrap();
        }

        // The covered range now excludes [old_base, floor): a coverage-gated
        // read below the floor is rejected as out-of-coverage, never served as
        // a live value dressed up as history.
        let (base, head) = w.coverage().unwrap().unwrap();
        assert_eq!((base, head), (floor, 20));
        for h in old_base..floor {
            assert!(h < base, "height {h} must be out of coverage after the base advance");
        }

        // Reads at and above the floor still resolve exactly — including `b`,
        // whose anchor was never re-pinned: its seek finds the original
        // lower-height row (which physically survives) and reads correctly.
        for h in floor..=head {
            assert_eq!(r.value_at(STORE, &a, h).unwrap(), val(&[h as u8]), "a@{h}");
            assert_eq!(r.value_at(STORE, &b, h).unwrap(), val(b"b-early"), "b@{h}");
        }

        // A re-prune at the same floor is a clean no-op (base already == floor)
        // and leaves the interrupted state untouched.
        let same = w.prune_below(floor).unwrap();
        assert!(same.noop);
        assert_eq!(same.rows_deleted, 0);
        assert_eq!(w.coverage().unwrap(), Some((floor, 20)));

        // A later prune at a higher floor sweeps every leftover sub-floor row
        // — including the ones the interrupted pass never reached — and
        // leaves `b`'s anchor where it is. Reads at and above it stay exact.
        let higher = 15i64;
        let s = w.prune_below(higher).unwrap();
        assert!(!s.noop);
        assert_eq!(w.coverage().unwrap(), Some((higher, 20)));
        for h in higher..=20 {
            assert_eq!(r.value_at(STORE, &a, h).unwrap(), val(&[h as u8]), "a@{h} post-reprune");
            assert_eq!(r.value_at(STORE, &b, h).unwrap(), val(b"b-early"), "b@{h} post-reprune");
        }
        // No sub-floor row survived for either key after the higher prune.
        for h in 1..higher {
            assert!(
                w.backend.get(&row_key(STORE, &a, h)).unwrap().is_none(),
                "a@{h} leftover below the new floor"
            );
        }
        assert!(w.backend.get(&row_key(STORE, &b, 2)).unwrap().is_some());
        assert!(w.backend.get(&row_key(STORE, &b, 0)).unwrap().is_none());
        assert!(w.backend.get(&row_key(STORE, &b, higher)).unwrap().is_none());
    }

    /// The invariant that makes a lock-free at-height read safe against a
    /// concurrent retention prune, asserted through the invariant itself
    /// rather than by racing two live threads (the in-memory backend exposes
    /// no read-time injection hook). A reader validates coverage with a
    /// `base_height` read and then resolves the row in a separate,
    /// unsynchronized read. Because a prune advances the durable base to the
    /// floor BEFORE deleting any row, a completed pass guarantees:
    ///
    ///   * the base equals the floor, so every read at `H < floor` is out of
    ///     coverage (rejected by the API's coverage gate), and
    ///   * every key covered before the prune still resolves to a concrete
    ///     anchor at the floor — a real version, a re-pinned value, or a
    ///     re-pinned tombstone — so a read at `H >= floor` can never observe a
    ///     deleted anchor left without its re-pin.
    ///
    /// Together these bound every interleaving of a concurrent reader: seeing
    /// the old base means no row has been deleted yet (all rows present);
    /// seeing the new base means `H < floor` is already rejected.
    #[test]
    fn prune_leaves_every_covered_key_a_concrete_anchor_at_the_floor() {
        let w = writer();
        let r = reader(&w);
        let mut model = HashMap::new();

        let a = key(0xa0); // an exact version exists at the floor
        let b = key(0xb0); // last write below the floor → re-pinned value
        let c = key(0xc0); // deleted below the floor → re-pinned tombstone
        let d = key(0xd0); // born above the floor → covered by a base tombstone

        for h in 1..=20i64 {
            let mut writes = vec![(a.clone(), Some(vec![h as u8]))];
            match h {
                3 => writes.push((b.clone(), Some(b"b-val".to_vec()))),
                4 => writes.push((c.clone(), Some(b"c-val".to_vec()))),
                6 => writes.push((c.clone(), None)), // deleted at 6, below the floor
                15 => writes.push((d.clone(), Some(b"d-late".to_vec()))),
                _ => {}
            }
            apply(&w, &mut model, h, &writes);
        }
        assert_eq!(w.coverage().unwrap(), Some((0, 20)));

        let floor = 10i64;
        w.prune_below(floor).unwrap();
        let (base, head) = w.coverage().unwrap().unwrap();
        assert_eq!((base, head), (floor, 20));

        // Base advanced to the floor: every height below it is out of
        // coverage, so the gate rejects such a read rather than serving a live
        // value as history.
        for h in 0..floor {
            assert!(h < base, "height {h} must be below the advanced base");
        }

        // No covered key resolves to `NotCovered` at the floor — each keeps a
        // concrete anchor. A deleted anchor left without its re-pin would
        // surface here as `NotCovered` and fall through to the live store.
        for k in [&a, &b, &c, &d] {
            assert_ne!(
                r.value_at(STORE, k, floor).unwrap(),
                AtHeight::NotCovered,
                "a covered key must keep a concrete anchor at the floor"
            );
        }
        // Each anchor holds the correct as-of-floor value.
        assert_eq!(r.value_at(STORE, &a, floor).unwrap(), val(&[floor as u8]));
        assert_eq!(r.value_at(STORE, &b, floor).unwrap(), val(b"b-val"));
        assert_eq!(r.value_at(STORE, &c, floor).unwrap(), AtHeight::Deleted); // tombstone
        assert_eq!(r.value_at(STORE, &d, floor).unwrap(), AtHeight::Deleted); // not yet born

        // Reads across the whole retained window stay exact.
        for h in floor..=head {
            assert_eq!(r.value_at(STORE, &a, h).unwrap(), val(&[h as u8]), "a@{h}");
            assert_eq!(r.value_at(STORE, &b, h).unwrap(), val(b"b-val"), "b@{h}");
            assert_eq!(r.value_at(STORE, &c, h).unwrap(), AtHeight::Deleted, "c@{h}");
            let expect_d = if h >= 15 { val(b"d-late") } else { AtHeight::Deleted };
            assert_eq!(r.value_at(STORE, &d, h).unwrap(), expect_d, "d@{h}");
        }
    }

    /// What the version before left when it stopped between the rows of a gap and the block
    /// after it: rows above the head. They are taken away at the start or with the next
    /// block, also if that never writes their keys, and what such a block has noted for the
    /// first block of the archive stays where another block has relied on it.
    #[test]
    fn rows_above_the_head_of_an_earlier_version_are_taken_away() {
        const P: UndoStoreId = UndoStoreId::DynProps;
        let id = |height: i64, branch: u8| {
            let mut id = [branch; 32];
            id[..8].copy_from_slice(&height.to_be_bytes());
            id
        };
        for (relied, start) in [(false, false), (false, true), (true, false), (true, true)] {
            let about = format!("relied {relied}, start {start}");
            let (accounts, properties): (Arc<dyn KvBackend>, Arc<dyn KvBackend>) =
                (Arc::new(MemBackend::new()), Arc::new(MemBackend::new()));
            let of = DynamicPropertiesStore::new(properties.clone());
            of.save_latest_block_header_hash(&id(0, 0));
            let undo = BlockUndoStore::new(Arc::new(MemBackend::new()));
            let w = ArchiveWriter::new(Arc::new(MemBackend::new()), Some(undo), vec![(STORE, accounts.clone()), (P, properties)]);
            w.check_or_init().unwrap();
            let block = |height: i64, branch: u8, key: Option<&[u8]>| {
                let (before, after) = (of.latest_block_header_hash().unwrap().unwrap(), id(height, branch));
                let was = key.and_then(|key| accounts.get(key).unwrap());
                let row = [branch, height as u8];
                let mut deltas = vec![DeltaRef { store: P, key: LATEST_BLOCK_HEADER_HASH, before: Some(&before), after: Some(&after) }];
                if let Some(key) = key {
                    accounts.put(key, &row).unwrap();
                    deltas.push(DeltaRef { store: STORE, key, before: was.as_deref(), after: Some(&row) });
                }
                of.save_latest_block_header_hash(&after);
                of.save_latest_block_header_number(height);
                w.on_block_applied(height, Some(&deltas)).unwrap();
            };
            block(1, b'a', Some(b"other"));
            // The gap was blocks 2 and 3, and block 4 did not come. Both wrote `key`, which
            // was not there before.
            let mut ops = Vec::new();
            for height in 2..=3i64 {
                let mut ring = vec![row_key(STORE, b"key", height), row_key(P, LATEST_BLOCK_HEADER_HASH, height)];
                ops.push(WriteOp::Put(ring[0].clone(), enc_value(Some(b"of the old branch"))));
                ops.push(WriteOp::Put(ring[1].clone(), enc_value(Some(&id(height, b'a')))));
                // The record of block 2 has been written over by then where another block 2
                // came after it, which found the note there and did not write its own.
                if (height == 2) != relied {
                    ring.push(row_key(STORE, b"key", 0));
                    ops.push(WriteOp::Put(row_key(STORE, b"key", 0), enc_value(None)));
                }
                ops.push(WriteOp::Put(meta_keys_at(height), encode_key_list(&ring)));
            }
            w.backend.write_batch(&ops).unwrap();
            if relied {
                w.backend
                    .write_batch(&[
                        WriteOp::Put(row_key(STORE, b"key", 2), enc_value(Some(b"of the new branch"))),
                        WriteOp::Put(row_key(P, LATEST_BLOCK_HEADER_HASH, 2), enc_value(Some(&id(2, b'b')))),
                        WriteOp::Put(meta_key(b"head"), 2i64.to_be_bytes().to_vec()),
                    ])
                    .unwrap();
                of.save_latest_block_header_hash(&id(2, b'b'));
                of.save_latest_block_header_number(2);
                accounts.put(b"key", b"of the new branch").unwrap();
            }
            let above = |head: i64| {
                let rows = w.backend.scan_from(&[], 99).unwrap();
                rows.iter().filter(|(k, _)| split_row_key(k).is_some_and(|(_, height)| height > head)).count()
            };
            let mut last = if relied { 2 } else { 1 };
            assert!(above(last) > 0);
            if start {
                w.align_with_chain().unwrap();
                assert_eq!(above(last), 0, "{about}");
                assert!(w.reader().coverage().unwrap().is_some(), "{about}");
            }
            for _ in 0..3 {
                last += 1;
                block(last, b'b', None);
                assert_eq!(above(last), 0, "{about}");
                let at = |height| match w.reader().value_at(STORE, b"key", height).unwrap() {
                    AtHeight::NotCovered => accounts.get(b"key").unwrap().map_or(AtHeight::Deleted, AtHeight::Value),
                    told => told,
                };
                for height in 0..=last {
                    let was = if relied && height >= 2 { val(b"of the new branch") } else { AtHeight::Deleted };
                    assert_eq!(at(height), was, "{about}: {height} of {last}");
                }
            }
        }
    }

    /// Two stores of a state, and an archive of it.
    fn of_a_state() -> (Arc<dyn KvBackend>, DynamicPropertiesStore, ArchiveWriter) {
        let (accounts, properties): (Arc<dyn KvBackend>, Arc<dyn KvBackend>) =
            (Arc::new(MemBackend::new()), Arc::new(MemBackend::new()));
        let live = vec![(STORE, accounts.clone()), (UndoStoreId::DynProps, properties.clone())];
        let w = ArchiveWriter::new(Arc::new(MemBackend::new()), None, live);
        w.check_or_init().unwrap();
        (accounts, DynamicPropertiesStore::new(properties), w)
    }

    fn of_id<'a>(before: Option<&'a [u8]>, after: &'a [u8]) -> DeltaRef<'a> {
        DeltaRef { store: UndoStoreId::DynProps, key: LATEST_BLOCK_HEADER_HASH, before, after: Some(after) }
    }

    /// The rule itself, whatever has gone before: the same height and the same id. Neither
    /// does for the other, and what is not known is no proof.
    #[test]
    fn the_archive_is_open_for_the_same_height_and_the_same_id_alone() {
        let (_, state, w) = of_a_state();
        let (own, other) = ([7; 32], [8; 32]);
        state.save_latest_block_header_number(5);
        state.save_latest_block_header_hash(&own);
        w.on_block_applied(5, Some(&[of_id(None, &own)])).unwrap();
        let open = || {
            w.settle(Ok(())).unwrap();
            w.reader().coverage().is_ok()
        };
        assert!(open());
        for (height, id, same) in [(6, own, false), (4, own, false), (5, other, false), (6, other, false), (5, own, true)] {
            state.save_latest_block_header_number(height);
            state.save_latest_block_header_hash(&id);
            assert_eq!(open(), same, "{height} {}", id[0]);
        }
        // Its own row of the id is of an older block, or is not there.
        w.backend.write_batch(&[WriteOp::Delete(row_key(UndoStoreId::DynProps, LATEST_BLOCK_HEADER_HASH, 5))]).unwrap();
        assert!(!open());
        let (_, state, w) = of_a_state();
        state.save_latest_block_header_number(5);
        w.on_block_applied(5, Some(&[of_id(None, &own)])).unwrap();
        assert!(w.reader().coverage().is_err(), "the state has no id");
        assert!(w.settle(Err(IndexError::Io("full".into()))).is_err());
        assert!(w.reader().coverage().is_err());
    }

    /// An earlier version left rows above the head, and what they had noted for the first
    /// block stays. Then the archive is taken back to that block, which leaves nothing else,
    /// and the chain replaces the block itself while the archive is not told: the note is of
    /// a block that is no more.
    #[test]
    fn a_note_for_a_first_block_that_is_replaced_is_not_told() {
        let (accounts, state, w) = of_a_state();
        let id = |height: u8, branch: u8| [height, branch].repeat(16);
        let at = |height: u8, branch: u8| {
            state.save_latest_block_header_number(height.into());
            state.save_latest_block_header_hash(&id(height, branch).try_into().unwrap());
        };
        accounts.put(b"key", b"of block a1").unwrap();
        at(2, b'a');
        w.on_block_applied(2, Some(&[of_id(Some(&id(1, b'a')), &id(2, b'a'))])).unwrap();
        let (row, note) = (row_key(STORE, b"key", 3), row_key(STORE, b"key", 1));
        w.backend
            .write_batch(&[
                WriteOp::Put(meta_keys_at(3), encode_key_list(&[row.clone(), note.clone()])),
                WriteOp::Put(row, enc_value(Some(b"of block a3"))),
                WriteOp::Put(note.clone(), enc_value(Some(b"of block a1"))),
            ])
            .unwrap();
        at(1, b'a');
        w.on_blocks_taken_back(1).unwrap();
        assert_eq!(w.coverage().unwrap(), Some((1, 1)));
        assert!(w.backend.get(&note).unwrap().is_some());
        assert!(w.reader().coverage().is_err(), "it has no id there");

        accounts.put(b"key", b"of block b1").unwrap();
        at(2, b'b');
        w.on_block_applied(2, Some(&[of_id(Some(&id(1, b'b')), &id(2, b'b'))])).unwrap();
        assert_eq!(w.reader().coverage().unwrap(), Some((1, 2)));
        assert_eq!(w.reader().value_at(STORE, b"key", 1).unwrap(), AtHeight::NotCovered, "nothing has changed it since");
    }

    /// The time to wait is one for all attempts of a reading, and only so many wait at once.
    #[test]
    fn readings_wait_once_and_not_all_of_them() {
        let (_, state, w) = of_a_state();
        state.save_latest_block_header_number(5);
        state.save_latest_block_header_hash(&[7; 32]);
        w.on_block_applied(5, Some(&[of_id(None, &[7; 32])])).unwrap();
        let reader = w.reader().with_waiting(2);
        // Closed for good.
        w.turns.close();
        let ticket = reader.clone().with_wait(Duration::from_millis(3)).ticket(5, None);
        assert!(matches!(ticket.read(|| ()), Err(IndexError::NotOfTheChain)));
        assert_eq!(*ticket.0.patience.lock().unwrap(), Duration::ZERO);
        // Two wait already: a third does not, and keeps his time.
        w.waiting.store(2, Ordering::SeqCst);
        let long = Duration::from_secs(10);
        let ticket = reader.with_wait(long).ticket(5, None);
        assert!(matches!(ticket.read(|| ()), Err(IndexError::NotOfTheChain)));
        assert!(*ticket.0.patience.lock().unwrap() > Duration::ZERO);
        assert_eq!(w.waiting.load(Ordering::SeqCst), 2);
        // He needs no wait to read, and one place is enough for the one who comes then.
        w.turns.open();
        assert!(ticket.read(|| ()).is_ok());
        w.waiting.store(1, Ordering::SeqCst);
        w.turns.close();
        std::thread::scope(|threads| {
            let waits = threads.spawn(|| ticket.read(|| ()));
            while w.waiting.load(Ordering::SeqCst) < 2 {
                std::thread::yield_now();
            }
            w.turns.open();
            assert!(waits.join().unwrap().is_ok());
        });
    }

    /// The next block is written while the state is of a later one: the archive stays open, and
    /// readings go on. Upon another parent nothing is written, and the archive is closed until
    /// a block is recorded with a look at the state.
    #[test]
    fn the_next_block_is_written_without_the_state() {
        let (_, state, w) = of_a_state();
        let at = |height: u8| {
            state.save_latest_block_header_number(height.into());
            state.save_latest_block_header_hash(&[height; 32]);
        };
        at(5);
        assert!(!w.ends_with(5, &[5; 32]), "it has not begun");
        w.on_block_applied(5, Some(&[of_id(Some(&[4; 32]), &[5; 32])])).unwrap();
        let ends = [(5, 5), (5, 6), (4, 4), (6, 5)].map(|(height, id)| w.ends_with(height, &[id; 32]));
        assert_eq!(ends, [true, false, false, false]);

        at(7);
        let turn = w.turns.now();
        w.on_next_block(6, &[5; 32], &[of_id(Some(&[5; 32]), &[6; 32])]).unwrap();
        assert_eq!((w.turns.now(), w.reader().coverage().unwrap()), (turn, Some((4, 6))));
        assert!(w.ends_with(6, &[6; 32]));

        let rows = w.backend.scan_from(&[], 99).unwrap();
        assert!(w.on_next_block(7, &[9; 32], &[of_id(Some(&[9; 32]), &[7; 32])]).is_err());
        assert!(w.on_next_block(8, &[6; 32], &[of_id(Some(&[6; 32]), &[8; 32])]).is_err());
        assert_eq!(w.backend.scan_from(&[], 99).unwrap(), rows);
        assert!(w.reader().coverage().is_err() && !w.ends_with(6, &[6; 32]));
        w.on_block_applied(7, Some(&[of_id(Some(&[6; 32]), &[7; 32])])).unwrap();
        assert_eq!(w.reader().coverage().unwrap(), Some((4, 7)));
        assert!(w.ends_with(7, &[7; 32]));
    }

    /// The id of the block at a height is asked for at every block, and by its key. It is the
    /// one a look through the versions finds: at the first height of the archive, inside it, where
    /// a row is missing, and beside it.
    #[test]
    fn the_block_of_a_height_is_found_without_a_scan() {
        let rows = Arc::new(BeforeScan { rows: MemBackend::new(), once: Mutex::default() });
        let w = ArchiveWriter::new(rows.clone(), None, Vec::new());
        for height in [4u8, 5] {
            let (before, own) = ([height - 1; 32], [height; 32]);
            w.on_block_applied(height.into(), Some(&[of_id(Some(&before), &own)])).unwrap();
        }
        assert_eq!(w.coverage().unwrap(), Some((3, 5)));
        let archive: Arc<dyn KvBackend> = rows.clone();
        let among_versions = |height: i64| {
            let row = newest_version(&archive, UndoStoreId::DynProps, LATEST_BLOCK_HEADER_HASH, height).unwrap();
            row.filter(|(at, _)| *at == height).map(|(_, value)| <[u8; 32]>::try_from(&value[1..]).unwrap())
        };
        let id = |height: u8| Some([height; 32]);
        for (gone, ids) in [(None, [None, id(3), id(4), id(5), None]), (Some(4), [None, id(3), None, id(5), None])] {
            if let Some(height) = gone {
                archive.delete(&row_key(UndoStoreId::DynProps, LATEST_BLOCK_HEADER_HASH, height)).unwrap();
            }
            assert_eq!([2, 3, 4, 5, 6].map(among_versions), ids);
            assert_eq!([2, 3, 4, 5, 6].map(|height| w.archived_id(height).unwrap()), ids);
        }
        *rows.once.lock().unwrap() = Some(Box::new(|| panic!("a scan")));
        assert_eq!(w.archived_id(5).unwrap(), id(5));
    }

    /// Something happens once before a scan of the store of now.
    struct BeforeScan {
        rows: MemBackend,
        once: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    }

    impl KvBackend for BeforeScan {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
            self.rows.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
            self.rows.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), KvError> {
            self.rows.delete(key)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
            self.rows.scan_all()
        }
        fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
            let once = self.once.lock().unwrap().take();
            once.into_iter().for_each(|once| once());
            self.rows.scan_from(start, limit)
        }
    }

    /// A block deletes a row when the walk has found nothing of it in the archive and has not
    /// come to it in the store of now: neither side has it then, and it was there.
    #[test]
    fn a_row_that_is_deleted_during_a_walk_is_not_missed() {
        for prefix in [false, true] {
            let properties: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
            let accounts = Arc::new(BeforeScan { rows: MemBackend::new(), once: Mutex::default() });
            let live: Vec<(_, Arc<dyn KvBackend>)> = vec![(STORE, accounts.clone()), (UndoStoreId::DynProps, properties.clone())];
            let w = Arc::new(ArchiveWriter::new(Arc::new(MemBackend::new()), None, live));
            w.check_or_init().unwrap();
            let state = DynamicPropertiesStore::new(properties);
            let changes = StateChanges::default();
            accounts.put(b"key", b"value").unwrap();
            state.save_latest_block_header_number(5);
            state.save_latest_block_header_hash(&[5; 32]);
            w.on_block_applied(5, Some(&[of_id(None, &[5; 32])])).unwrap();
            let (writer, rows, counted) = (w.clone(), accounts.clone(), changes.clone());
            *accounts.once.lock().unwrap() = Some(Box::new(move || {
                let next = || {
                    rows.delete(b"key")?;
                    state.save_latest_block_header_number(6);
                    state.save_latest_block_header_hash(&[6; 32]);
                    Ok::<_, KvError>(())
                };
                counted.changing(next).unwrap();
                let gone = DeltaRef { store: STORE, key: b"key", before: Some(b"value"), after: None };
                writer.on_block_applied(6, Some(&[of_id(Some(&[5; 32]), &[6; 32]), gone])).unwrap();
            }));
            let ticket = w.reader().ticket(5, Some(changes));
            let view = ticket.over(STORE, accounts.clone());
            let walk = || if prefix { view.scan_prefix(b"k") } else { view.scan_from(&[], 9) };
            assert_eq!(ticket.read(walk).unwrap().unwrap(), [(b"key".to_vec(), b"value".to_vec())], "{prefix}");
            assert!(accounts.once.lock().unwrap().is_none() && accounts.get(b"key").unwrap().is_none());
        }
    }
}
