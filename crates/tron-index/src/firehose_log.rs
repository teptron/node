//! The durable firehose log — append-only segments for external sinks.
//!
//! Unlike the embedded index (which re-reads committed stores) an
//! **external** consumer cannot re-derive from the node's stores, so
//! the log is a first-class durable artifact with its **own fsync**
//! and a documented cursor protocol. This module is the byte-level
//! half: framing, segments, rotation, retention, torn-tail recovery,
//! and the tail-wakeup handle. Payloads are opaque here — the node
//! writes prost-encoded `tronfirehose.Entry` messages (see
//! `docs/firehose.md` for the documented format).
//!
//! ## On-disk format (version 1)
//!
//! ```text
//! <dir>/firehose-{first_seq:020}.fhlog
//!   [8]  magic "TRNFH001"                      (format version in the magic)
//!   then repeated frames:
//!   [4]  payload length, little-endian u32
//!   [4]  CRC32 of the payload, little-endian u32
//!   [n]  payload bytes
//! ```
//!
//! Sequence numbers are consecutive across segments: a segment's first
//! entry has the seq in its filename; entry *i* of a segment has seq
//! `first_seq + i`. A torn tail (crash mid-append) is detected by
//! length/CRC and truncated away on the next writer open — the cursor
//! protocol (consumers resume by last-applied seq) makes that loss
//! safe, and the node's writer re-derives the lost entries from its
//! stores.
//!
//! ### Padding frames (zero-filled regions)
//!
//! A zero-length frame is 8 zero bytes (`len = 0`, and the CRC32 of an
//! empty payload is `0`), so a region the filesystem zero-filled after
//! a power loss (file size persisted, data blocks not) frames as a run
//! of "valid" empty entries. No real entry is ever empty — `append`
//! refuses one — so a zero-length frame is **padding**, never an entry:
//!
//! * a padding run at the tail of the newest segment is torn tail and
//!   is truncated by the writer open like any other torn frame;
//! * a padding run *followed by valid frames* (a log written by a
//!   build that did not truncate it) is kept: the later frames' seqs
//!   were already handed out counting the padding, so each padding
//!   frame keeps consuming one seq. Readers return it as an empty
//!   payload and callers skip it; `head`/`last_before` never return it.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crate::db::IndexError;
use crate::faults::{Fault, Faults};

const MAGIC: &[u8; 8] = b"TRNFH001";
const FRAME_HEADER: usize = 8;
/// Rotate to a new segment once the current one crosses this size.
const SEGMENT_TARGET_BYTES: u64 = 128 * 1024 * 1024;
/// Largest payload a single frame may carry. The reader treats any framed
/// length above this as a torn/corrupt frame and stops, so the writer must
/// refuse to append one — an unreadable frame would hide every later entry
/// in the segment (and the next open would truncate it and them away).
/// Public so entry producers can recognize a payload as permanently
/// unappendable up front and skip it, rather than retrying it forever.
pub const MAX_FRAME_PAYLOAD: usize = 64 * 1024 * 1024;

fn crc32(payload: &[u8]) -> u32 {
    let mut crc = flate2::Crc::new();
    crc.update(payload);
    crc.sum()
}

fn segment_path(dir: &Path, first_seq: u64) -> PathBuf {
    dir.join(format!("firehose-{first_seq:020}.fhlog"))
}

/// The names of what is in `dir` are on the disk after this. A file whose name is not can be gone after a
/// power loss, with all that was fsynced in it: until then nothing is shown of it, and nothing that
/// it takes the place of is removed.
fn fsync_dir(dir: &Path, fault: Fault, faults: &mut Faults) -> Result<(), IndexError> {
    if faults.hit(fault) {
        return Err(Faults::error());
    }
    let synced = File::open(dir).and_then(|dir| dir.sync_all());
    synced.map_err(|e| IndexError::Io(format!("fsync {dir:?}: {e}")))
}

/// `(first_seq, path)` for every segment in `dir`, ascending.
fn list_segments(dir: &Path) -> Result<Vec<(u64, PathBuf)>, IndexError> {
    let mut out = Vec::new();
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(e) => return Err(IndexError::Corrupt(format!("firehose dir: {e}"))),
    };
    for entry in entries {
        // One left out would be missed: its numbers would be given out again.
        let entry = entry.map_err(|e| IndexError::Io(format!("firehose dir: {e}")))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(seq) = name
            .strip_prefix("firehose-")
            .and_then(|s| s.strip_suffix(".fhlog"))
            .and_then(|s| s.parse::<u64>().ok())
        {
            out.push((seq, entry.path()));
        }
    }
    out.sort();
    Ok(out)
}

/// Scan a segment from `start` (a `(seq, byte_offset)` pair — pass
/// `(first_seq, 8)` for a full scan), calling `visit(seq, payload)`
/// per valid frame. Returns the `(next_seq, byte_offset)` just past
/// the last valid frame visited — the truncation point for a torn
/// tail, and the resume position for offset-based tailing. Stops at
/// the first invalid frame, when `visit` returns false, or — without
/// reading (or counting) the frame — before a seq past `max_seq`, so
/// the returned position is the exact resume point for a bounded
/// read.
fn scan_segment_from(
    path: &Path,
    start: (u64, u64),
    max_seq: u64,
    mut visit: impl FnMut(u64, Vec<u8>) -> bool,
) -> Result<(u64, u64), IndexError> {
    let mut f = File::open(path).map_err(|e| IndexError::Io(format!("open {path:?}: {e}")))?;
    let mut magic = [0u8; 8];
    if f.read_exact(&mut magic).is_err() || &magic != MAGIC {
        return Err(IndexError::Corrupt(format!(
            "firehose segment {path:?} has a bad magic header"
        )));
    }
    let (mut seq, mut good_end) = start;
    if good_end > 8 {
        f.seek(SeekFrom::Start(good_end))
            .map_err(|e| IndexError::Io(format!("seek {path:?}: {e}")))?;
    }
    let mut header = [0u8; FRAME_HEADER];
    loop {
        if seq > max_seq {
            break;
        }
        match f.read_exact(&mut header) {
            Ok(()) => {}
            Err(_) => break, // clean EOF or torn header
        }
        let len = u32::from_le_bytes(header[..4].try_into().expect("4 bytes")) as usize;
        let want_crc = u32::from_le_bytes(header[4..].try_into().expect("4 bytes"));
        if len > MAX_FRAME_PAYLOAD {
            break; // absurd length ⇒ torn/corrupt frame
        }
        let mut payload = vec![0u8; len];
        if f.read_exact(&mut payload).is_err() {
            break; // torn payload
        }
        if crc32(&payload) != want_crc {
            break; // bit-rot / torn frame
        }
        good_end += (FRAME_HEADER + len) as u64;
        let keep_going = visit(seq, payload);
        seq += 1;
        if !keep_going {
            break;
        }
    }
    Ok((seq, good_end))
}

/// Resume position for [`FirehoseLogReader::read_chunk`] — the byte
/// offset just past the last frame a previous call consumed, so a
/// live tail seeks instead of rescanning the segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadPos {
    next_seq: u64,
    segment_first: u64,
    offset: u64,
}

/// Read side: stateless over the directory; every call re-lists
/// segments so it sees rotation and pruning.
#[derive(Clone)]
pub struct FirehoseLogReader {
    dir: PathBuf,
}

impl FirehoseLogReader {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self { dir: dir.into() }
    }

    /// Inspect one immutable closed segment without holding the apply writer lock.
    /// An incomplete/corrupt segment is never eligible for deletion.
    pub fn oldest_closed_end_if(
        &self, durable: u64, mut eligible: impl FnMut(&[u8]) -> bool,
    ) -> Result<Option<u64>, IndexError> {
        let segments = list_segments(&self.dir)?;
        if segments.len() < 2 || segments[1].0.saturating_sub(1) > durable { return Ok(None); }
        let mut all = true;
        let (next, _) = scan_segment_from(&segments[0].1, (segments[0].0, 8), segments[1].0 - 1, |_, payload| {
            // Padding carries no history, so it never pins a segment.
            all = payload.is_empty() || eligible(&payload);
            all
        })?;
        Ok((all && next == segments[1].0).then_some(segments[1].0))
    }
    /// First seq of every retained segment, oldest first.
    pub fn segment_starts(&self) -> Result<Vec<u64>, IndexError> {
        Ok(list_segments(&self.dir)?.into_iter().map(|(s, _)| s).collect())
    }
    /// Visit every entry of the segment that starts at `first_seq`, in order,
    /// holding one payload at a time. Padding frames are skipped.
    pub fn scan_segment(
        &self,
        first_seq: u64,
        mut visit: impl FnMut(u64, &[u8]),
    ) -> Result<(), IndexError> {
        let path = segment_path(&self.dir, first_seq);
        scan_segment_from(&path, (first_seq, 8), u64::MAX, |seq, payload| {
            if !payload.is_empty() {
                visit(seq, &payload);
            }
            true
        })?;
        Ok(())
    }
    /// Oldest seq still retained, if any entries exist.
    pub fn oldest_seq(&self) -> Result<Option<u64>, IndexError> {
        Ok(list_segments(&self.dir)?.first().map(|(s, _)| *s))
    }

    /// Collect up to `limit` entries with `seq >= from_seq`, in order.
    /// A `from_seq` older than retention starts at the oldest retained
    /// entry (the consumer sees the jump in the returned seqs).
    /// Padding frames are returned as empty payloads (see module docs).
    pub fn read_from(
        &self,
        from_seq: u64,
        limit: usize,
    ) -> Result<Vec<(u64, Vec<u8>)>, IndexError> {
        let segments = list_segments(&self.dir)?;
        let mut out: Vec<(u64, Vec<u8>)> = Vec::new();
        // Start at the last segment whose first_seq <= from_seq (or the
        // first segment at all, when from_seq pre-dates retention).
        let start_idx = match segments.iter().rposition(|(s, _)| *s <= from_seq) {
            Some(i) => i,
            None => 0,
        };
        for (first_seq, path) in segments.into_iter().skip(start_idx) {
            if out.len() >= limit {
                break;
            }
            scan_segment_from(&path, (first_seq, 8), u64::MAX, |seq, payload| {
                if seq >= from_seq {
                    out.push((seq, payload));
                }
                out.len() < limit
            })?;
        }
        Ok(out)
    }

    /// Offset-resumable chunked read for tail loops. Returns entries
    /// with `from_seq <= seq <= up_to` (at most `limit`) plus the
    /// position to pass back on the next call — which makes a live
    /// tail O(new data) instead of re-scanning (and re-CRC-ing) the
    /// active segment from its start on every wake-up. A stale `pos`
    /// (rotated/pruned segment, mismatched seq) silently falls back to
    /// the locate-by-seq path. Padding frames are returned as empty
    /// payloads (they consume a seq; see module docs) — skip them.
    pub fn read_chunk(
        &self,
        from_seq: u64,
        up_to: u64,
        limit: usize,
        pos: Option<ReadPos>,
    ) -> Result<(Vec<(u64, Vec<u8>)>, Option<ReadPos>), IndexError> {
        if from_seq > up_to || limit == 0 {
            return Ok((Vec::new(), pos));
        }
        let segments = list_segments(&self.dir)?;
        let start_idx = match segments.iter().rposition(|(s, _)| *s <= from_seq) {
            Some(i) => i,
            None => 0,
        };
        let mut out: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut next_pos: Option<ReadPos> = None;
        for (seg_idx, (first_seq, path)) in segments.iter().enumerate().skip(start_idx) {
            if out.len() >= limit {
                break;
            }
            // Resume mid-segment when the caller's position matches
            // this segment and cursor exactly; otherwise scan from the
            // segment head (skipping pre-cursor entries).
            let start = match pos {
                Some(p)
                    if p.segment_first == *first_seq
                        && p.next_seq == from_seq
                        && p.next_seq >= *first_seq =>
                {
                    (p.next_seq, p.offset)
                }
                _ => (*first_seq, 8),
            };
            // Bound the scan at `up_to` INSIDE the scanner: frames past the
            // bound (appended but not yet durable) are neither read nor
            // counted, so the returned position resumes exactly at
            // `up_to + 1` — the seq the caller comes back with. Consuming
            // the first out-of-bound frame instead would make the position
            // overshoot, fail the resume match, and force a full segment
            // rescan on every read that races the writer.
            let scan = scan_segment_from(path, start, up_to, |seq, payload| {
                if seq >= from_seq {
                    out.push((seq, payload));
                }
                out.len() < limit
            });
            let (next_seq, end_offset) = match scan {
                Ok(t) => t,
                // Segment pruned/unreadable under us — retry without
                // the stale position.
                Err(_) if pos.is_some() => return self.read_chunk(from_seq, up_to, limit, None),
                Err(e) => return Err(e),
            };
            let is_last_listed = seg_idx == segments.len() - 1;
            if is_last_listed {
                next_pos = Some(ReadPos {
                    next_seq,
                    segment_first: *first_seq,
                    offset: end_offset,
                });
            }
        }
        Ok((out, next_pos))
    }

    /// The newest entry `(seq, payload)`, if any. Never a padding frame:
    /// a zero-filled tail must not masquerade as the log head.
    pub fn head(&self) -> Result<Option<(u64, Vec<u8>)>, IndexError> {
        self.last_before(u64::MAX)
    }

    /// The newest non-padding entry with `seq < before`, if retained.
    pub fn last_before(&self, before: u64) -> Result<Option<(u64, Vec<u8>)>, IndexError> {
        let segments = list_segments(&self.dir)?;
        for (first_seq, path) in segments.into_iter().rev() {
            if first_seq >= before {
                continue;
            }
            let mut last: Option<(u64, Vec<u8>)> = None;
            scan_segment_from(&path, (first_seq, 8), before - 1, |seq, payload| {
                if !payload.is_empty() {
                    last = Some((seq, payload));
                }
                true
            })?;
            if last.is_some() {
                return Ok(last);
            }
            // Empty/torn-to-empty/all-padding segment: look at the previous one.
        }
        Ok(None)
    }
}

/// What tailers may see of the log.
#[derive(Clone)]
struct Visible {
    durable: u64,
    stopped: Option<Stopped>,
}

/// Why no entry follows the last one.
#[derive(Clone, Debug)]
pub struct Stopped {
    pub why: std::sync::Arc<str>,
    /// The log has ended. Otherwise it can go on later.
    pub for_good: bool,
}

/// Wake-up + read handle for tailers (the gRPC stream). Cheap to
/// clone. The watch channel carries the latest **durable** (fsynced)
/// seq — NOT the latest appended one. Tailers must never serve an
/// entry past it: an un-fsynced tail can be torn away by a power loss
/// and its seqs reassigned to different blocks on restart, which would
/// leave a consumer holding phantom entries that no UNWIND ever
/// retracts. Bounding visibility at the durable mark closes that hole.
#[derive(Clone)]
pub struct FirehoseTailHandle {
    dir: PathBuf,
    visible_rx: tokio::sync::watch::Receiver<Visible>,
    history: Option<std::sync::Arc<crate::HistoryControl>>,
}

impl FirehoseTailHandle {
    pub fn history_control(&self) -> Option<std::sync::Arc<crate::HistoryControl>> { self.history.clone() }
    pub fn reader(&self) -> FirehoseLogReader {
        FirehoseLogReader::new(self.dir.clone())
    }

    /// Latest durable seq — the tail-visibility bound.
    pub fn durable_seq(&self) -> u64 {
        self.visible_rx.borrow().durable
    }

    /// The same, and why no entry follows that one if the log has stopped.
    pub fn durable_and_stop(&self) -> (u64, Option<Stopped>) {
        let visible = self.visible_rx.borrow();
        (visible.durable, visible.stopped.clone())
    }

    /// Wait until the durable mark advances past `seen` or the log has stopped. Returns
    /// `false` when the writer is gone (node shutting down).
    pub async fn wait_past(&mut self, seen: u64) -> bool {
        loop {
            let (durable, stopped) = self.durable_and_stop();
            if durable > seen || stopped.is_some() {
                return true;
            }
            if self.visible_rx.changed().await.is_err() {
                return false;
            }
        }
    }
}

/// Append side. Single-writer by design (the node's apply hook is
/// serialized); callers wrap it in their own lock.
///
/// An append or an fsync that fails leaves open what is on the disk: half an entry, or whole ones
/// that the system has given up. Nothing is written behind that before [`Self::cut_back`].
pub struct FirehoseLogWriter {
    dir: PathBuf,
    file: File,
    seg_first_seq: u64,
    seg_bytes: u64,
    next_seq: u64,
    retain_bytes: u64,
    history: Option<std::sync::Arc<crate::HistoryControl>>,
    /// Latest fsynced seq — what tailers are allowed to see.
    visible_tx: tokio::sync::watch::Sender<Visible>,
    /// Where the last fsync that succeeded has left the log. Its file is not removed.
    durable_end: End,
    /// A write was begun and has not succeeded.
    unsure: bool,
    faults: Faults,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct End {
    segment: u64,
    bytes: u64,
    next_seq: u64,
}

impl FirehoseLogWriter {
    /// Open (or create) the log in `dir`, validating the newest
    /// segment and truncating any torn tail.
    pub fn open(dir: impl Into<PathBuf>, retain_bytes: u64) -> Result<Self, IndexError> {
        let dir = dir.into();
        let mut faults = Faults::at_open(&dir);
        std::fs::create_dir_all(&dir)
            .map_err(|e| IndexError::Corrupt(format!("create {dir:?}: {e}")))?;
        let segments = list_segments(&dir)?;
        let (seg_first_seq, path, existing) = match segments.last() {
            Some((first, path)) => (*first, path.clone(), true),
            None => (1, segment_path(&dir, 1), false),
        };
        let (next_seq, good_end) = if existing {
            // A crash during `rotate()` — after the segment file is created
            // but before its 8-byte magic is fully written and fsynced — can
            // leave the newest segment 0..8 bytes long. That is a torn header,
            // not corruption of committed data: the previous segment holds the
            // durable tail. Reinitialize it empty rather than refusing to open
            // (a hard `bad magic header` error here would brick node startup).
            let torn_header = std::fs::metadata(&path).map(|m| m.len() < 8).unwrap_or(false);
            if torn_header {
                tracing::warn!(
                    segment = ?path,
                    "firehose: newest segment has a torn magic header (crash mid-rotate); \
                     reinitializing it empty"
                );
                File::create(&path).map_err(|e| IndexError::Corrupt(format!("recreate {path:?}: {e}")))?;
                (seg_first_seq, 8)
            } else {
                // The recovery point is just past the last REAL frame, not the
                // last frame that passes the length/CRC check: 8 zero bytes are
                // a "valid" zero-length frame (CRC32 of nothing is 0), so a tail
                // the filesystem zero-filled after a power loss scans as a run
                // of empty entries. Keeping it would hand its seqs out as
                // durable entries that decode to nothing and make `head()` see
                // an empty log. A trailing padding run is therefore torn tail
                // and is truncated below; padding FOLLOWED by a real frame is
                // kept, because the seqs after it were already handed out.
                let mut end = 8u64;
                let mut real = (seg_first_seq, 8u64);
                scan_segment_from(&path, (seg_first_seq, 8), u64::MAX, |seq, payload| {
                    end += (FRAME_HEADER + payload.len()) as u64;
                    if !payload.is_empty() {
                        real = (seq + 1, end);
                    }
                    true
                })?;
                real
            }
        } else {
            File::create(&path).map_err(|e| IndexError::Corrupt(format!("create {path:?}: {e}")))?;
            (1, 8)
        };
        let mut file = OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|e| IndexError::Corrupt(format!("open {path:?}: {e}")))?;
        let actual_len = file
            .metadata()
            .map_err(|e| IndexError::Corrupt(format!("stat {path:?}: {e}")))?
            .len();
        if actual_len > good_end {
            tracing::warn!(
                segment = ?path,
                torn_bytes = actual_len - good_end,
                "firehose: truncating torn tail (crash mid-append; entries re-derive from stores)"
            );
            file.set_len(good_end)
                .map_err(|e| IndexError::Corrupt(format!("truncate {path:?}: {e}")))?;
        }
        if good_end == 8 {
            // Also where a header is there: if an earlier open could not fsync it, the system does
            // not tell that again, and only what is written anew is fsynced.
            file.write_all(MAGIC).map_err(|e| IndexError::Io(format!("write magic: {e}")))?;
        }
        file.seek(SeekFrom::End(0))
            .map_err(|e| IndexError::Io(format!("seek {path:?}: {e}")))?;
        // What the scan has found may be of a writer that was stopped before its
        // fsync. After this one it is durable, and tailers may see it.
        if faults.hit(Fault::Sync) {
            return Err(Faults::error());
        }
        file.sync_all().map_err(|e| IndexError::Io(format!("fsync {path:?}: {e}")))?;
        // So is the file itself, and the ones before it may go.
        fsync_dir(&dir, Fault::Directory, &mut faults)?;
        if next_seq == 1 {
            // And the directory, whoever has made it: an earlier open may have failed here. No entry
            // is written before this has succeeded once.
            let parent = dir.parent().map(|parent| if parent.as_os_str().is_empty() { Path::new(".") } else { parent });
            if let Some(parent) = parent {
                fsync_dir(parent, Fault::Parent, &mut faults)?;
            }
        }
        let visible = Visible { durable: next_seq.saturating_sub(1), stopped: None };
        let (visible_tx, _) = tokio::sync::watch::channel(visible);
        Ok(Self {
            dir,
            file,
            seg_first_seq,
            seg_bytes: good_end,
            next_seq,
            retain_bytes,
            history: None,
            visible_tx,
            durable_end: End { segment: seg_first_seq, bytes: good_end, next_seq },
            unsure: false,
            faults,
        })
    }

    /// Disable independent byte-budget eviction while the block-window retention owns it.
    pub fn manage_history(&mut self, control: std::sync::Arc<crate::HistoryControl>) {
        self.history = Some(control);
    }
    /// Unlink at most one closed segment, after it was inspected outside the writer lock. Not the one
    /// a failed write goes back to: nothing of the next is on the disk yet.
    pub fn prune_oldest_before(&mut self, before_seq: u64) -> Result<bool, IndexError> {
        if self.history.is_none() { return Err(IndexError::Io("history retention is not managed".into())); }
        let segments = list_segments(&self.dir)?;
        if segments.len() < 2 || segments[1].0 > before_seq || segments[0].0 >= self.durable_end.segment { return Ok(false); }
        std::fs::remove_file(&segments[0].1).map_err(|e| IndexError::Io(format!("history segment unlink: {e}")))?;
        Ok(true)
    }
    /// The next open of the log in `dir` that is not told of another meets this one.
    #[cfg(any(test, feature = "faults"))]
    pub fn fail_open(dir: &Path, fault: Fault) {
        Faults::add_at_open(dir, fault);
    }

    /// See [`Faults::add`].
    #[cfg(any(test, feature = "faults"))]
    pub fn fail(&mut self, fault: Fault, after: u32) {
        self.faults.add(fault, after);
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn reader(&self) -> FirehoseLogReader {
        FirehoseLogReader::new(self.dir.clone())
    }

    pub fn tail_handle(&self) -> FirehoseTailHandle {
        FirehoseTailHandle { dir: self.dir.clone(), visible_rx: self.visible_tx.subscribe(), history: self.history.clone() }
    }

    /// Append one payload; returns its seq. Durable only after
    /// [`sync`](Self::sync) (the caller owns the fsync cadence).
    pub fn append(&mut self, payload: &[u8]) -> Result<u64, IndexError> {
        // Refuse a payload the reader could never read back: a frame past
        // the length cap is treated as torn, so appending one would hide
        // every later entry in the segment and be truncated away on the
        // next open. Reject it up front rather than persist a poison frame.
        if payload.len() > MAX_FRAME_PAYLOAD {
            return Err(IndexError::Io(format!(
                "firehose append: payload {} bytes exceeds the {}-byte frame limit",
                payload.len(),
                MAX_FRAME_PAYLOAD
            )));
        }
        // A zero-length frame is indistinguishable from zero-fill left by a
        // power loss; it is reserved as padding (see module docs).
        if payload.is_empty() {
            return Err(IndexError::Io(
                "firehose append: empty payload (zero-length frames are padding)".into(),
            ));
        }
        self.sure()?;
        self.unsure = true;
        let seq = self.write(payload)?;
        self.unsure = false;
        Ok(seq)
    }

    fn write(&mut self, payload: &[u8]) -> Result<u64, IndexError> {
        let fails = self.faults.hit(Fault::Rotate);
        if fails || self.seg_bytes >= SEGMENT_TARGET_BYTES {
            self.rotate(fails)?;
        }
        let mut frame = Vec::with_capacity(FRAME_HEADER + payload.len());
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32(payload).to_le_bytes());
        frame.extend_from_slice(payload);
        if self.faults.hit(Fault::Append) {
            self.file.write_all(&frame[..frame.len() / 2]).ok();
            return Err(Faults::error());
        }
        self.file
            .write_all(&frame)
            .map_err(|e| IndexError::Io(format!("firehose append: {e}")))?;
        self.seg_bytes += frame.len() as u64;
        let seq = self.next_seq;
        self.next_seq += 1;
        // Deliberately NO tailer wake-up here — visibility follows
        // durability (see `FirehoseTailHandle`).
        Ok(seq)
    }

    /// fsync the current segment — the log's own durability barrier —
    /// and only then publish the new durable mark to tailers.
    pub fn sync(&mut self) -> Result<(), IndexError> {
        self.sure()?;
        self.unsure = true;
        if self.faults.hit(Fault::Sync) {
            return Err(Faults::error());
        }
        self.file
            .sync_data()
            .map_err(|e| IndexError::Io(format!("firehose fsync: {e}")))?;
        self.unsure = false;
        let next_file = self.durable_end.segment != self.seg_first_seq;
        self.durable_end = self.here();
        // send_modify, not send: `send` refuses to store the value
        // while no receiver exists, so a tail handle subscribed later
        // would observe a stale durable mark and never serve the
        // already-durable history.
        self.visible_tx.send_modify(|visible| visible.durable = self.next_seq.saturating_sub(1));
        // Not before: a write that fails in a new file goes back to the end of the one before.
        if next_file {
            // That old entries stay does not keep new ones out.
            if let Err(error) = self.prune() {
                tracing::error!(%error, "firehose: old segments stay beyond the size kept");
            }
        }
        Ok(())
    }

    fn here(&self) -> End {
        End { segment: self.seg_first_seq, bytes: self.seg_bytes, next_seq: self.next_seq }
    }

    fn sure(&self) -> Result<(), IndexError> {
        match self.unsure {
            true => Err(IndexError::Io("firehose: an earlier write has failed, and the log is not cut back yet".into())),
            false => Ok(()),
        }
    }

    /// After a write that has failed the log is what the last fsync has left, which is read to prove
    /// it. Nobody was shown more. Nothing is done where all writes have succeeded.
    pub fn cut_back(&mut self) -> Result<(), IndexError> {
        if !self.unsure {
            return Ok(());
        }
        let end = self.durable_end;
        let failed = |e: std::io::Error| IndexError::Io(format!("firehose cut back to entry {}: {e}", end.next_seq));
        let path = segment_path(&self.dir, end.segment);
        let (next_seq, bytes) = scan_segment_from(&path, (end.segment, 8), end.next_seq - 1, |_, _| true)?;
        if (End { segment: end.segment, bytes, next_seq }) != end {
            return Err(IndexError::Corrupt(format!(
                "firehose segment {path:?} ends at entry {next_seq}, byte {bytes}, and was durable up to {end:?}"
            )));
        }
        // Only now: without what it goes back to, the later files alone say how far the log has counted.
        for (first_seq, path) in list_segments(&self.dir)? {
            if first_seq > end.segment {
                std::fs::remove_file(path).map_err(failed)?;
            }
        }
        let mut file = OpenOptions::new().write(true).open(&path).map_err(failed)?;
        file.set_len(end.bytes).map_err(failed)?;
        file.sync_all().map_err(failed)?;
        fsync_dir(&self.dir, Fault::Directory, &mut self.faults)?;
        file.seek(SeekFrom::End(0)).map_err(failed)?;
        self.file = file;
        (self.seg_first_seq, self.seg_bytes, self.next_seq) = (end.segment, end.bytes, end.next_seq);
        self.unsure = false;
        tracing::warn!(next_seq, "firehose: a write has failed; the log is cut back to what is on the disk");
        Ok(())
    }

    /// Nothing is appended any more. Tailers get what is here, and then `why`. If the last entries
    /// can't be made durable they are not shown, and `why` all the same.
    pub fn end(&mut self, why: &str) -> Result<(), IndexError> {
        let synced = self.sync();
        let stopped = Stopped { why: why.into(), for_good: true };
        self.visible_tx.send_modify(|visible| visible.stopped = Some(stopped));
        synced
    }

    /// Nothing can be appended for now, or with `None` it can again.
    pub fn pause(&mut self, why: Option<&str>) {
        let stopped = why.map(|why| Stopped { why: why.into(), for_good: false });
        self.visible_tx.send_modify(|visible| visible.stopped = stopped);
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn rotate(&mut self, fails: bool) -> Result<(), IndexError> {
        // Propagate the old segment's final fsync. Swallowing it would let a
        // later sync() — which fsyncs only the NEW segment — publish a durable
        // mark covering the old segment's un-fsynced tail, so a power loss
        // could vanish entries tailers were already told were durable.
        self.file
            .sync_data()
            .map_err(|e| IndexError::Io(format!("firehose rotate fsync: {e}")))?;
        self.durable_end = self.here();
        let path = segment_path(&self.dir, self.next_seq);
        let mut f =
            File::create(&path).map_err(|e| IndexError::Corrupt(format!("create {path:?}: {e}")))?;
        if fails {
            return Err(Faults::error());
        }
        f.write_all(MAGIC)
            .map_err(|e| IndexError::Corrupt(format!("write magic: {e}")))?;
        // fsync the header before we start appending frames so a crash can't
        // leave a torn magic (open() tolerates one, but shrink the window),
        // then fsync the directory so the new segment's entry is durable too.
        // The system tells of a header it could not write once: the next fsync
        // of this file would not.
        f.sync_all().map_err(|e| IndexError::Io(format!("fsync {path:?}: {e}")))?;
        fsync_dir(&self.dir, Fault::Directory, &mut self.faults)?;
        self.file = f;
        self.seg_first_seq = self.next_seq;
        self.seg_bytes = 8;
        Ok(())
    }

    /// Drop the oldest segments while total size exceeds the retention
    /// budget (never the one the log goes back to). Consumers further behind
    /// than retention resume at the oldest retained seq.
    fn prune(&self) -> Result<(), IndexError> {
        if self.history.is_some() { return Ok(()); }
        let segments = list_segments(&self.dir)?;
        let mut sizes: Vec<(u64, PathBuf, u64)> = Vec::with_capacity(segments.len());
        let mut total = 0u64;
        for (seq, path) in segments {
            let len = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
            total += len;
            sizes.push((seq, path, len));
        }
        for (seq, path, len) in sizes {
            if total <= self.retain_bytes || seq >= self.durable_end.segment {
                break;
            }
            tracing::info!(segment = ?path, "firehose: pruning segment past retention");
            std::fs::remove_file(&path)
                .map_err(|e| IndexError::Corrupt(format!("prune {path:?}: {e}")))?;
            total = total.saturating_sub(len);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!(
            "tron-fhlog-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[test]
    fn append_read_roundtrip_with_resume() {
        let dir = tmp_dir("roundtrip");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        for i in 1..=10u64 {
            let seq = w.append(format!("payload-{i}").as_bytes()).unwrap();
            assert_eq!(seq, i);
        }
        w.sync().unwrap();

        let r = FirehoseLogReader::new(&dir);
        let all = r.read_from(1, 100).unwrap();
        assert_eq!(all.len(), 10);
        assert_eq!(all[0], (1, b"payload-1".to_vec()));
        assert_eq!(all[9].0, 10);
        // Resume mid-stream.
        let tail = r.read_from(7, 100).unwrap();
        assert_eq!(tail.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![7, 8, 9, 10]);
        // Bounded read.
        assert_eq!(r.read_from(1, 3).unwrap().len(), 3);
        assert_eq!(r.head().unwrap().unwrap().0, 10);
        assert_eq!(r.oldest_seq().unwrap(), Some(1));
    }

    /// Behind a write that has failed nothing is written, for it could stand behind half an entry or
    /// make durable what the disk has lost. The log is first cut back to its last fsync.
    #[test]
    fn a_failed_write_is_cut_back_before_the_next() {
        // A new file begins with an fsync of the one before it.
        for (fault, kept) in [(Fault::Append, 3), (Fault::Sync, 3), (Fault::Rotate, 4)] {
            let dir = tmp_dir("cut-back");
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            for i in 1..=3u64 {
                w.append(&[i as u8; 10]).unwrap();
            }
            w.sync().unwrap();
            w.append(&[4; 10]).unwrap();
            w.fail(fault, 0);
            assert!(w.append(&[5; 10]).and_then(|_| w.sync()).is_err(), "{fault:?}");
            assert!(w.append(&[6; 10]).is_err() && w.sync().is_err(), "{fault:?}");
            assert_eq!(w.tail_handle().durable_seq(), 3, "{fault:?}");
            w.cut_back().unwrap();
            assert_eq!(w.next_seq(), kept + 1, "{fault:?}");
            assert_eq!(w.append(&[7; 10]).unwrap(), kept + 1);
            w.sync().unwrap();
            let all = |w: &FirehoseLogWriter| w.reader().read_from(1, 100).unwrap();
            let written = all(&w);
            assert_eq!(written.last(), Some(&(kept + 1, vec![7; 10])), "{fault:?}");
            assert_eq!(written.len() as u64, kept + 1, "{fault:?}");
            drop(w);
            assert_eq!(all(&FirehoseLogWriter::open(&dir, u64::MAX).unwrap()), written, "{fault:?}");
        }
    }

    /// A new file was begun, and the write into it has failed. The one before it is all there is to go
    /// back to until something of the new one is on the disk: neither the size nor the history kept
    /// takes it away before. No number that readers have seen is given out again.
    #[test]
    fn the_file_to_go_back_to_stays_until_the_next_one_is_on_the_disk() {
        for managed in [false, true] {
            for restart in [false, true] {
                let what = format!("managed {managed}, restart {restart}");
                let dir = tmp_dir("go-back-to");
                let mut w = FirehoseLogWriter::open(&dir, SEGMENT_TARGET_BYTES).unwrap();
                if managed {
                    w.manage_history(std::sync::Arc::new(crate::HistoryControl::new(1)));
                }
                // Two entries fill a file.
                let half = vec![1; MAX_FRAME_PAYLOAD];
                w.append(&half).unwrap();
                w.append(&half).unwrap();
                w.sync().unwrap();
                w.fail(Fault::Append, 0);
                assert!(w.append(b"three").is_err());
                let clean = |w: &mut FirehoseLogWriter| {
                    let end = w.reader().oldest_closed_end_if(w.tail_handle().durable_seq(), |_| true).unwrap();
                    end.is_some_and(|end| w.prune_oldest_before(end).unwrap())
                };
                if managed {
                    assert!(!clean(&mut w), "{what}");
                }
                assert_eq!(w.reader().oldest_seq().unwrap(), Some(1), "{what}");
                if restart {
                    drop(w);
                    w = FirehoseLogWriter::open(&dir, SEGMENT_TARGET_BYTES).unwrap();
                    if managed {
                        w.manage_history(std::sync::Arc::new(crate::HistoryControl::new(1)));
                    }
                } else {
                    w.cut_back().unwrap();
                }
                assert_eq!(w.append(b"again").unwrap(), 3, "{what}");
                w.sync().unwrap();
                if managed {
                    assert!(clean(&mut w), "{what}");
                }
                // A start may find the new file on the disk already. The old one goes with the next.
                if managed || !restart {
                    assert_eq!(w.reader().oldest_seq().unwrap(), Some(3), "{what}");
                }
                drop(w);
                std::fs::remove_dir_all(&dir).unwrap();
            }
        }
    }

    /// A file is there after a power loss only if its name is on the disk too. While that fails nothing
    /// goes on: a log does not open, no entry is shown and no older file goes. It is tried again.
    #[test]
    fn a_name_that_is_not_on_the_disk_is_tried_again_before_anything_goes_on() {
        let dir = tmp_dir("names");
        // Of a new log, whose header has to be there as well, and its directory. That the directory is
        // found by the next open says nothing.
        for fault in [Fault::Sync, Fault::Directory, Fault::Directory, Fault::Parent, Fault::Parent] {
            FirehoseLogWriter::fail_open(&dir, fault);
            assert!(FirehoseLogWriter::open(&dir, SEGMENT_TARGET_BYTES).is_err(), "{fault:?}");
        }
        let mut w = FirehoseLogWriter::open(&dir, SEGMENT_TARGET_BYTES).unwrap();
        // Two entries fill a file.
        let half = vec![1; MAX_FRAME_PAYLOAD];
        w.append(&half).unwrap();
        w.append(&half).unwrap();
        w.sync().unwrap();

        // Of the next file, and then of what is left after going back from it.
        w.fail(Fault::Directory, 0);
        assert!(w.append(b"three").is_err() && w.append(b"three").is_err() && w.sync().is_err());
        w.fail(Fault::Directory, 0);
        assert!(w.cut_back().is_err());
        assert!(w.append(b"three").is_err() && w.sync().is_err());
        assert_eq!((w.tail_handle().durable_seq(), w.reader().oldest_seq().unwrap()), (2, Some(1)));
        w.cut_back().unwrap();
        assert_eq!(w.append(b"three").unwrap(), 3);
        w.sync().unwrap();
        assert_eq!((w.tail_handle().durable_seq(), w.reader().oldest_seq().unwrap()), (3, Some(3)));
        drop(w);

        // Of a file whose header was cut short.
        std::fs::write(segment_path(&dir, 4), b"TRN").unwrap();
        for fault in [Fault::Sync, Fault::Directory] {
            FirehoseLogWriter::fail_open(&dir, fault);
            assert!(FirehoseLogWriter::open(&dir, SEGMENT_TARGET_BYTES).is_err(), "{fault:?}");
        }
        let mut w = FirehoseLogWriter::open(&dir, SEGMENT_TARGET_BYTES).unwrap();
        assert_eq!(w.append(b"four").unwrap(), 4);
        w.sync().unwrap();
        assert_eq!(w.reader().read_from(3, 9).unwrap(), [(3, b"three".to_vec()), (4, b"four".to_vec())]);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// If it is gone all the same, what comes after it stays, and with it the next number.
    #[test]
    fn nothing_is_removed_with_nothing_to_go_back_to() {
        let dir = tmp_dir("nothing-to-go-back-to");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        w.append(b"one").unwrap();
        w.sync().unwrap();
        w.fail(Fault::Rotate, 0);
        assert!(w.append(b"two").is_err());
        std::fs::remove_file(segment_path(&dir, 1)).unwrap();
        assert!(w.cut_back().is_err());
        assert!(w.append(b"two").is_err());
        drop(w);
        assert_eq!(FirehoseLogWriter::open(&dir, u64::MAX).unwrap().next_seq(), 2);
    }

    /// If what was durable is not there any more, nothing is written at all.
    #[test]
    fn a_log_that_has_lost_durable_entries_is_not_cut_back() {
        let dir = tmp_dir("lost");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        w.append(&[1; 10]).unwrap();
        w.sync().unwrap();
        w.fail(Fault::Append, 0);
        assert!(w.append(&[2; 10]).is_err());
        OpenOptions::new().write(true).open(segment_path(&dir, 1)).unwrap().set_len(8).unwrap();
        assert!(w.cut_back().is_err());
        assert!(w.append(&[3; 10]).is_err());
    }

    #[test]
    fn reopen_resumes_sequence_numbers() {
        let dir = tmp_dir("reopen");
        {
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            w.append(b"a").unwrap();
            w.append(b"b").unwrap();
            w.sync().unwrap();
        }
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        assert_eq!(w.next_seq(), 3);
        assert_eq!(w.append(b"c").unwrap(), 3);
        let r = w.reader();
        assert_eq!(r.read_from(1, 10).unwrap().len(), 3);
    }

    #[test]
    fn torn_tail_is_truncated_on_open() {
        let dir = tmp_dir("torn");
        {
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            w.append(b"good-1").unwrap();
            w.append(b"good-2").unwrap();
            w.sync().unwrap();
        }
        // Simulate a crash mid-append: garbage half-frame at the tail.
        let seg = list_segments(&dir).unwrap()[0].1.clone();
        let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
        f.write_all(&[0x10, 0x00, 0x00, 0x00, 0xde, 0xad]).unwrap(); // len=16, truncated
        drop(f);

        // Reader stops at the torn frame.
        let r = FirehoseLogReader::new(&dir);
        assert_eq!(r.read_from(1, 10).unwrap().len(), 2);

        // Writer truncates and continues with the right seq.
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        assert_eq!(w.next_seq(), 3);
        w.append(b"good-3").unwrap();
        w.sync().unwrap();
        let all = FirehoseLogReader::new(&dir).read_from(1, 10).unwrap();
        assert_eq!(
            all,
            vec![(1, b"good-1".to_vec()), (2, b"good-2".to_vec()), (3, b"good-3".to_vec())]
        );
    }

    /// The on-disk shape a power loss leaves: the last real frame,
    /// then a zero-filled region up to the page boundary. 8 zero bytes are a
    /// length/CRC-valid empty frame, so they must not count as durable
    /// entries.
    #[test]
    fn zero_filled_tail_is_truncated_on_open() {
        let dir = tmp_dir("zerotail");
        {
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            w.append(b"good-1").unwrap();
            w.append(b"good-2").unwrap();
            w.sync().unwrap();
        }
        let seg = list_segments(&dir).unwrap()[0].1.clone();
        let good_len = std::fs::metadata(&seg).unwrap().len();
        // 341 whole zero frames plus a ragged 5-byte remainder.
        let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
        f.write_all(&vec![0u8; 341 * 8 + 5]).unwrap();
        drop(f);

        // The zero-fill is never the head, even before the writer repairs it.
        assert_eq!(FirehoseLogReader::new(&dir).head().unwrap().unwrap().0, 2);

        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        assert_eq!(w.next_seq(), 3, "zero-fill consumed no seqs");
        assert_eq!(w.tail_handle().durable_seq(), 2);
        assert_eq!(std::fs::metadata(&seg).unwrap().len(), good_len);
        assert_eq!(w.append(b"good-3").unwrap(), 3);
        w.sync().unwrap();
        let all = FirehoseLogReader::new(&dir).read_from(1, 1000).unwrap();
        assert_eq!(
            all,
            vec![(1, b"good-1".to_vec()), (2, b"good-2".to_vec()), (3, b"good-3".to_vec())]
        );
    }

    /// The same damage with entries appended past it: the
    /// zero frames were counted as entries, so the frames after them carry
    /// seqs that include the padding. Nothing may be truncated or renumbered.
    #[test]
    fn padding_followed_by_entries_keeps_its_seqs() {
        let dir = tmp_dir("zeromid");
        {
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            w.append(b"good-1").unwrap();
            w.append(b"good-2").unwrap();
            w.sync().unwrap();
        }
        let seg = list_segments(&dir).unwrap()[0].1.clone();
        let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
        f.write_all(&[0u8; 3 * 8]).unwrap(); // seqs 3, 4, 5
        let late = b"late-6";
        f.write_all(&(late.len() as u32).to_le_bytes()).unwrap();
        f.write_all(&crc32(late).to_le_bytes()).unwrap();
        f.write_all(late).unwrap();
        // ...and a fresh zero-filled tail from a second power loss.
        f.write_all(&[0u8; 16]).unwrap();
        drop(f);

        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        assert_eq!(w.next_seq(), 7, "interior padding keeps its seqs; the tail run is cut");
        assert_eq!(w.append(b"new-7").unwrap(), 7);
        w.sync().unwrap();

        let r = FirehoseLogReader::new(&dir);
        let all = r.read_from(1, 100).unwrap();
        assert_eq!(all.iter().map(|(s, _)| *s).collect::<Vec<_>>(), (1..=7).collect::<Vec<_>>());
        assert!(all[2..5].iter().all(|(_, p)| p.is_empty()), "padding reads back empty");
        assert_eq!(all[5], (6, b"late-6".to_vec()));
        // Chunked reads stay seq-contiguous across the padding.
        let (chunk, _) = r.read_chunk(2, 7, 100, None).unwrap();
        assert_eq!(chunk.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![2, 3, 4, 5, 6, 7]);
        // Padding is never "the entry before".
        assert_eq!(r.last_before(6).unwrap(), Some((2, b"good-2".to_vec())));
        assert_eq!(r.last_before(3).unwrap(), Some((2, b"good-2".to_vec())));
        assert_eq!(r.last_before(1).unwrap(), None);
        assert_eq!(r.head().unwrap().unwrap().0, 7);
    }

    #[test]
    fn append_rejects_empty_payload() {
        let dir = tmp_dir("emptypayload");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        assert!(w.append(b"").is_err());
        assert_eq!(w.append(b"ok").unwrap(), 1);
    }

    #[test]
    fn torn_segment_header_recovers_on_open() {
        let dir = tmp_dir("tornhdr");
        {
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            w.append(b"one").unwrap();
            w.append(b"two").unwrap();
            w.sync().unwrap();
        }
        // Simulate a crash DURING rotate(): the next segment file was created
        // and a partial (< 8 byte) magic written but not fsynced. next_seq
        // after two synced appends is 3, so the torn segment is named for 3.
        let torn = segment_path(&dir, 3);
        std::fs::write(&torn, [b'T', b'R', b'N']).unwrap(); // 3 bytes < 8

        // Open must NOT error — a hard "bad magic header" here would brick node
        // startup. It reinitializes the torn newest segment and continues.
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        assert_eq!(w.next_seq(), 3, "resumes at the torn segment's first seq");
        assert_eq!(w.append(b"three").unwrap(), 3);
        w.sync().unwrap();

        // The prior segment's data survives; the new entry lands at seq 3.
        let all = FirehoseLogReader::new(&dir).read_from(1, 10).unwrap();
        assert_eq!(
            all,
            vec![(1, b"one".to_vec()), (2, b"two".to_vec()), (3, b"three".to_vec())]
        );
    }

    #[test]
    fn corrupted_crc_stops_the_scan() {
        let dir = tmp_dir("crc");
        {
            let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
            w.append(b"one").unwrap();
            w.append(b"two").unwrap();
            w.sync().unwrap();
        }
        // Flip a payload byte of the second frame.
        let seg = list_segments(&dir).unwrap()[0].1.clone();
        let mut bytes = std::fs::read(&seg).unwrap();
        let n = bytes.len();
        bytes[n - 1] ^= 0xFF;
        std::fs::write(&seg, bytes).unwrap();
        assert_eq!(FirehoseLogReader::new(&dir).read_from(1, 10).unwrap().len(), 1);
    }

    #[test]
    fn tail_handle_signals_only_durable_appends() {
        let dir = tmp_dir("tail");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        let handle = w.tail_handle();
        assert_eq!(handle.durable_seq(), 0);
        // Visibility follows durability: an un-fsynced append must NOT
        // become visible to tailers (a torn tail could erase it and
        // reassign its seq).
        w.append(b"x").unwrap();
        assert_eq!(handle.durable_seq(), 0, "append alone is not visible");
        w.sync().unwrap();
        assert_eq!(handle.durable_seq(), 1, "sync publishes the durable mark");

        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        rt.block_on(async {
            let mut h = handle.clone();
            assert!(h.wait_past(0).await, "already past 0");
        });
    }

    #[test]
    fn read_chunk_resumes_by_offset_and_respects_bound() {
        let dir = tmp_dir("chunk");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        for i in 1..=6u64 {
            w.append(format!("p{i}").as_bytes()).unwrap();
        }
        w.sync().unwrap();
        let r = FirehoseLogReader::new(&dir);

        // First chunk, bounded at seq 4.
        let (chunk, pos) = r.read_chunk(1, 4, 3, None).unwrap();
        assert_eq!(chunk.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![1, 2, 3]);
        let pos = pos.expect("position for resume");

        // Resume by offset — and the bound holds.
        let (chunk, pos) = r.read_chunk(4, 4, 10, Some(pos)).unwrap();
        assert_eq!(chunk.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![4]);
        // A bound-stop must NOT consume the first frame past the bound
        // (entries 5..6 are on disk): the position resumes at exactly
        // `up_to + 1`, the seq the caller comes back with — otherwise the
        // resume match fails and every bounded read that races the writer
        // degrades to a full segment rescan.
        assert_eq!(pos.expect("position for resume").next_seq, 5);

        // The bound advances; new entries appended later are picked up
        // from the same position.
        w.append(b"p7").unwrap();
        w.sync().unwrap();
        let (chunk, _) = r.read_chunk(5, 7, 10, pos).unwrap();
        assert_eq!(chunk.iter().map(|(s, _)| *s).collect::<Vec<_>>(), vec![5, 6, 7]);

        // A garbage position falls back to locate-by-seq.
        let bogus = ReadPos { next_seq: 3, segment_first: 999, offset: 4 };
        let (chunk, _) = r.read_chunk(3, 7, 10, Some(bogus)).unwrap();
        assert_eq!(chunk.first().map(|(s, _)| *s), Some(3));
    }

    #[test]
    fn append_rejects_oversize_payload() {
        let dir = tmp_dir("oversize");
        let mut w = FirehoseLogWriter::open(&dir, u64::MAX).unwrap();
        // One byte past the reader's frame cap: appending it would write an
        // unreadable frame that hides everything after it, so append must
        // refuse it — and must not consume a seq or leave a torn tail.
        let big = vec![0u8; MAX_FRAME_PAYLOAD + 1];
        assert!(w.append(&big).is_err());
        // The writer stays usable and the next entry lands at seq 1.
        assert_eq!(w.append(b"ok").unwrap(), 1);
        w.sync().unwrap();
        assert_eq!(
            FirehoseLogReader::new(&dir).read_from(1, 10).unwrap(),
            vec![(1, b"ok".to_vec())]
        );
    }
}

#[cfg(test)]
mod history_retention_tests {
    use super::*;
    fn dir()->PathBuf {
        let p=std::env::temp_dir().join(format!("history-log-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir_all(&p).unwrap();p
    }
    #[test] fn managed_retention_never_evicts_on_size_and_only_deletes_inspected_closed_segment(){
        let dir=dir();let mut w=FirehoseLogWriter::open(&dir,1).unwrap();w.manage_history(std::sync::Arc::new(crate::HistoryControl::new(1)));
        w.append(b"old").unwrap();w.sync().unwrap();w.seg_bytes=SEGMENT_TARGET_BYTES;
        w.append(b"new").unwrap();w.sync().unwrap();
        assert_eq!(w.reader().oldest_seq().unwrap(),Some(1));
        assert_eq!(w.reader().oldest_closed_end_if(2,|p|p==b"new").unwrap(),None);
        let next=w.reader().oldest_closed_end_if(2,|p|p==b"old").unwrap().unwrap();
        assert!(w.prune_oldest_before(next).unwrap());assert_eq!(w.reader().oldest_seq().unwrap(),Some(2));
        assert!(!w.prune_oldest_before(u64::MAX).unwrap());drop(w);std::fs::remove_dir_all(dir).unwrap();
    }
}
