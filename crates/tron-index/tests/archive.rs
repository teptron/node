//! Historical-state archive tests: codec edge cases, point reads at
//! height, base coverage, reorg unwind, exact gap repair from the undo
//! log, coverage resets, and the merged at-height KvBackend view.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

use tron_chainbase::{BlockUndoStore, KvBackend, MemBackend, UndoEntry, UndoStoreId, WriteOp};
use tron_index::{ArchiveReader, ArchiveWriter, AtHeight, DeltaRef, Ticket};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

const S: UndoStoreId = UndoStoreId::Accounts;

/// Test rig: an archive writer + one live store it mirrors. `apply`
/// mutates the live store AND feeds the archive, like the real hook;
/// `mutate_silently` mutates only live (simulating blocks the archive
/// missed).
struct Rig {
    live: Arc<dyn KvBackend>,
    undo_be: Arc<dyn KvBackend>,
    rows: Arc<dyn KvBackend>,
    writer: ArchiveWriter,
}

impl Rig {
    fn new() -> Self {
        let live = mem();
        let (undo_be, rows) = (mem(), mem());
        let writer = ArchiveWriter::new(
            rows.clone(),
            Some(BlockUndoStore::new(undo_be.clone())),
            vec![(S, live.clone())],
        );
        writer.check_or_init().unwrap();
        assert!(writer.reader().coverage().is_err(), "nobody has compared it with the chain");
        Self { live, undo_be, rows, writer }
    }

    /// Whoever reads past the writer: its blocks have no ids, so to him they are of no chain.
    fn reader(&self) -> ArchiveReader {
        ArchiveReader::at_rest(self.rows.clone())
    }

    /// One block writing `(key, value)` pairs (`None` = delete), with
    /// the archive fed like the production hook (including the
    /// matching undo record, as the executor would persist).
    fn apply(&self, height: i64, writes: &[(&[u8], Option<&[u8]>)]) {
        let befores: Vec<Option<Vec<u8>>> =
            writes.iter().map(|(k, _)| self.live.get(k).unwrap()).collect();
        let mut record = tron_chainbase::BlockUndoRecord::new();
        for ((key, _), before) in writes.iter().zip(befores.iter()) {
            record.push(UndoEntry { store: S, key: key.to_vec(), before: before.clone() });
        }
        BlockUndoStore::new(self.undo_be.clone()).put(height, &record).unwrap();
        for (key, value) in writes {
            match value {
                Some(v) => self.live.put(key, v).unwrap(),
                None => self.live.delete(key).unwrap(),
            }
        }
        let deltas: Vec<DeltaRef<'_>> = writes
            .iter()
            .zip(befores.iter())
            .map(|((key, after), before)| DeltaRef {
                store: S,
                key,
                before: before.as_deref(),
                after: *after,
            })
            .collect();
        self.writer.on_block_applied(height, Some(&deltas)).unwrap();
    }

    /// A block the archive never saw: live + undo record only.
    fn mutate_silently(&self, height: i64, writes: &[(&[u8], Option<&[u8]>)]) {
        let mut record = tron_chainbase::BlockUndoRecord::new();
        for (key, _) in writes {
            record.push(UndoEntry {
                store: S,
                key: key.to_vec(),
                before: self.live.get(key).unwrap(),
            });
        }
        BlockUndoStore::new(self.undo_be.clone()).put(height, &record).unwrap();
        for (key, value) in writes {
            match value {
                Some(v) => self.live.put(key, v).unwrap(),
                None => self.live.delete(key).unwrap(),
            }
        }
    }

    fn value_at(&self, key: &[u8], h: i64) -> AtHeight {
        self.reader().ticket(h, None).value_at(S, key).unwrap()
    }
}

#[test]
fn point_reads_return_the_value_as_of_each_height() {
    let rig = Rig::new();
    rig.apply(10, &[(b"acct", Some(b"v10"))]);
    rig.apply(11, &[(b"other", Some(b"x"))]);
    rig.apply(12, &[(b"acct", Some(b"v12"))]);
    rig.apply(13, &[(b"acct", None)]); // deleted
    rig.apply(14, &[(b"acct", Some(b"v14"))]);

    assert_eq!(rig.reader().coverage().unwrap(), Some((9, 14)));
    let own = rig.writer.reader();
    assert!(own.coverage().is_err(), "without ids nobody knows whether they are of the chain");
    // Before its first write (height 9 = base): the pre-image (absent).
    assert_eq!(rig.value_at(b"acct", 9), AtHeight::Deleted);
    assert_eq!(rig.value_at(b"acct", 10), AtHeight::Value(b"v10".to_vec()));
    assert_eq!(rig.value_at(b"acct", 11), AtHeight::Value(b"v10".to_vec()), "carried forward");
    assert_eq!(rig.value_at(b"acct", 12), AtHeight::Value(b"v12".to_vec()));
    assert_eq!(rig.value_at(b"acct", 13), AtHeight::Deleted);
    assert_eq!(rig.value_at(b"acct", 14), AtHeight::Value(b"v14".to_vec()));
    // Never-written key: not covered → live applies.
    assert_eq!(rig.value_at(b"untouched", 12), AtHeight::NotCovered);
}

#[test]
fn base_pre_image_gives_coverage_before_first_write() {
    let rig = Rig::new();
    // Key exists in live state BEFORE capture starts.
    rig.live.put(b"old", b"pre-capture").unwrap();
    // Capture starts at 100 (base = 99); blocks are contiguous, as the
    // apply hook delivers them.
    for h in 100..=104 {
        rig.apply(h, &[(b"noise", Some(b"n"))]);
    }
    rig.apply(105, &[(b"old", Some(b"changed"))]);

    // Reads in [99, 104] must see the pre-capture value even though
    // live now holds "changed" — the base pre-image pins it.
    for h in 99..=104 {
        assert_eq!(rig.value_at(b"old", h), AtHeight::Value(b"pre-capture".to_vec()), "h={h}");
    }
    assert_eq!(rig.value_at(b"old", 105), AtHeight::Value(b"changed".to_vec()));
}

#[test]
fn prefix_related_and_nul_containing_keys_do_not_interleave() {
    let rig = Rig::new();
    // "ab" is a strict prefix of the others; 0x00/0xFF bytes exercise
    // the escaping.
    let k1: &[u8] = b"ab";
    let k2: &[u8] = &[0x61, 0x62, 0x00, 0x07]; // "ab\x00\x07"
    let k3: &[u8] = &[0x61, 0x62, 0xFF, 0xFF]; // "ab\xFF\xFF"
    rig.apply(10, &[(k1, Some(b"one@10"))]);
    rig.apply(11, &[(k2, Some(b"two@11"))]);
    rig.apply(12, &[(k3, Some(b"three@12")), (k1, Some(b"one@12"))]);

    assert_eq!(rig.value_at(k1, 10), AtHeight::Value(b"one@10".to_vec()));
    assert_eq!(rig.value_at(k1, 11), AtHeight::Value(b"one@10".to_vec()));
    assert_eq!(rig.value_at(k1, 12), AtHeight::Value(b"one@12".to_vec()));
    assert_eq!(rig.value_at(k2, 10), AtHeight::Deleted, "k2's base pre-image (absent)");
    assert_eq!(rig.value_at(k2, 11), AtHeight::Value(b"two@11".to_vec()));
    assert_eq!(rig.value_at(k3, 11), AtHeight::Deleted);
    assert_eq!(rig.value_at(k3, 12), AtHeight::Value(b"three@12".to_vec()));
}

#[test]
fn reorg_reapply_unwinds_orphaned_heights_exactly() {
    let rig = Rig::new();
    rig.apply(10, &[(b"a", Some(b"a10"))]);
    rig.apply(11, &[(b"a", Some(b"a11-old")), (b"orphan", Some(b"only-on-old-chain"))]);
    rig.apply(12, &[(b"a", Some(b"a12-old"))]);

    // Reorg: heights 11-12 replaced (the hook reapplies 11 first).
    rig.apply(11, &[(b"a", Some(b"a11-new"))]);
    rig.apply(12, &[(b"b", Some(b"b12-new"))]);
    rig.apply(13, &[(b"a", Some(b"a13"))]);

    assert_eq!(rig.value_at(b"a", 10), AtHeight::Value(b"a10".to_vec()));
    assert_eq!(rig.value_at(b"a", 11), AtHeight::Value(b"a11-new".to_vec()));
    assert_eq!(rig.value_at(b"a", 12), AtHeight::Value(b"a11-new".to_vec()), "new chain didn't rewrite a at 12");
    assert_eq!(rig.value_at(b"a", 13), AtHeight::Value(b"a13".to_vec()));
    // The old chain's key never written on the new chain: fully gone.
    assert_eq!(rig.value_at(b"orphan", 12), AtHeight::NotCovered);
    let unwinds = rig
        .writer
        .counters()
        .reorg_unwinds
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(unwinds, 1);
}

#[test]
fn crash_gap_is_repaired_exactly_from_the_undo_log() {
    let rig = Rig::new();
    rig.apply(10, &[(b"k", Some(b"k10")), (b"stable", Some(b"s10"))]);

    // Blocks 11-12 happen while the archive is "off" (crash tail):
    // live + undo records advance, the archive does not.
    rig.mutate_silently(11, &[(b"k", Some(b"k11")), (b"gaponly", Some(b"g11"))]);
    rig.mutate_silently(12, &[(b"k", Some(b"k12"))]);

    // Block 13 applies normally → triggers repair of 11..12. It also
    // rewrites `k`, so k@12 must come from 13's pre-image.
    rig.apply(13, &[(b"k", Some(b"k13"))]);

    assert_eq!(rig.value_at(b"k", 10), AtHeight::Value(b"k10".to_vec()));
    assert_eq!(rig.value_at(b"k", 11), AtHeight::Value(b"k11".to_vec()), "intermediate from next pre-image");
    assert_eq!(rig.value_at(b"k", 12), AtHeight::Value(b"k12".to_vec()), "last gap write from block 13's pre-image");
    assert_eq!(rig.value_at(b"k", 13), AtHeight::Value(b"k13".to_vec()));
    // A key written only inside the gap and never after: final value
    // comes from the live store.
    assert_eq!(rig.value_at(b"gaponly", 10), AtHeight::Deleted, "base pre-image: absent before 11");
    assert_eq!(rig.value_at(b"gaponly", 11), AtHeight::Value(b"g11".to_vec()));
    assert_eq!(rig.value_at(b"gaponly", 12), AtHeight::Value(b"g11".to_vec()));
    // Untouched-by-gap key still reads through.
    assert_eq!(rig.value_at(b"stable", 12), AtHeight::Value(b"s10".to_vec()));
    let repaired = rig
        .writer
        .counters()
        .gap_repaired_blocks
        .load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(repaired, 2);
    assert_eq!(rig.reader().coverage().unwrap(), Some((9, 13)));
}

#[test]
fn unrepairable_gap_resets_coverage_loudly() {
    let rig = Rig::new();
    rig.apply(10, &[(b"k", Some(b"k10"))]);
    // Gap blocks WITHOUT undo records (pruned / lost).
    rig.live.put(b"k", b"k11").unwrap();
    // Block 30 applies — gap 11..29 has no undo records → reset.
    rig.apply(30, &[(b"k", Some(b"k30"))]);

    assert_eq!(
        rig.writer
            .counters()
            .coverage_resets
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    // Coverage restarted at 29; old history is gone (wiped).
    assert_eq!(rig.reader().coverage().unwrap(), Some((29, 30)));
    assert_eq!(rig.value_at(b"k", 29), AtHeight::Value(b"k11".to_vec()), "base pre-image of block 30");
    assert_eq!(rig.value_at(b"k", 30), AtHeight::Value(b"k30".to_vec()));
}

#[test]
fn missing_deltas_resets_coverage() {
    let rig = Rig::new();
    rig.apply(10, &[(b"k", Some(b"k10"))]);
    rig.writer.on_block_applied(11, None).unwrap();
    assert_eq!(
        rig.writer
            .counters()
            .coverage_resets
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    assert_eq!(rig.reader().coverage().unwrap(), Some((11, 11)));
}

// ---------------------------------------------------------------------------
// The at-height KvBackend view
// ---------------------------------------------------------------------------

#[test]
fn at_height_backend_resolves_gets_with_fall_through() {
    let rig = Rig::new();
    rig.live.put(b"untouched", b"live-val").unwrap();
    rig.apply(10, &[(b"k", Some(b"k10"))]);
    rig.apply(11, &[(b"k", Some(b"k11")), (b"born11", Some(b"baby"))]);
    rig.apply(12, &[(b"k", None)]); // k deleted at 12

    let at = |h: i64| rig.reader().ticket(h, None).over(S, rig.live.clone());
    assert_eq!(at(10).get(b"k").unwrap().as_deref(), Some(&b"k10"[..]));
    assert_eq!(at(11).get(b"k").unwrap().as_deref(), Some(&b"k11"[..]));
    assert_eq!(at(12).get(b"k").unwrap(), None, "deleted as of 12");
    assert_eq!(at(10).get(b"born11").unwrap(), None, "not yet created at 10");
    assert_eq!(at(11).get(b"born11").unwrap().as_deref(), Some(&b"baby"[..]));
    assert_eq!(
        at(10).get(b"untouched").unwrap().as_deref(),
        Some(&b"live-val"[..]),
        "never written since capture → live fall-through"
    );
    // Writes refused.
    assert!(at(10).put(b"x", b"y").is_err());
    assert!(at(10).delete(b"x").is_err());
    assert!(at(10).write_batch(&[WriteOp::Put(b"x".to_vec(), b"y".to_vec())]).is_err());
    assert!(at(10).scan_all().is_err());
}

#[test]
fn at_height_scans_merge_live_and_archive_correctly() {
    let rig = Rig::new();
    // Live-only keys (never written since capture).
    rig.live.put(b"p/live1", b"L1").unwrap();
    rig.live.put(b"p/live2", b"L2").unwrap();
    rig.live.put(b"q/other", b"Q").unwrap();
    rig.apply(10, &[(b"p/archived", Some(b"A10"))]);
    rig.apply(11, &[(b"p/born11", Some(b"B11")), (b"p/archived", Some(b"A11"))]);
    rig.apply(12, &[(b"p/live1", None)]); // deletes a live key at 12

    let scan = |h: i64| {
        rig.reader()
            .ticket(h, None)
            .over(S, rig.live.clone())
            .scan_prefix(b"p/")
            .unwrap()
            .into_iter()
            .map(|(k, v)| (String::from_utf8(k).unwrap(), String::from_utf8(v).unwrap()))
            .collect::<Vec<_>>()
    };

    // At height 10: born11 doesn't exist yet, live1/live2 unchanged,
    // archived at its h10 value.
    assert_eq!(
        scan(10),
        vec![
            ("p/archived".into(), "A10".into()),
            ("p/live1".into(), "L1".into()),
            ("p/live2".into(), "L2".into()),
        ]
    );
    // At height 11: born11 appears; archived at its h11 value.
    assert_eq!(
        scan(11),
        vec![
            ("p/archived".into(), "A11".into()),
            ("p/born11".into(), "B11".into()),
            ("p/live1".into(), "L1".into()),
            ("p/live2".into(), "L2".into()),
        ]
    );
    // At height 12: live1 was deleted at 12 → hidden, even though the
    // live store still holds it... (it was deleted from live too; its
    // archived tombstone hides it regardless).
    assert_eq!(
        scan(12),
        vec![
            ("p/archived".into(), "A11".into()),
            ("p/born11".into(), "B11".into()),
            ("p/live2".into(), "L2".into()),
        ]
    );

    // scan_from with a limit walks the merged order.
    let first_two = rig
        .reader()
        .ticket(11, None)
        .over(S, rig.live.clone())
        .scan_from(b"p/", 2)
        .unwrap();
    assert_eq!(first_two.len(), 2);
    assert_eq!(first_two[0].0, b"p/archived".to_vec());
    assert_eq!(first_two[1].0, b"p/born11".to_vec());
}

// ---------------------------------------------------------------------------
// Retention floor + reorg interaction
// ---------------------------------------------------------------------------

/// With a zero-block retain window the retention floor is clamped to the
/// solidified (irreversible) height, so the anchor kept at or below the floor
/// can never carry a value from a block a later reorg orphans. After such a prune,
/// a reorg that rewrites the reversible blocks just above the floor resolves
/// cleanly: the floor's anchor (at the irreversible height) is untouched,
/// reads at and above the floor reflect the NEW chain, and no read ever
/// returns a value that lived only on the orphaned chain.
#[test]
fn zero_retain_prune_floor_survives_a_reorg_above_solidified() {
    let rig = Rig::new();

    // Capture 10..=20 on the original chain. `a` moves every block; `orphan`
    // exists only on the original chain, above the floor.
    for h in 10..=20i64 {
        let a_old = format!("a{h}-old").into_bytes();
        if h == 18 {
            rig.apply(h, &[(b"a", Some(a_old.as_slice())), (b"orphan", Some(b"old-only"))]);
        } else {
            rig.apply(h, &[(b"a", Some(a_old.as_slice()))]);
        }
    }
    assert_eq!(rig.reader().coverage().unwrap(), Some((9, 20)));

    // retain_blocks = 0 would put the floor at head 20, but the solidified
    // head is 15 — the floor must clamp to 15 so the kept anchor sits at
    // an irreversible height, never a reorg-able one.
    let stats = rig.writer.prune_for_window(20, 0, 15, 1).unwrap().unwrap();
    assert!(!stats.noop);
    assert_eq!(rig.writer.coverage().unwrap(), Some((15, 20)));

    // Reorg: the reversible blocks 16..=20 are rewritten. The first re-apply
    // (height 16 <= head) unwinds the orphaned heights, then the new chain is
    // applied forward. Block 15 (the solidified floor) is the common ancestor,
    // never rewritten.
    for h in 16..=20i64 {
        let a_new = format!("a{h}-new").into_bytes();
        rig.apply(h, &[(b"a", Some(a_new.as_slice()))]);
    }

    // The floor anchor sits at the irreversible height 15 — unchanged by the
    // reorg, and identical on both chains (it is the fork point).
    assert_eq!(rig.value_at(b"a", 15), AtHeight::Value(b"a15-old".to_vec()));
    // Reads above the floor reflect the new chain, block for block.
    for h in 16..=20i64 {
        let expected = format!("a{h}-new").into_bytes();
        assert_eq!(rig.value_at(b"a", h), AtHeight::Value(expected), "a@{h}");
    }
    // The key written only on the orphaned chain has no rows left: the unwind
    // removed its version together with the pre-creation pin that block had
    // added. It reads as never captured, which resolves through the live
    // state of the new chain — never the value it held on the orphaned one.
    assert_eq!(rig.value_at(b"orphan", 18), AtHeight::NotCovered);
    assert_eq!(rig.value_at(b"orphan", 20), AtHeight::NotCovered);

    // Coverage base stayed clamped at the solidified floor across the reorg.
    assert_eq!(rig.writer.coverage().unwrap(), Some((15, 20)));
    assert_eq!(
        rig.writer
            .counters()
            .reorg_unwinds
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
}

// ---------------------------------------------------------------------------
// An archive that is not of the chain
// ---------------------------------------------------------------------------

/// Which operations fail, counted while the archive works and not while others do.
#[derive(Default)]
struct Faults {
    working: AtomicBool,
    done: AtomicUsize,
    from: AtomicUsize,
    to: AtomicUsize,
    /// What happens beside it, once, just before it moves where the archive begins.
    beside: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Who reads while it writes, and how often he could.
    reader: std::sync::Mutex<Option<tron_index::ArchiveReader>>,
    read: AtomicUsize,
}

impl Faults {
    fn between(&self, from: usize, to: usize) {
        self.from.store(from, SeqCst);
        self.to.store(to, SeqCst);
    }
    /// All but the next so many fail, or none.
    fn after(&self, operations: usize) {
        match operations {
            usize::MAX => self.between(0, 0),
            _ => self.between(self.done.load(SeqCst) + operations, usize::MAX),
        }
    }
    fn failed(&self) -> bool {
        self.from.load(SeqCst) < self.done.load(SeqCst).min(self.to.load(SeqCst))
    }
    fn check(&self) -> Result<(), tron_chainbase::KvError> {
        if !self.working.load(SeqCst) {
            return Ok(());
        }
        let operation = self.done.fetch_add(1, SeqCst);
        match (self.from.load(SeqCst)..self.to.load(SeqCst)).contains(&operation) {
            true => Err(tron_chainbase::KvError::Backend("a bad disk".into())),
            false => Ok(()),
        }
    }
}

/// A store with such operations.
struct Failing {
    rows: MemBackend,
    faults: Arc<Faults>,
}

impl KvBackend for Failing {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.faults.check()?;
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.faults.check()?;
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.faults.check()?;
        self.rows.delete(key)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), tron_chainbase::KvError> {
        self.faults.check()?;
        if matches!(ops, [WriteOp::Put(key, _)] if key == b"\0base_height") {
            let beside = self.faults.beside.lock().unwrap().take();
            beside.into_iter().for_each(|beside| beside());
        }
        // The chain writes its own stores through this as well.
        let working = self.faults.working.load(SeqCst);
        let reader = self.faults.reader.lock().unwrap().clone().filter(|_| working);
        if reader.is_some_and(|reader| reader.coverage().is_ok()) {
            self.faults.read.fetch_add(1, SeqCst);
        }
        self.rows.write_batch(ops)
    }
    fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
        self.faults.check()
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        self.faults.check()?;
        self.rows.scan_from(start, limit)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        self.rows.scan_all()
    }
}

const ID: &[u8] = tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
const NUMBER: &[u8] = tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER;
const P: UndoStoreId = UndoStoreId::DynProps;

/// What a block wrote: the store, the key, and the values before and after.
type Written = Vec<(UndoStoreId, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>)>;

/// A chain of blocks with its undo records, and an archive that may be told of them. Every
/// block writes its id and number and the row `k`, the name of its branch and its height.
struct Chain {
    rows: Arc<Failing>,
    undo: BlockUndoStore,
    state: Vec<(UndoStoreId, Arc<dyn KvBackend>)>,
    ids: Vec<[u8; 32]>,
    /// The accounts after each block, as the chain has them and nobody else.
    was: Vec<BTreeMap<Vec<u8>, Vec<u8>>>,
    archive: ArchiveWriter,
}

fn id(height: i64, branch: u8) -> [u8; 32] {
    let mut id = [branch; 32];
    id[..8].copy_from_slice(&height.to_be_bytes());
    id
}

impl Chain {
    fn new() -> Self {
        let faults = Arc::new(Faults::default());
        let failing = || Arc::new(Failing { rows: MemBackend::new(), faults: faults.clone() });
        let rows = failing();
        let (undo, state) = (BlockUndoStore::new(failing()), vec![(S, failing() as _), (P, failing() as _)]);
        let archive = ArchiveWriter::new(rows.clone(), Some(undo.clone()), state.clone());
        archive.check_or_init().unwrap();
        let chain = Self { rows, undo, state, ids: vec![id(0, b'g')], was: vec![BTreeMap::new()], archive };
        chain.live(P).put(ID, &id(0, b'g')).unwrap();
        chain.live(P).put(NUMBER, &0i64.to_be_bytes()).unwrap();
        chain
    }

    fn live(&self, store: UndoStoreId) -> &Arc<dyn KvBackend> {
        &self.state[usize::from(store == P)].1
    }

    fn head(&self) -> i64 {
        self.ids.len() as i64 - 1
    }

    /// The archive works, and its operations may fail.
    fn work<T>(&self, work: impl FnOnce(&ArchiveWriter) -> T) -> T {
        self.rows.faults.working.store(true, SeqCst);
        let done = work(&self.archive);
        self.rows.faults.working.store(false, SeqCst);
        done
    }

    fn write(&mut self, height: i64, id: [u8; 32], accounts: Vec<(&[u8], Option<Vec<u8>>)>) -> Written {
        let properties = [(ID, id.to_vec()), (NUMBER, height.to_be_bytes().to_vec())];
        let written = accounts.into_iter().map(|(key, after)| (S, key, after));
        let written = written.chain(properties.into_iter().map(|(key, after)| (P, key, Some(after))));
        let written: Written = written
            .map(|(store, key, after)| (store, key.to_vec(), self.live(store).get(key).unwrap(), after))
            .filter(|(_, _, before, after)| before != after)
            .collect();
        let mut record = tron_chainbase::BlockUndoRecord::new();
        for (store, key, before, after) in &written {
            record.push(UndoEntry { store: *store, key: key.clone(), before: before.clone() });
            match after {
                Some(after) => self.live(*store).put(key, after).unwrap(),
                None => self.live(*store).delete(key).unwrap(),
            }
        }
        self.undo.put(height, &record).unwrap();
        self.ids.push(id);
        self.was.push(self.live(S).scan_all().unwrap().into_iter().collect());
        written
    }

    /// The next block. Besides `k` it may write `new-` with the name of its branch, that
    /// nobody else does, and `now and then`, which comes and goes.
    fn applied(&mut self, branch: u8) -> (i64, Written) {
        let height = self.head() + 1;
        let own = [b"new-", &[branch][..]].concat();
        let mut accounts = vec![(&b"k"[..], Some(vec![branch, height as u8]))];
        if height % 2 == 0 {
            accounts.push((&own, Some(vec![branch, height as u8])));
        }
        match height % 5 {
            2 => accounts.push((b"now and then", Some(vec![branch, height as u8]))),
            4 => accounts.push((b"now and then", None)),
            _ => {}
        }
        (height, self.write(height, id(height, branch), accounts))
    }

    fn tell(&self, height: i64, written: &Written) -> Result<(), tron_index::IndexError> {
        let deltas: Vec<_> = written
            .iter()
            .map(|(store, key, before, after)| DeltaRef {
                store: *store,
                key,
                before: before.as_deref(),
                after: after.as_deref(),
            })
            .collect();
        self.work(|archive| archive.on_block_applied(height, Some(&deltas)))
    }

    /// The next block; whether the archive is told of it.
    fn block(&mut self, branch: u8, told: bool) -> Result<(), tron_index::IndexError> {
        let (height, written) = self.applied(branch);
        if told { self.tell(height, &written) } else { Ok(()) }
    }

    /// The blocks above `height` leave the state.
    fn back_to(&mut self, height: i64) {
        while self.head() > height {
            for entry in self.undo.get(self.head()).unwrap().unwrap().entries {
                match entry.before {
                    Some(before) => self.live(entry.store).put(&entry.key, &before).unwrap(),
                    None => self.live(entry.store).delete(&entry.key).unwrap(),
                }
            }
            self.undo.delete(self.head()).unwrap();
            self.ids.pop();
            self.was.pop();
        }
    }

    /// The node is started again. What fails then is only the archive's.
    fn start(&mut self) {
        self.archive = ArchiveWriter::new(self.rows.clone(), Some(self.undo.clone()), self.state.clone());
        if self.work(|archive| archive.check_or_init()).is_err() {
            self.rows.faults.after(usize::MAX);
            self.archive.check_or_init().unwrap();
        }
        let _ = self.work(|archive| {
            archive.align_with_chain()
        });
    }

    fn ticket(&self, height: i64) -> Ticket {
        self.archive.reader().ticket(height, Some(self.undo.changes().clone()))
    }

    fn is_closed(&self) -> bool {
        let covered = self.archive.reader().coverage();
        let closed = covered.is_err();
        let read = self.ticket(covered.ok().flatten().map_or(1, |(_, head)| head)).once(|| ());
        assert!(matches!(read, Err(tron_index::IndexError::NotOfTheChain)) == closed, "{read:?}");
        closed
    }

    /// Whatever may be read is what the chain had after that block, by key and all at once.
    fn assert_true(&self, about: &str) {
        let Ok(Some((base, head))) = self.archive.reader().coverage() else { return };
        for height in base..=head {
            let ticket = self.ticket(height);
            let view = ticket.over(S, self.live(S).clone());
            let was = &self.was[height as usize];
            let read = ticket.once(|| {
                for key in [&b"k"[..], b"new-a", b"new-b", b"new-c", b"now and then"] {
                    assert_eq!(view.get(key).unwrap().as_ref(), was.get(key), "{about}: {} at {height}", String::from_utf8_lossy(key));
                }
                let all: BTreeMap<_, _> = view.scan_from(&[], 99).unwrap().into_iter().collect();
                assert_eq!(&all, was, "{about}: all at {height}");
            });
            assert!(read.is_ok(), "{about}: {read:?} at {height}");
        }
        assert_eq!(head, self.head(), "{about}: open, and not at the last block");
    }

    fn resets(&self) -> u64 {
        self.archive.counters().coverage_resets.load(SeqCst)
    }

    /// Every height answers with the row of its own block, from the first on.
    fn assert_whole(&self, about: &str) {
        assert!(!self.is_closed(), "{about}");
        assert_eq!(self.archive.reader().coverage().unwrap(), Some((0, self.head())), "{about}");
        self.assert_true(about);
        assert_eq!(self.resets(), 0, "{about}");
    }
}

/// What happens to a node, step by step.
#[derive(Clone, Copy, Debug)]
enum Step {
    /// A block of this branch.
    Block(u8),
    /// One the archive is not told of.
    Missed(u8),
    /// The blocks above this one are taken back.
    Back(i64),
    /// The same, and the archive is not told.
    BackMissed(i64),
    /// So many blocks of a branch: all of them are in the state before the archive is told
    /// of the first.
    Branch(u8, usize),
    Start,
    /// The blocks below this one are let go.
    Prune(i64),
    /// The undo record of this block is gone.
    Forgotten(i64),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    /// One operation fails.
    One,
    /// And all after it, until the archive gives up.
    Call,
    /// The same, and then the node is started again.
    Stop,
    /// Everything fails from there to the end.
    Rest,
}

/// Runs the steps, looks at the archive after each of its own, and lets a last good block
/// follow. Returns how many operations there were.
fn run(steps: &[Step], fault: Option<(usize, Fault)>, about: &str) -> (Chain, usize, bool) {
    let mut chain = Chain::new();
    let faults = chain.rows.faults.clone();
    if let Some((from, fault)) = fault {
        faults.between(from, if fault == Fault::One { from + 1 } else { usize::MAX });
    }
    let mut had_nothing = false;
    let mut seen = false;
    let mut look = |chain: &mut Chain, step: &Step| {
        if faults.failed() && !seen {
            seen = true;
            had_nothing = chain.archive.coverage().unwrap().is_none_or(|(base, head)| base == head);
            match fault.unwrap().1 {
                Fault::One | Fault::Rest => {}
                Fault::Call => faults.after(usize::MAX),
                Fault::Stop => {
                    faults.after(usize::MAX);
                    chain.start();
                }
            }
        }
        chain.assert_true(&format!("{about}, {step:?}"));
    };
    for step in steps {
        match *step {
            Step::Block(branch) => drop(chain.block(branch, true)),
            Step::Missed(branch) => chain.block(branch, false).unwrap(),
            Step::Back(height) => {
                chain.back_to(height);
                let _ = chain.work(|archive| archive.on_blocks_taken_back(height));
            }
            Step::BackMissed(height) => chain.back_to(height),
            Step::Branch(branch, blocks) => {
                let blocks: Vec<_> = (0..blocks).map(|_| chain.applied(branch)).collect();
                for (height, written) in &blocks {
                    let _ = chain.tell(*height, written);
                    look(&mut chain, step);
                }
            }
            Step::Start => chain.start(),
            Step::Prune(floor) => drop(chain.work(|archive| archive.prune_below(floor))),
            Step::Forgotten(height) => chain.undo.delete(height).unwrap(),
        }
        if !matches!(step, Step::Missed(_) | Step::BackMissed(_) | Step::Forgotten(_)) {
            look(&mut chain, step);
        }
    }
    faults.after(usize::MAX);
    let operations = faults.done.load(SeqCst);
    let _ = chain.block(b'c', true);
    assert!(!chain.is_closed(), "{about}: the next block opens it");
    chain.assert_true(&format!("{about}, the last block"));
    (chain, operations, had_nothing)
}

/// Every operation of the archive fails in turn: alone, with all after it, with a new start,
/// and to the end. Whatever it then tells is true, the next good block opens it, and it has
/// all that an archive has which never failed.
#[test]
fn whatever_fails_the_archive_tells_nothing_that_was_not_so() {
    use Step::*;
    let (a, b) = (b'a', b'b');
    let ways: &[&[Step]] = &[
        // The first blocks, from the beginning and later, with a branch from there.
        &[Block(a), Block(a), Block(a)],
        &[Missed(a), Block(a), Start, Back(1), Block(b), Block(b)],
        &[Missed(a), Block(a), BackMissed(1), Missed(b), Missed(b), Start, Block(b)],
        &[Missed(a), Block(a), Back(0), Block(b), Block(b)],
        // Blocks it was not told of, and then more, or a branch from below, among or above
        // them, with and without a start in between.
        &[Block(a), Missed(a), Missed(a), Block(a), Block(a)],
        &[Block(a), Missed(a), Missed(a), Start, Block(a), Start, Block(a)],
        &[Block(a), Missed(a), Block(a), Back(1), Block(b), Block(b), Block(b)],
        &[Block(a), Missed(a), Block(a), BackMissed(1), Start, Block(b), Block(b)],
        &[Block(a), Missed(a), Missed(a), Start, Back(2), Start, Block(b), Block(b)],
        &[Block(a), Missed(a), Missed(a), Block(a), Back(2), Branch(b, 4)],
        &[Block(a), Missed(a), Missed(a), Missed(a), Back(3), Branch(b, 3), Block(b)],
        // The last block of the branch takes away what the one it was not told of has written.
        &[Block(a), Missed(a), Missed(a), Back(2), Branch(b, 2)],
        // A branch it was not told of, shorter, as long and longer.
        &[Block(a), Block(a), Block(a), Block(a), BackMissed(2), Missed(b), Start, Block(b)],
        &[Block(a), Block(a), Block(a), Block(a), BackMissed(1), Missed(b), Missed(b), Missed(b), Start, Block(b)],
        &[Block(a), Block(a), Block(a), BackMissed(1), Missed(b), Missed(b), Missed(b), Block(b)],
        &[Block(a), Block(a), Block(a), BackMissed(1), Start, Start, Block(b)],
        // Back and forth.
        &[Block(a), Block(a), Block(a), Back(1), Branch(b, 3), Back(1), Branch(a, 2), Block(a)],
        // Old blocks are let go.
        &[Block(a), Block(a), Block(a), Block(a), Block(a), Block(a), Prune(3), Block(a), Start, Block(a), Block(a), Back(7), Block(b)],
        &[Block(a), Block(a), Block(a), Block(a), Prune(3), Missed(a), Missed(a), Block(a), Back(4), Branch(b, 4), Prune(4), Block(b)],
        // Without undo records it begins anew.
        &[Block(a), Block(a), Missed(a), Missed(a), Forgotten(3), Block(a), Start, Block(a)],
        &[Block(a), Block(a), Missed(a), Forgotten(3), Start, Back(3), Block(a), Back(4), Block(b)],
    ];
    let mut wrong = Vec::new();
    let mut runs = 0;
    for way in ways {
        let about = format!("{way:?}");
        // It begins anew by itself then, below the first block or without a record.
        let anew = way.iter().any(|step| matches!(step, Forgotten(_) | Back(0)));
        let mut attempt = |fault: Option<(usize, Fault)>, clean: Option<&(Chain, usize, bool)>| {
            let about = format!("{about}, {fault:?}");
            runs += 1;
            let done = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let done = run(way, fault, &about);
                if let Some((clean, ..)) = clean {
                    let of = |chain: &Chain| chain.archive.reader().coverage().unwrap().unwrap();
                    assert!(anew || done.0.resets() == 0 || done.2, "{about}: history is lost");
                    assert!(anew || of(&done.0).0 <= of(clean).0 || done.2, "{about}: history is lost, {:?}", of(&done.0));
                }
                done
            }));
            done.map_err(|e| wrong.push(e.downcast_ref::<String>().cloned().unwrap_or(about))).ok()
        };
        let Some(clean) = attempt(None, None) else { continue };
        for operation in 0..clean.1 {
            for fault in [Fault::One, Fault::Call, Fault::Stop, Fault::Rest] {
                attempt(Some((operation, fault)), Some(&clean));
            }
        }
    }
    assert!(wrong.is_empty(), "{} of {runs}:\n{}", wrong.len(), wrong.join("\n"));
    assert!(runs > 2000, "{runs}");
}

/// Wherever the archive stops, the disk has some of the blocks whole and nothing of the
/// others: what an archive has that was told of so many, one by one. The next start or block
/// would mend it, so it is looked at at once.
#[test]
fn a_block_is_on_the_disk_whole_or_not_at_all() {
    // Without the records for taking back, whose rows are in another order after a gap.
    let disk = |chain: &Chain| -> Vec<_> {
        let rows = chain.rows.rows.scan_all().unwrap();
        rows.into_iter().filter(|(key, _)| !key.starts_with(b"\0keys_at/")).collect()
    };
    let mut chain = Chain::new();
    let mut after = vec![disk(&chain)];
    for _ in 1..=5 {
        chain.block(b'a', true).unwrap();
        after.push(disk(&chain));
    }
    // The first block of all, the next one, and one after a gap of three.
    for (told, missed) in [(0, 0), (1, 0), (1, 3)] {
        let mut stopped = std::collections::BTreeSet::new();
        for steps in 0.. {
            let mut chain = Chain::new();
            for _ in 0..told {
                chain.block(b'a', true).unwrap();
            }
            for _ in 0..missed {
                chain.block(b'a', false).unwrap();
            }
            chain.rows.faults.after(steps);
            let done = chain.block(b'a', true).is_ok();
            let there = disk(&chain);
            let blocks = after.iter().position(|after| *after == there);
            let blocks = blocks.unwrap_or_else(|| panic!("{told} and {missed}, {steps} steps: a block in part"));
            assert!((told..=told + missed + 1).contains(&blocks), "{told} and {missed}, {steps} steps: {blocks}");
            stopped.insert(blocks);
            if done {
                break;
            }
        }
        assert_eq!(stopped.len(), missed + 2, "{told} and {missed}: it stops after each of them");
    }
}

/// Whoever comes while blocks are taken back or a gap is filled is told nothing: only the
/// next block goes into an open archive.
#[test]
fn nothing_is_read_while_the_archive_is_put_in_order() {
    let mut chain = Chain::new();
    let faults = chain.rows.faults.clone();
    *faults.reader.lock().unwrap() = Some(chain.archive.reader());
    let read = || faults.read.swap(0, SeqCst);
    assert!(chain.is_closed(), "it has been compared with nothing yet");
    chain.block(b'a', true).unwrap();
    assert_eq!(read(), 0);
    chain.block(b'a', true).unwrap();
    assert_eq!(read(), 1, "the ordinary way");
    chain.block(b'a', false).unwrap();
    chain.block(b'a', true).unwrap();
    assert_eq!(read(), 0, "a gap");
    chain.back_to(2);
    chain.work(|archive| archive.on_blocks_taken_back(2)).unwrap();
    assert_eq!(read(), 0, "a branch");
    let (height, _) = chain.applied(b'a');
    chain.work(|archive| archive.on_block_applied(height, None)).unwrap();
    assert_eq!(read(), 0, "a new beginning");
}

/// Old blocks are let go while the archive begins anew: it does not then begin where its rows
/// are gone.
#[test]
fn where_the_archive_begins_is_moved_by_one_at_a_time() {
    let mut chain = Chain::new();
    for _ in 1..=6 {
        chain.block(b'a', true).unwrap();
    }
    chain.applied(b'a');
    let archive = Arc::new(ArchiveWriter::new(chain.rows.clone(), Some(chain.undo.clone()), chain.state.clone()));
    let (other, (ended, end)) = (archive.clone(), std::sync::mpsc::channel());
    let beside = move || {
        std::thread::spawn(move || ended.send(other.on_block_applied(7, None)).unwrap());
        // Either it waits until this is done, or it is done long before.
        std::thread::sleep(std::time::Duration::from_millis(200));
    };
    *chain.rows.faults.beside.lock().unwrap() = Some(Box::new(beside));
    archive.prune_below(3).unwrap();
    end.recv().unwrap().unwrap();
    assert_eq!(archive.coverage().unwrap(), Some((7, 7)));
}

/// The branch of `a` is taken back and the archive fails at each of its own steps in turn,
/// for one block more each time. Nothing is read from it until a block has made up for all.
#[test]
fn an_archive_that_could_not_follow_a_change_of_branch_is_closed_until_a_block_mends_it() {
    for (blocks, steps) in (0..=3).flat_map(|blocks| (0..=12).map(move |steps| (blocks, steps))) {
        let about = format!("{blocks} blocks fail after {steps} steps");
        let mut chain = Chain::new();
        for _ in 1..=4 {
            chain.block(b'a', true).unwrap();
        }
        chain.back_to(2);
        chain.rows.faults.after(0);
        assert!(chain.work(|archive| archive.on_blocks_taken_back(2)).is_err());
        for _ in 0..blocks {
            chain.rows.faults.after(steps);
            let failed = chain.block(b'b', true).is_err();
            chain.rows.faults.after(usize::MAX);
            assert!(failed || steps > 9, "{about}");
            assert_eq!(chain.is_closed(), failed, "{about}");
        }
        chain.rows.faults.after(usize::MAX);
        assert!(blocks > 0 || chain.is_closed(), "{about}");
        chain.block(b'b', true).unwrap();
        chain.assert_whole(&about);
    }
}

/// What the archive has when the node stops is measured by the chain the node starts with.
#[test]
fn an_archive_is_brought_to_the_chain_at_the_start() {
    let with = |archived: usize| {
        let mut chain = Chain::new();
        for _ in 0..archived {
            chain.block(b'a', true).unwrap();
        }
        chain
    };
    // It has what the chain has.
    let mut chain = with(3);
    chain.start();
    chain.assert_whole("the same");
    // The last blocks have left the state, and the node has stopped before the archive knew.
    chain.back_to(1);
    chain.start();
    chain.assert_whole("taken back");
    chain.block(b'b', true).unwrap();
    chain.assert_whole("taken back, and another");
    // It misses the last blocks.
    chain.block(b'b', false).unwrap();
    chain.start();
    assert!(chain.is_closed());
    chain.block(b'b', true).unwrap();
    chain.assert_whole("behind");
    // The chain has gone over to a branch that is shorter, as long or longer without it.
    for blocks in 1..=4 {
        let mut chain = with(4);
        chain.back_to(2);
        for _ in 0..blocks {
            chain.block(b'b', false).unwrap();
        }
        chain.start();
        assert!(chain.is_closed(), "{blocks}");
        chain.block(b'c', true).unwrap();
        chain.assert_whole(&format!("another branch, {blocks}"));
    }
}

/// Without undo records the archive begins anew. When that breaks off half way, the rest of
/// the old rows is no history: the next block goes on with it first.
#[test]
fn a_new_beginning_that_broke_off_half_way_is_ended_by_the_next_block() {
    let mut broken_off = 0;
    for steps in 0..=20 {
        let mut chain = Chain::new();
        for _ in 1..=3 {
            chain.block(b'a', true).unwrap();
        }
        chain.block(b'a', false).unwrap();
        chain.undo.delete(4).unwrap();
        chain.rows.faults.after(steps);
        let failed = chain.block(b'a', true).is_err();
        chain.rows.faults.after(usize::MAX);
        broken_off += usize::from(chain.rows.get(b"\0wiping").unwrap().is_some());
        assert_eq!(chain.is_closed(), failed, "{steps}");
        chain.block(b'a', true).unwrap();
        assert!(!chain.is_closed());
        let reader = chain.archive.reader();
        // Block 5 fails before it has begun anew, or later.
        let (base, head) = reader.coverage().unwrap().unwrap();
        assert!([4, 5].contains(&base) && head == 6, "{steps}: {base} to {head}");
        for height in base..=head {
            let ticket = chain.ticket(height);
            let value = ticket.once(|| ticket.value_at(S, b"k").unwrap()).unwrap();
            assert_eq!(value, AtHeight::Value(vec![b'a', height as u8]), "{steps}, {height}");
        }
        // Nothing of before the new beginning is left, and nobody has to end it once more.
        let ticket = chain.ticket(base);
        assert_eq!(ticket.once(|| ticket.version_at(S, b"k", 3).unwrap()).unwrap(), None, "{steps}");
        assert!(chain.rows.get(b"\0wiping").unwrap().is_none(), "{steps}");
    }
    assert!(broken_off > 2, "{broken_off}");
}

/// A reading that is lost has no answer, and those who read in it are not told of a broken store,
/// for which many panic: there is nothing for them. Outside of a reading nothing is told at all.
#[test]
fn a_lost_reading_tells_nothing_and_has_no_answer() {
    let mut chain = Chain::new();
    for _ in 1..=4 {
        chain.block(b'a', true).unwrap();
    }
    let who = tron_crypto::address::Address::from_raw([0x41; 21]);
    let ticket = chain.ticket(2);
    let view = Arc::new(ticket.over(S, chain.live(S).clone()));
    let rewards = tron_chainbase::DelegationStore::new(Arc::new(ticket.over(UndoStoreId::Delegation, mem())));
    let settings = tron_chainbase::DynamicPropertiesStore::new(Arc::new(ticket.over(P, chain.live(P).clone())));
    assert!(view.get(b"k").is_err() && view.scan_from(&[], 9).is_err(), "nobody reads");
    let mut readings = 0;
    let read = ticket.read(|| {
        readings += 1;
        assert_eq!(view.get(b"k").unwrap(), Some(vec![b'a', 2]));
        assert_eq!(settings.latest_block_header_number(), Some(2));
        chain.archive.prune_below(readings).unwrap();
        if readings < 3 {
            assert_eq!((view.get(b"k").unwrap(), view.get(b"never written").unwrap()), (None, None));
            assert!(view.scan_from(&[], 9).unwrap().is_empty() && view.scan_prefix(b"k").unwrap().is_empty());
            assert_eq!((rewards.get_begin_cycle(&who), rewards.get_reward(1, &who)), (0, 0));
            assert_eq!(settings.latest_block_header_number(), None);
        }
        view.get(b"k").unwrap()
    });
    assert!(matches!(read, Err(tron_index::IndexError::OutOfCoverage { height: 2, base: 3, .. })) || readings == 3, "{read:?}");
    assert!(view.get(b"k").is_err(), "it is over");
}

/// Blocks do not make a long reading begin again: each of its reads is of the state after its
/// own block, before and after others have written the row.
#[test]
fn a_long_reading_goes_on_while_blocks_are_applied() {
    let mut chain = Chain::new();
    for _ in 1..=3 {
        chain.block(b'a', true).unwrap();
    }
    let quiet = |chain: &Chain| chain.live(S).put(b"quiet", b"as ever").unwrap();
    quiet(&chain);
    let mut was = chain.live(S).scan_all().unwrap();
    was.sort();
    let ticket = chain.ticket(3);
    let view = ticket.over(S, chain.live(S).clone());
    let mut readings = 0;
    let read = ticket.read(|| {
        readings += 1;
        for _ in 0..20 {
            assert_eq!(view.get(b"quiet").unwrap().unwrap(), b"as ever");
            assert_eq!(view.get(b"k").unwrap().unwrap(), [b'a', 3]);
            assert_eq!(view.scan_from(&[], 99).unwrap(), was);
            let (height, written) = chain.undo.clone().changing(|| Ok::<_, ()>(chain.applied(b'a'))).unwrap();
            chain.tell(height, &written).unwrap();
        }
    });
    assert!(read.is_ok() && readings == 1, "{read:?} after {readings}");
    // Half a block is in the state, and nobody tells the archive: nothing is read of it.
    let ticket = chain.archive.reader().with_wait(std::time::Duration::ZERO).ticket(3, Some(chain.undo.changes().clone()));
    let view = ticket.over(S, chain.live(S).clone());
    chain.undo.clone().changing(|| Ok::<_, ()>(assert!(ticket.read(|| view.get(b"quiet")).is_err()))).unwrap();
    assert_eq!(ticket.read(|| view.get(b"quiet").unwrap()).unwrap().unwrap(), b"as ever");
    chain.undo.clone().changing(|| Ok::<_, ()>(chain.applied(b'a'))).unwrap();
    assert!(ticket.read(|| view.get(b"quiet")).is_err(), "the state is a block further");
    // Nor by one who cannot tell of changes.
    let ticket = chain.archive.reader().ticket(3, None);
    let view = ticket.over(S, chain.live(S).clone());
    assert!(ticket.read(|| view.get(b"k")).is_ok() && ticket.read(|| view.get(b"quiet")).is_err());
}
