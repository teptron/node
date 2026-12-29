//! The firehose writer — appends one durable log entry per applied
//! block for external sinks.
//!
//! Entries are **store-derivable by construction**: an `APPLY` entry
//! is a function of `(block, TransactionRet, native-balance capture)`, which the
//! node persists — so any gap between the log and the chain (crash
//! tail, node ran with the firehose off) is repaired by re-deriving
//! the missing entries from `BlockStore` + `TransactionRetStore`. Legacy or missing
//! balance capture is explicitly incomplete, never an empty complete write-set.
//! Chain unwinds (reorgs, or the log being *ahead* of consensus after
//! a power loss) become explicit `UNWIND` entries; consumers must
//! handle them anyway, so crash recovery and reorgs share one
//! protocol. This is why the log needs **no** CheckPointV2 cursor
//! binding: it can neither lose blocks (store repair) nor claim a
//! block that didn't commit (startup unwind), and external consumers
//! get exactly-once semantics by persisting their cursor
//! transactionally with their own writes (see `docs/firehose.md`).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message as _;
use tron_chainbase::{
    results_of_block, BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, StoreError,
    TransactionRetStore, UndoStoreId,
};
use tron_grpc::firehose_proto as fh;
use tron_index::{FirehoseLogWriter, FirehoseTailHandle, IndexError};
use tron_proto::{Block, TransactionInfo, TransactionRet};
use tron_types::BlockId;

/// Blocks between WAL fsyncs while catching up; recent (near-tip)
/// blocks fsync every entry — at one block per ~3s that is cheap, and
/// it minimizes the repair window for live consumers.
const SYNC_EVERY: u32 = 16;
const RECENT_MS: i64 = 5 * 60 * 1000;
/// Max store-derived gap-repair heights processed in a single
/// `on_block_applied` call. A gap larger than this is repaired
/// incrementally across successive applies so a huge gap (firehose
/// re-enabled after a long off period, or a snapshot swap to a much
/// higher head) can't re-derive hundreds of thousands of heights
/// synchronously under the writer lock and stall block apply. The chain
/// advances one block per apply while a repair pass closes this many, so
/// the window converges.
const GAP_REPAIR_MAX: i64 = 512;
/// After so many blocks in a row that the log could not take, a minute near the tip, readers and the
/// operator are told of it.
const STUCK_AFTER: u32 = 20;

/// Adjacent to the height's receipt, in the same WAL/durability barrier.
/// History pruning removes both rows under the same ACK-gated floor.
pub(crate) fn balance_key(height: i64) -> Vec<u8> {
    let mut key = height.to_be_bytes().to_vec();
    key.push(b'B');
    key
}

/// Derive only native liquid balances from the FINAL committed account writes.
/// Capture collapses intra-block rewrites, including reverted VM frames.
pub(crate) fn capture_balances(
    block_id: &BlockId,
    deltas: Option<&[tron_executor::CapturedDelta]>,
) -> Result<fh::BlockApplied, IndexError> {
    let mut event = fh::BlockApplied {
        block_id: block_id.as_bytes().to_vec(),
        ..Default::default()
    };
    let Some(deltas) = deltas else {
        return Ok(event);
    };
    let mut rows = std::collections::BTreeMap::new();
    for d in deltas.iter().filter(|d| d.store == UndoStoreId::Accounts) {
        if d.key.len() != 21 || d.key[0] != 0x41 {
            return Err(IndexError::Corrupt("invalid TRX account key".into()));
        }
        let balance = |bytes: Option<&[u8]>| -> Result<i64, IndexError> {
            let Some(bytes) = bytes else { return Ok(0) };
            let account = tron_proto::decode_lenient::<tron_proto::Account>(bytes)
                .map_err(|e| IndexError::Corrupt(format!("TRX account decode: {e}")))?;
            // Account.balance is signed int64 on the canonical chain. Historical
            // negative accounts exist; capture the raw value without clamping.
            if account.address != d.key {
                return Err(IndexError::Corrupt("invalid TRX account image".into()));
            }
            Ok(account.balance)
        };
        let before = balance(d.before.as_deref())?;
        let after = balance(d.after.as_deref())?;
        if rows.insert(d.key.clone(), (before, after)).is_some() {
            return Err(IndexError::Corrupt("duplicate captured TRX account".into()));
        }
    }
    event.trx_balance_changes = rows
        .into_iter()
        .filter(|(_, (before, after))| before != after)
        .map(
            |(address, (balance_before, balance_after))| fh::TrxBalanceChange {
                address,
                balance_before,
                balance_after,
            },
        )
        .collect();
    event.trx_balances_complete = true;
    Ok(event)
}

/// The balances stored for the height of `apply` are its own if they name its block.
fn take_balances(apply: &mut fh::BlockApplied, stored: fh::BlockApplied) {
    if stored.block_id == apply.block_id {
        apply.trx_balance_changes = stored.trx_balance_changes;
        apply.trx_balances_complete = stored.trx_balances_complete;
    }
}

#[derive(Debug, Default)]
pub struct FirehoseCounters {
    pub entries: AtomicU64,
    pub unwinds: AtomicU64,
    pub gap_repaired_blocks: AtomicU64,
}

pub struct FirehoseWriter {
    inner: Mutex<Inner>,
    blocks: Arc<dyn KvBackend>,
    block_index: Arc<dyn KvBackend>,
    txret: Arc<dyn KvBackend>,
    dyn_props: Arc<dyn KvBackend>,
    counters: Arc<FirehoseCounters>,
    final_to_tell: crate::storage::FinalToTell,
}

struct Inner {
    log: FirehoseLogWriter,
    /// Height of the newest entry (`-1` = empty log).
    head_height: i64,
    blocks_since_sync: u32,
    /// Height → block id of the entries the log holds ABOVE the chain head it
    /// was opened against, when both are the same chain (the state was put
    /// back to an earlier block of it, e.g. from a snapshot). A block applied
    /// again with the id recorded here is already in the log and is not
    /// appended a second time. Empty in ordinary operation.
    ahead: std::collections::BTreeMap<i64, Vec<u8>>,
    /// The highest height the log has told to be final. Consumers act on that for good, so no
    /// `UNWIND` goes below it, however far the chain itself was put back.
    told_final: i64,
    /// Why nothing more is written: the chain has another block at or below that height. A later
    /// block of it would hide that, for the log goes back only to the block before.
    ended: Option<String>,
    /// Something was begun and has not succeeded, so what is known here of the log, and that the log
    /// follows the chain, need not be true. Before the next entry both are looked up anew, as at an
    /// open: a later block would hide what is missing below it.
    unsettled: bool,
    /// The last block, if nothing but its entry was written since the one before it.
    last: Option<BlockId>,
    /// Set when a log without entries is asked for its first block.
    begin: Option<Begin>,
    /// See [`Stand`].
    unnamed: Unnamed,
    /// How often in a row the log could not be written or put in order. Only an entry on the disk, or
    /// a block that needs none, sets it back.
    failed: u32,
}

/// Where a new log begins. If a write fails before anything of it is on the disk nothing is left of it,
/// and the blocks from here on are missing.
#[derive(Clone, Copy)]
struct Begin {
    /// The lowest height it was asked for.
    height: i64,
    /// The number of its first entry.
    seq: u64,
}

/// How a log and the chain stand to each other.
struct Stand {
    /// See [`Inner`] for these three.
    head_height: i64,
    ahead: std::collections::BTreeMap<i64, Vec<u8>>,
    told_final: i64,
    /// The last block in common, if the log has other ones above it.
    back_to: Option<i64>,
    /// Blocks of the chain that its index does not name any more. The log can miss some of them.
    unnamed: Unnamed,
}

/// Why that cannot be said.
enum Apart {
    /// It could not be read, now.
    Unknown(IndexError),
    /// The log is of another chain: it would have to go back to `to` or below.
    OtherChain { to: i64, why: String },
}

impl From<IndexError> for Apart {
    fn from(e: IndexError) -> Self {
        Self::Unknown(e)
    }
}

/// What the log says from some height upward (see [`logged_chain_from`]).
#[derive(Default)]
struct Logged {
    /// Height → block id.
    chain: std::collections::BTreeMap<i64, Vec<u8>>,
    /// The same of blocks that have no entry of their own, by what the entry above names as its
    /// parent: the one the log begins on, block 0 or a later one.
    below: std::collections::BTreeMap<i64, Vec<u8>>,
    /// The highest height that consumers were told to be final, by the whole log.
    told_final: i64,
    /// The lowest block that was ever in the log, if all of it was read and nothing of it is gone:
    /// the entries are counted from 1, and a file has the number of its first one for a name.
    lowest_ever: Option<i64>,
}

impl Logged {
    /// The block consumers have at `height`, if the log says which.
    fn at(&self, height: i64) -> Option<&Vec<u8>> {
        self.chain.get(&height).or_else(|| self.below.get(&height))
    }
}

/// What was `read` of the block `id`, if it is kept: what lies there says itself that it is that block.
/// The id is of the bytes of the header as they came, also of the fields that are not known.
fn kept_block<T>(
    id: &BlockId,
    read: Result<T, StoreError>,
    block: impl Fn(&T) -> &Block,
) -> Result<Option<T>, IndexError> {
    let kept = match read {
        Ok(kept) => kept,
        Err(StoreError::NotFound) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    match tron_types::block_id_from_block(block(&kept)) {
        Ok(is) if is == *id => Ok(Some(kept)),
        is => Err(IndexError::Corrupt(format!("firehose: another block is kept as {id}: {is:?}"))),
    }
}

/// The block before `id`, if `id` is kept.
fn block_before(blocks: &BlockStore, id: &BlockId) -> Result<Option<BlockId>, IndexError> {
    let Some(block) = kept_block(id, blocks.get(id), |block| block)? else { return Ok(None) };
    let parent = block.block_header.and_then(|header| header.raw_data).map(|raw| raw.parent_hash);
    let Some(parent) = parent.and_then(|id| <[u8; 32]>::try_from(id).ok()) else { return Ok(None) };
    let parent = BlockId::from_raw(parent);
    if id.num().checked_sub(1) != Some(parent.num()) {
        return Err(IndexError::Corrupt(format!("firehose: the block before {} has the height {}", id.num(), parent.num())));
    }
    Ok(Some(parent))
}

/// How far the log may be from the chain, in blocks. A legitimate power-loss rollback leaves it ahead
/// by at most the fsync window plus a reorg (tens of blocks).
const MAX_PLAUSIBLE_ROLLBACK: i64 = 10_000;

/// Blocks that the index does not name, though it names a later one: history gives the names up from
/// below. Each block tells the one before it, as far down as they are kept.
#[derive(Default)]
struct Unnamed {
    /// Height → block id.
    found: std::collections::BTreeMap<i64, BlockId>,
    /// The gaps that were gone down already: the named block above one → the lowest height
    /// that it has told, or cannot tell.
    gone_down: std::collections::BTreeMap<i64, i64>,
}

impl Unnamed {
    /// The block at `height`, which has no name, if the ones above it lead down to it. What is on the
    /// way is kept, down to `down_to` or to the next name. A gap says nothing of another one.
    fn at(
        &mut self,
        index: &BlockIndexStore,
        blocks: &BlockStore,
        height: i64,
        down_to: i64,
    ) -> Result<Option<BlockId>, IndexError> {
        if let Some(id) = self.found.get(&height) {
            return Ok(Some(*id));
        }
        if self.gone_down.range(height + 1..).next().is_some_and(|(_, lowest)| *lowest <= height) {
            return Ok(None);
        }
        let Some(first) = index.first_from(height + 1)? else { return Ok(None) };
        let mut last = Some(index.get(first)?);
        let bound = down_to.min(height);
        let (mut below, mut told_from) = (first, bound);
        while below > bound {
            below -= 1;
            // From `height` up none has a name. Below it the next name ends the gap, also where the
            // blocks have ended before.
            if below < height {
                match index.get(below) {
                    Ok(_) => {
                        told_from = below + 1;
                        break;
                    }
                    Err(StoreError::NotFound) => {}
                    Err(e) => return Err(e.into()),
                }
            }
            let Some(id) = last else { continue };
            if first - below > MAX_PLAUSIBLE_ROLLBACK {
                return Err(IndexError::Corrupt(format!(
                    "firehose: more than {MAX_PLAUSIBLE_ROLLBACK} blocks below {first} have no name"
                )));
            }
            last = block_before(blocks, &id)?;
            match last {
                Some(id) => drop(self.found.insert(below, id)),
                None => below = below.min(height),
            }
        }
        self.gone_down.insert(first, told_from);
        Ok(self.found.get(&height).copied())
    }
}

/// The chain's block at `height`, whose last block is `head`: by its name, or by the blocks above it.
/// History gives names up from below, and none from the final height or the last block on. There it is
/// a fault that one is missing, and the blocks above can still go. `None` if it cannot be told.
fn block_of_chain(
    index: &BlockIndexStore,
    blocks: &BlockStore,
    props: &DynamicPropertiesStore,
    head: i64,
    unnamed: &mut Unnamed,
    height: i64,
    down_to: i64,
) -> Result<Option<BlockId>, IndexError> {
    match index.get(height) {
        Ok(id) => return Ok(Some(id)),
        Err(StoreError::NotFound) => {}
        Err(e) => return Err(e.into()),
    }
    if height > 0 {
        let final_num = crate::storage::final_height(props).map_err(|e| IndexError::Corrupt(format!("firehose: {e}")))?;
        if height >= final_num.min(head) {
            return Err(IndexError::Corrupt(format!("firehose: block {height} of the chain has no name")));
        }
    }
    unnamed.at(index, blocks, height, down_to)
}

/// What a consumer that has read the whole log holds from `floor` upward:
/// height → block id, after every `UNWIND` and re-`APPLY` in the log has taken
/// effect. Reads whole segments from the newest back to the one that reaches
/// `floor`, and further back while an older one could have told a higher block to
/// be final: no entry tells one above its own.
fn logged_chain_from(reader: &tron_index::FirehoseLogReader, floor: i64) -> Result<Logged, IndexError> {
    let (mut told_final, mut lowest) = (0, i64::MAX);
    // Per segment, newest first: (height, Some((id, parent))) for an APPLY,
    // (to_height, None) for an UNWIND.
    let mut newest_first: Vec<Vec<(i64, Option<(Vec<u8>, Vec<u8>)>)>> = Vec::new();
    let mut reaches_floor = false;
    let mut from_the_first = false;
    for first_seq in reader.segment_starts()?.into_iter().rev() {
        let mut events = Vec::new();
        let mut bad = None;
        reader.scan_segment(first_seq, |_, payload| match fh::Entry::decode(payload) {
            Ok(entry) => match entry.event {
                Some(fh::entry::Event::Apply(a)) => {
                    reaches_floor |= a.height <= floor;
                    // An earlier build could tell a height above the block, for blocks it filled
                    // in later. Whoever has read it has the blocks up to this one final by it.
                    told_final = told_final.max(a.solidified_height.min(a.height));
                    lowest = lowest.min(a.height);
                    events.push((a.height, Some((a.block_id, a.parent_id))));
                }
                Some(fh::entry::Event::Unwind(u)) => events.push((u.to_height, None)),
                None => {}
            },
            Err(e) => bad = Some(e.to_string()),
        })?;
        if let Some(e) = bad {
            return Err(IndexError::Corrupt(format!("firehose entry undecodable: {e}")));
        }
        newest_first.push(events);
        from_the_first = first_seq == 1;
        if reaches_floor && told_final >= lowest.saturating_sub(1) {
            break;
        }
    }
    let mut chain = std::collections::BTreeMap::new();
    let mut below = std::collections::BTreeMap::new();
    for (height, block) in newest_first.into_iter().rev().flatten() {
        match block {
            Some((id, parent)) => {
                chain.split_off(&height);
                below.split_off(&height);
                if !chain.contains_key(&(height - 1)) && parent.len() == 32 {
                    below.insert(height - 1, parent);
                }
                chain.insert(height, id);
            }
            None => {
                chain.split_off(&(height + 1));
                below.split_off(&(height + 1));
            }
        }
    }
    chain.retain(|height, _| *height >= floor);
    below.retain(|height, _| *height >= floor);
    let lowest_ever = (from_the_first && lowest != i64::MAX).then_some(lowest);
    Ok(Logged { chain, below, told_final, lowest_ever })
}

impl FirehoseWriter {
    /// Open the log under `dir` and reconcile it against consensus:
    /// a log *ahead* of the recovered chain head gets an immediate
    /// `UNWIND` so consumers can never hold blocks the chain lost.
    pub fn open(
        dir: impl Into<std::path::PathBuf>,
        retain_bytes: u64,
        blocks: Arc<dyn KvBackend>,
        block_index: Arc<dyn KvBackend>,
        txret: Arc<dyn KvBackend>,
        dyn_props: Arc<dyn KvBackend>,
    ) -> Result<Self, IndexError> {
        let mut log = FirehoseLogWriter::open(dir, retain_bytes)?;
        let unreadable = |e: crate::storage::StorageError| IndexError::Corrupt(format!("firehose: {e}"));
        let consensus_head =
            crate::storage::head_height(&DynamicPropertiesStore::new(dyn_props.clone())).map_err(unreadable)?;
        let stand = Self::stand(&log, &blocks, &block_index, &dyn_props, consensus_head).map_err(|apart| match apart {
            Apart::Unknown(e) => e,
            Apart::OtherChain { why, .. } => IndexError::Corrupt(format!(
                "{why}. Refusing to auto-UNWIND, which would wipe consumer state; if the chain is right, move \
                 {:?} away and let every reader begin anew",
                log.dir()
            )),
        })?;
        let counters = Arc::new(FirehoseCounters::default());
        let mut head_height = stand.head_height;
        if let Some(to) = stand.back_to {
            tracing::warn!(
                log_head = head_height,
                ?consensus_head,
                unwind_to = to,
                "firehose: reconciling log to consensus — emitting UNWIND (chain rolled back, \
                 or a reorg's entries were lost to a crash before fsync)"
            );
            let seq = log.next_seq();
            let entry = fh::Entry {
                seq,
                event: Some(fh::entry::Event::Unwind(fh::Unwind { to_height: to })),
            };
            log.append(&entry.encode_to_vec())?;
            log.sync()?;
            counters.unwinds.fetch_add(1, Ordering::Relaxed);
            head_height = to;
        }
        tracing::info!(head_height, ?consensus_head, "firehose: log open");
        Ok(Self {
            inner: Mutex::new(Inner {
                log,
                head_height,
                blocks_since_sync: 0,
                ahead: stand.ahead,
                told_final: stand.told_final,
                ended: None,
                unsettled: false,
                last: None,
                begin: None,
                unnamed: stand.unnamed,
                failed: 0,
            }),
            blocks,
            block_index,
            txret,
            dyn_props,
            counters,
            final_to_tell: Default::default(),
        })
    }

    /// How the log stands to the chain, whose last block is at `consensus_head_opt`. Everything is
    /// read anew, from the log and from the names of the blocks.
    fn stand(
        log: &FirehoseLogWriter,
        blocks: &Arc<dyn KvBackend>,
        block_index: &Arc<dyn KvBackend>,
        dyn_props: &Arc<dyn KvBackend>,
        consensus_head_opt: Option<i64>,
    ) -> Result<Stand, Apart> {
        let head_height = match log.reader().head()? {
            Some((_, payload)) => match fh::Entry::decode(payload.as_slice()) {
                Ok(e) => match e.event {
                    Some(fh::entry::Event::Apply(a)) => a.height,
                    Some(fh::entry::Event::Unwind(u)) => u.to_height,
                    None => -1,
                },
                Err(e) => {
                    return Err(IndexError::Corrupt(format!("firehose head entry undecodable: {e}")).into())
                }
            },
            None => -1,
        };
        let props = DynamicPropertiesStore::new(dyn_props.clone());
        let unreadable = |e: crate::storage::StorageError| IndexError::Corrupt(format!("firehose: {e}"));
        let consensus_head = consensus_head_opt.unwrap_or(0);

        // Reconcile the log against the recovered consensus chain. Two
        // independent conditions force an UNWIND; a height comparison alone
        // catches only the first:
        //   (1) the log is AHEAD of the recovered head — power loss rolled the
        //       chain back below what the log already emitted. Unwinding to
        //       the recovered head alone is not enough: the same crash may
        //       also have truncated a reorg's UNWIND + re-APPLY entries, so
        //       the log's record AT the recovered head height can itself be
        //       on an abandoned branch (and nothing later would retract it —
        //       the next apply extends the head, so neither the reorg path
        //       nor gap repair fires). Unwind to the last block in common; the
        //       dropped canonical blocks re-derive from the stores on the next apply.
        //   (2) the log head sits at (or below) the consensus head but on an
        //       ABANDONED branch: a tip reorg replaced block N, the executor
        //       committed N′ durably, but a crash landed before the log's
        //       UNWIND + APPLY(N′) were fsynced, so the torn tail was truncated
        //       and the log head is still old-branch APPLY(N). Heights match
        //       (both N), so (1) never fires and consumers would keep the
        //       orphaned block forever. Compare the block consumers have at the
        //       log's height, which an UNWIND at its end does not name itself, to the
        //       canonical id there; on a mismatch, or if the log does not say, unwind to the last
        //       provably-common height and let the canonical branch
        //       re-derive above it (via the store-derived gap repair on the
        //       next apply).
        //
        // The block in common is looked for from the last one down, by the same id in both. The
        // final height is no proof of one: the chain may have made another branch final since the
        // log ended, or a repair may have put it below, and a log may begin above it. If the log
        // and the chain part at or below what the log has told to be final, this is not its chain.
        //
        // A name that history has given up says nothing either way. The block is known from the
        // ones above it, and if they do not lead down to it nothing is written: the log is not
        // proven to be of this chain, and has not ended.
        //
        // Consumers delete what an UNWIND takes back. A final height that no chain
        // writes says nothing of how far it may go, and one far below the log (0
        // stands for a lost one after the start) would have them delete nearly all:
        // the log is not opened then. One above the recovered head is no fault: a
        // crash repair can take back more than was not final yet.
        //
        // Neither applies when the log is ahead of a chain head it AGREES
        // with: the block id it recorded at the head's height is the canonical
        // one. Block ids chain, so everything the log holds up to there is the
        // canonical chain, and what it holds above is this chain's own future
        // as it was before the state was put back (a snapshot of an earlier
        // block restored under the same log). Consumers already have those
        // blocks; they stay, and each is checked against the block the node
        // applies at that height again (`on_block_applied`). An entry that
        // turns out different is unwound then, as any reorg is.
        let names = BlockIndexStore::new(block_index.clone());
        let final_num = || crate::storage::final_height(&props).map_err(unreadable);
        let lowest_name = std::cell::Cell::new(0);
        let without_name = std::cell::RefCell::new(Unnamed::default());
        let kept = BlockStore::new(blocks.clone());
        let name_of = |height: i64| -> Result<Option<Vec<u8>>, IndexError> {
            let mut unnamed = without_name.borrow_mut();
            let id = block_of_chain(&names, &kept, &props, consensus_head, &mut unnamed, height, lowest_name.get())?;
            Ok(id.map(|id| id.as_bytes().to_vec()))
        };
        let mut ahead = std::collections::BTreeMap::new();
        let logged = match head_height {
            0.. => logged_chain_from(&log.reader(), head_height.min(consensus_head))?,
            _ => Logged::default(),
        };
        let (held, told_final) = (logged.at(head_height).cloned(), logged.told_final);
        let lowest = (head_height - MAX_PLAUSIBLE_ROLLBACK).max(0);
        lowest_name.set(told_final.max(lowest));
        // Everything the log ever had was taken back, and none of it was final: its readers have no
        // block of it. So there is none in which it could differ from the chain, and nothing to take
        // back, whatever the chain has done since.
        let holds_nothing = logged.lowest_ever.is_some_and(|lowest| head_height < lowest && told_final < lowest);
        let not_known = |height: i64| {
            let left = names.first_from(height + 1).ok().flatten().map_or("none".into(), |left| left.to_string());
            Apart::Unknown(IndexError::Corrupt(format!(
                "firehose: the log in {:?} ends at {head_height}, and which block the chain has at {height} cannot \
                 be told: its name is gone, and the lowest one above it that is left is {left}. Blocks would be \
                 missing in the log, and it may be of another branch, so nothing is written. Move that directory \
                 away with the node stopped, and history-pruning beside it if there is one, and let every reader \
                 begin anew",
                log.dir()
            )))
        };
        if head_height > consensus_head && consensus_head_opt.is_some() {
            let canonical = name_of(consensus_head)?;
            // The entry at the head's own height stays in the map: start-up
            // recovery hands the head block to the log once more.
            if canonical.is_some() && logged.at(consensus_head) == canonical.as_ref() {
                tracing::info!(
                    log_head = head_height,
                    consensus_head,
                    "firehose: the log is ahead of the chain head and agrees with it; \
                     keeping it, blocks applied again are checked against it"
                );
                ahead = logged.chain;
            }
        }
        let common_ground = |below: i64| -> Result<i64, Apart> {
            let refused = |why: String| {
                let why = format!("firehose: the log ends at {head_height} on another branch than the chain, and {why}");
                Err(Apart::OtherChain { to: below, why })
            };
            let final_num = final_num()?.min(below);
            if final_num < lowest {
                return Err(Apart::Unknown(IndexError::Corrupt(format!(
                    "firehose: the log ends at {head_height} on another branch than the chain, whose final \
                     height is {final_num}. Refusing to auto-UNWIND so far, which would wipe consumer state"
                ))));
            }
            // Nearly always it is above the final height, and so much of the log is read first.
            let down_to = told_final.max(lowest);
            let near = final_num.max(down_to);
            let mut logged = logged_chain_from(&log.reader(), near.min(below))?;
            let mut not_told = None;
            for to in (down_to..=below).rev() {
                if to == near - 1 {
                    logged = logged_chain_from(&log.reader(), down_to)?;
                }
                let Some(entry) = logged.at(to) else { continue };
                let name = name_of(to)?;
                if name.as_ref() == Some(entry) {
                    return Ok(to);
                }
                not_told = name.is_none().then_some(to);
            }
            if let Some(height) = not_told {
                return Err(not_known(height));
            }
            // All of a young log can be of the other branch. If none of its blocks was told to be
            // final, and it is known to have had no lower ones, its readers give up all of it. The
            // branch is followed down below the log to where it left the chain, for that is what
            // they are told without a failure. If its blocks are not kept, any height below the log
            // does: nobody has a block there from it.
            let first = logged.below.iter().chain(&logged.chain).min_by_key(|(height, _)| **height);
            let first = first.and_then(|(_, id)| <[u8; 32]>::try_from(&id[..]).ok()).map(BlockId::from_raw);
            if let (Some(mut id), true) = (first, logged.lowest_ever.is_some_and(|lowest| lowest > down_to)) {
                while id.num() as i64 > down_to {
                    let Some(before) = block_before(&kept, &id)? else { break };
                    id = before;
                    let height = id.num() as i64;
                    if height <= below && name_of(height)?.as_deref() == Some(&id.as_bytes()[..]) {
                        return Ok(height);
                    }
                }
                let to = below.min(id.num() as i64 - 1);
                if to >= down_to {
                    return Ok(to);
                }
            }
            match told_final > lowest {
                true => refused(format!("does not have the block {told_final} that was told to be final")),
                false => refused(format!("has no block in common with it from {lowest} on")),
            }
        };
        let reconcile_to = if !ahead.is_empty() {
            None
        } else if head_height > consensus_head {
            // Guard against a firehose directory that does not belong to this
            // data directory. No consensus head at all (a wiped/fresh state store), or an
            // implausibly large gap, instead means the firehose dir survived a
            // wiped/replaced data dir. UNWIND(consensus_head) here would tell
            // every consumer to DELETE all derived data (WHERE height >
            // consensus_head, i.e. > 0), so refuse to open and let the operator
            // remove the stale firehose dir intentionally.
            if consensus_head_opt.is_none() || head_height - consensus_head > MAX_PLAUSIBLE_ROLLBACK
            {
                return Err(Apart::OtherChain {
                    to: consensus_head,
                    why: format!(
                        "firehose log head {head_height} is implausibly far ahead of the consensus head \
                         {consensus_head} — the log does not match the database (wiped or replaced?)"
                    ),
                });
            }
            // Provably-common ground, not just the recovered head: the height
            // comparison cannot tell whether the log's entry at consensus_head
            // survived the fork.
            match holds_nothing {
                true => None,
                false => Some(common_ground(consensus_head)?),
            }
        } else if head_height >= 0 && !holds_nothing {
            match name_of(head_height)? {
                None => return Err(not_known(head_height)),
                canonical if held != canonical => Some(common_ground(head_height - 1)?),
                _ => None,
            }
        } else {
            None
        };

        Ok(Stand { head_height, ahead, told_final, back_to: reconcile_to, unnamed: without_name.into_inner() })
    }

    /// A log without entries begins with the block `next`, or where it was to begin already. It counts
    /// as one that has everything below that, so what is missing from there on is filled in.
    fn begins(inner: &mut Inner, next: i64) {
        let begin = match &mut inner.begin {
            Some(begin) => {
                begin.height = begin.height.min(next);
                *begin
            }
            None if inner.head_height < 0 => *inner.begin.insert(Begin { height: next, seq: inner.log.next_seq() }),
            None => return,
        };
        if inner.log.next_seq() == begin.seq {
            inner.head_height = begin.height - 1;
        }
    }

    /// Everything that changes the log goes through here. `chain_head` is the last block of the chain,
    /// and `next` the one it is about to write or, after it has gone back, the first that comes.
    /// Until all of `run` has succeeded the log is unsettled, and is settled before anything else.
    fn change(
        &self,
        chain_head: i64,
        next: i64,
        run: impl FnOnce(&mut Inner) -> Result<(), IndexError>,
    ) -> Result<(), IndexError> {
        let mut inner = self.inner.lock().expect("firehose poisoned");
        let inner = &mut *inner;
        inner.last = None;
        Self::goes_on(inner)?;
        // Kept also if the log cannot be settled now.
        Self::begins(inner, next);
        let settled = match std::mem::replace(&mut inner.unsettled, true) {
            true => self.settle(inner, chain_head),
            false => Ok(()),
        };
        let mut done = settled.and_then(|()| {
            Self::begins(inner, next);
            run(inner)
        });
        if done.is_ok() && inner.failed > 0 {
            // While catching up a block is not fsynced by itself, and proves nothing until then.
            done = inner.log.sync();
        }
        match &done {
            Ok(()) => {
                if inner.failed >= STUCK_AFTER {
                    tracing::info!(blocks = inner.failed, "firehose: the log can be written again and goes on");
                    inner.log.pause(None);
                }
                (inner.unsettled, inner.failed) = (false, 0);
            }
            Err(why) => Self::has_failed(inner, why),
        }
        done
    }

    fn has_failed(inner: &mut Inner, why: &IndexError) {
        if inner.ended.is_some() {
            return;
        }
        inner.failed = inner.failed.saturating_add(1);
        if inner.failed == STUCK_AFTER {
            Self::is_stuck(inner, why);
        }
    }

    /// Bring the log and what is known of it in order after something has failed, as an open does.
    fn settle(&self, inner: &mut Inner, chain_head: i64) -> Result<(), IndexError> {
        inner.log.cut_back()?;
        let stand = match Self::stand(&inner.log, &self.blocks, &self.block_index, &self.dyn_props, Some(chain_head)) {
            Ok(stand) => stand,
            Err(Apart::Unknown(e)) => return Err(e),
            Err(Apart::OtherChain { to, why }) => {
                self.end(inner, to, why);
                return Self::goes_on(inner);
            }
        };
        (inner.head_height, inner.ahead, inner.told_final) = (stand.head_height, stand.ahead, stand.told_final);
        inner.unnamed = stand.unnamed;
        if let Some(to) = stand.back_to {
            self.unwind(inner, to)?;
        }
        inner.log.sync()?;
        inner.blocks_since_sync = 0;
        Ok(())
    }

    /// The node goes on without the log for now, and tries with every block. That is told once.
    fn is_stuck(inner: &mut Inner, why: &IndexError) {
        tracing::error!(
            dir = ?inner.log.dir(), %why,
            "firehose: the log cannot be written; the node goes on without it and tries again with every block"
        );
        crate::critical_notifications::report(
            critical_notify::CriticalEvent::new(
                "node_firehose_log_stuck",
                "The TRON node cannot write its firehose log. It goes on without it and tries again with every \
                 block; the readers get no new blocks until then. See its log for the reason, and to the disk",
            )
            .fingerprint(why),
            false,
        );
        inner.log.pause(Some("the node cannot write its firehose log at the moment; go on later from where you are"));
    }

    /// Maintenance control only; the apply hook and its durability cadence are unchanged.
    pub fn manage_history(&self, control: Arc<tron_index::HistoryControl>) {
        self.inner
            .lock()
            .expect("firehose poisoned")
            .log
            .manage_history(control);
    }

    /// The block id the log holds at `height` above the chain head, when the
    /// log was kept ahead of a head it agrees with (see `open`).
    pub fn logged_ahead(&self, height: i64) -> Option<Vec<u8>> {
        self.inner
            .lock()
            .expect("firehose poisoned")
            .ahead
            .get(&height)
            .cloned()
    }

    pub fn prune_history_segment(&self, floor: i64) -> Result<bool, String> {
        let tail = self.tail_handle();
        let control = tail
            .history_control()
            .ok_or("history retention is not managed")?;
        if floor > control.floor() {
            return Err("unpublished history floor".into());
        }
        let mut decode_error = None;
        let cutoff = tail
            .reader()
            .oldest_closed_end_if(tail.durable_seq(), |payload| {
                match fh::Entry::decode(payload) {
                    Ok(e) => match e.event {
                        Some(fh::entry::Event::Apply(a)) => a.height < floor,
                        Some(fh::entry::Event::Unwind(u)) => u.to_height < floor,
                        None => false,
                    },
                    Err(e) => {
                        decode_error = Some(e.to_string());
                        false
                    }
                }
            })
            .map_err(|e| e.to_string())?;
        if let Some(e) = decode_error {
            return Err(e);
        }
        match cutoff {
            Some(seq) => self
                .inner
                .lock()
                .expect("firehose poisoned")
                .log
                .prune_oldest_before(seq)
                .map_err(|e| e.to_string()),
            None => Ok(false),
        }
    }

    pub fn counters(&self) -> Arc<FirehoseCounters> {
        self.counters.clone()
    }

    pub fn tail_handle(&self) -> FirehoseTailHandle {
        self.inner
            .lock()
            .expect("firehose poisoned")
            .log
            .tail_handle()
    }

    /// Nothing is written any more once the log has [`Inner::ended`].
    fn goes_on(inner: &Inner) -> Result<(), IndexError> {
        inner.ended.as_ref().map_or(Ok(()), |why| Err(IndexError::Corrupt(why.clone())))
    }

    /// The last block, `to` or lower, that the log has in common with the chain. What was kept ahead
    /// is compared for that, the rest of the log has followed the chain.
    fn in_common(&self, inner: &Inner, mut to: i64) -> Result<i64, IndexError> {
        while let Some(logged) = inner.ahead.get(&to) {
            // The chain has a block there. That none is named says nothing of which.
            let name = self.name_of(to)?;
            if &name.ok_or_else(|| IndexError::Corrupt(format!("firehose: block {to} of the chain has no name")))? == logged {
                break;
            }
            to -= 1;
        }
        Ok(to)
    }

    /// Why the log can't go back to `to`: it would take back what was told to be final.
    fn takes_final_back(inner: &Inner, to: i64) -> Option<String> {
        (inner.head_height > to && to < inner.told_final).then(|| {
            format!(
                "firehose: block {} was told to be final, and the chain goes back to {to}: \
                 this is not its log",
                inner.told_final
            )
        })
    }

    /// What is known of the log, once it is settled. That it could be settled does not show that it
    /// can be written: a full disk lets it be cut back and takes no entry.
    fn known(&self) -> Result<std::sync::MutexGuard<'_, Inner>, IndexError> {
        let mut inner = self.inner.lock().expect("firehose poisoned");
        Self::goes_on(&inner)?;
        if inner.unsettled {
            let settled = crate::storage::head_height(&DynamicPropertiesStore::new(self.dyn_props.clone()))
                .map_err(|e| IndexError::Corrupt(format!("firehose: {e}")))
                .and_then(|head| self.settle(&mut inner, head.unwrap_or(0)));
            if let Err(why) = settled {
                Self::has_failed(&mut inner, &why);
                return Err(why);
            }
            inner.unsettled = false;
        }
        Ok(inner)
    }

    /// Whether [`Self::align_assisted_head`] would go to `height`, asked before the state does.
    pub(crate) fn may_align(&self, height: i64) -> Result<(), IndexError> {
        let inner = self.known()?;
        let to = self.in_common(&inner, height)?;
        // Kept ahead of this very block, it stays as it is.
        if to == height && inner.ahead.contains_key(&height) {
            return Ok(());
        }
        Self::takes_final_back(&inner, to).map_or(Ok(()), |why| Err(IndexError::Corrupt(why)))
    }

    /// Whether [`Self::import_apply`] would take block `id` at `height`, asked before the state does.
    pub(crate) fn may_import(&self, height: i64, id: &[u8]) -> Result<(), IndexError> {
        let inner = self.known()?;
        if inner.ahead.get(&height).is_some_and(|logged| logged == id) {
            return Ok(());
        }
        let to = self.in_common(&inner, height - 1)?;
        Self::takes_final_back(&inner, to).map_or(Ok(()), |why| Err(IndexError::Corrupt(why)))
    }

    pub(crate) fn has_ended(&self) -> bool {
        self.inner.lock().expect("firehose poisoned").ended.is_some()
    }

    /// The node goes on without the log. Its operator is told now and not with every block, and its
    /// readers when they have read all of it.
    fn end(&self, inner: &mut Inner, to: i64, why: String) {
        tracing::error!(
            dir = ?inner.log.dir(), %why,
            "firehose: the log has ended and the node goes on without it; stop the node, move this \
             directory away and start it again, and let every reader begin anew"
        );
        crate::critical_notifications::report(
            critical_notify::CriticalEvent::new(
                "node_firehose_log_ended",
                "The firehose log is not the log of the TRON node's chain and has ended; the node goes on \
                 without it. Stop the node, move the directory firehose out of its data directory and start \
                 it again. Every reader of the log must then begin anew",
            )
            .context("told_final", inner.told_final)
            .context("back_to", to),
            false,
        );
        if let Err(error) = inner.log.end(&format!("{why}. The log has ended; begin anew, with nothing kept of it")) {
            tracing::error!(%error, "firehose: the last entries of the log can't be written to the disk");
        }
        inner.ended = Some(why);
    }

    /// Take back what the log has above the last block it has in common with the chain, `to` or
    /// lower. Nothing changes if that would take back what was told to be final, and the log ends.
    fn go_back(&self, inner: &mut Inner, to: i64) -> Result<(), IndexError> {
        let to = self.in_common(inner, to)?;
        if let Some(why) = Self::takes_final_back(inner, to) {
            self.end(inner, to, why);
            return Self::goes_on(inner);
        }
        if inner.head_height <= to {
            return Ok(());
        }
        self.unwind(inner, to)
    }

    fn unwind(&self, inner: &mut Inner, to: i64) -> Result<(), IndexError> {
        self.append(inner, fh::entry::Event::Unwind(fh::Unwind { to_height: to }))?;
        inner.head_height = to;
        inner.ahead.split_off(&(to + 1));
        self.counters.unwinds.fetch_add(1, Ordering::Relaxed);
        tracing::info!(to_height = to, "firehose: reorg unwind appended");
        Ok(())
    }

    /// The chain's block at `height`, `None` if it has none there.
    fn name_of(&self, height: i64) -> Result<Option<Vec<u8>>, IndexError> {
        match BlockIndexStore::new(self.block_index.clone()).get(height) {
            Ok(id) => Ok(Some(id.as_bytes().to_vec())),
            Err(StoreError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Append entries for one applied block: an `UNWIND` first when
    /// this is a reorg re-apply, store-derived repair entries first
    /// when the log missed blocks. Never fails the apply (caller logs
    /// errors, which the next apply repairs). That the log has ended is
    /// none of them: it is told once, when it does.
    pub fn on_block_applied(
        &self,
        block: &Block,
        block_id: &BlockId,
        ret: &TransactionRet,
    ) -> Result<(), IndexError> {
        self.on_stored_block(block, block_id, ret, None, None)
    }

    /// Whether the log is in order and ends with the block `id`: the next one needs nothing of the
    /// state but the final height.
    pub(crate) fn ends_with(&self, id: &BlockId) -> bool {
        let inner = self.inner.lock().expect("firehose poisoned");
        inner.last == Some(*id) && !inner.unsettled && inner.ended.is_none()
    }

    /// The same with the `balances` [`Self::persist_balances`] has just stored, and with the final
    /// height after this block; without them they are read.
    pub(crate) fn on_stored_block(
        &self,
        block: &Block,
        block_id: &BlockId,
        ret: &TransactionRet,
        balances: Option<fh::BlockApplied>,
        final_num: Option<i64>,
    ) -> Result<(), IndexError> {
        let height = block_id.num() as i64;
        match self.change(height, height, |inner| self.append_block(inner, block, block_id, ret, balances, final_num)) {
            Err(_) if self.has_ended() => Ok(()),
            done => done,
        }
    }

    fn append_block(
        &self,
        inner: &mut Inner,
        block: &Block,
        block_id: &BlockId,
        ret: &TransactionRet,
        balances: Option<fh::BlockApplied>,
        final_num: Option<i64>,
    ) -> Result<(), IndexError> {
        let h = block_id.num() as i64;
        let read = || self.final_to_tell.read(&DynamicPropertiesStore::new(self.dyn_props.clone()));
        let solidified = final_num.unwrap_or_else(read);

        if inner.head_height >= 0 {
            if h <= inner.head_height
                && inner.ahead.get(&h).map(Vec::as_slice) == Some(&block_id.as_bytes()[..])
            {
                // The log already holds exactly this block (see `open`).
                return Ok(());
            }
            if h > inner.head_height {
                inner.ahead.clear();
            }
            if h <= inner.head_height {
                // Reorg re-apply: consumers drop everything above the
                // common ancestor, then re-consume.
                self.go_back(inner, h - 1)?;
            }
            if h > inner.head_height + 1 {
                // The log missed blocks (firehose was off / crash tail
                // truncated): re-derive them from the stores — but only up to
                // GAP_REPAIR_MAX heights per apply so a huge gap can't stall
                // block apply under the writer lock. A gap wider than the cap
                // is closed incrementally: repair a bounded prefix now, DON'T
                // append APPLY(h) (that would leave a hole), and let later
                // applies continue from where this one stopped. Block h itself
                // re-derives from the stores when the window reaches it.
                let from = inner.head_height + 1;
                let repair_end = h.min(from + GAP_REPAIR_MAX);
                for g in from..repair_end {
                    match self.derive_from_stores(g, solidified, &mut inner.unnamed)? {
                        Some(apply) => {
                            if self.append_apply(inner, apply)? {
                                inner.head_height = g;
                                self.counters
                                    .gap_repaired_blocks
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        None => {
                            // Canonical block below head missing from the
                            // stores — store-level inconsistency. Surface
                            // loudly; the height jump is the consumer's
                            // fault signal.
                            tracing::error!(
                                height = g,
                                "firehose: cannot repair gap (canonical block missing); \
                                 consumers will observe a height jump"
                            );
                        }
                    }
                }
                if repair_end < h {
                    // Gap exceeds the per-apply cap. Record progress, persist
                    // it, and return without appending APPLY(h).
                    inner.head_height = repair_end - 1;
                    inner.log.sync()?;
                    inner.blocks_since_sync = 0;
                    tracing::warn!(
                        from,
                        repaired_to = repair_end - 1,
                        target = h,
                        "firehose: repairing large gap incrementally (will continue on next apply)"
                    );
                    return Ok(());
                }
                tracing::warn!(from, to = h - 1, "firehose: repaired log gap from stores");
            }
        }

        // The executor has made the ids of the bytes the block came in, and gave each result its own.
        let ids = ret.transactioninfo.iter().map(|info| info.id[..].try_into().ok()).collect::<Option<Vec<_>>>();
        let ids = match ids.filter(|ids| ids.len() == block.transactions.len()) {
            Some(ids) => ids,
            None => BlockStore::new(self.blocks.clone()).get_with_tx_ids(block_id)?.1,
        };
        let mut apply = build_apply(h, block, &ids, Some(ret), solidified)?;
        match balances {
            Some(stored) => take_balances(&mut apply, stored),
            None => self.attach_balances(&mut apply)?,
        }
        if self.append_apply(inner, apply)? {
            self.counters.entries.fetch_add(1, Ordering::Relaxed);
        }
        // Advance the head even when the entry was skipped for size: the
        // height is permanently unrepresentable, and leaving the head behind
        // would make every later apply re-derive and re-skip it.
        inner.head_height = h;

        // Durability: every entry near the tip, batched during
        // catch-up. Lost (un-fsynced) tails self-repair from the
        // stores on the next append.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let block_ts = block
            .block_header
            .as_ref()
            .and_then(|hd| hd.raw_data.as_ref())
            .map(|r| r.timestamp)
            .unwrap_or(0);
        inner.blocks_since_sync += 1;
        if now_ms.saturating_sub(block_ts) < RECENT_MS || inner.blocks_since_sync >= SYNC_EVERY {
            inner.log.sync()?;
            inner.blocks_since_sync = 0;
        }
        inner.last = Some(*block_id);
        Ok(())
    }

    /// Persist before the receipt WAL sync, even if log append/gap repair fails. Gives what
    /// was stored.
    pub(crate) fn persist_balances(
        &self,
        block_id: &BlockId,
        deltas: Option<&[tron_executor::CapturedDelta]>,
    ) -> Result<fh::BlockApplied, IndexError> {
        let event = capture_balances(block_id, deltas);
        // Always overwrite a former fork's row, including unavailable capture.
        let row = match &event {
            Ok(event) => event.encode_to_vec(),
            Err(_) => {
                fh::BlockApplied { block_id: block_id.as_bytes().to_vec(), ..Default::default() }.encode_to_vec()
            }
        };
        self.txret.put(&balance_key(block_id.num() as i64), &row)?;
        event
    }

    fn attach_balances(&self, apply: &mut fh::BlockApplied) -> Result<(), IndexError> {
        if let Some(bytes) = self.txret.get(&balance_key(apply.height))? {
            let stored = fh::BlockApplied::decode(bytes.as_slice())
                .map_err(|e| IndexError::Corrupt(format!("TRX sidecar decode: {e}")))?;
            take_balances(apply, stored);
        }
        Ok(())
    }

    /// Append a complete authenticated solid block using this node's own
    /// sequence. Recovery can repeat the final append without duplication.
    pub(crate) fn align_assisted_head(&self,height:i64)->Result<(),IndexError>{
        self.change(height, height + 1, |inner| self.append_up_to(inner, height))
    }

    fn append_up_to(&self,inner:&mut Inner,height:i64)->Result<(),IndexError>{
        // The log is ahead on this same chain (see `open`): nothing to align.
        if inner.ahead.contains_key(&height) && inner.ahead.get(&height) == self.name_of(height)?.as_ref() {
            return Ok(());
        }
        self.go_back(inner, height)?;
        let solid=self.final_to_tell.read(&DynamicPropertiesStore::new(self.dyn_props.clone()));
        while inner.head_height<height && inner.head_height>=0 {
            let next=inner.head_height+1;
            let apply=self.derive_from_stores(next,solid,&mut inner.unnamed)?.ok_or_else(||IndexError::Corrupt("missing canonical Firehose repair block".into()))?;
            if apply.txinfo_missing || !apply.trx_balances_complete || !self.append_apply(inner,apply)? {
                return Err(IndexError::Corrupt("incomplete canonical Firehose repair".into()));
            }
            inner.head_height=next;
        }
        inner.log.sync()?;
        inner.blocks_since_sync=0;
        Ok(())
    }

    pub(crate) fn import_apply(&self, apply: fh::BlockApplied) -> Result<(), IndexError> {
        if apply.txinfo_missing || !apply.trx_balances_complete {
            return Err(IndexError::Corrupt("incomplete imported Firehose block".into()));
        }
        self.change(apply.height, apply.height, |inner| self.append_imported(inner, apply))
    }

    fn append_imported(&self, inner: &mut Inner, apply: fh::BlockApplied) -> Result<(), IndexError> {
        // The log is ahead on this same chain and already holds this block.
        if inner.ahead.get(&apply.height) == Some(&apply.block_id) {
            return Ok(());
        }
        // It holds another one there, which goes first.
        if inner.head_height >= apply.height && inner.ahead.contains_key(&apply.height) {
            self.go_back(inner, apply.height - 1)?;
        }
        while inner.head_height >= 0 && inner.head_height+1 < apply.height {
            let next=inner.head_height+1;
            let repaired=self.derive_from_stores(next,apply.solidified_height,&mut inner.unnamed)?
                .ok_or_else(||IndexError::Corrupt("missing canonical import repair".into()))?;
            if repaired.txinfo_missing || !repaired.trx_balances_complete || !self.append_apply(inner,repaired)? {
                return Err(IndexError::Corrupt("incomplete canonical import repair".into()));
            }
            inner.head_height=next;
        }
        if inner.head_height == apply.height {
            let head = inner.log.tail_handle().reader().head()?;
            if let Some((_, bytes)) = head {
                let entry = fh::Entry::decode(bytes.as_slice())
                    .map_err(|e| IndexError::Corrupt(e.to_string()))?;
                let equal=match entry.event {
                    Some(fh::entry::Event::Apply(mut old))=>{
                        let mut expected=apply.clone();old.solidified_height=0;expected.solidified_height=0;old==expected
                    },_=>false
                };
                if equal {
                    inner.log.sync()?;
                    return Ok(());
                }
            }
            return Err(IndexError::Corrupt("conflicting imported Firehose block".into()));
        }
        if inner.head_height >= 0 && inner.head_height + 1 != apply.height {
            return Err(IndexError::Corrupt("import would leave a Firehose history gap".into()));
        }
        let height = apply.height;
        if !self.append_apply(inner, apply)? {
            return Err(IndexError::Corrupt("imported Firehose block exceeds frame limit".into()));
        }
        inner.log.sync()?;
        inner.head_height = height;
        inner.blocks_since_sync = 0;
        self.counters.entries.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn append(&self, inner: &mut Inner, event: fh::entry::Event) -> Result<u64, IndexError> {
        let seq = inner.log.next_seq();
        let entry = fh::Entry {
            seq,
            event: Some(event),
        };
        inner.log.append(&entry.encode_to_vec())
    }

    /// Append one APPLY entry unless it exceeds the log's frame cap.
    /// An oversize entry is *permanently* unappendable — the reader
    /// treats such a frame as torn, so the log writer refuses it, and
    /// retrying (live or via gap repair) can never succeed. Skip the
    /// height with a loud error instead, exactly like a canonical
    /// block missing from the stores: consumers observe the documented
    /// height jump. Returns whether the entry was appended.
    ///
    /// A block filled in later goes out when the chain has more final than it. The entry says so of
    /// no more than its own block: what comes above it no reader has yet.
    fn append_apply(&self, inner: &mut Inner, mut apply: fh::BlockApplied) -> Result<bool, IndexError> {
        let height = apply.height;
        let told = apply.solidified_height.min(height);
        apply.solidified_height = told;
        let seq = inner.log.next_seq();
        let entry = fh::Entry {
            seq,
            event: Some(fh::entry::Event::Apply(apply)),
        };
        let payload = entry.encode_to_vec();
        if payload.len() > tron_index::FIREHOSE_MAX_FRAME_PAYLOAD {
            tracing::error!(
                height,
                bytes = payload.len(),
                "firehose: entry exceeds the frame cap and can never be appended; \
                 skipping the height (consumers will observe a height jump)"
            );
            return Ok(false);
        }
        inner.log.append(&payload)?;
        inner.told_final = inner.told_final.max(told);
        Ok(true)
    }

    /// Re-derive one canonical block's APPLY event from the stores —
    /// the same `(block, txinfo)` inputs the live path uses, so
    /// repaired entries are byte-equivalent to what would have been
    /// written live (modulo the solidified watermark, which is "as of
    /// now").
    fn derive_from_stores(
        &self,
        height: i64,
        solidified: i64,
        unnamed: &mut Unnamed,
    ) -> Result<Option<fh::BlockApplied>, IndexError> {
        let (index, blocks) = (BlockIndexStore::new(self.block_index.clone()), BlockStore::new(self.blocks.clone()));
        let props = DynamicPropertiesStore::new(self.dyn_props.clone());
        let head = crate::storage::head_height(&props).map_err(|e| IndexError::Corrupt(format!("firehose: {e}")))?;
        let id = block_of_chain(&index, &blocks, &props, head.unwrap_or(0), unnamed, height, height)?;
        let Some(id) = id else { return Ok(None) };
        let kept = kept_block(&id, blocks.get_with_tx_ids(&id), |(block, _)| block)?;
        let Some((block, ids)) = kept else { return Ok(None) };
        // Without transactions there are none, whatever is left there of another block.
        let ret = match block.transactions.is_empty() {
            true => None,
            false => TransactionRetStore::new(self.txret.clone()).get(height)?,
        };
        let mut apply = build_apply(height, &block, &ids, ret.as_ref(), solidified)?;
        self.attach_balances(&mut apply)?;
        Ok(Some(apply))
    }
}

/// [`results_of_block`], an error if they are of another block, and none where there is no `ret`.
fn results_of<'a>(
    height: i64,
    block: &Block,
    ids: &[[u8; 32]],
    ret: Option<&'a TransactionRet>,
) -> Result<Vec<Option<&'a TransactionInfo>>, IndexError> {
    if ids.len() != block.transactions.len() {
        return Err(IndexError::Corrupt(format!("firehose: not every transaction of block {height} has an id")));
    }
    let Some(ret) = ret else { return Ok(vec![None; ids.len()]) };
    results_of_block(height, tron_types::wire::block_time(block), ids, ret)
        .ok_or_else(|| IndexError::Corrupt(format!("firehose: the results kept for block {height} are of another block")))
}

/// The entry of a block, the same whether it is written at once or filled in later. `ids` are those of
/// its transactions, by the bytes they came in.
pub fn build_apply(
    height: i64,
    block: &Block,
    ids: &[[u8; 32]],
    ret: Option<&TransactionRet>,
    solidified: i64,
) -> Result<fh::BlockApplied, IndexError> {
    let results = results_of(height, block, ids, ret)?;
    let txinfo_missing = results.iter().any(Option::is_none);
    let raw = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref());
    let block_id = tron_types::block_id_from_block(block)
        .map(|id| id.as_bytes().to_vec())
        .unwrap_or_default();

    let txs = block
        .transactions
        .iter()
        .zip(ids)
        .zip(results)
        .filter_map(|((tx, tx_id), info)| {
            tx.raw_data.as_ref()?;
            let facts = tron_index::tx_facts(tx, tx_id);
            let success = tron_index::transaction_succeeded(tx, info);
            Some(fh::Tx {
                txid: tx_id.to_vec(),
                contract_type: facts.as_ref().map(|f| f.contract_type).unwrap_or(0),
                success,
                from: facts.as_ref().map(|f| f.from.clone()).unwrap_or_default(),
                to: facts
                    .as_ref()
                    .and_then(|f| f.to.clone())
                    .unwrap_or_default(),
                amount: facts.as_ref().map(|f| f.amount).unwrap_or(0),
                asset: facts
                    .as_ref()
                    .and_then(|f| f.asset.clone())
                    .unwrap_or_default(),
                vm_contract: info.map(|i| i.contract_address.clone()).unwrap_or_default(),
                logs: info
                    .map(|i| {
                        i.log
                            .iter()
                            .map(|l| fh::Log {
                                address: l.address.clone(),
                                topics: l.topics.clone(),
                                data: l.data.clone(),
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                internal_txs: info
                    .map(|i| {
                        i.internal_transactions
                            .iter()
                            .map(|itx| fh::InternalTx {
                                caller: itx.caller_address.clone(),
                                transfer_to: itx.transfer_to_address.clone(),
                                call_value: itx
                                    .call_value_info
                                    .iter()
                                    .find(|cv| cv.token_id.is_empty())
                                    .map(|cv| cv.call_value)
                                    .unwrap_or(0),
                                // java's `InternalTransaction` writes "0"
                                // as the no-token sentinel for a plain
                                // (TRX-only) call leg; real TRC10 ids are
                                // positive. Skip both the empty and the
                                // "0" entries so a non-token call never
                                // emits a phantom token leg downstream.
                                token_id: itx
                                    .call_value_info
                                    .iter()
                                    .find(|cv| !cv.token_id.is_empty() && cv.token_id != "0")
                                    .map(|cv| cv.token_id.clone())
                                    .unwrap_or_default(),
                                rejected: itx.rejected,
                            })
                            .collect()
                    })
                    .unwrap_or_default(),
                fee: info.map(|i| i.fee).unwrap_or(0),
            })
        })
        .collect();

    Ok(fh::BlockApplied {
        height,
        block_id,
        parent_id: raw.map(|r| r.parent_hash.clone()).unwrap_or_default(),
        timestamp_ms: raw.map(|r| r.timestamp).unwrap_or(0),
        witness: raw.map(|r| r.witness_address.clone()).unwrap_or_default(),
        solidified_height: solidified,
        txinfo_missing,
        // Every transaction had its transaction-info, so every fee is known.
        tx_fees_complete: !txinfo_missing,
        txs,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tron_chainbase::MemBackend;

    fn account_delta(
        n: u8,
        before: Option<i64>,
        after: Option<i64>,
    ) -> tron_executor::CapturedDelta {
        let key = [vec![0x41], vec![n; 20]].concat();
        let image = |balance| {
            tron_proto::Account {
                address: key.clone(),
                balance,
                ..Default::default()
            }
            .encode_to_vec()
        };
        tron_executor::CapturedDelta {
            store: UndoStoreId::Accounts,
            key: key.clone(),
            before: before.map(image),
            after: after.map(image),
        }
    }

    #[test]
    fn native_balances_preserve_signed_canonical_accounts() {
        let id = BlockId::from_hash_and_num(&[1; 32], 1);
        let canonical_negative = -9_222_875_799_431_851_942i64;
        let captured = capture_balances(&id, Some(&[
            account_delta(1, Some(canonical_negative), Some(canonical_negative)),
            account_delta(2, Some(i64::MIN), Some(i64::MAX)),
            account_delta(3, Some(7), Some(-1)),
        ])).unwrap();
        assert!(captured.trx_balances_complete);
        let rows = captured.trx_balance_changes;
        assert_eq!(rows.len(), 2, "unchanged negative accounts are omitted");
        assert_eq!((rows[0].balance_before, rows[0].balance_after), (i64::MIN, i64::MAX));
        assert_eq!((rows[1].balance_before, rows[1].balance_after), (7, -1));
    }

    #[test]
    fn native_balances_are_final_native_only_sorted_and_complete() {
        let id = BlockId::from_hash_and_num(&[1; 32], 1);
        let mut other = account_delta(9, Some(30), Some(40));
        other.store = UndoStoreId::DynProps;
        let deltas = vec![
            account_delta(3, Some(8), None),
            account_delta(1, None, Some(7)),
            account_delta(2, Some(5), Some(5)),
            other,
        ];
        let captured = capture_balances(&id, Some(&deltas)).unwrap();
        assert!(captured.trx_balances_complete);
        assert_eq!(
            captured
                .trx_balance_changes
                .iter()
                .map(|c| (c.address[1], c.balance_before, c.balance_after))
                .collect::<Vec<_>>(),
            vec![(1, 0, 7), (3, 8, 0)]
        );
        assert!(
            capture_balances(&id, Some(&[]))
                .unwrap()
                .trx_balances_complete
        );
        assert!(!capture_balances(&id, None).unwrap().trx_balances_complete);
        let mut wrong_image = account_delta(1, Some(7), Some(8));
        wrong_image.key[1] = 2;
        assert!(capture_balances(&id, Some(&[wrong_image])).is_err());
        assert!(capture_balances(&id, Some(&[deltas[0].clone(), deltas[0].clone()])).is_err());
    }

    #[test]
    fn native_balance_sidecar_repairs_gaps_and_never_crosses_forks() {
        let rig = Rig::new("native-repair");
        let w = rig.open();
        rig.apply(&w, 1);
        let (block, id, ret) = rig.make_block(2, 0);
        rig.persist(&block, &id, &ret);
        w.persist_balances(&id, Some(&[account_delta(1, Some(7), Some(15))]))
            .unwrap();
        drop(w); // Capture persisted, log append lost.
        let w = rig.open();
        rig.apply(&w, 3);
        let entries = rig.entries();
        let apply = match &entries[1].event {
            Some(fh::entry::Event::Apply(a)) => a,
            _ => panic!(),
        };
        assert!(apply.trx_balances_complete);
        assert_eq!(apply.trx_balance_changes[0].balance_after, 15);
        let (fork, fork_id, fork_ret) = rig.make_block(2, 1);
        rig.persist(&fork, &fork_id, &fork_ret);
        let repaired = w.derive_from_stores(2, 1, &mut Unnamed::default()).unwrap().unwrap();
        assert!(
            !repaired.trx_balances_complete,
            "old fork sidecar must not match"
        );
        w.persist_balances(&fork_id, Some(&[])).unwrap();
        let repaired = w.derive_from_stores(2, 1, &mut Unnamed::default()).unwrap().unwrap();
        assert!(repaired.trx_balances_complete);
        assert!(repaired.trx_balance_changes.is_empty());
        w.persist_balances(&fork_id, None).unwrap();
        assert!(
            !w.derive_from_stores(2, 1, &mut Unnamed::default())
                .unwrap()
                .unwrap()
                .trx_balances_complete
        );
        std::fs::remove_dir_all(rig.dir).unwrap();
    }

    /// Rows, and how often one with balances was read.
    #[derive(Default)]
    struct Counted(tron_chainbase::MemBackend, std::sync::atomic::AtomicUsize);

    impl KvBackend for Counted {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.1.fetch_add(usize::from(key.len() == balance_key(0).len()), Ordering::SeqCst);
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
    }

    /// The balances of a block go into the log as they were stored and are not read again; a
    /// block the log has missed has them from the disk.
    #[test]
    fn the_balances_of_a_block_are_not_read_back() {
        let rows = Arc::new(Counted::default());
        let mut rig = Rig::new("balances-handed-over");
        rig.txret = rows.clone();
        let reads = || rows.1.swap(0, Ordering::SeqCst);
        let stored = |hook: &crate::index_hook::IndexHook, height: i64| {
            let (block, id, ret) = rig.make_block(height, 0);
            rig.persist(&block, &id, &ret);
            let tx_id = ret.transactioninfo[0].id[..].try_into().unwrap();
            let report = tron_executor::BlockExecutionReport {
                state_deltas: Some(vec![account_delta(1, Some(height), Some(height * 10))]),
                ..crate::index_hook::tests::report_for(&id, tx_id, true)
            };
            let results = hook.store_results(&block, &id, &report).unwrap();
            (block, id, report, results)
        };
        let hook = || crate::index_hook::IndexHook::new(rig.txret.clone()).with_firehose(Arc::new(rig.open()));
        let first = hook();
        let (block, id, report, results) = stored(&first, 1);
        first.announce(&block, &id, &report, results);
        assert_eq!(reads(), 0);
        // Stored, and the node ends before the log has it.
        stored(&first, 2);
        drop(first);
        let second = hook();
        let (block, id, report, results) = stored(&second, 3);
        reads();
        second.announce(&block, &id, &report, results);
        assert_eq!(reads(), 1, "of the block that was missed");
        // Those of another block are not taken.
        let (block, id, ret) = rig.make_block(4, 0);
        let other = capture_balances(&rig.make_block(4, 1).1, Some(&[])).unwrap();
        rig.persist(&block, &id, &ret);
        second.firehose().unwrap().on_stored_block(&block, &id, &ret, Some(other), None).unwrap();
        let told: Vec<_> = rig
            .entries()
            .into_iter()
            .filter_map(|entry| match entry.event {
                Some(fh::entry::Event::Apply(apply)) => {
                    let after = apply.trx_balance_changes.iter().map(|change| change.balance_after).collect::<Vec<_>>();
                    Some((apply.height, apply.trx_balances_complete, after))
                }
                _ => None,
            })
            .collect();
        assert_eq!(told, [(1, true, vec![10]), (2, true, vec![20]), (3, true, vec![30]), (4, false, vec![])]);
        std::fs::remove_dir_all(&rig.dir).unwrap();
    }

    #[test]
    fn receipt_status_without_block_ret_and_partial_receipt_gap() {
        let rig = Rig::new("receipt-status");
        let (mut block, _, mut ret) = rig.make_block(1, 0);
        block.transactions[0].ret.clear();
        ret.transactioninfo[0].receipt = Some(tron_proto::ResourceReceipt {
            result: tron_proto::transaction::result::ContractResult::Success as i32,
            ..Default::default()
        });
        let event = entry_of(1, &block, Some(&ret), 1);
        assert!(event.txs[0].success);
        assert!(!event.txinfo_missing);
        ret.transactioninfo[0].receipt.as_mut().unwrap().result =
            tron_proto::transaction::result::ContractResult::Revert as i32;
        // A reverted transaction still reports what it cost its sender.
        ret.transactioninfo[0].fee = 345_000;
        let reverted = entry_of(1, &block, Some(&ret), 1);
        assert!(!reverted.txs[0].success);
        assert_eq!(reverted.txs[0].fee, 345_000);
        assert!(reverted.tx_fees_complete);
        // A present TransactionRet container is insufficient: every tx needs
        // its own info or the consumer must stop rather than miss events.
        let mut second = block.transactions[0].clone();
        second.raw_data.as_mut().unwrap().data.push(99);
        block.transactions.push(second);
        let partial = entry_of(1, &block, Some(&ret), 1);
        assert!(partial.txinfo_missing);
        assert!(!partial.tx_fees_complete, "an unknown fee is not a zero fee");
        std::fs::remove_dir_all(rig.dir).unwrap();
    }

    /// The entry of a block that has no field in it which is not known.
    fn entry_of(height: i64, block: &Block, ret: Option<&TransactionRet>, solidified: i64) -> fh::BlockApplied {
        let id = |tx: &tron_proto::Transaction| tron_types::tx_id(tx).unwrap();
        build_apply(height, block, &block.transactions.iter().map(id).collect::<Vec<_>>(), ret, solidified).unwrap()
    }

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(MemBackend::new())
    }

    fn tmp_dir(tag: &str) -> std::path::PathBuf {
        let d = std::env::temp_dir().join(format!(
            "tron-fh-writer-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// Test rig mirroring what the hook + stores provide: applying a
    /// block writes it to the consensus stores (canonical) and bumps
    /// the head, exactly what `accept_block` guarantees before the
    /// hook fires.
    struct Rig {
        blocks: Arc<dyn KvBackend>,
        block_index: Arc<dyn KvBackend>,
        txret: Arc<dyn KvBackend>,
        dyn_props: Arc<dyn KvBackend>,
        dir: std::path::PathBuf,
    }

    impl Rig {
        fn new(tag: &str) -> Self {
            Self {
                blocks: mem(),
                block_index: mem(),
                txret: mem(),
                dyn_props: mem(),
                dir: tmp_dir(tag),
            }
        }

        fn open(&self) -> FirehoseWriter {
            self.try_open().unwrap()
        }

        fn try_open(&self) -> Result<FirehoseWriter, IndexError> {
            FirehoseWriter::open(
                &self.dir,
                u64::MAX,
                self.blocks.clone(),
                self.block_index.clone(),
                self.txret.clone(),
                self.dyn_props.clone(),
            )
        }

        fn make_block(&self, height: i64, fork: u8) -> (Block, BlockId, TransactionRet) {
            let c = tron_proto::TransferContract {
                owner_address: vec![0x41; 21],
                to_address: vec![0x42; 21],
                amount: height * 10,
            };
            let tx = tron_proto::Transaction {
                raw_data: Some(tron_proto::transaction::Raw {
                    contract: vec![tron_proto::transaction::Contract {
                        r#type: tron_proto::transaction::contract::ContractType::TransferContract
                            as i32,
                        parameter: Some(prost_types::Any {
                            type_url: String::new(),
                            value: c.encode_to_vec(),
                        }),
                        ..Default::default()
                    }],
                    data: vec![height as u8, fork],
                    ..Default::default()
                }),
                ret: vec![tron_proto::transaction::Result {
                    contract_ret: tron_proto::transaction::result::ContractResult::Success as i32,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let tx_id = tron_crypto::hash::sha256(&tx.raw_data.as_ref().unwrap().encode_to_vec());
            let block = Block {
                transactions: vec![tx],
                block_header: Some(tron_proto::BlockHeader {
                    raw_data: Some(tron_proto::block_header::Raw {
                        number: height,
                        timestamp: 1_700_000_000_000 + height * 3000,
                        witness_address: vec![fork; 21],
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
            };
            let id = tron_types::block_id_from_block(&block).unwrap();
            let ret = TransactionRet {
                block_number: height,
                block_time_stamp: 1_700_000_000_000 + height * 3000,
                transactioninfo: vec![tron_proto::TransactionInfo {
                    id: tx_id.to_vec(),
                    block_number: height,
                    block_time_stamp: 1_700_000_000_000 + height * 3000,
                    ..Default::default()
                }],
            };
            (block, id, ret)
        }

        /// Persist a block to the stores + advance the head — what the
        /// node has already done by the time the hook fires.
        fn persist(&self, block: &Block, id: &BlockId, ret: &TransactionRet) {
            BlockStore::new(self.blocks.clone()).put(id, block).unwrap();
            BlockIndexStore::new(self.block_index.clone())
                .put(id)
                .unwrap();
            TransactionRetStore::new(self.txret.clone())
                .put(id.num() as i64, ret)
                .unwrap();
            let dp = DynamicPropertiesStore::new(self.dyn_props.clone());
            if dp.latest_block_header_number().unwrap_or(0) < id.num() as i64 {
                dp.save_latest_block_header_number(id.num() as i64);
            }
        }

        fn apply(&self, w: &FirehoseWriter, height: i64) {
            let (block, id, ret) = self.make_block(height, 0);
            self.persist(&block, &id, &ret);
            w.on_block_applied(&block, &id, &ret).unwrap();
        }

        fn entries(&self) -> Vec<fh::Entry> {
            tron_index::FirehoseLogReader::new(self.dir.clone())
                .read_from(1, 1000)
                .unwrap()
                .into_iter()
                .map(|(_, p)| fh::Entry::decode(p.as_slice()).unwrap())
                .collect()
        }

        /// A block whose firehose entry exceeds the log's frame cap —
        /// permanently unappendable by design. The entry carries decoded
        /// facts, so the oversize payload must come from the txinfo's VM
        /// logs (which `build_apply` copies into the entry verbatim).
        fn make_oversize_block(&self, height: i64, fork: u8) -> (Block, BlockId, TransactionRet) {
            let (block, id, mut ret) = self.make_block(height, fork);
            ret.transactioninfo[0].log = vec![tron_proto::transaction_info::Log {
                address: vec![0xee; 20],
                topics: vec![],
                data: vec![0u8; tron_index::FIREHOSE_MAX_FRAME_PAYLOAD + 1024],
            }];
            (block, id, ret)
        }
    }

    fn heights(entries: &[fh::Entry]) -> Vec<(char, i64)> {
        entries
            .iter()
            .map(|e| match &e.event {
                Some(fh::entry::Event::Apply(a)) => ('A', a.height),
                Some(fh::entry::Event::Unwind(u)) => ('U', u.to_height),
                None => ('?', 0),
            })
            .collect()
    }

    #[test]
    fn applies_carry_decoded_tx_facts() {
        let rig = Rig::new("facts");
        let w = rig.open();
        rig.apply(&w, 1);
        rig.apply(&w, 2);
        let entries = rig.entries();
        assert_eq!(heights(&entries), vec![('A', 1), ('A', 2)]);
        let Some(fh::entry::Event::Apply(a)) = &entries[1].event else {
            panic!()
        };
        assert_eq!(a.txs.len(), 1);
        let tx = &a.txs[0];
        assert!(tx.success);
        assert_eq!(tx.from, vec![0x41; 21]);
        assert_eq!(tx.to, vec![0x42; 21]);
        assert_eq!(tx.amount, 20);
        assert_eq!(entries[0].seq, 1);
        assert_eq!(entries[1].seq, 2);
    }

    #[test]
    fn reorg_reapply_emits_unwind_then_apply() {
        let rig = Rig::new("reorg");
        let w = rig.open();
        for h in 1..=3 {
            rig.apply(&w, h);
        }
        // Reorg: height 2 re-applies on a new branch.
        let (block, id, ret) = rig.make_block(2, 1);
        rig.persist(&block, &id, &ret);
        w.on_block_applied(&block, &id, &ret).unwrap();
        rig.apply(&w, 3);
        assert_eq!(
            heights(&rig.entries()),
            vec![('A', 1), ('A', 2), ('A', 3), ('U', 1), ('A', 2), ('A', 3)]
        );
        assert_eq!(w.counters().unwinds.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn missed_blocks_are_repaired_from_the_stores() {
        let rig = Rig::new("gap");
        {
            let w = rig.open();
            rig.apply(&w, 1);
        } // firehose "off"

        // Blocks 2-3 happen without the writer (persisted to stores only).
        for h in 2..=3 {
            let (block, id, ret) = rig.make_block(h, 0);
            rig.persist(&block, &id, &ret);
        }

        // Reopen; block 4 applies → 2..3 derive from the stores first.
        let w = rig.open();
        rig.apply(&w, 4);
        let entries = rig.entries();
        assert_eq!(
            heights(&entries),
            vec![('A', 1), ('A', 2), ('A', 3), ('A', 4)]
        );
        // Repaired entries carry the same decoded facts as live ones.
        let Some(fh::entry::Event::Apply(a)) = &entries[1].event else {
            panic!()
        };
        assert_eq!(a.txs[0].amount, 20);
        assert!(!a.txinfo_missing);
        assert_eq!(w.counters().gap_repaired_blocks.load(Ordering::Relaxed), 2);
    }

    /// A power loss left a zero-filled region after the last fsynced entry.
    /// It frames as length/CRC-valid empty entries. Taken for the head, such
    /// an entry looks like an EMPTY log: no reconciliation, no gap repair, and
    /// the next apply lands as an orphan far above the last logged height. The
    /// head must be the last real entry, so the lost heights re-derive.
    #[test]
    fn zero_filled_tail_is_not_an_empty_log() {
        let rig = Rig::new("zerotail");
        {
            let w = rig.open();
            rig.apply(&w, 1);
            rig.apply(&w, 2);
        }
        let seg = std::fs::read_dir(&rig.dir).unwrap().next().unwrap().unwrap().path();
        let mut bytes = std::fs::read(&seg).unwrap();
        bytes.extend_from_slice(&[0u8; 341 * 8]);
        std::fs::write(&seg, bytes).unwrap();
        // Blocks 3-4 were applied by the chain but their entries were lost.
        for h in 3..=4 {
            let (block, id, ret) = rig.make_block(h, 0);
            rig.persist(&block, &id, &ret);
        }

        let w = rig.open();
        rig.apply(&w, 5);
        let entries = rig.entries();
        assert_eq!(
            heights(&entries),
            vec![('A', 1), ('A', 2), ('A', 3), ('A', 4), ('A', 5)]
        );
        assert_eq!(
            entries.iter().map(|e| e.seq).collect::<Vec<_>>(),
            vec![1, 2, 3, 4, 5],
            "the zero-fill consumed no seqs"
        );
    }

    /// When the APPLY following a reorg's UNWIND cannot be appended, the
    /// in-memory head must already reflect the unwind: a stale (higher)
    /// head would classify the NEXT apply as another reorg and emit a
    /// second UNWIND — permanently and silently skipping the lost height,
    /// with the second unwind even re-anchoring the consumers' height-
    /// continuity check so nothing downstream flags the hole. With the
    /// head tracked per append, the unappendable height is skipped once
    /// (an explicit height jump) and the stream continues cleanly.
    #[test]
    fn failed_apply_after_unwind_never_emits_a_second_unwind() {
        let rig = Rig::new("unwind-then-fail");
        let w = rig.open();
        for h in 1..=3 {
            rig.apply(&w, h);
        }
        // Reorg re-apply at height 2 with an entry past the frame cap:
        // the UNWIND appends, the APPLY cannot.
        let (block, id, ret) = rig.make_oversize_block(2, 1);
        rig.persist(&block, &id, &ret);
        w.on_block_applied(&block, &id, &ret).unwrap();
        // The chain continues on the new branch.
        let (b3, id3, ret3) = rig.make_block(3, 1);
        rig.persist(&b3, &id3, &ret3);
        w.on_block_applied(&b3, &id3, &ret3).unwrap();
        assert_eq!(
            heights(&rig.entries()),
            vec![('A', 1), ('A', 2), ('A', 3), ('U', 1), ('A', 3)],
            "height 2 is skipped as a visible jump, not buried under a second unwind"
        );
        assert_eq!(w.counters().unwinds.load(Ordering::Relaxed), 1);
    }

    /// Gap repair must skip a canonical block whose entry exceeds the
    /// frame cap (it can never be appended — retrying would wedge the
    /// repair window forever) and keep repairing the heights above it.
    #[test]
    fn unappendable_block_is_skipped_during_gap_repair() {
        let rig = Rig::new("gap-oversize");
        {
            let w = rig.open();
            rig.apply(&w, 1);
        } // firehose "off"

        // Heights 2 (oversize) and 3 (ordinary) land in the stores only.
        let (b2, id2, ret2) = rig.make_oversize_block(2, 0);
        rig.persist(&b2, &id2, &ret2);
        let (b3, id3, ret3) = rig.make_block(3, 0);
        rig.persist(&b3, &id3, &ret3);

        let w = rig.open();
        rig.apply(&w, 4);
        assert_eq!(
            heights(&rig.entries()),
            vec![('A', 1), ('A', 3), ('A', 4)],
            "the unappendable height is a jump; repair continues past it"
        );
        assert_eq!(w.counters().gap_repaired_blocks.load(Ordering::Relaxed), 1);
    }

    /// java's `InternalTransaction` records a plain (TRX-only) call leg
    /// with the no-token sentinel `tokenId == "0"`; only a positive id
    /// is a real TRC10 move. `build_apply` must not surface that "0" as
    /// a token leg, or external consumers would see a phantom token on
    /// every ordinary contract call.
    #[test]
    fn internal_tx_zero_token_sentinel_is_not_emitted() {
        let owner = vec![0x41; 21];
        let to = vec![0x42; 21];
        let raw = tron_proto::transaction::Raw {
            contract: vec![tron_proto::transaction::Contract {
                r#type: tron_proto::transaction::contract::ContractType::TriggerSmartContract
                    as i32,
                parameter: Some(prost_types::Any {
                    type_url: String::new(),
                    value: tron_proto::TriggerSmartContract {
                        owner_address: owner.clone(),
                        contract_address: to.clone(),
                        ..Default::default()
                    }
                    .encode_to_vec(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let tx = tron_proto::Transaction {
            raw_data: Some(raw),
            ret: vec![tron_proto::transaction::Result {
                contract_ret: tron_proto::transaction::result::ContractResult::Success as i32,
                ..Default::default()
            }],
            ..Default::default()
        };
        let tx_id = tron_crypto::hash::sha256(&tx.raw_data.as_ref().unwrap().encode_to_vec());
        let block = Block {
            transactions: vec![tx],
            block_header: Some(tron_proto::BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw {
                    number: 100,
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        // Two internal transactions: one a plain TRX-only call (the "0"
        // sentinel), one a real TRC10 move (positive id).
        let ret = TransactionRet {
            block_number: 100,
            block_time_stamp: 0,
            transactioninfo: vec![tron_proto::TransactionInfo {
                id: tx_id.to_vec(),
                block_number: 100,
                internal_transactions: vec![
                    tron_proto::InternalTransaction {
                        caller_address: owner.clone(),
                        transfer_to_address: to.clone(),
                        call_value_info: vec![
                            tron_proto::internal_transaction::CallValueInfo {
                                call_value: 7,
                                token_id: String::new(),
                            },
                            tron_proto::internal_transaction::CallValueInfo {
                                call_value: 0,
                                token_id: "0".to_string(),
                            },
                        ],
                        ..Default::default()
                    },
                    tron_proto::InternalTransaction {
                        caller_address: owner.clone(),
                        transfer_to_address: to.clone(),
                        call_value_info: vec![tron_proto::internal_transaction::CallValueInfo {
                            call_value: 5,
                            token_id: "1000001".to_string(),
                        }],
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
        };

        let a = entry_of(100, &block, Some(&ret), 0);
        let itxs = &a.txs[0].internal_txs;
        assert_eq!(itxs.len(), 2);
        // Plain call leg: TRX value carried, no phantom token id.
        assert_eq!(itxs[0].call_value, 7);
        assert_eq!(
            itxs[0].token_id, "",
            "the \"0\" sentinel must not surface as a token"
        );
        // Real TRC10 move: positive id preserved.
        assert_eq!(itxs[1].token_id, "1000001");
    }

    /// The state was put back to an earlier block of the same chain (a
    /// snapshot restored under the log, or a power loss): the log is ahead of
    /// the chain head and records, at that head's height, the canonical block.
    /// Consumers already hold what is above; nothing is unwound, and blocks
    /// applied again with the recorded ids are not appended a second time.
    #[test]
    fn log_ahead_of_an_agreeing_chain_head_is_kept() {
        let rig = Rig::new("ahead");
        {
            let w = rig.open();
            for h in 1..=5 {
                rig.apply(&w, h);
            }
        }
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_block_header_number(3);
        let w = rig.open();
        assert_eq!(rig.entries().len(), 5, "no unwind at open");
        // Start-up recovery repeats the head block, as an imported block or
        // as an alignment to the head; the log already holds it.
        let (_, head_id, _) = rig.make_block(3, 0);
        w.import_apply(fh::BlockApplied {
            height: 3,
            block_id: head_id.as_bytes().to_vec(),
            trx_balances_complete: true,
            ..Default::default()
        })
        .unwrap();
        w.align_assisted_head(3).unwrap();
        w.on_block_applied(&rig.make_block(3, 0).0, &head_id, &rig.make_block(3, 0).2)
            .unwrap();
        assert_eq!(rig.entries().len(), 5, "the head block again adds nothing");
        rig.apply(&w, 4);
        rig.apply(&w, 5);
        assert_eq!(rig.entries().len(), 5, "the same blocks again add nothing");
        assert_eq!(w.counters().unwinds.load(Ordering::Relaxed), 0);
        rig.apply(&w, 6);
        assert_eq!(
            heights(&rig.entries()),
            vec![('A', 1), ('A', 2), ('A', 3), ('A', 4), ('A', 5), ('A', 6)]
        );
    }

    /// As above across a restart in the middle, and far beyond the distance
    /// at which a log that does NOT agree with the chain is refused.
    #[test]
    fn log_far_ahead_of_an_agreeing_chain_head_is_kept_across_restarts() {
        let rig = Rig::new("far-ahead");
        const TOP: i64 = 10_040;
        {
            let w = rig.open();
            for h in 1..=TOP {
                rig.apply(&w, h);
            }
        }
        let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
        dp.save_latest_block_header_number(10);
        {
            let w = rig.open();
            for h in 11..=20 {
                rig.apply(&w, h);
            }
        }
        // `persist` keeps the highest head it has seen; put it where the
        // re-execution stopped.
        dp.save_latest_block_header_number(20);
        let w = rig.open();
        for h in 21..=TOP + 1 {
            rig.apply(&w, h);
        }
        assert_eq!(w.counters().unwinds.load(Ordering::Relaxed), 0);
        let reader = tron_index::FirehoseLogReader::new(rig.dir.clone());
        let all = reader.read_from(1, usize::MAX).unwrap();
        assert_eq!(all.len() as i64, TOP + 1, "one entry per height, none twice");
    }

    /// A block applied again that is NOT the one the kept log recorded makes
    /// the log unwind there, like any reorg.
    #[test]
    fn a_different_block_under_a_kept_log_unwinds_it() {
        let rig = Rig::new("ahead-fork");
        {
            let w = rig.open();
            for h in 1..=6 {
                rig.apply(&w, h);
            }
        }
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_block_header_number(3);
        let w = rig.open();
        rig.apply(&w, 4);
        let (b5, id5, ret5) = rig.make_block(5, 1);
        rig.persist(&b5, &id5, &ret5);
        w.on_block_applied(&b5, &id5, &ret5).unwrap();
        // 6 on the new branch is an ordinary append: nothing of the old log
        // is trusted above the unwind.
        let (b6, id6, ret6) = rig.make_block(6, 1);
        rig.persist(&b6, &id6, &ret6);
        w.on_block_applied(&b6, &id6, &ret6).unwrap();
        let entries = rig.entries();
        assert_eq!(
            heights(&entries),
            vec![
                ('A', 1),
                ('A', 2),
                ('A', 3),
                ('A', 4),
                ('A', 5),
                ('A', 6),
                ('U', 4),
                ('A', 5),
                ('A', 6)
            ]
        );
        let Some(fh::entry::Event::Apply(a)) = &entries[7].event else { panic!() };
        assert_eq!(a.block_id, id5.as_bytes().to_vec());
    }

    /// A log AHEAD of the recovered consensus head must unwind to the last
    /// block in common, not merely to the recovered head: the crash that
    /// rolled the chain back may also have truncated a reorg's UNWIND +
    /// re-APPLY entries, leaving the log's record AT the recovered head
    /// height on the abandoned branch. An `UNWIND(consensus_head)` would
    /// keep that orphaned block forever — the next apply extends the head,
    /// so neither the reorg path nor gap repair ever retracts it. The
    /// canonical branch re-derives from the stores on the next apply.
    #[test]
    fn open_unwinds_ahead_log_to_the_last_block_in_common() {
        let rig = Rig::new("ahead-solid");
        {
            let w = rig.open();
            for h in 1..=5 {
                rig.apply(&w, h);
            }
        }
        let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
        dp.save_latest_solidified_block_num(3);
        // The lost reorg + rollback: height 4's canonical id becomes B′ and
        // the recovered consensus head is 4, while the log head is still the
        // old-branch APPLY(5).
        let (b4b, id4b, ret4b) = rig.make_block(4, 1);
        rig.persist(&b4b, &id4b, &ret4b);
        dp.save_latest_block_header_number(4);

        let w = rig.open();
        assert_eq!(
            heights(&rig.entries()).last().copied(),
            Some(('U', 3)),
            "ahead log unwinds to the last block in common, not the recovered head"
        );

        // The next apply gap-repairs the canonical branch above the unwind:
        // height 4 re-derives as B′ before height 5 appends.
        let (b5b, id5b, ret5b) = rig.make_block(5, 1);
        rig.persist(&b5b, &id5b, &ret5b);
        w.on_block_applied(&b5b, &id5b, &ret5b).unwrap();
        let entries = rig.entries();
        assert_eq!(
            heights(&entries),
            vec![
                ('A', 1),
                ('A', 2),
                ('A', 3),
                ('A', 4),
                ('A', 5),
                ('U', 3),
                ('A', 4),
                ('A', 5)
            ]
        );
        let Some(fh::entry::Event::Apply(a)) = &entries[6].event else {
            panic!()
        };
        assert_eq!(
            a.block_id,
            id4b.as_bytes().to_vec(),
            "height 4 repairs to the canonical branch"
        );
    }

    /// Consumers act for good on what is told to be final. Of a final height that no chain
    /// writes nothing is told: the block goes out, and 0 with it.
    #[test]
    fn a_final_height_no_chain_writes_is_told_to_nobody() {
        let rig = Rig::new("final-told");
        let w = rig.open();
        let long = |height: i64| height.to_be_bytes().to_vec();
        let longer = [&[0][..], &2i64.to_be_bytes()].concat();
        let rows = [long(0), long(1), vec![2], longer, long(-1), long(8), long(6)];
        for (height, row) in (1..).zip(&rows) {
            rig.dyn_props.put(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, row).unwrap();
            rig.apply(&w, height);
        }
        let told: Vec<_> = rig.entries().into_iter().map(|entry| match entry.event {
            Some(fh::entry::Event::Apply(apply)) => (apply.height, apply.solidified_height),
            other => panic!("{other:?}"),
        }).collect();
        assert_eq!(told, [(1, 0), (2, 1), (3, 0), (4, 0), (5, 0), (6, 0), (7, 6)]);
    }

    /// Consumers delete what an `UNWIND` takes back. How far it goes follows from the final
    /// height, and with one that no chain writes the log is left as it is and not opened.
    #[test]
    fn open_unwinds_to_no_final_height_that_cannot_be() {
        let row = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
        // The log is ahead of the chain, or of its height and on another branch.
        for head in [4, 5] {
            let rig = Rig::new(&format!("final-lost-{head}"));
            {
                let w = rig.open();
                for h in 1..=5 {
                    rig.apply(&w, h);
                }
            }
            let (block, id, ret) = rig.make_block(head, 1);
            rig.persist(&block, &id, &ret);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_block_header_number(head);
            let longer = [&[0][..], &3i64.to_be_bytes()].concat();
            for bytes in [None, Some(vec![]), Some(vec![3]), Some(longer), Some((-1i64).to_be_bytes().to_vec())] {
                match &bytes {
                    Some(bytes) => rig.dyn_props.put(row, bytes).unwrap(),
                    None => rig.dyn_props.delete(row).unwrap(),
                }
                let opened = rig.try_open().is_ok();
                let last = heights(&rig.entries()).last().copied();
                assert_eq!((opened, last), (false, Some(('A', 5))), "head {head}, {bytes:?}");
            }
            rig.dyn_props.put(row, &3i64.to_be_bytes()).unwrap();
            rig.open();
            assert_eq!(heights(&rig.entries()).last().copied(), Some(('U', head - 1)));
        }
    }

    /// The log goes back to a block it has in common with the chain, wherever the final height is.
    #[test]
    fn open_unwinds_to_a_block_the_log_and_the_chain_have_in_common() {
        // The log is ahead of the chain, or of its height, and the chain has another block 4.
        for head in [4, 5] {
            let rig = Rig::new(&format!("in-common-{head}"));
            {
                let w = rig.open();
                for h in 1..=5 {
                    rig.apply(&w, h);
                }
            }
            for h in 4..=head {
                let (block, id, ret) = rig.make_block(h, 1);
                rig.persist(&block, &id, &ret);
            }
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            dp.save_latest_block_header_number(head);
            dp.save_latest_solidified_block_num(5);
            let w = rig.open();
            assert_eq!(heights(&rig.entries())[5..], [('U', 3)], "head {head}");
            let (block, id, ret) = rig.make_block(head + 1, 1);
            rig.persist(&block, &id, &ret);
            w.on_block_applied(&block, &id, &ret).unwrap();
            let after = heights(&rig.entries())[6..].to_vec();
            assert_eq!(after, (4..=head + 1).map(|h| ('A', h)).collect::<Vec<_>>());
        }
    }

    /// The log of blocks 1 to 6, of which `told` was told to be final, over a base put back to block 3.
    fn kept_ahead(tag: &str, told: i64) -> Rig {
        let rig = Rig::new(tag);
        let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
        {
            let w = rig.open();
            for h in 1..=6 {
                if h == 6 {
                    dp.save_latest_solidified_block_num(told);
                }
                rig.apply(&w, h);
            }
        }
        dp.save_latest_block_header_number(3);
        dp.save_latest_solidified_block_num(3);
        rig
    }

    /// What the log has told to be final it does not take back either when the chain comes there
    /// later: it ends, and stays ended. Above that height the chain may change its branch.
    #[test]
    fn a_log_kept_ahead_never_goes_back_below_what_it_told_to_be_final() {
        let rig = kept_ahead("ahead-told", 5);
        let w = rig.open();
        rig.apply(&w, 4);
        for h in 5..=8 {
            let (block, id, ret) = rig.make_block(h, 1);
            rig.persist(&block, &id, &ret);
            assert_eq!(w.has_ended(), h > 5);
            w.on_block_applied(&block, &id, &ret).expect("the caller would tell of it with every block");
        }
        assert_eq!(crate::critical_notifications::sent::take(), ["node_firehose_log_ended"]);
        assert_eq!(rig.entries().len(), 6);
        drop(w);
        assert!(rig.try_open().is_err());

        let rig = kept_ahead("ahead-above", 5);
        let w = rig.open();
        rig.apply(&w, 4);
        rig.apply(&w, 5);
        let (block, id, ret) = rig.make_block(6, 1);
        rig.persist(&block, &id, &ret);
        w.on_block_applied(&block, &id, &ret).unwrap();
        assert_eq!(heights(&rig.entries())[6..], [('U', 5), ('A', 6)]);
    }

    /// A base put back has a lower final height for a while, and tells it with the blocks after the
    /// kept ones. What was told before stands in an older file of the log, and holds.
    #[test]
    fn open_finds_what_was_told_to_be_final_in_an_older_file() {
        let rig = kept_ahead("older-file", 5);
        std::fs::write(rig.dir.join(format!("firehose-{:020}.fhlog", 7)), b"TRNFH001").unwrap();
        {
            let w = rig.open();
            for h in 4..=7 {
                rig.apply(&w, h);
            }
        }
        assert_eq!(heights(&rig.entries())[6..], [('A', 7)]);
        for h in 5..=7 {
            let (block, id, ret) = rig.make_block(h, 1);
            rig.persist(&block, &id, &ret);
        }
        assert!(rig.try_open().is_err());
        assert_eq!(rig.entries().len(), 7);
    }

    /// As much is asked when a receiver goes back to a block of its partner. The block it goes to
    /// may be another one than the log has at that height.
    #[test]
    fn a_receiver_that_goes_back_takes_no_final_block_from_the_log() {
        for told in [4, 5] {
            let rig = kept_ahead(&format!("align-{told}"), told);
            let w = rig.open();
            rig.apply(&w, 4);
            // To the very block it has there the node may go, whatever was told of those above.
            w.may_align(4).unwrap();
            w.align_assisted_head(4).unwrap();
            assert_eq!(rig.entries().len(), 6);
            let (block, id, ret) = rig.make_block(5, 1);
            rig.persist(&block, &id, &ret);
            w.persist_balances(&id, Some(&[])).unwrap();
            let aligned = w.align_assisted_head(5);
            let after = heights(&rig.entries())[6..].to_vec();
            if told == 4 {
                aligned.unwrap();
                assert_eq!(after, [('U', 4), ('A', 5)]);
            } else {
                assert!(aligned.is_err());
                assert_eq!(after, []);
                assert!(w.align_assisted_head(6).is_err(), "it stays ended");
            }
        }
    }

    type Made = (Block, BlockId, TransactionRet);

    /// A block on top of `parent`. By its time it is of now, so its entry is fsynced at once.
    fn linked(rig: &Rig, height: i64, fork: u8, parent: &BlockId) -> Made {
        let (mut block, _, mut ret) = rig.make_block(height, fork);
        let raw = block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap();
        raw.parent_hash = parent.as_bytes().to_vec();
        raw.timestamp = 4_000_000_000_000 + height * 3000;
        ret.block_time_stamp = raw.timestamp;
        ret.transactioninfo[0].block_time_stamp = raw.timestamp;
        let id = tron_types::block_id_from_block(&block).unwrap();
        (block, id, ret)
    }

    /// The block is the last one of the chain now.
    fn becomes_last(rig: &Rig, (block, id, ret): &Made) {
        rig.persist(block, id, ret);
        let balances =
            fh::BlockApplied { block_id: id.as_bytes().to_vec(), trx_balances_complete: true, ..Default::default() };
        rig.txret.put(&balance_key(id.num() as i64), &balances.encode_to_vec()).unwrap();
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_block_header_number(id.num() as i64);
    }

    /// As a partner gives it, which is final.
    fn imported((block, id, ret): &Made) -> fh::BlockApplied {
        let mut event = entry_of(id.num() as i64, block, Some(ret), id.num() as i64);
        event.trx_balances_complete = true;
        event
    }

    /// The blocks a reader has who has followed the whole log: each on the one before it, and nothing
    /// taken back of what he was told to be final.
    fn followed(rig: &Rig, what: &str) -> Vec<Vec<u8>> {
        let (mut chain, mut told) = (Vec::<fh::BlockApplied>::new(), 0);
        for entry in rig.entries() {
            match entry.event.unwrap() {
                fh::entry::Event::Apply(a) => {
                    if let Some(last) = chain.last() {
                        assert_eq!((a.height, &a.parent_id), (last.height + 1, &last.block_id), "{what}");
                    }
                    assert!(a.solidified_height <= a.height, "{what}");
                    told = told.max(a.solidified_height);
                    chain.push(a);
                }
                fh::entry::Event::Unwind(u) => {
                    assert!(u.to_height >= told, "{what}");
                    chain.retain(|a| a.height <= u.to_height);
                }
            }
        }
        chain.into_iter().map(|a| a.block_id).collect()
    }

    /// The disk fails once while the log changes the branch: at the `UNWIND`, at the block after it, at
    /// the fsync, at a new file. The next block does not hide that, whichever way it comes and whether
    /// or not the node was started again: a reader has the blocks of the chain in the end.
    #[test]
    fn a_block_after_a_failed_write_does_not_hide_what_is_missing() {
        use tron_index::Fault::*;
        for assisted in [false, true] {
            for (fault, after) in [(Append, 0), (Append, 1), (Sync, 0), (Rotate, 0)] {
                for restart in [false, true] {
                    let what = format!("{fault:?} {after}, assisted {assisted}, restart {restart}");
                    let rig = Rig::new(&format!("failed-{fault:?}-{after}-{assisted}-{restart}"));
                    let mut w = rig.open();
                    let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
                    let old = linked(&rig, 2, 0, &one.1);
                    let two = linked(&rig, 2, 1, &one.1);
                    let three = linked(&rig, 3, 1, &two.1);
                    let four = linked(&rig, 4, 1, &three.1);
                    let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
                    for made in [&one, &old] {
                        becomes_last(&rig, made);
                        dp.save_latest_solidified_block_num(1);
                        w.on_block_applied(&made.0, &made.1, &made.2).unwrap();
                    }
                    w.inner.lock().unwrap().log.fail(fault, after);
                    let back = assisted.then_some(None);
                    let mut failed = 0;
                    for step in back.into_iter().chain([Some(&two), Some(&three), Some(&four)]) {
                        let done = match step {
                            None => {
                                dp.save_latest_block_header_number(1);
                                w.align_assisted_head(1)
                            }
                            Some(made) => {
                                becomes_last(&rig, made);
                                match assisted {
                                    true => w.import_apply(imported(made)),
                                    false => w.on_block_applied(&made.0, &made.1, &made.2),
                                }
                            }
                        };
                        if done.is_err() {
                            failed += 1;
                            if restart {
                                drop(w);
                                w = rig.open();
                            }
                        }
                    }
                    assert_eq!(failed, 1, "{what}");
                    let chain = [&one, &two, &three, &four].map(|made| made.1.as_bytes().to_vec());
                    assert_eq!(followed(&rig, &what), chain, "{what}");
                    assert_eq!(w.tail_handle().durable_seq(), rig.entries().len() as u64, "{what}");
                }
            }
        }
    }

    /// The chain has given up the name of the block that the log ends with. It is known all the same if
    /// the blocks above lead down to it, and so are those the log has missed. If they do not, that is
    /// neither agreement nor another branch: nothing is written, and the log has not ended.
    #[test]
    fn a_block_without_a_name_is_known_by_the_ones_above_it_or_not_at_all() {
        let gone_on: &[(char, i64)] = &[('A', 3), ('A', 4), ('A', 5)];
        let filled: &[(char, i64)] = &[('U', 1), ('A', 2), ('A', 3), ('A', 4), ('A', 5)];
        let hole: &[(char, i64)] = &[('U', 1), ('A', 3), ('A', 4), ('A', 5)];
        let cases: [(u8, &[i64], &[i64], Option<&[(char, i64)]>); 7] = [
            (0, &[2], &[2], Some(gone_on)),
            (1, &[2], &[], Some(filled)),
            (1, &[2], &[2], Some(hole)),
            (1, &[2, 3], &[], Some(filled)),
            (0, &[2, 3], &[2, 3], None),
            (1, &[2, 3], &[2, 3], None),
            // Another block 2, and whether block 1 is the same is not known.
            (1, &[1, 2], &[2], None),
        ];
        for (fork, names, bodies, expected) in cases {
            for restart in [false, true] {
                let what = format!("fork {fork}, no names {names:?}, no bodies {bodies:?}, restart {restart}");
                let rig = Rig::new("no-name");
                let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
                let w = rig.open();
                let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
                let old = linked(&rig, 2, 0, &one.1);
                let two = linked(&rig, 2, fork, &one.1);
                let three = linked(&rig, 3, fork, &two.1);
                let four = linked(&rig, 4, fork, &three.1);
                let five = linked(&rig, 5, fork, &four.1);
                for made in [&one, &old] {
                    becomes_last(&rig, made);
                    dp.save_latest_solidified_block_num(1);
                    w.on_block_applied(&made.0, &made.1, &made.2).unwrap();
                }
                for made in [&two, &three, &four, &five] {
                    becomes_last(&rig, made);
                    if made.1 == three.1 {
                        w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
                        assert!(w.on_block_applied(&made.0, &made.1, &made.2).is_err());
                    }
                }
                dp.save_latest_solidified_block_num(4);
                let chain = [&one, &two, &three, &four, &five];
                let mut gone = Vec::new();
                for (backend, heights) in [(&rig.block_index, names), (&rig.blocks, bodies)] {
                    for height in heights {
                        let key = match Arc::ptr_eq(backend, &rig.blocks) {
                            true => chain[*height as usize - 1].1.as_bytes().to_vec(),
                            false => i64::to_be_bytes(*height).to_vec(),
                        };
                        gone.push((backend, key.clone(), backend.get(&key).unwrap().unwrap()));
                        backend.delete(&key).unwrap();
                    }
                }
                let mut w = Some(w);
                let goes_on = |w: &mut Option<FirehoseWriter>| {
                    if restart {
                        *w = None;
                        *w = Some(rig.try_open()?);
                    }
                    w.as_ref().unwrap().on_block_applied(&five.0, &five.1, &five.2)
                };
                let done = goes_on(&mut w);
                let after = match expected {
                    Some(after) => {
                        done.expect(&what);
                        after
                    }
                    None => {
                        let why = done.unwrap_err().to_string();
                        let left = names.last().unwrap() + 1;
                        for told in [format!("{:?} ends at 2", rig.dir), format!("left is {left}"), "Move".into()] {
                            assert!(why.contains(&told), "{what}: {why}");
                        }
                        assert_eq!(rig.entries().len(), 2, "{what}");
                        assert!(w.as_ref().is_none_or(|w| !w.has_ended()), "{what}");
                        for (backend, key, row) in gone {
                            backend.put(&key, &row).unwrap();
                        }
                        goes_on(&mut w).expect(&what);
                        if fork == 0 { gone_on } else { filled }
                    }
                };
                assert_eq!(&heights(&rig.entries())[2..], after, "{what}");
                if after != hole {
                    assert_eq!(followed(&rig, &what), chain.map(|made| made.1.as_bytes().to_vec()), "{what}");
                }
            }
        }
    }

    /// The log was begun above the final block of the chain. The block it goes back to is the last one
    /// that both have, and not to be looked for from the final one down.
    #[test]
    fn a_log_begun_above_the_final_block_goes_back_to_the_last_one_in_common() {
        for restart in [false, true] {
            let rig = Rig::new("begun-above");
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            let mut below = BlockId::from_raw([0; 32]);
            for h in 1..=5 {
                let made = linked(&rig, h, 0, &below);
                becomes_last(&rig, &made);
                below = made.1;
            }
            dp.save_latest_solidified_block_num(1);
            let mut w = rig.open();
            let six = linked(&rig, 6, 0, &below);
            let old = linked(&rig, 7, 0, &six.1);
            let seven = linked(&rig, 7, 1, &six.1);
            let eight = linked(&rig, 8, 1, &seven.1);
            for made in [&six, &old, &seven, &eight] {
                becomes_last(&rig, made);
                let fails = made.1 == seven.1;
                if fails {
                    w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
                }
                assert_eq!(w.on_block_applied(&made.0, &made.1, &made.2).is_err(), fails);
                if fails && restart {
                    drop(w);
                    w = rig.open();
                }
            }
            assert!(!w.has_ended());
            let chain = [&six, &seven, &eight].map(|made| made.1.as_bytes().to_vec());
            assert_eq!(followed(&rig, "begun above"), chain);
        }
    }

    /// The chain has changed its branch below the block a young log begins with, and nothing of the log
    /// was told to be final. There is no block in common in it, and all of it is taken back: a failed
    /// write or a new start in between tells its readers nothing else than the change alone does. That
    /// holds only while its first entry is there: before it there could be a block in common.
    #[test]
    fn a_young_log_of_another_branch_goes_back_before_its_first_block() {
        // The chain has 1 to 5 before the log, and the log 6 and 7.
        for from in [6, 5, 3, 2] {
            for (told, older_gone, no_body) in [(1, false, false), (6, false, false), (1, true, false), (1, false, true)] {
                let mut without_fault = None;
                for way in ["no fault", "settled", "opened"] {
                    let what = format!("from {from}, told {told}, older gone {older_gone}, no body {no_body}, {way}");
                    let rig = Rig::new("young-other");
                    let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
                    let mut chain = vec![linked(&rig, 1, 0, &BlockId::from_raw([0; 32]))];
                    for h in 2..=7 {
                        chain.push(linked(&rig, h, 0, &chain.last().unwrap().1));
                    }
                    if older_gone {
                        std::fs::write(rig.dir.join(format!("firehose-{:020}.fhlog", 5)), b"TRNFH001").unwrap();
                    }
                    let mut w = None;
                    for made in &chain {
                        let height = made.1.num() as i64;
                        becomes_last(&rig, made);
                        dp.save_latest_solidified_block_num(if height == 7 { told } else { 1 });
                        if height >= 6 {
                            w.get_or_insert_with(|| rig.open()).on_block_applied(&made.0, &made.1, &made.2).unwrap();
                        }
                    }
                    let mut w = w.unwrap();
                    if no_body {
                        rig.blocks.delete(chain[4].1.as_bytes()).unwrap();
                    }
                    chain.truncate(from as usize - 1);
                    let mut refused = false;
                    for h in from..=8 {
                        let made = linked(&rig, h, 1, &chain.last().unwrap().1);
                        becomes_last(&rig, &made);
                        let fails = h == from && way != "no fault";
                        if fails {
                            w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
                        }
                        let done = w.on_block_applied(&made.0, &made.1, &made.2);
                        assert!(done.is_ok() || fails, "{what}: {done:?}");
                        chain.push(made);
                        if h == from && way == "opened" {
                            drop(w);
                            match rig.try_open() {
                                Ok(opened) => w = opened,
                                Err(_) => {
                                    refused = true;
                                    break;
                                }
                            }
                        } else {
                            refused = w.has_ended();
                        }
                    }
                    let entries = heights(&rig.entries());
                    // Without a fault the log knows by itself where to go, whatever is gone.
                    let refuses = from < 6 && (told == 6 || older_gone && way != "no fault");
                    let refuses = refuses || from == 6 && told == 6;
                    assert_eq!(refused, refuses, "{what}: {entries:?}");
                    if refuses {
                        assert_eq!(entries, [('A', 6), ('A', 7)], "{what}");
                        continue;
                    }
                    let held = followed(&rig, &what);
                    let expected: Vec<_> = chain.iter().map(|made| made.1.as_bytes().to_vec()).collect();
                    assert!(expected.ends_with(&held) && held.len() >= 3, "{what}: {entries:?}");
                    if !no_body {
                        assert_eq!(&entries, without_fault.get_or_insert(entries.clone()), "{what}");
                    }
                }
            }
        }
    }

    /// After that the log holds nothing: whatever the chain does meanwhile, and however often the node
    /// is started, it stays as it is until the next block. It says so only of itself: with older files
    /// gone, or with a final block among those taken back, there is more that readers can have.
    #[test]
    fn a_young_log_that_was_taken_back_whole_goes_on_after_any_start() {
        for way in ["again", "twice", "changed below", "settled", "settled, changed below"] {
            let rig = Rig::new("holds-nothing");
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            let next = |chain: &mut Vec<Made>, fork: u8| {
                chain.push(linked(&rig, chain.len() as i64 + 1, fork, &chain.last().map_or(BlockId::from_raw([0; 32]), |last| last.1)));
                becomes_last(&rig, chain.last().unwrap());
            };
            let mut chain = Vec::new();
            for _ in 1..=5 {
                next(&mut chain, 0);
            }
            dp.save_latest_solidified_block_num(1);
            let w = rig.open();
            let give = |w: &FirehoseWriter, chain: &[Made]| {
                let (block, id, ret) = chain.last().unwrap();
                w.on_block_applied(block, id, ret)
            };
            for _ in 6..=7 {
                next(&mut chain, 0);
                give(&w, &chain).unwrap();
            }
            drop(w);
            chain.truncate(4);
            for _ in 5..=8 {
                next(&mut chain, 1);
            }
            let mut w = rig.open();
            let taken_back = [('A', 6), ('A', 7), ('U', 4)];
            assert_eq!(heights(&rig.entries()), taken_back, "{way}");
            if way.starts_with("settled") {
                next(&mut chain, 1);
                w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
                assert!(give(&w, &chain).is_err(), "{way}");
            }
            if way.ends_with("changed below") {
                chain.truncate(2);
                for height in 3..=8 {
                    next(&mut chain, 2);
                    if way.starts_with("settled") {
                        give(&w, &chain).expect(way);
                    } else if height == 3 {
                        // Also while the chain is below the block the log has gone back to.
                        drop(w);
                        w = rig.open();
                    }
                }
            }
            if !way.starts_with("settled") {
                for _ in 0..if way == "twice" { 2 } else { 1 } {
                    drop(w);
                    w = rig.try_open().map_err(|e| e.to_string()).expect(way);
                    assert_eq!(heights(&rig.entries()), taken_back, "{way}");
                }
            }
            next(&mut chain, 1);
            give(&w, &chain).expect(way);
            assert!(!w.has_ended(), "{way}");
            let from = if way == "settled, changed below" { 3 } else { 5 };
            let expected: Vec<_> = chain[from - 1..].iter().map(|made| made.1.as_bytes().to_vec()).collect();
            assert_eq!(followed(&rig, way), expected, "{way}");
        }

        for (first_seq, told, opens) in [(1, 1, true), (5, 1, false), (1, 6, false)] {
            let rig = Rig::new("holds-something");
            if first_seq > 1 {
                std::fs::write(rig.dir.join(format!("firehose-{first_seq:020}.fhlog")), b"TRNFH001").unwrap();
            }
            let mut log = FirehoseLogWriter::open(&rig.dir, u64::MAX).unwrap();
            let mut last = BlockId::from_raw([0; 32]);
            for height in 1..=7 {
                let made = linked(&rig, height, 0, &last);
                last = made.1;
                becomes_last(&rig, &made);
                if height > 5 {
                    let apply = entry_of(height, &made.0, Some(&made.2), if height == 7 { told } else { 1 });
                    log.append(&fh::Entry { seq: log.next_seq(), event: Some(fh::entry::Event::Apply(apply)) }.encode_to_vec()).unwrap();
                }
            }
            let unwind = fh::entry::Event::Unwind(fh::Unwind { to_height: 4 });
            log.append(&fh::Entry { seq: log.next_seq(), event: Some(unwind) }.encode_to_vec()).unwrap();
            log.sync().unwrap();
            drop(log);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
            assert_eq!(rig.try_open().is_ok(), opens, "first {first_seq}, told {told}");
            assert_eq!(rig.entries().len(), 3);
        }
    }

    /// What is kept under the id of a block must be that very block, and what is kept as the results of
    /// a height those of its transactions. Else it proves nothing and goes to no reader, whether the
    /// index names the block or not. An id is of all the bytes of the header, also those of fields that
    /// are not known.
    #[test]
    fn a_block_kept_in_the_place_of_another_is_neither_proof_nor_entry() {
        // Another body where the way down begins, or where the index has the name, each with its own
        // results, so that these do not give it away. Then the results alone.
        for (case, told) in [
            ("proof", "another block is kept as"),
            ("entry", "another block is kept as"),
            ("results", "are of another block"),
            ("fields", ""),
        ] {
            for restart in [false, true] {
                let what = format!("{case}, restart {restart}");
                let rig = Rig::new("in-place-of");
                let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
                let mut w = rig.open();
                let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
                let old = linked(&rig, 2, 0, &one.1);
                let old3 = linked(&rig, 3, 0, &old.1);
                // The chain has another block 2 only where that has to be seen.
                let two = if case == "proof" { linked(&rig, 2, 1, &one.1) } else { old.clone() };
                let (mut block3, _, ret3) = linked(&rig, 3, 1, &two.1);
                // Field 99, which no build knows.
                let raw = block3.block_header.as_mut().unwrap().raw_data.as_mut().unwrap();
                raw.unparsed_fields = vec![0x9a, 0x06, 0x01, b'x'];
                let three = (block3.clone(), tron_types::block_id_from_block(&block3).unwrap(), ret3);
                let four = linked(&rig, 4, 1, &three.1);
                for made in [&one, &old] {
                    becomes_last(&rig, made);
                    dp.save_latest_solidified_block_num(1);
                    w.on_block_applied(&made.0, &made.1, &made.2).unwrap();
                }
                w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
                becomes_last(&rig, &two);
                becomes_last(&rig, &three);
                assert!(w.on_block_applied(&three.0, &three.1, &three.2).is_err());
                becomes_last(&rig, &four);
                dp.save_latest_solidified_block_num(3);
                if case == "proof" || case == "fields" {
                    rig.block_index.delete(&2i64.to_be_bytes()).unwrap();
                }
                let rets = TransactionRetStore::new(rig.txret.clone());
                if case != "fields" {
                    rets.put(3, &old3.2).unwrap();
                }
                if case == "proof" || case == "entry" {
                    BlockStore::new(rig.blocks.clone()).put(&three.1, &old3.0).unwrap();
                }
                let mut go_on = || {
                    if restart {
                        w = rig.try_open()?;
                    }
                    w.on_block_applied(&four.0, &four.1, &four.2)
                };
                if case != "fields" {
                    let why = go_on().expect_err(&what).to_string();
                    assert!(why.contains(told), "{what}: {why}");
                    assert_eq!(followed(&rig, &what).last().unwrap(), &old.1.as_bytes().to_vec(), "{what}");
                    BlockStore::new(rig.blocks.clone()).put(&three.1, &three.0).unwrap();
                    rets.put(3, &three.2).unwrap();
                }
                go_on().expect(&what);
                let chain = [&one, &two, &three, &four].map(|made| made.1.as_bytes().to_vec());
                assert_eq!(followed(&rig, &what), chain, "{what}");
                let told = rig.entries().into_iter().filter_map(|entry| match entry.event {
                    Some(fh::entry::Event::Apply(a)) if a.block_id == chain[2] => Some(a.txs[0].txid.clone()),
                    _ => None,
                });
                assert_eq!(told.collect::<Vec<_>>(), [three.2.transactioninfo[0].id.clone()], "{what}");
            }
        }
    }

    /// The one entry that a block of this height has in the log.
    fn entry_at(rig: &Rig, height: i64) -> fh::BlockApplied {
        let mut found = rig.entries().into_iter().filter_map(|entry| match entry.event {
            Some(fh::entry::Event::Apply(a)) if a.height == height => Some(a),
            _ => None,
        });
        let entry = found.next().unwrap();
        assert!(found.next().is_none());
        entry
    }

    /// Results are kept by height, and those of another branch can be of the same transactions. The
    /// height and the time tell them apart, of the row and of each result in it. The block and what
    /// comes after it go to no reader until its own results are there.
    #[test]
    fn results_of_another_branch_with_the_same_transactions_are_not_told() {
        for case in ["time", "height", "time of a result", "height of a result", "time of one without id", "one too many"] {
            for restart in [false, true] {
                let what = format!("{case}, restart {restart}");
                let rig = Rig::new("same-transactions");
                let mut w = rig.open();
                let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
                let mut two = linked(&rig, 2, 0, &one.1);
                two.2.transactioninfo[0].fee = 777;
                let three = linked(&rig, 3, 0, &two.1);
                becomes_last(&rig, &one);
                DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
                w.on_block_applied(&one.0, &one.1, &one.2).unwrap();
                becomes_last(&rig, &two);
                becomes_last(&rig, &three);
                let mut other = two.2.clone();
                let info = &mut other.transactioninfo[0];
                match case {
                    "time" => other.block_time_stamp -= 3000,
                    "height" => other.block_number += 1,
                    "time of a result" => info.block_time_stamp -= 3000,
                    "height of a result" => info.block_number += 1,
                    "time of one without id" => {
                        info.id.clear();
                        info.block_time_stamp -= 3000;
                    }
                    _ => other.transactioninfo.push(two.2.transactioninfo[0].clone()),
                }
                let rets = TransactionRetStore::new(rig.txret.clone());
                rets.put(2, &other).unwrap();
                let mut go_on = || {
                    if restart {
                        w = rig.open();
                    }
                    w.on_block_applied(&three.0, &three.1, &three.2)
                };
                let why = go_on().expect_err(&what).to_string();
                assert!(why.contains("are of another block"), "{what}: {why}");
                assert_eq!(heights(&rig.entries()), [('A', 1)], "{what}");
                rets.put(2, &two.2).unwrap();
                go_on().expect(&what);
                assert_eq!(followed(&rig, &what), [&one, &two, &three].map(|made| made.1.as_bytes().to_vec()), "{what}");
                let told = entry_at(&rig, 2);
                assert_eq!((told.txinfo_missing, told.txs[0].fee), (false, 777), "{what}");
            }
        }
    }

    /// Gives the row once that it is told to, and then fails.
    struct GivesOnce(MemBackend, Mutex<(Vec<u8>, bool)>);

    impl KvBackend for GivesOnce {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            let mut once = self.1.lock().unwrap();
            if once.0 == key && std::mem::replace(&mut once.1, true) {
                return Err(tron_chainbase::KvError::Backend("read a second time".into()));
            }
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
    }

    /// The id of a transaction is of the bytes it came in, also of fields that are not known. The entry
    /// has it from there, from one read, whether there are results or not. A result without an id is
    /// told as missing: neither java nor this node writes one.
    #[test]
    fn a_transaction_is_told_by_the_id_of_its_bytes() {
        for way in ["at once", "filled in", "filled in after a start"] {
            for case in ["complete", "no row", "no id", "no result"] {
                if (way, case) == ("at once", "no row") {
                    continue;
                }
                let what = format!("{way}, {case}");
                let blocks = Arc::new(GivesOnce(MemBackend::new(), Mutex::default()));
                let rig = Rig { blocks: blocks.clone(), ..Rig::new("own-bytes") };
                let mut w = rig.open();
                let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
                let mut two = linked(&rig, 2, 0, &one.1);
                let three = linked(&rig, 3, 0, &two.1);
                // Field 20, which no build knows. The block that was read is without it.
                let mut raw = two.0.transactions[0].raw_data.as_ref().unwrap().encode_to_vec();
                raw.extend([0xa0, 0x01, 0x03]);
                let id = tron_crypto::hash::sha256(&raw).to_vec();
                let (mut tx, mut row) = (Vec::new(), Vec::new());
                tron_proto::wire::put_bytes(&mut tx, 1, &raw);
                tron_proto::wire::put_bytes(&mut row, 1, &tx);
                tron_proto::wire::put_bytes(&mut row, 2, &two.0.block_header.as_ref().unwrap().encode_to_vec());
                two.2.transactioninfo[0].id = id.clone();
                match case {
                    "no id" => two.2.transactioninfo[0].id.clear(),
                    "no result" => two.2.transactioninfo.clear(),
                    _ => {}
                }
                becomes_last(&rig, &one);
                DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
                w.on_block_applied(&one.0, &one.1, &one.2).unwrap();
                becomes_last(&rig, &two);
                BlockStore::new(rig.blocks.clone()).put_raw(&two.1, &row).unwrap();
                let last = if way == "at once" { &two } else { &three };
                if way != "at once" {
                    becomes_last(&rig, &three);
                }
                if case == "no row" {
                    rig.txret.delete(&2i64.to_be_bytes()).unwrap();
                }
                if way == "filled in after a start" {
                    w = rig.open();
                }
                *blocks.1.lock().unwrap() = (two.1.as_bytes().to_vec(), false);
                w.on_block_applied(&last.0, &last.1, &last.2).expect(&what);
                let told = entry_at(&rig, 2);
                assert_eq!(told.txs.len(), 1, "{what}");
                assert_eq!(told.txs[0].txid, id, "{what}");
                assert_eq!((told.txinfo_missing, told.tx_fees_complete), (case != "complete", case == "complete"), "{what}");
            }
        }
    }

    /// java writes no results of a block without transactions, and leaves there those of a block that
    /// was of this height before (`Manager.applyBlock`). They say nothing of the one that is there now.
    #[test]
    fn results_left_at_the_height_of_a_block_without_transactions_are_not_asked() {
        for restart in [false, true] {
            let rig = Rig::new("without-transactions");
            let mut w = rig.open();
            let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
            let left = linked(&rig, 2, 1, &one.1);
            let mut two = linked(&rig, 2, 0, &one.1);
            two.0.transactions.clear();
            let three = linked(&rig, 3, 0, &two.1);
            becomes_last(&rig, &one);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
            w.on_block_applied(&one.0, &one.1, &one.2).unwrap();
            becomes_last(&rig, &two);
            TransactionRetStore::new(rig.txret.clone()).put(2, &left.2).unwrap();
            becomes_last(&rig, &three);
            if restart {
                w = rig.open();
            }
            w.on_block_applied(&three.0, &three.1, &three.2).unwrap();
            let chain = [&one, &two, &three].map(|made| made.1.as_bytes().to_vec());
            assert_eq!(followed(&rig, "without transactions"), chain);
            let told = entry_at(&rig, 2);
            assert!(told.txs.is_empty() && !told.txinfo_missing);
        }
    }

    /// History gives up no name from the final height on. One that is missing there is a fault of the
    /// stores, and the blocks above it can still go: they tell nothing for good. The log waits, and goes
    /// on when they are final, with the block of the branch that the chain has then.
    #[test]
    fn a_name_missing_above_the_final_height_is_not_told_by_blocks_that_can_go() {
        for restart in [false, true] {
            let rig = Rig::new("above-final");
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            let mut w = rig.open();
            let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
            let two = linked(&rig, 2, 0, &one.1);
            for made in [&one, &two] {
                becomes_last(&rig, made);
                dp.save_latest_solidified_block_num(1);
                w.on_block_applied(&made.0, &made.1, &made.2).unwrap();
            }
            let mut give = |made: &Made| {
                if restart {
                    w = rig.open();
                }
                w.on_block_applied(&made.0, &made.1, &made.2)
            };
            let three_row = 3i64.to_be_bytes();
            let mut chain = vec![one, two];
            for fork in [0, 1] {
                chain.truncate(2);
                for height in 3..=5 {
                    chain.push(linked(&rig, height, fork, &chain.last().unwrap().1));
                    becomes_last(&rig, chain.last().unwrap());
                    // Block 3 the log has not got: with 4 and 5 it is a gap.
                    if height > 3 {
                        rig.block_index.delete(&three_row).unwrap();
                        let why = give(chain.last().unwrap()).expect_err("a block that can go is no proof").to_string();
                        assert!(why.contains("block 3 of the chain has no name"), "{why}");
                        assert_eq!(rig.entries().len(), 2);
                    }
                }
            }
            dp.save_latest_solidified_block_num(4);
            give(&chain[4]).unwrap();
            let expected: Vec<_> = chain.iter().map(|made| made.1.as_bytes().to_vec()).collect();
            assert_eq!(followed(&rig, "above the final height"), expected);
        }
    }

    /// Names can be missing in more than one place, and names below them can be left. Each gap is known
    /// from the block next above it or not at all, and says nothing of another one.
    #[test]
    fn every_gap_of_names_is_told_by_the_block_next_above_it() {
        // The log has 1 to `log`, `fork` the first block that the chain has another one of (9: none).
        // Then the names that are gone, the bodies that are gone, and what follows in the log.
        let filled = |from: i64| (from..=9).map(|h| ('A', h)).collect::<Vec<_>>();
        let cases: [(&str, i64, i64, &[i64], &[i64], Option<Vec<(char, i64)>>); 7] = [
            ("the end of the log", 3, 9, &[3], &[], Some(filled(4))),
            ("a block it has missed", 3, 9, &[5], &[], Some(filled(4))),
            ("both", 3, 9, &[3, 5, 6], &[], Some(filled(4))),
            ("only the first can be told", 3, 9, &[3, 6], &[7], Some([('A', 4), ('A', 5), ('A', 8), ('A', 9)].into())),
            ("only the second can be told", 3, 9, &[3, 6], &[4], None),
            ("the block in common", 5, 4, &[3], &[], Some([vec![('U', 3)], filled(4)].concat())),
            ("the one in common, and not the one above", 6, 4, &[3, 5], &[6], Some(
                [('U', 3), ('A', 4), ('A', 7), ('A', 8), ('A', 9)].into(),
            )),
        ];
        for (what, log, fork, names, bodies, expected) in cases {
            for (told, restart) in [(1, false), (1, true), (3, false), (3, true)] {
                let what = format!("{what}, told {told}, restart {restart}");
                let rig = Rig::new("gaps");
                let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
                let mut w = rig.open();
                let mut held = vec![linked(&rig, 1, 0, &BlockId::from_raw([0; 32]))];
                for height in 2..=log {
                    held.push(linked(&rig, height, 0, &held.last().unwrap().1));
                }
                for (height, made) in (1..).zip(&held) {
                    becomes_last(&rig, made);
                    // With 3 no block below the one in common will do.
                    dp.save_latest_solidified_block_num(if height == log { told } else { 1 });
                    w.on_block_applied(&made.0, &made.1, &made.2).unwrap();
                }
                w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
                let mut chain: Vec<Made> = held.into_iter().take_while(|made| (made.1.num() as i64) < fork).collect();
                while chain.len() < 9 {
                    let height = chain.len() as i64 + 1;
                    chain.push(linked(&rig, height, u8::from(height >= fork), &chain.last().unwrap().1));
                    becomes_last(&rig, chain.last().unwrap());
                    if height == 8 {
                        let made = chain.last().unwrap();
                        assert!(w.on_block_applied(&made.0, &made.1, &made.2).is_err());
                    }
                }
                dp.save_latest_solidified_block_num(8);
                for height in names {
                    rig.block_index.delete(&height.to_be_bytes()).unwrap();
                }
                for height in bodies {
                    rig.blocks.delete(chain[*height as usize - 1].1.as_bytes()).unwrap();
                }
                let mut go_on = || {
                    if restart {
                        w = rig.try_open()?;
                    }
                    let made = chain.last().unwrap();
                    w.on_block_applied(&made.0, &made.1, &made.2)
                };
                let done = go_on();
                let after = heights(&rig.entries())[log as usize..].to_vec();
                assert_eq!(done.is_ok(), expected.is_some(), "{what}: {done:?}");
                assert_eq!(after, expected.clone().unwrap_or_default(), "{what}");
            }
        }
    }

    /// Nothing of a new log is on the disk yet when a write fails, so nothing is left of it. It begins
    /// where it was to begin all the same, also when the chain has changed its branch below that or a
    /// partner gives the blocks now. What the chain had before the log was switched on stays out.
    #[test]
    fn a_new_log_begins_where_it_was_to_begin_after_a_failure() {
        // Blocks 1 to 3 are there before the log. `*` is a write that fails, `!` a log that cannot even
        // be put in order, `<` a partner's block and `|` the way back to one.
        for (steps, expected) in [
            ("*4a 5a", "4a 5a"),
            ("*4a *5a *6a 7a", "4a 5a 6a 7a"),
            ("4a *5a 6a", "4a 5a 6a"),
            ("4a 5a *5b 6b", "4a 5b 6b"),
            ("*4a 3b 4b", "3b 4b"),
            ("*4a *3b 4b", "3b 4b"),
            ("*4a !3b 4b", "3b 4b"),
            ("4a 5a *3b 4b", "3b 4b"),
            ("*4a <5a", "4a 5a"),
            ("*4a *5a |4a <5b", "4a 5b"),
            ("*4a *5a |2a <3b", "3b"),
            ("*4a |3a 4b", "4b"),
        ] {
            let rig = Rig::new("where-to-begin");
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            let mut made = std::collections::BTreeMap::<String, Made>::new();
            // Of long ago, so that not each is fsynced.
            let make = |made: &mut std::collections::BTreeMap<String, Made>, name: &str| -> Made {
                let (height, fork) = (i64::from(name.as_bytes()[0] - b'0'), name.as_bytes()[1]);
                let parent = [fork, b'a'].iter().find_map(|fork| made.get(&format!("{}{}", height - 1, *fork as char)));
                let parent = parent.map_or(BlockId::from_raw([0; 32]), |parent| parent.1);
                let (mut block, _, mut ret) = linked(&rig, height, fork - b'a', &parent);
                block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp = height * 3000;
                ret.block_time_stamp = height * 3000;
                ret.transactioninfo[0].block_time_stamp = height * 3000;
                let id = tron_types::block_id_from_block(&block).unwrap();
                made.insert(name.into(), (block, id, ret));
                made[name].clone()
            };
            for name in ["1a", "2a", "3a"] {
                becomes_last(&rig, &make(&mut made, name));
            }
            dp.save_latest_solidified_block_num(0);
            let w = rig.open();
            for step in steps.split(' ') {
                let (how, name) = step.split_at(step.len() - 2);
                let block = make(&mut made, name);
                becomes_last(&rig, &block);
                let file = rig.dir.join(format!("firehose-{:020}.fhlog", 1));
                let away = rig.dir.join("away");
                match how {
                    "*" => w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0),
                    "!" => std::fs::rename(&file, &away).unwrap(),
                    _ => {}
                }
                let done = match how {
                    "|" => w.may_align(block.1.num() as i64).and_then(|()| w.align_assisted_head(block.1.num() as i64)),
                    "<" => w.import_apply(imported(&block)),
                    _ => w.on_block_applied(&block.0, &block.1, &block.2),
                };
                assert_eq!(done.is_err(), matches!(how, "*" | "!"), "{steps}: {step}, {done:?}");
                if how == "!" {
                    std::fs::rename(&away, &file).unwrap();
                }
            }
            let expected: Vec<_> = expected.split(' ').map(|name| made[name].1.as_bytes().to_vec()).collect();
            assert_eq!(followed(&rig, steps), expected, "{steps}");
            assert_eq!(heights(&rig.entries())[0].0, 'A', "{steps}: there is nothing yet to take back");
        }
    }

    /// The name of a block cannot be read while the log looks for the last one it has in common with the
    /// chain. That is neither agreement nor conflict: it is asked again, before anything is written.
    /// But if the block above it, whose name can be read, is another than the one told to be final
    /// there, no name below is needed to see that this is not the chain of the log.
    #[test]
    fn a_name_that_was_not_read_is_asked_again_before_the_next_block() {
        let five_row = 5i64.to_be_bytes();
        for (told, bad) in [4, 5, 6].into_iter().flat_map(|told| [(told, Some(vec![1])), (told, None)]) {
            for way in ["block", "import", "align"] {
                let what = format!("told {told}, {way}, {bad:?}");
                let rig = kept_ahead(&format!("unread-{told}-{way}-{}", bad.is_some()), told);
                crate::critical_notifications::sent::take();
                let w = rig.open();
                rig.apply(&w, 4);
                rig.apply(&w, 5);
                let five = rig.block_index.get(&five_row).unwrap().unwrap();
                let six = rig.make_block(6, 1);
                becomes_last(&rig, &six);
                match &bad {
                    Some(row) => rig.block_index.put(&five_row, row).unwrap(),
                    None => rig.block_index.delete(&five_row).unwrap(),
                }
                let first = match way {
                    "block" => w.on_block_applied(&six.0, &six.1, &six.2),
                    "import" => w.import_apply(imported(&six)),
                    _ => w.align_assisted_head(5),
                };
                assert!(first.is_err() && !w.has_ended(), "{what}");
                assert_eq!(rig.entries().len(), 6, "{what}");
                let seven = rig.make_block(7, 1);
                becomes_last(&rig, &seven);
                if way == "import" && told == 6 {
                    assert!(w.may_import(8, &[0; 32]).is_err() && w.has_ended(), "{what}");
                }
                let next = w.on_block_applied(&seven.0, &seven.1, &seven.2);
                assert_eq!((next.is_ok(), w.has_ended()), (told == 6, told == 6), "{what}");
                assert_eq!(rig.entries().len(), 6, "{what}");

                rig.block_index.put(&five_row, &five).unwrap();
                w.on_block_applied(&seven.0, &seven.1, &seven.2).unwrap();
                assert_eq!(w.has_ended(), told == 6, "{what}");
                let after = heights(&rig.entries())[6..].to_vec();
                drop(w);
                if told == 6 {
                    assert_eq!(after, [], "{what}");
                    assert_eq!(crate::critical_notifications::sent::take(), ["node_firehose_log_ended"], "{what}");
                    assert!(rig.try_open().is_err(), "{what}");
                } else {
                    assert_eq!(after, [('U', 5), ('A', 6), ('A', 7)], "{what}");
                    rig.open();
                }
            }
        }
    }

    /// Blocks that the log has missed go out when the chain is far above them, also above its final
    /// block. No entry says that more is final than its own block, and that is what counts later.
    #[test]
    fn blocks_filled_in_later_are_final_as_far_as_they_go() {
        let rig = Rig::new("filled-in");
        let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
        let w = rig.open();
        let mut last = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
        let mut back = last.1;
        becomes_last(&rig, &last);
        dp.save_latest_solidified_block_num(1);
        w.on_block_applied(&last.0, &last.1, &last.2).unwrap();
        for height in 2..=540 {
            last = linked(&rig, height, 0, &last.1);
            becomes_last(&rig, &last);
            if height == 510 {
                back = last.1;
            }
        }
        dp.save_latest_solidified_block_num(520);
        w.on_block_applied(&last.0, &last.1, &last.2).unwrap();
        let told = |entry: &fh::Entry| match &entry.event {
            Some(fh::entry::Event::Apply(a)) => (a.height, a.solidified_height),
            other => panic!("{other:?}"),
        };
        let entries = rig.entries();
        assert_eq!(entries.last().map(told), Some((513, 513)));
        assert_eq!(w.tail_handle().durable_seq(), 513);
        assert_eq!(w.inner.lock().unwrap().told_final, 513);
        drop(w);
        dp.save_latest_block_header_number(510);
        dp.save_latest_solidified_block_num(509);
        let w = rig.open();
        let other = linked(&rig, 511, 1, &back);
        becomes_last(&rig, &other);
        w.on_block_applied(&other.0, &other.1, &other.2).unwrap();
        assert!(w.has_ended());
        assert_eq!(rig.entries().len(), entries.len());
    }

    /// While the disk refuses the log for long, silence would look like a quiet network once more. Its
    /// readers are told to come again and the operator is told once; then it goes on by itself.
    #[tokio::test]
    async fn a_log_that_cannot_be_written_for_long_tells_so_and_goes_on_by_itself() {
        use futures::StreamExt as _;
        use tron_grpc::{firehose::FirehoseService, firehose_proto::firehose_server::Firehose as _};
        crate::critical_notifications::sent::take();
        let rig = Rig::new("stuck");
        let w = rig.open();
        let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
        becomes_last(&rig, &one);
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
        w.on_block_applied(&one.0, &one.1, &one.2).unwrap();
        let service = FirehoseService::new(w.tail_handle());
        let tail = || async {
            let request = fh::TailRequest { from_seq: 2, ..Default::default() };
            service.tail(tonic::Request::new(request)).await.unwrap().into_inner()
        };
        let limit = std::time::Duration::from_secs(10);
        let mut waiting = tail().await;
        let mut chain = vec![one.1];
        for height in 2..=30 {
            let made = linked(&rig, height, 0, chain.last().unwrap());
            becomes_last(&rig, &made);
            chain.push(made.1);
            let fails = height <= 25;
            if fails {
                w.inner.lock().unwrap().log.fail(tron_index::Fault::Append, 0);
            }
            assert_eq!(w.on_block_applied(&made.0, &made.1, &made.2).is_err(), fails, "{height}");
            if height == 20 {
                tokio::task::yield_now().await;
                assert!(futures::poll!(waiting.next()).is_pending(), "nobody is sent away for a moment's error");
                assert_eq!(crate::critical_notifications::sent::take(), Vec::<&str>::new());
            }
            if height == 21 {
                for mut stream in [std::mem::replace(&mut waiting, tail().await), tail().await] {
                    let why = tokio::time::timeout(limit, stream.next()).await.expect("silence").unwrap().unwrap_err();
                    assert_eq!(why.code(), tonic::Code::Unavailable);
                    assert!(stream.next().await.is_none());
                }
            }
        }
        assert_eq!(crate::critical_notifications::sent::take(), ["node_firehose_log_stuck"]);
        assert_eq!(followed(&rig, "stuck"), chain.iter().map(|id| id.as_bytes().to_vec()).collect::<Vec<_>>());
        let mut stream = tail().await;
        for seq in 2..=30 {
            assert_eq!(tokio::time::timeout(limit, stream.next()).await.unwrap().unwrap().unwrap().seq, seq);
        }
        assert!(futures::poll!(stream.next()).is_pending());
    }

    /// A receiver that executes blocks itself for a while goes on asking whether the log would take an
    /// import. That puts the log in order, and says nothing of whether it can be written: only an entry
    /// on the disk does. A question that fails counts as a block does.
    #[test]
    fn a_question_does_not_hide_that_the_log_cannot_be_written() {
        use tron_index::Fault::*;
        let told = crate::critical_notifications::sent::take;
        told();
        let begun = |tag: &str| {
            let rig = Rig::new(tag);
            let w = rig.open();
            let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
            becomes_last(&rig, &one);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
            w.on_block_applied(&one.0, &one.1, &one.2).unwrap();
            (rig, w, one)
        };
        let stopped = |w: &FirehoseWriter| w.tail_handle().durable_and_stop().1.is_some();

        let (rig, w, mut last) = begun("asked");
        for height in 2..=27 {
            last = linked(&rig, height, 0, &last.1);
            becomes_last(&rig, &last);
            let fails = height <= 25;
            if fails {
                w.inner.lock().unwrap().log.fail(Append, 0);
            }
            assert_eq!(w.on_block_applied(&last.0, &last.1, &last.2).is_err(), fails, "{height}");
            for _ in 0..2 {
                assert_eq!(stopped(&w), (21..=25).contains(&height), "{height}");
                w.may_import(height + 1, &[0; 32]).unwrap();
            }
            assert_eq!(told(), if height == 21 { vec!["node_firehose_log_stuck"] } else { vec![] }, "{height}");
        }
        assert_eq!(rig.entries().len(), 27);

        let (rig, w, one) = begun("asked-in-vain");
        let two = linked(&rig, 2, 0, &one.1);
        becomes_last(&rig, &two);
        w.inner.lock().unwrap().log.fail(Append, 0);
        assert!(w.on_block_applied(&two.0, &two.1, &two.2).is_err());
        rig.block_index.put(&1i64.to_be_bytes(), &[1]).unwrap();
        for failed in 2..=22 {
            assert!(w.may_import(3, &[0; 32]).is_err());
            assert_eq!(stopped(&w), failed >= 20, "{failed}");
        }
        assert_eq!(told(), ["node_firehose_log_stuck"]);

        // Old blocks are not fsynced one by one. After a failure the next one is.
        let (rig, w, _) = begun("not-on-the-disk");
        for height in 2..=22 {
            let old = rig.make_block(height, 0);
            becomes_last(&rig, &old);
            let fails = height <= 21;
            match height {
                2 => w.inner.lock().unwrap().log.fail(Append, 0),
                // The first fsync is that of the log put in order.
                3..=21 => w.inner.lock().unwrap().log.fail(Sync, 1),
                _ => {}
            }
            assert_eq!(w.on_block_applied(&old.0, &old.1, &old.2).is_err(), fails, "{height}");
            assert_eq!(stopped(&w), height == 21, "{height}");
        }
        assert_eq!(told(), ["node_firehose_log_stuck"]);
        assert_eq!(w.tail_handle().durable_seq(), 22);
    }

    /// Readers of a log that has ended get what it has up to its end, and then why no more comes. One
    /// that is only kept waiting could not tell it from a quiet network.
    #[tokio::test]
    async fn readers_of_a_log_that_has_ended_are_told_why() {
        use futures::StreamExt as _;
        use tron_grpc::{firehose::FirehoseService, firehose_proto::firehose_server::Firehose as _};
        let rig = kept_ahead("ended-readers", 5);
        let w = rig.open();
        let service = FirehoseService::new(w.tail_handle());
        let tail = |from_seq: u64, from_height: Option<i64>| {
            let request = fh::TailRequest { from_seq, from_height, ..Default::default() };
            let service = &service;
            async move { service.tail(tonic::Request::new(request)).await.unwrap().into_inner() }
        };
        let mut waiting = tail(6, None).await;
        assert_eq!(waiting.next().await.unwrap().unwrap().seq, 6);
        for h in 4..=7 {
            rig.apply(&w, h);
        }
        assert_eq!(w.tail_handle().durable_seq(), 6, "7 is not on the disk yet");
        let (block, id, ret) = rig.make_block(5, 1);
        rig.persist(&block, &id, &ret);
        w.on_block_applied(&block, &id, &ret).unwrap();
        let told = std::time::Duration::from_secs(10);
        for (what, mut stream) in [("waiting", waiting), ("by seq", tail(7, None).await), ("by height", tail(0, Some(7)).await)] {
            let last = tokio::time::timeout(told, stream.next()).await.expect(what).unwrap().unwrap();
            assert_eq!(last.seq, 7, "{what}");
            let why = tokio::time::timeout(told, stream.next()).await.expect(what).unwrap().unwrap_err();
            assert_eq!(why.code(), tonic::Code::FailedPrecondition, "{what}");
            assert!(why.message().contains("told to be final"), "{what}: {why}");
            assert!(stream.next().await.is_none(), "{what}");
        }
        for mut stream in [tail(8, None).await, tail(0, Some(8)).await] {
            let why = tokio::time::timeout(told, stream.next()).await.unwrap().unwrap().unwrap_err();
            assert_eq!(why.code(), tonic::Code::FailedPrecondition);
        }

        // The end comes without a last entry: nothing else would wake a reader that has read all. On
        // this one thread it waits by the time it is asked again.
        let rig = kept_ahead("ended-quiet", 5);
        let w = rig.open();
        let service = FirehoseService::new(w.tail_handle());
        let request = fh::TailRequest { from_seq: 6, ..Default::default() };
        let mut waiting = service.tail(tonic::Request::new(request)).await.unwrap().into_inner();
        assert_eq!(waiting.next().await.unwrap().unwrap().seq, 6);
        assert!(futures::poll!(waiting.next()).is_pending());
        rig.apply(&w, 4);
        rig.persist(&block, &id, &ret);
        w.on_block_applied(&block, &id, &ret).unwrap();
        assert_eq!(w.tail_handle().durable_seq(), 6);
        let why = tokio::time::timeout(told, waiting.next()).await.expect("it waits for ever").unwrap().unwrap_err();
        assert_eq!(why.code(), tonic::Code::FailedPrecondition);
    }

    /// The block of a partner can be another one than the log has kept ahead at that height. It takes
    /// the place of what was not told to be final, and no other.
    #[test]
    fn an_imported_block_takes_the_place_of_one_kept_ahead_that_was_not_final() {
        for told in [4, 5] {
            let rig = kept_ahead(&format!("import-{told}"), told);
            let w = rig.open();
            rig.apply(&w, 4);
            assert!(w.may_import(5, rig.make_block(5, 0).1.as_bytes()).is_ok(), "the one it has");
            let (block, id, ret) = rig.make_block(5, 1);
            assert_eq!(w.may_import(5, id.as_bytes()).is_ok(), told == 4);
            rig.persist(&block, &id, &ret);
            let event = fh::BlockApplied {
                height: 5,
                block_id: id.as_bytes().to_vec(),
                solidified_height: 5,
                trx_balances_complete: true,
                ..Default::default()
            };
            let taken = w.import_apply(event);
            let after = heights(&rig.entries())[6..].to_vec();
            if told == 4 {
                taken.unwrap();
                assert_eq!(after, [('U', 4), ('A', 5)]);
            } else {
                assert!(taken.unwrap_err().to_string().contains("told to be final"));
                assert_eq!(after, []);
            }
        }
    }

    /// The last entry of a log can be an `UNWIND`, which names no block. What consumers were left
    /// with at its height is found in what comes before it.
    #[test]
    fn open_asks_for_the_block_an_unwind_has_left() {
        let rig = Rig::new("tail-unwind");
        let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
        let branch = |from: i64, fork: u8| {
            for h in from..=6 {
                let (block, id, ret) = rig.make_block(h, fork);
                rig.persist(&block, &id, &ret);
            }
        };
        {
            let w = rig.open();
            dp.save_latest_solidified_block_num(0);
            for h in 1..=6 {
                rig.apply(&w, h);
            }
        }
        dp.save_latest_solidified_block_num(3);
        branch(4, 1);
        drop(rig.open());
        // With the same block 3 below it the log is as it should be.
        drop(rig.open());
        assert_eq!(heights(&rig.entries())[6..], [('U', 3)]);
        branch(3, 2);
        let w = rig.open();
        assert_eq!(heights(&rig.entries())[6..], [('U', 3), ('U', 2)]);
        let (block, id, ret) = rig.make_block(7, 2);
        rig.persist(&block, &id, &ret);
        w.on_block_applied(&block, &id, &ret).unwrap();
        assert_eq!(heights(&rig.entries())[8..], [3, 4, 5, 6, 7].map(|h| ('A', h)));
    }

    /// All the blocks of the log were taken back, and nothing says which one the `UNWIND` has left. Its
    /// readers have no block of it either, so there is none that the chain could contradict.
    #[test]
    fn open_goes_on_from_a_block_that_nobody_has() {
        for named in [true, false] {
            let rig = Rig::new(&format!("unwind-below-{named}"));
            let (three, id3, ret) = rig.make_block(3, 0);
            rig.persist(&three, &id3, &ret);
            let w = rig.open();
            let (mut four, mut id4, ret) = rig.make_block(4, 0);
            if named {
                four.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().parent_hash = id3.as_bytes().to_vec();
                id4 = tron_types::block_id_from_block(&four).unwrap();
            }
            rig.persist(&four, &id4, &ret);
            w.on_block_applied(&four, &id4, &ret).unwrap();
            // Too large for the log, so that the `UNWIND` before it stays the last entry.
            let (other, id, ret) = rig.make_oversize_block(4, 1);
            rig.persist(&other, &id, &ret);
            w.on_block_applied(&other, &id, &ret).unwrap();
            drop(w);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(3);
            rig.open();
            let (block, id, ret) = rig.make_block(3, 1);
            rig.persist(&block, &id, &ret);
            rig.open();
            assert_eq!(heights(&rig.entries()), [('A', 4), ('U', 3)], "another block 3");
        }
    }

    /// On a young chain, where nothing is final yet, that block can be the genesis block.
    #[test]
    fn open_unwinds_a_young_log_to_the_genesis_block() {
        let rig = Rig::new("young");
        let (genesis, genesis_id, ret) = rig.make_block(0, 0);
        rig.persist(&genesis, &genesis_id, &ret);
        let first = |fork: u8| {
            let (mut block, _, ret) = rig.make_block(1, fork);
            block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().parent_hash = genesis_id.as_bytes().to_vec();
            let id = tron_types::block_id_from_block(&block).unwrap();
            rig.persist(&block, &id, &ret);
            (block, id, ret)
        };
        let (block, id, ret) = first(0);
        rig.open().on_block_applied(&block, &id, &ret).unwrap();
        first(1);
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(0);
        rig.open();
        assert_eq!(heights(&rig.entries()), [('A', 1), ('U', 0)]);
    }

    /// What the log has told to be final is never taken back: a chain with another block there is
    /// not the one of this log. Of what was not, all can go.
    #[test]
    fn open_takes_back_nothing_that_was_told_to_be_final() {
        for (tag, told, forked_from, head) in
            [("told-ahead", 4, 4, 4), ("told-level", 4, 4, 5), ("nothing-common", 0, 1, 4)]
        {
            let rig = Rig::new(tag);
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            {
                let w = rig.open();
                for h in 1..=5 {
                    if h == 5 {
                        dp.save_latest_solidified_block_num(told);
                    }
                    rig.apply(&w, h);
                }
            }
            for h in forked_from..=head {
                let (block, id, ret) = rig.make_block(h, 1);
                rig.persist(&block, &id, &ret);
            }
            dp.save_latest_block_header_number(head);
            dp.save_latest_solidified_block_num(4);
            assert_eq!(rig.try_open().is_ok(), told == 0, "{tag}");
            assert_eq!(heights(&rig.entries())[4..], [('A', 5), ('U', 0)][..if told == 0 { 2 } else { 1 }], "{tag}");
        }
    }

    /// Older builds wrote the chain's final height of that moment beside a block they filled in, above
    /// the block itself, and once also one that no chain writes. A reader took the block for final all
    /// the same, so the log does not go back below it. Of itself such a height is no reason to refuse.
    #[test]
    fn a_block_told_with_a_final_height_above_it_is_final() {
        for (told, back) in [(3, true), (4, false), (520, false), (i64::MAX, false)] {
            let rig = Rig::new(&format!("told-above-{told}"));
            let mut log = FirehoseLogWriter::open(&rig.dir, u64::MAX).unwrap();
            for height in 1..=4 {
                let (block, id, ret) = rig.make_block(height, 0);
                rig.persist(&block, &id, &ret);
                let apply = entry_of(height, &block, Some(&ret), if height == 4 { told } else { 0 });
                let entry = fh::Entry { seq: height as u64, event: Some(fh::entry::Event::Apply(apply)) };
                log.append(&entry.encode_to_vec()).unwrap();
            }
            log.sync().unwrap();
            drop(log);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(2);
            rig.open();
            assert_eq!(rig.entries().len(), 4);
            let (block, id, ret) = rig.make_block(4, 1);
            rig.persist(&block, &id, &ret);
            match rig.try_open() {
                Ok(_) => assert!(back, "{told}"),
                Err(e) => assert!(!back && e.to_string().contains("told to be final"), "{told}: {e}"),
            }
            assert_eq!(heights(&rig.entries())[4..], [('U', 3)][usize::from(!back)..], "{told}");
        }
    }

    /// A partner's block says no more either.
    #[test]
    fn an_entry_tells_no_final_height_above_its_block() {
        let rig = Rig::new("clamped");
        let w = rig.open();
        let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
        w.import_apply(fh::BlockApplied { solidified_height: i64::MAX, ..imported(&one) }).unwrap();
        let Some(fh::entry::Event::Apply(a)) = rig.entries().pop().unwrap().event else { panic!() };
        assert_eq!((a.solidified_height, w.inner.lock().unwrap().told_final), (1, 1));
    }

    /// A name that cannot be read says neither that the log agrees with the chain nor that it does
    /// not. Only one that history has given up, below the final height, is lawfully absent.
    #[test]
    fn open_takes_no_unreadable_name_for_an_absent_one() {
        let row = 5i64.to_be_bytes();
        // The log is of the chain's height, or ahead of it.
        for top in [5, 7] {
            let rig = Rig::new(&format!("unreadable-{top}"));
            {
                let w = rig.open();
                for h in 1..=top {
                    rig.apply(&w, h);
                }
            }
            let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
            dp.save_latest_block_header_number(5);
            dp.save_latest_solidified_block_num(3);
            let good = rig.block_index.get(&row).unwrap().unwrap();
            let other = rig.block_index.get(&4i64.to_be_bytes()).unwrap().unwrap();
            for bad in [Some(vec![1]), Some(other), None] {
                match &bad {
                    Some(bad) => rig.block_index.put(&row, bad).unwrap(),
                    None => rig.block_index.delete(&row).unwrap(),
                }
                assert!(rig.try_open().is_err(), "{top}: {bad:?}");
            }
            assert_eq!(rig.entries().len() as i64, top);
            rig.block_index.put(&row, &good).unwrap();
            let w = rig.open();
            // A receiver asks for the same name once more when it goes back to a block.
            rig.block_index.put(&row, &[1]).unwrap();
            assert_eq!(w.align_assisted_head(5).is_ok(), top == 5);
            assert_eq!(rig.entries().len() as i64, top);
        }
        // The chain has gone on without the log and has given up what the log ends with.
        let rig = Rig::new("given-up");
        let mut last = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
        becomes_last(&rig, &last);
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(0);
        rig.open().on_block_applied(&last.0, &last.1, &last.2).unwrap();
        for h in 2..=9 {
            last = linked(&rig, h, 0, &last.1);
            becomes_last(&rig, &last);
        }
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(8);
        rig.block_index.delete(&1i64.to_be_bytes()).unwrap();
        rig.open();
        assert_eq!(heights(&rig.entries()), [('A', 1)]);
    }

    /// A long chain whose final height was lost starts with 0 for it. That does not take back
    /// all that consumers have.
    #[test]
    fn open_does_not_unwind_a_long_chain_to_its_beginning() {
        let rig = Rig::new("final-zero");
        {
            let w = rig.open();
            for h in 20_001..=20_005 {
                rig.apply(&w, h);
            }
        }
        let (block, id, ret) = rig.make_block(20_005, 1);
        rig.persist(&block, &id, &ret);
        let dp = DynamicPropertiesStore::new(rig.dyn_props.clone());
        dp.save_latest_solidified_block_num(0);
        assert!(matches!(rig.try_open(), Err(IndexError::Corrupt(_))));
        assert_eq!(heights(&rig.entries()).last().copied(), Some(('A', 20_005)));
        dp.save_latest_solidified_block_num(20_003);
        rig.open();
        assert_eq!(heights(&rig.entries()).last().copied(), Some(('U', 20_004)));
    }

    /// A log head at `APPLY(N, B)` whose canonical id at height N is a
    /// DIFFERENT id B′ marks an abandoned branch: a tip reorg replaced
    /// block N and the executor committed B′ durably, but a crash landed
    /// before the log's UNWIND + APPLY(B′) were fsynced, so the torn tail
    /// was truncated and the log head is still the old-branch APPLY(N).
    /// Heights are equal, so a height-only reconciliation sees a no-op and
    /// would strand consumers on the orphaned block forever. Comparing the
    /// recorded block id to the canonical id catches it; open() must UNWIND
    /// to the last height at which both have the same id. When the ids match
    /// (no reorg) there is nothing to reconcile and open() stays a no-op.
    #[test]
    fn open_unwinds_equal_height_log_head_on_abandoned_branch() {
        // Divergent branch: the canonical id at the head height is
        // swapped out from under a log head that still records the old id.
        let rig = Rig::new("branch-swap");
        {
            let w = rig.open();
            for h in 1..=5 {
                rig.apply(&w, h);
            }
        }
        // The final height is below the fork, and is not where the log goes.
        DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(3);
        // The lost reorg: height 5's canonical id becomes B′, but the
        // consensus head stays at 5, so heights still match.
        let (b5b, id5b, ret5b) = rig.make_block(5, 1);
        let (_, id5a, _) = rig.make_block(5, 0);
        assert_ne!(
            id5a.as_bytes(),
            id5b.as_bytes(),
            "the two branches' height-5 ids must differ for the swap to be meaningful"
        );
        rig.persist(&b5b, &id5b, &ret5b);

        let w = rig.open();
        assert_eq!(heights(&rig.entries()).last().copied(), Some(('U', 4)));
        assert_eq!(w.counters().unwinds.load(Ordering::Relaxed), 1);
        drop(w);

        // Control: identical shape, but the canonical id at the head
        // height still equals what the log recorded (no reorg happened).
        let rig2 = Rig::new("branch-match");
        {
            let w = rig2.open();
            for h in 1..=5 {
                rig2.apply(&w, h);
            }
        }
        DynamicPropertiesStore::new(rig2.dyn_props.clone()).save_latest_solidified_block_num(3);
        let before = rig2.entries().len();
        let w2 = rig2.open();
        assert_eq!(
            rig2.entries().len(),
            before,
            "matching ids at equal heights: no reconciliation entry appended"
        );
        assert_eq!(w2.counters().unwinds.load(Ordering::Relaxed), 0);
    }

    /// A non-empty log whose head is above the recovered consensus head,
    /// combined with NO consensus head at all, means the firehose
    /// directory survived a wiped or replaced data directory. Auto-emitting
    /// `UNWIND(0)` would tell every consumer to delete all derived data, so
    /// open() must refuse rather than silently reconcile to nothing.
    #[test]
    fn open_refuses_a_log_head_above_an_absent_consensus_head() {
        let rig = Rig::new("mismatch-dir");
        {
            let w = rig.open();
            for h in 1..=5 {
                rig.apply(&w, h);
            }
        }
        // Reopen against a fresh/empty state store: no latest block header
        // number, so the consensus head reads as absent.
        let empty_dyn_props = mem();
        let res = FirehoseWriter::open(
            &rig.dir,
            u64::MAX,
            rig.blocks.clone(),
            rig.block_index.clone(),
            rig.txret.clone(),
            empty_dyn_props,
        );
        assert!(
            matches!(res, Err(IndexError::Corrupt(_))),
            "a log head above an absent consensus head must refuse to open, not auto-UNWIND"
        );
    }

    /// Of a block without transactions no results are asked, so a row left there that nobody can read
    /// is in nobody's way. Of one with transactions it is an error. Both for the next block and
    /// for a log that is opened again.
    #[test]
    fn the_results_of_a_block_without_transactions_are_not_read() {
        for (again, empty) in [(false, true), (true, true), (false, false), (true, false)] {
            let rig = Rig::new(&format!("results-not-read-{again}-{empty}"));
            let mut log = rig.open();
            let one = linked(&rig, 1, 0, &BlockId::from_raw([0; 32]));
            let mut two = linked(&rig, 2, 0, &one.1);
            if empty {
                two.0.transactions.clear();
            }
            let three = linked(&rig, 3, 0, &two.1);
            becomes_last(&rig, &one);
            DynamicPropertiesStore::new(rig.dyn_props.clone()).save_latest_solidified_block_num(1);
            log.on_block_applied(&one.0, &one.1, &one.2).unwrap();
            becomes_last(&rig, &two);
            rig.txret.put(&2i64.to_be_bytes(), &[0x80]).unwrap();
            if again {
                drop(log);
                log = rig.open();
            }
            becomes_last(&rig, &three);
            let told = log.on_block_applied(&three.0, &three.1, &three.2);
            assert_eq!(told.is_ok(), empty, "again {again}, empty {empty}: {told:?}");
        }
    }
}
