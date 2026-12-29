//! Offline block-apply (`replay-blocks` subcommand).
//!
//! A network-free counterpart to live p2p sync: it reads blocks from a
//! local file and applies each through the **identical** production
//! apply path the live sync uses (`SyncDriver::accept_block` →
//! validate `txTrieRoot`, push into the fork tree, execute every
//! transaction, commit, advance the head). The only difference from a
//! live run is the block *source* — a file instead of a peer — so the
//! timed window is pure apply (no fetch), directly comparable to
//! java-tron's offline `OracleReplay`.
//!
//! ## Block file format
//!
//! The same length-prefixed protobuf stream java-tron's `OracleFetch`
//! writes: a repeating sequence of
//!
//! ```text
//! [ int32 big-endian length ][ length bytes of Block protobuf ]
//! ```
//!
//! in ascending block order, EOF-terminated. The `length` bytes are the
//! canonical `Block` wire encoding (`Block.toByteArray()` from a
//! reference node's `getBlockByNum`), which is exactly what the
//! raw-bytes `txTrieRoot` check validates against.
//!
//! ## Behavior (mirrors `OracleReplay`)
//!
//! * Opens the data-dir (a snapshot that has already been imported).
//! * Reads frames in order. The file may begin before the snapshot head:
//!   blocks at or below it are **skipped**, and not compared with those in
//!   the data-dir. From the first one applied each block has to be the next.
//!   Replay stops after `--to`.
//! * Applies each remaining block via the production driver, honoring
//!   the `[vm] parallel_exec` switch (Block-STM) from the config as the
//!   daemon does. `[vm] pipelined_apply` does nothing here: the pipeline is
//!   of the batches a peer is synced by, a replay commits each block before
//!   the next.
//! * With `--verify` it is an error if a block was not applied, or if the file
//!   ends before a `--to` given; without it the replay stops there and says how
//!   far it came.
//! * Prints a final machine-parseable line:
//!   `replay-blocks: applied=N head=M`.

use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::path::Path;

use bytes::Bytes;
use tracing::{error, info, warn};

use crate::mempool_explore::decode_tx_summary;

use crate::config::NodeConfig;
use crate::storage::OpenedStores;
use crate::sync::{SyncConfig, SyncDriver};

/// Hard cap on a single frame's declared length (matches java-tron's
/// `OracleReplay`): a 64 MiB ceiling rejects a corrupt/desynced stream
/// before it tries to allocate a wild buffer.
const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

/// Result of an offline replay run.
pub struct ReplayReport {
    /// Number of blocks actually applied (extended the head).
    pub applied: u64,
    /// Number of blocks skipped at the beginning of the file because they
    /// were at or below the starting head.
    pub skipped: u64,
    /// Final head block number after the run.
    pub head: i64,
}

/// For a driver that applies what it is given and asks nobody.
pub(crate) fn without_peers(config: &NodeConfig, stores: &OpenedStores) -> SyncConfig {
    SyncConfig {
        peers: Vec::new(),
        max_blocks: None,
        tail_interval: std::time::Duration::from_secs(3),
        initial_backoff: std::time::Duration::from_secs(5),
        blocks_backend: stores.blocks.clone(),
        progress_log_interval: config.p2p.progress_log_interval,
        advertise_port: config.p2p.advertise_port,
        tip_test: false,
        p2p_rate_limits: config.rate_limiter.p2p.clone(),
        fetch_block_timeout: std::time::Duration::from_millis(200),
        fetch_inflight_per_peer: 64,
        peer_is_fast_forward: false,
        follow_tip: false,
    }
}

/// Why a replay failed.
#[derive(Debug)]
pub enum ReplayError {
    Storage(crate::storage::StorageError),
    Config(crate::config::ConfigError),
    Io(std::io::Error),
    /// The database is refused, as the node's own start refuses it.
    Start(crate::runtime::RunError),
    /// Asked to verify, it could not apply the file to its end or did not reach the
    /// limit given. The blocks before stay applied.
    Stopped { why: String, applied: u64, head: i64 },
    /// A block that was asked for could not be written.
    Dump { number: i64, why: String, written: u64 },
}

impl std::fmt::Display for ReplayError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReplayError::Storage(e) => write!(f, "open storage: {e}"),
            ReplayError::Config(e) => write!(f, "vm config: {e}"),
            ReplayError::Io(e) => write!(f, "block file: {e}"),
            ReplayError::Start(e) => write!(f, "{e}"),
            ReplayError::Stopped { why, applied, head } => {
                write!(f, "stopped after {applied} blocks, at head {head}: {why}")
            }
            ReplayError::Dump { number, why, written } => {
                write!(f, "block {number}: {why}; the file has the {written} blocks before it")
            }
        }
    }
}

impl std::error::Error for ReplayError {}

impl From<crate::storage::StorageError> for ReplayError {
    fn from(e: crate::storage::StorageError) -> Self {
        ReplayError::Storage(e)
    }
}

impl From<crate::runtime::RunError> for ReplayError {
    fn from(e: crate::runtime::RunError) -> Self {
        ReplayError::Start(e)
    }
}

impl From<std::io::Error> for ReplayError {
    fn from(e: std::io::Error) -> Self {
        ReplayError::Io(e)
    }
}

/// Read a single big-endian `int32` frame length. Returns `Ok(None)` on
/// a clean EOF (the stream terminator).
fn read_frame_len<R: Read>(r: &mut R) -> std::io::Result<Option<usize>> {
    let mut buf = [0u8; 4];
    let mut filled = 0;
    while filled < 4 {
        match r.read(&mut buf[filled..])? {
            0 if filled == 0 => return Ok(None), // clean EOF at a frame boundary
            0 => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "truncated frame length",
                ))
            }
            n => filled += n,
        }
    }
    Ok(Some(i32::from_be_bytes(buf) as usize))
}

/// Run an offline block replay.
///
/// Opens `config.data_dir`, builds a `SyncDriver` wired exactly like the
/// daemon's catch-up driver (same executor config, undo store, and
/// cross-store checkpoint), then applies blocks from `blocks_path` up to
/// and including `to`, or to the end of the file. Blocks at its beginning that
/// are at or below the opened head are skipped. With `verify` the results of the
/// transactions have to be those the blocks tell, all the blocks have to be
/// applied, and `to`, if given, has to be reached.
///
/// An empty database becomes one of the configured chain with its first block: the
/// genesis block is stored before it, and it has to be on that. Nothing else of the
/// genesis is, no accounts and no settings; a database for that is made by the node.
pub fn run_replay(
    config: &NodeConfig,
    blocks_path: &Path,
    to: Option<i64>,
    verify: bool,
) -> Result<ReplayReport, ReplayError> {
    // As the daemon does, before anything reads a fork table or a genesis account.
    tron_types::set_chain(config.chain.chain());
    let stores = OpenedStores::open_configured(&config.data_dir, &config.storage)?;
    let state = stores.to_state_backends();
    let checkpoint_dir = tron_chainbase::CheckPointV2::new(&config.data_dir);
    crate::runtime::recover_own_checkpoints(&stores, &checkpoint_dir)?;
    let begun = crate::runtime::verify_chain(config, &stores)?;
    crate::fork_stats::backfill_if_missing(&stores);
    let awaited = crate::final_blocks::awaited(&stores, &config.data_dir)?;
    if begun {
        crate::initial_properties::complete_final_height(&stores)?;
    }
    stores
        .chain_transactions()
        .complete(&tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone()))
        .map_err(crate::storage::StorageError::Store)?;

    // === Build the executor config, honoring [vm] parallel_exec ===
    // Mirror runtime.rs's `ExecConfig` derivation so the offline apply is
    // byte-identical to a live apply. `with_exec_config` (below) captures
    // the `parallel_exec` master switch; the per-block work gate inside
    // `accept_block` then turns Block-STM on/off per block exactly as the
    // daemon does.
    let vm = config.resolve_vm().map_err(ReplayError::Config)?;
    let exec_config = tron_executor::ExecConfig {
        save_internal_tx: vm.save_internal_tx,
        vm_trace: vm.vm_trace,
        save_featured_internal_tx: vm.save_featured_internal_tx,
        require_signature: true,
        require_fee_limit: true,
        verify_tx_trie: true, // SyncDriver forces this off; it owns the raw-bytes check.
        defer_store_fsync: false,
        parallel_exec: vm.parallel_exec,
        capture_state_deltas: false,
        // Off for a pure throughput benchmark; ON for divergence hunting /
        // narrow fix-verification (the `--verify` flag), so the offline
        // apply runs the same success/failure tripwire the live sync does.
        verify_contract_ret: verify,
        own_block: false,
    };

    // === Build the apply driver ===
    // No peers, no fetch pool, no leadership — this driver only ever
    // applies blocks handed to it directly. The state-affecting
    // attachments match the daemon's BlockSession (non-snapshot-reorg)
    // catch-up path: undo store + cross-store checkpoint + strict
    // per-tx ref_block validation. P2p/observability attachments
    // (metrics, mempool, pubsub, index hook) are intentionally omitted —
    // they never change committed state.
    let sync_config = without_peers(config, &stores);
    let mut driver = SyncDriver::new(state, sync_config)
        .with_undo_store(stores.block_undo.clone())
        .with_checkpoint(checkpoint_dir.clone())
        .with_exec_config(exec_config)
        .with_strict_ref_block_check()
        .awaiting_final_blocks(awaited);

    let start_head = driver.try_head_number().map_err(crate::storage::StorageError::Store)?;
    info!(
        head = start_head,
        blocks = %blocks_path.display(),
        ?to,
        parallel_exec = vm.parallel_exec,
        "offline replay starting"
    );

    // === Apply loop ===
    let file = File::open(blocks_path)?;
    let mut reader = BufReader::with_capacity(1 << 20, file);

    let mut prev_id = driver.resume_head();
    let mut last_block_ts = 0i64;
    let mut applied = 0u64;
    let mut skipped = 0u64;
    let mut head = start_head;
    let t0 = std::time::Instant::now();

    // The end of the file is a fault only before a limit that was given.
    let ended = |head: i64| {
        to.filter(|to| head < *to).map(|to| format!("the blocks end at {head}, before block {to}"))
    };
    // What kept it from the limit or from the end of the file, if anything did.
    let fault: Option<String> = loop {
        let len = match read_frame_len(&mut reader)? {
            None => break ended(head), // clean EOF
            Some(0) if reader.fill_buf()?.is_empty() => break ended(head), // explicit 0-length terminator
            Some(0) => break Some("an empty frame before the end of the file".into()),
            Some(len) => len,
        };
        if len > MAX_FRAME_LEN {
            break Some(format!("a frame of {len} bytes, more than a block may have"));
        }
        let mut raw = vec![0u8; len];
        reader.read_exact(&mut raw)?;

        // The file may be of any origin: as from a peer.
        let knows_pq = tron_chainbase::fork::chain_knows_pq();
        let Some((block, kept)) = tron_types::wire::receive_block(&raw, knows_pq) else {
            break Some("a block that cannot be read".into());
        };
        let raw = kept.unwrap_or(raw);
        let header = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
        let Some(block_num) = header.map(|r| r.number).filter(|number| *number >= 0) else {
            break Some("a block without a number".into());
        };

        // Skip blocks at or below the starting head (the file may begin
        // before the snapshot head — `OracleReplay` does the same).
        if applied == 0 && block_num <= head {
            skipped += 1;
            continue;
        }
        // The database may have been at the limit from the start.
        if to.is_some_and(|to| head >= to) {
            info!(?to, next = block_num, "reached --to; stopping replay");
            break None;
        }
        // Asked here: on an empty database the driver takes any block for the first.
        if block_num != head + 1 {
            break Some(format!("block {block_num} comes after block {head}"));
        }
        if !begun && applied == 0 {
            let genesis = tron_types::genesis_block_id(&config.chain.chain().genesis_inputs());
            if header.is_none_or(|raw| raw.parent_hash != genesis.as_bytes()) {
                let chain = config.chain.chain().name();
                break Some(format!("block {block_num} is not on the genesis block of `{chain}`"));
            }
            crate::runtime::store_genesis_block(&stores, config.chain.chain())?;
            crate::initial_properties::complete_final_height(&stores)?;
        }

        // Apply through the production path. `apply_block` consumes the
        // original wire bytes for the raw-bytes txTrieRoot check.
        let total_applied =
            driver.replay_apply_block(&block, Bytes::from(raw), block_num, &mut prev_id, &mut last_block_ts);
        // `blocks_applied` only increments on a committed extension; if it
        // didn't move, this block was rejected/side-forked — surface it and
        // stop (a clean linear replay should never hit this).
        if total_applied as u64 == applied {
            break Some(format!("block {block_num} not applied (rejected, side-fork, or reorg)"));
        }
        applied = total_applied as u64;
        head = block_num;

        if to == Some(block_num) {
            info!(?to, "applied final block; stopping replay");
            break None;
        }
    };
    if let Some(why) = &fault {
        error!(%why, "stopping replay");
    }
    // The checkpoints of old blocks are kept until a common sync of the stores.
    crate::runtime::recover_own_checkpoints(&stores, &checkpoint_dir)?;

    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    info!(
        applied,
        skipped,
        head,
        rate = format!("{:.1} blk/s", applied as f64 / secs),
        elapsed = format!("{:.1}s", secs),
        "offline replay done"
    );

    if let Some(why) = fault.filter(|_| verify) {
        return Err(ReplayError::Stopped { why, applied, head });
    }
    Ok(ReplayReport {
        applied,
        skipped,
        head,
    })
}

/// Result of a `dump-blocks` archive run.
pub struct DumpReport {
    /// Number of blocks written to the archive.
    pub written: u64,
    /// Lowest block number written.
    pub first: i64,
    /// Highest block number written.
    pub last: i64,
}

/// Produce a length-prefixed block archive — the same
/// `[int32 big-endian length][Block bytes]` stream [`run_replay`] consumes —
/// by reading blocks `from..=to` straight out of an already-synced data-dir's
/// `BlockStore`. No network, no peers: run this once after a normal sync to
/// capture the block range, then drive any number of offline replays and
/// narrow fix-verifications from the file at CPU speed (deterministic,
/// repeatable, immune to peer rotation).
///
/// Of each height it is the block of the chain, the one in `block-index`: the
/// store also has blocks of branches that were left. Its bytes are written as they
/// are stored, since decoding loses what java does not know.
///
/// Anything but the whole range is an error. The file then has the blocks before.
pub fn dump_blocks(
    config: &NodeConfig,
    from: i64,
    to: i64,
    out_path: &Path,
) -> Result<DumpReport, ReplayError> {
    let stores = OpenedStores::open_configured(&config.data_dir, &config.storage)?;
    // The index too may have been written by half.
    crate::runtime::recover_own_checkpoints(&stores, &tron_chainbase::CheckPointV2::new(&config.data_dir))?;
    let index = tron_chainbase::BlockIndexStore::new(stores.block_index.clone());
    let blocks = tron_chainbase::BlockStore::new(stores.blocks.clone());

    let file = File::create(out_path)?;
    let mut w = BufWriter::with_capacity(1 << 20, file);
    let mut written = 0u64;
    let t0 = std::time::Instant::now();
    info!(from, to, out = %out_path.display(), "dump-blocks starting");
    for number in from..=to {
        let bytes = block_of_the_chain(&index, &blocks, number)
            .map_err(|why| ReplayError::Dump { number, why, written })?;
        w.write_all(&(bytes.len() as i32).to_be_bytes())?;
        w.write_all(&bytes)?;
        written += 1;
        if written % 50_000 == 0 {
            info!(written, at = number, "dump-blocks progress");
        }
    }
    w.flush()?;
    let secs = t0.elapsed().as_secs_f64().max(1e-9);
    info!(
        written,
        first = from,
        last = to,
        rate = format!("{:.0} blk/s", written as f64 / secs),
        "dump-blocks done"
    );
    Ok(DumpReport { written, first: from, last: to })
}

/// The stored bytes of the block the index has at `number`, or what is wrong with it.
fn block_of_the_chain(
    index: &tron_chainbase::BlockIndexStore,
    blocks: &tron_chainbase::BlockStore,
    number: i64,
) -> Result<Vec<u8>, String> {
    use tron_chainbase::StoreError;
    let id = index.get(number).map_err(|e| match e {
        StoreError::NotFound => "not in the index".to_string(),
        e => format!("its row in the index cannot be read: {e}"),
    })?;
    let bytes = blocks.get_raw(&id).map_err(|e| match e {
        StoreError::NotFound => "in the index, but not stored".to_string(),
        e => format!("cannot be read: {e}"),
    })?;
    let block = tron_types::wire::read_block(&bytes).map_err(|e| format!("cannot be read: {e}"))?;
    let stored = tron_types::block_id_from_block(&block).map_err(|e| format!("cannot be read: {e}"))?;
    if id.num() as i64 != number || stored != id {
        return Err("what is stored for it is another block".into());
    }
    Ok(bytes)
}

/// Result of a decode-only microbenchmark run.
pub struct BenchDecodeReport {
    /// Blocks decoded inside the timed loop.
    pub blocks: u64,
    /// Transactions decoded inside the timed loop (summed across blocks).
    pub txs: u64,
    /// Seconds spent in the timed decode loop (corpus already in memory; I/O
    /// excluded).
    pub elapsed_s: f64,
}

/// Run a decode-only microbenchmark over the length-prefixed block corpus.
///
/// This is a sibling of [`run_replay`] that touches **no** state, RocksDB,
/// executor, or consensus accounting — it measures only the CPU cost of
/// deserializing the canonical TRON `Block` protobuf and decoding each
/// transaction's contract parameters, the parse work every node does on the
/// hot path before it can apply anything.
///
/// ## Phases
///
/// 1. **Load (untimed).** Read up to `count` frames from `blocks_path` into an
///    in-memory `Vec<Vec<u8>>` of raw `Block` wire bytes (the same
///    `[int32 big-endian length][Block bytes]` framing [`run_replay`] reads).
///    File I/O and frame splitting happen here so they are excluded from the
///    timed window.
/// 2. **Decode (timed).** In a tight loop over the in-memory corpus, for each
///    frame:
///    * `tron_types::wire::read_block` the full block;
///    * iterate `block.transactions`;
///    * for each transaction, run the production [`decode_tx_summary`] — the
///      exact decode the `--mempool` / `--explore` dashboards use: it
///      protobuf-decodes the first contract's typed parameter
///      (`TransferContract` / `TransferAssetContract` / `TriggerSmartContract`),
///      reads the 4-byte selector, maps it to a method name, and ABI-decodes
///      the USDT transfer amount. No reimplementation — the same function the
///      node ships.
///
/// The returned report carries `blocks`, `txs`, and `elapsed_s`; the caller
/// derives blocks/sec and txs/sec. `blocks` counts frames the loop actually
/// decoded (so it equals `count` unless the corpus is shorter).
pub fn bench_decode(blocks_path: &Path, count: u64) -> Result<BenchDecodeReport, ReplayError> {
    // === Phase 1: load the corpus into memory (untimed) ===
    let file = File::open(blocks_path)?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let mut corpus: Vec<Vec<u8>> = Vec::new();
    while (corpus.len() as u64) < count {
        let len = match read_frame_len(&mut reader)? {
            Some(0) => break, // explicit 0-length terminator
            Some(len) => len,
            None => break,    // clean EOF
        };
        if len > MAX_FRAME_LEN {
            warn!(len, "bad frame length; stopping corpus load");
            break;
        }
        let mut raw = vec![0u8; len];
        reader.read_exact(&mut raw)?;
        corpus.push(raw);
    }
    let loaded = corpus.len();
    info!(
        loaded,
        requested = count,
        blocks = %blocks_path.display(),
        "bench-decode corpus loaded into memory"
    );

    // === Phase 2: decode (timed) ===
    let mut blocks = 0u64;
    let mut txs = 0u64;
    let t0 = std::time::Instant::now();
    for raw in &corpus {
        let block = match tron_types::wire::read_block(&raw[..]) {
            Ok(b) => b,
            Err(e) => {
                // A corpus this benchmark loads is a canonical block stream;
                // a decode failure means the file is corrupt — surface it and
                // stop rather than silently undercounting.
                error!(error = %e, "bench-decode: a block that cannot be read; stopping");
                break;
            }
        };
        for tx in &block.transactions {
            // Production decode: protobuf parameter unpack + selector + ABI.
            // The result is consumed by `std::hint::black_box` so the optimizer
            // cannot elide the work being measured.
            let summary = decode_tx_summary(tx);
            std::hint::black_box(&summary);
            txs += 1;
        }
        std::hint::black_box(&block);
        blocks += 1;
    }
    let elapsed_s = t0.elapsed().as_secs_f64();

    let rate = if elapsed_s > 0.0 {
        blocks as f64 / elapsed_s
    } else {
        0.0
    };
    let tx_rate = if elapsed_s > 0.0 {
        txs as f64 / elapsed_s
    } else {
        0.0
    };
    info!(
        blocks,
        txs,
        elapsed = format!("{elapsed_s:.3}s"),
        blocks_per_sec = format!("{rate:.1}"),
        txs_per_sec = format!("{tx_rate:.1}"),
        "bench-decode done"
    );

    Ok(BenchDecodeReport {
        blocks,
        txs,
        elapsed_s,
    })
}
