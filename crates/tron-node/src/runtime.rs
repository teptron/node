//! Runtime supervisor: wires the daemon's tasks together (storage, RPC,
//! sync, block production, indexing) and coordinates graceful shutdown
//! via a broadcast channel.
//!
//! `run(config, shutdown)` is the canonical entry point. Returns
//! when:
//!
//! * a `Ctrl-C` or external `shutdown.shutdown()` is observed,
//! * any required subsystem (RPC bind, peer dial) fails fatally,
//! * or, in `--no-sync --no-rpc` mode, the moment storage is open
//!   (so the binary doubles as a `tron-node init` check).

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};

use crate::config::NodeConfig;
use crate::storage::OpenedStores;

/// Apply the process-wide limits from `[limits]`: the system allocator's arena
/// limit, the parallel-execution pool, RocksDB's shared background threads and
/// write-buffer budget, and the index decode pool. Call first thing in `main`,
/// before any thread is started and before any store is opened. The tokio
/// runtime is built by the caller from the same section
/// ([`build_tokio_runtime`]).
pub fn apply_process_limits(limits: &crate::config::LimitsConfig) -> Result<(), String> {
    limits.validate()?;
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    // SAFETY: `mallopt` only stores an allocator tunable; it is called before
    // other threads exist.
    unsafe {
        libc::mallopt(libc::M_ARENA_MAX, limits.malloc_arena_max as libc::c_int);
    }
    tron_executor::parallel::init_global_pool(limits.exec_threads);
    tron_chainbase::set_rocksdb_limits(
        limits.rocksdb_compaction_threads as i32,
        limits.rocksdb_flush_threads as i32,
        limits
            .rocksdb_write_buffer_budget_mb
            .saturating_mul(1024 * 1024),
    );
    tron_index::engine::set_decode_threads(limits.index_decode_threads);
    Ok(())
}

/// Keep the link to the program that reads this node, where `[uplink]` names
/// one, until the node is told to stop or the [`Uplink`] is gone. It only lends
/// the endpoints the node opens anyway and holds no state. It lives while the
/// node has all its addresses and no longer: before and after that another
/// program could be answering on one of them.
fn keep_uplink(config: &NodeConfig, shutdown: &ShutdownSignal) -> Option<Uplink> {
    let link = config.uplink.clone()?;
    let report: uplink::Report = Arc::new(|line: &str| info!("{line}"));
    let mut told = shutdown.subscribe();
    let (held, gone) = tokio::sync::oneshot::channel::<()>();
    let task = tokio::spawn(uplink::dial_until(link, report, async move {
        tokio::select! {
            _ = told.recv() => {}
            _ = gone => {}
        }
    }));
    Some(Uplink { held, task })
}

/// The running link of [`keep_uplink`]; dropped, it is called off.
struct Uplink {
    held: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<()>,
}

impl Uplink {
    /// Call the link off and wait until nothing of it is left.
    async fn end(self) {
        drop(self.held);
        let _ = self.task.await;
    }
}

/// Build the node's tokio runtime with the thread counts from `[limits]`. Answers
/// to clients may hold half of its blocking threads.
pub fn build_tokio_runtime(
    limits: &crate::config::LimitsConfig,
) -> std::io::Result<tokio::runtime::Runtime> {
    tron_rpc::blocking::limit_answers(limits.tokio_max_blocking_threads);
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(limits.tokio_worker_threads)
        .max_blocking_threads(limits.tokio_max_blocking_threads)
        .enable_all()
        .build()
}

/// Cooperative shutdown handle. Cloneable; each clone observes the
/// same signal.
///
/// The signal can fire at any time (the Ctrl-C task is spawned before `run`, so
/// it can trip during the multi-second startup), and a broadcast channel
/// delivers a `send()` only to receivers that were already subscribed. So the
/// signal is kept in a sticky `fired` flag too, and [`subscribe`] gives one who
/// comes later a receiver that is told already.
///
/// [`subscribe`]: ShutdownSignal::subscribe
#[derive(Clone)]
pub struct ShutdownSignal {
    tx: broadcast::Sender<()>,
    fired: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl ShutdownSignal {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(8);
        Self {
            tx,
            fired: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Trigger shutdown. Idempotent — multiple calls coalesce. Sets the
    /// sticky flag *before* sending so any concurrent
    /// `subscribe()`-then-[`is_shutdown`] sees it.
    pub fn shutdown(&self) {
        self.fired.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = self.tx.send(());
    }

    /// True once [`shutdown`] has been called. Sticky — unlike a fresh
    /// broadcast receiver, it reflects a shutdown that already happened.
    pub fn is_shutdown(&self) -> bool {
        self.fired.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Get a receiver. Each subsystem holds one and `.recv()`s to know when to
    /// exit; after [`shutdown`](Self::shutdown) that returns at once.
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        // Subscribed first and the flag read after: a signal in between is
        // either in the channel or seen here.
        let receiver = self.tx.subscribe();
        if !self.is_shutdown() {
            return receiver;
        }
        let (tx, told) = broadcast::channel(1);
        let _ = tx.send(());
        told
    }
}

impl Default for ShutdownSignal {
    fn default() -> Self {
        Self::new()
    }
}

/// How long an address of ours may be in use by another before the node gives
/// up. Over Linux's 60 s of TIME_WAIT: where a listener's port is in the range
/// of outgoing connections, a program that dials it while the node is down can
/// be given that very port, connect to itself and leave it in that state.
const ADDRESS_WAIT: std::time::Duration = std::time::Duration::from_secs(90);

/// Open `address` for the endpoint `name`. While it is in use, ask again every
/// second; any other failure, or `wait` passed, ends the start. `None`: the
/// node was told to stop meanwhile.
async fn take_address(
    name: &str,
    address: std::net::SocketAddr,
    wait: std::time::Duration,
    shutdown: &ShutdownSignal,
) -> Result<Option<tokio::net::TcpListener>, RunError> {
    let started = tokio::time::Instant::now();
    let mut stop = shutdown.subscribe();
    let mut told = false;
    while !shutdown.is_shutdown() {
        match tokio::net::TcpListener::bind(address).await {
            Ok(listener) => {
                if told {
                    info!(name, %address, "the address is free now");
                }
                return Ok(Some(listener));
            }
            Err(e)
                if e.kind() == std::io::ErrorKind::AddrInUse
                    && started.elapsed() < wait =>
            {
                if !told {
                    warn!(name, %address, "the address is in use, asking again every second");
                    told = true;
                }
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
                    _ = stop.recv() => {}
                }
            }
            Err(e) => return Err(RunError::Rpc(format!("{name} bind {address}: {e}"))),
        }
    }
    Ok(None)
}

/// The addresses of the interfaces the settings turn on.
struct Interfaces {
    metrics: Option<tokio::net::TcpListener>,
    history_status: Option<tokio::net::TcpListener>,
    json_rpc: Option<tokio::net::TcpListener>,
    grpc: Option<tokio::net::TcpListener>,
    http: Option<tokio::net::TcpListener>,
}

/// Take them all before the first task of the node runs: a start that fails or
/// is called off here leaves nothing to stop. A client that connects before its
/// interface serves waits those moments for the answer. `None`: the node was
/// told to stop.
async fn take_addresses(
    config: &NodeConfig,
    shutdown: &ShutdownSignal,
) -> Result<Option<Interfaces>, RunError> {
    let history = &config.index.firehose.history;
    let mut taken = Vec::new();
    for (name, on, host, port) in [
        ("metrics", !config.metrics.disabled, config.metrics.host.as_str(), config.metrics.port),
        // Loopback only.
        ("history status", history.enable, "127.0.0.1", history.status_port),
        ("JSON-RPC", !config.rpc.disabled, config.rpc.host.as_str(), config.rpc.port),
        ("gRPC", !config.grpc.disabled, config.grpc.host.as_str(), config.grpc.port),
        ("HTTP REST", !config.http.disabled, config.http.host.as_str(), config.http.port),
    ] {
        taken.push(if on {
            let address = format!("{host}:{port}")
                .parse()
                .map_err(|e: std::net::AddrParseError| RunError::Rpc(format!("{name}: {e}")))?;
            let Some(listener) = take_address(name, address, ADDRESS_WAIT, shutdown).await? else {
                return Ok(None);
            };
            Some(listener)
        } else {
            None
        });
    }
    let mut taken = taken.into_iter();
    let mut next = || taken.next().flatten();
    let interfaces = Interfaces {
        metrics: next(),
        history_status: next(),
        json_rpc: next(),
        grpc: next(),
        http: next(),
    };
    Ok((!shutdown.is_shutdown()).then_some(interfaces))
}

/// Top-level error returned from [`run`].
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("configuration: {0}")]
    Configuration(String),
    #[error(transparent)]
    Storage(#[from] crate::storage::StorageError),
    #[error("the java-tron checkpoint of this data directory was not replayed, its state is not whole: {0}")]
    JavaCheckpoint(#[from] tron_chainbase::JavaCheckpointError),
    #[error("RPC server: {0}")]
    Rpc(String),
    #[error("sync: {0}")]
    Sync(String),
}

/// Run the node until the shutdown signal fires.
///
/// Three concurrent tasks:
/// 1. **RPC server** (axum on `config.rpc.host:port`) — unless disabled.
/// 2. **Sync loop** (one task per configured peer) — unless disabled.
/// 3. **Shutdown watcher** — listens for the broadcast and unblocks
///    the top-level `select!`.
///
/// On shutdown: every task gets `signal.subscribe().recv().await` and
/// exits cleanly. RocksDB instances flush on `Drop` of `Arc<RocksDbBackend>`.
/// Decide the new soft FD limit given current `(soft, hard)`: raise to the
/// hard ceiling when below it, else leave unchanged. Pure (testable) half of
/// [`raise_fd_limit`].
fn fd_limit_target(soft: u64, hard: u64) -> Option<u64> {
    (soft < hard).then_some(hard)
}

/// Raise the process open-file soft limit to the hard ceiling at startup.
///
/// A full node opens one RocksDB instance per store (about 40), each holding
/// up to `max_open_files` SST handles, plus peer sockets — easily 15k+
/// descriptors once every store is warmed by sync. A 1024/4096 default soft
/// limit then trips `EMFILE` ("Too many open files") part-way through a sync.
/// Databases raise this themselves; soft→hard needs no privilege.
pub(crate) fn raise_fd_limit() {
    // SAFETY: `get/setrlimit` with `RLIMIT_NOFILE` and a stack-owned
    // `rlimit`; no aliasing, both return codes checked.
    unsafe {
        let mut rl = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) != 0 {
            warn!("could not read RLIMIT_NOFILE; leaving the open-file limit as inherited");
            return;
        }
        let Some(target) = fd_limit_target(rl.rlim_cur as u64, rl.rlim_max as u64) else {
            // Surface the effective limit: if a sync still hits EMFILE with
            // this already high, the cause is descriptor *leakage*, not the
            // ceiling.
            info!(
                limit = rl.rlim_cur as u64,
                "open-file limit (RLIMIT_NOFILE) already at hard ceiling"
            );
            return;
        };
        let prev = rl.rlim_cur as u64;
        rl.rlim_cur = target as libc::rlim_t;
        if libc::setrlimit(libc::RLIMIT_NOFILE, &rl) != 0 {
            warn!(
                soft = prev,
                hard = rl.rlim_max as u64,
                "could not raise RLIMIT_NOFILE; sync may hit 'Too many open files'"
            );
            return;
        }
        info!(
            from = prev,
            to = target,
            "raised open-file limit (RLIMIT_NOFILE soft → hard)"
        );
    }
}

pub async fn run(config: NodeConfig, shutdown: ShutdownSignal) -> Result<(), RunError> {
    let mut uplink = None;
    let result = run_inner(config, shutdown, &mut uplink).await;
    // However the node ended.
    if let Some(uplink) = uplink {
        uplink.end().await;
    }
    if let Err(error) = &result {
        crate::critical_notifications::report(
            critical_notify::CriticalEvent::new("node_runtime_failed",
                "TRON node runtime failed").fingerprint(error), true);
    }
    result
}

async fn run_inner(
    mut config: NodeConfig,
    shutdown: ShutdownSignal,
    uplink: &mut Option<Uplink>,
) -> Result<(), RunError> {
    #[cfg(not(feature = "private-network"))]
    if config.private_network.is_some() || config.data_dir.join("private-profile.json").exists() {
        return Err(RunError::Configuration("private profile requires dedicated private-network binary".into()));
    }
    // The chain is fixed for the life of the process, before anything reads
    // a fork table or a genesis account.
    #[cfg(any(feature = "private-network", feature = "devnet-fast"))]
    if config.chain != crate::config::ChainName::Mainnet {
        return Err(RunError::Configuration(
            "a private profile has its own genesis; `chain` must stay unset".into(),
        ));
    }
    config.storage.validate().map_err(RunError::Configuration)?;
    tron_types::set_chain(config.chain.chain());
    config.apply_chain_defaults();
    #[cfg(feature = "private-network")]
    let private_profile = crate::private_network::validate_config(&config)
        .map_err(|e| RunError::Configuration(e.to_string()))?;
    config.assist.validate().map_err(RunError::Configuration)?;
    config.p2p.validate().map_err(RunError::Configuration)?;

    #[cfg(feature = "devnet-fast")]
    {
        crate::devnet::validate(&config).map_err(|e| RunError::Configuration(e.to_string()))?;
        if !config.data_dir.join("devnet.json").exists()
            && !(config.assist.enable
                && config.assist.upstream_peer.is_some()
                && config.assist.bootstrap_genesis.is_some())
        {
            return Err(RunError::Configuration(
                "devnet-fast requires explicit private genesis bootstrap".into(),
            ));
        }
    }
    config.assist.validate().map_err(RunError::Configuration)?;
    if config.assist.enable
        && (config.witness.is_some()
            || !config.index.enable
            || !config.index.firehose.enable)
    {
        return Err(RunError::Configuration(
            "assisted sync requires index+Firehose and a non-witness node"
                .into(),
        ));
    }
    // Until the node ends.
    let _lock = crate::storage::lock_data_dir(&config.data_dir)?;
    crate::storage::refuse_a_cut_replacement(&config.data_dir)?;
    // Before a store is opened, for that may write already, and with assisted sync off
    // as well: what is unfinished is so on the disk.
    let finishes = config.assist.enable.then(crate::assisted_sync::bootstrap::profile);
    crate::assisted_sync::journal::refuse_unfinished(&config.data_dir.join("assisted-sync"), finishes.as_deref())
        .map_err(RunError::Configuration)?;
    // With a head that is only pretended there is no chain to ask for its transactions, nor a
    // branch to go back to.
    let pretended = config.p2p.tip_test.is_some() || config.p2p.follow_tip || config.p2p.explore || config.p2p.mempool;
    if pretended {
        crate::cut_change::refuse(&config.data_dir).map_err(crate::storage::StorageError::Unfinished)?;
    }
    crate::assisted_sync::receive_bootstrap(&config, shutdown.clone())
        .await
        .map_err(RunError::Configuration)?;
    // Give RocksDB (one instance per store) + peer sockets enough file
    // descriptors before anything opens one.
    raise_fd_limit();
    // Size the shared RocksDB block cache before any store opens (it's
    // built lazily, first-open-wins). Bigger cache → more state stays hot →
    // faster apply-bound catch-up.
    tron_chainbase::set_block_cache_bytes(
        config.storage.block_cache_mb.saturating_mul(1024 * 1024),
    );
    info!(
        data_dir = ?config.data_dir,
        backend = ?config.storage.backend,
        block_cache_mb = config.storage.block_cache_mb,
        "opening stores"
    );
    let provider = config.storage.provider().map_err(crate::storage::StorageError::from)?;
    let stores = OpenedStores::open_locked(&config.data_dir, &provider)?;

    // java-tron checkpoint replay: a data dir copied straight from a
    // java-tron node (the usual mainnet-snapshot form) carries a redo
    // log of the most-recent flush batch in `database/tmp` (V1) or
    // `database/checkpoint/<ts>` (V2) that java replays over its stores
    // on every startup (`SnapshotManager.recover`). If the operator
    // dropped such a dir in by hand instead of going through
    // `snapshot_import` (which already merges it), the base would sit up
    // to one flush behind the head pointer — a silent consensus
    // divergence. Replaying is idempotent for an already-flushed base,
    // so run it unconditionally. One that cannot be replayed stops the node,
    // as it stops java: the stores may be written by half.
    {
        let db_root = crate::storage::resolve_db_root(&config.data_dir);
        let batches = tron_chainbase::JavaBatches::OfStart;
        let entries = tron_chainbase::merge_java_checkpoint(&db_root, batches, |name| {
            stores.backend_for_store_name(name)
        })?;
        if entries > 0 {
            info!(
                entries,
                "replayed java-tron checkpoint redo log into base stores \
                 (imported data dir was not fully flushed)"
            );
        }
    }

    let checkpoint_dir = tron_chainbase::CheckPointV2::new(&config.data_dir);
    recover_own_checkpoints(&stores, &checkpoint_dir)?;
    // Asked before anything below writes, the repair after a crash too.
    let fresh = !verify_chain(&config, &stores)?;
    crate::storage::refuse_a_chain_without_its_slot(&stores)?;
    // Before the repair, which may take the last block back, and before the archive reads undo records.
    // Beside a chain that has not begun such a file is of another database.
    let goes_on_from = crate::assisted_sync::before_the_repair(&config.assist, &config.data_dir, &stores)
        .map_err(crate::storage::StorageError::Unfinished)?;
    // After a power loss the durable state can be ahead of the block
    // store; such a node cannot sync. Roll back to the last stored block.
    // A chain that has not begun has no head to repair.
    if !fresh {
        match crate::final_blocks::repair(&stores, &config.data_dir, goes_on_from) {
            Ok(None) => {}
            Ok(Some((from, to))) => warn!(
                from,
                to, "crash repair: state was ahead of the block store; rolled back to the last stored block"
            ),
            // The state is of a block that nobody can name or read: no block may be
            // built on it, and no client told of it.
            Err(tron_executor::RollbackError::RepairRefused(why)) => {
                error!(%why, "crash repair: the state is ahead of the stored blocks and cannot be taken back to them");
                let what = format!("the state is ahead of the stored blocks and cannot be taken back to them: {why}");
                return Err(crate::storage::StorageError::Incomplete(what).into());
            }
            Err(e) => {
                error!(error = ?e, "crash repair failed");
                return Err(RunError::Sync(format!("crash repair failed: {e}")));
            }
        }
    }
    // Block-hash history rows written under the legacy key by a build
    // that tested the wrong storage-optimization proposal.
    match tron_consensus::history_block_hash::migrate_legacy_history_rows(
        &tron_chainbase::StorageRowStore::new(stores.storage_row.clone()),
        &tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone()),
    ) {
        Ok(0) => {}
        Ok(rows) => info!(rows, "moved block-hash history rows to their optimized storage keys"),
        Err(e) => {
            error!(error = ?e, "block-hash history key migration failed");
            return Err(RunError::Sync(format!("block-hash history key migration failed: {e}")));
        }
    }
    let leadership = crate::final_blocks::leadership(&stores, &config.data_dir)?;
    leadership.on_halt(crate::execution_policy::end_after_failed_stores);

    // Data directories synced before the fork statistics existed get them
    // seeded from the recent headers (a converted java snapshot has them).
    crate::fork_stats::backfill_if_missing(&stores);

    // As java's constructor of the settings does at every start, give the
    // database the ones it lacks; a chain that has no head yet begins with its
    // genesis block after them.
    if fresh && config.chain != crate::config::ChainName::Mainnet {
        // The committee values a from-genesis run starts with are
        // mainnet's; another chain is entered through its snapshot.
        return Err(RunError::Configuration(format!(
            "the data directory is empty: chain `{}` starts from an imported snapshot",
            config.chain.chain().name()
        )));
    }
    // A private network was begun with its profile, not with `[committee]`.
    #[cfg(feature = "private-network")]
    let committee = Ok::<_, crate::config::ConfigError>(crate::config::CommitteeConfig::default());
    #[cfg(not(feature = "private-network"))]
    let committee = config.resolve_committee();
    match committee {
        Ok(committee) => {
            let genesis_time = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone())
                .genesis_block_timestamp()
                .unwrap_or_else(|| config.chain.chain().genesis_inputs().timestamp);
            crate::initial_properties::complete(
                &stores,
                &config.data_dir,
                &committee,
                genesis_time,
                fresh,
            )?;
        }
        Err(e) if fresh => return Err(RunError::Configuration(e.to_string())),
        Err(e) => {
            warn!(error = %e, "committee.* validation failed; missing settings stay missing");
            crate::initial_properties::complete_final_height(&stores)?;
        }
    }
    if fresh {
        initialize_genesis(&stores)?;
    }

    // Startup system summary — a compact, at-a-glance boot readout for
    // operators and the curious: build provenance, which chain/fork, where
    // we're resuming from, the detected hardware and the RocksDB settings, the
    // execution-engine switches, and the network/API surfaces. Everything here
    // is a free config/const read or a cheap dyn-props point lookup — no scans.
    {
        use tron_chainbase::rocksdb_tuning;
        let dp = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
        let num = dp.latest_block_header_number().unwrap_or(0);
        let ts = dp.latest_block_header_timestamp().unwrap_or(0);
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let head_hash = dp.latest_block_header_hash().ok().flatten();
        let solid = dp.latest_solidified_block_num().unwrap_or(0);
        let cycle = dp.current_cycle_number();
        let schema = dp.schema_version().unwrap_or(0);
        let t = rocksdb_tuning();
        // The chain of this data directory; a private network has its own.
        let genesis = tron_chainbase::BlockIndexStore::new(stores.block_index.clone())
            .get(0)
            .unwrap_or_else(|_| tron_types::genesis_block_id(&config.chain.chain().genesis_inputs()));
        #[cfg(not(feature = "private-network"))]
        let (chain, network_id) = (format!("TRON {}", config.chain.chain().name()), config.chain.p2p_version());
        #[cfg(feature = "private-network")]
        let (chain, network_id) = ("private network", private_profile.p2p_network_id);

        // Local formatting helpers (only the summary uses them).
        let gib = |b: usize| b as f64 / (1u64 << 30) as f64;
        let mib = |b: usize| b / (1usize << 20);
        // Block ids are height-prefixed (8-byte height ++ 24-byte hash tail), so
        // the meaningful fingerprint is the TAIL — render it as `0x…<last4>`.
        let fp = |b: &[u8]| {
            let mut s = String::from("0x…");
            for x in &b[b.len().saturating_sub(4)..] {
                s.push_str(&format!("{x:02x}"));
            }
            s
        };
        let on = |b: bool| if b { "ON" } else { "OFF" };
        let api = |disabled: bool, port: u16| {
            if disabled {
                "off".to_string()
            } else {
                format!(":{port}")
            }
        };
        let head_hex = head_hash
            .as_ref()
            .map(|h| fp(&h[..]))
            .unwrap_or_else(|| "—".to_string());
        let profile = if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        };

        info!(
            "🏗 build: {} · {} · {} · {}-{} · mimalloc",
            tron_types::CODE_VERSION,
            env!("NODE_GIT_SHA"),
            profile,
            std::env::consts::ARCH,
            std::env::consts::OS,
        );
        // Genesis tail (last 4 bytes) is the meaningful fingerprint — paired
        // with the p2p net id it pins exactly which chain/fork this data-dir is.
        info!(
            "🧱 chain: {} · p2p net {} · genesis {}",
            chain,
            network_id,
            fp(genesis.as_bytes()),
        );
        info!(
            "🌱 head: #{} ({}) · {} behind · solidified #{} · cycle {}",
            crate::logfmt::commas(num),
            head_hex,
            crate::logfmt::duration_ms((now_ms - ts).max(0)),
            crate::logfmt::commas(solid),
            cycle,
        );
        info!(
            "⚙ runtime: {} cores · {:.1} GiB RAM · tokio {} workers (≤{} blocking) · exec {} threads",
            t.cores,
            gib(t.mem_total_bytes),
            config.limits.tokio_worker_threads,
            config.limits.tokio_max_blocking_threads,
            tron_executor::parallel::current_threads(),
        );
        info!(
            "🧮 limits: malloc arenas {} · index decode {} threads",
            config.limits.malloc_arena_max, config.limits.index_decode_threads,
        );
        info!(
            "💾 rocksdb: WBM {:.1} GiB · HyperClockCache {} MiB · {}c+{}f threads · bloom {}b/key · schema v{}",
            gib(t.write_buffer_manager_bytes),
            mib(t.block_cache_bytes),
            t.background_threads,
            t.flush_threads,
            t.bloom_bits_per_key,
            schema,
        );
        info!(
            "🧠 vm: Block-STM {} · pipelined-apply {}",
            on(config.vm.parallel_exec),
            on(config.vm.pipelined_apply),
        );
        info!(
            "📡 p2p :{} ({}) · discovery {} · max {} peers",
            config.p2p.advertise_port,
            if config.p2p.listen {
                "listening"
            } else {
                "outbound-only"
            },
            if config.p2p.discover_enable {
                "DNS+Kad"
            } else {
                "off"
            },
            config.p2p.max_peers,
        );
        info!(
            "🔌 RPC {} · gRPC {} · 🌐 REST {} · 📊 metrics {}",
            api(config.rpc.disabled, config.rpc.port),
            api(config.grpc.disabled, config.grpc.port),
            api(config.http.disabled, config.http.port),
            api(config.metrics.disabled, config.metrics.port),
        );

        // Cross-store consistency guard: an imported snapshot whose stores
        // were captured at different heights (a live-node copy without a
        // quiescent flush) opens fine but SILENTLY diverges from consensus
        // once we apply blocks on top — the head pointer describes one
        // height while the account/block stores hold another, baking a
        // permanent offset into resource weights and fees. Surface it
        // loudly at startup rather than letting the operator chase ghost
        // state-diff mismatches.
        for w in crate::snapshot_import::startup_consistency_warnings(&stores, num) {
            warn!(
                "snapshot consistency: {w} — this node will diverge from consensus; \
                 re-import from a CONSISTENT snapshot (stop the source node before copying, \
                 or use its snapshot-export tooling)"
            );
        }
    }

    // Tip-test mode: spoof the local head pointer so SyncBlockChain
    // requests use a recent block ID, letting peers that pruned the
    // archive serve us their post-pruning tail. The chain state is
    // NOT modified — only `DynamicPropertiesStore`'s head pointers.
    if let Some(checkpoint) = config.p2p.tip_test.clone() {
        use tron_chainbase::DynamicPropertiesStore;
        // Refuse to overwrite a real synced head: this path moves the head
        // pointer forward without applying any block, so doing it on a
        // data-dir that already holds a synced chain bakes a permanent
        // offset between the head pointer and the account/block stores —
        // the exact silent-divergence the startup consistency guard above
        // warns about. A fresh / genesis-only data-dir is safe to spoof.
        guard_head_spoof(&stores, "--tip-test")?;
        let hash = hex::decode(&checkpoint.block_id_hex)
            .map_err(|e| RunError::Sync(format!("--tip-test hash hex: {e}")))?;
        if hash.len() != 32 {
            return Err(RunError::Sync(format!(
                "--tip-test hash must be 32 bytes (got {})",
                hash.len()
            )));
        }
        let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
        dp.save_latest_block_header_number(checkpoint.block_num);
        let mut hash_arr = [0u8; 32];
        hash_arr.copy_from_slice(&hash);
        dp.save_latest_block_header_hash(&hash_arr);
        warn!(
            block = checkpoint.block_num,
            hash = checkpoint.block_id_hex.as_str(),
            "TIP-TEST MODE: spoofed head; blocks will be counted, NOT applied"
        );
    }

    // Single metrics sink shared across RPC + sync + the periodic
    // chain-state sampler. Cheap to clone (Arc).
    let metrics = tron_rpc::Metrics::new_arc();

    // Single pubsub broker shared between the RPC WebSocket
    // handlers, the SyncDriver / SrRuntime block-apply paths (which
    // publish `newHeads` + `logs`), and the mempool→broker bridge
    // task that forwards every accepted tx_id to
    // `newPendingTransactions` subscribers.
    let pubsub = tron_rpc::PubSubBroker::new_arc();

    // Single validating mempool — shared between the RPC submit path
    // (eth_sendRawTransaction / broadcastTransaction), the sync
    // driver's inbound `Trx` / `Trxs` handlers (which submit
    // peer-relayed txs), and the sync driver's outbound broadcast
    // (which subscribes to the mempool's channel and forwards every
    // accepted tx_id as a `Trx` frame on every connected peer).
    //
    // The state-aware validator runs the actuator dispatch against
    // current state before accepting — same precondition checks a
    // peer would apply on receive, so we don't broadcast txs that
    // would be rejected.
    //
    // `--mempool` dashboard mode is decode-only: the head is spoofed to
    // the live tip and the stores hold only genesis, so there is no real
    // account state to validate against and the validator would reject
    // every inbound tx. Skip it in that mode so the dashboard observes
    // the raw pending stream; never skip it for a normal node.
    // Mempool sizing from `[mempool]` (java-tron node.maxTransactionPendingSize
    // / node.pendingTransactionTimeout). Local resource limits, not consensus.
    // Clamp defensively so a small/misconfigured cap can't lock peer relay out
    // (peer cap = max_size - local_reserved): keep max_size >= 1 and reserve at
    // most half the pool for operator submits.
    let mp_defaults = tron_mempool::MempoolConfig::default();
    let max_size = config.mempool.max_transaction_pending_size.max(1);
    let local_reserved = mp_defaults.local_reserved.min(max_size / 2);
    let pending_timeout_ms = config.mempool.pending_transaction_timeout_ms.max(0);
    if config.mempool.max_transaction_pending_size < 1 {
        tracing::warn!("[mempool] max_transaction_pending_size < 1; clamped to 1");
    }
    if pending_timeout_ms == 0 {
        tracing::warn!(
            "[mempool] pending_transaction_timeout_ms = 0 disables tx age-out; the pool then relies on per-tx expiration + block-apply drain only"
        );
    }
    let mempool_cfg = tron_mempool::MempoolConfig {
        max_size,
        local_reserved,
        pending_timeout_ms,
        // Relay-notification channel sized to hold a full pool's worth of tx_ids
        // so normal churn can't lap it and silently drop advertisements; a lagging
        // peer drain additionally self-heals from the pending set (see sync.rs).
        broadcast_buffer: max_size.saturating_mul(4).max(8192),
        ..mp_defaults
    };
    let mut mempool = tron_mempool::TxMempool::new(mempool_cfg)
        .with_persistence(stores.mempool.clone())
        .with_metrics(metrics.clone());
    let state_backends = |stores: &OpenedStores| {
        let state = stores.to_state_backends();
        tron_executor::StateBackends { chain: state.chain.clone().filter(|_| !pretended), ..state }
    };
    if !config.p2p.mempool {
        let mempool_state = state_backends(&stores);
        mempool = mempool
            .with_properties(tron_chainbase::DynamicPropertiesStore::new(mempool_state.dyn_props.clone()))
            .with_refusals(crate::mempool_validator::refusals(&mempool_state))
            .with_validator(crate::mempool_validator::build(&mempool_state));
    }
    let mempool = std::sync::Arc::new(mempool);
    // Mempool → pubsub broker bridge: every accepted tx_id is
    // rebroadcast through the broker so `newPendingTransactions`
    // subscribers see it. Exits when the runtime shuts down.
    {
        let mut mp_rx = mempool.subscribe();
        let broker = pubsub.clone();
        let mut sd = shutdown.subscribe();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    res = mp_rx.recv() => match res {
                        Ok(tx_id) => broker.publish_pending_tx(tx_id),
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(_) => break,
                    },
                    _ = sd.recv() => break,
                }
            }
        });
    }

    let Some(interfaces) = take_addresses(&config, &shutdown).await? else {
        // No block has been applied, so no checkpoint was kept.
        info!("told to stop during the start");
        return Ok(());
    };
    let mut handles = Tasks::default();

    // === Metrics server (Prometheus /metrics) ===
    if let Some(listener) = interfaces.metrics {
        let bound = listener
            .local_addr()
            .map_err(|e| RunError::Rpc(e.to_string()))?;
        info!(%bound, "📊 Prometheus metrics listening");
        let app = tron_rpc::server::metrics_router(metrics.clone());
        let mut sd = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            let server = axum::serve(listener, app.into_make_service());
            tokio::select! {
                r = server => {
                    if let Err(e) = r {
                        error!(error = %e, "metrics server exited");
                    }
                }
                _ = sd.recv() => {
                    info!("metrics server shutting down");
                }
            }
        }));
    }

    // === Periodic chain-state sampler ===
    //
    // Gauges (head block, solidified block, weights, witness count)
    // change in places we don't easily instrument — the executor
    // mutates dyn-props via the session backends, freeze actuators
    // bump weights inside an Arc<dyn KvBackend>. Simpler: poll the
    // stores every 5s and update the gauges. The cost is negligible
    // and reads stay in-process.
    {
        let m = metrics.clone();
        let dp = stores.dyn_props.clone();
        let ws = stores.witnesses.clone();
        let mp_for_sampler = mempool.clone();
        let mut sd = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            use tron_chainbase::{DynamicPropertiesStore, WitnessStore};
            let dp = DynamicPropertiesStore::new(dp);
            let ws = WitnessStore::new(ws);
            loop {
                tokio::select! {
                    _ = sd.recv() => break,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                m.set_head_block_number(dp.latest_block_header_number().unwrap_or(0));
                m.set_solidified_block_number(dp.latest_solidified_block_num().unwrap_or(0));
                m.set_total_net_weight(dp.total_net_weight());
                m.set_total_energy_weight(dp.total_energy_weight());
                if let Ok(all) = ws.all() {
                    m.set_total_witnesses(all.len() as i64);
                }
                m.set_mempool_size(mp_for_sampler.pending_count() as i64);
            }
        }));
    }

    // Resolve `vm.*` once and derive the effective constant-call cap.
    // java-tron clamps `eth_call`-style read gas to whichever is
    // smaller of `rpc.eth_call_gas_cap` and `vm.maxEnergyLimitForConstant`.
    // Constant-call settings forwarded to every RpcState below. java's
    // `maxEnergyLimitForConstant` (default 100M) is the ceiling for
    // `triggerConstantContract` / `estimateEnergy`; `estimate_energy`
    // and `estimate_energy_max_retry` gate / bound `estimateEnergy`'s
    // binary search; `energy_fee` / `max_fee_limit` map feeLimit↔energy.
    let constant_call_energy_limit = config
        .resolve_vm()
        .map(|vm| vm.max_energy_limit_for_constant.max(0) as u64)
        .unwrap_or(100_000_000);
    let estimate_energy_enabled = config
        .resolve_vm()
        .map(|vm| vm.estimate_energy)
        .unwrap_or(false);
    let estimate_energy_max_retry = config
        .resolve_vm()
        .map(|vm| vm.estimate_energy_max_retry.max(0) as u32)
        .unwrap_or(3);
    // The live `ENERGY_FEE` / `MAX_FEE_LIMIT` are read from dyn_props at
    // call time; seed the genesis/config defaults here.
    let constant_energy_fee = tron_chainbase::DynamicPropertiesStore::DEFAULT_ENERGY_FEE;
    let constant_max_fee_limit = 15_000_000_000_i64;

    let (support_constant, eth_call_gas_cap, constant_call_timeout_ms, exec_config) =
        match config.resolve_vm() {
            Ok(vm) => {
                let cap = vm.max_energy_limit_for_constant.max(0) as u64;
                let effective = config.rpc.eth_call_gas_cap.min(cap);
                let exec_cfg = tron_executor::ExecConfig {
                    save_internal_tx: vm.save_internal_tx,
                    vm_trace: vm.vm_trace,
                    save_featured_internal_tx: vm.save_featured_internal_tx,
                    // Default-strict: every peer-received and SR-produced
                    // block we ever apply via the daemon must carry a
                    // valid witness signature. The dry-run path that
                    // computes `account_state_root` constructs its own
                    // `ExecConfig::unsigned()` inside `tron-executor`.
                    require_signature: true,
                    // Same logic: production must derive the VM's
                    // energy budget from each tx's `fee_limit`, never
                    // a hardcoded fallback. A consensus break
                    // otherwise.
                    require_fee_limit: true,
                    // Strict default; `SyncDriver::with_exec_config` forces
                    // this off for the sync path (it owns the raw-bytes
                    // `txTrieRoot` check). Self-produced/canonical blocks on
                    // any other consumer keep the check.
                    verify_tx_trie: true,
                    // Full per-block durability by default; `SyncDriver`
                    // flips this on per-block while catching up.
                    defer_store_fsync: false,
                    // Master switch carried into the SyncDriver, which only
                    // turns parallel execution on per-block while catching up
                    // (Block-STM; byte-identical to serial). `vm.parallel_exec`
                    // defaults true.
                    parallel_exec: vm.parallel_exec,
                    // Flipped on below when the historical-state archive
                    // ([index] capture_state_deltas) is enabled.
                    capture_state_deltas: false,
                    // The success/failure contractRet tripwire always logs a
                    // divergence at ERROR; hard-rejecting the block (which halts
                    // sync at that block) is opt-in via the
                    // TRON_VERIFY_CONTRACT_RET env gate, for a strict-validation
                    // re-sync. Default (unset) is log-only so a production node
                    // never halts on a divergence.
                    verify_contract_ret: crate::execution_policy::verify_contract_ret(),
                    // The producer sets it for the block it has made.
                    own_block: false,
                };
                (
                    vm.support_constant,
                    effective,
                    vm.constant_call_timeout_ms,
                    exec_cfg,
                )
            }
            Err(e) => {
                warn!(error = %e, "vm.* validation failed; using rpc.eth_call_gas_cap unclamped");
                (
                    false,
                    config.rpc.eth_call_gas_cap,
                    0,
                    tron_executor::ExecConfig::default(),
                )
            }
        };
    let mut exec_config = exec_config;
    exec_config.verify_contract_ret |= crate::execution_policy::verify_contract_ret();

    // === Address-history index (the `[index]` subsystem) ===
    //
    // Self-orchestrating: opens (or rebuilds) the dedicated index DB
    // under <data_dir>/index/db, arms the apply-path hook (persist
    // per-block transaction-info + wake the follower), and yields the
    // engine/reader pair that the follower task and the HTTP /v1
    // surface use below. A failure here logs and disables the index —
    // it never blocks consensus.
    let index_parts = if config.index.enable {
        match open_index_subsystem(&config, &stores, pubsub.filters()) {
            Ok(parts) => {
                // Internal-tx capture requires the executor to record
                // per-frame traces (observational only — no state or
                // consensus impact). Force it on so `idx_internal`
                // actually sees data; java-tron operators do the same
                // via vm.saveInternalTx for their event plugins.
                if parts.engine.capture_set().internal && !exec_config.save_internal_tx {
                    info!("index: capture_internal is on — enabling vm.save_internal_tx for trace capture");
                    exec_config.save_internal_tx = true;
                }
                if parts.archive.is_some() || parts.firehose_tail.is_some() {
                    // They consume the per-block write-set; tell the executor to
                    // capture it (pure observation — no consensus-path behavior
                    // change).
                    exec_config.capture_state_deltas = true;
                }
                Some(parts)
            }
            Err(e) => {
                error!(error = %e, "index: subsystem failed to start; continuing WITHOUT the index");
                None
            }
        }
    } else {
        None
    };
    if config.index.firehose.history.enable
        && index_parts
            .as_ref()
            .and_then(|p| p.history.as_ref())
            .is_none()
    {
        return Err(RunError::Rpc(
            "history pruning requires a working index + Firehose subsystem".into(),
        ));
    }
    if let (Some(pruner), Some(listener)) =
        (index_parts.as_ref().and_then(|p| p.history.clone()), interfaces.history_status)
    {
        // Read-only status; the window is never moved from outside.
        let app = crate::history_pruning::router(pruner.clone());
        let ack_shutdown = shutdown.clone();
        let mut sd = ack_shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            // Dropped at shutdown: open connections are not waited for.
            let stop = async move {
                if !ack_shutdown.is_shutdown() {
                    let _ = sd.recv().await;
                }
            };
            tokio::select! {
                r = axum::serve(listener, app) => {
                    if let Err(e) = r {
                        error!(error = %e, "history status listener exited");
                        crate::critical_notifications::required_subsystem_failure("node_history_ack_failed", &e);
                    }
                }
                _ = stop => {}
            }
        }));
    }
    let index_hook = index_parts.as_ref().map(|p| p.hook.clone());
    if let Some(hook) = &index_hook {
        hook.attach_filters(pubsub.filters().clone());
    }
    let shared_khaos = std::sync::Arc::new(tron_consensus::KhaosDb::new());
    let assisted_sync = if config.assist.enable {
        exec_config.capture_state_deltas = true;
        exec_config.save_internal_tx = true;
        let hook = index_hook.clone().ok_or_else(|| {
            RunError::Configuration("assisted sync requires a working index hook".into())
        })?;
        // One cleanup portion for every history store, the cluster journal included.
        let mut assist = config.assist.clone();
        assist.prune_batch_blocks = config.index.firehose.history.batch_blocks.max(1) as u64;
        Some(std::sync::Arc::new(
            crate::assisted_sync::AssistRuntime::open(
                assist,
                &config.data_dir,
                stores.clone(),
                hook,
                leadership.clone(),
                shared_khaos.clone(),
            )
            .map_err(RunError::Configuration)?,
        ))
    } else {
        None
    };
    // A change of branch that a stop has cut. The archive, the log of blocks and the partners
    // are told of what comes of it, as of any change.
    if !pretended {
        let mut driver = crate::sync::SyncDriver::new(stores.to_state_backends(), crate::replay::without_peers(&config, &stores))
            .with_undo_store(stores.block_undo.clone())
            .with_checkpoint(checkpoint_dir.clone())
            .with_exec_config(exec_config)
            .with_leadership(leadership.clone())
            .with_strict_ref_block_check();
        if let Some(hook) = &index_hook {
            driver = driver.with_index_hook(hook.clone());
        }
        if let Some(assist) = &assisted_sync {
            driver = driver.with_assisted_sync(assist.clone());
        }
        driver.end_cut_change().map_err(|e| RunError::Sync(format!("a cut change of branch: {e}")))?;
    }
    // All that a stop had left undone is done, nothing is applied yet and nobody is
    // answered yet: the last block of the state is the last one there is.
    let props = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
    if let Some(last) = tron_rpc::LastBlock::of_state(&props).map_err(|e| RunError::Sync(format!("the last block: {e}")))? {
        pubsub.filters().show(last);
    }

    // Which transactions the chain has must be known before anybody asks, and before a
    // block is taken. Not before here: a rewind that was broken off is finished above.
    if !pretended {
        let chain = stores.chain_transactions();
        let head = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
        let known = tokio::task::spawn_blocking(move || chain.complete(&head)).await;
        known
            .map_err(|e| e.to_string())
            .and_then(|known| known.map_err(|e| e.to_string()))
            .map_err(|e| RunError::Sync(format!("the transactions of the chain: {e}")))?;
    }
    // Deletes old blocks. Not while the start above reads them.
    if let Some(pruner) = index_parts.as_ref().and_then(|p| p.history.clone()) {
        handles.push(tokio::spawn(crate::history_pruning::run(pruner, shutdown.clone())));
    }

    // The pending ones that are on disk. Not before here: while what assisted sync
    // left unfinished is not finished the state is not one of any block, and nothing
    // is judged by it. And not later, for from here on blocks are taken. Those that
    // cannot be judged yet have their turn in the pool's own task below.
    let reload = mempool.reload_from_disk();
    if reload.scanned > 0 {
        info!(
            scanned = reload.scanned,
            restored = reload.restored,
            dropped = reload.dropped,
            waiting = reload.waiting,
            "mempool reloaded from disk"
        );
    }

    // The pool's own task: every five seconds who has expired or waited too long
    // leaves (java runs its PendingManager with every block), and who is on disk and
    // could not be judged is judged again. A pass that fails is followed by the next.
    {
        let pool = mempool.clone();
        let mut stop = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = stop.recv() => break,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                let pool = pool.clone();
                let pass = tokio::task::spawn_blocking(move || {
                    pool.evict_expired(tron_mempool::now_ms());
                    pool.judge_waiting()
                });
                match pass.await {
                    Ok(late) if late.restored + late.dropped > 0 => info!(
                        restored = late.restored,
                        dropped = late.dropped,
                        waiting = late.waiting,
                        "transactions on disk that could not be judged at the start"
                    ),
                    Ok(_) => {}
                    Err(e) => warn!(error = %e, "a pass over the pool failed"),
                }
            }
        }));
    }

    if let Some(assist) = &assisted_sync {
        assist.attach_pool(mempool.clone());
        metrics.set_processing_metrics(format!(
            "{}{}",
            assist.processing.prometheus(assist.is_assisted()),
            assist.cluster_prometheus()
        ));
        let a = assist.clone();
        let m = metrics.clone();
        let mut stop = shutdown.subscribe();
        handles.push(tokio::spawn(async move{
            loop{
                tokio::select!{_=stop.recv()=>break,_=tokio::time::sleep(Duration::from_secs(2))=>{}}
                m.set_processing_metrics(format!("{}{}",a.processing.prometheus(a.is_assisted()),a.cluster_prometheus()));
            }
        }));
        for task in crate::assisted_sync::start(assist.clone(), shutdown.clone())
            .await
            .map_err(RunError::Configuration)?
        {
            handles.push(task);
        }
    }

    // The hash of the state: a task of its own makes it and keeps it up. Nobody
    // tells it of blocks, it looks where the chain is.
    let state_hash = index_parts.as_ref().and_then(|parts| parts.commitment.clone()).map(|tree| {
        let leadership = leadership.clone();
        let source = tron_index::StateSource {
            stores: stores.state_stores(),
            undo: stores.block_undo.backend().clone(),
            between_blocks: Box::new(move |look| {
                // After a commit that failed a part of a block can be in the stores.
                if let Some(_no_block) = leadership.lock_apply_for_read() {
                    look()
                }
            }),
        };
        let builder = tron_index::CommitmentBuilder::new(source, tree, shutdown.fired.clone());
        let reader = builder.reader();
        let dyn_props = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
        handles.push(tokio::spawn(keep_state_hash(builder, dyn_props, shutdown.clone())));
        reader
    });

    // Index follower + metrics sampler tasks. The follower is the
    // unified gap-closing loop: backfill from the local stores while
    // behind, park on the apply hook's wake-up at the tip, reconcile
    // reorgs by hash. The sampler mirrors the engine's counters into
    // the Prometheus surface every 5s.
    if let Some(parts) = &index_parts {
        spawn_index_follower(
            &mut handles,
            parts.engine.clone(),
            parts.hook.notify_handle(),
            shutdown.clone(),
        );
        let engine = parts.engine.clone();

        // Rolling-window retention for the historical-state archive: prune
        // archived versions older than the configured window on a timer.
        // `prune_for_window` clamps the floor to the live head. Prune runs
        // off the apply path (this detached timer; the capture lock only while
        // the base moves) and concurrently with at-height reads. That the base
        // moves before any row goes is not enough for them: a read may have
        // looked at the base before. Every read is a `tron_index::Ticket`,
        // which finds at its end that the archive has moved on, and is made
        // again. Capture writes only version rows at the head
        // (heights above the floor) plus the head pin, a keyspace disjoint
        // from what prune deletes. Full mode (and the raw
        // capture_state_deltas flag) never prune.
        if config.index.archive.enabled
            && config.index.archive.mode == crate::config::ArchiveMode::Rolling
        {
            if let Some(archive) = parts.archive.as_ref() {
                let prune_writer = archive.writer.clone();
                let retain = config.index.archive.retain_blocks;
                let portion = config.index.firehose.history.batch_blocks.max(1) as u64;
                let prune_dyn_props = stores.dyn_props.clone();
                let mut sd_prune = shutdown.subscribe();
                handles.push(tokio::spawn(async move {
                    let mut ticker = tokio::time::interval(Duration::from_secs(600));
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    ticker.tick().await; // skip the immediate tick
                    loop {
                        tokio::select! {
                            _ = sd_prune.recv() => return,
                            _ = ticker.tick() => {
                                // A pass walks the whole archive: keep it off
                                // the async workers, and run it only once the
                                // floor has moved by a whole shared portion.
                                let writer = prune_writer.clone();
                                let dyn_props = prune_dyn_props.clone();
                                let pass = tokio::task::spawn_blocking(move || {
                                    prune_archive(&writer, dyn_props, retain, portion)
                                })
                                .await;
                                match pass {
                                    Ok(Ok(Some((head, stats)))) if !stats.noop => info!(
                                        rows_scanned = stats.rows_scanned,
                                        rows_deleted = stats.rows_deleted,
                                        base = stats.base_after,
                                        head,
                                        retain_blocks = retain,
                                        "archive: rolling-window prune"
                                    ),
                                    Ok(Ok(_)) => {}
                                    Ok(Err(e)) => warn!(
                                        error = %e,
                                        "archive: rolling-window prune failed; will retry"
                                    ),
                                    Err(e) => warn!(
                                        error = %e,
                                        "archive: rolling-window prune did not finish; will retry"
                                    ),
                                }
                            }
                        }
                    }
                }));
            }
        }

        let archive_sampler = parts
            .archive
            .as_ref()
            .map(|a| (a.reader.clone(), a.counters.clone()));
        let firehose_sampler = parts
            .firehose_tail
            .as_ref()
            .zip(parts.firehose_counters.as_ref())
            .map(|(t, c)| (t.clone(), c.clone()));
        let state_hash = state_hash.clone();
        let m = metrics.clone();
        let mut sd = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sd.recv() => break,
                    _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                }
                let st = engine.status();
                let c = engine.counters();
                use std::sync::atomic::Ordering::Relaxed;
                if let Some((tail, counters)) = &firehose_sampler {
                    m.set_firehose_stats(
                        tail.durable_seq(),
                        counters.entries.load(Relaxed),
                        counters.unwinds.load(Relaxed),
                        counters.gap_repaired_blocks.load(Relaxed),
                    );
                }
                if let Some((reader, counters)) = &archive_sampler {
                    let (base, head) = reader.coverage().ok().flatten().unwrap_or((0, 0));
                    m.set_archive_stats(
                        base,
                        head,
                        counters.blocks_archived.load(Relaxed),
                        counters.entries_written.load(Relaxed),
                        counters.reorg_unwinds.load(Relaxed),
                        counters.gap_repaired_blocks.load(Relaxed),
                        counters.coverage_resets.load(Relaxed),
                    );
                }
                if let Some(state_hash) = &state_hash {
                    m.set_commitment_stats(state_hash.progress());
                }
                m.set_index_stats(
                    st.cursor.unwrap_or(0),
                    st.back_edge.unwrap_or(0),
                    st.floor.unwrap_or(0),
                    (st.target_head.unwrap_or(0) - st.cursor.unwrap_or(0)).max(0),
                    st.backfill_complete && st.at_tip,
                    c.blocks_indexed.load(Relaxed),
                    c.rows_native.load(Relaxed),
                    c.rows_trc20.load(Relaxed),
                    c.rows_trc721.load(Relaxed),
                    c.rows_internal.load(Relaxed),
                    c.rows_logs.load(Relaxed),
                    c.reorg_unwinds.load(Relaxed),
                    c.reorg_rows_deleted.load(Relaxed),
                    c.missing_txinfo_blocks.load(Relaxed),
                );
            }
        }));
    }

    // Filled below, when discovery and the connections start.
    let network = std::sync::Arc::new(tron_rpc::Network::default());
    let rpc_state_of_stores = || {
        let mut state = stores.to_rpc_state(config.rpc.chain_id, &leadership).with_filters(pubsub.filters().clone());
        state.network = network.clone();
        state
    };

    // ERC-4337 bundler (off unless `[bundler] enable = true`). Built once and
    // shared across the JSON-RPC / gRPC / REST RpcStates below.
    let bundler_state = build_bundler_state(config.bundler.as_ref())?;

    // ERC-4337 auto bundling loop: in `auto` mode, drains the bundler mempool
    // into `handleOps` bundles on the configured cadence (manual mode bundles
    // only via `debug_bundler_sendBundleNow`). Shares the same Arc<BundlerState>
    // as the RPC states, so ops accepted over RPC land in the mempool this loop
    // drains. Runs regardless of whether the public RPC is served.
    if let Some(bundler) = bundler_state.clone() {
        let interval = bundler.bundle_interval;
        let loop_state = rpc_state_of_stores()
            .with_bundler_opt(Some(bundler))
            .with_mempool(mempool.clone())
            .with_eth_call_gas_cap(eth_call_gas_cap)
            .with_constant_call_budget(
                constant_call_energy_limit,
                constant_energy_fee,
                constant_max_fee_limit,
            )
            .with_constant_call_timeout_ms(constant_call_timeout_ms);
        let mut sd = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let is_auto = loop_state.bundler.as_ref().map(|b| b.mode())
                            == Some(tron_rpc::bundler::BundlingMode::Auto);
                        if !is_auto {
                            continue;
                        }
                        let st = loop_state.clone();
                        match tokio::task::spawn_blocking(move || tron_rpc::bundler::try_bundle(&st)).await {
                            Ok(bundles) if !bundles.is_empty() => {
                                info!(bundles = bundles.len(), "ERC-4337 auto-bundled ops")
                            }
                            Ok(_) => {}
                            Err(e) => warn!(error = %e, "ERC-4337 bundling task panicked"),
                        }
                    }
                    _ = sd.recv() => {
                        info!("ERC-4337 bundling loop shutting down");
                        break;
                    }
                }
            }
        }));
    }

    // Fork simulation: the at-height archive API state (shared) plus the fork-session
    // registry, built once here so every RPC surface that dispatches
    // `tron_simulateBundle` / `tron_fork*` sees the same forks. The archive
    // powers historical forks (and latest-base forks' raw backends); the
    // registry is created only when `[sim] enabled` (the methods self-gate).
    let archive_api = index_parts
        .as_ref()
        .and_then(|p| p.archive.as_ref())
        .map(|arch| tron_rpc::ArchiveApiState::new(arch.reader.clone(), arch.backends.clone()));
    let sim_state = if config.sim.enabled {
        let s = std::sync::Arc::new(tron_sim::SimState::new(config.sim.to_engine()));
        if archive_api.is_none() {
            warn!(
                "[sim] is on, but it needs the archive of state: every request will be \
                 refused until `[index.archive] enabled = true`"
            );
        }
        info!("🔮 fork simulation enabled");
        Some(s)
    } else {
        None
    };

    // === RPC server ===
    if let Some(listener) = interfaces.json_rpc {
        let mut rpc_state = rpc_state_of_stores()
            .with_bundler_opt(bundler_state.clone())
            .with_metrics(metrics.clone())
            .with_mempool(mempool.clone())
            .with_eth_call_gas_cap(eth_call_gas_cap)
            .with_support_constant(support_constant)
            .with_estimate_energy(estimate_energy_enabled)
            .with_estimate_energy_max_retry(estimate_energy_max_retry)
            .with_constant_call_budget(
                constant_call_energy_limit,
                constant_energy_fee,
                constant_max_fee_limit,
            )
            .with_constant_call_timeout_ms(constant_call_timeout_ms)
            .with_pubsub(pubsub.clone());
        // A producer waits for no reader; wallet gateways use a follower.
        if config.witness.is_none() {
            rpc_state = rpc_state.with_committed_read_gate(leadership.committed_read_gate());
        }
        if let Some(witness) = &config.witness {
            let identity = crate::sr_runtime::SrIdentity::from_runtime_config(&config, witness)
                .map_err(|e| RunError::Rpc(format!("SR identity: {e}")))?;
            rpc_state = rpc_state.with_own_witness(identity.witness_address);
        }
        if let Some(a) = &archive_api {
            rpc_state = rpc_state.with_archive(a.clone());
        }
        if let Some(s) = &sim_state {
            rpc_state = rpc_state.with_sim(s.clone());
        }
        let bound = listener
            .local_addr()
            .map_err(|e| RunError::Rpc(e.to_string()))?;
        info!(%bound, "🔌 JSON-RPC listening");
        let mut sd = shutdown.subscribe();
        // Rate limits: java's JsonRpcServlet sits behind the same
        // rate.limiter.http chain — the `jsonrpc` component (servlet
        // suffix normalized) + the node-wide global limiter.
        let jsonrpc_limits = build_rate_limit_registry(&config.rate_limiter.http);
        let jsonrpc_global = tron_rpc::GlobalRateLimiter::new(
            config.rate_limiter.global_qps,
            config.rate_limiter.global_ip_qps,
        );
        handles.push(tokio::spawn(async move {
            let app =
                tron_rpc::server::router_with_limits(rpc_state, jsonrpc_limits, jsonrpc_global);
            let server = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            );
            tokio::select! {
                r = server => {
                    if let Err(e) = r {
                        error!(error = %e, "RPC server exited");
                    crate::critical_notifications::required_subsystem_failure("node_rpc_failed", &e);
                    }
                }
                _ = sd.recv() => {
                    info!("RPC server shutting down");
                }
            }
        }));
    }

    // === Lite-fullnode history gate (java LiteFnQuery* filters) ===
    let lite_gate_enabled = {
        let lite = stores.is_lite_node();
        if lite && !config.open_history_query_when_lite_fn {
            info!(
                "lite dataset detected: history-query APIs closed \
                 (set open_history_query_when_lite_fn = true to serve them anyway)"
            );
        }
        lite && !config.open_history_query_when_lite_fn
    };

    // === gRPC server ===
    //
    // Mirrors java-tron's port-50051 API surface. Same `RpcState` as
    // the JSON-RPC server, so the two surfaces always see identical
    // data — clients can mix and match.
    if let Some(listener) = interfaces.grpc {
        let mut grpc_state = rpc_state_of_stores()
            .with_bundler_opt(bundler_state.clone())
            .with_metrics(metrics.clone())
            .with_mempool(mempool.clone())
            .with_eth_call_gas_cap(eth_call_gas_cap)
            .with_support_constant(support_constant)
            .with_estimate_energy(estimate_energy_enabled)
            .with_estimate_energy_max_retry(estimate_energy_max_retry)
            .with_constant_call_budget(
                constant_call_energy_limit,
                constant_energy_fee,
                constant_max_fee_limit,
            )
            .with_constant_call_timeout_ms(constant_call_timeout_ms)
            .with_pubsub(pubsub.clone());
        // The firehose tail service mounts on this same port when the
        // durable log is enabled.
        if let Some(handle) = index_parts.as_ref().and_then(|p| p.firehose_tail.clone()) {
            grpc_state = grpc_state.with_firehose(handle);
        }
        let mut sd = shutdown.subscribe();
        // Per-method limits from rate.limiter.rpc
        // (`protocol.Wallet/GetAccount`-style components) + the global
        // ceiling — java's RateLimiterInterceptor + GlobalRateLimiter.
        let grpc_limits = build_rate_limit_registry(&config.rate_limiter.rpc);
        let grpc_global = tron_rpc::GlobalRateLimiter::new(
            config.rate_limiter.global_qps,
            config.rate_limiter.global_ip_qps,
        );
        let lite_gate_for_grpc = lite_gate_enabled;
        handles.push(tokio::spawn(async move {
            // Dropped at shutdown: open streams (a log follower never ends
            // its own) are not waited for.
            let server = tron_grpc::start_server_with_limits_and_gates(
                grpc_state,
                listener,
                std::future::pending::<()>(),
                grpc_limits,
                grpc_global,
                lite_gate_for_grpc,
            );
            tokio::select! {
                r = server => {
                    if let Err(e) = r {
                        error!(error = %e, "gRPC server exited");
                        crate::critical_notifications::required_subsystem_failure("node_grpc_failed", e.as_ref());
                    }
                }
                _ = sd.recv() => {}
            }
        }));
    }

    // === HTTP REST API on port 8090 ===
    //
    // The surface TronWeb / TronGrid / wallet-cli speak. Same
    // `RpcState` as JSON-RPC / gRPC — all three surfaces are live
    // views over the same underlying chainbase.
    if let Some(listener) = interfaces.http {
        let mut http_state = rpc_state_of_stores()
            .with_bundler_opt(bundler_state.clone())
            .with_metrics(metrics.clone())
            .with_mempool(mempool.clone())
            .with_eth_call_gas_cap(eth_call_gas_cap)
            .with_support_constant(support_constant)
            .with_estimate_energy(estimate_energy_enabled)
            .with_estimate_energy_max_retry(estimate_energy_max_retry)
            .with_constant_call_budget(
                constant_call_energy_limit,
                constant_energy_fee,
                constant_max_fee_limit,
            )
            // The /v1 surfaces run constant calls too (token metadata,
            // archive trigger-at-height — the latter over at-height
            // store views, the slowest read path in the node), so the
            // wall-clock budget must apply here exactly as it does on
            // the JSON-RPC and gRPC servers.
            .with_constant_call_timeout_ms(constant_call_timeout_ms);
        // A producer waits for no reader; wallet gateways use a follower.
        if config.witness.is_none() {
            http_state = http_state.with_committed_read_gate(leadership.committed_read_gate());
        }
        // The /v1 address-history surface reads the embedded index;
        // token-metadata resolution additionally needs the constant-
        // call machinery, which `to_rpc_state` already attached.
        if let Some(parts) = &index_parts {
            http_state = http_state.with_index(parts.reader.clone());
            if let Some(arch) = &parts.archive {
                http_state = http_state.with_archive(tron_rpc::ArchiveApiState::new(
                    arch.reader.clone(),
                    arch.backends.clone(),
                ));
            }
        }
        if let Some(state_hash) = &state_hash {
            http_state = http_state.with_commitment(state_hash.clone());
        }
        // Fork simulation on the REST surface (POST /v1/sim/bundle) shares the same
        // fork registry as the JSON-RPC server.
        if let Some(s) = &sim_state {
            http_state = http_state.with_sim(s.clone());
        }
        let bound = listener
            .local_addr()
            .map_err(|e| RunError::Rpc(e.to_string()))?;
        info!(%bound, "🌐 HTTP REST listening");
        let mut sd = shutdown.subscribe();
        // Build the HTTP rate-limit registry from config. Each entry
        // binds a path-tail component (lowercased) to a strategy
        // (QPS / IP-QPS / Preemptible). Missing components pass
        // through unlimited, matching java-tron's interceptor
        // behavior on unconfigured servlets.
        let http_limits = build_rate_limit_registry(&config.rate_limiter.http);
        let http_global = tron_rpc::GlobalRateLimiter::new(
            config.rate_limiter.global_qps,
            config.rate_limiter.global_ip_qps,
        );
        let lite_gate_for_http = lite_gate_enabled;
        handles.push(tokio::spawn(async move {
            let app = tron_rpc::http_rest::router_with_limits(http_state, http_limits, http_global);
            let app = tron_rpc::lite_gate::layer(app, lite_gate_for_http);
            // Bulk reads go through the finished app, gates and limits included.
            let app = tron_rpc::http_rest::with_bulk(app);
            let server = axum::serve(
                listener,
                app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            );
            // Dropped at shutdown: idle keep-alive connections are not waited for.
            tokio::select! {
                r = server => {
                    if let Err(e) = r {
                        error!(error = %e, "HTTP REST server exited");
                        crate::critical_notifications::required_subsystem_failure("node_http_failed", &e);
                    }
                }
                _ = sd.recv() => {}
            }
        }));
    }

    // === SR runtime (block production) ===
    //
    // When `config.witness` is set, the node steps from "sync-only"
    // to "block-producing SR". The runtime task fires every 500ms,
    // checks slot ownership, and produces+applies+broadcasts a
    // block when it owns the current slot.
    //
    // Each per-peer SyncDriver below subscribes to the produced-
    // blocks channel and forwards every notice as a
    // `MessageType::Block` frame — same pattern as the mempool tx
    // broadcast hook.
    let (sr_produced_tx, pbft_channels, sr_snapshot) = if let Some(witness_cfg) = &config.witness {
        let sr_identity =
            crate::sr_runtime::SrIdentity::from_runtime_config(&config, witness_cfg)
                .map_err(|e| RunError::Rpc(format!("SR identity: {e}")))?;
        // PBFT runtime needs its own identity clone (same witness key).
        let pbft_identity =
            crate::sr_runtime::SrIdentity::from_runtime_config(&config, witness_cfg)
                .map_err(|e| RunError::Rpc(format!("PBFT identity: {e}")))?;

        // Build the cross-rotation SR snapshot seeded from the current
        // on-disk active list. Each SyncDriver below clones this Arc
        // and writes future rotations into it; the PBFT runtime clones
        // it and reads from it on every vote-membership check.
        let initial_active =
            tron_chainbase::WitnessScheduleStore::new(stores.witness_schedule.clone())
                .load_active()
                .ok()
                .flatten()
                .unwrap_or_default();
        let sr_snapshot = tron_consensus::shared_from_current(initial_active);
        let runtime = crate::sr_runtime::SrRuntime::new(
            stores.to_state_backends(),
            stores.blocks.clone(),
            stores.witness_schedule.clone(),
            // The canonical fork tree is shared with the peer drivers; a
            // separate one goes stale as either side advances.
            shared_khaos.clone(),
            stores.block_undo.clone(),
            mempool.clone(),
            sr_identity,
            witness_cfg.max_txs_per_block,
        )
        .with_metrics(metrics.clone())
        .with_exec_config(exec_config)
        .with_pubsub(pubsub.clone())
        .with_shared_chain(leadership.clone());
        #[cfg(feature = "private-network")]
        let runtime = runtime.with_private_identities(
            crate::private_network::witness_identities(&config)
                .map_err(|e| RunError::Configuration(e.to_string()))?
        );
        // Witness HA: when a backup group is configured, run the UDP
        // keepalive election and gate production on MASTER status
        // (java BackupManager + BlockHandleImpl.BACKUP_IS_NOT_MASTER).
        let runtime = if !config.node_backup.members.is_empty() {
            let mut sd_backup = shutdown.subscribe();
            let (backup_handle, backup_fut) =
                crate::backup::start(config.node_backup.clone(), async move {
                    let _ = sd_backup.recv().await;
                });
            handles.push(tokio::spawn(backup_fut));
            info!(
                members = config.node_backup.members.len(),
                priority = config.node_backup.priority,
                port = config.node_backup.port,
                "witness HA: backup election active — production gated on MASTER"
            );
            runtime.with_backup(backup_handle)
        } else {
            runtime
        };
        let runtime = match &index_hook {
            Some(hook) => runtime.with_index_hook(hook.clone()),
            None => runtime,
        };
        // Each produced block's writes land behind one durable manifest.
        let runtime = runtime.with_checkpoint(checkpoint_dir.clone());
        let tx = runtime.subscribe_handle();

        // PBFT runtime: spawn alongside SR. Inbound msgs come from
        // SyncDriver per-peer tasks; outbound votes go to SyncDriver
        // per-peer tasks (forwarded as `MessageType::PbftMsg` frames).
        let pbft_channels = crate::pbft_runtime::PbftChannels::new();
        let pbft_runtime = crate::pbft_runtime::PbftRuntime::new(
            stores.dyn_props.clone(),
            stores.witness_schedule.clone(),
            pbft_identity,
            pbft_channels.clone(),
        )
        .with_common_database(stores.common_database.clone())
        .with_sr_snapshot(sr_snapshot.clone())
        .with_metrics(metrics.clone());

        // Bridge: when our SR produces a block, fire a self-signed
        // Prepare for it. We do this by synthesizing a PbftMessage
        // and pushing it onto the PBFT runtime's INBOUND channel —
        // the runtime's machinery then handles it like any other
        // peer-observed Prepare, including emitting onto outbound
        // for SyncDriver to forward to peers.
        let bridge_channels = pbft_channels.clone();
        let bridge_identity =
            crate::sr_runtime::SrIdentity::from_runtime_config(&config, witness_cfg)
                .map_err(|e| RunError::Rpc(format!("PBFT bridge identity: {e}")))?;
        let bridge_dyn_props = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
        let mut produced_rx = tx.subscribe();
        let mut sd_bridge = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sd_bridge.recv() => break,
                    notice = produced_rx.recv() => {
                        if let Ok(n) = notice {
                            let vote = crate::pbft_runtime::prepare_of_produced_block(
                                &bridge_dyn_props, &bridge_identity, n.block_num, &n.block_id,
                            );
                            if let Some(msg) = vote {
                                let _ = bridge_channels.inbound.send(msg);
                            }
                        }
                    }
                }
            }
        }));

        // Spawn the PBFT runtime.
        let sd_pbft = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            pbft_runtime.run(sd_pbft).await;
        }));

        // Spawn the SR runtime.
        let sd_sr = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            runtime.run(sd_sr).await;
        }));

        (Some(tx), Some(pbft_channels), Some(sr_snapshot))
    } else {
        (None, None, None)
    };

    // The interfaces serve and the settings of a producer have been checked.
    *uplink = keep_uplink(&config, &shutdown);

    // === Sync driver: one driver, all peers in rotation ===
    //
    // Peer-set assembly:
    //   - Start from `config.p2p.peers` (CLI/TOML-supplied). May be empty —
    //     there is no hardcoded seed list; the node finds peers on its own.
    //   - The DNS tree (trondisco.net) is walked below and its endpoints merged
    //     in (deduped), which is the primary bootstrap with no `--peer`.
    //   - If `config.p2p.discover_enable`, spawn a KadService on the advertise
    //     port (UDP) bootstrapped from the assembled set, wait
    //     `discover_bootstrap_ms` for the routing table to fill, then merge the
    //     discovered peers in (deduped) — talking to the wider TRON network
    //     like a real java-tron node.
    let seed_peers = assemble_peers(&config.p2p);
    let mut combined_peers = seed_peers.clone();

    // Build NodePersistService over the `common` store. java-tron's
    // discovery layer flushes the active table to disk every 60s and
    // re-seeds from it on startup. This is what lets a restart skip
    // re-bootstrapping from discovery when a usable peer set is
    // already on disk.
    let node_persist = crate::node_persist::NodePersistService::new(
        Arc::new(tron_chainbase::CommonStore::new(stores.common.clone())),
        config.p2p.node_discovery_persist,
    );
    // On startup: load persisted peers and merge into combined_peers.
    // We dedupe against the seed set so an explicit CLI peer doesn't
    // get duplicated.
    if node_persist.enabled() {
        let mut seen: std::collections::HashSet<String> = combined_peers.iter().cloned().collect();
        let mut loaded = 0usize;
        for node in node_persist.read() {
            let s = format!("{}:{}", node.host, node.port);
            if seen.insert(s.clone()) {
                combined_peers.push(s);
                loaded += 1;
            }
        }
        if loaded > 0 {
            info!(
                loaded,
                total_unique = combined_peers.len(),
                "node_persist: re-seeded discovery from disk"
            );
        }
    }

    // `--explore` tip discovery + dashboard is set up below, AFTER peer
    // discovery has populated `combined_peers` (we probe discovered peers for
    // the live tip, not the overloaded hardcoded seeds).

    // Shared, continuously-grown discovery pool for rotation drivers
    // (java-tron-like always-active discovery). The Kad feeder below
    // appends freshly-discovered peers to it on a timer; each rotation
    // driver merges new entries into its working dial set so a long-running
    // node keeps finding peers as the startup snapshot ages. Bounded so a
    // months-long run can't grow it without limit.
    const DYNAMIC_POOL_CAP: usize = 4096;
    let dynamic_pool: Arc<std::sync::Mutex<Vec<String>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));

    // DNS-tree discovery (EIP-1459-style). For each configured
    // `tree://{pubkey}@{domain}` URL, walk the TXT-record tree and
    // merge the discovered endpoints into the dial list. This is the
    // production peer-discovery path — the mainnet tree typically
    // returns 2000+ endpoints. It runs before the Kad service starts so a
    // node with no configured peers still has endpoints to bootstrap from.
    if !config.p2p.disabled && !config.p2p.discover_tree_urls.is_empty() {
        let query_timeout = Duration::from_millis(config.p2p.discover_tree_query_timeout_ms);
        let mut tree_total = 0usize;
        let mut seen: std::collections::HashSet<String> = combined_peers.iter().cloned().collect();
        for url in &config.p2p.discover_tree_urls {
            match tron_net::resolve_dns_tree(url, query_timeout).await {
                Ok(eps) => {
                    let n = eps.len();
                    tree_total += n;
                    for addr in eps {
                        let s = addr.to_string();
                        if seen.insert(s.clone()) {
                            combined_peers.push(s);
                        }
                    }
                    info!(
                        url = url.as_str(),
                        endpoints = n,
                        total_unique = combined_peers.len(),
                        "dns: tree walk complete"
                    );
                }
                Err(e) => {
                    warn!(url = url.as_str(), error = %e,
                          "dns: tree walk failed; continuing");
                }
            }
        }
        if tree_total > 0 {
            info!(
                tree_endpoints_total = tree_total,
                combined_peers = combined_peers.len(),
                "dns: discovery complete"
            );
        }
    }

    // The Kad service is how other nodes learn this one exists: without it
    // nobody ever dials the inbound listener. It bootstraps from whatever is
    // known by now — configured peers first, then the persisted table, then
    // the DNS tree — so it also starts when no peer is configured.
    let kad_seeds = kad_bootstrap_seeds(&combined_peers, KAD_BOOTSTRAP_SEEDS);
    if !config.p2p.disabled && config.p2p.discover_enable && !kad_seeds.is_empty() {
        let seed_socks = kad_seeds;
        let bind_addr: std::net::SocketAddr = format!("0.0.0.0:{}", config.p2p.advertise_port)
            .parse()
            .unwrap();
        let home_id = random_node_id_64();
        // The home endpoint names the advertise address, never the bind
        // address above: java-tron drops a discovery packet whose `from`
        // is `0.0.0.0` (`KadMessage.valid`). Both parts were checked by
        // `P2pConfig::validate`.
        let public_addr: std::net::SocketAddr =
            format!("{}:{}", config.p2p.advertise_host(), config.p2p.advertise_port)
                .parse()
                .unwrap();
        #[cfg(not(feature = "private-network"))]
        let network_id = config.chain.p2p_version();
        #[cfg(feature = "private-network")]
        let network_id = private_profile.p2p_network_id;
        let kad_seed_count = seed_socks.len();
        match tron_net::KadService::new(bind_addr, home_id, public_addr, network_id, seed_socks)
            .await
        {
            Ok(kad) => {
                let handle = kad.handle();
                let known = handle.clone();
                network.nodes_from(move || known.known_peers());
                let sd_kad = shutdown.subscribe();
                handles.push(tokio::spawn(async move {
                    kad.run(async move {
                        let mut sd = sd_kad;
                        let _ = sd.recv().await;
                    })
                    .await;
                }));
                // Block briefly so the first wave of pongs/neighbours can
                // populate the table. After this we snapshot — if more
                // peers arrive later they're picked up on the next run.
                tokio::time::sleep(Duration::from_millis(config.p2p.discover_bootstrap_ms)).await;
                let discovered = handle.known_peers();
                let discovered_n = discovered.len();
                let mut seen: std::collections::HashSet<String> =
                    combined_peers.iter().cloned().collect();
                for addr in &discovered {
                    let s = addr.to_string();
                    if seen.insert(s.clone()) {
                        combined_peers.push(s);
                    }
                }
                info!(
                    seeds = kad_seed_count,
                    discovered = discovered_n,
                    total_unique = combined_peers.len(),
                    "kad: bootstrap snapshot taken"
                );

                // Periodic flush: every 60s by default, snapshot the
                // KadService's known-peers table and persist up to
                // `MAX_NODES_WRITE_TO_DB` of them via
                // NodePersistService. On shutdown, do one final flush
                // so the next restart has the latest set. java-tron
                // parity: `NodePersistService.init` / `db_commit`.
                if node_persist.enabled() {
                    let persist = node_persist.clone();
                    let kad_handle = handle.clone();
                    let interval_ms = config.p2p.node_discovery_persist_interval_ms;
                    let mut sd_persist = shutdown.subscribe();
                    handles.push(tokio::spawn(async move {
                        let mut ticker =
                            tokio::time::interval(Duration::from_millis(interval_ms.max(1_000)));
                        ticker.tick().await; // skip the immediate tick
                        loop {
                            tokio::select! {
                                _ = sd_persist.recv() => {
                                    // Final flush on shutdown. `write_batch`
                                    // returns a count and logs any store error
                                    // internally, so discarding it is correct.
                                    let snap = snapshot_for_persist(&kad_handle);
                                    let _ = persist.write_batch(&snap);
                                    return;
                                }
                                _ = ticker.tick() => {
                                    let snap = snapshot_for_persist(&kad_handle);
                                    let _ = persist.write_batch(&snap);
                                }
                            }
                        }
                    }));
                }

                // Always-active discovery feeder: every 30s, fold the
                // KadService's freshly-discovered peers into the shared
                // rotation pool (deduped, capped). Rotation drivers pick
                // these up on their next loop, so the dial set keeps
                // refreshing for the life of the process — no restart
                // needed to reach peers found after startup. Mirrors
                // java-tron's continuously-refreshed node table.
                {
                    let feeder_handle = handle.clone();
                    let feeder_pool = dynamic_pool.clone();
                    let mut sd_feeder = shutdown.subscribe();
                    handles.push(tokio::spawn(async move {
                        let mut ticker = tokio::time::interval(Duration::from_secs(30));
                        ticker.tick().await; // skip immediate tick
                        loop {
                            tokio::select! {
                                _ = sd_feeder.recv() => return,
                                _ = ticker.tick() => {
                                    let discovered = feeder_handle.known_peers();
                                    if let Ok(mut g) = feeder_pool.lock() {
                                        let mut added = 0usize;
                                        for addr in discovered {
                                            let s = addr.to_string();
                                            if g.contains(&s) {
                                                continue;
                                            }
                                            // FIFO-evict the oldest at the cap so a
                                            // long run keeps cycling in freshly-
                                            // discovered peers instead of freezing
                                            // on the first cap-full snapshot.
                                            if g.len() >= DYNAMIC_POOL_CAP {
                                                g.remove(0);
                                            }
                                            g.push(s);
                                            added += 1;
                                        }
                                        if added > 0 {
                                            debug!(
                                                added,
                                                pool = g.len(),
                                                "discovery feeder: new peers folded into rotation pool"
                                            );
                                        }
                                    }
                                }
                            }
                        }
                    }));
                }
            }
            Err(e) => {
                warn!(error = %e, port = config.p2p.advertise_port,
                      "kad: UDP bind failed; continuing with seed-only dial list");
            }
        }
    }

    // Periodic DNS-tree refresh. The walk above is a one-shot startup
    // snapshot; on a long run those endpoints go stale (good servers drop
    // off, dial targets die), and without `discover_enable` there is no Kad
    // feeder replenishing the rotation pool — so a sync-only node's
    // throughput decays until a manual restart re-walks the tree. Re-walk on
    // a timer and fold fresh endpoints into the shared `dynamic_pool` the
    // rotation drivers consume, independent of `discover_enable`. The drivers
    // already demote dead peers via per-peer backoff; this keeps a fresh
    // supply flowing in to replace them.
    if !config.p2p.disabled && !config.p2p.discover_tree_urls.is_empty() {
        let urls = config.p2p.discover_tree_urls.clone();
        let query_timeout = Duration::from_millis(config.p2p.discover_tree_query_timeout_ms);
        let refresh_pool = dynamic_pool.clone();
        let mut sd_dns = shutdown.subscribe();
        // Gentle on the tree's DNS, frequent enough to cycle in fresh peers
        // well within a single multi-hour sync.
        const DNS_REFRESH_INTERVAL: Duration = Duration::from_secs(600);
        handles.push(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(DNS_REFRESH_INTERVAL);
            ticker.tick().await; // skip the immediate tick — startup already walked
            loop {
                tokio::select! {
                    _ = sd_dns.recv() => return,
                    _ = ticker.tick() => {
                        let mut fresh: Vec<String> = Vec::new();
                        for url in &urls {
                            match tron_net::resolve_dns_tree(url, query_timeout).await {
                                Ok(eps) => {
                                    fresh.extend(eps.into_iter().map(|a| a.to_string()))
                                }
                                Err(e) => warn!(
                                    url = url.as_str(), error = %e,
                                    "dns: periodic tree re-walk failed; continuing"
                                ),
                            }
                        }
                        if fresh.is_empty() {
                            continue;
                        }
                        if let Ok(mut g) = refresh_pool.lock() {
                            let present: std::collections::HashSet<String> =
                                g.iter().cloned().collect();
                            let mut added = 0usize;
                            for s in fresh {
                                if present.contains(&s) {
                                    continue;
                                }
                                // FIFO-evict the oldest entry at the cap so fresh
                                // peers always get a slot — otherwise a long run
                                // freezes on the first cap-full snapshot. The
                                // rotation drivers keep already-dialed peers in
                                // their own working set, so an eviction here only
                                // stops the pool from blocking new discoveries.
                                if g.len() >= DYNAMIC_POOL_CAP {
                                    g.remove(0);
                                }
                                g.push(s);
                                added += 1;
                            }
                            if added > 0 {
                                info!(
                                    added, pool = g.len(),
                                    "dns: periodic re-walk folded fresh peers into rotation pool"
                                );
                            }
                        }
                    }
                }
            }
        }));
    }

    // `--explore` / `--mempool` live dashboards. Both bootstrap from a real
    // recent tip and follow the live tail decode-only; `--mempool` additionally
    // watches the pending tx stream peers broadcast once we're at the tip.
    //
    // Bootstrap tip: an explicit `--tip-test` checkpoint wins; otherwise
    // discover it over p2p from the freshly DISCOVERED peer pool (not the
    // hardcoded seeds — those bootstrap nodes are overloaded and ban new
    // dials). We ask peers for their head, spoof ours to it, then `follow_tip`
    // makes the drivers anchor there and stream the live tail. Renderers paint
    // to stdout (logs go to stderr). `--mempool` takes precedence when both
    // flags are set.
    let mut explore_state: Option<Arc<crate::explore::ExploreState>> = None;
    if config.p2p.explore || config.p2p.mempool {
        let mode = if config.p2p.mempool {
            "mempool"
        } else {
            "explore"
        };
        let tip_num = if let Some(cp) = &config.p2p.tip_test {
            cp.block_num
        } else {
            // Discovering + spoofing the tip moves the head pointer forward
            // without applying blocks; refuse on a data-dir that already holds
            // a synced chain so the dashboard never clobbers a real node's head
            // (see `guard_head_spoof`). The `--tip-test` branch above already
            // went through the same guard.
            guard_head_spoof(&stores, &format!("--{mode}"))?;
            info!("{mode}: discovering the live tip from the peer network…");
            match discover_tip(&combined_peers).await {
                Some((num, hash)) => {
                    use tron_chainbase::DynamicPropertiesStore;
                    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
                    dp.save_latest_block_header_number(num);
                    dp.save_latest_block_header_hash(&hash);
                    info!(tip = num, "{mode}: locked onto the live tip");
                    num
                }
                None => {
                    error!(
                        "{mode}: couldn't reach a peer to learn the tip — check your \
                         connection, or pass --peer HOST:18888"
                    );
                    0
                }
            }
        };
        if config.p2p.mempool {
            // Pending txs flow into the shared mempool via the sync driver's
            // inbound `Trx` / `Trxs` handlers once we reach the tip; the
            // observer subscribes to that mempool and folds each into the
            // dashboard state. No explore (block) dashboard in this mode.
            let jsonl = config.p2p.mempool_json.as_deref().map(|p| {
                Arc::new(if p == "-" {
                    crate::mempool_explore::JsonlSink::Stdout
                } else {
                    crate::mempool_explore::JsonlSink::File(std::path::PathBuf::from(p))
                })
            });
            let st = Arc::new(crate::mempool_explore::MempoolState::new(tip_num));
            tokio::spawn(crate::mempool_explore::run_observer(
                st.clone(),
                mempool.clone(),
                jsonl,
                shutdown.subscribe(),
            ));
            tokio::spawn(crate::mempool_explore::run_renderer(
                st,
                shutdown.subscribe(),
            ));
        } else {
            let st = Arc::new(crate::explore::ExploreState::new(tip_num));
            st.set_discovered(combined_peers.len());
            tokio::spawn(crate::explore::run_renderer(
                st.clone(),
                shutdown.subscribe(),
            ));
            explore_state = Some(st);
        }
    }

    // Filter out peers we dialed recently — within the upstream's 60s
    // `bannedNodes` window (plus margin). Re-dialing immediately after
    // a restart would just refresh those bans, locking us out for
    // another window. The state file at `data_dir/peer_state.json`
    // tracks last-dial timestamps across binary restarts.
    let peer_state = crate::peer_state::PeerState::load(&config.data_dir);
    let pruned_old = peer_state.prune(24 * 60 * 60 * 1000);
    if pruned_old > 0 {
        debug!(
            removed = pruned_old,
            "peer-state: pruned entries older than 24h"
        );
    }
    let before_filter = combined_peers.len();
    let filtered_out: Vec<String> = combined_peers
        .iter()
        .filter(|p| peer_state.was_dialed_recently(p))
        .cloned()
        .collect();
    combined_peers.retain(|p| !peer_state.was_dialed_recently(p));
    if !filtered_out.is_empty() {
        info!(
            skipped = filtered_out.len(),
            remaining = combined_peers.len(),
            window_ms = crate::peer_state::SKIP_AFTER_DIAL_MS,
            "peer-state: skipping recently-dialed peers"
        );
        if combined_peers.is_empty() {
            warn!("peer-state filtered the entire dial list; restoring to avoid stall");
            combined_peers = filtered_out;
        } else {
            let _ = before_filter;
        }
    }

    // The FULL discovered set — every peer DNS + Kad + persistence found
    // (typically 2500+). Rotation drivers hunt across ALL of these for an
    // available peer; `max_peers` bounds the number of concurrent
    // CONNECTIONS (rotation driver count) below, NOT the size of the pool
    // they search: a capped pool starves rotation down to a handful of
    // mostly-saturated peers.
    let full_discovered_pool: Vec<String> = combined_peers.clone();
    // Keep `combined_peers` capped only as the bound on driver COUNT (the
    // emptiness check below + the rotation-driver budget). Shuffle the
    // non-seed tail so the sample is diverse.
    if combined_peers.len() > config.p2p.max_peers {
        let seed_count = seed_peers.len().min(combined_peers.len());
        let (head, tail) = combined_peers.split_at_mut(seed_count);
        use rand::seq::SliceRandom;
        tail.shuffle(&mut rand::thread_rng());
        let mut shuffled: Vec<String> = head.iter().cloned().collect();
        // saturating_sub: when `max_peers` < seed count (a small-VM
        // config), keep just the seeds rather than underflow-panicking.
        shuffled.extend(
            tail.iter()
                .take(config.p2p.max_peers.saturating_sub(seed_count))
                .cloned(),
        );
        combined_peers = shuffled;
    }

    // Shared process-wide inbound-bytes budget: a single ceiling on
    // frame bytes being buffered across ALL peer connections — the inbound
    // server AND every outbound dialer draw from this one pool. Without it
    // the per-frame `MAX_FRAME_BYTES` (10 MiB) multiplies into
    // `peers × 10 MiB` of potentially-pinned RAM under a many-peer flood
    // (~2 GiB at 200 peers). 512 MiB sits far above normal use (a handful
    // of peers mid-block is tens of MiB) while capping the pathological case;
    // a peer whose frame would breach the ceiling is shed with
    // `FrameError::BudgetExceeded` and reconnects.
    const INBOUND_BUDGET_BYTES: usize = 512 * 1024 * 1024;
    let inbound_budget = tron_net::InboundByteBudget::new(INBOUND_BUDGET_BYTES);

    // Inbound P2P listener — lets other peers (java-tron deployments and our
    // own kind) sync FROM us. Independent of the outbound dialers below: we
    // serve even with zero configured outbound peers. Bind failures are
    // non-fatal (the node keeps running as an outbound-only client).
    if config.p2p.listen && !config.p2p.disabled {
        let listen_host = config.p2p.listen_host.clone();
        let listen_port = config.p2p.advertise_port;
        match format!("{listen_host}:{listen_port}").parse::<std::net::SocketAddr>() {
            Ok(addr) => {
                let inbound_state = stores.to_state_backends();
                let server = std::sync::Arc::new(
                    crate::inbound::InboundServer::new(
                        inbound_state.block_index.clone(),
                        stores.blocks.clone(),
                        inbound_state.dyn_props.clone(),
                        Some(mempool.clone()),
                        tron_chainbase::BlockIndexStore::new(stores.block_index.clone())
                            .get(0)
                            .unwrap_or_else(|_| {
                                tron_types::genesis_block_id(&config.chain.chain().genesis_inputs())
                            }),
                        config.p2p.advertise_port,
                        Some(metrics.clone()),
                        config.p2p.max_peers,
                    )
                    .with_network_id(config.chain.p2p_version())
                    .with_inbound_budget(inbound_budget.clone())
                    .with_advertise_host(config.p2p.advertise_host()),
                );
                #[cfg(feature = "private-network")]
                let server = std::sync::Arc::new(
                    std::sync::Arc::try_unwrap(server).ok().expect("new private inbound server")
                        .with_private_network(private_profile.p2p_network_id)
                        // Our own nodes are the only ones that can tell a
                        // follower a block exists: announce every new head.
                        .with_head_announcements(pubsub.clone(), leadership.clone())
                );
                let sd = shutdown.subscribe();
                handles.push(tokio::spawn(crate::inbound::run_inbound_listener(
                    server, addr, sd,
                )));
            }
            Err(e) => {
                warn!(listen_host, listen_port, error = %e,
                    "invalid p2p listen address — inbound listener disabled");
            }
        }
    }

    if !config.p2p.disabled && !combined_peers.is_empty() {
        // Multi-peer sync: one independent `SyncDriver` per configured
        // peer, each running in its own tokio task. They share the
        // RocksDB backends (Arc-cloned), metrics sink, and mempool, so
        // accepted blocks all land in the same store and metric
        // counters aggregate globally. Each driver maintains its own
        // local `prev_id`/dispatch state and its own `DriverStats`;
        // a single follower task aggregates per-peer stats once all
        // drivers exit, then emits the combined `sync driver stats`
        // log line.
        //
        // Duplication trade-off: with N peers all syncing from the
        // same head, each will try to fetch overlapping block ranges
        // (each driver thinks it is the only one). RocksDB last-write
        // wins so correctness is preserved, but bandwidth and CPU are
        // wasted on duplicate `accept_block` calls. The win is
        // reliability — any single peer going down doesn't stall the
        // chain because the others keep advancing the head.
        let state = state_backends(&stores);
        let blocks_backend = stores.blocks.clone();
        let undo_store = stores.block_undo.clone();
        let mut driver_handles = Vec::new();
        // Pre-compute fast-forward membership once. Operator-supplied
        // `fastForwardNodes` entries are compared by full HOST:PORT
        // string (matches the peer key used by the driver) — IP-only
        // entries would need normalisation that this loader doesn't
        // do.
        let fast_forward_set: std::collections::HashSet<String> =
            config.p2p.fast_forward_nodes.iter().cloned().collect();

        // Shared P2P-scoring scaffolding: each SyncDriver writes
        // touches + disconnect reasons against `node_stats`; each
        // registers itself in `peer_registry` on handshake-success.
        // `ResilienceService` periodically reads the registry and
        // broadcasts an eviction peer-key on `eviction_tx`, which the
        // matching SyncDriver observes inside its loop.
        let node_stats = crate::node_statistics::NodeStatisticsTable::new();
        // Periodic prune of the per-peer statistics table — it's keyed by
        // peer and entries were never removed in production, so over a
        // long run with rotation touching thousands of distinct peers it
        // grew without bound. Drop entries idle > 1h every 5 min.
        {
            let pruner = node_stats.clone();
            let mut sd_prune = shutdown.subscribe();
            handles.push(tokio::spawn(async move {
                let mut tick = tokio::time::interval(Duration::from_secs(300));
                tick.tick().await; // skip immediate tick
                loop {
                    tokio::select! {
                        _ = sd_prune.recv() => return,
                        _ = tick.tick() => {
                            pruner.prune_older_than(Duration::from_secs(3600)).await;
                        }
                    }
                }
            }));
        }
        let peer_registry = crate::PeerRegistry::new();
        let connected = peer_registry.clone();
        network.peers_from(move || connected.told());
        // A producing node's own blocks move the registry's block clock, as
        // java's `latestSaveBlockTime`: the isolation rule below must not
        // cut the followers of a chain this node itself keeps moving.
        if let Some(produced) = &sr_produced_tx {
            let reg = peer_registry.clone();
            let blocks = produced.subscribe();
            let mut sd = shutdown.subscribe();
            handles.push(tokio::spawn(async move {
                tokio::select! {
                    _ = sd.recv() => {}
                    _ = reg.follow_produced_blocks(blocks, crate::node_statistics::unix_now_ms) => {}
                }
            }));
        }
        let (eviction_tx, _eviction_rx_keep_alive) = tokio::sync::broadcast::channel::<String>(64);
        // Single-active-syncer coordinator shared by every per-peer driver:
        // exactly one leads (requests + applies blocks) while the rest
        // stand by, so concurrent drivers don't race the shared head.
        let leadership = leadership.clone();

        // ONE fork tree shared by the whole driver fleet. With a private one, a
        // driver promoted to leader after a standby stretch would hold a stale
        // tree missing the ancestry other leaders applied, the block it drained
        // would be stashed as an orphan and the head would stand still.
        // With a single shared tree every push
        // goes into the same tree under the fleet apply lock, so a promoted
        // leader's next block always links and executes. (The SR runtime, in
        // witness mode, shares the tree and the lock.)
        let shared_khaos = shared_khaos.clone();

        // Cooperative multi-peer fetch pool, shared by every driver: workers
        // fetch the backlog in parallel (each within its peer's offered
        // window) and the leader applies in order. `None` ⇒ single-peer path.
        let fetch_pool = if config.p2p.multi_peer_fetch {
            Some(std::sync::Arc::new(crate::sync::SyncFetchPool::new()))
        } else {
            None
        };
        info!(
            multi_peer_fetch = config.p2p.multi_peer_fetch,
            "cooperative fetch"
        );

        // Active-peers gauge sampler. Reads `peer_registry.len()` every
        // 5 s and pushes it into the metrics handle so a Prometheus
        // scrape always reflects current connection count even between
        // explicit register/unregister events.
        {
            let m = metrics.clone();
            let reg = peer_registry.clone();
            let mut sd = shutdown.subscribe();
            handles.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = sd.recv() => break,
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                    m.set_active_peers(reg.len() as i64);
                }
            }));
        }
        // Spawn the resilience service. We tick once a minute (java-
        // tron uses 10–30s; one minute is plenty for a node-driver
        // scheduler that's mostly a safety net). The decision channel
        // is `eviction_tx`; SyncDrivers `subscribe()` to receive
        // peer-keys to drop.
        //
        // The policy's per-peer inputs are live: the sync driver updates
        // `need_sync_from_peer` on every ChainInventory, `need_sync_from_us`
        // on every SyncBlockChain it serves, and `block_recv_ms` on every
        // Block frame — so the isolation-breakout rule (no block from ANY
        // peer for 60s while we hold adv-eligible peers) can actually fire.
        // The registry's node-wide block clock is the other input of that
        // rule: a chain that is moving is never isolated.
        // `open_full_tcp_disconnect` stays false deliberately: the random-
        // elimination rule exists for nodes accepting inbound connections at
        // their cap, which we don't yet do; with all-outbound dialers it
        // would only churn useful peers.
        {
            let resilience = crate::resilience::ResilienceService {
                config: crate::resilience::ResilienceConfig {
                    max_connections: config.p2p.max_peers,
                    min_connections: 8,
                    min_active_connections: 1,
                    inactive_threshold: std::time::Duration::from_secs(600),
                    block_not_change_threshold: std::time::Duration::from_secs(60),
                    retention_percent: 0.8,
                    min_broadcast_peer_size: 3,
                },
                statistics: node_stats.clone(),
                tick_interval: std::time::Duration::from_secs(60),
                open_full_tcp_disconnect: false,
            };
            let registry_for_peers_fn = peer_registry.clone();
            let registry_for_block_clock = peer_registry.clone();
            let eviction_tx_resilience = eviction_tx.clone();
            let (decisions_tx, mut decisions_rx) =
                tokio::sync::mpsc::channel::<crate::resilience::ResilienceDecision>(64);
            let mut sd_resilience = shutdown.subscribe();
            // Consumer: forward each decision's peer key onto the
            // eviction broadcast channel + log it. Closes on
            // shutdown.
            handles.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = sd_resilience.recv() => return,
                        msg = decisions_rx.recv() => {
                            let Some(decision) = msg else { return };
                            info!(
                                peer = %decision.peer_key,
                                cause = ?decision.cause,
                                "resilience: evicting peer"
                            );
                            let _ = eviction_tx_resilience.send(decision.peer_key);
                        }
                    }
                }
            }));
            // The service itself ends only when it next finds its channel
            // closed, up to a tick (60 s) later: this was the task every stop
            // waited the whole guard for. It holds no state to finish.
            let mut sd_resilience_run = shutdown.subscribe();
            handles.push(tokio::spawn(async move {
                tokio::select! {
                    _ = resilience.run_with_block_clock(
                        move || registry_for_peers_fn.snapshot(),
                        move || registry_for_block_clock.last_block_ms(),
                        decisions_tx,
                    ) => {}
                    _ = sd_resilience_run.recv() => {}
                }
            }));
        }
        // Peer connectivity model (java-tron-like). Explicitly-configured
        // peers (`--peer` / `config.peers`) each get a DEDICATED driver
        // pinned to that one peer, so a reliable configured peer (e.g. a
        // LAN node) is always dialed. The rest of the connection budget is
        // filled with ROTATION drivers, each handed the FULL discovered
        // pool — the driver's built-in rotation then hunts across every
        // known peer for an available one instead of being pinned to a
        // single (usually-saturated) peer. This is what makes syncing from
        // public peers work even with no configured peer: a 1-element pool
        // would make the rotation logic a no-op.
        let configured_set: std::collections::HashSet<String> =
            config.p2p.peers.iter().cloned().collect();
        // Rotation drivers search the FULL discovered pool (not the
        // driver-count-capped `combined_peers`), so they can hunt across
        // thousands of peers for an available one.
        let rotation_pool: Vec<String> = full_discovered_pool
            .iter()
            .filter(|p| !configured_set.contains(*p))
            .cloned()
            .collect();
        // `(peers_for_driver, pinned)` — pinned drivers keep the exact
        // single-peer behaviour; rotation drivers share the full pool.
        let mut driver_specs: Vec<(Vec<String>, bool)> = config
            .p2p
            .peers
            .iter()
            .map(|p| (vec![p.clone()], true))
            .collect();
        // Cap the rotation fleet. Each rotation driver is a full sync task
        // (own fork tree, own mempool-broadcast subscription, a live
        // connection) — 60 of them is wasteful (extra GBs of fork-tree RAM,
        // 60 broadcast subscribers → "broadcast channel lagged" drops, and
        // CPU forwarding every tx 60×). A couple dozen rotating connections
        // give ample peer diversity + failover while staying light for
        // months-long uptime. Each still hunts the FULL discovered pool.
        const MAX_ROTATION_DRIVERS: usize = 24;
        let n_rotation = config
            .p2p
            .max_peers
            .saturating_sub(driver_specs.len())
            .min(MAX_ROTATION_DRIVERS);
        if !rotation_pool.is_empty() {
            for _ in 0..n_rotation.max(1) {
                driver_specs.push((rotation_pool.clone(), false));
            }
        }
        info!(
            pinned = config.p2p.peers.len(),
            rotation_drivers = driver_specs.iter().filter(|(_, p)| !p).count(),
            pool_size = rotation_pool.len(),
            "peer drivers: configured peers pinned, rest rotate the full discovered pool"
        );
        // === Event subscription ([event] → plugin registry → EventBus) ===
        //
        // java-tron's EventPluginLoader equivalent: the registry holds the
        // compiled-in sinks (kafka); `[event] enable = true` +
        // `path` pick one and every applied block fans out the java-shaped
        // triggers (block/transaction/contractevent/contractlog/solidity),
        // post-filter. Disabled → empty bus, zero per-block cost.
        let event_bus = {
            let mut registry = tron_eventer::PluginRegistry::new();
            registry.register(tron_eventer_kafka::KafkaPluginFactory);
            match crate::event_loader::build_event_bus(config.event.as_ref(), &registry) {
                Ok(bus) => {
                    if !bus.is_empty() {
                        info!("event plugin: bus active");
                    }
                    bus
                }
                Err(e) => {
                    error!(error = %e, "event plugin: loader failed; continuing WITHOUT event subscription");
                    tron_eventer::EventBus::default()
                }
            }
        };

        // Pipelined block apply (`vm.pipelined_apply`, default on): the
        // leader's drain batches overlap each block's commit + undo-log
        // I/O with the next block's execution. Gated off when this node
        // produces blocks — the SR runtime applies its own blocks to the
        // shared state outside the sync driver, and the pipeline's
        // visibility overlay must be the only in-flight writer.
        let pipelined_apply_enabled =
            config.vm.pipelined_apply && config.witness.is_none() && !config.assist.enable;
        if config.vm.pipelined_apply && config.witness.is_some() {
            info!(
                "vm.pipelined_apply disabled: witness mode applies blocks outside the sync drivers"
            );
        }
        for (driver_peers, pinned) in driver_specs {
            let peer_is_fast_forward = pinned
                && driver_peers
                    .first()
                    .map(|p| fast_forward_set.contains(p))
                    .unwrap_or(false);
            // Label for stats aggregation: the peer for a pinned driver,
            // or a generic tag for a rotation driver (which cycles many).
            let driver_label = if pinned {
                driver_peers
                    .first()
                    .cloned()
                    .unwrap_or_else(|| "pinned".to_string())
            } else {
                "rotation".to_string()
            };
            let cfg = crate::sync::SyncConfig {
                peers: driver_peers,
                max_blocks: config.p2p.max_blocks,
                tail_interval: std::time::Duration::from_secs(3),
                initial_backoff: std::time::Duration::from_secs(5),
                blocks_backend: blocks_backend.clone(),
                progress_log_interval: config.p2p.progress_log_interval,
                advertise_port: config.p2p.advertise_port,
                tip_test: config.p2p.tip_test.is_some(),
                p2p_rate_limits: config.rate_limiter.p2p.clone(),
                fetch_block_timeout: std::time::Duration::from_millis(
                    config.p2p.fetch_block_timeout_ms.clamp(100, 1000),
                ),
                fetch_inflight_per_peer: config.p2p.sync_fetch_inflight_per_peer.clamp(16, 100),
                peer_is_fast_forward,
                follow_tip: config.p2p.follow_tip,
            };
            let sd = shutdown.subscribe();
            let state_for_peer = state.clone();
            let metrics_for_peer = metrics.clone();
            let mempool_for_peer = mempool.clone();
            let undo_for_peer = undo_store.clone();
            let produced_for_peer = sr_produced_tx.clone();
            let pbft_for_peer = pbft_channels.clone();
            let peer_state_for_peer = peer_state.clone();
            let sr_snapshot_for_peer = sr_snapshot.clone();
            let node_stats_for_peer = node_stats.clone();
            let peer_registry_for_peer = peer_registry.clone();
            let eviction_tx_for_peer = eviction_tx.clone();
            let leadership_for_peer = leadership.clone();
            let shared_khaos_for_peer = shared_khaos.clone();
            let exec_config_for_peer = exec_config;
            let checkpoint_for_peer = checkpoint_dir.clone();
            let pubsub_for_peer = pubsub.clone();
            // Rotation drivers (not pinned to a configured peer) share the
            // continuously-grown discovery pool; pinned drivers keep their
            // fixed single peer.
            let dynamic_pool_for_peer = if pinned {
                None
            } else {
                Some(dynamic_pool.clone())
            };
            let fetch_pool_for_peer = fetch_pool.clone();
            let explore_for_peer = explore_state.clone();
            let index_hook_for_peer = index_hook.clone();
            let assist_for_peer = assisted_sync.clone();
            let event_bus_for_peer = event_bus.clone();
            let inbound_budget_for_peer = inbound_budget.clone();
            let advertise_host_for_peer = config.p2p.advertise_host().to_string();
            let chain_network_id = config.chain.p2p_version();
            #[cfg(feature = "private-network")]
            let private_network_id = private_profile.p2p_network_id;
            #[cfg(feature = "private-network")]
            let private_poll_interval = std::time::Duration::from_millis(
                config.private_network.as_ref().expect("validated private profile").tip_poll_interval_ms);
            driver_handles.push(tokio::spawn(async move {
                let mut driver = crate::sync::SyncDriver::new(state_for_peer, cfg)
                    .with_metrics(metrics_for_peer)
                    .with_mempool(mempool_for_peer)
                    .with_undo_store(undo_for_peer)
                    .with_checkpoint(checkpoint_for_peer)
                    .with_network_id(chain_network_id)
                    .with_inbound_budget(inbound_budget_for_peer)
                    .with_advertise_host(&advertise_host_for_peer)
                    .with_peer_state(peer_state_for_peer)
                    .with_node_statistics(node_stats_for_peer)
                    .with_peer_registry(peer_registry_for_peer)
                    .with_eviction_signal(eviction_tx_for_peer)
                    .with_exec_config(exec_config_for_peer)
                    .with_pubsub(pubsub_for_peer)
                    .with_leadership(leadership_for_peer)
                    .with_shared_khaos(shared_khaos_for_peer)
                    // Production runs the per-tx replay gate. The
                    // `BlockIndexStore` is populated from
                    // `initialize_genesis` onward, so the validator
                    // has chain history to compare against.
                    .with_strict_ref_block_check();
                #[cfg(feature = "private-network")]
                { driver = driver.with_private_network(private_network_id, private_poll_interval); }
                if let Some(assist) = assist_for_peer {
                    driver = driver.with_assisted_sync(assist);
                }
                if let Some(dp) = dynamic_pool_for_peer {
                    driver = driver.with_dynamic_pool(dp);
                }
                if let Some(fp) = fetch_pool_for_peer {
                    driver = driver.with_fetch_pool(fp);
                }
                if let Some(hook) = index_hook_for_peer {
                    driver = driver.with_index_hook(hook);
                }
                if let Some(tx) = produced_for_peer {
                    driver = driver.with_produced_blocks(tx);
                }
                if let Some(ch) = pbft_for_peer {
                    driver = driver.with_pbft(ch);
                }
                if let Some(snap) = sr_snapshot_for_peer {
                    driver = driver.with_sr_snapshot(snap);
                }
                if pipelined_apply_enabled {
                    driver = driver.with_pipelined_apply();
                }
                driver = driver.with_event_bus(event_bus_for_peer);
                if let Some(explore) = explore_for_peer {
                    driver = driver.with_explore(explore);
                }
                (driver_label, driver.run(sd).await)
            }));
        }
        // Periodic peer-state flush — every 30s the dial-recency
        // tracker writes to disk so a crashing binary doesn't lose
        // more than 30s of dial history.
        let peer_state_flusher = peer_state.clone();
        let mut sd_flush = shutdown.subscribe();
        handles.push(tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            tick.tick().await; // skip immediate first tick
            loop {
                tokio::select! {
                    _ = sd_flush.recv() => {
                        peer_state_flusher.flush();
                        return;
                    }
                    _ = tick.tick() => {
                        // Prune dial-recency entries older than 24h before
                        // flushing — otherwise the map (and its JSON file)
                        // grows unbounded over a long run as rotation dials
                        // thousands of distinct peers. (`prune` ran only at
                        // startup before; now it runs every flush.)
                        peer_state_flusher.prune(24 * 60 * 60 * 1000);
                        peer_state_flusher.flush();
                    }
                }
            }
        }));
        // Aggregator task: collect per-peer stats once all drivers
        // exit (cap hit, shutdown, or unrecoverable failure).
        handles.push(tokio::spawn(async move {
            let mut combined = crate::sync::DriverStats::default();
            for h in driver_handles {
                match h.await {
                    Ok((peer, stats)) => {
                        info!(
                            peer = %peer,
                            applied = stats.blocks_applied,
                            val_rej = stats.blocks_rejected_validation,
                            exec_rej = stats.blocks_rejected_execution,
                            peer_failures = stats.peer_failures,
                            reconnects = stats.reconnects,
                            "per-peer sync stats"
                        );
                        combined.blocks_applied += stats.blocks_applied;
                        combined.blocks_rejected_validation += stats.blocks_rejected_validation;
                        combined.blocks_rejected_execution += stats.blocks_rejected_execution;
                        combined.peer_failures += stats.peer_failures;
                        combined.reconnects += stats.reconnects;
                    }
                    Err(e) => {
                        warn!(error = %e, "sync driver task panicked");
                        crate::critical_notifications::required_subsystem_failure(
                            "node_sync_task_failed", &e);
                    }
                }
            }
            info!(
                applied = combined.blocks_applied,
                validation_rejects = combined.blocks_rejected_validation,
                execution_rejects = combined.blocks_rejected_execution,
                peer_failures = combined.peer_failures,
                reconnects = combined.reconnects,
                "sync driver stats"
            );
        }));
    }

    if handles.is_empty() {
        // Neither RPC nor sync — nothing to do except wait for Ctrl-C.
        warn!(
            rpc_disabled = config.rpc.disabled,
            p2p_disabled = config.p2p.disabled,
            "no subsystems enabled; holding open until shutdown"
        );
    }

    // === Block until shutdown ===
    let _ = shutdown.subscribe().recv().await;
    info!("👋 shutdown observed; stopping subsystems");

    // Every task observes the shutdown broadcast and returns at once: the
    // servers drop their listeners and connections without waiting for
    // clients to leave, the periodic tasks leave their loops. The only thing
    // waited for is a block already being applied (`hold_apply_for_exit`).
    // The window below is a guard, not a pause: a task still running at its
    // end is named in the log and aborted.
    //
    // Aborting is safe for everything in the straggler set. The tasks that
    // write durable state — the sync drivers (block apply) and the SR
    // producer — observe the shutdown broadcast at every loop iteration and
    // exit at a clean boundary, never mid-commit, so they self-terminate
    // well inside the grace window. The drivers are not even in this handle
    // set (they're awaited via the aggregator), so an abort here cannot land
    // mid-apply. A block's commit I/O runs in a synchronous `run_in_place`
    // closure that cannot be cancelled by `abort()`; any pipelined commit is
    // flushed before that closure returns, and a crash mid-flush replays from
    // the retained checkpoint manifest on the next startup. The remaining
    // straggler candidates are network servers and periodic samplers with no
    // durable mid-operation state. The peer_state flusher is shutdown-driven
    // and also exits inside the grace window.
    let stopping = std::time::Instant::now();
    let late = handles.stop_within(STOP_GUARD).await;
    if late.is_empty() {
        info!(
            elapsed_ms = stopping.elapsed().as_millis() as u64,
            "subsystems stopped"
        );
    } else {
        warn!(
            spawned_at_lines = ?late,
            "subsystems still running {}s after shutdown; aborted",
            STOP_GUARD.as_secs()
        );
    }
    // A node that catches up keeps the checkpoints of its last blocks. They are written
    // as a start does it, not only synced and deleted: one may be of a commit that failed.
    if hold_apply_for_exit(leadership).await {
        // An error is told there; the next start meets the same.
        let _ = recover_own_checkpoints(&stores, &checkpoint_dir);
    }
    info!("💀 bye");
    Ok(())
}

#[cfg(test)]
mod exit_tests {
    use super::*;

    /// Tasks that return on their own are waited for and cost no time; one
    /// that ignores the stop is aborted at the guard and named by its line.
    #[tokio::test]
    async fn a_task_that_ignores_the_stop_is_named_and_aborted() {
        let mut tasks = Tasks::default();
        tasks.push(tokio::spawn(async {}));
        tasks.push(tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(50)).await
        }));
        let began = tokio::time::Instant::now();
        assert!(tasks.stop_within(STOP_GUARD).await.is_empty());
        assert!(began.elapsed() < Duration::from_secs(1));

        let mut tasks = Tasks::default();
        tasks.push(tokio::spawn(async {}));
        let stuck_line = line!() + 1;
        tasks.push(tokio::spawn(std::future::pending::<()>()));
        tasks.push(tokio::spawn(async {}));
        assert_eq!(
            tasks.stop_within(Duration::from_millis(200)).await,
            vec![stuck_line]
        );
    }

    /// Shutdown returns only after the block in flight has finished, and no
    /// other can start afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exit_waits_for_the_block_in_flight_and_admits_no_other() {
        let leadership = Arc::new(crate::sync::SyncLeadership::new());
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let applier = {
            let (leadership, finished) = (leadership.clone(), finished.clone());
            std::thread::spawn(move || {
                let _apply = leadership.lock_apply();
                started_tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(300));
                finished.store(true, std::sync::atomic::Ordering::SeqCst);
            })
        };
        started_rx.recv().unwrap();
        assert!(hold_apply_for_exit(leadership.clone()).await);
        assert!(finished.load(std::sync::atomic::Ordering::SeqCst));
        applier.join().unwrap();
        let (next_tx, next_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _apply = leadership.lock_apply();
            let _ = next_tx.send(());
        });
        assert!(next_rx.recv_timeout(Duration::from_millis(500)).is_err());
    }

    /// A gated read that comes to the apply lock after the exit took it never
    /// returns; the program ends all the same.
    #[test]
    fn a_read_waiting_for_the_apply_lock_does_not_keep_the_process() {
        let leadership = Arc::new(crate::sync::SyncLeadership::new());
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (ended_tx, ended_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let answer = run_to_exit(rt, async move {
                assert!(hold_apply_for_exit(leadership.clone()).await);
                let gate = leadership.committed_read_gate();
                // As the RPC servers run it: on a worker, in a blocking region.
                tokio::spawn(async move {
                    tokio::task::block_in_place(|| gate.read(&mut || Ok(serde_json::Value::Null)))
                });
                while !leadership.readers_waiting() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                7
            });
            let _ = ended_tx.send(answer);
        });
        assert_eq!(ended_rx.recv_timeout(Duration::from_secs(10)), Ok(7));
    }
}

/// Run a node program to its end on `rt` and leave the runtime at once, without
/// waiting for its threads. [`run`] already drained every durable-state task in
/// its grace window, so only non-durable network/sampler stragglers remain, and
/// one of them may never return: a gated read that came to the apply lock after
/// [`hold_apply_for_exit`] took it for good. Dropping the runtime would wait for
/// that read for ever. `shutdown_timeout` would keep leftover tasks running long
/// enough to re-arm a timer against the closing runtime, panicking the worker
/// ("a Tokio 1.x context was found, but it is being shutdown"); dropping them at
/// the await point deregisters their timers cleanly.
pub fn run_to_exit<F: std::future::Future>(rt: tokio::runtime::Runtime, program: F) -> F::Output {
    let result = rt.block_on(program);
    rt.shutdown_background();
    result
}

/// How long a task may ignore the shutdown broadcast before it is aborted.
const STOP_GUARD: Duration = Duration::from_secs(3);

/// The node's background tasks, each remembered by the source line that
/// spawned it, so that one that does not stop can be named.
#[derive(Default)]
struct Tasks(Vec<(u32, tokio::task::JoinHandle<()>)>);

impl Tasks {
    #[track_caller]
    fn push(&mut self, task: tokio::task::JoinHandle<()>) {
        self.0.push((std::panic::Location::caller().line(), task));
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Wait for every task to return, at most `guard`; abort the ones still
    /// running then and return the lines that spawned them.
    async fn stop_within(self, guard: Duration) -> Vec<u32> {
        let deadline = tokio::time::Instant::now() + guard;
        let mut late = Vec::new();
        for (line, mut task) in self.0 {
            if tokio::time::timeout_at(deadline, &mut task).await.is_err() {
                task.abort();
                late.push(line);
            }
        }
        late
    }
}

/// How long a block being applied at shutdown is waited for.
const APPLY_SETTLE_AT_EXIT: Duration = Duration::from_secs(60);

/// A block being applied is a synchronous region that no task abort reaches;
/// it holds the apply lock from its first write to its last hook. Take that
/// lock and keep it for the rest of the process: the block in flight has
/// finished by then and no other starts while the stores are being closed.
async fn hold_apply_for_exit(leadership: Arc<crate::sync::SyncLeadership>) -> bool {
    let held = tokio::task::spawn_blocking(move || {
        let leadership: &'static Arc<crate::sync::SyncLeadership> = Box::leak(Box::new(leadership));
        std::mem::forget(leadership.lock_apply());
    });
    match tokio::time::timeout(APPLY_SETTLE_AT_EXIT, held).await {
        Ok(Ok(())) => true,
        Ok(Err(e)) => {
            warn!(error = %e, "apply lock not taken at exit");
            false
        }
        Err(_) => {
            warn!(
                "a block is still being applied {}s after shutdown; exiting anyway \
                 (its writes repair from the checkpoint at the next start)",
                APPLY_SETTLE_AT_EXIT.as_secs()
            );
            false
        }
    }
}

// `sync_supervisor` was replaced by `crate::sync::SyncDriver`, which
// persists accepted blocks, resumes from disk, rotates across multiple
// peers, and validates each block ahead of execution.

/// Build a [`tron_rpc::RateLimitRegistry`] from a parsed
/// `rate.limiter.*` config list. Each entry's `component` becomes the
/// lookup key (lowercased to match the request-path tail extraction).
/// Strategy names that don't match a known adapter are logged and
/// skipped — the request passes through unlimited rather than failing
/// to start.
/// Resolve `[bundler]` config into the optional shared [`BundlerState`]. Returns
/// `Ok(None)` when the section is absent or `enable = false`; otherwise resolves
/// the signing key, derives the bundler's address, and parses the EntryPoint /
/// beneficiary addresses.
fn build_bundler_state(
    cfg: Option<&crate::config::BundlerConfig>,
) -> Result<Option<Arc<tron_rpc::bundler::BundlerState>>, RunError> {
    let Some(cfg) = cfg.filter(|c| c.enable) else {
        return Ok(None);
    };
    let priv_key = resolve_bundler_key(cfg)?;
    let address = tron_wallet::address_from_private(&priv_key)
        .map_err(|e| RunError::Rpc(format!("[bundler] derive address: {e}")))?;
    let mut addr21 = [0u8; 21];
    addr21.copy_from_slice(address.as_bytes());
    let mode = tron_rpc::bundler::BundlingMode::parse(&cfg.bundling_mode).ok_or_else(|| {
        RunError::Rpc(format!(
            "[bundler] bundling_mode must be \"auto\" or \"manual\", got `{}`",
            cfg.bundling_mode
        ))
    })?;
    let state = tron_rpc::bundler::BundlerState::from_config(
        &cfg.entry_points,
        priv_key,
        addr21,
        cfg.beneficiary.as_deref(),
        cfg.fee_limit_sun,
    )
    .map_err(RunError::Rpc)?
    .with_bundling(
        mode,
        cfg.max_bundle_size,
        std::time::Duration::from_millis(cfg.bundle_interval_ms),
    )
    .with_validation_rules(cfg.enforce_validation_rules);
    tracing::info!(
        entry_points = cfg.entry_points.len(),
        bundler = %hex::encode(addr21),
        mode = cfg.bundling_mode,
        interval_ms = cfg.bundle_interval_ms,
        max_bundle = cfg.max_bundle_size,
        "ERC-4337 bundler enabled"
    );
    Ok(Some(Arc::new(state)))
}

/// Resolve the bundler's signing key from `keystore` / `key_env` / `key_hex`
/// (same precedence and sources as `[witness]`).
fn resolve_bundler_key(cfg: &crate::config::BundlerConfig) -> Result<[u8; 32], RunError> {
    if let Some(ks_path) = &cfg.keystore {
        let pw_env = cfg.keystore_password_env.as_ref().ok_or_else(|| {
            RunError::Rpc("[bundler] keystore_password_env required when keystore is set".into())
        })?;
        let pw = std::env::var(pw_env)
            .map_err(|_| RunError::Rpc(format!("[bundler] env var '{pw_env}' not set")))?;
        let ks = tron_wallet::Keystore::load_from_file(ks_path)
            .map_err(|e| RunError::Rpc(format!("[bundler] load keystore: {e}")))?;
        ks.decrypt(&pw)
            .map_err(|e| RunError::Rpc(format!("[bundler] decrypt keystore: {e}")))
    } else if let Some(env_name) = &cfg.key_env {
        let hex = std::env::var(env_name)
            .map_err(|_| RunError::Rpc(format!("[bundler] env var '{env_name}' not set")))?;
        parse_bundler_key_hex(&hex)
    } else if let Some(hex) = &cfg.key_hex {
        parse_bundler_key_hex(hex)
    } else {
        Err(RunError::Rpc(
            "[bundler] requires one of: keystore, key_env, key_hex".into(),
        ))
    }
}

fn parse_bundler_key_hex(s: &str) -> Result<[u8; 32], RunError> {
    let s = s.trim().strip_prefix("0x").unwrap_or(s.trim());
    let v = hex::decode(s).map_err(|e| RunError::Rpc(format!("[bundler] key hex: {e}")))?;
    v.try_into()
        .map_err(|_| RunError::Rpc("[bundler] key must be 32 bytes".into()))
}

fn build_rate_limit_registry(
    items: &[crate::config::RateLimiterItem],
) -> tron_rpc::RateLimitRegistry {
    let mut map = std::collections::HashMap::new();
    for item in items {
        // Lowercase + strip java's `Servlet` class-name suffix so a
        // config.conf copied verbatim from java-tron matches our
        // path-tail components.
        let key = tron_rpc::normalize_component(&item.component);
        match tron_rpc::build_rate_limit(&item.strategy, &item.params) {
            Some(limit) => {
                map.insert(key, limit);
            }
            None => {
                warn!(
                    component = %item.component,
                    strategy = %item.strategy,
                    "rate.limiter: unknown strategy, skipping"
                );
            }
        }
    }
    tron_rpc::RateLimitRegistry::new(map)
}

/// Snapshot the discovery layer's known-peers table into a
/// [`Vec<DbNode>`] suitable for [`NodePersistService::write_batch`].
/// Pulls the host:port pair off each `SocketAddr` returned by the
/// `KadService::known_peers` accessor — no recency sort because the
/// service already returns its table in MRU order.
fn snapshot_for_persist(kad: &tron_net::KadHandle) -> Vec<crate::node_persist::DbNode> {
    kad.known_peers()
        .into_iter()
        .map(|addr| crate::node_persist::DbNode::new(addr.ip().to_string(), addr.port()))
        .collect()
}

/// Generate a fresh 64-byte node-id for the DHT layer. Stable for the
/// lifetime of one `tron-node start` invocation; not persisted. The TCP
/// sync layer keeps its own per-attempt randomized id (see `sync.rs`).
fn random_node_id_64() -> Vec<u8> {
    use std::time::SystemTime;
    // Cheap entropy without pulling in a new crate dependency at this
    // layer: nanos since epoch xor-spread across 64 bytes. Good enough
    // for DHT routing; not cryptographic.
    let mut id = [0u8; 64];
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u128)
        .unwrap_or(0);
    let bytes = nanos.to_le_bytes();
    for i in 0..64 {
        id[i] = bytes[i % bytes.len()] ^ (i as u8).wrapping_mul(0x9E);
    }
    id.to_vec()
}

/// The synthetic head we advertise while probing for the tip — far above any
/// real chain height (~30 years of blocks). It just signals "I'm caught up" so
/// the peer volunteers its own head. Peers that echo our Hello back report this
/// value as their "head"; we filter those out (see [`pick_anchor_tip`]).
const PROBE_AHEAD_HEAD: i64 = 900_000_000;

/// Ask one peer for its current head over the real TRON handshake.
///
/// We advertise a deliberately far-ahead head, so the peer treats us as
/// caught-up and replies with a normal reciprocal `HelloMessage` (carrying its
/// own head) instead of starting to serve us a backfill. A peer that advertises
/// `head = genesis` only ever gets an `ImplicitAccept` with no head — claiming
/// to be ahead is what makes the peer volunteer its tip. The peer never
/// validates our head hash (only the genesis id), so the synthetic head is
/// fine. Returns the peer's `(head_number, head_hash_32)`.
async fn probe_peer_head(peer: String) -> Option<(i64, [u8; 32])> {
    use tron_net::{
        HandshakeOutcome, HelloInputs, Libp2pHelloInputs, PeerConnection, MAINNET_P2P_VERSION,
    };
    use tron_proto::Endpoint;
    use tron_types::{genesis_block_id, mainnet_inputs, BlockId};

    let genesis = genesis_block_id(&mainnet_inputs());
    let mut ahead = [0u8; 32];
    ahead[..8].copy_from_slice(&PROBE_AHEAD_HEAD.to_be_bytes());
    let ahead_id = BlockId::from_raw(ahead);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let node_id = random_node_id_64();

    let probe = async {
        let mut conn = match PeerConnection::dial(&peer).await {
            Ok(c) => c,
            Err(e) => {
                debug!(peer = %peer, "tip probe: dial failed: {e}");
                return None;
            }
        };
        let from = Endpoint {
            address: b"127.0.0.1".to_vec(),
            address_ipv6: Vec::new(),
            port: 18_888,
            node_id: node_id.clone(),
        };
        if let Err(e) = conn
            .libp2p_handshake(Libp2pHelloInputs {
                from: from.clone(),
                network_id: 11_111,
                version: 2,
                timestamp_ms: now,
            })
            .await
        {
            debug!(peer = %peer, "tip probe: libp2p handshake failed: {e}");
            return None;
        }
        let outcome = match conn
            .handshake(HelloInputs {
                from,
                version: MAINNET_P2P_VERSION,
                timestamp_ms: now,
                genesis,
                solid: ahead_id,
                head: ahead_id,
                node_type: 0,
                lowest_block_num: 0,
                code_version: tron_types::CODE_VERSION_BYTES,
            })
            .await
        {
            Ok(o) => o,
            Err(e) => {
                debug!(peer = %peer, "tip probe: app handshake failed: {e}");
                return None;
            }
        };
        let hello = match outcome {
            HandshakeOutcome::Verified(h) => h,
            HandshakeOutcome::ImplicitAccept => {
                debug!(peer = %peer, "tip probe: implicit accept (no head)");
                return None;
            }
        };
        let head = hello.head_block_id?;
        if head.hash.len() != 32 || head.number <= 0 {
            return None;
        }
        let mut hash = [0u8; 32];
        hash.copy_from_slice(&head.hash);
        Some((head.number, hash))
    };

    match tokio::time::timeout(Duration::from_secs(10), probe).await {
        Ok(res) => res,
        Err(_) => None,
    }
}

/// Discover the current mainnet tip over p2p for `--explore`: probe batches of
/// the DISCOVERED peer pool concurrently, ask each for its head, and take the
/// highest. No external HTTP and no hardcoded seed list — the node bootstraps
/// itself with its own protocol over peers it found via discovery. Each round
/// samples a fresh window of the pool (most peers answer; some are full/busy),
/// so a handful of healthy nodes is enough. `None` only if nothing answers
/// across all rounds.
async fn discover_tip(peers: &[String]) -> Option<(i64, [u8; 32])> {
    if peers.is_empty() {
        return None;
    }
    const BATCH: usize = 64;
    // Start at a time-varied offset so restarts don't always hit the same peers.
    let mut offset = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as usize)
        .unwrap_or(0)
        % peers.len();

    // Keep probing fresh batches of the discovered pool until we learn a tip;
    // a single unlucky batch (all-busy peers) shouldn't strand startup. Give up
    // only after a deadline so a genuine no-connectivity case still surfaces.
    let start = std::time::Instant::now();
    loop {
        let mut set = tokio::task::JoinSet::new();
        for i in 0..BATCH.min(peers.len()) {
            let peer = peers[(offset + i) % peers.len()].clone();
            set.spawn(async move { probe_peer_head(peer).await });
        }
        offset = (offset + BATCH) % peers.len();

        let mut heads: Vec<(i64, [u8; 32])> = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(Some(h)) = joined {
                heads.push(h);
            }
        }
        if let Some(tip) = pick_anchor_tip(heads) {
            return Some(tip);
        }
        if start.elapsed() >= Duration::from_secs(30) {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(300)).await;
    }
}

/// Choose the bootstrap block from a round of probed peer heads.
///
/// The discovered pool is a wide mix: nodes at the tip, half-synced nodes far
/// behind, and a few that echo our far-ahead probe head straight back. So:
///   1. Drop the echoes (heads at/above the synthetic probe head).
///   2. The tip is the MAX of what remains (real nodes top out at the live tip;
///      the many laggards sit below it, so the median/mean would anchor us
///      hundreds of thousands of blocks back).
///   3. Anchor at the LOWEST head within a small window below that tip — a
///      recent block essentially every up-to-date peer holds, so the follow
///      locator is never rejected with `BAD_PROTOCOL` (vs the bare max, which a
///      peer one block behind the leader would refuse).
fn pick_anchor_tip(heads: Vec<(i64, [u8; 32])>) -> Option<(i64, [u8; 32])> {
    let real: Vec<(i64, [u8; 32])> = heads
        .into_iter()
        .filter(|(n, _)| *n > 0 && *n < PROBE_AHEAD_HEAD)
        .collect();
    let tip = real.iter().map(|(n, _)| *n).max()?;
    real.into_iter()
        .filter(|(n, _)| *n >= tip - 16)
        .min_by_key(|(n, _)| *n)
}

// ---------------------------------------------------------------------------
// Address-history index wiring
// ---------------------------------------------------------------------------

/// Live handles for the `[index]` subsystem.
struct IndexParts {
    hook: Arc<crate::index_hook::IndexHook>,
    engine: Arc<tron_index::IndexEngine>,
    reader: tron_index::IndexReader,
    /// Historical-state archive (`capture_state_deltas`) — reader
    /// + per-store live backends for at-height views, plus the
    /// writer's counters for the metrics sampler.
    archive: Option<ArchiveParts>,
    /// Where the hash of the state is kept (`[index.commitment]`).
    commitment: Option<tron_index::CommitmentStore>,
    /// Firehose tail handle (`[index.firehose]`) — handed to the
    /// gRPC server so external consumers can tail the durable log.
    firehose_tail: Option<tron_index::FirehoseTailHandle>,
    firehose_counters: Option<Arc<crate::firehose::FirehoseCounters>>,
    history: Option<Arc<crate::history_pruning::HistoryPruner>>,
}

struct ArchiveParts {
    reader: tron_index::ArchiveReader,
    counters: Arc<tron_index::ArchiveCounters>,
    backends: Vec<(
        tron_chainbase::UndoStoreId,
        Arc<dyn tron_chainbase::KvBackend>,
    )>,
    /// Write-side handle, cloned out so `run` can spawn the rolling-window
    /// retention timer (the writer is otherwise consumed by the index hook).
    writer: Arc<tron_index::ArchiveWriter>,
}

/// Open (or rebuild) the dedicated index DB and assemble the
/// hook/engine/reader trio. The DB lives at `<data_dir>/index/db`,
/// is a separate RocksDB instance (its compactions never touch the
/// consensus stores; memory is bounded by the process-wide shared
/// cache + write-buffer manager), and is **disposable by contract**:
/// a format-version bump or scope change deletes and re-derives it
/// from the node's own committed stores — the rebuild path IS the
/// follower's ordinary cold start.
///
/// Its follower and its readers see of the chain what `filters` say clients may see.
fn open_index_subsystem(
    config: &NodeConfig,
    stores: &OpenedStores,
    filters: &Arc<tron_rpc::FilterRegistry>,
) -> Result<IndexParts, String> {
    let provider = config.storage.provider().map_err(|e| e.to_string())?;
    use tron_index::{IndexDb, IndexEngine, IndexReader, InitOutcome};
    use tron_rpc::Rows;

    let caps = config.index.capture_set();
    let opts = config.index.engine_options();
    let fingerprint = caps.fingerprint(opts.start_height);
    let dir = config.data_dir.join("index").join("db");
    if let Some(parent) = dir.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("create {parent:?}: {e}"))?;
    }
    let open = || -> Result<Arc<dyn tron_chainbase::KvBackend>, String> {
        provider
            .open(&dir, "index")
            .map_err(|e| format!("open index db {dir:?}: {e}"))
    };

    let mut backend = open()?;
    match IndexDb::new(backend.clone())
        .check_or_init(fingerprint)
        .map_err(|e| e.to_string())?
    {
        InitOutcome::Fresh => {
            info!(scope = ?config.index.scope, "index: fresh database stamped");
        }
        InitOutcome::Compatible => {}
        InitOutcome::NeedsRebuild { reason } => {
            // Loud by design: a multi-TB index rebuild is hours of
            // work and the operator should know why it happened.
            warn!(
                reason,
                "index: REBUILDING from scratch — dropping {dir:?} and re-deriving from local stores"
            );
            drop(backend);
            std::fs::remove_dir_all(&dir).map_err(|e| format!("remove {dir:?}: {e}"))?;
            backend = open()?;
            IndexDb::new(backend.clone())
                .stamp(fingerprint)
                .map_err(|e| e.to_string())?;
        }
    }

    let db = IndexDb::new(backend);

    // Historical-state archive — its own DB instance: unlike the
    // tx-history index it is NOT a disposable projection (deltas are
    // not re-derivable), so it must never share the index DB's
    // wipe-and-rebuild lifecycle.
    let mut archive_parts: Option<ArchiveParts> = None;
    let mut hook = crate::index_hook::IndexHook::new(stores.transaction_ret.clone());
    if config.index.archive.enabled || config.index.capture_state_deltas {
        let arch_dir = config.data_dir.join("archive").join("db");
        if let Some(parent) = arch_dir.parent() {
            std::fs::create_dir_all(parent).map_err(|e| format!("create {parent:?}: {e}"))?;
        }
        let arch_backend = provider
            .open(&arch_dir, "archive")
            .map_err(|e| format!("open archive db {arch_dir:?}: {e}"))?;
        let backends = stores.state_stores();
        let writer = Arc::new(tron_index::ArchiveWriter::new(
            arch_backend,
            Some(stores.block_undo.clone()),
            backends.clone(),
        ));
        let fresh = writer.check_or_init().map_err(|e| e.to_string())?;
        if let Err(e) = writer.align_with_chain() {
            error!(error = %e, "index: the archive could not be compared with the chain; it is closed until a block mends it");
        }
        // Not the reader's: nothing is read from an archive that misses blocks.
        let coverage = writer.coverage().map_err(|e| e.to_string())?;
        info!(fresh, ?coverage, dir = ?arch_dir, "index: historical-state archive enabled");
        archive_parts = Some(ArchiveParts {
            reader: writer.reader(),
            counters: writer.counters(),
            backends,
            writer: writer.clone(),
        });
        hook = hook.with_archive(writer);
    }
    // The hash of the state (`[index.commitment]`), in a database of its own. It
    // says nothing that cannot be made again from the state.
    let mut commitment = None;
    if config.index.commitment.enabled {
        let dir = config.data_dir.join("commitment");
        let provider = provider.clone();
        let open = move |dir: &std::path::Path| provider.open(dir, "commitment");
        let tree = tron_index::CommitmentStore::new(dir.clone(), open).map_err(|e| e.to_string())?;
        info!(?dir, "index: hash of the state enabled");
        commitment = Some(tree);
    }
    // Firehose external-sink log — its own durable artifact under
    // <data_dir>/firehose/, reconciled against consensus at open (a
    // log ahead of the recovered chain emits an UNWIND; a log behind
    // repairs from the stores on the next apply).
    let mut history = None;
    let mut firehose_tail: Option<tron_index::FirehoseTailHandle> = None;
    let mut firehose_counters: Option<Arc<crate::firehose::FirehoseCounters>> = None;
    if config.index.firehose.enable {
        let fh_dir = config.data_dir.join("firehose");
        let writer = Arc::new(
            crate::firehose::FirehoseWriter::open(
                &fh_dir,
                if config.index.firehose.history.enable {
                    u64::MAX
                } else {
                    config.index.firehose.retain_mb.saturating_mul(1024 * 1024)
                },
                stores.blocks.clone(),
                stores.block_index.clone(),
                stores.transaction_ret.clone(),
                stores.dyn_props.clone(),
            )
            .map_err(|e| format!("firehose open {fh_dir:?}: {e}"))?,
        );
        if config.index.firehose.history.enable {
            let pruner = crate::history_pruning::HistoryPruner::open_with_provider(
                &config.data_dir.join("history-pruning"),
                config.index.firehose.history.clone(),
                stores,
                writer.clone(),
                &provider,
            )?;
            history = Some(Arc::new(pruner));
        }
        firehose_tail = Some(writer.tail_handle());
        firehose_counters = Some(writer.counters());
        info!(dir = ?fh_dir, retain_mb = config.index.firehose.retain_mb, "index: firehose log enabled");
        hook = hook.with_firehose(writer);
    }
    let hook = Arc::new(hook);
    let blocks = filters.seen(stores.blocks.clone(), Rows::ByHeight);
    let block_index = filters.seen(stores.block_index.clone(), Rows::ByHeight);
    let dyn_props = filters.seen(stores.dyn_props.clone(), Rows::Properties);
    let branch = filters.clone();
    let engine = IndexEngine::new(
        db.clone(),
        blocks.clone(),
        block_index.clone(),
        filters.seen(stores.transaction_ret.clone(), Rows::ByHeight),
        dyn_props.clone(),
        caps,
        opts,
    );
    let engine = Arc::new(engine.with_branch_count(move || branch.branch()));
    let reader = IndexReader::new(db, blocks, block_index, dyn_props)
    .with_solidified_stream(config.index.engine_options().follow_solidified);
    info!(
        ?caps,
        head_first = config.index.engine_options().head_first,
        dir = ?dir,
        "index: subsystem ready"
    );
    Ok(IndexParts {
        hook,
        engine,
        reader,
        archive: archive_parts,
        commitment,
        firehose_tail,
        firehose_counters,
        history,
    })
}

/// Tells whether the node is at the end of the chain, as far as it knows by itself:
/// its head is a new block, or has stood where it is for a while. Holds the head and
/// since when it is that.
struct Standing(i64, std::time::Instant);
impl Standing {
    const A_WHILE: Duration = Duration::from_secs(60);

    fn at_the_end(&mut self, head: i64, age_ms: i64, now: std::time::Instant) -> bool {
        if self.0 != head {
            *self = Self(head, now);
        }
        age_ms < Self::A_WHILE.as_millis() as i64 || now - self.1 >= Self::A_WHILE
    }
}

/// Keeps the hash of the state up with the chain, see [`tron_index::CommitmentBuilder`].
/// A failure is no harm to the node: the hash stays where it is, as
/// `/v1/commitment/status` shows, and it is tried again.
async fn keep_state_hash(
    mut builder: tron_index::CommitmentBuilder,
    dyn_props: tron_chainbase::DynamicPropertiesStore,
    shutdown: ShutdownSignal,
) {
    use tron_chainbase::dynamic_properties_keys as keys;
    use tron_index::{Advance, CommitmentError};
    const LOOK: Duration = Duration::from_secs(3);
    const AFTER_A_FAILURE: Duration = Duration::from_secs(60);

    let mut sd = shutdown.subscribe();
    let mut standing = Standing(-1, std::time::Instant::now());
    // What was said last: a state of things is said once and not at every look.
    let mut said = String::new();
    while !shutdown.is_shutdown() {
        let began = std::time::Instant::now();
        // A head that cannot be read does not stand still, it is not known.
        let number = |key| dyn_props.try_get_long(key).ok().flatten();
        let calm = match (number(keys::LATEST_BLOCK_HEADER_NUMBER), number(keys::LATEST_BLOCK_HEADER_TIMESTAMP)) {
            (Some(head), Some(time)) => {
                standing.at_the_end(head, crate::node_statistics::unix_now_ms() as i64 - time, began)
            }
            _ => false,
        };
        let advanced = tokio::task::spawn_blocking(move || {
            let advanced = builder.advance(calm);
            (builder, advanced)
        });
        let advanced = match advanced.await {
            Ok((back, advanced)) => {
                builder = back;
                advanced
            }
            Err(e) => {
                error!(error = %e, "state hash: its task panicked and is not started again");
                return;
            }
        };
        let (wait, say) = match advanced {
            Ok(Advance::Current) => (LOOK, String::new()),
            Ok(Advance::Stepped(at)) => {
                debug!(block = at.height, rows = at.tree.rows, ms = began.elapsed().as_millis() as u64, "state hash: went on");
                (LOOK, String::new())
            }
            Ok(Advance::Passed(at)) => {
                info!(
                    block = at.height,
                    rows = at.tree.rows,
                    seconds = began.elapsed().as_secs(),
                    root = %hex::encode(at.tree.hash),
                    "state hash: made of the whole state"
                );
                (LOOK, String::new())
            }
            Ok(Advance::PassWanted(why)) => {
                (LOOK, format!("waits for the end of the chain to go through the whole state: {why}"))
            }
            Ok(Advance::PassLater { why, from }) => (
                LOOK,
                format!("cannot go on after the last pass: {why}; the whole state is gone through again from final block {from} on"),
            ),
            Ok(Advance::NotYet(why)) => (LOOK, format!("does not go on: {why}")),
            Err(CommitmentError::Stopped) => return,
            Err(e) => (AFTER_A_FAILURE, format!("{e}; tried again in a minute")),
        };
        if say != said {
            match wait {
                LOOK if say.is_empty() => {}
                LOOK => info!("state hash: {say}"),
                _ => error!("state hash: {say}"),
            }
            said = say;
        }
        tokio::select! {
            _ = sd.recv() => return,
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

#[cfg(test)]
mod state_hash_tests {
    use super::*;

    #[test]
    fn the_whole_state_is_gone_through_at_the_end_of_the_chain_only() {
        const HOUR: i64 = 3_600_000;
        let began = std::time::Instant::now();
        let mut standing = Standing(-1, began);
        let mut at_the_end = |second, head, age_ms| {
            standing.at_the_end(head, age_ms, began + Duration::from_secs(second))
        };
        // Catching up: the head is an old block and moves.
        assert!(!at_the_end(0, 100, HOUR) && !at_the_end(59, 900, HOUR) && !at_the_end(100, 901, HOUR));
        // Nothing comes any more, though the last block is old.
        assert!(!at_the_end(159, 901, HOUR) && at_the_end(160, 901, HOUR) && at_the_end(500, 901, HOUR));
        assert!(!at_the_end(503, 902, HOUR));
        // New blocks, with a clock that is a little slow too.
        assert!(at_the_end(504, 903, 59_999) && at_the_end(505, 904, -2_000) && !at_the_end(506, 905, 60_000));
    }
}

/// Spawn the follower loop: tick the engine on a blocking thread,
/// park on the apply hook's wake-up (with a 3s poll fallback — a
/// missed signal costs nothing, the stores are the queue), and emit
/// the count-gated progress line while a gap is being closed.
fn spawn_index_follower(
    handles: &mut Tasks,
    engine: Arc<tron_index::IndexEngine>,
    notify: Arc<tokio::sync::Notify>,
    shutdown: ShutdownSignal,
) {
    let mut sd = shutdown.subscribe();
    handles.push(tokio::spawn(async move {
        // Startup decision line — the (cursor, head, floor) triple
        // makes the chosen behavior legible at a glance.
        {
            let st = engine.status();
            info!(
                cursor = st.cursor,
                indexed_from = st.back_edge,
                floor = st.floor,
                head = st.target_head,
                "🗂 index follower starting"
            );
        }
        let mut progress = IndexProgress::new(&engine);
        let mut trouble = IndexTrouble::default();
        loop {
            if shutdown.is_shutdown() {
                break;
            }
            let eng = engine.clone();
            let tick = match tokio::task::spawn_blocking(move || eng.tick()).await {
                Ok(t) => t,
                Err(join_err) => {
                    error!(error = %join_err, "index: follower tick panicked; stopping");
                    index_panicked(join_err);
                    break;
                }
            };
            trouble.note(&tick);
            match tick {
                Ok(tron_index::Tick::Parked) | Ok(tron_index::Tick::NotReady) => {
                    progress.log_caught_up(&engine);
                    tokio::select! {
                        _ = notify.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                        _ = sd.recv() => break,
                    }
                }
                Ok(_) => progress.maybe_log(&engine),
                Err(
                    e @ (tron_index::IndexError::Corrupt(_)
                    | tron_index::IndexError::NewerFormat { .. }),
                ) => {
                    // The tx-history index is a disposable projection —
                    // unlike the archive/firehose, delete-and-rebuild is
                    // always the correct remedy here.
                    error!(
                        error = %e,
                        "index: follower stopped — delete <data_dir>/index and restart to rebuild"
                    );
                    break;
                }
                Err(e) => {
                    warn!(error = %e, "index: tick failed; retrying in 5s");
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        _ = sd.recv() => break,
                    }
                }
            }
        }
        debug!("index follower exiting");
    }));
}

/// The same error of the index so often in a row is told: it is tried again every five seconds.
const INDEX_STUCK_AFTER: u32 = 12;

/// What keeps the index from going on, and how often in a row it was met.
#[derive(Default)]
struct IndexTrouble {
    why: String,
    times: u32,
}

impl IndexTrouble {
    fn note(&mut self, tick: &Result<tron_index::Tick, tron_index::IndexError>) {
        let why = match tick {
            Err(why @ (tron_index::IndexError::Corrupt(_) | tron_index::IndexError::NewerFormat { .. })) => {
                return index_stopped(why);
            }
            Err(why) => why,
            // New blocks are indexed also while the index cannot go on below them.
            Ok(tron_index::Tick::Forward { .. } | tron_index::Tick::NotReady) => return,
            Ok(_) => {
                if self.times >= INDEX_STUCK_AFTER {
                    info!(times = self.times, "index: goes on again");
                }
                return *self = Self::default();
            }
        };
        let text = why.to_string();
        if self.why != text {
            *self = Self { why: text, times: 0 };
        }
        self.times = self.times.saturating_add(1);
        if self.times == INDEX_STUCK_AFTER {
            error!(%why, "index: cannot go on; it is tried again every five seconds");
            crate::critical_notifications::report(
                critical_notify::CriticalEvent::new(
                    "node_index_stuck",
                    "The address index of the TRON node cannot go on and tries again every five seconds; the node \
                     itself goes on. See its log for the reason",
                )
                .fingerprint(why),
                false,
            );
        }
    }
}

/// The follower has ended, and nothing tries again before the next start.
fn index_stopped(why: impl std::fmt::Display) {
    crate::critical_notifications::report(
        critical_notify::CriticalEvent::new(
            "node_index_stopped",
            "The address index of the TRON node has stopped; the node goes on without it until it is started \
             again. See its log for the reason and for what to do before",
        )
        .fingerprint(why),
        false,
    );
}

/// [`index_stopped`] by a panic. The error names the task as well, which is another one each time.
/// A tick that was cancelled is no fault: only the end of the node does that.
fn index_panicked(error: tokio::task::JoinError) {
    let Ok(why) = error.try_into_panic() else { return };
    let text = why.downcast_ref::<String>().map(String::as_str).or(why.downcast_ref::<&str>().copied());
    index_stopped(text.unwrap_or("a panic without a text"));
}

#[cfg(test)]
mod index_trouble_tests {
    use super::*;
    use crate::critical_notifications::sent;
    use tron_index::{IndexError, Tick};

    /// It is told once after a minute, whatever new blocks are indexed meanwhile, and again only
    /// after it has gone on or for another reason.
    #[test]
    fn an_index_that_cannot_go_on_is_told_once() {
        let failed = |why: &str| Err(IndexError::Unavailable(why.into()));
        let forward = || Ok(Tick::Forward { upto: 9, blocks: 1 });
        let mut trouble = IndexTrouble::default();
        sent::take();
        for goes_on in [Tick::Parked, Tick::Backward { downto: 4, blocks: 1 }, Tick::Unwound { ancestor: 4, rows_deleted: 0 }] {
            for _ in 1..INDEX_STUCK_AFTER {
                trouble.note(&failed("block 5"));
                trouble.note(&forward());
            }
            assert!(sent::take().is_empty(), "a passing error");
            for _ in 0..50 {
                trouble.note(&failed("block 5"));
                trouble.note(&forward());
            }
            assert_eq!(sent::take(), ["node_index_stuck"]);
            trouble.note(&Ok(goes_on));
            assert_eq!(trouble.times, 0);
        }
        for time in 0..INDEX_STUCK_AFTER * 2 {
            trouble.note(&failed(if time % 2 == 0 { "block 5" } else { "block 6" }));
        }
        assert!(sent::take().is_empty(), "not the same error");
    }

    /// After these the follower does not try again, so they are told at once.
    #[test]
    fn an_index_that_has_stopped_is_told_at_once() {
        sent::take();
        for why in [IndexError::Corrupt("a row".into()), IndexError::NewerFormat { on_disk: 9, supported: 1 }] {
            IndexTrouble::default().note(&Err(why));
            assert_eq!(sent::take(), ["node_index_stopped"]);
        }
    }

    #[tokio::test]
    async fn a_panic_of_the_index_is_told_and_the_end_of_the_node_is_not() {
        sent::take();
        index_panicked(tokio::task::spawn_blocking(|| panic!("a tick")).await.unwrap_err());
        assert_eq!(sent::take(), ["node_index_stopped"]);
        let cancelled = tokio::spawn(std::future::pending::<()>());
        cancelled.abort();
        index_panicked(cancelled.await.unwrap_err());
        assert!(sent::take().is_empty());
    }
}

/// Count-gated progress reporting for the index follower, in the same
/// voice as the sync driver's catch-up line.
struct IndexProgress {
    last_log: std::time::Instant,
    last_blocks: u64,
    caught_up_logged: bool,
    counters: Arc<tron_index::IndexCounters>,
}

impl IndexProgress {
    fn new(engine: &tron_index::IndexEngine) -> Self {
        Self {
            last_log: std::time::Instant::now(),
            last_blocks: 0,
            caught_up_logged: false,
            counters: engine.counters(),
        }
    }

    fn remaining(st: &tron_index::IndexStatus) -> i64 {
        let forward = st.target_head.zip(st.cursor).map_or(0, |(head, cursor)| (head - cursor).max(0));
        let backward = match (st.back_edge, st.floor) {
            (Some(b), Some(f)) => (b - f).max(0),
            _ => 0,
        };
        forward + backward
    }

    fn maybe_log(&mut self, engine: &tron_index::IndexEngine) {
        let elapsed = self.last_log.elapsed();
        if elapsed < Duration::from_secs(5) {
            return;
        }
        let st = engine.status();
        let blocks = self
            .counters
            .blocks_indexed
            .load(std::sync::atomic::Ordering::Relaxed);
        let rate = (blocks.saturating_sub(self.last_blocks)) as f64 / elapsed.as_secs_f64();
        let remaining = Self::remaining(&st);
        let eta_ms = if rate > 0.0 {
            ((remaining as f64 / rate) * 1000.0) as i64
        } else {
            0
        };
        if remaining > 0 {
            info!(
                "🗂 index backfill cursor #{} head #{} backfill-edge #{} floor #{}  ({} to go)  {:.0} blk/s{}",
                crate::logfmt::commas(st.cursor.unwrap_or(0)),
                crate::logfmt::commas(st.target_head.unwrap_or(0)),
                crate::logfmt::commas(st.back_edge.unwrap_or(0)),
                crate::logfmt::commas(st.floor.unwrap_or(0)),
                crate::logfmt::commas(remaining),
                rate,
                if eta_ms > 0 {
                    format!("  eta {}", crate::logfmt::duration_ms(eta_ms))
                } else {
                    String::new()
                },
            );
        }
        self.last_log = std::time::Instant::now();
        self.last_blocks = blocks;
        // Re-arm the caught-up transition if we fell well behind.
        if remaining > 1_000 {
            self.caught_up_logged = false;
        }
    }

    fn log_caught_up(&mut self, engine: &tron_index::IndexEngine) {
        if self.caught_up_logged {
            return;
        }
        let st = engine.status();
        if st.at_tip && st.backfill_complete {
            info!(
                "🗂 index caught up to head at #{} — now following live",
                crate::logfmt::commas(st.cursor.unwrap_or(0)),
            );
            self.caught_up_logged = true;
        }
    }
}

/// One pass over the archive: versions older than the window of `retain` blocks go, up to the
/// final block, so that a kept anchor never belongs to a block that can be taken back. What is
/// removed does not come back: nothing is while the final height cannot be told.
fn prune_archive(
    writer: &tron_index::ArchiveWriter,
    dyn_props: Arc<dyn tron_chainbase::KvBackend>,
    retain: u64,
    portion: u64,
) -> Result<Option<(i64, tron_index::PruneStats)>, String> {
    let Ok(Some((_, head))) = writer.coverage() else { return Ok(None) };
    let settings = tron_chainbase::DynamicPropertiesStore::new(dyn_props);
    let (_, final_num) = crate::storage::heights(&settings).map_err(|e| e.to_string())?;
    let stats = writer.prune_for_window(head, retain, final_num, portion).map_err(|e| e.to_string())?;
    Ok(stats.map(|stats| (head, stats)))
}

/// Finishes the commits a crash cut between the manifest and the stores, so that
/// the stores are of one block again. Cheap when there are none: one look into a
/// directory. An earlier build had another way of committing, which left manifests here
/// too, so one is recovered into all the stores there are, whoever left it.
///
/// Where it fails the stores may be written by half, and a manifest left for a
/// later start would be written over newer rows: nothing may go on then.
pub(crate) fn recover_own_checkpoints(
    stores: &OpenedStores,
    checkpoints: &tron_chainbase::CheckPointV2,
) -> Result<(), RunError> {
    match checkpoints.recover(|name| stores.backend_for_store_name(name)) {
        Ok((0, _)) => Ok(()),
        Ok((_, entries)) => {
            info!(entries, "wrote the checkpoints that were left into the stores");
            Ok(())
        }
        Err(e) => {
            error!(error = ?e, "checkpoint recovery failed");
            Err(RunError::Sync(format!("checkpoint recovery failed: {e}")))
        }
    }
}

/// Has the chain of this database begun? If so it has to be the configured one:
/// under another chain's rules the wrong fork table would be applied to it. So this
/// is asked before anything is written, by the node and by a replay.
///
/// Whose chain it is the genesis block in the index tells. It may be missing only
/// where nothing has begun; java too refuses blocks without it (`Manager.initGenesis`).
/// A private network has always begun with its own.
pub(crate) fn verify_chain(config: &NodeConfig, stores: &OpenedStores) -> Result<bool, RunError> {
    let begun = chain_initialized(stores)?;
    #[cfg(feature = "private-network")]
    crate::private_network::verify_ledger(config, stores).map_err(|e| RunError::Configuration(e.to_string()))?;
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    {
        use crate::storage::StorageError;
        let expected = tron_types::genesis_block_id(&config.chain.chain().genesis_inputs());
        let stored = match tron_chainbase::BlockIndexStore::new(stores.block_index.clone()).get(0) {
            Ok(stored) => stored,
            Err(tron_chainbase::StoreError::NotFound) => {
                // A first start cut short may have left our genesis block, not yet indexed.
                let blocks = stores.blocks.scan_from(&[], 2).map_err(StorageError::from)?;
                if begun || blocks.iter().any(|(id, _)| id[..] != expected.as_bytes()[..]) {
                    let what = "there is a head or a block, but no genesis block in the index to tell whose chain it is";
                    return Err(StorageError::Incomplete(what.into()).into());
                }
                return Ok(false);
            }
            Err(e) => return Err(StorageError::from(e).into()),
        };
        if stored != expected {
            return Err(RunError::Configuration(format!(
                "the data directory holds a chain with genesis {}, but `chain` is `{}` (genesis {})",
                hex_encode(stored.as_bytes()),
                config.chain.chain().name(),
                hex_encode(expected.as_bytes()),
            )));
        }
    }
    #[cfg(all(feature = "devnet-fast", not(feature = "private-network")))]
    let _ = config;
    Ok(begun)
}

/// Has the chain a last block?
fn chain_initialized(stores: &OpenedStores) -> Result<bool, crate::storage::StorageError> {
    Ok(crate::storage::last_block_at_start(stores)?.is_some())
}

/// Refuse to spoof the head pointer when the data-dir already holds a
/// synced chain.
///
/// The `--tip-test` / `--explore` / `--mempool` paths move the
/// `DynamicPropertiesStore` head pointer forward to a recent tip
/// *without* applying any block — the chain state (accounts, blocks) is
/// left untouched. On a fresh or genesis-only data-dir that's harmless:
/// the spoofed head just steers `SyncBlockChain` locators at the live
/// tail for a decode-only follow. But on a data-dir that already holds a
/// real synced chain (head past genesis), overwriting the head pointer
/// bakes a permanent offset between it and the account/block stores —
/// the exact silent-divergence the startup consistency guard warns
/// about, except here we would be the cause. Surface it as a hard
/// startup error directing the operator at a throwaway `--data-dir`
/// rather than corrupting their node's state.
///
/// `mode` names the triggering flag for the error message.
fn guard_head_spoof(stores: &OpenedStores, mode: &str) -> Result<(), RunError> {
    use tron_chainbase::DynamicPropertiesStore;
    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let head = dp.latest_block_header_number().unwrap_or(0);
    if head > 0 {
        return Err(RunError::Sync(format!(
            "{mode} would overwrite the head pointer of an already-synced chain \
             (current head #{head}); refusing to corrupt this data-dir. \
             Run the dashboard against a throwaway directory, e.g. \
             `--data-dir $(mktemp -d)` (or use `try.sh`)."
        )));
    }
    Ok(())
}

/// Puts the genesis block of `chain` and its row in the index on disk: from then on
/// the database is one of this chain (see [`verify_chain`]).
pub(crate) fn store_genesis_block(
    stores: &OpenedStores,
    chain: tron_types::Chain,
) -> Result<tron_types::BlockId, crate::storage::StorageError> {
    let inputs = chain.genesis_inputs();
    let id = tron_types::genesis_block_id(&inputs);
    tron_chainbase::BlockStore::new(stores.blocks.clone()).put(&id, &tron_types::build_genesis_block(&inputs))?;
    tron_chainbase::BlockIndexStore::new(stores.block_index.clone()).put(&id)?;
    stores.blocks.sync_wal()?;
    stores.block_index.sync_wal()?;
    Ok(id)
}

/// Apply the mainnet genesis block: the block, its accounts and witnesses, and
/// then, when all of that is on disk, the head that says so.
fn initialize_genesis(stores: &OpenedStores) -> Result<(), crate::storage::StorageError> {
    use tron_chainbase::{dynamic_properties_keys as keys, AccountStore, WriteOp};

    let inputs = tron_types::mainnet_inputs();
    let id = store_genesis_block(stores, tron_types::Chain::Mainnet)?;
    tron_executor::apply_genesis_allocations(
        &stores.to_state_backends(),
        inputs.assets,
        tron_types::mainnet_witnesses(),
    )?;
    crate::initial_properties::lock_blackhole(&AccountStore::new(stores.accounts.clone()))?;
    for backend in [
        &stores.accounts,
        &stores.witnesses,
        &stores.witness_schedule,
        &stores.name_index,
    ] {
        backend.sync_wal()?;
    }

    let time = inputs.timestamp.to_be_bytes().to_vec();
    stores.dyn_props.write_batch_sync(&[
        WriteOp::Put(keys::LATEST_BLOCK_HEADER_NUMBER.to_vec(), 0i64.to_be_bytes().to_vec()),
        WriteOp::Put(keys::LATEST_BLOCK_HEADER_TIMESTAMP.to_vec(), time.clone()),
        // Kept beside the head so that counting slots does not read block 0.
        WriteOp::Put(keys::GENESIS_BLOCK_TIMESTAMP.to_vec(), time),
        // The sync driver tells peers this id as our head.
        WriteOp::Put(keys::LATEST_BLOCK_HEADER_HASH.to_vec(), id.as_bytes().to_vec()),
    ])?;

    info!(
        assets = inputs.assets.len(),
        witnesses = tron_types::mainnet_witnesses().len(),
        id = %hex_encode(id.as_bytes()),
        "wrote genesis block"
    );
    Ok(())
}

fn hex_encode(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for byte in b {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

/// The startup dial list: the explicit `p2p.peers`, deduped (first-occurrence
/// order preserved). There is no hardcoded seed list — with no `--peer` the
/// node bootstraps entirely from peer discovery (the DNS tree + Kad DHT).
pub(crate) fn assemble_peers(p2p: &crate::config::P2pConfig) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    let mut seen: std::collections::HashSet<String> = std::collections::HashSet::new();
    for p in &p2p.peers {
        if seen.insert(p.clone()) {
            out.push(p.clone());
        }
    }
    out
}

/// How many known endpoints the Kad service pings at start. Enough to reach
/// live nodes through a partly stale list without a burst at every endpoint
/// of the DNS tree.
const KAD_BOOTSTRAP_SEEDS: usize = 64;

/// The first `cap` endpoints of the assembled peer list that are plain socket
/// addresses, in order: configured peers, then persisted, then discovered.
pub(crate) fn kad_bootstrap_seeds(peers: &[String], cap: usize) -> Vec<std::net::SocketAddr> {
    peers.iter().filter_map(|s| s.parse().ok()).take(cap).collect()
}

#[cfg(test)]
mod assemble_peers_tests {
    use super::assemble_peers;
    use crate::config::P2pConfig;

    #[test]
    fn no_peers_means_empty_dial_list_discovery_only() {
        // No explicit peers: the startup dial list is empty and the node
        // bootstraps purely via discovery (DNS tree + Kad DHT).
        assert!(assemble_peers(&P2pConfig::default()).is_empty());
    }

    #[test]
    fn discovery_bootstraps_without_configured_peers() {
        // No configured peer, only endpoints found on disk and in the DNS
        // tree: the Kad service still gets seeds, so the node announces
        // itself. Unparseable entries are skipped and the burst is capped.
        assert!(assemble_peers(&P2pConfig::default()).is_empty());
        let found: Vec<String> = ["10.0.0.1:18888", "not-an-endpoint", "10.0.0.2:18888", "10.0.0.3:18888"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let seeds = super::kad_bootstrap_seeds(&found, 2);
        assert_eq!(
            seeds,
            vec!["10.0.0.1:18888".parse().unwrap(), "10.0.0.2:18888".parse().unwrap()]
        );
        assert!(super::kad_bootstrap_seeds(&[], 2).is_empty());
    }

    #[test]
    fn explicit_peers_used_in_order_and_deduped() {
        let p2p = P2pConfig {
            peers: vec![
                "1.2.3.4:18888".into(),
                "5.6.7.8:18888".into(),
                "1.2.3.4:18888".into(),
            ],
            ..P2pConfig::default()
        };
        assert_eq!(
            assemble_peers(&p2p),
            vec!["1.2.3.4:18888".to_string(), "5.6.7.8:18888".to_string()]
        );
    }

    #[test]
    fn pick_anchor_tip_ignores_echoes_and_laggards() {
        let id = |n: i64| {
            let mut h = [0u8; 32];
            h[..8].copy_from_slice(&n.to_be_bytes());
            (n, h)
        };
        // 5 real near-tip heads + 1 echo (our 900M probe head reflected) + 1
        // half-synced laggard. Anchor at the lowest of the real cluster.
        let heads = vec![
            id(83_615_700),
            id(83_615_701),
            id(83_615_699),
            id(83_615_702),
            id(83_615_700),
            id(900_000_000),
            id(50_000_000),
        ];
        assert_eq!(super::pick_anchor_tip(heads).unwrap().0, 83_615_699);
        assert!(super::pick_anchor_tip(vec![]).is_none());
    }

    #[test]
    fn fd_limit_raises_only_when_below_hard() {
        // Typical: low default soft, high hard → raise to hard.
        assert_eq!(super::fd_limit_target(1024, 1_048_576), Some(1_048_576));
        // Already at the ceiling → no-op.
        assert_eq!(super::fd_limit_target(1_048_576, 1_048_576), None);
        // Defensive: never lower an already-generous soft limit.
        assert_eq!(super::fd_limit_target(4096, 1024), None);
    }

    /// The index of a node knows of a change of branch in the middle of a tick: it ends with the
    /// blocks of the chain, and none of the other branch.
    #[test]
    fn the_index_of_a_node_follows_a_change_of_branch_inside_a_tick() {
        use std::sync::{Arc, Mutex};
        use tron_chainbase::{BlockIndexStore, BlockStore, KvBackend, KvError, MemBackend};
        type Row = (Vec<u8>, Vec<u8>);

        /// The names of the blocks, and what happens after that of height 2 was read.
        #[derive(Default)]
        struct Names(MemBackend, Mutex<Option<Box<dyn FnOnce() + Send>>>);
        impl KvBackend for Names {
            fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
                let row = self.0.get(key);
                let after = self.1.lock().unwrap().take_if(|_| key == 2i64.to_be_bytes());
                if let Some(after) = after {
                    after();
                }
                row
            }
            fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
                self.0.put(key, value)
            }
            fn delete(&self, key: &[u8]) -> Result<(), KvError> {
                self.0.delete(key)
            }
            fn scan_all(&self) -> Result<Vec<Row>, KvError> {
                self.0.scan_all()
            }
            fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<Row>, KvError> {
                self.0.scan_from(start, limit)
            }
            fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<Row>, KvError> {
                self.0.scan_prefix(prefix)
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let mut config = super::NodeConfig { data_dir: tmp.path().into(), ..Default::default() };
        config.index.enable = true;
        config.index.backfill.order = crate::config::IndexBackfillOrder::FloorFirst;
        let names = Arc::new(Names::default());
        let mut stores = crate::storage::OpenedStores::in_memory();
        stores.block_index = names.clone();
        let filters = tron_rpc::FilterRegistry::new();
        let (blocks, named) = (stores.blocks.clone(), names.clone());
        let write = move |height: i64, tag: u8| {
            let raw = tron_proto::block_header::Raw { number: height, witness_address: vec![tag; 21], ..Default::default() };
            let header = tron_proto::BlockHeader { raw_data: Some(raw), ..Default::default() };
            let block = tron_proto::Block { block_header: Some(header), ..Default::default() };
            let id = tron_types::block_id_from_block(&block).unwrap();
            BlockStore::new(blocks.clone()).put(&id, &block).unwrap();
            BlockIndexStore::new(named.clone()).put(&id).unwrap();
            crate::block_commit::as_last(&id, &block)
        };
        let parts = super::open_index_subsystem(&config, &stores, &filters).unwrap();
        let first = write(1, 0);
        filters.show(first);
        for height in 2..=6 {
            filters.show(write(height, 0));
        }
        let turned = filters.clone();
        *names.1.lock().unwrap() = Some(Box::new(move || {
            // As the node does: the chain ends lower first.
            turned.show(first);
            for height in 2..=6 {
                turned.show(write(height, 1));
            }
        }));
        for _ in 0..300 {
            parts.engine.tick().unwrap();
        }
        assert_eq!(parts.engine.status().cursor, Some(6));
        for height in 1..=6 {
            let of_chain = BlockIndexStore::new(names.clone()).get(height).unwrap();
            assert_eq!(parts.reader.block_of(height, false).unwrap(), Some(of_chain), "height {height}");
        }
    }

    /// The archive is closed then, which is no reason to go without it, and without the
    /// index beside it: the next block brings what it misses.
    #[test]
    fn a_node_starts_with_an_archive_that_misses_blocks() {
        use tron_chainbase::{dynamic_properties_keys as keys, BlockUndoRecord, UndoEntry, UndoStoreId};
        let tmp = tempfile::tempdir().unwrap();
        let mut config = super::NodeConfig { data_dir: tmp.path().into(), ..Default::default() };
        config.index.enable = true;
        config.index.archive.enabled = true;
        let stores = crate::storage::OpenedStores::in_memory();
        let filters = tron_rpc::FilterRegistry::new();
        let start = || super::open_index_subsystem(&config, &stores, &filters).map(|parts| parts.archive.unwrap());
        let id = |height: i64| {
            let mut id = [7; 32];
            id[..8].copy_from_slice(&height.to_be_bytes());
            id
        };
        let block = |height: i64, archive: Option<&tron_index::ArchiveWriter>| {
            let (store, key) = (UndoStoreId::DynProps, keys::LATEST_BLOCK_HEADER_HASH);
            let props = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
            let before = stores.dyn_props.get(key).unwrap();
            let mut undo = BlockUndoRecord::new();
            undo.push(UndoEntry { store, key: key.to_vec(), before: before.clone() });
            stores.block_undo.put(height, &undo).unwrap();
            props.put_long(keys::LATEST_BLOCK_HEADER_NUMBER, height);
            props.put_hash(key, &id(height));
            let index = tron_chainbase::BlockIndexStore::new(stores.block_index.clone());
            index.put(&tron_types::BlockId::from_raw(id(height))).unwrap();
            let after = Some(&id(height)[..]).map(<[u8]>::to_vec);
            let delta = tron_index::DeltaRef { store, key, before: before.as_deref(), after: after.as_deref() };
            if let Some(archive) = archive {
                archive.on_block_applied(height, Some(&[delta])).unwrap();
            }
        };
        let archive = start().unwrap();
        block(1, Some(&archive.writer));
        drop(archive);
        block(2, None);
        let archive = start().expect("the index and the archive are opened");
        assert!(archive.reader.coverage().is_err());
        block(3, Some(&archive.writer));
        assert_eq!(archive.reader.coverage().unwrap(), Some((0, 3)));
    }

    #[test]
    fn a_chain_begins_after_its_settings_and_only_once() {
        use tron_chainbase::{AccountStore, BlockIndexStore, DynamicPropertiesStore};
        let tmp = tempfile::tempdir().unwrap();
        let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).expect("open");
        let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
        let settings = |fresh| {
            let committee = crate::config::CommitteeConfig::default();
            crate::initial_properties::complete(&stores, tmp.path(), &committee, 0, fresh).unwrap()
        };
        assert!(!super::chain_initialized(&stores).unwrap());
        assert!(settings(true) > 100);
        // A crash here leaves a head number of 0 and no head: the next start
        // still has the genesis block to write.
        assert_eq!(dp.latest_block_header_number(), Some(0));
        assert!(!super::chain_initialized(&stores).unwrap());
        assert_eq!(settings(true), 0);

        super::initialize_genesis(&stores).unwrap();
        assert!(super::chain_initialized(&stores).unwrap());
        assert_eq!(settings(false), 0);
        let head = dp.latest_block_header_hash().unwrap().unwrap();
        assert_eq!(BlockIndexStore::new(stores.block_index.clone()).get(0).unwrap().as_bytes(), &head);
        assert_eq!(dp.genesis_block_timestamp(), Some(0));
        assert_eq!(dp.next_maintenance_time(), Some(0));
        // java `Manager.resetBlackholeAccountPermission`.
        let blackhole = tron_crypto::address::Address::from_raw(tron_types::blackhole_address());
        let account = AccountStore::new(stores.accounts.clone()).get(&blackhole).unwrap().unwrap();
        assert_eq!(account.owner_permission.unwrap().keys[0].address, [&[0x41][..], &[0; 20]].concat());
    }

    /// A whole start and stop over `data_dir`. Its tokio runtime ends with it: a
    /// task that outlives `run` would still hold the stores.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    fn start(data_dir: &std::path::Path) -> Result<(), super::RunError> {
        let shutdown = super::ShutdownSignal::new();
        shutdown.shutdown();
        run_until(data_dir, |_| {}, shutdown)
    }

    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    fn run_until(
        data_dir: &std::path::Path,
        set: impl FnOnce(&mut crate::NodeConfig),
        shutdown: super::ShutdownSignal,
    ) -> Result<(), super::RunError> {
        // The first node of a process gives its `account-asset` store to the
        // whole process and never closes it: another is put there before.
        tron_chainbase::set_account_asset_backend(std::sync::Arc::new(tron_chainbase::MemBackend::new()));
        let mut config = crate::NodeConfig { data_dir: data_dir.to_path_buf(), ..Default::default() };
        config.rpc.disabled = true;
        config.p2p.disabled = true;
        config.metrics.disabled = true;
        config.grpc.disabled = true;
        config.http.disabled = true;
        set(&mut config);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(super::run(config, shutdown))
    }

    /// A node that only pretends to have a last block does not go back to a branch. Over a cut change it is
    /// refused before a store is opened, for that may write already.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_pretended_head_over_a_cut_change_of_branch_is_refused_before_anything_is_opened() {
        let id = |height: u64| tron_types::BlockId::from_raw([&height.to_be_bytes()[..], &[7; 24]].concat().try_into().unwrap());
        let modes: [(&str, fn(&mut crate::config::P2pConfig)); 4] = [
            ("tip_test", |p2p| {
                p2p.tip_test = Some(crate::config::TipTestCheckpoint { block_num: 1, block_id_hex: "00".repeat(32) });
            }),
            ("follow_tip", |p2p| p2p.follow_tip = true),
            ("explore", |p2p| p2p.explore = true),
            ("mempool", |p2p| p2p.mempool = true),
        ];
        let mut wrong = Vec::new();
        for (mode, set) in modes {
            let tmp = tempfile::tempdir().unwrap();
            let left = crate::cut_change::Left { common: id(1), blocks: vec![id(2)], to: None };
            crate::cut_change::write(tmp.path(), &left).unwrap();
            let shutdown = super::ShutdownSignal::new();
            shutdown.shutdown();
            let told = run_until(tmp.path(), |config| set(&mut config.p2p), shutdown).map_err(|e| e.to_string());
            let mut there: Vec<_> = std::fs::read_dir(tmp.path()).unwrap().map(|entry| entry.unwrap().file_name()).collect();
            there.retain(|name| name != ".lock");
            if !told.as_ref().is_err_and(|why| why.contains("a stop has cut a change of branch")) || there != [crate::cut_change::FILE] {
                wrong.push(format!("{mode}: {told:?}, there is {there:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// `storage.snapshot_reorg` chose a way of taking blocks back that is gone. Who asks for it is told
    /// so before anything is opened or made; a file that only has the keys goes on as before.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_node_that_is_to_keep_snapshots_is_refused_before_anything_is_opened() {
        let mut wrong = Vec::new();
        for (settings, runs) in [
            ("", true),
            ("snapshot_horizon = 3", true),
            ("snapshot_reorg = false\nsnapshot_horizon = 64", true),
            ("snapshotReorg = false\nsnapshotHorizon = 0", true),
            ("snapshot_reorg = true\nsnapshot_horizon = 64", false),
            ("snapshotReorg = true", false),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let (file, data) = (tmp.path().join("node.toml"), tmp.path().join("data"));
            std::fs::write(&file, format!("[storage]\n{settings}\n")).unwrap();
            let storage = crate::NodeConfig::from_file(&file).unwrap().storage;
            let shutdown = super::ShutdownSignal::new();
            shutdown.shutdown();
            let told = run_until(&data, |config| config.storage = storage, shutdown).map_err(|e| e.to_string());
            let right = match &told {
                Ok(()) => runs && data.join("database").exists(),
                Err(why) => !runs && why.contains("storage.snapshot_reorg = true is not supported any more") && !data.exists(),
            };
            if !right {
                wrong.push(format!("{settings:?}: {told:?}, the data directory is there: {}", data.exists()));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The settings are on disk before the genesis block, and the genesis block
    /// before the head that names it. A start cut short between them is made
    /// again by the next one.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_first_start_cut_short_is_made_again() {
        use tron_chainbase::{dynamic_properties_keys as keys, DynamicPropertiesStore};
        let genesis = tron_types::genesis_block_id(&tron_types::mainnet_inputs());
        for with_genesis_block in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            {
                let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
                let committee = crate::config::CommitteeConfig::default();
                crate::initial_properties::complete(&stores, tmp.path(), &committee, 0, true).unwrap();
                if with_genesis_block {
                    super::initialize_genesis(&stores).unwrap();
                    stores.dyn_props.put(keys::LATEST_BLOCK_HEADER_HASH, &[0]).unwrap();
                    stores.dyn_props.delete(keys::GENESIS_BLOCK_TIMESTAMP).unwrap();
                }
            }
            start(tmp.path()).expect("the start is made again");
            let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
            let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
            assert_eq!(dp.latest_block_header_hash().unwrap(), Some(*genesis.as_bytes()), "{with_genesis_block}");
            assert_eq!(dp.latest_block_header_number(), Some(0));
            assert_eq!(dp.genesis_block_timestamp(), Some(0));
            assert!(stores.blocks.get(genesis.as_bytes()).unwrap().is_some());
        }
    }

    /// What a crash left half written is finished before anything else, or the node
    /// does not start.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_checkpoint_that_is_not_recovered_stops_the_start() {
        let tmp = tempfile::tempdir().unwrap();
        let checkpoints = tron_chainbase::CheckPointV2::new(tmp.path());
        let entry = tron_chainbase::CheckpointEntry { db_name: "properties".into(), key: vec![1], value: None };
        let id = checkpoints.write(&[entry]).unwrap();
        std::fs::write(checkpoints.root_path().join(id.to_string()), [1]).unwrap();
        let told = start(tmp.path()).map_err(|e| e.to_string());
        assert!(told.as_ref().is_err_and(|why| why.contains("checkpoint recovery failed")), "{told:?}");
        assert_eq!(checkpoints.list().unwrap(), [id]);
    }

    /// The state is of a block the stores do not have, and it cannot be taken back.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_state_ahead_of_its_blocks_that_cannot_be_repaired_stops_the_start() {
        let tmp = tempfile::tempdir().unwrap();
        start(tmp.path()).unwrap();
        let mut lost = [7; 32];
        lost[..8].copy_from_slice(&1u64.to_be_bytes());
        {
            let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
            let dp = tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone());
            dp.save_latest_block_header_number(1);
            dp.save_latest_block_header_hash(&lost);
        }
        let told = start(tmp.path()).map_err(|e| e.to_string());
        assert!(told.as_ref().is_err_and(|why| why.contains("no undo record for block 1")), "{told:?}");
    }

    /// A chain that has begun has lost one of the rows its next slot or maintenance is counted by. The start
    /// gives a setting that is not there its default, but not this one: it ends, says which it is, and
    /// writes nothing. The more so if the last block was of a maintenance.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_begun_chain_without_the_rows_of_its_slot_does_not_start() {
        use tron_chainbase::{dynamic_properties_keys as keys, BlockIndexStore, BlockStore, DynamicPropertiesStore};
        for flag in [0, 1] {
            let tmp = tempfile::tempdir().unwrap();
            start(tmp.path()).unwrap();
            let open = || crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
            {
                let stores = open();
                let genesis = tron_types::genesis_block_id(&tron_types::mainnet_inputs());
                let raw = tron_proto::block_header::Raw {
                    number: 1,
                    timestamp: 3000,
                    parent_hash: genesis.as_bytes().to_vec(),
                    ..Default::default()
                };
                let header = tron_proto::BlockHeader { raw_data: Some(raw), ..Default::default() };
                let block = tron_proto::Block { block_header: Some(header), ..Default::default() };
                let id = tron_types::block_id_from_block(&block).unwrap();
                BlockStore::new(stores.blocks.clone()).put(&id, &block).unwrap();
                BlockIndexStore::new(stores.block_index.clone()).put(&id).unwrap();
                let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
                settings.save_latest_block_header_number(1);
                settings.save_latest_block_header_hash(id.as_bytes());
                settings.save_latest_block_header_timestamp(3000);
                settings.save_state_flag(flag);
            }
            start(tmp.path()).expect("nothing is lost");
            let active = tron_chainbase::witness_schedule_keys::ACTIVE_WITNESSES;
            for (of_schedule, key) in [
                (false, keys::LATEST_BLOCK_HEADER_TIMESTAMP),
                (false, keys::STATE_FLAG),
                (false, keys::NEXT_MAINTENANCE_TIME),
                (true, active),
            ] {
                let case = format!("{}, flag {flag}", String::from_utf8_lossy(key));
                let of = |stores: &crate::storage::OpenedStores| {
                    if of_schedule { stores.witness_schedule.clone() } else { stores.dyn_props.clone() }
                };
                let row = {
                    let store = of(&open());
                    let row = store.get(key).unwrap().expect("it was there");
                    store.delete(key).unwrap();
                    row
                };
                let told = start(tmp.path()).map_err(|e| e.to_string());
                let what = if of_schedule { "the schedule of witnesses".into() } else { String::from_utf8_lossy(key) };
                assert!(told.as_ref().is_err_and(|why| why.contains(&*what)), "{case}: {told:?}");
                let store = of(&open());
                assert_eq!(store.get(key).unwrap(), None, "{case}: the start has put something in its place");
                store.put(key, &row).unwrap();
            }
            start(tmp.path()).expect("all is there again");
        }
    }

    /// A manifest is deleted with every block, and the process may die in the middle.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_start_finishes_the_deletion_of_a_checkpoint() {
        let tmp = tempfile::tempdir().unwrap();
        let checkpoints = tron_chainbase::CheckPointV2::new(tmp.path());
        let root = checkpoints.root_path();
        // The start would fail if the rows of what was being deleted were still taken.
        let ids = [0; 3].map(|_| checkpoints.write(&[row("no-such-store", b"key", None)]).unwrap());
        let [renamed, emptied, of_an_earlier_build] = ids.map(|id| root.join(id.to_string()));
        std::fs::rename(&renamed, renamed.with_extension("tmp")).unwrap();
        // An earlier build made a directory with a file, which was deleted first.
        for checkpoint in [&emptied, &of_an_earlier_build] {
            std::fs::remove_file(checkpoint).unwrap();
            std::fs::create_dir(checkpoint).unwrap();
        }
        std::fs::rename(&emptied, emptied.with_extension("tmp")).unwrap();
        let told = start(tmp.path()).map_err(|e| e.to_string());
        let left: Vec<_> = std::fs::read_dir(root).unwrap().map(|entry| entry.unwrap().file_name()).collect();
        assert!(told.is_ok() && left.is_empty(), "{told:?}, left {left:?}");
    }

    /// While a node catches up it keeps the checkpoints of its blocks. One that is
    /// stopped then has them written, also the one of a block whose commit failed half
    /// way, or keeps them all.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_stop_leaves_no_checkpoint_that_can_be_written() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let mut wrong = Vec::new();
        for (store, writable) in [("account-asset", true), ("no-such-store", false)] {
            let (tmp, aside) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let live = tron_chainbase::CheckPointV2::new(tmp.path());
            let made = tron_chainbase::CheckPointV2::new(aside.path());
            std::fs::create_dir(live.root_path()).unwrap();
            let rows = [row("account-asset", b"kept", Some(b"2")), row(store, b"key", Some(b"3"))];
            let ids = rows.map(|row| made.write(&[row]).unwrap());
            let (shutdown, ended) = (super::ShutdownSignal::new(), AtomicBool::new(false));
            let told = std::thread::scope(|scope| {
                scope.spawn(|| {
                    // The index is opened when nothing can end the start any more.
                    while !tmp.path().join("index").exists() && !ended.load(SeqCst) {
                        std::thread::yield_now();
                    }
                    for id in ids {
                        let [from, to] = [&made, &live].map(|at| at.root_path().join(id.to_string()));
                        std::fs::rename(from, to).unwrap();
                    }
                    shutdown.shutdown();
                });
                let set = |config: &mut crate::NodeConfig| config.index.enable = true;
                let told = run_until(tmp.path(), set, shutdown.clone()).map_err(|e| e.to_string());
                ended.store(true, SeqCst);
                told
            });
            let left = live.list().unwrap();
            let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
            let written = [&b"kept"[..], b"key"].map(|key| stores.account_asset.get(key).unwrap().is_some());
            let expected = if writable { (vec![], [true; 2]) } else { (ids.to_vec(), [false; 2]) };
            if told.is_err() || (left.clone(), written) != expected {
                wrong.push(format!("{store}: {told:?}, left {left:?}, written {written:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    fn recover(stores: &crate::storage::OpenedStores, data: &std::path::Path) -> Result<(), super::RunError> {
        super::recover_own_checkpoints(stores, &tron_chainbase::CheckPointV2::new(data))
    }

    fn row(store: &str, key: &[u8], value: Option<&[u8]>) -> tron_chainbase::CheckpointEntry {
        tron_chainbase::CheckpointEntry { db_name: store.into(), key: key.to_vec(), value: value.map(<[u8]>::to_vec) }
    }

    /// An earlier build had another way of committing, which wrote stores that no block does now.
    #[test]
    fn a_checkpoint_of_every_store_is_recovered() {
        let tmp = tempfile::tempdir().unwrap();
        let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
        let mut written: Vec<_> = stores.state_stores().into_iter().map(|(id, store)| (id.db_name(), store)).collect();
        written.extend([
            ("market_pair_to_price", stores.market_pair_to_price.clone()),
            ("market_pair_price_to_order", stores.market_pair_price_to_order.clone()),
            ("balance-trace", stores.balance_trace.clone()),
        ]);
        let mut entries = Vec::new();
        for (name, store) in &written {
            store.put(b"gone", b"old").unwrap();
            entries.extend([row(name, b"kept", Some(name.as_bytes())), row(name, b"gone", None)]);
        }
        let checkpoints = tron_chainbase::CheckPointV2::new(tmp.path());
        checkpoints.write(&entries).unwrap();
        recover(&stores, tmp.path()).unwrap();
        for (name, store) in &written {
            assert_eq!(store.get(b"kept").unwrap().as_deref(), Some(name.as_bytes()), "{name}");
            assert_eq!(store.get(b"gone").unwrap(), None, "{name}");
        }
        assert!(checkpoints.list().unwrap().is_empty());
    }

    /// Every store of every checkpoint is looked up before the first row is written.
    #[test]
    fn a_checkpoint_with_a_store_nobody_knows_is_kept_and_nothing_is_written() {
        let tmp = tempfile::tempdir().unwrap();
        let stores = crate::storage::OpenedStores::in_memory();
        let checkpoints = tron_chainbase::CheckPointV2::new(tmp.path());
        let known = row("properties", b"key", Some(b"value"));
        let first = checkpoints.write(&[known.clone()]).unwrap();
        let second = checkpoints.write(&[known, row("no-such-store", b"key", Some(b"value"))]).unwrap();
        let told = recover(&stores, tmp.path()).unwrap_err().to_string();
        assert!(told.contains("`no-such-store`"), "{told}");
        assert_eq!(checkpoints.list().unwrap(), [first, second]);
        assert_eq!(stores.dyn_props.get(b"key").unwrap(), None);
    }

    /// A checkpoint that outlived its start would be written over later blocks by
    /// another one. It goes when its rows are on disk, or the node does not start.
    #[test]
    fn a_recovered_checkpoint_is_deleted_after_its_rows_are_on_disk_or_the_start_fails() {
        use crate::storage::{make_undeletable, Watched};
        use std::sync::{Arc, Mutex};
        let mut wrong = Vec::new();
        for (what, succeeds, left) in [("all goes well", true, 0), ("the disk fails", false, 2), ("deleting fails", false, 2)] {
            let tmp = tempfile::tempdir().unwrap();
            let checkpoints = tron_chainbase::CheckPointV2::new(tmp.path());
            let ids = [b"1", b"2"].map(|value| checkpoints.write(&[row("account", b"key", Some(value))]).unwrap());
            let seen = Arc::new(Mutex::new(Vec::new()));
            let mut stores = crate::storage::OpenedStores::in_memory();
            let (waiting, inside) = (seen.clone(), checkpoints.clone());
            stores.accounts = Watched::new(move || {
                waiting.lock().unwrap().push(inside.list().unwrap());
                match what {
                    "the disk fails" => return Err(tron_chainbase::KvError::Backend("no space".into())),
                    "deleting fails" => make_undeletable(&inside, ids[0]),
                    _ => {}
                }
                Ok(())
            });
            let told = recover(&stores, tmp.path()).map_err(|e| e.to_string());
            let row = stores.accounts.get(b"key").unwrap();
            let (seen, now) = (seen.lock().unwrap().clone(), checkpoints.list().unwrap().len());
            if told.is_ok() != succeeds || now != left || seen != [ids.to_vec()] || row.as_deref() != Some(b"2") {
                wrong.push(format!("{what}: {told:?}, {row:?}, left {now}, seen {seen:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Only a chain that has not begun may lack its genesis block. And the chain is
    /// asked before the repair after a crash, which writes.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_chain_that_is_not_known_to_be_ours_stops_the_start_and_stays() {
        use tron_chainbase::{dynamic_properties_keys as keys, BlockStore, BlockUndoRecord, UndoEntry, UndoStoreId};
        let rows = |stores: &crate::storage::OpenedStores| {
            [&stores.dyn_props, &stores.accounts, &stores.blocks, &stores.block_index]
                .map(|store| store.scan_all().unwrap())
        };
        let tmp = tempfile::tempdir().unwrap();
        let open = || crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
        start(tmp.path()).expect("a new chain");
        let mut wrong = Vec::new();
        let mut refused = |what: &str, why: &str| {
            let before = rows(&open());
            let told = start(tmp.path()).map_err(|e| e.to_string());
            let same = rows(&open()) == before;
            if !told.as_ref().is_err_and(|e| e.contains(why)) || !same {
                wrong.push(format!("{what}: {told:?}, unchanged {same}"));
            }
        };
        open().block_index.delete(&0i64.to_be_bytes()).unwrap();
        refused("a head, no genesis block in the index", "genesis");

        // Nile, and its state is one block ahead of its blocks.
        {
            let stores = open();
            let inputs = tron_types::Chain::Nile.genesis_inputs();
            let genesis = tron_types::genesis_block_id(&inputs);
            BlockStore::new(stores.blocks.clone()).put(&genesis, &tron_types::build_genesis_block(&inputs)).unwrap();
            stores.block_index.put(&0i64.to_be_bytes(), genesis.as_bytes()).unwrap();
            let mut undo = BlockUndoRecord::new();
            for (key, before, now) in [
                (keys::LATEST_BLOCK_HEADER_NUMBER, 0i64.to_be_bytes().to_vec(), 1i64.to_be_bytes().to_vec()),
                (keys::LATEST_BLOCK_HEADER_HASH, genesis.as_bytes().to_vec(), [&1i64.to_be_bytes()[..], &[7; 24]].concat()),
            ] {
                stores.dyn_props.put(key, &now).unwrap();
                undo.push(UndoEntry { store: UndoStoreId::DynProps, key: key.to_vec(), before: Some(before) });
            }
            stores.block_undo.put(1, &undo).unwrap();
        }
        refused("another chain, to be repaired", "but `chain` is `mainnet`");
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A database whose head number, head id and blocks tell different things
    /// has lost something. It is neither begun anew nor repaired.
    #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
    #[test]
    fn a_database_that_contradicts_itself_stops_the_start_and_stays() {
        use tron_chainbase::{dynamic_properties_keys as keys, WriteOp};
        let put = |key: &[u8], value: &[u8]| WriteOp::Put(key.to_vec(), value.to_vec());
        let number = |n: i64| put(keys::LATEST_BLOCK_HEADER_NUMBER, &n.to_be_bytes());
        let id_of_7 = [&7i64.to_be_bytes()[..], &[0xab; 24]].concat();
        let no_id = || WriteOp::Delete(keys::LATEST_BLOCK_HEADER_HASH.to_vec());
        let id = |id: &[u8]| put(keys::LATEST_BLOCK_HEADER_HASH, id);
        // What is wrong, the settings changed, and whether block 7 is in the
        // index and in the block store.
        let cases = [
            ("a height without an id", vec![number(1234), no_id()], false, false),
            ("a height with the id of no block", vec![number(1234), id(&[0])], false, false),
            ("a height below zero without an id", vec![number(-1), no_id()], false, false),
            ("a height below zero with its id", vec![number(-1), id(&[0xff; 32])], false, false),
            ("the id of another height", vec![number(1234), id(&id_of_7)], false, false),
            ("an id without a height", vec![WriteOp::Delete(keys::LATEST_BLOCK_HEADER_NUMBER.to_vec())], false, false),
            ("a height in other bytes", vec![put(keys::LATEST_BLOCK_HEADER_NUMBER, &[0])], false, false),
            ("half an id", vec![id(&[0; 16])], false, false),
            ("an indexed block without a head", vec![no_id()], true, false),
            ("a stored block without a head", vec![id(&[0])], false, true),
        ];
        let rows = |stores: &crate::storage::OpenedStores| {
            [&stores.dyn_props, &stores.accounts, &stores.blocks, &stores.block_index]
                .map(|store| store.scan_all().unwrap())
        };
        // One database for all the cases, each taken back after it: to open one
        // is what takes the time here.
        let tmp = tempfile::tempdir().unwrap();
        let open = || crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
        start(tmp.path()).expect("a new chain");
        let mut stores = open();
        let sound = rows(&stores);
        let genesis = tron_types::genesis_block_id(&tron_types::mainnet_inputs());
        let mut wrong = Vec::new();
        for (what, settings, indexed, stored) in &cases {
            stores.dyn_props.write_batch_sync(settings).unwrap();
            if *indexed {
                stores.block_index.put(&id_of_7[..8], &id_of_7).unwrap();
            }
            if *stored {
                stores.blocks.put(&id_of_7, b"a block").unwrap();
            }
            let before = rows(&stores);
            drop(stores);
            if start(tmp.path()).is_ok() {
                wrong.push(format!("{what}: started"));
            }
            stores = open();
            if rows(&stores) != before {
                wrong.push(format!("{what}: the database changed"));
            }
            stores.dyn_props.write_batch_sync(&[number(0), id(genesis.as_bytes())]).unwrap();
            stores.block_index.delete(&id_of_7[..8]).unwrap();
            stores.blocks.delete(&id_of_7).unwrap();
            assert!(rows(&stores) == sound, "{what}: not taken back; before it {wrong:#?}");
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Versions that the archive drops do not come back: none goes by heights no chain writes.
    #[test]
    fn heights_no_chain_writes_prune_no_archive() {
        use tron_chainbase::{dynamic_properties_keys as keys, DynamicPropertiesStore, KvBackend, MemBackend, UndoStoreId};
        let mem = || std::sync::Arc::new(MemBackend::new());
        let writer = tron_index::ArchiveWriter::new(mem(), None, Vec::new());
        writer.check_or_init().unwrap();
        for height in 1..=20u8 {
            let (before, after) = ([height - 1], [height]);
            let delta = tron_index::DeltaRef {
                store: UndoStoreId::Accounts,
                key: b"key",
                before: (height > 1).then_some(&before[..]),
                after: Some(&after),
            };
            writer.on_block_applied(height.into(), Some(&[delta])).unwrap();
        }
        let props: std::sync::Arc<dyn KvBackend> = mem();
        let settings = DynamicPropertiesStore::new(props.clone());
        let pass = || super::prune_archive(&writer, props.clone(), 0, 1);
        let base = || writer.coverage().unwrap().unwrap().0;
        let began = base();
        let cases = [
            (keys::LATEST_SOLIDIFIED_BLOCK_NUM, vec![15]),
            (keys::LATEST_SOLIDIFIED_BLOCK_NUM, vec![]),
            (keys::LATEST_SOLIDIFIED_BLOCK_NUM, 21i64.to_be_bytes().to_vec()),
            (keys::LATEST_BLOCK_HEADER_NUMBER, vec![20]),
        ];
        for (row, bytes) in cases {
            settings.save_latest_block_header_number(20);
            settings.save_latest_solidified_block_num(15);
            props.put(row, &bytes).unwrap();
            assert!(pass().is_err(), "{bytes:?}");
            assert_eq!(base(), began, "{bytes:?}");
        }
        settings.save_latest_block_header_number(20);
        assert_eq!(pass().unwrap().unwrap().1.base_after, 15);
        assert_eq!(base(), 15);
    }

    /// A head that cannot be read is not a head that is not there.
    #[test]
    fn a_failed_read_is_not_taken_for_a_new_chain() {
        use tron_chainbase::{KvBackend, KvError};
        struct Unreadable;
        impl KvBackend for Unreadable {
            fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
                Err(KvError::Backend("unreadable".into()))
            }
            fn put(&self, _: &[u8], _: &[u8]) -> Result<(), KvError> {
                panic!("written to")
            }
            fn delete(&self, _: &[u8]) -> Result<(), KvError> {
                panic!("written to")
            }
            fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
                Err(KvError::Backend("unreadable".into()))
            }
        }
        let tmp = tempfile::tempdir().unwrap();
        let stores = crate::storage::OpenedStores::open_tuned(tmp.path(), 2, 32).unwrap();
        assert!(!super::chain_initialized(&stores).unwrap());
        let mut settings = stores.clone();
        settings.dyn_props = std::sync::Arc::new(Unreadable);
        assert!(super::chain_initialized(&settings).is_err());
        let mut index = stores.clone();
        index.block_index = std::sync::Arc::new(Unreadable);
        assert!(super::chain_initialized(&index).is_err());
        // Nor is a genesis block that cannot be read the one of any chain.
        #[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
        for chain in [crate::config::ChainName::Mainnet, crate::config::ChainName::Nile] {
            let config = crate::NodeConfig { chain, ..Default::default() };
            assert!(super::verify_chain(&config, &stores).is_ok(), "{chain:?}: nothing is stored");
            let told = super::verify_chain(&config, &index).unwrap_err().to_string();
            assert!(told.contains("unreadable"), "{chain:?}: {told}");
        }
        let mut blocks = stores;
        blocks.blocks = std::sync::Arc::new(Unreadable);
        assert!(super::chain_initialized(&blocks).is_err());
    }

    #[test]
    fn head_spoof_guard_allows_fresh_and_genesis_only_dirs() {
        use tron_chainbase::DynamicPropertiesStore;
        let tmp = tempfile::tempdir().unwrap();

        // Fresh data-dir (no head pointer written yet): the dashboard is
        // free to spoof the head.
        let stores = crate::storage::OpenedStores::open(tmp.path()).expect("open");
        assert!(
            super::guard_head_spoof(&stores, "--explore").is_ok(),
            "fresh dir must be spoofable"
        );

        // Genesis-only (head == 0, as `initialize_genesis` leaves it):
        // still safe — there is no synced chain to clobber.
        let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
        dp.save_latest_block_header_number(0);
        assert!(
            super::guard_head_spoof(&stores, "--explore").is_ok(),
            "genesis-only dir must be spoofable"
        );
    }

    #[test]
    fn head_spoof_guard_refuses_synced_chain() {
        use tron_chainbase::DynamicPropertiesStore;
        let tmp = tempfile::tempdir().unwrap();
        let stores = crate::storage::OpenedStores::open(tmp.path()).expect("open");

        // A data-dir holding a synced chain (head past genesis): spoofing
        // the head pointer here would bake a permanent offset against the
        // account/block stores, so it must be refused.
        let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
        dp.save_latest_block_header_number(83_316_752);
        let err = super::guard_head_spoof(&stores, "--explore")
            .expect_err("synced chain must be refused");
        let msg = err.to_string();
        assert!(
            msg.contains("already-synced"),
            "message explains the refusal: {msg}"
        );
        assert!(
            msg.contains("83316752"),
            "message reports the current head: {msg}"
        );
    }
}

#[cfg(test)]
mod shutdown_signal_tests {
    use super::ShutdownSignal;

    #[test]
    fn is_shutdown_is_sticky_and_survives_late_subscribe() {
        let sig = ShutdownSignal::new();
        assert!(!sig.is_shutdown());
        sig.shutdown();
        assert!(sig.is_shutdown(), "flag is set even with no live receivers");
        // One who subscribes only now is told all the same.
        assert!(sig.subscribe().try_recv().is_ok());
    }

    #[test]
    fn clones_share_the_flag() {
        let sig = ShutdownSignal::new();
        let clone = sig.clone();
        clone.shutdown();
        assert!(
            sig.is_shutdown(),
            "shutdown via a clone is visible everywhere"
        );
    }

    /// A port that something else holds when the node starts is waited for; the
    /// endpoint opens as soon as it is free.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn an_address_in_use_is_waited_for() {
        use super::{ADDRESS_WAIT, ShutdownSignal, take_address};
        // A connection of a socket to itself, as a dialer gets it: closed, it
        // keeps its address for a minute. Closed at once here, after a second.
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.78:0".parse().unwrap()).unwrap();
        let address = socket.local_addr().unwrap();
        let itself = socket.connect(address).await.unwrap();
        assert_eq!(itself.local_addr().unwrap(), itself.peer_addr().unwrap());
        assert_eq!(
            tokio::net::TcpListener::bind(address).await.unwrap_err().kind(),
            std::io::ErrorKind::AddrInUse
        );
        let shutdown = ShutdownSignal::new();
        let taken = take_address("test", address, ADDRESS_WAIT, &shutdown);
        let freed = async {
            tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
            itself.set_zero_linger().unwrap();
            drop(itself);
        };
        let (listener, ()) = tokio::join!(taken, freed);
        assert_eq!(listener.unwrap().unwrap().local_addr().unwrap(), address);
    }

    /// The wait ends by the signal, as an error by its term, and it is not
    /// begun for another failure.
    #[tokio::test]
    async fn the_wait_for_an_address_ends_by_the_signal_and_by_its_term() {
        use super::{ADDRESS_WAIT, ShutdownSignal, take_address};
        let term = std::time::Duration::from_millis(1500);
        let held = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = held.local_addr().unwrap();
        let shutdown = ShutdownSignal::new();
        let began = tokio::time::Instant::now();
        let refused = take_address("test", address, term, &shutdown).await;
        assert!(refused.unwrap_err().to_string().contains("test bind"));
        assert!(began.elapsed() >= term);

        let not_ours = "192.0.2.1:0".parse().unwrap();
        let refused = take_address("test", not_ours, ADDRESS_WAIT, &shutdown);
        assert!(refused.await.is_err());

        let stop = shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            stop.shutdown();
        });
        let taken = take_address("test", address, ADDRESS_WAIT, &shutdown).await;
        assert!(taken.unwrap().is_none());
        // Nor is an address that is free taken after the signal.
        drop(held);
        let taken = take_address("test", address, ADDRESS_WAIT, &shutdown).await;
        assert!(taken.unwrap().is_none());
    }

    /// The node dials the reader named in `[uplink]`, and the reader finds the
    /// lent endpoint on a loopback port of its own.
    #[tokio::test]
    async fn the_reader_named_in_uplink_is_dialed_and_reaches_the_lent_endpoint() {
        use super::{Arc, Duration, NodeConfig, keep_uplink};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        mod certs {
            include!(concat!(env!("CARGO_MANIFEST_DIR"), "/../uplink/src/test_certs.rs"));
        }
        let dir = tempfile::tempdir().unwrap();
        let pem = |name: &str| dir.path().join(name);
        for (name, text) in [
            ("a.pem", certs::LISTENER_CERT),
            ("a.key", certs::LISTENER_KEY),
            ("b.pem", certs::NODE_CERT),
            ("b.key", certs::NODE_KEY),
        ] {
            std::fs::write(pem(name), text).unwrap();
        }
        let any: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
        let lent = tokio::net::TcpListener::bind(any).await.unwrap();
        let http = lent.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = lent.accept().await {
                let _ = stream.write_all(b"the node").await;
            }
        });
        let reader = uplink::listen(
            uplink::ListenConfig {
                listen: any,
                cert_file: pem("a.pem"),
                key_file: pem("a.key"),
                node_cert_file: pem("b.pem"),
                services: [("http".to_owned(), any)].into(),
            },
            Arc::new(|_: &str| {}),
        )
        .await
        .unwrap();
        let shutdown = super::ShutdownSignal::new();
        let mut config = NodeConfig::default();
        assert!(keep_uplink(&config, &shutdown).is_none());
        config.uplink = Some(uplink::DialConfig {
            server: reader.listen.to_string(),
            server_cert_file: pem("a.pem"),
            cert_file: pem("b.pem"),
            key_file: pem("b.key"),
            services: [("http".to_owned(), http)].into(),
        });
        let _link = keep_uplink(&config, &shutdown);
        let told = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                // Before the node has dialed, a use of the port ends empty.
                let mut use_of = tokio::net::TcpStream::connect(reader.services["http"]).await.unwrap();
                let mut said = Vec::new();
                let _ = use_of.read_to_end(&mut said).await;
                if !said.is_empty() {
                    return said;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the node dials the reader");
        assert_eq!(told, b"the node");
    }
}
