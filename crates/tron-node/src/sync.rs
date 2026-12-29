//! Block-sync driver.
//!
//! One [`SyncDriver`] per peer connection. They share the stores, the fork
//! tree (`KhaosDb`) and a leadership: one of them asks for blocks and applies
//! them, the others stand by and fetch.
//!
//! 1. **Resume from disk**: reads `latest_block_header_hash` +
//!    `latest_block_header_number` out of `DynamicPropertiesStore` on
//!    every fresh pass.
//! 2. **Persistent block storage**: every accepted block is written to
//!    `BlockStore` and `BlockIndexStore` before the executor runs, so
//!    RPC reads land on the same data.
//! 3. **Peer rotation**: a pool of peers is provided; on dial /
//!    handshake / read failure, the driver moves to the next peer with
//!    exponential backoff per-peer.
//! 4. **Validation pipeline**: every block is checked for its witness
//!    signature, tx-trie root, parent link and slot before execution. A
//!    failing block is rejected and the peer's failure counter is bumped.
//! 5. **Forks**: a longer branch that contains the last solidified block
//!    replaces the current one; the state is rolled back from the undo log
//!    (`BlockUndoStore`).

use crate::sync_peer_retention::AheadPeerRetention;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use prost::Message as _;
use tokio::sync::broadcast;
use tracing::{debug, error, info, warn};
use tron_chainbase::{
    BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, SessionBackend, WitnessScheduleStore,
};
use tron_executor::StateBackends;
use tron_eventer::EventBus;
use tron_mempool::{MempoolError, TxMempool};
use tron_net::{
    Frame, HelloInputs, Libp2pHelloInputs, MessageType, PeerConnection, MAINNET_P2P_VERSION,
};
use tron_proto::{Block, Endpoint};
use tron_types::{
    block_id_from_block, genesis_block_id, tx_wire_infos_from_block_bytes,
    verify_tx_trie_root, verify_tx_trie_root_raw, BlockId, TxWireInfo,
};

use crate::block_commit::{self, Applied, ChainNames, Halt, NotApplied};
use crate::final_height::FinalHeight;
use crate::logfmt;

/// Per-driver configuration.
#[derive(Clone)]
pub struct SyncConfig {
    /// Peer addresses to try in rotation. `HOST:PORT` strings.
    pub peers: Vec<String>,
    /// Optional hard cap on the total number of blocks to apply
    /// before the driver returns. `None` = unlimited.
    pub max_blocks: Option<usize>,
    /// How long to idle when the current peer reports no new blocks
    /// before going around the loop again.
    pub tail_interval: Duration,
    /// Initial backoff after a peer failure, doubled on each
    /// successive failure for the same peer (capped at 5 minutes).
    pub initial_backoff: Duration,
    /// Raw `blocks` backend — needed because `StateBackends` doesn't
    /// expose it (the executor doesn't write blocks).
    pub blocks_backend: Arc<dyn KvBackend>,
    /// Emit a "applied block #N" heartbeat every N blocks. `0` =
    /// silent (only failures are logged). Set to `1` to log every
    /// block — useful during the first-mainnet-sync triage to see
    /// exactly which block diverges.
    pub progress_log_interval: usize,
    /// Port we advertise in our Hello endpoints. Mainnet peers run
    /// `NetUtil.validNode` against the `(address, port)` pair before
    /// accepting; `port: 0` is rejected as `BAD_PROTOCOL`. Default
    /// 18888 (java-tron's standard P2P port) is safe even when we
    /// don't actually listen.
    pub advertise_port: i32,
    /// Tip-test mode. When `true`, incoming Block frames are counted
    /// + logged but NOT validated, NOT executed, NOT stored. The
    /// driver also skips KhaosDb seeding. Used to exercise multi-peer
    /// wire-level sync against modern validators that pruned the
    /// genesis-era state. The runtime is responsible for spoofing the
    /// `DynamicPropertiesStore` head before construction.
    pub tip_test: bool,
    /// Per-frame-type inbound P2P rate-limit caps. The peer loop
    /// installs one `P2pRateLimiter` per connection, registers these
    /// rates against the relevant frame-type bytes, and silently drops
    /// frames whose bucket is empty. Mirrors java-tron's
    /// `PeerConnection.setChannel` registration of `SYNC_BLOCK_CHAIN`,
    /// `FETCH_INV_DATA`, and `P2P_DISCONNECT` rates.
    pub p2p_rate_limits: crate::config::RateLimiterP2pConfig,
    /// Timeout for the single-slot live-tip block fetch
    /// (`FetchBlockScheduler`). Java-tron's `fetchBlockTimeout` is
    /// clamped to `[100, 1000]ms` with `200` the typical default. The
    /// scheduler treats the slot as releasable after `timeout *
    /// BLOCK_FETCH_LEFT_TIME_PERCENT` (50%).
    pub fetch_block_timeout: Duration,
    /// Cooperative-fetch per-peer in-flight block cap (multi-peer fetch only):
    /// the most blocks this driver keeps outstanding to its peer at once. Caps
    /// per-connection request pressure (≤ java-tron's `MAX_BLOCK_FETCH_PER_PEER`
    /// of 100) so a single fast peer can't vacuum the whole window — the rest
    /// of the backlog stays available for OTHER peers to fetch in parallel,
    /// spreading load across the fleet. Sourced from
    /// `p2p.sync_fetch_inflight_per_peer`, clamped to `[16, 100]` by the
    /// runtime.
    pub fetch_inflight_per_peer: usize,
    /// `true` when THIS peer is one of the operator's
    /// `fastForwardNodes`. Drives the produced-block relay decision:
    /// fast-forward peers receive the full `Block` frame as a direct
    /// push (lowest-latency hand-off); non-fast-forward peers receive
    /// only an `Inventory(BLOCK)` advertisement and pull the body via
    /// `FetchInvData`. Mirrors java-tron's `RelayService` +
    /// `peer.isFastForwardPeer()` gate.
    pub peer_is_fast_forward: bool,
    /// Fast-join "follow-tip" display mode. When `true`, incoming Block
    /// frames are decoded + DISPLAYED (a friendly per-block line) but —
    /// exactly like [`Self::tip_test`] — NOT validated, NOT executed, NOT
    /// stored, and KhaosDb seeding is skipped. The difference from
    /// `tip_test` is purely presentational (a polished live-view line)
    /// plus that the head spoof is learned from a peer at runtime rather
    /// than supplied as a checkpoint flag. The runtime spoofs the
    /// `DynamicPropertiesStore` head (to the probed network tip) before
    /// construction, the same as `tip_test`.
    pub follow_tip: bool,
}

/// Aggregate statistics across the driver's lifetime.
#[derive(Default, Debug, Clone)]
pub struct DriverStats {
    pub blocks_applied: usize,
    pub blocks_rejected_validation: usize,
    pub blocks_rejected_execution: usize,
    pub peer_failures: usize,
    pub reconnects: usize,
}

/// How long the active syncer may make no block-apply progress before a
/// standby driver is allowed to take leadership. Comfortably above
/// mainnet's ~3s block cadence (a healthy leader applies a block well
/// within this), but well under the 120s keepalive deadline so failover
/// from a dead/stuck leader is prompt.
const LEADERSHIP_STALE: Duration = Duration::from_secs(30);

// Tip-following currency-based leadership preemption — keeps us off a leader
// that follows the tip late (a slow / behind peer serving tip blocks at 6-25s
// lag never trips `LEADERSHIP_STALE` because it still applies a block now and
// then). These only ever apply within `NEAR_TIP_WINDOW` of the network tip:
// during bulk sync leadership stays put (it's throughput-bound, and the
// cooperative fetch pool already fans bulk fetches across the fleet).
//
/// A leader whose applied head trails the network-tip estimate by more than
/// this many blocks is "lagging" and may be preempted by a current peer.
const LEADER_LAG_BLOCKS: i64 = 2;
/// Currency-based preemption is considered only when our head is within this
/// many blocks of the network tip — i.e. we are tip-following, not bulk-syncing.
const NEAR_TIP_WINDOW: i64 = 256;
/// A challenger's peer counts as "current" (a viable faster leader) when it has
/// advertised a block within this many of the network-tip estimate.
const TIP_CURRENCY_SLACK: i64 = 1;
/// Block adverts more than this far above our head are ignored when raising the
/// network-tip estimate — a bogus far-future advert can't trigger preemption.
const SANE_TIP_AHEAD: i64 = 64;
/// Minimum interval between currency-based preemptions, so several current peers
/// can't thrash the leader slot before a freshly-promoted leader catches up.
const PREEMPT_COOLDOWN: Duration = Duration::from_secs(5);
/// How long a leader whose peer has nothing after our head keeps the slot
/// before a peer that announced a higher head may take it: two block
/// intervals, in which a leader at the tip receives the next block and is no
/// longer exhausted.
const EXHAUSTED_LEADER_GRACE: Duration = Duration::from_secs(6);

/// Coordinates the single active block-applying `SyncDriver` across the
/// per-peer driver fleet. The runtime spawns one driver per peer, all
/// sharing the same RocksDB state; without coordination every driver
/// applies the same blocks concurrently — racing the head and flooding
/// spurious `unlinked` / `ParentLinkMismatch` rejections (each driver has
/// its own in-memory fork tree). Exactly one driver leads (requests +
/// applies blocks); the rest stay connected as standby — serving inbound
/// sync, answering keepalives — and take over only if the leader stops
/// making progress for [`LEADERSHIP_STALE`] or disconnects.
#[derive(Debug)]
pub struct SyncLeadership {
    inner: std::sync::Mutex<LeaderState>,
    /// Highest block number any connected peer has advertised — the
    /// network-tip estimate, shared across the per-peer driver fleet. Drives
    /// currency-based preemption: a leader whose applied head trails this is
    /// following the tip late and may be replaced by a peer that has the tip.
    /// Monotonic (`fetch_max`); raised only by sane, near-head adverts.
    network_tip: std::sync::atomic::AtomicI64,
    /// Fleet-wide single-applier lock. Every driver that mutates the shared
    /// chain state holds this for the full duration of its synchronous apply
    /// region (a pool-drain batch, or a single near-tip block), so at most one
    /// driver ever mutates the shared stores at a time — the invariant that
    /// makes a leadership handoff exactly-once instead of a double-apply.
    /// Leadership decides *who tries* to apply; this decides *who actually
    /// mutates*. The two are separate on purpose: a leadership lease can expire
    /// mid-reorg, but a standby that claims the freed slot still cannot mutate
    /// until it takes this lock, by which point the displaced leader's apply
    /// (and its pipelined commit) has fully completed and the standby's retry
    /// no-ops. Uncontended in steady state (only the leader applies); contended
    /// only during the brief handoff overlap.
    apply_lock: std::sync::Mutex<()>,
    /// Confirmed-state readers currently queued on `apply_lock`. The mutex is
    /// not fair: during bulk sync the applier releases and immediately retakes
    /// it, so a queued reader could wait for minutes. Appliers therefore let
    /// queued readers in first (see [`SyncLeadership::lock_apply`]).
    readers_waiting: std::sync::atomic::AtomicUsize,
    /// Appliers currently waiting for `apply_lock` (after yielding to the
    /// readers). Read only to tell that a writer is held off by a reader.
    appliers_waiting: std::sync::atomic::AtomicUsize,
    /// Blocks were written by another path (a cluster partner's results)
    /// and the node has just gone back to fetching and executing on its own:
    /// what the drivers had requested and queued refers to a head that is no
    /// longer theirs. Taken once by the leading driver, which starts its
    /// sync context afresh at once instead of waiting to be found wedged.
    own_sync_resumes: std::sync::atomic::AtomicBool,
    /// The node's at-tip block source (see [`TipState`]).
    tip: std::sync::Mutex<TipState>,
    /// Shared by all that apply blocks: once one of them cannot say what the
    /// stores hold, none goes on.
    pub(crate) halt: Arc<Halt>,
}

/// After this many head+1 blocks in a row delivered first by the same
/// connection that is not the leader's, that connection takes the lead.
pub(crate) const TIP_FIRST_DELIVERIES_TO_LEAD: u32 = 3;
/// How many recently applied tip blocks remember the peer they came from
/// (so a head is never announced back to the peer that gave it to us).
const TIP_SOURCES_KEPT: usize = 64;

/// One node-wide record of the head+1 block being fetched on its first
/// announcement, shared by every driver: whichever connection hears of the
/// next block first fetches it, the rest stay quiet.
#[derive(Debug)]
struct TipState {
    /// The single head+1 fetch in flight across the fleet (java
    /// `FetchBlockService`: one at a time, budget-released). The holder key
    /// names the connection, not just the peer.
    slot: crate::fetch_block::FetchBlockScheduler,
    /// `(block id, peer)` for the latest blocks applied from a peer.
    sources: std::collections::VecDeque<([u8; 32], String)>,
    /// The peer whose fetch applied the latest head+1 block, and how many in
    /// a row it has delivered first.
    first_by: Option<String>,
    streak: u32,
}

/// A head+1 block one connection fetches on its peer's announcement.
#[derive(Debug, Clone, Copy)]
struct TipFetch {
    id: [u8; 32],
    num: i64,
    /// When its FetchInvData went out; `None` while it waits for pacing.
    sent: Option<Instant>,
}

/// An announced head+1 block its peer has not delivered within this many
/// fetch timeouts (3 s at the default 200 ms), while no other connection
/// brought it either, counts against the peer.
const TIP_DELIVERY_DEADLINE_TIMEOUTS: u32 = 15;

/// How far below the network tip a node must be for the leader to start its
/// sync context afresh when the node goes back to its own sync. Closer than
/// this the next advertised block continues from the head as it is.
const RESUME_RESET_BEHIND_BLOCKS: i64 = 20;

/// Whether the leader, having just learnt that the node went back to its own
/// sync, drops what it had requested and queued and starts from the head.
fn resume_needs_fresh_context(head: i64, network_tip: i64) -> bool {
    network_tip - head > RESUME_RESET_BEHIND_BLOCKS
}

#[derive(Debug)]
struct LeaderState {
    /// Peer key of the current active syncer, or `None` when the slot is
    /// free (startup, or just after the leader released it).
    leader: Option<String>,
    /// When the leader last applied a block (or, for a fresh claimant,
    /// when it took the slot). Drives the staleness check.
    last_progress: Instant,
    /// When leadership last changed hands. Rate-limits currency-based
    /// preemption (`PREEMPT_COOLDOWN`) so several current peers can't thrash
    /// the slot before a freshly-promoted leader catches up.
    last_change: Instant,
    /// Highest applied head any driver has reported, and when it last rose.
    /// Fleet-wide and never reset by a leadership change, so the no-advance
    /// stall watchdog measures how long the CHAIN has been idle rather than
    /// how long the current leader has held the slot — a wedged pool that
    /// rotates leadership every `LEADERSHIP_STALE` would otherwise restart
    /// the watchdog on every handoff and never hard-reset.
    max_head: i64,
    last_head_advance: Instant,
    /// The leader's peer answered that it has no block after our head. Until
    /// it gives one, a peer that announced a higher head is the better
    /// source. Cleared when the leader applies a block or the slot changes.
    exhausted: bool,
}

fn stores_failed() -> tron_rpc::methods::RpcError {
    tron_rpc::methods::RpcError::internal("the stores have failed; the node must be started again")
}

impl SyncLeadership {
    pub fn new() -> Self {
        Self {
            inner: std::sync::Mutex::new(LeaderState {
                leader: None,
                last_progress: Instant::now(),
                last_change: Instant::now(),
                max_head: 0,
                last_head_advance: Instant::now(),
                exhausted: false,
            }),
            network_tip: std::sync::atomic::AtomicI64::new(0),
            apply_lock: std::sync::Mutex::new(()),
            readers_waiting: std::sync::atomic::AtomicUsize::new(0),
            appliers_waiting: std::sync::atomic::AtomicUsize::new(0),
            own_sync_resumes: std::sync::atomic::AtomicBool::new(false),
            tip: std::sync::Mutex::new(TipState {
                slot: crate::fetch_block::FetchBlockScheduler::new(Duration::from_millis(200)),
                sources: std::collections::VecDeque::new(),
                first_by: None,
                streak: 0,
            }),
            halt: Arc::default(),
        }
    }

    /// Before any block is taken: at the heights of `blocks`, which were final and were taken
    /// back, only these are taken, and none is made up to the last of them.
    pub fn await_final_blocks(&self, blocks: std::collections::BTreeMap<i64, BlockId>) {
        self.halt.await_blocks(blocks);
    }

    /// Claim the node-wide head+1 fetch for `holder` (one connection).
    /// Only `head + 1` is eligible; a claim younger than half of
    /// `fetch_timeout` keeps the slot (java `FetchBlockService`).
    pub(crate) fn claim_tip(
        &self,
        num: i64,
        id: [u8; 32],
        head: i64,
        holder: &str,
        fetch_timeout: Duration,
    ) -> crate::fetch_block::FetchDecision {
        let mut g = self.tip.lock().expect("SyncLeadership tip poisoned");
        g.slot.fetch_timeout = fetch_timeout;
        g.slot.try_fetch(num, id, holder, head, crate::node_statistics::unix_now_ms())
    }

    /// The head+1 fetch for `id` is over (its block arrived, on any
    /// connection, or its holder gave up). No-op for another id.
    pub(crate) fn complete_tip(&self, id: &[u8; 32]) {
        let mut g = self.tip.lock().expect("SyncLeadership tip poisoned");
        g.slot.complete_if_matches(id);
    }

    /// `id` was applied from a block `peer` gave us.
    pub(crate) fn note_tip_source(&self, id: [u8; 32], peer: &str) {
        let mut g = self.tip.lock().expect("SyncLeadership tip poisoned");
        if g.sources.len() >= TIP_SOURCES_KEPT {
            g.sources.pop_front();
        }
        g.sources.push_back((id, peer.to_string()));
    }

    /// The peer `id` came from, if it was applied from one recently.
    pub(crate) fn tip_source(&self, id: &[u8; 32]) -> Option<String> {
        let g = self.tip.lock().expect("SyncLeadership tip poisoned");
        g.sources.iter().rev().find(|(i, _)| i == id).map(|(_, p)| p.clone())
    }

    /// `peer`'s connection delivered and applied the head+1 block first.
    /// Returns how many in a row it has delivered first.
    pub(crate) fn note_first_delivery(&self, peer: &str) -> u32 {
        let mut g = self.tip.lock().expect("SyncLeadership tip poisoned");
        if g.first_by.as_deref() == Some(peer) {
            g.streak = g.streak.saturating_add(1);
        } else {
            g.first_by = Some(peer.to_string());
            g.streak = 1;
        }
        g.streak
    }

    /// The peer key of the current leader, if any.
    pub fn leader(&self) -> Option<String> {
        self.inner.lock().expect("SyncLeadership poisoned").leader.clone()
    }

    /// The node has gone back to fetching and executing blocks itself.
    pub fn note_own_sync_resumes(&self) {
        self.own_sync_resumes
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// True once after [`Self::note_own_sync_resumes`].
    pub fn take_own_sync_resumes(&self) -> bool {
        self.own_sync_resumes
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    /// Acquire the fleet single-applier lock. Held for the full duration of a
    /// driver's synchronous apply region so no two drivers mutate the shared
    /// chain state concurrently (see [`SyncLeadership::apply_lock`]). Poison is
    /// propagated deliberately: a panic while a guard is held can only happen
    /// mid-apply, where a multi-block reorg may have left a partial state —
    /// halting the fleet's apply loudly is safer than letting another driver
    /// build on possibly-inconsistent state (a restart + reconcile repairs).
    pub fn lock_apply(&self) -> std::sync::MutexGuard<'_, ()> {
        // Give queued readers the lock first; bounded, so a stream of reads
        // can slow the applier but never stop it.
        let deadline = Instant::now() + Duration::from_millis(250);
        while self.readers_waiting() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_micros(200));
        }
        use std::sync::atomic::Ordering;
        self.appliers_waiting.fetch_add(1, Ordering::SeqCst);
        let guard = self.apply_lock.lock();
        self.appliers_waiting.fetch_sub(1, Ordering::SeqCst);
        guard.expect("SyncLeadership apply lock poisoned")
    }

    /// Whether an applier is waiting for the apply lock.
    pub fn appliers_waiting(&self) -> bool {
        self.appliers_waiting.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// The committed-read gate the runtime gives to the RPC servers of a node
    /// without a witness: a gated read runs under the apply lock, so no
    /// applier publishes a block or rolls one back while it reads.
    pub fn committed_read_gate(self: &Arc<Self>) -> tron_rpc::state::CommittedReadGate {
        let leadership = self.clone();
        let read = move |read: &mut dyn FnMut() -> Result<serde_json::Value, tron_rpc::methods::RpcError>| {
            let apply = leadership.lock_apply_for_read().ok_or_else(stores_failed)?;
            let answer = std::panic::catch_unwind(std::panic::AssertUnwindSafe(read));
            // A read leaves nothing half done. Its panic goes on without the lock,
            // which it would close to the applier for good.
            drop(apply);
            answer.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
        };
        tron_rpc::state::CommittedReadGate::new(read)
    }

    /// What every RPC server asks around a read of the final state. It takes no lock.
    pub fn may_read(&self) -> impl Fn() -> Result<(), tron_rpc::methods::RpcError> + Send + Sync + use<> {
        let halt = self.halt.clone();
        move || if halt.is_set() { Err(stores_failed()) } else { Ok(()) }
    }

    /// The apply lock for a short read of committed state (the confirmed RPC
    /// namespace). Appliers yield to a reader queued here. `None` once the stores have
    /// failed: nobody knows whose state it is then.
    pub fn lock_apply_for_read(&self) -> Option<std::sync::MutexGuard<'_, ()>> {
        use std::sync::atomic::Ordering;
        self.readers_waiting.fetch_add(1, Ordering::SeqCst);
        let guard = self.apply_lock.lock();
        self.readers_waiting.fetch_sub(1, Ordering::SeqCst);
        let guard = guard.expect("SyncLeadership apply lock poisoned");
        (!self.halt.is_set()).then_some(guard)
    }

    /// `end` is called with the reason once the stores have failed.
    pub fn on_halt(&self, end: fn(&str)) {
        self.halt.then(end);
    }

    /// Whether the stores have failed: the state is neither read nor written then.
    pub fn is_halted(&self) -> bool {
        self.halt.is_set()
    }

    /// Whether a confirmed-state reader is queued on the apply lock.
    pub fn readers_waiting(&self) -> bool {
        self.readers_waiting.load(std::sync::atomic::Ordering::SeqCst) > 0
    }

    /// Claim or retain leadership for `peer`. Returns `true` if `peer` is
    /// the active syncer after the call. A challenger wins only when it's
    /// `eligible` (a useful sync source — not dramatically behind us) AND
    /// the slot is free or the incumbent has made no progress within
    /// `stale`. The incumbent always retains regardless of `eligible` (it
    /// may have caught up past its own handshake head while leading) and
    /// without resetting its progress timer (so a busy-looping-but-not-
    /// applying leader can still be displaced).
    pub fn claim_or_check(&self, peer: &str, stale: Duration, eligible: bool) -> bool {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        // Already the leader → retain unconditionally.
        if g.leader.as_deref() == Some(peer) {
            return true;
        }
        // A challenger must be a useful sync source to take the slot.
        if !eligible {
            return false;
        }
        let free_or_stale = g.leader.is_none() || g.last_progress.elapsed() >= stale;
        if free_or_stale {
            g.leader = Some(peer.to_string());
            g.last_progress = Instant::now();
            g.last_change = Instant::now();
            g.exhausted = false;
            true
        } else {
            false
        }
    }

    /// The leader's peer has just answered that it lists nothing after our
    /// head. No-op unless `peer` leads.
    pub fn note_exhausted(&self, peer: &str) {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        if g.leader.as_deref() == Some(peer) {
            g.exhausted = true;
        }
    }

    /// Take the slot from a leader that has nothing more to give. Only for a
    /// challenger whose peer announced a head above ours (the caller checks
    /// that): the announcement is a claim, not a block, so it is honoured
    /// only against a leader that has itself said it is empty, after `grace`
    /// without a block from it, and not within `cooldown` of the last change
    /// of hands. A peer that announced more than it lists is dropped by the
    /// leader path on its first answer, which frees the slot again.
    /// Returns `true` if `peer` is the leader after the call.
    pub fn claim_from_exhausted(&self, peer: &str, grace: Duration, cooldown: Duration) -> bool {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        if g.leader.as_deref() == Some(peer) {
            return true;
        }
        if g.leader.is_none()
            || !g.exhausted
            || g.last_progress.elapsed() < grace
            || g.last_change.elapsed() < cooldown
        {
            return false;
        }
        info!(
            from = g.leader.as_deref().unwrap_or(""),
            to = peer,
            idle_ms = g.last_progress.elapsed().as_millis() as u64,
            "block source changed: the leader had nothing above our head, a peer that announced more takes over"
        );
        g.leader = Some(peer.to_string());
        g.last_progress = Instant::now();
        g.last_change = Instant::now();
        g.exhausted = false;
        true
    }

    /// Currency-based preemption: hand leadership to `peer` when an incumbent
    /// is following the tip late. Only ever called by a driver whose own peer
    /// is *current* (has advertised at/near the network tip) while our applied
    /// head lags it — see [`SyncDriver::should_preempt_leader`]. Returns `true`
    /// if `peer` is the leader after the call.
    ///
    /// Preempts only an OCCUPIED slot held by a *different* peer (a free slot
    /// is left to the eligibility-gated [`Self::claim_or_check`] path), and only
    /// once per `cooldown` so a freshly-promoted leader gets a few blocks to
    /// prove it can keep up before another current peer can challenge.
    pub fn try_preempt(&self, peer: &str, cooldown: Duration) -> bool {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        if g.leader.as_deref() == Some(peer) {
            return true;
        }
        if g.leader.is_none() || g.last_change.elapsed() < cooldown {
            return false;
        }
        g.leader = Some(peer.to_string());
        g.last_progress = Instant::now();
        g.last_change = Instant::now();
        g.exhausted = false;
        true
    }

    /// Whether some driver holds the leadership slot right now.
    pub fn is_led(&self) -> bool {
        self.inner.lock().expect("SyncLeadership poisoned").leader.is_some()
    }

    /// Raise the shared network-tip estimate to `num` (monotonic). Callers
    /// bound `num` to a sane window above our head so a bogus far-future advert
    /// can't inflate it.
    pub fn observe_network_tip(&self, num: i64) {
        if num > 0 {
            self.network_tip
                .fetch_max(num, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Current network-tip estimate (highest sane block any peer advertised).
    pub fn network_tip(&self) -> i64 {
        self.network_tip.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Reset the staleness timer — the leader just applied a block. The
    /// fleet-wide idle clock restarts too: an applied block IS a head
    /// advance, and a leader deep in a long drain never reaches the loop
    /// iteration that would otherwise report it, so a slow (but live) apply
    /// must not look like a wedge to a standby's watchdog. No-op if `peer`
    /// isn't the current leader.
    pub fn note_progress(&self, peer: &str) {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        if g.leader.as_deref() == Some(peer) {
            g.last_progress = Instant::now();
            g.last_head_advance = Instant::now();
            g.exhausted = false;
        }
    }

    /// Record the applied head as seen by any driver. Only a rise past the
    /// highest head reported so far restarts the fleet-wide idle clock read
    /// by [`Self::head_idle`]; leadership changes never touch it.
    pub fn note_head(&self, head: i64) {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        if head > g.max_head {
            g.max_head = head;
            g.last_head_advance = Instant::now();
        }
    }

    /// How long the applied head has been sitting still across the whole
    /// driver fleet, regardless of who has led in the meantime.
    pub fn head_idle(&self) -> Duration {
        let g = self.inner.lock().expect("SyncLeadership poisoned");
        g.last_head_advance.elapsed()
    }

    /// A stall watchdog just hard-reset the fetch pool. Restart the idle
    /// clock so the leader that inherits the empty pool gets a full
    /// `STALL_RESET_AFTER` to refill and drain it; without this every
    /// successive leader reads the same stale idle time and resets again
    /// within seconds, dropping a peer each time and never letting a fetch
    /// complete.
    pub fn note_reset(&self) {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        g.last_head_advance = Instant::now();
    }

    /// Relinquish leadership if `peer` holds it (on disconnect), freeing
    /// the slot so a standby can take over immediately rather than waiting
    /// out [`LEADERSHIP_STALE`].
    pub fn release(&self, peer: &str) {
        let mut g = self.inner.lock().expect("SyncLeadership poisoned");
        if g.leader.as_deref() == Some(peer) {
            g.leader = None;
            g.exhausted = false;
        }
    }
}

impl Default for SyncLeadership {
    fn default() -> Self {
        Self::new()
    }
}

/// What became of a block handed to [`SyncDriver::apply_block`], reduced to
/// what the caller has to act on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BlockDisposition {
    /// Executed; the head advanced to it.
    Applied,
    /// Already in the fork tree, or recorded on a side fork.
    Known,
    /// Not applied for an ordinary fork/ordering reason (unlinked parent,
    /// fork diverging from the solidified block). Self-recovering.
    Churn(String),
    /// Not applied although it should have been: validation or execution
    /// failed. Reported as a critical event.
    Failed(String),
    /// Not applied because a store of this node failed. Neither the block nor
    /// the peer that gave it is at fault. Reported as a critical event.
    StorageFailed(String),
}

impl BlockDisposition {
    fn of(outcome: &AcceptOutcome) -> Self {
        match outcome {
            AcceptOutcome::Accepted(_) => Self::Applied,
            AcceptOutcome::AlreadyKnown(_) | AcceptOutcome::SideFork(_) => Self::Known,
            AcceptOutcome::RejectedValidation(reason) => {
                if reason.contains("parent link")
                    || reason.contains("unlinked block")
                    || reason.contains("outside the 65,536-block window")
                {
                    Self::Churn(reason.clone())
                } else {
                    Self::Failed(format!("validation: {reason}"))
                }
            }
            AcceptOutcome::RejectedExecution(reason) => {
                Self::Failed(format!("execution: {reason}"))
            }
            AcceptOutcome::StorageFailed(reason) => Self::StorageFailed(reason.clone()),
            AcceptOutcome::ReorgRequired(_, new_head) => Self::Failed(format!(
                "reorg to {new_head} required but no undo store is attached"
            )),
            AcceptOutcome::RejectedSolidifiedDiverged(_) => {
                Self::Churn("fork diverges from the solidified block".into())
            }
        }
    }
}

/// Raise the critical event for a block that failed to apply, once per
/// block height in a row (a re-fetched copy failing the same way is the same
/// incident).
pub(crate) fn report_block_not_applied(block_num: i64, reason: &str) {
    static LAST_REPORTED: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(-1);
    if LAST_REPORTED.swap(block_num, std::sync::atomic::Ordering::AcqRel) == block_num {
        return;
    }
    crate::critical_notifications::report(
        critical_notify::CriticalEvent::new(
            "node_block_not_applied",
            "TRON block failed to apply",
        )
        .fingerprint(reason)
        .context("block", block_num),
        false,
    );
}

/// Shared block-fetch pool that lets the connected peer fleet fetch a sync
/// backlog cooperatively while ONE driver still APPLIES blocks in chain
/// order (preserving the single-active-syncer invariant that avoids the
/// multi-driver head race). The leader publishes the block ids + numbers it
/// wants (`push_wants`); every eligible driver — leader and standbys alike,
/// each on its OWN valid sync context — claims ids that fall **within the
/// window its own peer offered it** (`claim` filtered by `max_num`),
/// downloads them, and deposits the bodies back (`deliver`); the leader
/// `take_ready`s them in chain order and applies. The leader backstops:
/// anything not delivered in time it fetches itself, so the pool is a pure
/// accelerator and can never do worse than single-peer or stall.
///
/// **Why `max_num` matters (the BAD_PROTOCOL workaround):** java-tron only
/// serves a block `FetchInvData` for ids inside the window IT offered this
/// connection. A worker therefore only ever claims ids with `num` ≤ the max
/// its own peer offered it — so every fetch it issues is, from that peer's
/// view, an ordinary in-window sync request. No worker ever fetches outside
/// its context, so there is no new BAD_PROTOCOL surface.
///
/// **Network-polite by construction:**
///   * Every id is fetched from exactly ONE peer at a time (`claim` moves it
///     to `inflight`) — total bytes equal the backlog, once, just spread out.
///   * A claimed id is only re-offered after `reclaim_after` (its fetcher
///     stalled), so a healthy peer is never double-asked.
///   * `ready_cap` back-pressure: once that many fetched-but-unapplied blocks
///     are buffered, workers stop claiming — we never out-run the applier.
///   * Per-peer request pacing is unchanged; we just use peers we're already
///     connected to instead of leaving them idle.
#[derive(Debug)]
pub struct SyncFetchPool {
    inner: std::sync::Mutex<FetchPoolInner>,
}

/// RAII guard: returns a connection's in-flight fetch claims to the pool when
/// the per-peer driver pass ends (disconnect, rotation, failure — any exit).
/// Without it a dropped peer's claimed-but-undelivered blocks sit in `inflight`
/// until the reclaim window elapses, stalling the leader if one of them is its
/// next-to-apply block.
struct FetchClaimGuard {
    pool: Option<Arc<SyncFetchPool>>,
    conn_token: u64,
}

impl Drop for FetchClaimGuard {
    fn drop(&mut self) {
        if let Some(p) = &self.pool {
            p.reclaim_conn(self.conn_token);
        }
    }
}

#[derive(Debug, Default)]
struct FetchPoolInner {
    /// Wanted ids keyed by block number (chain order), not yet claimed.
    /// Numbers are unique on the canonical chain the leader is fetching.
    want: std::collections::BTreeMap<i64, [u8; 32]>,
    /// Claimed ids being fetched: id → (num, when claimed, claiming conn) —
    /// `num` lets a stalled claim be re-queued back into `want` in order; the
    /// conn token lets a disconnecting driver reclaim exactly its own in-flight
    /// ids immediately (so a dropped peer's head-of-line block doesn't wedge the
    /// leader for a whole reclaim window).
    inflight: std::collections::HashMap<[u8; 32], (i64, Instant, u64)>,
    /// Fetched bodies awaiting in-order apply: id → raw wire bytes.
    ready: std::collections::HashMap<[u8; 32], Vec<u8>>,
    /// Dedup set over want+inflight+ready so `push_wants` never enqueues an
    /// id already being handled.
    seen: std::collections::HashSet<[u8; 32]>,
    /// Block number for every live id (want/inflight/ready), so a late
    /// delivery of a reclaimed id can be located back in `want`.
    num_of: std::collections::HashMap<[u8; 32], i64>,
}

// NOTE on the never-re-request guard: java-tron's `FetchInvDataMsgHandler`
// caches every block hash a connection requests and disconnects
// (BAD_PROTOCOL) on a re-request, so we must NEVER ask the same connection
// for the same id twice — even after a stall-reclaim or a pool `reset()`.
// That history is deliberately NOT kept in the pool: the pool's lifecycle
// (`take_ready` consumes an id, `reset()` wipes everything) is shorter than
// a connection's, and an early version that tracked it here forgot the
// history on reset and re-offered already-fetched hashes to live
// connections. Each peer pass keeps its own fetched-id map (which dies with
// the connection — a reconnect legitimately gets a clean remote cache) and
// passes it to [`SyncFetchPool::claim`] / [`SyncFetchPool::claimable_within`]
// as the `already_fetched` predicate.

impl SyncFetchPool {
    pub fn new() -> Self {
        Self {
            inner: std::sync::Mutex::new(FetchPoolInner::default()),
        }
    }

    /// Clear everything — leader call on a new sync session / reorg /
    /// leadership change. Anything dropped is simply re-requested (by a
    /// connection that hasn't fetched it before — see the never-re-request
    /// note above; per-conn fetched history survives a reset by design).
    pub fn reset(&self) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.want.clear();
        g.inflight.clear();
        g.ready.clear();
        g.seen.clear();
        g.num_of.clear();
    }

    /// Leader: enqueue `(num, id)` wants in chain order. Ids already being
    /// handled (want/inflight/ready) are skipped, so no block is fetched
    /// twice. Returns the ids that were NEWLY inserted, in input order —
    /// the leader extends its `expected` apply queue with exactly these, so
    /// an overlapping window (a takeover-inherited pool + the new leader's
    /// own inventory covering the same range) can never put a duplicate id
    /// into the apply order.
    pub fn push_wants(
        &self,
        items: impl IntoIterator<Item = (i64, [u8; 32])>,
    ) -> Vec<[u8; 32]> {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        let mut inserted = Vec::new();
        for (num, id) in items {
            if g.seen.insert(id) {
                g.want.insert(num, id);
                g.num_of.insert(id, num);
                inserted.push(id);
            }
        }
        inserted
    }

    /// Worker: claim up to `max` ids whose block number is ≤ `max_num` — the
    /// highest block this worker's own peer offered it, so every claimed id
    /// is inside that peer's serve window. Lowest numbers first (so the
    /// leader's next-to-apply blocks get fetched soonest). First reclaims
    /// stalled in-flight ids. Returns empty under `ready_cap` back-pressure.
    ///
    /// `already_fetched` is the caller's per-CONNECTION fetched-id history:
    /// ids it returns `true` for are never handed out (re-requesting a hash
    /// on the same connection trips java-tron's served-hash cache →
    /// BAD_PROTOCOL). The caller owns that history so it survives pool
    /// resets and `take_ready` (see the module note above).
    pub fn claim(
        &self,
        conn_token: u64,
        max_num: i64,
        max: usize,
        ready_cap: usize,
        reclaim_after: Duration,
        already_fetched: impl Fn(&[u8; 32]) -> bool,
    ) -> Vec<[u8; 32]> {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        // Reclaim stalled in-flight ids back into `want` (by number).
        let stalled: Vec<([u8; 32], i64)> = g
            .inflight
            .iter()
            .filter(|(_, (_, t, _))| t.elapsed() >= reclaim_after)
            .map(|(id, (n, _, _))| (*id, *n))
            .collect();
        for (id, n) in stalled {
            g.inflight.remove(&id);
            g.want.insert(n, id);
        }
        // Back-pressure: above the ready cap, stop fetching ahead — EXCEPT
        // always allow the single lowest wanted block. That block is what the
        // leader is blocked on applying; refusing it while `ready` is full of
        // higher blocks is a head-of-line deadlock (ready never drains because
        // the leader can't get its next block, and the next block can't be
        // fetched because ready is full). Letting the lowest through guarantees
        // forward progress.
        let cap_limit = if g.ready.len() >= ready_cap { 1 } else { max };
        // Lowest eligible numbers (≤ max_num) first, skipping any id this
        // connection has already fetched (per the caller's history).
        let picked: Vec<(i64, [u8; 32])> = g
            .want
            .range(..=max_num)
            .filter(|(_, id)| !already_fetched(id))
            .take(cap_limit)
            .map(|(n, id)| (*n, *id))
            .collect();
        let now = Instant::now();
        let mut out = Vec::with_capacity(picked.len());
        for (n, id) in picked {
            g.want.remove(&n);
            g.inflight.insert(id, (n, now, conn_token));
            out.push(id);
        }
        out
    }

    /// Immediately return a disconnecting connection's in-flight claims to
    /// `want` so another peer can fetch them at once — instead of the leader
    /// idling until the per-id reclaim window elapses. (A fresh reconnect of
    /// the same peer starts a new per-connection fetched-id history, so
    /// re-offering it these ids is safe — the remote served-hash cache is
    /// per-connection too.)
    pub fn reclaim_conn(&self, conn_token: u64) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        let mine: Vec<([u8; 32], i64)> = g
            .inflight
            .iter()
            .filter(|(_, (_, _, c))| *c == conn_token)
            .map(|(id, (n, _, _))| (*id, *n))
            .collect();
        for (id, n) in mine {
            g.inflight.remove(&id);
            g.want.insert(n, id);
        }
    }

    /// Return specific in-flight ids to `want` so a DIFFERENT connection can
    /// fetch them. Used when a peer answers a `FetchInvData` with
    /// `ItemNotFound`: those ids will never arrive on the requesting
    /// connection, and waiting out the stall-reclaim window just idles the
    /// leader. The requester keeps them in its own fetched-id history, so it
    /// won't re-claim them itself. Ids not currently in flight are ignored.
    pub fn reclaim_ids<'a>(&self, ids: impl IntoIterator<Item = &'a [u8; 32]>) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        for id in ids {
            if let Some((n, _, _)) = g.inflight.remove(id) {
                g.want.insert(n, *id);
            }
        }
    }

    /// Worker: a claimed block arrived → move it to `ready`. Accepts a late
    /// delivery of a reclaimed id (still wanted but no longer in-flight after a
    /// stall-reclaim) so a slow-but-alive peer's block is used rather than
    /// dropped + re-fetched. A body for an id already ready/applied (a true
    /// duplicate) is dropped.
    pub fn deliver(&self, id: [u8; 32], bytes: Vec<u8>) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        if g.inflight.remove(&id).is_some() {
            g.ready.insert(id, bytes);
        } else if let Some(n) = g.num_of.get(&id).copied() {
            // Reclaimed back into `want` but its original fetch landed late.
            if g.want.remove(&n).is_some() && !g.ready.contains_key(&id) {
                g.ready.insert(id, bytes);
            }
        }
    }

    /// Leader: take a fetched body for in-order apply, if present.
    pub fn take_ready(&self, id: &[u8; 32]) -> Option<Vec<u8>> {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        if let Some(bytes) = g.ready.remove(id) {
            g.seen.remove(id);
            g.num_of.remove(id);
            Some(bytes)
        } else {
            None
        }
    }

    /// Leader: stop tracking `id` altogether — it is already on our chain.
    /// Unlike [`Self::forget`] this also clears the dedup entry, so nothing
    /// stale is left behind for a queue entry that no longer matters.
    pub fn discard(&self, id: &[u8; 32]) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.inflight.remove(id);
        g.ready.remove(id);
        if let Some(n) = g.num_of.remove(id) {
            if g.want.get(&n) == Some(id) {
                g.want.remove(&n);
            }
        }
        g.seen.remove(id);
    }

    /// Leader: copy of a fetched body, left in place. The drain applies from
    /// this copy and removes the entry ([`Self::take_ready`]) only once the
    /// outcome is known, so a body is never out of the pool while unapplied.
    pub fn peek_ready(&self, id: &[u8; 32]) -> Option<Vec<u8>> {
        let g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.ready.get(id).cloned()
    }

    /// Leader: drop a want/inflight id the leader fetched itself (backstop)
    /// or applied, so workers don't redundantly fetch it. Keeps `seen` so it
    /// isn't re-enqueued by a later `push_wants`.
    pub fn forget(&self, id: &[u8; 32]) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.inflight.remove(id);
        g.want.retain(|_, v| v != id);
        g.ready.remove(id);
        g.num_of.remove(id);
    }

    /// Leader: put a body it took out of the pool but still holds unapplied
    /// back into `ready`, so whoever leads next inherits it through
    /// [`Self::ordered_ids_above`]. Without this a leader displaced (or
    /// disconnected) with bodies in hand takes them out of the fleet: the
    /// pool no longer tracks them and no live connection may re-request a
    /// hash it already fetched, so the head pins right below the first one
    /// until the stall watchdog resets the sync.
    pub fn restore_ready(&self, num: i64, id: [u8; 32], bytes: Vec<u8>) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.inflight.remove(&id);
        if g.want.get(&num) == Some(&id) {
            g.want.remove(&num);
        }
        g.seen.insert(id);
        g.num_of.insert(id, num);
        g.ready.entry(id).or_insert(bytes);
    }

    /// Leader: a body taken with [`Self::take_ready`] failed to apply. Track
    /// the id again as a want so a connection that has not fetched it yet
    /// downloads a fresh copy (the per-connection fetched history keeps the
    /// connections that already served it from being asked twice).
    pub fn requeue_want(&self, num: i64, id: [u8; 32]) {
        let mut g = self.inner.lock().expect("SyncFetchPool poisoned");
        if g.ready.contains_key(&id) || g.inflight.contains_key(&id) {
            return;
        }
        g.seen.insert(id);
        g.num_of.insert(id, num);
        g.want.insert(num, id);
    }

    /// Where the pool currently tracks `id` — for the takeover / wedge
    /// diagnostics (`untracked` is the lost head-of-line signature).
    pub fn locate(&self, id: &[u8; 32]) -> &'static str {
        let g = self.inner.lock().expect("SyncFetchPool poisoned");
        if g.ready.contains_key(id) {
            "ready"
        } else if g.inflight.contains_key(id) {
            "inflight"
        } else if g.num_of.contains_key(id) {
            "want"
        } else {
            "untracked"
        }
    }

    /// Count of ids still to fetch or in flight (not yet ready).
    pub fn outstanding(&self) -> usize {
        let g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.want.len() + g.inflight.len()
    }

    /// Every live id (want ∪ inflight ∪ ready) whose block number is `> above`,
    /// in ascending chain order, returned as `(num, id)`.
    ///
    /// A freshly-promoted leader uses this to rebuild its apply queue
    /// (`expected`) from work the *previous* leader had already scheduled into
    /// the shared pool. This is the only safe way to re-engage when our applied
    /// head sits below `offered_max`: re-issuing a `SyncBlockChain` locator
    /// there would regress below the peer's recorded `lastSyncBlockId`, which
    /// java-tron rejects (BAD_PROTOCOL). `num_of` tracks the number for every
    /// live id, so one pass covers all three queues.
    pub fn ordered_ids_above(&self, above: i64) -> Vec<(i64, [u8; 32])> {
        let g = self.inner.lock().expect("SyncFetchPool poisoned");
        let mut v: Vec<(i64, [u8; 32])> = g
            .num_of
            .iter()
            .filter(|(_, n)| **n > above)
            .map(|(id, n)| (*n, *id))
            .collect();
        v.sort_unstable_by_key(|(n, _)| *n);
        v
    }

    /// Snapshot for the progress log: `(want, inflight, ready, fetchers)`.
    /// `fetchers` = distinct connections with a claim in flight right now — the
    /// fetch fan-out. `1` means the fleet has collapsed onto a single fetcher
    /// (workers not contributing); `~N` means the worker pool is sharing the
    /// load. Lets an operator tell apply-bound (high `ready`, many `fetchers`,
    /// yet low blk/s) from fetch-bound (`ready` starved, `fetchers`≈1) at a
    /// glance, without per-peer disconnect stats.
    pub fn fanout_stats(&self) -> (usize, usize, usize, usize) {
        let g = self.inner.lock().expect("SyncFetchPool poisoned");
        let mut conns = std::collections::HashSet::new();
        for (_, (_, _, c)) in g.inflight.iter() {
            conns.insert(*c);
        }
        (g.want.len(), g.inflight.len(), g.ready.len(), conns.len())
    }

    /// Cheap pending-decision check: is there at least one want this peer can
    /// serve (block num ≤ `max_num`) while the ready buffer is under
    /// `ready_cap` (back-pressure)? Lets a worker choose fetch-vs-refresh
    /// without claiming. `already_fetched` is the same per-connection
    /// history predicate passed to [`Self::claim`].
    pub fn claimable_within(
        &self,
        max_num: i64,
        ready_cap: usize,
        already_fetched: impl Fn(&[u8; 32]) -> bool,
    ) -> bool {
        let g = self.inner.lock().expect("SyncFetchPool poisoned");
        g.ready.len() < ready_cap
            && g.want
                .range(..=max_num)
                .any(|(_, id)| !already_fetched(id))
    }
}

impl Default for SyncFetchPool {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod fetch_pool_tests {
    use super::SyncFetchPool;
    use std::time::Duration;

    fn id(n: u8) -> [u8; 32] {
        let mut a = [0u8; 32];
        a[0] = n;
        a
    }
    fn w(n: u8) -> (i64, [u8; 32]) {
        (n as i64, id(n))
    }
    const HI: i64 = i64::MAX; // claim with no window ceiling (own peer at tip)
    const T1: u64 = 1; // connection token A
    const T2: u64 = 2; // connection token B (a different peer)

    /// "This connection has fetched nothing yet" history predicate.
    fn fresh(_: &[u8; 32]) -> bool {
        false
    }

    #[test]
    fn claims_lowest_first_and_dedups() {
        let p = SyncFetchPool::new();
        p.push_wants([w(3), w(1), w(2)]); // out of order in → claimed low-first
        p.push_wants([w(2), w(3)]); // dups ignored
        let c = p.claim(T1, HI, 10, 100, Duration::from_secs(5), fresh);
        assert_eq!(c, vec![id(1), id(2), id(3)]);
        assert_eq!(p.outstanding(), 3); // all in-flight now
        assert!(p.claim(T1, HI, 10, 100, Duration::from_secs(5), fresh).is_empty());
    }

    #[test]
    fn push_wants_returns_only_newly_inserted_ids() {
        // The leader extends its `expected` apply queue with exactly the
        // RETURN of push_wants — overlapping windows (takeover-inherited pool
        // + the new leader's own inventory) must not produce duplicates.
        let p = SyncFetchPool::new();
        assert_eq!(p.push_wants([w(1), w(2)]), vec![id(1), id(2)]);
        // Full overlap → nothing new.
        assert!(p.push_wants([w(1), w(2)]).is_empty());
        // Partial overlap → only the genuinely new tail comes back.
        assert_eq!(p.push_wants([w(2), w(3), w(4)]), vec![id(3), id(4)]);
        // An id that's in flight (claimed) is still tracked → not "new".
        let _ = p.claim(T1, HI, 1, 100, Duration::from_secs(5), fresh);
        assert!(p.push_wants([w(1)]).is_empty());
    }

    #[test]
    fn claim_respects_max() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2), w(3), w(4)]);
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_secs(5), fresh),
            vec![id(1), id(2)]
        );
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_secs(5), fresh),
            vec![id(3), id(4)]
        );
    }

    #[test]
    fn claim_only_within_peer_window() {
        // THE workaround: a worker only claims ids its own peer offered it
        // (num ≤ max_num). Ids above its window are left for a peer that has
        // them — never fetched out of context (no BAD_PROTOCOL).
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2), w(3)]);
        // Worker whose peer only reaches block 2.
        assert_eq!(
            p.claim(T1, 2, 10, 100, Duration::from_secs(5), fresh),
            vec![id(1), id(2)]
        );
        // Block 3 still unclaimed — a higher-window peer takes it.
        assert_eq!(
            p.claim(T2, HI, 10, 100, Duration::from_secs(5), fresh),
            vec![id(3)]
        );
    }

    #[test]
    fn bounded_chunks_spread_the_backlog_across_peers() {
        // Per-peer in-flight cap in action: with each worker claiming only a
        // bounded chunk per request (its headroom under the cap), two peers
        // SPLIT the want set instead of the first vacuuming all of it. This is
        // the fan-out that keeps `f` > 1 and no single peer overloaded.
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2), w(3), w(4), w(5), w(6)]);
        // Worker A claims its first 2-block chunk (its cap headroom).
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_secs(5), fresh),
            vec![id(1), id(2)]
        );
        // Worker B, waking in the same tick, takes the NEXT two — the lowest
        // still-unclaimed — rather than re-contending for A's blocks.
        assert_eq!(
            p.claim(T2, HI, 2, 100, Duration::from_secs(5), fresh),
            vec![id(3), id(4)]
        );
        // The tail is still available for either peer's next chunk.
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_secs(5), fresh),
            vec![id(5), id(6)]
        );
        assert_eq!(p.outstanding(), 6, "all six in flight across two peers");
    }

    #[test]
    fn deliver_and_take_in_order() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2)]);
        let _ = p.claim(T1, HI, 2, 100, Duration::from_secs(5), fresh);
        // Deliver out of order; leader still takes in its own order.
        p.deliver(id(2), vec![2]);
        assert!(p.take_ready(&id(1)).is_none(), "gap blocks until id(1) lands");
        p.deliver(id(1), vec![1]);
        assert_eq!(p.take_ready(&id(1)), Some(vec![1]));
        assert_eq!(p.take_ready(&id(2)), Some(vec![2]));
        assert_eq!(p.outstanding(), 0);
    }

    #[test]
    fn fork_strike_demotes_after_threshold_then_resets() {
        use crate::sync::record_fork_strike;
        let mut s = std::collections::HashMap::new();
        // Below the threshold (3): no demotion.
        assert!(!record_fork_strike(&mut s, "p1"));
        assert!(!record_fork_strike(&mut s, "p1"));
        // The 3rd consecutive strike demotes and resets the count to 0.
        assert!(record_fork_strike(&mut s, "p1"));
        assert_eq!(s.get("p1"), Some(&0));
        // Peers accumulate independently.
        assert!(!record_fork_strike(&mut s, "p2"));
        assert_eq!(s.get("p2"), Some(&1));
        // A cleared peer (it applied a canonical block) starts fresh.
        s.remove("p1");
        assert!(!record_fork_strike(&mut s, "p1"));
        assert_eq!(s.get("p1"), Some(&1));
    }

    #[test]
    fn ordered_ids_above_rebuilds_an_apply_queue_across_all_three_queues() {
        // A promoted leader rebuilds `expected` from the pool: it must see ids
        // that are still wanted, in flight, AND already delivered — in chain
        // order — and exclude anything at or below its applied head.
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2), w(3), w(4)]);
        // id(1) in flight (claimed, not delivered); id(2) delivered (ready);
        // id(3)/id(4) still wanted.
        let _ = p.claim(T1, HI, 1, 100, Duration::from_secs(30), fresh); // id(1)
        let c = p.claim(T1, HI, 1, 100, Duration::from_secs(30), fresh); // id(2)
        p.deliver(c[0], vec![2]);
        // Above head 0: the whole contiguous window, ascending, regardless of
        // which queue each id currently sits in.
        assert_eq!(
            p.ordered_ids_above(0),
            vec![w(1), w(2), w(3), w(4)],
        );
        // Above head 2: only the un-applied tail.
        assert_eq!(p.ordered_ids_above(2), vec![w(3), w(4)]);
        // Caught up past the window → nothing to inherit.
        assert!(p.ordered_ids_above(4).is_empty());
    }

    #[test]
    fn back_pressure_caps_lookahead_but_never_blocks_head_of_line() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2), w(3)]);
        let c = p.claim(T1, HI, 1, 100, Duration::from_secs(5), fresh);
        p.deliver(c[0], vec![0]);
        // ready holds 1; at ready_cap=1 the pool stops fetching AHEAD, but it
        // must still hand out the single lowest wanted block — that's the
        // head-of-line block the leader is blocked on. Refusing it deadlocks
        // (ready never drains because the leader can't get its next block, and
        // the next block can't be fetched because ready is full).
        assert_eq!(
            p.claim(T1, HI, 10, 1, Duration::from_secs(5), fresh),
            vec![id(2)],
            "at cap, exactly the head-of-line is claimable — not bulk look-ahead"
        );
        // Applying block 1 drains ready below the cap → full look-ahead resumes.
        let _ = p.take_ready(&id(1));
        assert_eq!(p.claim(T1, HI, 10, 1, Duration::from_secs(5), fresh), vec![id(3)]);
    }

    #[test]
    fn reclaim_conn_returns_a_dropped_peers_claims_immediately() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2)]);
        // T1 claims both, then disconnects before delivering.
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_secs(30), fresh),
            vec![id(1), id(2)]
        );
        p.reclaim_conn(T1);
        // Both are immediately back in `want` (no 30s wait) AND offerable to a
        // fresh reconnect of the same peer — the reconnect starts a new
        // fetched-id history, so its `fresh` predicate admits them again.
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_secs(30), fresh),
            vec![id(1), id(2)]
        );
    }

    #[test]
    fn reclaim_ids_returns_not_found_ids_to_want_for_other_conns() {
        // ItemNotFound handling: the requesting conn keeps the ids in its own
        // fetched history (it may never re-request them), but the pool must
        // hand them to a DIFFERENT connection immediately.
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2), w(3)]);
        let claimed = p.claim(T1, HI, 2, 100, Duration::from_secs(30), fresh);
        assert_eq!(claimed, vec![id(1), id(2)]);
        // Peer answered ItemNotFound for both.
        p.reclaim_ids(claimed.iter());
        // T1's history now contains them → its next claim skips to id(3).
        let t1_fetched = claimed.clone();
        assert_eq!(
            p.claim(T1, HI, 10, 100, Duration::from_secs(30), |i| t1_fetched.contains(i)),
            vec![id(3)]
        );
        // A different conn picks the returned ids up at once.
        assert_eq!(
            p.claim(T2, HI, 10, 100, Duration::from_secs(30), fresh),
            vec![id(1), id(2)]
        );
        // Unknown / not-in-flight ids are ignored quietly.
        p.reclaim_ids([id(9)].iter());
        assert_eq!(p.outstanding(), 3);
    }

    #[test]
    fn reclaimed_id_is_not_reoffered_to_the_same_conn() {
        // The java-tron `syncBlockIdCache` guard: a stall-reclaimed id must
        // NEVER be re-handed to the connection that already requested it
        // (re-requesting trips the peer's served-hash cache → BAD_PROTOCOL).
        // The history lives with the caller; the pool honors its predicate.
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2)]);
        assert_eq!(
            p.claim(T1, HI, 1, 100, Duration::from_secs(5), fresh),
            vec![id(1)]
        );
        let t1_fetched = vec![id(1)];
        // 0 reclaim window → id(1) is reclaimed back into `want`.
        // Same connection re-claims: it gets id(2), NOT the reclaimed id(1).
        assert_eq!(
            p.claim(T1, HI, 2, 100, Duration::from_millis(0), |i| t1_fetched.contains(i)),
            vec![id(2)],
            "reclaimed id(1) must not be re-offered to the conn that has it"
        );
        // A DIFFERENT connection may take the reclaimed id(1). (Use a normal
        // reclaim window so id(2), just claimed by T1, isn't pulled back.)
        assert_eq!(
            p.claim(T2, HI, 2, 100, Duration::from_secs(5), fresh),
            vec![id(1)]
        );
    }

    #[test]
    fn late_delivery_of_reclaimed_id_is_accepted() {
        // A slow-but-alive peer: its block is reclaimed (timer) but then lands
        // late. The late body must be accepted (used), not dropped — otherwise
        // the id would need a re-fetch (BAD_PROTOCOL) or stall forever.
        let p = SyncFetchPool::new();
        p.push_wants([w(1)]);
        let _ = p.claim(T1, HI, 1, 100, Duration::from_secs(5), fresh); // id(1) in flight
        let t1_fetched = vec![id(1)];
        // Reclaim it (a later claim with a 0 window pulls it back to `want`),
        // but T1 won't re-take it (history predicate); it sits in `want`.
        assert!(p
            .claim(T1, HI, 1, 100, Duration::from_millis(0), |i| t1_fetched.contains(i))
            .is_empty());
        // The original (slow) fetch lands late — accepted into `ready`.
        p.deliver(id(1), vec![9]);
        assert_eq!(p.take_ready(&id(1)), Some(vec![9]));
        assert_eq!(p.outstanding(), 0);
    }

    #[test]
    fn forget_removes_leader_backstopped_id() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2)]);
        // Leader fetched id(1) itself → forget it so no worker re-fetches.
        p.forget(&id(1));
        assert_eq!(
            p.claim(T1, HI, 10, 100, Duration::from_secs(5), fresh),
            vec![id(2)]
        );
    }

    #[test]
    fn restore_ready_makes_a_held_body_inheritable_again() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2)]);
        let c = p.claim(T1, HI, 2, 100, Duration::from_secs(60), fresh);
        for i in &c {
            p.deliver(*i, vec![i[0]]);
        }
        // The leader takes #1 out and is displaced before applying it.
        assert_eq!(p.take_ready(&id(1)), Some(vec![1]));
        assert_eq!(p.locate(&id(1)), "untracked");
        assert_eq!(p.ordered_ids_above(0), vec![w(2)]);
        p.restore_ready(1, id(1), vec![1]);
        assert_eq!(p.locate(&id(1)), "ready");
        assert_eq!(p.ordered_ids_above(0), vec![w(1), w(2)]);
        assert_eq!(p.take_ready(&id(1)), Some(vec![1]));
        // A want for the same id is superseded rather than fetched again.
        p.requeue_want(1, id(1));
        p.restore_ready(1, id(1), vec![1]);
        assert!(p.claim(T2, HI, 4, 100, Duration::from_secs(60), fresh).is_empty());
    }

    #[test]
    fn requeue_want_offers_a_failed_block_to_a_connection_that_has_not_fetched_it() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1)]);
        let c = p.claim(T1, HI, 1, 100, Duration::from_secs(60), fresh);
        p.deliver(c[0], vec![1]);
        assert_eq!(p.take_ready(&id(1)), Some(vec![1]));
        p.requeue_want(1, id(1));
        assert_eq!(p.locate(&id(1)), "want");
        // The connection that already served it is never asked twice…
        let served = |i: &[u8; 32]| *i == id(1);
        assert!(p.claim(T1, HI, 1, 100, Duration::from_secs(60), served).is_empty());
        // …another one gets it.
        assert_eq!(p.claim(T2, HI, 1, 100, Duration::from_secs(60), fresh), vec![id(1)]);
        // Requeueing an id that is in flight or ready changes nothing.
        p.requeue_want(1, id(1));
        assert_eq!(p.locate(&id(1)), "inflight");
    }

    #[test]
    fn reset_clears_pool_but_caller_history_still_guards_refetch() {
        let p = SyncFetchPool::new();
        p.push_wants([w(1), w(2)]);
        let claimed = p.claim(T1, HI, 1, 100, Duration::from_secs(5), fresh);
        assert_eq!(claimed, vec![id(1)]);
        p.reset();
        assert_eq!(p.outstanding(), 0);
        // After a reset the same ids may be re-pushed (the backlog didn't
        // change). The conn that already fetched id(1) must STILL never be
        // offered it — its live remote served-hash cache survives our reset.
        p.push_wants([w(1), w(2)]);
        let t1_fetched = claimed;
        assert_eq!(
            p.claim(T1, HI, 10, 100, Duration::from_secs(5), |i| t1_fetched.contains(i)),
            vec![id(2)],
            "reset must not forget what a live connection already fetched"
        );
        // A different conn is free to take it.
        assert_eq!(
            p.claim(T2, HI, 10, 100, Duration::from_secs(5), fresh),
            vec![id(1)]
        );
    }
}

/// Block-sync driver. Hold one per node; spawn it on a task.
pub struct SyncDriver {
    network_id: i32,
    local_poll_interval: Option<Duration>,
    /// Fetch the head+1 block on its first announcement from whichever
    /// connection hears of it first, leader or not, through the node-wide
    /// slot in [`SyncLeadership`], and let a connection that keeps
    /// delivering first take the lead. On in private-network builds, where
    /// our own nodes announce their heads; off elsewhere (java peers'
    /// adverts keep going to the leader only).
    first_advert_fetch: bool,
    assisted_sync: Option<Arc<crate::assisted_sync::AssistRuntime>>,
    assist_generation: u64,
    state: StateBackends,
    /// The height of the last block when it was last read, -1 before that.
    known_head: std::sync::atomic::AtomicI64,
    blocks_backend: Arc<dyn KvBackend>,
    config: SyncConfig,
    stats: DriverStats,
    /// Per-session 64-byte node id. Generated once at driver
    /// construction so every dial looks like the same node to the peer
    /// (which is what java-tron does) but different from any prior
    /// session — fixes `DUPLICATE_PEER` on restart.
    node_id: Vec<u8>,
    /// Optional metrics sink. When attached, per-event counters
    /// (blocks applied, rejected, peer failures, reconnects) are bumped
    /// in parallel with the `DriverStats` struct.
    metrics: Option<Arc<tron_rpc::Metrics>>,
    /// `--explore` live-dashboard sink. When attached (explore mode), every
    /// streamed block is folded into the shared session stats instead of
    /// logging a per-block line — a renderer task paints the dashboard from
    /// it. Purely a read-only viewer; never on the apply path.
    explore: Option<Arc<crate::explore::ExploreState>>,
    /// Optional tx mempool. When attached, we subscribe to its
    /// broadcast channel and forward each accepted tx as a `Trx`
    /// frame on the current peer connection.
    mempool: Option<Arc<TxMempool>>,
    /// In-memory fork tree (java-tron's `KhaosDatabase`). Tracks every
    /// block we receive, links siblings into fork branches, dedups
    /// repeats, and buffers orphans whose parent hasn't arrived yet.
    /// Always present once construction completes — used on every
    /// `accept_block` to decide between extension / dedup / orphan-
    /// stash / fork-switch.
    khaos: Arc<tron_consensus::KhaosDb>,
    /// Optional process-wide inbound-bytes budget. When set, every
    /// dialed connection draws inbound frame bytes from this shared pool so
    /// the total buffered across all peers (outbound dialers + the inbound
    /// server) is capped below `peers × MAX_FRAME_BYTES`.
    inbound_budget: Option<tron_net::InboundByteBudget>,
    /// IPv4 address named in our Hello endpoints (`p2p.advertise_host`).
    /// Defaults to [`tron_net::DEFAULT_ADVERTISE_HOST`].
    advertise_host: String,
    /// Per-block undo log, from which a reorg rolls the state back.
    /// Optional because lightweight tests / read-only nodes don't need
    /// the rollback infrastructure. When `None`, `accept_block` uses
    /// the no-undo execute path; `ReorgRequired` becomes informational
    /// only. When `Some`, every applied block writes an undo record
    /// here and `accept_block` will perform a real reorg.
    undo_store: Option<tron_chainbase::BlockUndoStore>,
    /// Cross-store atomic-flush manifest. When attached, every
    /// block-apply through the BlockSession path goes through
    /// `execute_block_with_undo_and_checkpoint` — writes for the
    /// block are captured in one durable manifest BEFORE the per-
    /// store batches run, so a crash mid-flush is replayed on the
    /// next startup. Without this, per-store atomicity is RocksDB's
    /// WriteBatch only; a crash between two stores' batches leaves
    /// them out of sync.
    checkpoint: Option<tron_chainbase::CheckPointV2>,
    /// Outbound channel for blocks produced by the local SR runtime.
    /// When set, the dispatch loop subscribes and forwards every
    /// produced block to its peer as a `MessageType::Block` frame —
    /// the same path peer-relayed blocks take inbound. Without this,
    /// the SR runtime applies blocks locally but they never leave the
    /// node; useful only for tests / standalone testnets.
    produced_blocks_tx: Option<tokio::sync::broadcast::Sender<crate::sr_runtime::ProducedBlockNotice>>,
    /// PBFT channels — when set, inbound `PbftMsg` frames get
    /// decoded and forwarded into the runtime's inbound channel;
    /// outbound vote casts from the runtime get forwarded as
    /// `PbftMsg` frames to this peer.
    pbft_channels: Option<crate::pbft_runtime::PbftChannels>,
    /// Optional cross-restart peer-dial-recency tracker. When set,
    /// every dial attempt touches this; the runtime flushes it to
    /// disk so restarts don't re-dial peers still inside their 60s
    /// `bannedNodes` window.
    peer_state: Option<crate::peer_state::PeerState>,
    /// Optional logsfilter / eventer fan-out. When attached, every
    /// successful `accept_block` emits a `BlockEvent` + one
    /// `TransactionEvent` per tx for downstream consumers (Kafka
    /// indexer, Prometheus counter, etc.). `None` makes block emit a
    /// noop — keeps the path zero-cost for nodes that don't subscribe.
    event_bus: Option<EventBus>,
    /// Optional cross-rotation SR snapshot. Shared with the PBFT
    /// runtime so cross-maintenance vote acceptance follows
    /// java-tron's `before`/`current` rule. The sync driver writes
    /// `MaintenanceRotation` from each accepted block's
    /// `BlockExecutionReport` into the snapshot; the PBFT runtime
    /// reads it. `None` skips the rotation update — PBFT then falls
    /// back to the on-disk active list (the pre-fix behavior).
    sr_snapshot: Option<tron_consensus::SharedSrEpochSnapshot>,
    /// Optional per-peer disconnect/interactive-time table. When
    /// attached, the peer loop calls `touch` on every inbound frame
    /// and `record_local_disconnect`/`record_remote_disconnect` on the
    /// matching exit path. The shared `ResilienceService` reads these
    /// to decide eviction candidates.
    node_statistics: Option<crate::node_statistics::NodeStatisticsTable>,
    /// Optional shared peer-registry. SyncDriver registers its peer
    /// snapshot on handshake-success and unregisters on task exit.
    /// The `ResilienceService` reads from this registry to enumerate
    /// live peers.
    peer_registry: Option<crate::PeerRegistry>,
    /// Optional eviction-signal source. When the resilience service
    /// asks us to drop a peer, the peer key is sent on this broadcast
    /// channel; matching SyncDrivers exit cleanly via `PeerFailure`.
    /// Stored as the sender so the per-peer loop can call
    /// `subscribe()` each iteration.
    eviction_tx: Option<tokio::sync::broadcast::Sender<String>>,
    /// Executor-side trace recording config, driven by `vm.*` in the
    /// node config. Applied to every `execute_block_with_undo` call so
    /// the block-apply path honors `vm.saveInternalTx` / `vm.vmTrace`.
    /// Default = java-tron parity (all off).
    exec_config: tron_executor::ExecConfig,
    /// Master switch for Block-STM parallel execution (mirrors
    /// `vm.parallel_exec`). The per-block catch-up gate ANDs with this, so
    /// `false` forces the serial loop everywhere. Set via
    /// [`SyncDriver::with_exec_config`]; `new` leaves it off so test /
    /// read-only drivers never speculate.
    parallel_exec_enabled: bool,
    /// Optional WebSocket pubsub broker. When attached, every
    /// applied block fires a `newHeads` notification and every VM
    /// log on the block fires a `logs` notification. Without this,
    /// pubsub stays silent on the inbound (sync) side; the SR
    /// runtime's local apply still publishes if it has its own
    /// broker handle.
    pubsub: Option<Arc<tron_rpc::PubSubBroker>>,
    /// Optional address-history index hook. When attached, every
    /// successfully-applied block (clean extension AND both
    /// reorg-reapply paths) persists its `TransactionRet` into
    /// `transactionRetStore` and wakes the index follower. `None`
    /// (index disabled) costs one branch per applied block.
    index_hook: Option<Arc<crate::index_hook::IndexHook>>,
    /// When `true`, every tx inside an incoming block has its
    /// `ref_block_bytes` / `ref_block_hash` validated against the
    /// chain's `BlockIndexStore` before the block is accepted. A bad
    /// ref_block rejects the entire block with
    /// `AcceptOutcome::RejectedValidation` (mirrors java-tron's
    /// `Manager.pushBlock → TransactionUtil.validateRefBlock` —
    /// structurally-invalid tx in a block means the whole block is
    /// malformed). Defaults to `false` so test setups whose
    /// `block_index` isn't populated still work; production wires
    /// `with_strict_ref_block_check()` to turn it on. See
    /// `crate::ref_block` for the validator implementation.
    strict_ref_block: bool,
    // (The DPoS solidified-block number is recomputed from the witness
    // store after every applied block — see `update_solidified` — so no
    // in-memory window of recent producers is kept.)
    /// Raw wire bytes of the block currently being handed to
    /// [`Self::accept_block`], set by the peer loop right before the call
    /// and consumed inside it. Lets `accept_block` validate `txTrieRoot`
    /// against the *original* transaction bytes — prost's
    /// `BTreeMap` map round-trip reorders `ret` map entries and would
    /// otherwise spuriously fail the merkle. `None` for in-memory callers
    /// (tests / SR runtime), which fall back to the decoded check (their
    /// blocks re-encode canonically anyway).
    pending_raw_block: Option<Bytes>,
    /// Stashed orphans whose parent linked during the current
    /// [`Self::accept_block`] call, queued with their original wire bytes for
    /// an immediate full re-acceptance — the in-process equivalent of
    /// java-tron re-delivering an `UnLinked` block once its parent lands.
    /// Drained by `accept_block` after the primary block completes, under the
    /// caller's apply lock, in time-bounded passes — so a long chain can stay
    /// queued between calls. A driver that stops leading hands the remainder
    /// back to the fetch pool ([`Self::return_orphans_to_pool`]).
    ready_orphans: std::collections::VecDeque<(Block, Option<Vec<u8>>)>,
    /// Re-fetches already issued for a head-of-line block that failed to
    /// apply (see [`Self::drain_pool`]).
    refetch_attempts: std::collections::HashMap<[u8; 32], u8>,
    /// Wall-clock budget of one orphan re-feed pass
    /// ([`Self::refeed_ready_orphans`]); `MAX_DRAIN_TIME` outside tests.
    refeed_budget: Duration,
    /// Optional shared single-active-syncer coordinator. The runtime
    /// spawns one driver per peer; without coordination they all apply
    /// the same blocks against shared state concurrently, racing the head
    /// and flooding spurious `unlinked` / `ParentLinkMismatch` rejections.
    /// When attached, exactly one driver leads (requests + applies); the
    /// rest stay connected as standby and take over only if the leader
    /// stalls or drops. `None` ⇒ no coordination (tests / SR / single
    /// peer), preserving the original always-active behavior.
    leadership: Option<Arc<SyncLeadership>>,
    /// That of the leadership, if there is one.
    halt: Arc<Halt>,
    /// Progress-log throttle + rate state: `(when, blocks_applied_then)` at
    /// the last emitted sync line. Time-gated so the cadence is readable at
    /// any sync speed (a count gate is a flood during catch-up and silent at
    /// the tip).
    last_progress_log: Option<(Instant, usize)>,
    /// Whether the last progress line reported us caught up to the tip. Used
    /// to log the catch-up→tip and tip→falling-behind transitions once each.
    at_tip: bool,
    /// Per-peer count of consecutive fork-class validation rejects
    /// (`WrongWitness`) at our apply head. When a peer crosses
    /// [`FORK_PEER_STRIKE_LIMIT`] it is cooled down so leadership rotates off it
    /// immediately, instead of waiting for the 45s stall watchdog to hard-reset
    /// the whole fetch pool. Cleared when the peer applies a canonical block.
    fork_reject_strikes: std::collections::HashMap<String, u32>,
    /// Optional shared, continuously-growing peer pool for ROTATION drivers
    /// (java-tron-like always-active discovery). A background feeder keeps
    /// appending freshly-discovered peers (deduped) to it; the driver merges
    /// any new entries into its working set each loop so a months-long run
    /// keeps finding peers as the startup set ages — without this, the dial
    /// list is frozen at the startup snapshot. `None` for pinned drivers
    /// (configured `--peer`s), which keep their fixed `config.peers`.
    dynamic_pool: Option<Arc<std::sync::Mutex<Vec<String>>>>,
    /// Optional shared multi-peer fetch pool. When attached, every eligible
    /// driver fetches a slice of the backlog cooperatively (each on its own
    /// valid sync context, only within its peer's offered window) and the
    /// leader applies the bodies in chain order from the pool. `None` ⇒ the
    /// proven single-peer fetch+apply path is used verbatim (safe fallback).
    fetch_pool: Option<Arc<SyncFetchPool>>,
    /// Master switch for pipelined block apply (`vm.pipelined_apply`):
    /// while the leader bulk-drains the fetch pool, each block's commit
    /// I/O (checkpoint-manifest fsync + per-store batches + undo-log
    /// fsync) runs on a background committer thread, overlapped with the
    /// next block's execution. Identical writes in identical order —
    /// only the overlap changes. Requires the undo + checkpoint path;
    /// the runtime leaves this off for witness nodes (the SR runtime
    /// applies blocks outside this driver).
    pipelined_apply: bool,
    /// Lazily-built pipeline (first drain batch on this driver). Reset to
    /// `None` permanently if a pipelined commit ever fails — subsequent
    /// applies fall back to the classic synchronous path.
    pipeline: Option<tron_executor::ApplyPipeline>,
    /// `true` only inside a `drain_pool` batch — the window in which
    /// `accept_block` routes execution through the pipeline. Everything
    /// outside the drain loop (watchdogs, locators, leadership churn,
    /// the at-tip apply path) sees fully-committed state because the
    /// batch always ends with a flush.
    pipeline_open: bool,
    /// The block whose commit the pipeline has begun: nobody has been told of it yet.
    unpublished: Option<(Arc<tron_consensus::KhaosBlock>, Applied)>,
    /// Hears of every step in which a block is shown, handed to the committer and told of.
    #[cfg(test)]
    on_step: Option<Arc<dyn Fn(&'static str, i64) + Send + Sync>>,
}

/// Per-peer fork-strike threshold: after this many consecutive `WrongWitness`
/// rejects from one peer at our apply head, cool it down so rotation skips it
/// and leadership moves to a canonical-serving peer — instead of churning until
/// the 45s stall watchdog hard-resets the whole fetch pool.
const FORK_PEER_STRIKE_LIMIT: u32 = 3;
/// How long a fork-feeding peer is skipped in rotation. Long enough to escape
/// the wedge and let the transient fork resolve, short enough to re-include the
/// peer promptly once the canonical view reconverges.
const FORK_PEER_COOLDOWN_MS: u64 = 60_000;

/// Record a fork-class validation reject against `peer`; returns `true` when it
/// crosses [`FORK_PEER_STRIKE_LIMIT`] (the caller then cools the peer down and
/// the count resets to 0). A successful apply clears the peer's entry, so only
/// *consecutive* fork rejects accumulate.
fn record_fork_strike(strikes: &mut std::collections::HashMap<String, u32>, peer: &str) -> bool {
    let c = strikes.entry(peer.to_string()).or_insert(0);
    *c += 1;
    if *c >= FORK_PEER_STRIKE_LIMIT {
        *c = 0;
        true
    } else {
        false
    }
}

impl SyncDriver {
    pub fn new(state: StateBackends, config: SyncConfig) -> Self {
        let blocks_backend = config.blocks_backend.clone();
        // Derive a fresh 64-byte node_id at startup from a random
        // secp256k1 private key. java-tron treats the node_id as
        // the uncompressed pubkey (X || Y, 64 bytes, no 0x04 marker).
        // Mainnet peers tolerate any well-shaped 64-byte blob from a
        // full node, but reusing the same bytes across sessions makes
        // the peer flag us as DUPLICATE_PEER until its internal
        // dedup-window expires (minutes).
        let node_id = random_node_id();
        Self {
            network_id: MAINNET_P2P_VERSION,
            local_poll_interval: None,
            first_advert_fetch: false,
            state,
            known_head: (-1).into(),
            blocks_backend,
            config,
            stats: DriverStats::default(),
            node_id,
            metrics: None,
            explore: None,
            mempool: None,
            khaos: Arc::new(tron_consensus::KhaosDb::new()),
            last_progress_log: None,
            at_tip: false,
            inbound_budget: None,
            advertise_host: tron_net::DEFAULT_ADVERTISE_HOST.to_string(),
            undo_store: None,
            checkpoint: None,
            produced_blocks_tx: None,
            pbft_channels: None,
            peer_state: None,
            event_bus: None,
            sr_snapshot: None,
            node_statistics: None,
            peer_registry: None,
            eviction_tx: None,
            // The sync driver validates `txTrieRoot` against each block's
            // original wire bytes in `accept_block`; the executor
            // only sees the decoded block, so disable its (re-encode-based)
            // tx-trie check to avoid a spurious mismatch on `ret` maps.
            exec_config: tron_executor::ExecConfig {
                verify_tx_trie: false,
                ..tron_executor::ExecConfig::default()
            },
            parallel_exec_enabled: false,
            pubsub: None,
            index_hook: None,
            assisted_sync: None,
            assist_generation: 0,
            strict_ref_block: false,
            dynamic_pool: None,
            fetch_pool: None,
            pending_raw_block: None,
            ready_orphans: std::collections::VecDeque::new(),
            refetch_attempts: std::collections::HashMap::new(),
            refeed_budget: Self::MAX_DRAIN_TIME,
            leadership: None,
            halt: Arc::default(),
            pipelined_apply: false,
            pipeline: None,
            pipeline_open: false,
            unpublished: None,
            #[cfg(test)]
            on_step: None,
            fork_reject_strikes: std::collections::HashMap::new(),
        }
    }

    /// The p2p network this driver announces (`node.p2p.version`): mainnet's
    /// unless the node follows another chain.
    pub(crate) fn with_network_id(mut self, network_id: i32) -> Self {
        self.network_id = network_id;
        self
    }

    #[cfg(feature = "private-network")]
    pub(crate) fn with_private_network(mut self, network_id: i32, poll_interval: Duration) -> Self {
        self.network_id = network_id;
        self.local_poll_interval = Some(poll_interval);
        self.first_advert_fetch = true;
        self
    }

    /// Fetch head+1 on its first announcement from any connection (see
    /// [`SyncDriver::first_advert_fetch`]). Needs a [`SyncLeadership`].
    pub fn with_first_advert_fetch(mut self) -> Self {
        self.first_advert_fetch = true;
        self
    }
    pub(crate) fn tip_repoll_interval(&self) -> Duration {
        self.local_poll_interval.unwrap_or(self.config.tail_interval * 4)
    }

    /// Attach the shared single-active-syncer coordinator. All per-peer
    /// drivers in a node share one [`SyncLeadership`]; exactly one leads
    /// (requests + applies blocks) while the rest stand by. Without it,
    /// every driver applies the same blocks concurrently and races the
    /// shared head. Omitted by tests and single-peer setups,
    /// which keep the always-active behavior.
    pub fn with_assisted_sync(mut self, runtime: Arc<crate::assisted_sync::AssistRuntime>) -> Self {
        self.assisted_sync = Some(runtime);
        self
    }

    pub fn with_leadership(mut self, leadership: Arc<SyncLeadership>) -> Self {
        self.halt = leadership.halt.clone();
        self.leadership = Some(leadership);
        self
    }

    /// [`SyncLeadership::await_final_blocks`] for a driver that works alone.
    pub(crate) fn awaiting_final_blocks(self, blocks: crate::final_blocks::FinalBlocks) -> Self {
        self.halt.await_blocks(blocks);
        self
    }

    /// Share ONE fork tree across the whole per-peer driver fleet. Without
    /// this each driver keeps a private [`tron_consensus::KhaosDb`]; a driver
    /// promoted to leader after a standby stretch then has a stale tree
    /// missing the ancestry other leaders applied, so the block it drains
    /// orphan-stashes (parent unknown) and the head pins — the deep-bulk-sync
    /// wedge. With one shared tree, every push goes into the same tree under
    /// the fleet apply lock, so a promoted leader's next block always links
    /// and executes. Omitted by tests and single-peer setups,
    /// which keep their own tree.
    pub fn with_shared_khaos(mut self, khaos: Arc<tron_consensus::KhaosDb>) -> Self {
        self.khaos = khaos;
        self
    }

    /// Apply one block as the fleet's single applier: take the shared apply
    /// lock (if a leadership coordinator is attached) for the whole
    /// [`Self::accept_block`], so it cannot run concurrently with another
    /// driver's apply on the shared stores. The production hot paths
    /// ([`Self::drain_pool`] and the near-tip single-block path) take the same
    /// lock at their own (batch / block) granularity; this entry is the
    /// single-block equivalent used off the pool path.
    pub fn accept_block_synced(&mut self, block: &Block, prev_id: Option<BlockId>) -> AcceptOutcome {
        let lead = self.leadership.clone();
        let _apply_guard = lead.as_ref().map(|l| l.lock_apply());
        self.accept_block(block, prev_id)
    }

    /// Attach a shared, continuously-grown discovery pool. ROTATION
    /// drivers merge newly-discovered peers from it each loop iteration so
    /// the dial set stays fresh over long runs. Pinned (configured) drivers
    /// leave this unset and keep their fixed `config.peers`.
    pub fn with_dynamic_pool(mut self, pool: Arc<std::sync::Mutex<Vec<String>>>) -> Self {
        self.dynamic_pool = Some(pool);
        self
    }

    /// Attach the shared multi-peer [`SyncFetchPool`]. All drivers in a node
    /// share one pool; together they fetch the backlog cooperatively while
    /// the single leader applies in order.
    pub fn with_fetch_pool(mut self, pool: Arc<SyncFetchPool>) -> Self {
        self.fetch_pool = Some(pool);
        self
    }

    /// Enable pipelined block apply for this driver's drain batches
    /// (`vm.pipelined_apply`). Effective only on the undo + checkpoint
    /// commit path. Callers must NOT
    /// enable this on a node whose SR runtime applies blocks to the same
    /// state concurrently — the runtime gates on `[witness]` being unset.
    pub fn with_pipelined_apply(mut self) -> Self {
        self.pipelined_apply = true;
        self
    }

    /// The state view `accept_block` must read through: the pipeline's
    /// overlay view when pipelining is active (so the executed head /
    /// block-signer / solidified-gate reads see a block whose commit is
    /// still in flight), the base stores otherwise. With no block in
    /// flight the two are identical — the overlay is empty.
    fn exec_state_view(&self) -> &StateBackends {
        match &self.pipeline {
            Some(p) => p.view(),
            None => &self.state,
        }
    }

    /// Open the pipelining window for a drain batch. Builds the
    /// [`tron_executor::ApplyPipeline`] on first use; standby drivers
    /// that never lead never pay for it. No-op unless `pipelined_apply`
    /// is set and this driver runs the undo + checkpoint path.
    fn open_pipeline(&mut self) {
        if !self.pipelined_apply {
            return;
        }
        if self.pipeline.is_none() {
            if let (Some(undo), Some(cp)) = (self.undo_store.clone(), self.checkpoint.clone()) {
                self.pipeline =
                    Some(tron_executor::ApplyPipeline::new(&self.state, undo, cp));
            }
        }
        if self.pipeline.is_some() {
            self.pipeline_open = true;
        }
    }

    /// Close the pipelining window: join any in-flight commit so that
    /// everything outside the drain batch (watchdogs, locators, RPC,
    /// leadership transfer, the at-tip apply path) observes fully
    /// committed base state.
    fn close_pipeline(&mut self) {
        self.pipeline_open = false;
        self.flush_pipeline();
    }

    /// `work` as one drain batch. For tests of the pipeline.
    pub fn in_batch_for_test<T>(&mut self, work: impl FnOnce(&mut Self) -> T) -> T {
        self.open_pipeline();
        let done = work(self);
        self.close_pipeline();
        done
    }

    /// Join any in-flight pipelined commit and tell of its block. On failure
    /// nobody is told, and the pipeline is torn down for good — the block's state writes repair from its
    /// fsync'd checkpoint manifest on the next startup, and
    /// no block is taken until then, as after a classic-path commit error.
    fn flush_pipeline(&mut self) {
        let Some(p) = self.pipeline.as_mut() else {
            return;
        };
        let flushed = p.flush();
        if flushed.is_ok() {
            self.publish_committed();
        }
        self.unpublished = None;
        if let Err(e) = flushed {
            error!(
                error = %e,
                "pipelined block commit failed; disabling pipelined apply on this driver \
                 (state repairs from the retained checkpoint manifest on restart)"
            );
            self.pipeline = None;
            self.pipeline_open = false;
            self.halt.set(&e.to_string());
        }
    }

    /// Whether this driver may act as the active syncer right now —
    /// claiming or retaining leadership if it can. With no coordinator
    /// attached, always `true`.
    ///
    /// When `preempt` is set (this driver's peer is current and the incumbent
    /// is following the tip late — see [`Self::should_preempt_leader`]), it may
    /// also take an occupied slot from a lagging leader, rate-limited by
    /// [`PREEMPT_COOLDOWN`].
    ///
    /// `proven` — the peer has listed or advertised a block above our head.
    /// A free slot goes to any eligible peer (someone has to ask first); a
    /// slot held by a stalled leader goes only to a proven one, so a stall
    /// is not handed from one peer with nothing to give to the next.
    ///
    /// `announced_ahead` — the peer's Hello put its head above ours. That
    /// alone takes the slot only from a leader whose own peer has said it
    /// has nothing after our head ([`SyncLeadership::claim_from_exhausted`]):
    /// otherwise two nodes that restart together, equally behind, hold each
    /// other as the source while a peer that is ahead stays unasked.
    fn is_active_syncer(
        &self,
        peer: &str,
        eligible: bool,
        proven: bool,
        preempt: bool,
        announced_ahead: bool,
    ) -> bool {
        match &self.leadership {
            Some(l) => {
                (preempt && l.try_preempt(peer, PREEMPT_COOLDOWN))
                    || (eligible
                        && announced_ahead
                        && l.claim_from_exhausted(peer, EXHAUSTED_LEADER_GRACE, PREEMPT_COOLDOWN))
                    || l.claim_or_check(
                        peer,
                        LEADERSHIP_STALE,
                        may_claim_leadership(eligible, proven, l.is_led()),
                    )
            }
            None => true,
        }
    }

    /// Whether this driver should preempt the current leader because it is
    /// following the tip late. True only when (1) we are tip-following — our
    /// head is within [`NEAR_TIP_WINDOW`] of the network tip, never during bulk
    /// sync; (2) the leader is lagging — our head trails the network tip by more
    /// than [`LEADER_LAG_BLOCKS`]; and (3) THIS peer is current — it has
    /// advertised a block within [`TIP_CURRENCY_SLACK`] of the network tip, so
    /// it is a strictly better tip source. `my_peer_tip` is the highest block
    /// this peer has advertised.
    fn should_preempt_leader(&self, my_peer_tip: i64) -> bool {
        let Some(l) = &self.leadership else {
            return false;
        };
        let net_tip = l.network_tip();
        if net_tip <= 0 {
            return false;
        }
        let Some(our_head) = self.height_now() else { return false };
        let near_tip = our_head >= net_tip - NEAR_TIP_WINDOW;
        let lagging = our_head < net_tip - LEADER_LAG_BLOCKS;
        let peer_current = my_peer_tip >= net_tip - TIP_CURRENCY_SLACK;
        near_tip && lagging && peer_current
    }

    /// Record that the active syncer applied a block, resetting the
    /// leadership staleness timer. No-op without a coordinator.
    fn note_sync_progress(&self, peer: &str) {
        if let Some(l) = &self.leadership {
            l.note_progress(peer);
        }
    }

    /// Apply one already-decoded block on the leader's chain and handle every
    /// `AcceptOutcome` exactly as the single-peer frame path does, updating
    /// `prev_id` / `last_block_ts` in place. `raw` is the original wire bytes
    /// (for txTrieRoot validation). Shared by the single-peer Block handler
    /// and the multi-peer pool drain so both apply identically.
    fn apply_block(
        &mut self,
        block: &Block,
        raw: Bytes,
        block_num: i64,
        peer: &str,
        prev_id: &mut Option<BlockId>,
        last_block_ts: &mut i64,
    ) -> BlockDisposition {
        // It is not tried, and the pause does not begin anew: else blocks that keep coming would
        // put off the next try for ever.
        if self.halt.pauses() {
            return BlockDisposition::StorageFailed("a store has failed a moment ago".into());
        }
        self.pending_raw_block = Some(raw);
        // Full per-block apply time (accept_block = txTrieRoot validate + khaos
        // fork-tree + execute + commit + events + mempool drop + solidified). The
        // executor's [apply] line only covers exec+commit+undo INSIDE execute; the
        // difference here is the per-block overhead. `accept_total × blk/s ≈ 1.0`
        // ⇒ leader is ~always applying ⇒ apply-bound (not fetch-bound).
        let accept_t0 = node_apply_timing::enabled().then(std::time::Instant::now);
        let outcome = self.accept_block(block, *prev_id);
        if let Some(t0) = accept_t0 {
            node_apply_timing::record(t0.elapsed().as_micros() as u64);
        }
        let disposition = BlockDisposition::of(&outcome);
        // A store that failed is told of by `accept_block_inner`, where also the blocks come by
        // that waited here.
        if let BlockDisposition::Failed(reason) = &disposition {
            report_block_not_applied(block_num, reason);
        }
        match outcome {
            AcceptOutcome::Accepted(id) => {
                *prev_id = Some(id);
                *last_block_ts = block
                    .block_header
                    .as_ref()
                    .and_then(|h| h.raw_data.as_ref())
                    .map(|r| r.timestamp)
                    .unwrap_or(*last_block_ts);
                // Reset the leadership staleness timer — we're making
                // progress, so no standby should preempt.
                self.note_sync_progress(peer);
                // Human-readable, time-throttled progress line.
                self.log_sync_progress(block, block_num, peer);
                // This peer just applied a canonical block — clear any
                // fork-strike count and avoid-cooldown so we keep leading with
                // it (a peer that served one fork then recovered isn't punished).
                if self.fork_reject_strikes.remove(peer).is_some() {
                    if let Some(ps) = &self.peer_state {
                        ps.mark_useful(peer);
                    }
                }
            }
            AcceptOutcome::RejectedValidation(reason) => {
                self.stats.blocks_rejected_validation += 1;
                if let Some(m) = &self.metrics {
                    m.inc_blocks_rejected_validation();
                }
                // Tip-fork churn (self-recovering) at debug; genuine failures
                // (bad sig/tx_trie/number/ref_block) at warn.
                let is_tip_fork_churn = reason.contains("parent link")
                    || reason.contains("unlinked block")
                    || reason.contains("outside the 65,536-block window");
                if is_tip_fork_churn {
                    debug!(
                        block = block_num,
                        reason = reason.as_str(),
                        "block rejected: tip-fork churn (self-recovering)"
                    );
                } else {
                    warn!(
                        block = block_num,
                        reason = reason.as_str(),
                        "block rejected: validation"
                    );
                }
                // A peer feeding fork blocks (`WrongWitness`) at our apply head
                // keeps the leader churning until the 45s stall watchdog fires.
                // Strike the serving peer; once it crosses the threshold, cool
                // it down so rotation moves leadership to a canonical-serving
                // peer in seconds. Out-of-order rejects (`is_tip_fork_churn`)
                // never strike — they're not the peer's fault.
                if reason.contains("WrongWitness")
                    && record_fork_strike(&mut self.fork_reject_strikes, peer)
                {
                    if let Some(ps) = &self.peer_state {
                        ps.mark_avoid(peer, FORK_PEER_COOLDOWN_MS);
                    }
                    info!(
                        peer = peer,
                        "peer fed fork blocks at the head; cooling it down so leadership rotates to a canonical peer"
                    );
                }
            }
            // Told already, and not of this block.
            AcceptOutcome::StorageFailed(_) if self.halt.last_block_is_unknown() => {}
            AcceptOutcome::StorageFailed(reason) => {
                error!(block = block_num, reason = reason.as_str(), "block not applied: a store failed");
            }
            AcceptOutcome::RejectedExecution(reason) => {
                self.stats.blocks_rejected_execution += 1;
                if let Some(m) = &self.metrics {
                    m.inc_blocks_rejected_execution();
                }
                // A valid, signed, well-formed block we couldn't reproduce the
                // canonical result for (state-root / contractRet mismatch, or an
                // execution error) is a genuine consensus divergence — log at
                // ERROR so it stands out, like the contractRet tripwire.
                error!(
                    block = block_num,
                    reason = reason.as_str(),
                    "block rejected: execution divergence"
                );
            }
            AcceptOutcome::AlreadyKnown(_id) => {
                debug!(block = block_num, "block already in fork tree, skipped");
                if let Some(m) = &self.metrics {
                    m.inc_blocks_already_known();
                }
            }
            AcceptOutcome::SideFork(id) => {
                info!(
                    block = block_num,
                    hash = %hex::encode(&id.as_bytes()[..8]),
                    "block on side fork; fork tree updated, state unchanged"
                );
                if let Some(m) = &self.metrics {
                    m.inc_blocks_side_fork();
                }
            }
            AcceptOutcome::ReorgRequired(id, new_head_num) => {
                warn!(
                    block = block_num,
                    hash = %hex::encode(&id.as_bytes()[..8]),
                    new_head_num,
                    "REORG REQUIRED but no undo store attached; \
                     cannot roll back state, head is stale"
                );
                if let Some(m) = &self.metrics {
                    m.inc_reorgs_required();
                }
            }
            AcceptOutcome::RejectedSolidifiedDiverged(id) => {
                warn!(
                    block = block_num,
                    hash = %hex::encode(&id.as_bytes()[..8]),
                    "rejected head promotion: fork diverges from solidified"
                );
                if let Some(m) = &self.metrics {
                    m.inc_blocks_rejected_solidified_diverged();
                }
            }
        }
        disposition
    }

    /// Whether `block`'s parent is linked in the fork tree, i.e. whether
    /// accepting it now could do anything but reject it as unlinked.
    fn parent_in_fork_tree(&self, block: &Block) -> bool {
        block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .and_then(|r| <[u8; 32]>::try_from(r.parent_hash.as_slice()).ok())
            .is_some_and(|p| self.khaos.contains_in_linked(&BlockId::from_raw(p)))
    }

    /// Hand every stashed-but-unapplied orphan back to the shared fetch pool.
    /// The stash is per driver, and only the leader drains it; a driver that
    /// stops leading (displaced, or its connection ended) would otherwise
    /// keep bodies the pool has already forgotten. Returns how many moved.
    fn return_orphans_to_pool(&mut self) -> usize {
        let Some(pool) = self.fetch_pool.clone() else {
            return 0;
        };
        let mut returned = 0usize;
        while let Some((block, raw)) = self.ready_orphans.pop_front() {
            let Ok(id) = block_id_from_block(&block) else {
                continue;
            };
            let num = id.num() as i64;
            if self.already_have_canonical(num, id.as_bytes()) {
                continue;
            }
            let bytes = raw.unwrap_or_else(|| tron_types::wire::encode_block(&block));
            pool.restore_ready(num, *id.as_bytes(), bytes);
            returned += 1;
        }
        if returned > 0 {
            info!(
                returned,
                head = self.head_number(),
                "returned unapplied stashed blocks to the fetch pool for the next leader"
            );
        }
        returned
    }

    /// Apply one block from an offline source (no p2p), driving the exact
    /// same `apply_block` path the live single-peer loop uses: txTrieRoot
    /// validate against the original wire bytes, fork-tree push, execute,
    /// commit, head advance, and full `AcceptOutcome` handling/logging.
    ///
    /// `raw` is the block's canonical protobuf wire bytes (the same
    /// `Block.toByteArray()` java's `getBlockByNum` returns), so the
    /// raw-bytes txTrieRoot check is exact. `prev_id` / `last_block_ts`
    /// are the offline caller's per-stream cursors, updated in place on a
    /// clean extension. Returns the driver's `blocks_applied` counter so
    /// the caller can tell whether this block extended the head. Used by
    /// the `replay-blocks` subcommand; not on the live path.
    pub fn replay_apply_block(
        &mut self,
        block: &Block,
        raw: Bytes,
        block_num: i64,
        prev_id: &mut Option<BlockId>,
        last_block_ts: &mut i64,
    ) -> usize {
        self.apply_block(block, raw, block_num, "offline-replay", prev_id, last_block_ts);
        self.stats.blocks_applied
    }

    /// Drain the multi-peer fetch pool: while the next block the leader needs
    /// (`expected` front) has been delivered by some worker, apply it in chain
    /// order. Stops at the first gap (not yet fetched). Returns how many it
    /// applied. Leader-only.
    /// Max blocks applied per `drain_pool` call. Block apply is CPU-bound
    /// (~tens of ms each), so an unbounded drain of a large ready backlog would
    /// block the driver's event loop for tens of seconds — long enough to starve
    /// the keepalive ping/pong (so the peer drops us) and the standby leadership
    /// re-check (so failover stalls). Bounding the batch returns control to the
    /// loop regularly; the remainder drains on the next 150ms tick / frame. At a
    /// real ~10 blk/s this cap is far above one tick's worth, so it costs no
    /// throughput.
    const MAX_DRAIN_PER_CALL: usize = 64;

    /// Wall-clock bound on one `drain_pool` batch. The block cap above assumes
    /// ~10 blk/s; on a slower machine or during heavy blocks 64 blocks take
    /// 20-60 s, longer than a peer waits for our pong (~20 s). The peer then
    /// drops us with PING_TIMEOUT after every batch and sync crawls at one
    /// batch per leadership handover (mainnet catch-up on a 2.1 GHz VPS:
    /// exactly 64 blocks a minute). Ending the batch after a few seconds keeps
    /// the keepalive served whatever the apply speed.
    const MAX_DRAIN_TIME: Duration = Duration::from_secs(4);

    /// How many times a head-of-line block that failed to apply is fetched
    /// again (each time from a connection that has not served it yet).
    const MAX_REFETCH_ATTEMPTS: u8 = 3;

    /// Apply what the pool has, in the order of `expected`. Returns how many blocks the chain has gained, which is
    /// progress and tells that the connection is alive. A block that was refused, is known already or lies beside
    /// the chain is none: it may come again and again. Whether anything is left is not told by it: the caller's
    /// timer looks at what waits.
    fn drain_pool(
        &mut self,
        pool: &SyncFetchPool,
        expected: &mut std::collections::VecDeque<[u8; 32]>,
        peer: &str,
        prev_id: &mut Option<BlockId>,
        last_block_ts: &mut i64,
    ) -> usize {
        // Block apply is synchronous CPU + RocksDB work that can run for
        // tens of ms per block (a full drain batch is up to
        // `MAX_DRAIN_PER_CALL`). Running it directly on the async worker
        // would pin that worker for the whole batch and starve the
        // co-located RPC servers' accept loop — clients then see empty
        // bodies under a tight timeout. Offload the batch with
        // `block_in_place` so the runtime hands this worker's other tasks
        // to a sibling for the duration (no-op off the multi-threaded
        // runtime; see `tron_rpc::blocking`).
        tron_rpc::blocking::run_in_place(|| {
            // Fleet single-applier lock, held across the WHOLE batch —
            // `open_pipeline` → apply loop → `close_pipeline` flush. Held that
            // wide on purpose: with `vm.pipelined_apply` a block's commit runs
            // on a background committer that outlives the `accept_block` call,
            // so a per-block lock would let a standby start mutating while this
            // batch's last commit was still in flight. Holding it across the
            // flush guarantees the background committer is joined before any
            // other driver can mutate. Uncontended in steady state (only the
            // leader drains); a standby contends only during a handoff and then
            // finds the work already applied (`AlreadyKnown`). Skipped without
            // a leadership coordinator (single-peer / tests) — no fleet to
            // serialise against. `lead` is a local Arc clone so the guard does
            // not borrow `self`, leaving `&mut self` free below.
            let lead = self.leadership.clone();
            let _apply_guard = lead.as_ref().map(|l| l.lock_apply());
            if self.halt.is_set() || self.halt.pauses() {
                return 0;
            }
            // Open the pipelining window for this batch: blocks applied below
            // overlap their commit + undo I/O with the next block's execution
            // (`vm.pipelined_apply`). The window closes with a flush before
            // returning, so everything outside this loop — watchdogs,
            // leadership transfer, locator building, the at-tip apply path —
            // observes fully committed base state.
            self.open_pipeline();
            let batch_started = Instant::now();
            // A stashed chain left over from an earlier accept goes first: it
            // is the direct continuation of the head, and the pool's own next
            // block cannot link before it.
            let before = self.stats.blocks_applied;
            // What was tried counts for this batch, and only what the chain has gained for the caller.
            let mut applied = self.refeed_ready_orphans_if_any();
            while applied < Self::MAX_DRAIN_PER_CALL {
                // A queued confirmed read ends the batch early: the window
                // closes below and the reader gets the lock before the next
                // batch, instead of waiting out up to 64 blocks.
                if applied > 0 && lead.as_ref().is_some_and(|l| l.readers_waiting()) {
                    break;
                }
                if applied > 0 && batch_started.elapsed() >= Self::MAX_DRAIN_TIME {
                    break;
                }
                let Some(front) = expected.front().copied() else {
                    break;
                };
                // A queue entry for a block that is already on our chain (it
                // was applied from the orphan stash, or by a previous leader)
                // is finished business. Left at the front it stalls the
                // drain until the id happens to be fetched again.
                let front_num = BlockId::from_raw(front).num() as i64;
                let head_now = match self.try_head_number() {
                    Ok(head) => head,
                    // The block stays in the pool and in the queue.
                    Err(e) => {
                        self.head_not_read(front_num, &e);
                        break;
                    }
                };
                if front_num <= head_now && self.already_have_canonical(front_num, &front) {
                    pool.discard(&front);
                    expected.pop_front();
                    continue;
                }
                // Apply from a copy; the pool keeps the body until the
                // outcome is known, so nothing that interrupts this batch can
                // leave the fleet without its next block.
                let Some(raw) = pool.peek_ready(&front) else {
                    break;
                };
                let raw = Bytes::from(raw);
                let block = match tron_types::wire::read_block(&raw) {
                    Ok(b) => b,
                    Err(e) => {
                        warn!(error = %e, "decode pooled Block");
                        pool.take_ready(&front);
                        expected.pop_front();
                        continue;
                    }
                };
                let block_num = block
                    .block_header
                    .as_ref()
                    .and_then(|h| h.raw_data.as_ref())
                    .map(|r| r.number)
                    .unwrap_or(-1);
                // Not applicable yet: it is beyond the next height and its
                // parent is not in the fork tree. Applying it now could only
                // reject it as unlinked and throw the body away — a queue
                // that starts above a gap burned its whole window that way
                // and left a hole for the head to stall at later. Keep it
                // pooled; bring any lower entry to the front and stop.
                if block_num > head_now + 1 && !self.parent_in_fork_tree(&block) {
                    let lowest = expected
                        .iter()
                        .map(|id| BlockId::from_raw(*id).num() as i64)
                        .min()
                        .unwrap_or(front_num);
                    if lowest < front_num {
                        expected
                            .make_contiguous()
                            .sort_by_key(|id| BlockId::from_raw(*id).num() as i64);
                        continue;
                    }
                    break;
                }
                let head_before = head_now;
                let disposition =
                    self.apply_block(&block, raw, block_num, peer, prev_id, last_block_ts);
                // The body is good and stays: it is tried again on the next tick.
                if matches!(disposition, BlockDisposition::StorageFailed(_)) {
                    break;
                }
                // Outcome known: only now does the body leave the pool.
                pool.take_ready(&front);
                expected.pop_front();
                applied += 1;
                match disposition {
                    BlockDisposition::Applied
                    | BlockDisposition::Known
                    | BlockDisposition::StorageFailed(_) => {}
                    BlockDisposition::Churn(reason) => {
                        // Not an error, but it decides whether the head moves.
                        info!(
                            block = block_num,
                            head = head_before,
                            reason = reason.as_str(),
                            "pooled block not applied"
                        );
                    }
                    BlockDisposition::Failed(reason) => {
                        // This copy is no good and the pool has dropped it.
                        // If it is the direct continuation of our head
                        // nothing else can move the chain, so ask a
                        // connection that has not fetched it yet for a fresh
                        // copy — a bounded number of times, so a block that
                        // is genuinely bad cannot hold the queue forever.
                        // If that cannot be read the block is fetched again: it may be the one we need.
                        let head_after = self.try_head_number();
                        if let Err(e) = &head_after {
                            self.head_not_read(block_num, e);
                        }
                        let head_unmoved = head_after.as_ref().map_or(true, |head| *head == head_before);
                        let attempts = self.refetch_attempts.entry(front).or_insert(0);
                        let refetch = block_num == head_before + 1
                            && head_unmoved
                            && *attempts < Self::MAX_REFETCH_ATTEMPTS;
                        if refetch {
                            *attempts += 1;
                        }
                        warn!(
                            block = block_num,
                            head = head_before,
                            reason = reason.as_str(),
                            refetch,
                            "pooled block failed to apply"
                        );
                        if refetch {
                            pool.requeue_want(block_num, front);
                            expected.push_front(front);
                        }
                        if refetch || head_after.is_err() {
                            break;
                        }
                    }
                }
            }
            if self.refetch_attempts.len() > 64 {
                self.refetch_attempts.clear();
            }
            // With it the last block is committed and counted.
            self.close_pipeline();
            self.stats.blocks_applied - before
        })
    }

    /// Whether block `num` can be applied is not known, for the height of the last block cannot be read.
    fn head_not_read(&self, num: i64, why: &tron_chainbase::StoreError) {
        let under_commit = self.unpublished.as_ref().map(|(kb, _)| kb.num);
        self.halt.store_failed(num, &format!("the height of the last block: {why}"), under_commit);
    }

    /// Emit a human-readable sync-progress line for a freshly-applied block.
    ///
    /// Answers the three questions an operator actually has while watching a
    /// sync: *what is the node doing* (syncing vs. following the tip), *how
    /// fast are blocks coming in* (blk/s), and *what time are these blocks
    /// from* (the block's UTC wall-clock + how far behind real time). It's
    /// time-throttled — a count gate floods during catch-up and goes silent
    /// at the tip — and logs the catch-up→tip transition once.
    ///
    /// `progress_log_interval == 0` disables it entirely.
    /// Follow-tip live-view line. Emitted for each streamed block in
    /// `--follow-tip` mode (never applied — purely a display). Friendly,
    /// colorless (the global tracing layer adds level color on a TTY), and
    /// throttled only when `progress_log_interval > 1` so the demo sees every
    /// block by default. Models the wording the `try.sh` demo narrates.
    fn log_follow_tip_block(&mut self, block: &Block, block_num: i64, tx_count: usize, peer: &str) {
        use std::time::{SystemTime, UNIX_EPOCH};
        // `progress_log_interval == 0` means "silent"; any value `n` logs
        // every n-th streamed block (default 100 in normal config, but the
        // try.sh demo sets it to 1 so every block shows).
        let interval = self.config.progress_log_interval;
        if interval == 0 {
            return;
        }
        if interval > 1 && self.stats.blocks_applied % interval != 0 {
            return;
        }
        let block_ts = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .map(|r| r.timestamp)
            .unwrap_or(0);
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let age_ms = (now_ms - block_ts).max(0);
        let height = logfmt::commas(block_num);
        let when = logfmt::block_time(block_ts, now_ms);
        // One block produced every ~3s; an age under ~2 cadences is "live".
        if age_ms <= 6_000 {
            info!("block #{height} · {when} · {tx_count} txs · live tip · via {peer}");
        } else {
            info!(
                "block #{height} · {when} · {tx_count} txs · {} behind · via {peer}",
                logfmt::duration_ms(age_ms)
            );
        }
    }

    fn log_sync_progress(&mut self, block: &Block, block_num: i64, peer: &str) {
        use std::time::{SystemTime, UNIX_EPOCH};
        // Called once per applied block: the chain moved, whoever fed it.
        if let Some(reg) = &self.peer_registry {
            reg.note_block(crate::node_statistics::unix_now_ms());
        }
        if self.config.progress_log_interval == 0 {
            return;
        }

        let block_ts = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .map(|r| r.timestamp)
            .unwrap_or(0);
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let behind_ms = (now_ms - block_ts).max(0);
        // Within ~90s of real time (a few block intervals) counts as "at the
        // tip" — past that we're catching up.
        const TIP_MS: i64 = 90_000;
        let is_tip = behind_ms <= TIP_MS;

        // Transition lines fire once, regardless of the throttle.
        if is_tip && !self.at_tip {
            info!(
                "🎉 tip reached at #{} ({}) — following the head",
                logfmt::commas(block_num),
                logfmt::block_time(block_ts, now_ms),
            );
            self.at_tip = true;
        } else if !is_tip && self.at_tip {
            info!(
                "fell behind the tip at #{} — re-syncing ({} behind)",
                logfmt::commas(block_num),
                logfmt::duration_ms(behind_ms),
            );
            self.at_tip = false;
        }

        // Recurring progress line, COUNT-gated (deterministic, not wall-clock):
        // during catch-up bulk sync flies by, so log every `progress_log_interval`
        // blocks (100 by config); at the tip we apply ~one block per 3s, so log
        // every 10 (a steady ~30s heartbeat) — but never sparser than the catch-up
        // interval if that's set tighter.
        let interval = if is_tip {
            self.config.progress_log_interval.min(10).max(1)
        } else {
            self.config.progress_log_interval.max(1)
        };
        if self.stats.blocks_applied % interval != 0 {
            return;
        }
        let now = Instant::now();
        let rate = match self.last_progress_log {
            Some((last, prev_blocks)) => {
                let secs = now.duration_since(last).as_secs_f64();
                if secs > 0.0 {
                    self.stats.blocks_applied.saturating_sub(prev_blocks) as f64 / secs
                } else {
                    0.0
                }
            }
            None => 0.0,
        };

        let height = logfmt::commas(block_num);
        let when = logfmt::block_time(block_ts, now_ms);
        let behind = logfmt::duration_ms(behind_ms);
        let mut line = if is_tip {
            // A fully caught-up node still trails the newest block's TIMESTAMP by
            // up to ~one 3s production cadence plus propagation — block age
            // oscillates ~1-6s even when we hold every block as it arrives. That
            // isn't "behind" in any meaningful sense, and surfacing it reads as a
            // problem when it's just normal cadence. So within ~2 block intervals
            // we show a clean "at tip" with no age; only past that (a real,
            // growing lag at the tip) do we surface "(N behind)".
            const TIP_CURRENT_MS: i64 = 6_000;
            if behind_ms <= TIP_CURRENT_MS {
                format!("at tip #{height} · {when} · via {peer}")
            } else {
                format!("at tip #{height} · {when} ({behind} behind) · via {peer}")
            }
        } else {
            // Full-sync ETA. TRON produces a block every ~3s, so each block we
            // apply closes 3s of chain-time while real time advances 1s — the
            // gap shrinks at `rate*3 - 1` chain-seconds per wall-second. Only
            // shown once we have a usable rate (>1 blk/s) and are actually
            // gaining; it tracks the recent rate so it firms up as sync settles.
            const TRON_BLOCK_SECS: f64 = 3.0;
            let eta = if rate >= 1.0 {
                let closing = rate * TRON_BLOCK_SECS - 1.0;
                let eta_ms = (behind_ms as f64 / closing) as i64;
                format!(" · ETA {}", logfmt::duration_ms(eta_ms))
            } else {
                String::new()
            };
            format!(
                "syncing #{height} · {when} ({behind} behind) · {rate:.0} blk/s{eta} · via {peer}"
            )
        };
        let vr = self.stats.blocks_rejected_validation;
        let er = self.stats.blocks_rejected_execution;
        if vr > 0 || er > 0 {
            line.push_str(&format!(" · {vr} val-rej {er} exec-rej"));
        }
        // Multi-peer fetch fan-out, logged as `pool want/inflight/ready f=fetchers`.
        // `f` (fetchers) is the decisive number: if it stays at 1 while many peers
        // are connected, the worker pool isn't claiming (fetch-bound on one peer);
        // if it's high but blk/s is low, the pool is feeding the leader fine and
        // we're apply-bound.
        if !is_tip {
            if let Some(pool) = &self.fetch_pool {
                let (want, inflight, ready, fetchers) = pool.fanout_stats();
                line.push_str(&format!(
                    " · pool {want}/{inflight}/{ready} f={fetchers}"
                ));
            }
        }
        info!("{line}");
        self.last_progress_log = Some((now, self.stats.blocks_applied));
    }

    /// Free the leadership slot if this driver's `peer` holds it (called
    /// when the connection drops). No-op without a coordinator.
    fn release_leadership(&self, peer: &str) {
        if let Some(l) = &self.leadership {
            l.release(peer);
        }
    }

    /// Attach a WebSocket pubsub broker. With this set, every
    /// successful block-apply pushes a `newHeads` + per-log
    /// notification to subscribers.
    pub fn with_pubsub(mut self, broker: Arc<tron_rpc::PubSubBroker>) -> Self {
        self.pubsub = Some(broker);
        self
    }

    /// Attach the address-history index hook. With this set, every
    /// successful block-apply persists the block's transaction-info
    /// and wakes the index follower (see `crate::index_hook`).
    pub fn with_index_hook(mut self, hook: Arc<crate::index_hook::IndexHook>) -> Self {
        self.index_hook = Some(hook);
        self
    }

    /// Enable per-tx `ref_block_bytes` / `ref_block_hash` validation
    /// during `accept_block`. Production callers should always set
    /// this; the daemon's runtime wires it in. The opt-in is
    /// deliberate so that the many tron-node integration tests that
    /// construct synthetic blocks against a fresh, empty
    /// `BlockIndexStore` don't have their txs mass-rejected — those
    /// tests exercise the sync driver's orchestration, not the
    /// per-tx replay gate.
    pub fn with_strict_ref_block_check(mut self) -> Self {
        self.strict_ref_block = true;
        self
    }

    /// Override the executor [`tron_executor::ExecConfig`] used at
    /// block-apply time. The runtime threads the parsed `vm.*` knobs
    /// through here so peer-relayed blocks honor `vm.saveInternalTx`
    /// etc. Defaults to java-tron parity (all off).
    pub fn with_exec_config(mut self, config: tron_executor::ExecConfig) -> Self {
        // Capture the master parallel-exec switch before the per-block gate
        // starts overwriting `exec_config.parallel_exec` each block.
        self.parallel_exec_enabled = config.parallel_exec;
        self.exec_config = config;
        // The sync driver always owns `txTrieRoot` validation (raw-bytes
        // check in `accept_block`), so keep the executor's decoded check off
        // regardless of what the runtime threads in — otherwise it would
        // spuriously reject blocks whose `ret` carries a non-sorted map.
        self.exec_config.verify_tx_trie = false;
        self
    }

    /// Attach a shared [`NodeStatisticsTable`]. Per-frame inbound
    /// activity bumps `touch`; peer exit records the disconnect reason
    /// via `record_local_disconnect`. The resilience scheduler reads
    /// from the same handle to decide eviction.
    pub fn with_node_statistics(
        mut self,
        table: crate::node_statistics::NodeStatisticsTable,
    ) -> Self {
        self.node_statistics = Some(table);
        self
    }

    /// Attach the shared peer registry. The driver registers its peer
    /// snapshot on handshake-success and unregisters on task exit so
    /// the [`ResilienceService`] can enumerate live peers.
    pub fn with_peer_registry(mut self, registry: crate::PeerRegistry) -> Self {
        self.peer_registry = Some(registry);
        self
    }

    /// Attach an eviction-signal sender. The driver subscribes per
    /// peer-pass; when the resilience scheduler sends a peer key,
    /// matching SyncDrivers exit cleanly via `PeerFailure`.
    pub fn with_eviction_signal(
        mut self,
        tx: tokio::sync::broadcast::Sender<String>,
    ) -> Self {
        self.eviction_tx = Some(tx);
        self
    }

    /// Attach the cross-rotation SR snapshot. After each block applies,
    /// any [`tron_executor::MaintenanceRotation`] surfaced on the
    /// report is folded into this snapshot so the shared PBFT runtime
    /// validates cross-rotation votes against the right SR list.
    pub fn with_sr_snapshot(
        mut self,
        snap: tron_consensus::SharedSrEpochSnapshot,
    ) -> Self {
        self.sr_snapshot = Some(snap);
        self
    }

    /// Attach an eventer bus. Every successful `accept_block` emits a
    /// block trigger + one transaction trigger per tx in the block.
    /// Without this builder call the emit path is a noop.
    pub fn with_event_bus(mut self, bus: EventBus) -> Self {
        self.event_bus = Some(bus);
        self
    }

    /// Attach the SR runtime's produced-blocks broadcast channel.
    /// While connected to a peer, every notice received here gets
    /// forwarded as a `MessageType::Block` frame, mirroring the
    /// outbound tx-broadcast path. Without this builder call, the SR
    /// runtime produces blocks but they're never propagated to
    /// peers — useful only for tests / standalone testnets.
    pub fn with_produced_blocks(
        mut self,
        tx: tokio::sync::broadcast::Sender<crate::sr_runtime::ProducedBlockNotice>,
    ) -> Self {
        self.produced_blocks_tx = Some(tx);
        self
    }

    /// Attach the PBFT runtime's channels. Inbound `PbftMsg` frames
    /// get pushed onto `channels.inbound`; outbound vote casts (sent
    /// by the runtime to `channels.outbound`) get forwarded to this
    /// peer as `PbftMsg` frames.
    pub fn with_pbft(mut self, channels: crate::pbft_runtime::PbftChannels) -> Self {
        self.pbft_channels = Some(channels);
        self
    }

    /// Attach a block-undo store. Without this, KhaosDb's
    /// `ReorgRequired` outcome is informational only — there's no undo
    /// log to roll back with. Production setups should always attach
    /// one; tests can omit it for the cheaper no-undo execute path.
    pub fn with_undo_store(mut self, undo: tron_chainbase::BlockUndoStore) -> Self {
        self.undo_store = Some(undo);
        self
    }

    /// Attach the shared process-wide inbound-bytes budget. Every
    /// driver and the inbound server should share the SAME budget so the
    /// cap is global across all connections.
    pub fn with_inbound_budget(mut self, budget: tron_net::InboundByteBudget) -> Self {
        self.inbound_budget = Some(budget);
        self
    }

    /// Set the IPv4 address named in our Hello endpoints
    /// (`p2p.advertise_host`). An address java-tron's `NetUtil.validIpV4`
    /// would refuse (`0.0.0.0`, a hostname) is ignored and the default
    /// kept — the peer would drop our Hello with `BAD_MESSAGE`.
    pub fn with_advertise_host(mut self, host: &str) -> Self {
        if tron_net::is_valid_advertise_ipv4(host) {
            self.advertise_host = host.to_string();
        }
        self
    }

    /// Attach a cross-store checkpoint. Only takes effect on the
    /// BlockSession path (i.e., when an undo store is attached).
    pub fn with_checkpoint(mut self, cp: tron_chainbase::CheckPointV2) -> Self {
        self.checkpoint = Some(cp);
        self
    }

    /// Attach a metrics sink. Each sync-side event (block accepted,
    /// rejected, peer failure, reconnect) bumps the corresponding
    /// Prometheus counter.
    pub fn with_metrics(mut self, metrics: Arc<tron_rpc::Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Attach the `--explore` live-dashboard sink. Streamed blocks are folded
    /// into the shared session stats (deduped across drivers) instead of being
    /// logged per-block.
    pub fn with_explore(mut self, explore: Arc<crate::explore::ExploreState>) -> Self {
        self.explore = Some(explore);
        self
    }

    /// Attach the transaction mempool. The sync loop subscribes to its
    /// broadcast channel and, while connected to a peer, advertises every
    /// newly-accepted tx by id in an `Inventory{type=TRX}` frame; the peer
    /// pulls the body via `FetchInvData`, which we answer with a
    /// `Trxs` (TransactionsMessage) batch — the only tx-response framing a
    /// java-tron peer routes (see `serve_tx_fetch_inv_data`).
    ///
    /// A peer may immediately reject our broadcast (with `Disconnect`
    /// or just by closing); we don't track per-peer acceptance — the
    /// goal is best-effort propagation. If the peer drops we'll
    /// reconnect via the usual rotation and the next-current-peer will
    /// receive the same tx if it's still pending at that time.
    pub fn with_mempool(mut self, mempool: Arc<TxMempool>) -> Self {
        self.mempool = Some(mempool);
        self
    }

    /// Attach a [`crate::peer_state::PeerState`] for cross-restart
    /// dial-recency tracking. Each dial attempt updates the
    /// peer-state; the runtime is expected to flush on shutdown.
    pub fn with_peer_state(mut self, state: crate::peer_state::PeerState) -> Self {
        self.peer_state = Some(state);
        self
    }

    /// Run the driver until shutdown or until `max_blocks` is reached.
    pub async fn run(&mut self, mut shutdown: broadcast::Receiver<()>) -> DriverStats {
        // Restore the block-store/head invariant first: drop any blocks
        // persisted-but-never-executed by a prior stall, so the
        // gap is re-fetched rather than skipped as already-held. Under the
        // fleet's apply lock: the producer or another driver may already be
        // applying a block, stored and indexed before the head moves to it.
        let lead = self.leadership.clone();
        let applying = lead.as_ref().map(|l| l.lock_apply());
        // After a commit that failed it is for the next start alone to say what of the
        // last block stays.
        if !self.halt.is_set() {
            self.reconcile_stores_to_head();
        }
        // Then advance the solidified pointer from already-applied on-disk
        // blocks before processing anything new. A node resumed at/near
        // `solid + WALK_HORIZON`
        // would otherwise deadlock — the head-promotion gate rejects the
        // next block before any apply could advance solidity.
        if !self.halt.is_set() {
            self.seed_solidified_from_disk();
        }
        drop(applying);

        if self.config.peers.is_empty() && self.dynamic_pool.is_none() {
            warn!("no peers configured; sync driver idle");
            return self.stats.clone();
        }

        // Working dial list. For pinned drivers this is just `config.peers`
        // (fixed). For rotation drivers it starts from `config.peers` (the
        // startup discovery snapshot) and GROWS as the shared `dynamic_pool`
        // feeder appends freshly-discovered peers — merged in at the top of
        // each loop iteration so a long-running node keeps a fresh dial set.
        let mut peers: Vec<String> = self.config.peers.clone();
        if let Some(dp) = &self.dynamic_pool {
            if let Ok(g) = dp.lock() {
                for p in g.iter() {
                    if !peers.contains(p) {
                        peers.push(p.clone());
                    }
                }
            }
        }
        let mut known: std::collections::HashSet<String> = peers.iter().cloned().collect();

        // Randomize peer dial order per-session. Two reasons:
        //  1. Without it, every restart hammers the same seed first —
        //     load-skewed and triggers `DUPLICATE_PEER` / `RECENT_DISCONNECT`
        //     on the same peer after a quick restart.
        //  2. On `PeerFailure` we hop to a *random* different peer
        //     instead of `+1 % len`, so a misbehaving peer in the
        //     middle of the list doesn't gate the whole pool.
        let mut rng = XorShift64::seed_from_clock();
        let mut shuffled: Vec<usize> = (0..peers.len()).collect();
        rng.shuffle(&mut shuffled);
        // Per-peer failure counter for exponential backoff (indexed by
        // original `peers` position, not by shuffle order).
        let mut peer_failures: Vec<u32> = vec![0; peers.len()];
        // Per-peer FETCH_FAIL count. When a peer responds to our
        // `SyncBlockChain` with a `ChainInventory` and then immediately
        // disconnects with `FETCH_FAIL (19)` on the subsequent
        // `FetchInvData`, they have inventory but pruned the bodies —
        // a modern validator that can't serve archive sync. After 2
        // such failures we mark them `archive_incapable` and exclude
        // them from rotation until *all* peers are excluded (at which
        // point we reset, since something fundamental is wrong).
        let mut fetch_fail_count: Vec<u32> = vec![0; peers.len()];
        let mut archive_incapable: Vec<bool> = vec![false; peers.len()];
        // Per-peer TIME_BANNED retry count. After 3 consecutive
        // TIME_BANNED rejections (with 90s waits between, so 4.5 min
        // of trying), the peer has us in something stronger than the
        // 60s `bannedNodes` cache — likely an operator anti-abuse
        // shelf. Stop hammering: shelve for 30 min so the deeper ban
        // can decay.
        let mut time_banned_strikes: Vec<u32> = vec![0; peers.len()];
        // Per-peer FORKED (reason 22) count. A peer that disconnects us with
        // FORKED while OUR head is canonical is on a divergent chain (a stale
        // tip or a genuinely bad fork) — it's the peer's problem, not a
        // protocol error on our side, so we must NOT grow the exponential
        // backoff for it (that wastes otherwise-fine peers). One-off → fixed
        // short cooldown + retry; repeated → it's persistently forked, demote
        // it from rotation like an archive-incapable peer.
        let mut forked_strikes: Vec<u32> = vec![0; peers.len()];
        // Configured peers already told of as having no use for each other's blocks.
        let mut history_gap_told = std::collections::HashSet::new();
        // Per-peer local cooldown (this driver's view; `peer_state` shares the
        // same signal fleet-wide when attached). A failed/banned/dead-end peer
        // is marked avoided for its backoff window and rotation HOPS instead
        // of the driver sleeping the window out — one bad peer must never
        // idle a whole rotation slot (90s per rate-limit, 30min per deep-ban).
        let mut avoid_until: Vec<Option<Instant>> = vec![None; peers.len()];
        let mut cursor = 0usize; // index into `shuffled`
        // Consecutive peers skipped this scan because they're in an
        // avoid-cooldown. Reset whenever we actually dial; capped at the pool
        // size so a fully-cooling-down pool still gets dialed (no idle deadlock).
        let mut avoid_skips = 0usize;
        // Consecutive peers skipped because another driver holds them.
        let mut claim_skips = 0usize;

        loop {
            // Check shutdown first so we exit promptly even mid-loop.
            if shutdown.try_recv().is_ok() {
                info!("shutdown observed; sync driver exiting");
                return self.stats.clone();
            }
            // Always-active discovery: pull any peers the shared feeder has
            // found since we last looked into our working set, extending the
            // per-peer state vectors + shuffle order in lockstep. Bounded in
            // practice (the Kad table is capped), so `peers` doesn't grow
            // without limit over a months-long run.
            if let Some(dp) = &self.dynamic_pool {
                if let Ok(g) = dp.lock() {
                    for p in g.iter() {
                        if known.insert(p.clone()) {
                            peers.push(p.clone());
                            peer_failures.push(0);
                            fetch_fail_count.push(0);
                            archive_incapable.push(false);
                            time_banned_strikes.push(0);
                            forked_strikes.push(0);
                            avoid_until.push(None);
                            shuffled.push(peers.len() - 1);
                        }
                    }
                }
            }
            // If we have no peers yet (rotation driver waiting for the
            // feeder), idle briefly rather than busy-spin or index-panic.
            if peers.is_empty() {
                tokio::select! {
                    _ = shutdown.recv() => return self.stats.clone(),
                    _ = tokio::time::sleep(std::time::Duration::from_secs(2)) => {}
                }
                continue;
            }
            if cursor >= shuffled.len() {
                cursor = 0;
            }
            let peer_idx = shuffled[cursor];
            let peer = peers[peer_idx].clone();
            // Skip peers in an avoid-cooldown (far behind us / recently
            // rejected / serving out a failure backoff) so rotation slots go
            // to viable fetch sources — UNLESS we've already skipped a full
            // pass (every peer cooling down), in which case dial anyway
            // rather than spin idle.
            let cooling = avoid_until[peer_idx]
                .map(|until| Instant::now() < until)
                .unwrap_or(false)
                || self
                    .peer_state
                    .as_ref()
                    .map(|ps| ps.should_avoid(&peer))
                    .unwrap_or(false);
            if avoid_skips < shuffled.len() && cooling {
                avoid_skips += 1;
                cursor = (cursor + 1) % shuffled.len();
                continue;
            }
            avoid_skips = 0;
            // One driver per peer. Another driver is already dialing or
            // connected to this one: a second connection would only take a
            // slot on both sides, and its end would drop the registry entry
            // of the live one. Move on; pace once a whole pass found nothing
            // free (a single-peer driver waits here for its peer).
            if let Some(reg) = &self.peer_registry {
                if !reg.try_claim(&peer) {
                    claim_skips += 1;
                    cursor = (cursor + 1) % shuffled.len();
                    if claim_skips >= shuffled.len() {
                        claim_skips = 0;
                        tokio::select! {
                            _ = shutdown.recv() => return self.stats.clone(),
                            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                        }
                    }
                    continue;
                }
            }
            claim_skips = 0;
            // Stamp the dial-recency tracker before we dial, so even
            // if we crash mid-attempt the next restart knows we tried
            // this peer recently.
            if let Some(ps) = &self.peer_state {
                ps.touch(&peer);
            }
            let outcome = tokio::select! {
                _ = shutdown.recv() => {
                    info!("shutdown observed (mid-peer); sync driver exiting");
                    // Clean up peer registry / stats on shutdown too —
                    // dropping a SyncDriver mid-handshake would leave
                    // stale entries otherwise.
                    if let Some(reg) = &self.peer_registry {
                        reg.release(&peer);
                    }
                    return self.stats.clone();
                }
                o = self.run_against_peer(&peer) => o,
            };
            // The pass is over, so this driver no longer leads: bodies it
            // still holds go back to the pool for whoever leads next.
            self.return_orphans_to_pool();
            // Drop the live registry entry and free the peer now — the
            // peer-pass is over either way. Stats table retains the
            // disconnect record (set just above PeerFailure / inside the
            // P2pDisconnect branch).
            if let Some(reg) = &self.peer_registry {
                reg.release(&peer);
            }
            match outcome {
                PeerOutcome::LocalFailure(reason) => {
                    self.release_leadership(&peer);
                    self.look_failed(&reason);
                    debug!(peer = peer.as_str(), reason = reason.as_str(), "a store of this node fails; the peer is dialled again");
                    tokio::select! {
                        _ = shutdown.recv() => return self.stats.clone(),
                        _ = tokio::time::sleep(self.halt.pause_left()) => {}
                    }
                }
                PeerOutcome::CaughtUp => {
                    peer_failures[peer_idx] = 0;
                    history_gap_told.remove(&peer);
                    tokio::select! {
                        _ = shutdown.recv() => return self.stats.clone(),
                        _ = tokio::time::sleep(self.config.tail_interval) => {}
                    }
                    // CaughtUp is the DEAD-END exit (we exhausted this peer
                    // while still behind the tip — the pass marked it
                    // avoided). With a pool to rotate over, hop instead of
                    // re-dialing the same laggard straight into the ~60s ban
                    // window its side starts on every disconnect. A sole-peer
                    // driver keeps re-dialing — that's the tail-follow.
                    if shuffled.len() > 1 {
                        avoid_until[peer_idx] = Some(
                            Instant::now()
                                + Duration::from_millis(crate::peer_state::AVOID_BEHIND_MS),
                        );
                        cursor =
                            pick_next_cursor(&mut rng, cursor, &shuffled, &archive_incapable);
                    }
                }
                PeerOutcome::CapReached => {
                    info!(applied = self.stats.blocks_applied, "max_blocks cap reached; exiting");
                    return self.stats.clone();
                }
                PeerOutcome::PeerFailure(reason) => {
                    self.stats.peer_failures += 1;
                    if let Some(m) = &self.metrics {
                        m.inc_peer_failures();
                    }
                    // The connection dropped — if we were the active
                    // syncer, free the leadership slot now so a standby
                    // takes over immediately instead of waiting out
                    // LEADERSHIP_STALE. (CaughtUp/CapReached retain it.)
                    self.release_leadership(&peer);
                    // Classify the failure into a NodeStatistics
                    // DisconnectReason for the resilience scheduler.
                    // The lossy "best effort" mapping below mirrors
                    // java-tron's NodeStatistics setter, where text
                    // disconnect reasons are coalesced into the wire
                    // enum on observation.
                    if let Some(stats) = &self.node_statistics {
                        let reason_code = if reason.contains("peer app-disconnected") {
                            crate::node_statistics::DisconnectReason::Unknown
                        } else if reason.contains("FETCH_FAIL") {
                            crate::node_statistics::DisconnectReason::FetchFail
                        } else if reason.contains("TIME_BANNED") {
                            crate::node_statistics::DisconnectReason::TimeBanned
                        } else if reason.contains("resilience") {
                            crate::node_statistics::DisconnectReason::RandomElimination
                        } else {
                            crate::node_statistics::DisconnectReason::BadProtocol
                        };
                        // Remote-initiated (peer told us to disconnect)
                        // vs local-initiated (we failed our side).
                        if reason.contains("peer app-disconnected") {
                            stats
                                .record_remote_disconnect(&peer, reason_code)
                                .await;
                        } else {
                            stats
                                .record_local_disconnect(&peer, reason_code)
                                .await;
                        }
                    }
                    // Distinguish "peer rejected us with a rate-limit
                    // code" (try another peer right away) from "real
                    // network failure" (back off this peer).
                    //
                    // tronprotocol/libp2p uses these codes when a peer
                    // is full / has us in a cooldown window / has too
                    // many connections from our IP, not when our message
                    // is structurally broken. Treat them the same as
                    // TOO_MANY_PEERS: skip to another peer with no
                    // per-peer backoff penalty.
                    //
                    // * BAD_PROTOCOL (1)              — also used as a
                    //   catch-all rate-limit on saturated public seeds.
                    // * DUPLICATE_PEER (3)            — recent reconnect.
                    // * RANDOM_ELIMINATION (5)        — peer hit
                    //   max-connections-per-IP and randomly dropped us.
                    // Match on the parenthesised enum name in the
                    // formatted HandshakeError::Libp2pDisconnected
                    // display: "peer refused libp2p handshake with
                    // code N (NAME)" — see crates/tron-net/src/peer.rs.
                    //
                    // These are the codes tronprotocol/libp2p uses for
                    // saturation / per-IP rate-limit rejections (not
                    // structurally bad messages). Per current mainnet
                    // `DisconnectCode.java`:
                    //   1 = TOO_MANY_PEERS
                    //   3 = TIME_BANNED   (recent-disconnect cooldown,
                    //                      ChannelManager bans IP for 60s)
                    //   4 = DUPLICATE_PEER (per-node-id dedup)
                    //   5 = MAX_CONNECTION_WITH_SAME_IP
                    //
                    // TIME_BANNED is special: the peer has put our IP
                    // in a `bannedNodes` cache with a 60s expiry (see
                    // `ChannelManager.notifyDisconnect`). Retrying
                    // within that window is just wasted dials.
                    //
                    // The other rate-limits (slot full, dup id) are NOT
                    // bans on arrival — but re-dialing inside that same
                    // ~60s reconnect window is exactly what *creates* a
                    // TIME_BANNED. With one single-peer driver per peer
                    // (~60 of them) and a 500ms backoff here, every
                    // driver assigned to a full peer re-dialed it twice a
                    // second and got the whole fleet banned — the
                    // "excessive issues connecting to peers" churn. So we
                    // back these off past the reconnect window too (a
                    // full public peer almost never frees a slot in under
                    // a minute anyway), which prevents the ban instead of
                    // serving it out afterwards.
                    let is_time_banned = reason.contains("(TIME_BANNED)");
                    let is_other_rate_limit = reason.contains("(TOO_MANY_PEERS)")
                        || reason.contains("(DUPLICATE_PEER)")
                        || reason.contains("(MAX_CONNECTION_WITH_SAME_IP)");
                    // FETCH_FAIL (app-disconnect reason 19): peer
                    // served us a ChainInventory but disconnected on
                    // the subsequent FetchInvData. They have inventory
                    // metadata but pruned the block bodies — a modern
                    // validator that can't serve archive sync. Count
                    // these; demote on the 2nd occurrence.
                    let is_fetch_fail = reason.contains("(FETCH_FAIL)");
                    if is_fetch_fail {
                        fetch_fail_count[peer_idx] =
                            fetch_fail_count[peer_idx].saturating_add(1);
                        if fetch_fail_count[peer_idx] >= 2 && !archive_incapable[peer_idx] {
                            archive_incapable[peer_idx] = true;
                            // Persist it so we skip this archive-incapable peer
                            // across restarts too, not just this process's pass.
                            if let Some(ps) = &self.peer_state {
                                ps.mark_avoid(&peer, crate::peer_state::AVOID_BEHIND_MS);
                            }
                            info!(
                                peer = peer.as_str(),
                                fetch_fails = fetch_fail_count[peer_idx],
                                "peer marked archive-incapable; excluding from rotation"
                            );
                        }
                    }
                    // A peer that rejected us before serving anything (bad
                    // protocol / version mismatch / "you're below me") is a poor
                    // fetch source — give it a reject-cooldown so rotation skips
                    // it while better peers exist, instead of re-dialing it into
                    // the same rejection.
                    let is_reject = reason.contains("(BAD_PROTOCOL)")
                        || reason.contains("(DIFFERENT_VERSION)")
                        || reason.contains("(BELOW_THAN_ME)");
                    if is_reject {
                        if let Some(ps) = &self.peer_state {
                            ps.mark_avoid(&peer, crate::peer_state::AVOID_REJECT_MS);
                        }
                    }
                    // FORKED (app-disconnect reason 22): the peer is on a chain
                    // that diverges from ours. Since our head tracks canonical
                    // (verified), this is the peer's stale/forked view, not our
                    // error — don't let it grow our exponential backoff. A peer
                    // that does it repeatedly is persistently forked; demote it
                    // from rotation (reusing the archive-incapable exclusion) so
                    // we stop dialing it.
                    let is_forked = reason.contains("(FORKED)");
                    if is_forked {
                        forked_strikes[peer_idx] = forked_strikes[peer_idx].saturating_add(1);
                        if forked_strikes[peer_idx] >= 2 && !archive_incapable[peer_idx] {
                            archive_incapable[peer_idx] = true;
                            info!(
                                peer = peer.as_str(),
                                forked = forked_strikes[peer_idx],
                                "peer persistently forked; excluding from rotation"
                            );
                        }
                    }
                    if is_time_banned {
                        time_banned_strikes[peer_idx] =
                            time_banned_strikes[peer_idx].saturating_add(1);
                    } else {
                        time_banned_strikes[peer_idx] = 0;
                    }
                    let backoff = if is_time_banned {
                        if time_banned_strikes[peer_idx] >= 3 {
                            // Three consecutive TIME_BANNED with 90s
                            // waits in between (=4.5 min) — operator
                            // shelf in play, back off hard.
                            warn!(
                                peer = peer.as_str(),
                                strikes = time_banned_strikes[peer_idx],
                                "peer in deep ban; shelving for 30 min"
                            );
                            std::time::Duration::from_secs(30 * 60)
                        } else {
                            // 90s = 60s ban window + comfortable margin
                            // past the edge of `bannedNodes` TTL.
                            std::time::Duration::from_secs(90)
                        }
                    } else if is_other_rate_limit {
                        // Past the upstream's ~60s reconnect window (with
                        // margin) so re-dialing a full peer can't escalate
                        // into a TIME_BANNED. Matches the TIME_BANNED wait.
                        std::time::Duration::from_secs(90)
                    } else if is_forked {
                        // Peer's divergent view, not our fault — fixed cooldown,
                        // no exponential escalation. A transient tip-fork peer
                        // reconverges and is usable again; a persistently forked
                        // one is demoted above after the 2nd strike.
                        std::time::Duration::from_secs(60)
                    } else if is_configured_peer_unreachable(self.dynamic_pool.is_none(), &reason) {
                        // A configured peer that is simply not listening: one
                        // of our own nodes restarting. No connection was made,
                        // so nothing on its side can count the attempts — ask
                        // again at the fixed initial interval instead of
                        // doubling it, and leave the failure count alone.
                        self.config.initial_backoff
                    } else {
                        peer_failures[peer_idx] = peer_failures[peer_idx].saturating_add(1);
                        backoff_for(self.config.initial_backoff, peer_failures[peer_idx])
                    };
                    if is_time_banned {
                        debug!(peer = peer.as_str(), reason = reason.as_str(), ?backoff,
                            strikes = time_banned_strikes[peer_idx],
                            "peer banned us; waiting out ban window");
                    } else if is_other_rate_limit {
                        debug!(peer = peer.as_str(), reason = reason.as_str(), ?backoff,
                            "peer rate-limited; rotating");
                    } else if is_forked {
                        debug!(peer = peer.as_str(), reason = reason.as_str(), ?backoff,
                            strikes = forked_strikes[peer_idx],
                            "peer on a divergent fork; rotating (our head is canonical)");
                    } else if history_gap_to_tell(
                        &mut history_gap_told, self.dynamic_pool.is_none(), &peer, &reason,
                    ) {
                        warn!(peer = peer.as_str(), reason = reason.as_str(),
                            "a configured peer and this node cannot sync: one of the two has cut \
                             the blocks the other needs; the one behind needs a newer snapshot");
                    } else if is_expected_peer_failure(&reason) {
                        // Unreachable / full / deduped peers from the
                        // discovery pool — normal churn, not a fault on our
                        // side. Keep at debug so a genuine protocol rejection
                        // (BAD_PROTOCOL / INCOMPATIBLE_VERSION / BAD_MESSAGE)
                        // stands out at warn instead of drowning in noise.
                        debug!(peer = peer.as_str(), reason = reason.as_str(), ?backoff,
                            "peer unavailable; rotating");
                    } else {
                        warn!(peer = peer.as_str(), reason = reason.as_str(), ?backoff,
                            "peer rejected us");
                    }
                    // Serve the backoff as PER-PEER cooldown state, not a
                    // driver-wide sleep. The protection every wait above buys
                    // (don't re-dial THIS peer inside its ban/reconnect
                    // window) is per-peer; sleeping the whole driver for it
                    // (90s per rate-limit, 30 min per deep-ban) idles a
                    // rotation slot that could be hunting the rest of the
                    // pool for a serving peer. So: mark the peer avoided for
                    // the backoff window — locally (drives this driver's
                    // rotation skip) and via `peer_state` (shares it with the
                    // fleet + across restarts) — then hop to a different
                    // candidate after a short pacing delay. A pinned /
                    // sole-peer driver has nowhere to hop; it waits out the
                    // full backoff exactly as before.
                    let pool_len = shuffled.len();
                    if pool_len > 1 {
                        avoid_until[peer_idx] = Some(Instant::now() + backoff);
                        if let Some(ps) = &self.peer_state {
                            ps.mark_avoid(&peer, backoff.as_millis() as u64);
                        }
                        // Pacing only: keeps the fleet's dial rate sane even
                        // when failures come back instantly (a dead LAN, a
                        // pool where every dial is refused).
                        const HOP_PACING: Duration = Duration::from_secs(2);
                        tokio::select! {
                            _ = shutdown.recv() => return self.stats.clone(),
                            _ = tokio::time::sleep(backoff.min(HOP_PACING)) => {}
                        }
                        // If every peer is archive-demoted (the whole pool
                        // can't serve archive sync) reset the demotion list
                        // so we don't starve out — better to re-try a
                        // known-broken peer than spin forever.
                        let all_demoted =
                            shuffled.iter().all(|&i| archive_incapable[i]);
                        if all_demoted {
                            warn!(
                                "all peers archive-demoted; resetting demotion list"
                            );
                            for slot in archive_incapable.iter_mut() {
                                *slot = false;
                            }
                            for slot in fetch_fail_count.iter_mut() {
                                *slot = 0;
                            }
                        }
                        cursor =
                            pick_next_cursor(&mut rng, cursor, &shuffled, &archive_incapable);
                    } else {
                        tokio::select! {
                            _ = shutdown.recv() => return self.stats.clone(),
                            _ = tokio::time::sleep(backoff) => {}
                        }
                        cursor = 0;
                    }
                }
            }
        }
    }

    /// One pass against one peer. Dials, handshakes, runs the
    /// fetch-execute loop until the peer says it has no more or
    /// `max_blocks` is hit.
    async fn run_against_peer(&mut self, peer: &str) -> PeerOutcome {
        let OurBlocks { genesis, solid, last, node_type, lowest: lowest_block_num } = match self.our_blocks() {
            Ok(blocks) => blocks,
            Err(e) => return PeerOutcome::LocalFailure(e),
        };
        let head = last.unwrap_or(genesis);
        self.stats.reconnects += 1;
        if let Some(m) = &self.metrics {
            m.inc_reconnects();
        }
        // Re-randomize node_id for EACH connection attempt. Mainnet
        // peers dedup connections by node_id (`ChannelManager.processPeer`
        // → DUPLICATE_PEER), and an in-flight channel from a previous
        // failed attempt may still be lingering in the peer's `channels`
        // map until netty's idle-timeout reaps it (tens of seconds).
        // Using a fresh node_id per attempt sidesteps the dedup window
        // entirely.
        let attempt_node_id = random_node_id();
        debug!(peer, "dialing");
        let mut conn = match PeerConnection::dial(peer).await {
            Ok(c) => c,
            Err(e) => return PeerOutcome::PeerFailure(format!("dial: {e}")),
        };
        // Count this connection's inbound frames against the shared
        // process-wide byte budget, if one is configured.
        if let Some(budget) = &self.inbound_budget {
            conn = conn.with_inbound_budget(budget.clone());
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        // STEP 1: libp2p connection-layer handshake (frame 0xfd).
        // Mainnet peers require this *before* the app-level Hello —
        // sending P2pHello first triggers an immediate Libp2pDisconnect.
        // Values mirror `crates/tron-net/tests/live_mainnet.rs`:
        // network_id=11111 for mainnet, version=2 for libp2p v0.2.
        // The `from.node_id` is a placeholder 64-byte uncompressed
        // pubkey; mainnet peers don't authenticate full nodes here.
        //
        // ONE endpoint for both Hellos. From 4.8.3 java-tron's
        // `HandshakeService.processHelloMessage` compares the application
        // Hello's `from` node id with the one the libp2p Hello registered
        // on the channel and disconnects with `UNEXPECTED_IDENTITY` when
        // they differ; it also runs `NetUtil.validNode` on this endpoint
        // (address per `PATTERN_IPv4`, 64-byte id, port 1..65535).
        let from = Endpoint {
            address: self.advertise_host.as_bytes().to_vec(),
            address_ipv6: Vec::new(),
            // Advertise the standard mainnet P2P port (18888) even
            // though we don't listen — java-tron's `NetUtil.validNode`
            // rejects port 0 with `BAD_PROTOCOL` regardless of
            // whether the peer can actually dial us back.
            port: self.config.advertise_port,
            node_id: attempt_node_id,
        };
        let libp2p_inputs = Libp2pHelloInputs {
            from: from.clone(),
            network_id: self.network_id,
            version: 2,
            timestamp_ms: now,
        };
        if let Err(e) = conn.libp2p_handshake(libp2p_inputs).await {
            return PeerOutcome::PeerFailure(format!("libp2p_handshake: {e}"));
        }

        // STEP 2: application-layer Hello (frame P2pHello). Carries
        // genesis / solid / head block ids for chain compatibility.
        //
        // Advertise our TRUE solid block (lags head by the finalization
        // gap) and the lowest block we still have. `solid = head` or
        // `lowest_block_num = 0` without the old blocks are protocol lies
        // that a strict peer can reject — and lite peers (node_type=1)
        // were the ones disconnecting us right after serving an inventory.
        // All of it was read before the dial (`our_blocks`).
        // The head this connection announces. A java peer holds every
        // later `BlockChainInventory` of ours against it
        // (`ChainInventoryMsgHandler.check`); see
        // `chain_inventory_ends_below_announced_head`.
        let hello_head_num = head.num() as i64;
        let hello = HelloInputs {
            from,
            version: self.network_id,
            timestamp_ms: now,
            genesis,
            solid,
            head,
            node_type,
            lowest_block_num,
            code_version: tron_types::CODE_VERSION_BYTES,
        };
        match conn.handshake(hello).await {
            Ok(outcome) => {
                if outcome.is_implicit_accept() {
                    // Peer skipped its reciprocal Hello and went straight
                    // to streaming, so the handshake did NOT verify its
                    // genesis / chain id. We still proceed — mainnet peers
                    // routinely accept implicitly — but per-block
                    // validation on the delivered stream is what actually
                    // anchors us to the right chain. Flag it so an eclipse
                    // attempt via a sinkhole peer is at least visible.
                    warn!(peer, "peer accepted implicitly; chain identity not verified at handshake");
                }
            }
            Err(e) => return PeerOutcome::PeerFailure(format!("handshake: {e}")),
        }
        let ours = crate::greeting::OurChain {
            head: hello_head_num,
            genesis,
            dyn_props: &self.state.dyn_props,
            blocks: &self.blocks_backend,
            block_index: self.state.block_index.as_ref(),
        };
        let refused = conn.peer_hello().and_then(|hello| {
            let final_block = hello.solid_block_id.as_ref().map_or(0, |id| id.number);
            crate::greeting::refusal(hello, &ours).map(|reason| (reason, hello.lowest_block_num, final_block))
        });
        if let Some((reason, lowest, final_block)) = refused {
            // Nothing changes for this peer soon: do not dial it again at once.
            if let Some(ps) = &self.peer_state {
                ps.mark_avoid(peer, crate::peer_state::AVOID_BEHIND_MS);
            }
            let _ = conn.disconnect(reason).await;
            return PeerOutcome::PeerFailure(format!(
                "refused after its hello ({}): our head is {hello_head_num}, its blocks begin at {lowest}, \
                 its final block is {final_block}",
                reason.as_str_name()
            ));
        }
        // Surface the peer's advertised chain state so we can tell whether a
        // peer that then refuses to serve us is genuinely ahead (a real
        // sync-protocol bug on our side) or just behind / a non-serving lite
        // node (peer-quality, expected). `node_type != 0` ⇒ a lite/fullnode
        // variant that may not serve archive sync. (M-22b diagnostics.)
        let (peer_head, peer_solid, peer_node_type, peer_lowest) = match conn.peer_hello() {
            Some(h) => (
                h.head_block_id.as_ref().map(|b| b.number).unwrap_or(-1),
                h.solid_block_id.as_ref().map(|b| b.number).unwrap_or(-1),
                h.node_type,
                h.lowest_block_num,
            ),
            None => (-1, -1, -1, -1),
        };
        // The Hello was built on a successful look, if this one fails.
        let our_head_at_handshake = self.height_now().unwrap_or(hello_head_num);
        if let Some(explore) = &self.explore {
            explore.note_peer(peer);
        }
        info!(
            peer,
            our_head = our_head_at_handshake,
            peer_head,
            peer_solid,
            peer_node_type,
            peer_lowest,
            "handshake ok"
        );

        // Leadership eligibility, decided once here from the peer's
        // advertised head. We only ever lead-sync from a peer that can
        // actually serve us — i.e. one that ISN'T dramatically behind us.
        // A fresh node (head 0) or one millions of blocks back is a
        // dead-end: it returns empty inventories forever, and without
        // this gate it could win the active-syncer slot and stall us for
        // a full LEADERSHIP_STALE window. The margin is generous (one
        // sync window) so caught-up / live-tip / slightly-behind peers
        // stay eligible; an unknown head (`-1`, peer skipped its Hello)
        // defaults to eligible. Computed once so head drift over a long
        // connection can't later flip a good leader off.
        const LEAD_LAG_MARGIN: i64 = 65_536;
        let leader_eligible =
            !(peer_head >= 0 && peer_head + LEAD_LAG_MARGIN < our_head_at_handshake);

        // Peer-usefulness tracking for rotation (see `PeerState::should_avoid`):
        // a peer far enough behind to be ineligible can't feed our catch-up, so
        // give it an avoid-cooldown and stop burning rotation slots on it; an
        // at/ahead peer that handshook clean is a viable fetch source, so clear
        // any stale cooldown.
        if let Some(ps) = &self.peer_state {
            if leader_eligible {
                ps.mark_useful(peer);
            } else {
                ps.mark_avoid(peer, crate::peer_state::AVOID_BEHIND_MS);
            }
        }

        // Register this peer with the live registry (if attached) so
        // the resilience scheduler can see it as a candidate. Fields
        // refreshed in-place as the loop runs.
        if let Some(reg) = &self.peer_registry {
            reg.register(
                peer,
                crate::resilience::PeerSnapshot {
                    key: peer.to_string(),
                    is_active_dialer: true, // we dialed (not yet accepting inbound)
                    is_trust_peer: false,
                    need_sync_from_peer: true,
                    need_sync_from_us: false,
                    last_interactive_ms: crate::node_statistics::unix_now_ms(),
                    block_recv_ms: 0,
                    block_both_have: None,
                },
            );
        }
        // Subscribe to the eviction channel for this peer-pass. Each
        // PeerOutcome::PeerFailure exit path unregisters below.
        let mut eviction_rx = self.eviction_tx.as_ref().map(|tx| tx.subscribe());

        // Subscribe to the tx mempool's broadcast channel (if any).
        // Drained between dispatch ticks; see `drain_pending_txs` below.
        let mut tx_rx = self.mempool.as_ref().map(|m| m.subscribe());
        // Subscribe to the SR runtime's produced-blocks channel (if any).
        let mut produced_rx = self.produced_blocks_tx.as_ref().map(|tx| tx.subscribe());
        // Subscribe to the PBFT runtime's outbound vote channel (if any).
        let mut pbft_out_rx = self
            .pbft_channels
            .as_ref()
            .map(|c| c.outbound.subscribe());

        let mut prev_id = self.resume_head().or(last);
        // Timestamp (ms) of our current head block. Used to distinguish two
        // empty-inventory cases: "caught up to the real tip" (head is recent
        // → keep this peer) vs "caught up to a laggard peer while still far
        // behind the tip" (head is stale → this peer is a dead-end; release
        // leadership and rotate to a peer that's actually at the tip). Seeded
        // from the on-disk head so it's meaningful even before this pass
        // applies its first block; refreshed on every apply below.
        let mut last_block_ts: i64 = prev_id
            .and_then(|id| BlockStore::new(self.blocks_backend.clone()).get(&id).ok())
            .and_then(|b| b.block_header)
            .and_then(|h| h.raw_data)
            .map(|r| r.timestamp)
            .unwrap_or(0);
        // How far behind wall-clock our head may be before an empty
        // inventory means "this peer is a dead-end", not "we're at the tip".
        // Comfortably above a normal near-tip lag so caught-up peers aren't
        // dropped, but well under any real backlog.
        const DEAD_END_LAG_MS: i64 = 90_000;
        // Track how many `Block` frames we still expect for the current
        // FetchInvData batch. When this hits zero, drain the next chunk
        // from `pending_fetch_queue` (if any), or — if the queue is
        // empty — issue a fresh `SyncBlockChain` against our new head
        // to get the next inventory window. The peer's response
        // naturally terminates the loop at head (ChainInventory of
        // size 1 → empty queue → no more SyncBlockChain). After that,
        // the peer's `AdvService.broadcast` filter starts including us
        // (since `needSyncFromUs` flipped to false in its
        // SyncBlockChainMsgHandler), so live blocks arrive as
        // `BlockInventory` advs and get fetched by the existing arm.
        let mut blocks_in_flight: usize = 0;
        // All block-id hashes from the most recent `ChainInventory`
        // that we haven't asked for yet. Peer's `SyncBlockChainMsgHandler`
        // sends up to `SYNC_FETCH_BATCH_NUM` (2000) ids per response;
        // we can only `FetchInvData` `MAX_BLOCK_FETCH_PER_PEER` (100)
        // at a time, so we queue the rest here and drain locally.
        // Draining locally instead of re-asking via `SyncBlockChain`
        // is critical: peer rate-limits `SYNC_BLOCK_CHAIN` to 3/s
        // (default `rate.limiter.p2p.syncBlockChain`), and sending
        // one per 100-block batch trips that gate within ~225 ms.
        let mut pending_fetch_queue: std::collections::VecDeque<Vec<u8>> =
            std::collections::VecDeque::new();
        // Per-peer single-slot block-fetch scheduler. Gates the
        // live-tip advertise path (Inventory(BLOCK) / BlockInventory):
        // we accept only ONE in-flight adv fetch at a time, only for
        // `head + 1`, with a budget-based slot release. Bulk-sync
        // (BlockChainInventory → batched FetchInvData) bypasses this
        // gate — that path already has its own pacing via
        // REQ_MIN_INTERVAL + FETCH_CHUNK_SIZE.
        let mut fetch_block_scheduler = crate::fetch_block::FetchBlockScheduler::new(
            self.config.fetch_block_timeout,
        );

        // Per-peer inbound P2P rate limiter — mirrors java-tron's
        // `PeerConnection.setChannel` registration of SYNC_BLOCK_CHAIN,
        // FETCH_INV_DATA, P2P_DISCONNECT rates. We check
        // `try_acquire` before processing each frame; unregistered
        // types pass through unlimited (the default).
        let p2p_rate_limiter = crate::p2p_rate_limiter::P2pRateLimiter::new();
        p2p_rate_limiter.register(
            MessageType::SyncBlockChain.as_byte(),
            self.config.p2p_rate_limits.sync_block_chain,
        );
        p2p_rate_limiter.register(
            MessageType::FetchInvData.as_byte(),
            self.config.p2p_rate_limits.fetch_inv_data,
        );
        p2p_rate_limiter.register(
            MessageType::P2pDisconnect.as_byte(),
            self.config.p2p_rate_limits.disconnect,
        );

        // Per-peer adv-receive cache: hashes this peer has advertised
        // to us (and that we may also have already fetched). Used to
        // avoid (a) re-fetching a hash they re-advertise, and (b)
        // advertising the same hash BACK to them when our mempool
        // fans it out. Mirrors java-tron's
        // `PeerConnection.advInvReceive`. Bounded to
        // `MAX_PEER_ADV_RECEIVE` with FIFO eviction so memory stays
        // capped even on long-lived peers.
        const MAX_PEER_ADV_RECEIVE: usize = 50_000;
        let mut peer_adv_receive: std::collections::HashSet<[u8; 32]> =
            std::collections::HashSet::new();
        let mut peer_adv_receive_order: std::collections::VecDeque<[u8; 32]> =
            std::collections::VecDeque::new();
        // Pending tx hashes to fetch from this peer (hashes they
        // advertised that we don't yet have in mempool). Drained into
        // `FetchInvData{type=TRX}` frames by the outbound section
        // below.
        let mut pending_tx_fetch_queue: std::collections::VecDeque<[u8; 32]> =
            std::collections::VecDeque::new();
        // Rate gating. The peer's `P2pRateLimiter` permits ~3 qps for
        // both `SYNC_BLOCK_CHAIN` and `FETCH_INV_DATA` (Guava
        // RateLimiter at rate=3.0). Sleep just over 1/3 s between
        // outbound requests of either type to stay under the cap.
        // Initial token is granted on the first call, so the very
        // first send doesn't wait.
        const REQ_MIN_INTERVAL: Duration = Duration::from_millis(400);
        let mut last_request_at: Option<Instant> = None;
        // Unique token for THIS connection, used by the shared `SyncFetchPool`
        // to track which connection holds each in-flight claim (so a
        // disconnect can reclaim exactly its own ids).
        let conn_token: u64 = {
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
            SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        };
        // === First-advert head+1 fetch (`first_advert_fetch`) ===
        // `tip_fetch`: the head+1 block this connection won the node-wide
        //   slot for — `sent` is None until its FetchInvData goes out.
        // `tip_requested`: ids requested that way on this connection; their
        //   Block frames are applied here whatever our role.
        // `tip_strikes` / `tip_ignored_until`: a peer whose announced block
        //   never comes, or comes invalid, is struck like a fork feeder and
        //   its announcements are ignored for a while.
        // `last_fetch_inv_at`: pacing of our FETCH_INV_DATA to this peer.
        let tip_holder = format!("{peer}#{conn_token}");
        let mut tip_fetch: Option<TipFetch> = None;
        let mut tip_requested: std::collections::HashMap<[u8; 32], i64> =
            std::collections::HashMap::new();
        let mut tip_strikes: u32 = 0;
        let mut tip_ignored_until: Option<Instant> = None;
        let mut last_fetch_inv_at: Option<Instant> = None;
        // Every block id THIS connection has ever requested (id → block num).
        // java-tron caches requested hashes per connection and BAD_PROTOCOL-
        // disconnects on a re-request, so this history must outlive every pool
        // lifecycle event (stall-reclaim, `take_ready`, `reset()`) — which is
        // why it lives here, with the connection, and not in the pool. A
        // reconnect gets a fresh map, matching the peer's fresh per-connection
        // cache. Pruned to ids above the applied head on each ChainInventory
        // (sub-head ids can never be re-offered, so their entries are dead
        // weight on a long-lived connection).
        let mut fetched_ids: std::collections::HashMap<[u8; 32], i64> =
            std::collections::HashMap::new();
        // Last moment the block-fetch pipeline showed life on this connection
        // (a FetchInvData went out or a Block frame came in). Backs the
        // `blocks_in_flight` stall reset below: a peer that silently drops
        // part of a batch (or answers ItemNotFound we failed to account)
        // would otherwise leak the counter up to the per-peer in-flight cap and
        // permanently mute this connection's fetching — a zombie worker.
        let mut last_block_pipeline_at: Instant = Instant::now();
        // On ANY exit from this peer pass, return this connection's in-flight
        // fetch claims to the pool immediately, so a dropped peer's blocks
        // (especially the leader's next-to-apply one) don't wedge sync until the
        // per-id reclaim window elapses.
        let _fetch_claim_guard = FetchClaimGuard {
            pool: self.fetch_pool.clone(),
            conn_token,
        };
        // Chain sync is kicked off from inside the loop, gated on
        // leadership: only the single active syncer sends the locator (a
        // java-tron-style geometric back-off of our recent block ids,
        // oldest first). That locator flips the peer's `needSyncFromUs =
        // true`, gating `AdvService.broadcast` — without it the peer never
        // pushes us BlockInventory adv frames. Its first id is a deep block
        // the peer is sure to have, so `containBlockInMainChain` passes and
        // the peer serves blocks after the highest id we share; the peer
        // replies with a `ChainInventory` of up to ~2000 hashes that the
        // queue + select! send branch drains. Standby drivers never send
        // it, so they never pull a redundant block stream.
        // `sync_started` flips once we've sent it as leader; if we later
        // lose leadership we reset it (and drop queued work) and go quiet.
        let mut sync_started = false;
        // When `Some`, a `SyncBlockChain` request is outstanding (we sent a
        // locator at that instant and haven't yet received its
        // `ChainInventory`). CRITICAL: never send a second `SyncBlockChain`
        // while one is in flight. The peer (java-tron's
        // `SyncBlockChainMsgHandler`) records the last block it served us and
        // BAD_PROTOCOL-disconnects any subsequent locator whose head is
        // *lower* than that — a regression. If we fire the queue-empty
        // `AskInventory` before the first inventory lands, our second locator
        // is still anchored at the un-advanced head, the peer has meanwhile
        // served us up to ITS head, and we get dropped. This single-flight
        // gate is what lets public peers sync with us.
        //
        // The instant gives the gate a DEADLINE (`INVENTORY_REPLY_TIMEOUT`
        // below). Without one, a reply that never comes — the peer's
        // SYNC_BLOCK_CHAIN token bucket silently dropped our locator, or its
        // reply failed to decode — wedges the gate forever: keepalive pongs
        // keep the connection "alive" every ~10s, so the 60s read-idle valve
        // never fires on a healthy-looking socket.
        let mut awaiting_inventory: Option<Instant> = None;
        // Highest block number we have claimed to hold on THIS connection:
        // the Hello head, raised by the blocks we announce afterwards. A
        // terminal `BlockChainInventory` (remain 0) must not end below it —
        // see `chain_inventory_ends_below_announced_head`.
        let mut announced_head_num: i64 = hello_head_num;
        // When caught up to this peer (empty ChainInventory), defer the next
        // SyncBlockChain re-poll until this instant. Re-polling at the tip every
        // few seconds keeps the peer's `needSyncFromUs` set, which makes it drop
        // our tx Inventory adverts (java InventoryMsgHandler.check) — so the tx
        // never propagates. Follow the tip via inbound Inventory(BLOCK) adverts in
        // the meantime; re-issue SyncBlockChain only as a stall safety. Matches
        // java-tron stopping SyncBlockChain at remainNum==0.
        let mut tip_repoll_after: Option<Instant> = None;
        // The peer has just said we are in step with it: from here it takes
        // announcements of transactions (java drops them while either side
        // syncs), so it is told of those pending here that it may not know —
        // accepted before it was connected (brought back from disk at a
        // start, or with no peer yet), or while we synced.
        let mut offer_local_txs = false;
        let mut tx_offers = TxOffers::default();
        // Per-peer in-flight cap (`p2p.sync_fetch_inflight_per_peer`, clamped
        // to [16,100] by the runtime). The most blocks this connection keeps
        // outstanding to its peer at once — the per-peer back-pressure that
        // spreads the backlog across many peers instead of letting one fast
        // peer claim the whole window. Stays ≤ java-tron's
        // `MAX_BLOCK_FETCH_PER_PEER` (100), so we never out-pressure a single
        // connection beyond what the peer expects.
        let inflight_cap: usize = self.config.fetch_inflight_per_peer.clamp(16, 100);
        // Pipelining threshold: when in-flight blocks drop below this, queue
        // the next FetchInvData chunk so the peer is continuously processing
        // while we're draining the current batch. Half the per-peer cap leaves
        // processing headroom that doesn't race the rate limiter but starts the
        // next request well before the current batch finishes.
        let pipeline_low_water: usize = (inflight_cap / 2).max(1);
        // Per FetchInvData chunk: never claim more than the remaining headroom
        // under the per-peer cap, so each request leaves room for OTHER peers
        // to claim the rest of the want set in parallel. Bounded by
        // FETCH_CHUNK_SIZE (the wire-batch cap) as a ceiling.
        const FETCH_CHUNK_SIZE: usize = 100;

        // === Multi-peer fetch pool state (only used when a pool is attached) ===
        // `multi_peer`: this driver participates in cooperative fetch.
        // `am_worker`: it actively fetches (leader OR an ahead-enough peer).
        // `expected`: the leader's chain-ordered apply queue (block ids from
        //   its own inventory); drained from the pool in order.
        // `offered_max`: the highest block number THIS peer offered us in its
        //   last ChainInventory — the ceiling of ids we may fetch from it, so
        //   every FetchInvData stays inside the peer's serve window.
        let multi_peer = self.fetch_pool.is_some();
        let mut expected: std::collections::VecDeque<[u8; 32]> =
            std::collections::VecDeque::new();
        let mut offered_max: i64 = 0;
        // Highest block THIS peer has advertised — its currency, used to decide
        // whether it's a viable faster leader than a tip-lagging incumbent
        // (see `should_preempt_leader`) and whether it may take the slot from
        // a stalled one. Raised only by what the peer has SHOWN: blocks it
        // listed in an inventory or advertised. The head it announced in its
        // Hello is a claim, not a block: peers that announce the tip and
        // then list nothing took the lead on that claim alone and the node
        // stood still under them. The Hello head still seeds the shared
        // network-tip estimate, so lag is detected at once.
        let mut my_peer_tip: i64 = 0;
        let mut ahead_peer = AheadPeerRetention::new(peer_head, our_head_at_handshake, Instant::now());
        if let Some(l) = &self.leadership {
            l.observe_network_tip(peer_head.max(0));
        }
        // The `(num, id)` list from this peer's most recent ChainInventory to
        // US — our own offered window, kept whether we're leader or worker.
        // A freshly-promoted leader merges this into the apply queue it
        // rebuilds from the pool: the dead leader may have scheduled wants
        // only up to ITS window top, and ids above that were offered to us
        // but never pooled — the monotonic-locator rule forbids re-asking for
        // them while head < offered_max, so without this tail the fleet would
        // idle on them until the stall watchdog hard-resets the session.
        let mut my_window: Vec<(i64, [u8; 32])> = Vec::new();
        // === Self-healing recovery state ===
        // `was_leader`: previous iteration's leadership, so we can detect the
        //   rising edge (a peer just promoted to leader) and rebuild its apply
        //   queue from the shared pool.
        // `last_head_num` / `last_head_advance`: when our applied head last moved.
        //   A leader that's BEHIND the live tip yet hasn't advanced its head for
        //   `STALL_RESET_AFTER` is wedged — recover instead of idling forever.
        let mut was_leader = false;
        // Read-before-drain bookkeeping for a leader on the pool path: when
        // its last `drain_pool` finished, and whether a `Block` frame has
        // since skipped its inline drain (see `leader_drains_inline`).
        let mut last_leader_drain_at = Instant::now();
        let mut leader_drain_deferred = false;
        let mut last_head_num: i64 = our_head_at_handshake;
        let mut last_head_advance = Instant::now();
        // Companion to the no-advance reset below: catch a leader that IS
        // advancing its head but only CRAWLING (well below the apply ceiling)
        // because it's fetch-starved on a slow/lone serving peer. The
        // no-advance timer can never fire there — every applied block resets
        // it — yet the node is effectively wedged (near a low head the
        // light-node majority can't serve old blocks and the one serving peer
        // may trickle). Sampled once per `STALL_RESET_AFTER`.
        let mut crawl_window_head: i64 = last_head_num;
        let mut crawl_window_at = Instant::now();
        // How far behind wall-clock the head must be for a no-advance stall to
        // count as a wedge (so a healthy node quietly waiting for the next tip
        // block is never reset). Comfortably above normal near-tip lag.
        const STALL_RESET_LAG_MS: i64 = 60_000;
        // How long the head may sit still (while behind the tip) before the
        // watchdog hard-resets the sync context and reconnects for a clean one.
        const STALL_RESET_AFTER: Duration = Duration::from_secs(45);
        // Minimum blocks a healthy leader must apply within one
        // `STALL_RESET_AFTER` window while far behind the tip. The apply ceiling
        // is ~19 blk/s (≈850 blocks/window) and even an early/heavy-block sync
        // clears several blk/s, so fewer than this (≈1 blk/s) WITH an empty
        // ready buffer is a fetch-starved crawl, not legitimate work.
        const CRAWL_MIN_PROGRESS: i64 = 45;
        // Back-pressure ceiling on fetched-but-unapplied blocks, and how long
        // before a stalled in-flight claim is re-offered to (a DIFFERENT) peer.
        // This is a dead-peer backstop, not a normal-operation timer: during an
        // apply-bound backlog the in-flight pipeline can take far longer than a
        // few seconds to drain, and the block IS still coming — re-offering it
        // early just wastes a fetch. The per-connection claimer guard makes a
        // re-offer safe regardless, but a generous timeout avoids the churn.
        const POOL_READY_CAP: usize = 400;
        // Re-offer a still-in-flight id to a different peer after this long. A
        // dead peer's claims are reclaimed immediately on disconnect (the
        // `FetchClaimGuard`), so this only covers a *slow-but-alive* peer that
        // hasn't yet answered a FetchInvData. A healthy peer answers a
        // 100-block batch in well under a second, and the per-request pacing is
        // `REQ_MIN_INTERVAL` (0.4s) — so 5s is many round-trips of slack, far
        // above any legitimate delivery latency, yet fails over off a genuinely
        // stuck head-of-line block in ~half the previous window (at ~20 blk/s a
        // stalled head-of-line block costs the leader ~100 blocks of idle). The
        // re-offer is harmless either way: the per-connection fetched-history
        // guard never re-hands the id to the slow peer, and that peer's late
        // delivery is still accepted by `deliver`, so no fetch is wasted.
        const POOL_RECLAIM_AFTER: Duration = Duration::from_secs(5);
        // How long an outstanding `SyncBlockChain` may go unanswered before
        // the single-flight gate re-opens. The peer either answers within an
        // RTT or never will (rate-limiter drop / undecodable reply); a leader
        // wedged on this gate stops refreshing its window entirely.
        const INVENTORY_REPLY_TIMEOUT: Duration = Duration::from_secs(30);
        // How long `blocks_in_flight > 0` may persist with NO pipeline
        // activity (no fetch sent, no Block received) before the counter is
        // declared leaked and reset. Generous: even an apply-bound backlog
        // keeps frames trickling well inside this. The pool's own reclaim
        // timer re-offers the actual ids elsewhere; this only repairs OUR
        // bookkeeping so the connection doesn't go permanently mute.
        const BLOCK_PIPELINE_STALL: Duration = Duration::from_secs(30);

        // KeepAlive heartbeat. Mirrors java-tron's
        // `KeepAliveService` — every `KEEPALIVE_INTERVAL` we send the
        // peer a `Libp2pKeepAlivePing` carrying a fresh timestamp.
        // Peers reply with `Libp2pKeepAlivePong`; we record receipt to
        // `last_inbound_at` (any frame counts, not just Pong, since
        // active sync traffic is itself a sign of life). If
        // `last_inbound_at` is older than `KEEPALIVE_INBOUND_DEADLINE`
        // we drop the peer with PeerFailure — they're either stuck or
        // dead.
        //
        // 10s (was 20s): java-tron's status check drops a silent peer
        // with PING_TIMEOUT (reason 7) on the order of its own ~20s
        // ping cadence. A fetch worker that fires a 100-block
        // FetchInvData and then goes quiet awaiting the response sends
        // the peer nothing in the meantime; at a 20s interval — plus
        // the up-to-5s standby poll granularity — the ping landed at
        // ~20-25s and tripped the peer's deadline. Left unchecked this
        // churned every worker (applied=0, climbing peer failures) and
        // collapsed the fleet onto a single leader. Ping at
        // half the interval, and (below) wake the select! exactly on
        // the ping deadline so it's never starved by a parked frame
        // read.
        const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
        const KEEPALIVE_INBOUND_DEADLINE: Duration = Duration::from_secs(120);
        let mut last_ping_sent_at: Instant = Instant::now();
        let mut last_inbound_at: Instant = Instant::now();

        #[derive(Clone, Copy)]
        enum PendingAction {
            FetchChunk,
            AskInventory,
            /// Drain queued tx-body fetches (`FetchInvData{type=TRX}`).
            /// Lowest priority: it shares the peer's FETCH_INV_DATA token
            /// bucket with block fetches, so it only runs when no block
            /// work is ready to send.
            FetchTx,
            /// Request the announced head+1 block this connection holds the
            /// node-wide slot for (`tip_fetch`). Highest priority.
            FetchTip,
        }

        loop {
            // Keep a peer with newer blocks through transient sync stalls. This
            // also gates the independent rotation and liveness disconnects.
            // While our own height cannot be read no peer is judged by it; the loop looks again after the pause.
            let height = self.height_now();
            let mut look_again = height.is_none();
            let keep_ahead_peer = height.is_none_or(|head| ahead_peer.should_retain(head, Instant::now()));
            if let Some(cap) = self.config.max_blocks {
                if self.stats.blocks_applied >= cap {
                    return PeerOutcome::CapReached;
                }
            }

            // Resilience-scheduler eviction: if our peer was named by
            // the resilience service, drop the connection. The
            // matching `record_local_disconnect` happens inside the
            // service before the broadcast.
            if let Some(rx) = eviction_rx.as_mut() {
                match rx.try_recv() {
                    Ok(target) if target == peer && !keep_ahead_peer => {
                        return PeerOutcome::PeerFailure(format!(
                            "resilience: evicted by scheduler"
                        ));
                    }
                    Ok(_) | Err(tokio::sync::broadcast::error::TryRecvError::Empty) => {}
                    Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_)) => {
                        // Don't care — peer eviction is idempotent.
                    }
                    Err(tokio::sync::broadcast::error::TryRecvError::Closed) => {
                        eviction_rx = None;
                    }
                }
            }

            // KeepAlive: enforce inbound-deadline + send periodic Pings.
            if last_inbound_at.elapsed() > KEEPALIVE_INBOUND_DEADLINE && !keep_ahead_peer {
                return PeerOutcome::PeerFailure(format!(
                    "peer silent for {}s — keepalive timeout",
                    last_inbound_at.elapsed().as_secs()
                ));
            }
            if last_ping_sent_at.elapsed() >= KEEPALIVE_INTERVAL {
                // Backdated on purpose: java rejects only a timestamp from
                // the future (see `tron_net::keepalive`).
                let ping = tron_proto::libp2p::KeepAliveMessage {
                    timestamp: tron_net::keepalive::keepalive_timestamp_ms(),
                };
                if let Err(e) = conn
                    .send_frame(Frame {
                        ty: MessageType::Libp2pKeepAlivePing,
                        payload: Bytes::from(ping.encode_to_vec()),
                    })
                    .await
                {
                    return PeerOutcome::PeerFailure(format!("send keepalive ping: {e}"));
                }
                last_ping_sent_at = Instant::now();
            }

            // Self-repair: a leaked in-flight counter (peer silently dropped
            // part of a batch). The ids themselves are re-offered by the
            // pool's reclaim timer; without this reset the COUNTER alone
            // would mute this connection's fetching (and, for a leader, its
            // window refresh) for the rest of the connection's life.
            if blocks_in_flight > 0
                && last_block_pipeline_at.elapsed() >= BLOCK_PIPELINE_STALL
            {
                debug!(
                    peer,
                    stuck = blocks_in_flight,
                    "block pipeline silent with requests outstanding; resetting in-flight counter"
                );
                blocks_in_flight = 0;
                last_block_pipeline_at = Instant::now();
            }
            // Self-repair: an unanswered SyncBlockChain. Re-open the
            // single-flight gate so the next AskInventory can retry. In the
            // common cause (the peer's rate limiter silently dropped our
            // locator) the peer's recorded lastSyncBlockId is unchanged, so
            // the retry — anchored at our monotonic head — can't regress it.
            // If the peer in fact SERVED a reply we never decoded (or one
            // slower than this deadline), its lastSyncBlockId is already
            // above our head and a strict peer will BAD_PROTOCOL the retry —
            // which drops the connection and reconnects with a clean
            // context: the right outcome for a peer that unhealthy.
            if let Some(since) = awaiting_inventory {
                if since.elapsed() >= INVENTORY_REPLY_TIMEOUT {
                    debug!(
                        peer,
                        waited_s = since.elapsed().as_secs(),
                        "SyncBlockChain unanswered; releasing the single-flight gate"
                    );
                    awaiting_inventory = None;
                }
            }

            // First-advert head+1 fetch housekeeping: done once the head has
            // reached it (from any connection); a requested block the peer
            // has not delivered by the deadline while nobody else brought it
            // either is a strike against the peer.
            if let Some(t) = tip_fetch {
                let head_now = self.height_now();
                let deadline = self.config.fetch_block_timeout * TIP_DELIVERY_DEADLINE_TIMEOUTS;
                let overdue = t.sent.map_or(false, |s| s.elapsed() >= deadline);
                if head_now.is_some_and(|head| head >= t.num) || overdue {
                    tip_fetch = None;
                    if let Some(l) = &self.leadership {
                        l.complete_tip(&t.id);
                    }
                    if head_now.is_some_and(|head| head < t.num) {
                        // A late delivery is still applied (`tip_requested`
                        // keeps the id); it no longer holds the slot.
                        tip_strikes += 1;
                        debug!(peer, block = t.num, strikes = tip_strikes,
                            "announced block not delivered in time");
                        if tip_strikes >= FORK_PEER_STRIKE_LIMIT {
                            tip_strikes = 0;
                            tip_ignored_until = Some(
                                Instant::now() + Duration::from_millis(FORK_PEER_COOLDOWN_MS),
                            );
                            info!(peer, "peer announces blocks it does not deliver; \
                                ignoring its announcements for a while");
                        }
                    }
                }
            }
            // With first-advert fetch any connection may move the head, so
            // the single-peer path's own view of it (the locator anchor and
            // the head block's time, which decides whether an empty
            // inventory means "at the tip" or "dead end") follows the store.
            if self.first_advert_fetch && !multi_peer {
                if let Some(h) = self.resume_head() {
                    if prev_id.map_or(true, |p| h.num() > p.num()) {
                        prev_id = Some(h);
                        if let Some(ts) = BlockStore::new(self.blocks_backend.clone())
                            .get(&h)
                            .ok()
                            .and_then(|b| b.block_header)
                            .and_then(|hd| hd.raw_data)
                            .map(|r| r.timestamp)
                        {
                            last_block_ts = ts;
                        }
                    }
                }
            }

            // Best-effort broadcast: drain mempool before reading the
            // next frame so newly-submitted txs leave the local node
            // promptly. Now uses java-tron's pull-based advertise path:
            // we send `Inventory{type=TRX, ids=[...]}` and the peer
            // requests bodies via `FetchInvData` if it wants them.
            // Hashes the peer already advertised to us are skipped to
            // avoid an echo loop.
            if let (Some(rx), Some(mempool)) = (tx_rx.as_mut(), self.mempool.as_ref()) {
                if let Err(reason) = drain_pending_tx_inventory(
                    &mut conn,
                    rx,
                    mempool.as_ref(),
                    &peer_adv_receive,
                    &mut tx_offers,
                    std::mem::take(&mut offer_local_txs),
                    peer,
                )
                .await
                {
                    return PeerOutcome::PeerFailure(format!("broadcast tx adv: {reason}"));
                }
            }

            // NOTE: queued tx-body fetches (`pending_tx_fetch_queue`) are NOT
            // drained here. Tx and block requests ride the same FETCH_INV_DATA
            // wire type, so they share the peer's ~3/s token bucket — an
            // ungated loop-top drain could starve our next BLOCK fetch out of
            // that bucket (a silently-dropped block is a stall repaired only
            // by timers). They're sent through the rate-gated `PendingAction`
            // machinery below instead, as the LOWEST-priority action, so
            // block fetches and window refreshes always outrank them.

            // Same pattern for produced blocks from the local SR
            // runtime. Each notice carries pre-encoded bytes ready to
            // stuff into a `MessageType::Block` frame.
            if let Some(rx) = produced_rx.as_mut() {
                match drain_produced_blocks(&mut conn, rx, self.config.peer_is_fast_forward).await
                {
                    // A block we announce raises the head this connection
                    // has claimed, like the Hello did — less one, the
                    // slack java allows an announcement ("tolerate one
                    // block awaiting application").
                    Ok(Some(num)) => announced_head_num = announced_head_num.max(num - 1),
                    Ok(None) => {}
                    Err(reason) => {
                        return PeerOutcome::PeerFailure(format!(
                            "broadcast produced block: {reason}"
                        ));
                    }
                }
            }

            // Same again for PBFT vote casts. Each msg is encoded as
            // a `MessageType::PbftMsg` frame.
            if let Some(rx) = pbft_out_rx.as_mut() {
                if let Err(reason) = drain_pbft_outbound(&mut conn, rx).await {
                    return PeerOutcome::PeerFailure(format!(
                        "broadcast pbft msg: {reason}"
                    ));
                }
            }

            // Single active syncer. Only the leader requests + applies
            // blocks; standbys stay connected (keepalive above, inbound
            // sync served in the dispatch loop) and take over only if the
            // leader stalls. `is_active_syncer` claims/retains the shared
            // leadership slot — but only an eligible (not dramatically
            // behind) peer may take it, so a fresh node can't win the slot
            // and stall us.
            // Currency-based preemption: if THIS peer has the tip while the
            // incumbent leader follows it late, take the slot (rate-limited) so
            // we fetch tip blocks from a current peer, not a slow/behind leader.
            let preempt = self.should_preempt_leader(my_peer_tip);
            let height = self.height_now();
            let proven = height.is_some_and(|head| my_peer_tip > head);
            let announced_ahead = height.is_some_and(|head| peer_head > head);
            let am_leader =
                self.is_active_syncer(peer, leader_eligible, proven, preempt, announced_ahead);
            // With a fetch pool attached, every ahead-enough peer also FETCHES
            // (each on its own valid sync context — its own SyncBlockChain →
            // offered window → in-window FetchInvData), while only the leader
            // APPLIES. Without a pool, `am_worker == am_leader` so behaviour is
            // unchanged.
            let am_worker = if multi_peer {
                am_leader || leader_eligible
            } else {
                am_leader
            };
            let kick_off = match am_worker && !sync_started {
                // Active fetcher and haven't kicked off yet — send the locator
                // to establish our sync context and start the block stream.
                true => {
                    // Fresh node / no index — genesis is in every peer's main chain.
                    let locator = self.locator(prev_id.unwrap_or(genesis));
                    look_again |= locator.is_none();
                    locator
                }
                false => None,
            };
            if let Some(summary) = kick_off {
                debug!(
                    peer,
                    len = summary.len(),
                    first_num = summary.first().map(|id| id.num()).unwrap_or(0),
                    last_num = summary.last().map(|id| id.num()).unwrap_or(0),
                    "sent SyncBlockChain locator (active syncer)"
                );
                last_request_at = Some(Instant::now());
                if let Err(e) =
                    tron_net::sync::send_sync_request(&mut conn, &summary).await
                {
                    return PeerOutcome::PeerFailure(format!("send_sync_request: {e}"));
                }
                sync_started = true;
                awaiting_inventory = Some(Instant::now());
            } else if !am_worker && sync_started {
                // We participated, then dropped out (lost leadership and not an
                // eligible fetcher). Stop driving sync and drop queued work;
                // we'll re-kick if we re-qualify. (Pool in-flight claims are
                // reclaimed by other workers after the reclaim timeout.)
                debug!(peer, "stepped down from fetching; going idle");
                sync_started = false;
                awaiting_inventory = None;
                pending_fetch_queue.clear();
                blocks_in_flight = 0;
            }

            // What waits here, as after a store has failed, the leader of a single connection tries again
            // whatever has woken it: a timer of its own would begin anew with every other event. With a
            // pool the drain does it.
            if !multi_peer && am_leader && !self.ready_orphans.is_empty() && !self.halt.pauses() && self.refeed_alone() > 0 {
                last_inbound_at = Instant::now();
            }

            // === Self-healing: leadership edges ===
            //
            // Falling edge (leader → eligible worker): drop the apply queue.
            // A worker never drains `expected`, so entries left behind go
            // stale — and a later re-promotion would inherit a queue whose
            // front references long-applied blocks that `take_ready` can
            // never produce again: a leader that holds the slot while
            // applying nothing until preempted. The pool still tracks every
            // outstanding id, so nothing is lost — the rising edge below
            // rebuilds the queue from it.
            if multi_peer && was_leader && !am_leader {
                expected.clear();
                self.return_orphans_to_pool();
            }
            // Rising edge (just promoted): REBUILD `expected` from the shared
            // pool. The previous leader owned the apply order; when it died
            // mid-window the pool still holds the blocks it scheduled above
            // our applied head, and re-issuing a locator below `offered_max`
            // would regress below the peer's `lastSyncBlockId`
            // (BAD_PROTOCOL). The pool's live set (want ∪ inflight ∪ ready,
            // above head) IS the authoritative outstanding window, so we
            // REPLACE the queue — never append — and the inventory handler
            // below only ever extends `expected` with ids `push_wants`
            // actually inserted, so the locator we just sent (kick-off above)
            // can't append an overlapping window on top of this rebuild.
            //
            // We also adopt the un-pooled tail of OUR OWN offered window
            // (`my_window`): the dead leader scheduled wants only up to ITS
            // window top, and ids above that — offered to us as a worker but
            // never pooled — would otherwise be unreachable until the stall
            // watchdog hard-resets (no one may send a locator for them while
            // head < offered_max). They're within this connection's serve
            // window by construction, and `push_wants` dedups them against
            // the pool. The merge is re-sorted by block number so `expected`
            // stays in strict chain order.
            //
            // Deliberately NOT raising `offered_max` to the pool's top: this
            // peer only ever offered us blocks up to its own ChainInventory
            // ceiling, and fetching past that is outside our serve window —
            // inherited ids above it are fetched by workers whose windows
            // cover them (the watchdog backstops the rare case where no live
            // window does). Drain whatever's already delivered immediately.
            let just_promoted = multi_peer && am_leader && !was_leader;
            // Above which height the queue begins must be known: until then the promotion waits.
            let promoted_at = if just_promoted { self.height_now() } else { None };
            look_again |= just_promoted && promoted_at.is_none();
            if let Some(promoted_head) = promoted_at {
                // Start THIS leader's local clocks at promotion so the crawl
                // watchdog below samples a full `STALL_RESET_AFTER` of real
                // tenure instead of a window that began before this driver led.
                // The no-advance watchdog deliberately does NOT get a fresh
                // start: it reads the fleet-wide `SyncLeadership::head_idle`,
                // which only a rising head restarts. A wedged pool that turns
                // leadership over every `LEADERSHIP_STALE` (each new leader
                // inheriting the same undeliverable head-of-line block) must
                // still reach the hard reset; the `drain_pool` just below runs
                // before that check, so a leader that can apply anything from
                // the pool advances the head and never trips it.
                last_head_advance = Instant::now();
                last_head_num = promoted_head;
                crawl_window_head = promoted_head;
                crawl_window_at = Instant::now();
                if let Some(pool) = self.fetch_pool.clone() {
                    let head_now = promoted_head;
                    // `head_now - 1` (not `head_now`) so a competing fork
                    // block AT head height is inherited too; the filter then
                    // drops only ids we already hold canonically (by id).
                    let mut merged: Vec<(i64, [u8; 32])> = pool
                        .ordered_ids_above(head_now - 1)
                        .into_iter()
                        .filter(|(n, id)| !self.already_have_canonical(*n, id))
                        .collect();
                    let inherited = merged.len();
                    let mine: Vec<(i64, [u8; 32])> = my_window
                        .iter()
                        .filter(|(n, id)| !self.already_have_canonical(*n, id))
                        .copied()
                        .collect();
                    for id in pool.push_wants(mine) {
                        merged.push((BlockId::from_raw(id).num() as i64, id));
                    }
                    merged.sort_unstable_by_key(|(n, _)| *n);
                    expected = merged.iter().map(|(_, id)| *id).collect();
                    if !expected.is_empty() {
                        let took = expected.len();
                        let applied = self.drain_pool(
                            &pool,
                            &mut expected,
                            peer,
                            &mut prev_id,
                            &mut last_block_ts,
                        );
                        last_leader_drain_at = Instant::now();
                        leader_drain_deferred = false;
                        // `front`/`front_state` name the block the queue is
                        // waiting on and where the pool has it; a `front`
                        // above `head + 1` means the head-of-line block is
                        // not tracked at all.
                        let head_after = self.head_number();
                        let (front, front_state) = match expected.front() {
                            Some(id) => (BlockId::from_raw(*id).num() as i64, pool.locate(id)),
                            None => (-1, "none"),
                        };
                        info!(
                            peer,
                            inherited,
                            adopted = took - inherited,
                            applied,
                            head = head_after,
                            front,
                            front_state,
                            "took over leadership mid-window; rebuilt apply queue from the pool"
                        );
                        if applied > 0 {
                            last_inbound_at = Instant::now();
                        }
                    }
                }
            }
            was_leader = am_leader && (!just_promoted || promoted_at.is_some());

            // === Self-healing watchdog: a leader wedged behind the tip ===
            // A leader that is behind the live tip but whose applied head hasn't
            // advanced for `STALL_RESET_AFTER` keeps the node idle with peers
            // attached: a leadership transfer can wedge the inherited sync
            // context (head < offered_max blocks the refresh, and a gap / reset
            // pool leaves nothing the rebuild above could adopt), and a lost
            // head-of-line block is inherited by every successive leader while
            // the slot rotates every `LEADERSHIP_STALE`. The idle time is
            // therefore measured fleet-wide (`SyncLeadership::head_idle`), not
            // per leader tenure.
            // This is the backstop for anything the graceful rebuild can't fix:
            // hard-reset the shared pool, release leadership, and drop this
            // connection so a fresh handshake re-establishes a clean context
            // (clearing any poisoned `lastSyncBlockId`). The reconnected driver
            // starts with `offered_max = 0` and sends a safe locator from head.
            // Near the tip `behind_ms` stays small, so a healthy node quietly
            // waiting for the next block is never reset.
            if let Some(head_now) = self.height_now() {
                if head_now > last_head_num {
                    last_head_num = head_now;
                    last_head_advance = Instant::now();
                }
                // The no-advance clock is fleet-wide: a leader that inherits a
                // wedged pool and is displaced after `LEADERSHIP_STALE` must not
                // hand the next leader a fresh 45s — the chain's own idle time
                // is what counts, so the hard reset fires however often the
                // slot changes hands.
                let head_idle = match &self.leadership {
                    Some(l) => {
                        l.note_head(head_now);
                        l.head_idle()
                    }
                    None => last_head_advance.elapsed(),
                };
                let behind_ms =
                    crate::node_statistics::unix_now_ms() as i64 - last_block_ts;
                // Back from a partner's results to our own sync: what this
                // fleet requested and queued belongs to the head it had
                // before. Far below the tip that is a wedge already — start
                // afresh now rather than after the idle time below.
                if multi_peer && am_leader {
                    if let Some(l) = &self.leadership {
                        if l.take_own_sync_resumes()
                            && resume_needs_fresh_context(head_now, l.network_tip())
                        {
                            info!(
                                peer,
                                head = head_now,
                                network_tip = l.network_tip(),
                                "own sync resumes behind the tip; starting the sync context afresh"
                            );
                            if let Some(pool) = &self.fetch_pool {
                                pool.reset();
                            }
                            l.note_reset();
                            self.release_leadership(peer);
                            return PeerOutcome::PeerFailure(
                                "own sync resumes behind the tip; reconnecting".to_string(),
                            );
                        }
                    }
                }
                if multi_peer
                    && am_leader
                    && last_block_ts > 0
                    && behind_ms > STALL_RESET_LAG_MS
                    && head_idle >= STALL_RESET_AFTER
                    && !keep_ahead_peer
                {
                    warn!(
                        peer,
                        head = head_now,
                        behind_s = behind_ms / 1000,
                        stalled_s = head_idle.as_secs(),
                        "sync wedged behind the tip; hard-resetting the fetch pool \
                         and reconnecting for a clean sync context"
                    );
                    if let Some(pool) = &self.fetch_pool {
                        pool.reset();
                    }
                    if let Some(l) = &self.leadership {
                        l.note_reset();
                    }
                    self.release_leadership(peer);
                    return self.begun_anew("self-heal: sync wedged behind the tip; reconnecting");
                }

                // Companion: the head IS advancing but only crawling — the
                // no-advance reset above can't catch this because every applied
                // block resets `last_head_advance`. Sample once per window: if
                // we applied fewer than `CRAWL_MIN_PROGRESS` blocks in the last
                // `STALL_RESET_AFTER` while far behind the tip AND the ready
                // buffer is starved (so we're fetch-bound, not apply-bound),
                // reconnect for a clean context / a different serving peer
                // (mirrors what a manual restart does on a cold-start crawl).
                if crawl_window_at.elapsed() >= STALL_RESET_AFTER {
                    let progressed = head_now - crawl_window_head;
                    let ready = self
                        .fetch_pool
                        .as_ref()
                        .map(|p| p.fanout_stats().2)
                        .unwrap_or(usize::MAX);
                    if multi_peer
                        && am_leader
                        && last_block_ts > 0
                        && behind_ms > STALL_RESET_LAG_MS
                        && progressed < CRAWL_MIN_PROGRESS
                        && ready < FETCH_CHUNK_SIZE
                        && !keep_ahead_peer
                    {
                        warn!(
                            peer,
                            head = head_now,
                            behind_s = behind_ms / 1000,
                            applied_in_window = progressed,
                            ready,
                            "sync crawling fetch-starved behind the tip; hard-resetting \
                             the fetch pool and reconnecting for a clean sync context"
                        );
                        if let Some(pool) = &self.fetch_pool {
                            pool.reset();
                        }
                        if let Some(l) = &self.leadership {
                            l.note_reset();
                        }
                        self.release_leadership(peer);
                        return self.begun_anew("self-heal: sync crawling fetch-starved; reconnecting");
                    }
                    crawl_window_head = head_now;
                    crawl_window_at = Instant::now();
                }
            }

            // Determine if there's outbound work waiting (queued
            // fetches to issue, or queue-empty-need-inventory). Compute
            // the earliest time we're rate-allowed to issue it. Used
            // by the `select!` below to race the request timer against
            // the next inbound frame — this is what enables pipelining.
            // Standby drivers issue no block work.
            let block_action: Option<PendingAction> = if !am_worker {
                None
            } else if multi_peer {
                // Pool path: claim+fetch ids inside our offered window; when
                // there's nothing left to claim there, refresh the window
                // (advance to the current shared head / re-establish context).
                // Gate on BOTH the per-peer in-flight cap (so this connection
                // never carries more outstanding than the peer expects, leaving
                // the rest of the backlog for other peers) AND the pipeline
                // low-water (so we only top up once the pipe has drained a
                // little, not on every byte received).
                let can_fetch = blocks_in_flight < inflight_cap
                    && blocks_in_flight < pipeline_low_water
                    && offered_max > 0
                    && self
                        .fetch_pool
                        .as_ref()
                        .map(|p| {
                            p.claimable_within(offered_max, POOL_READY_CAP, |id| {
                                fetched_ids.contains_key(id)
                            })
                        })
                        .unwrap_or(false);
                if can_fetch {
                    Some(PendingAction::FetchChunk)
                } else if prev_id.is_some()
                    && awaiting_inventory.is_none()
                    // Refresh our offered window once our applied head has
                    // reached the highest block this peer already offered us
                    // (`offered_max`). The peer serves blocks strictly AFTER the
                    // highest id in our locator (our head), so with head ≥
                    // offered_max the next window is entirely above offered_max —
                    // disjoint from everything currently tracked (want ∪ inflight
                    // ∪ ready ∪ expected all sit at ≤ offered_max) and from every
                    // already-applied block (≤ head). `push_wants` dedups against
                    // the live set, so the leader's `expected` can never gain a
                    // duplicate from the refresh. Refreshing while head <
                    // offered_max would send a locator below the peer's recorded
                    // `lastSyncBlockId` (a regression it rejects with
                    // BAD_PROTOCOL), so the head ≥ offered_max guard is what keeps
                    // every refresh monotonic.
                    //
                    // Critically we DON'T wait for `expected` to drain or for
                    // in-flight fetches to settle: a 2000-id window drains in
                    // seconds across the worker fleet but takes far longer to
                    // apply, so refreshing only when fully idle would let
                    // the want set empty (every worker goes idle, f→0) and only
                    // refilled in a burst once the leader finished applying the
                    // whole window. Priming the NEXT window the moment the head
                    // clears the current one keeps the want set — and the worker
                    // fan-out — continuously fed. The single-flight
                    // `awaiting_inventory` gate still prevents a duplicate
                    // outstanding locator.
                    && self.height_now().is_some_and(|head| head >= offered_max)
                    // Defer the tip re-poll so we don't re-arm the peer's
                    // needSyncFromUs (which makes it drop our tx adverts); follow
                    // via Inventory(BLOCK) adverts, re-poll only after the idle
                    // window has elapsed (stall safety).
                    && tip_repoll_after.map_or(true, |t| Instant::now() >= t)
                {
                    Some(PendingAction::AskInventory)
                } else {
                    None
                }
            } else if !pending_fetch_queue.is_empty()
                && blocks_in_flight < pipeline_low_water
            {
                Some(PendingAction::FetchChunk)
            } else if pending_fetch_queue.is_empty()
                && blocks_in_flight == 0
                && prev_id.is_some()
                && awaiting_inventory.is_none()
                // Same tip-re-poll deferral as the refresh branch above.
                && tip_repoll_after.map_or(true, |t| Instant::now() >= t)
            {
                Some(PendingAction::AskInventory)
            } else {
                None
            };
            // Tx-body fetches take the send slot only when no block work is
            // ready — both ride the same FETCH_INV_DATA bucket on the peer,
            // and a tx drain that outranked block fetches at a busy tip
            // would starve the head+1 fetch out of that bucket. Allowed for
            // every driver (standbys included): tx propagation doesn't need
            // sync eligibility.
            // An announced head+1 block this connection won the node-wide
            // slot for goes first, whatever our role; it is paced only
            // against our other FETCH_INV_DATA to this peer (the peer limits
            // SYNC_BLOCK_CHAIN and FETCH_INV_DATA separately).
            let tip_action = tip_fetch
                .filter(|t| t.sent.is_none())
                .map(|_| PendingAction::FetchTip);
            let pending: Option<PendingAction> = tip_action.or(block_action).or_else(|| {
                (!pending_tx_fetch_queue.is_empty()).then_some(PendingAction::FetchTx)
            });
            let tip_deadline: Option<tokio::time::Instant> = tip_fetch
                .and_then(|t| t.sent)
                .map(|sent| {
                    tokio::time::Instant::from_std(
                        sent + self.config.fetch_block_timeout * TIP_DELIVERY_DEADLINE_TIMEOUTS,
                    )
                });
            let action_deadline: Option<tokio::time::Instant> = pending.map(|action| {
                let since = match action {
                    PendingAction::FetchTip => last_fetch_inv_at,
                    _ => last_request_at,
                };
                match since {
                    Some(t) => tokio::time::Instant::from_std(t + REQ_MIN_INTERVAL),
                    None => tokio::time::Instant::now(),
                }
            });

            let read = tokio::select! {
                biased;
                // Send branch: fires when (a) there's work to send and
                // (b) the per-message rate-limit window has elapsed.
                // Gate the branch's inclusion on `pending.is_some()` so
                // the `unwrap`s below are sound — tokio::select! only
                // polls a branch when its `if` guard is true.
                _ = tokio::time::sleep_until(action_deadline.unwrap_or_else(tokio::time::Instant::now)),
                    if pending.is_some() =>
                {
                    last_request_at = Some(Instant::now());
                    if !matches!(pending, Some(PendingAction::AskInventory)) {
                        last_fetch_inv_at = last_request_at;
                    }
                    match pending.unwrap() {
                        PendingAction::FetchTip => {
                            let Some(mut t) = tip_fetch else { continue; };
                            // Asked again after the interval between two requests.
                            let Some(head_now) = self.height_now() else { continue };
                            if head_now >= t.num
                                || self.already_have_canonical(t.num, &t.id)
                            {
                                // Brought by another connection meanwhile.
                                tip_fetch = None;
                                if let Some(l) = &self.leadership {
                                    l.complete_tip(&t.id);
                                }
                                continue;
                            }
                            // Never ask this connection for an id twice
                            // (java drops a peer that re-requests); the
                            // history is pruned below the head, which no
                            // later request can name.
                            fetched_ids.retain(|_, n| *n >= head_now);
                            tip_requested.retain(|_, n| *n > head_now);
                            fetched_ids.insert(t.id, t.num);
                            tip_requested.insert(t.id, t.num);
                            t.sent = Some(Instant::now());
                            tip_fetch = Some(t);
                            last_block_pipeline_at = Instant::now();
                            debug!(peer, block = t.num, "fetching the announced next block");
                            if let Err(e) = tron_net::sync::send_fetch_inv_data(
                                &mut conn,
                                &[t.id.to_vec()],
                            )
                            .await
                            {
                                return PeerOutcome::PeerFailure(format!(
                                    "send_fetch_inv_data (announced block): {e}"
                                ));
                            }
                        }
                        PendingAction::FetchChunk => {
                            let to_fetch: Vec<Vec<u8>> = if multi_peer {
                                // Claim ids inside OUR peer's offered window
                                // (num ≤ offered_max), deduped across the fleet
                                // — so this FetchInvData is always in-context.
                                // Bound the claim by the remaining headroom under
                                // the per-peer in-flight cap (and the wire-batch
                                // ceiling): a worker only ever pulls up to its own
                                // cap, so a single fast peer can't vacuum the whole
                                // want set in one request — the rest stays
                                // claimable by OTHER peers in the same tick, which
                                // is what spreads the fan-out (`f`) across the
                                // fleet instead of collapsing onto one fetcher.
                                let chunk = fetch_chunk_size(
                                    blocks_in_flight,
                                    inflight_cap,
                                    FETCH_CHUNK_SIZE,
                                );
                                let claimed = self
                                    .fetch_pool
                                    .as_ref()
                                    .filter(|_| chunk > 0)
                                    .map(|p| {
                                        p.claim(
                                            conn_token,
                                            offered_max,
                                            chunk,
                                            POOL_READY_CAP,
                                            POOL_RECLAIM_AFTER,
                                            |id| fetched_ids.contains_key(id),
                                        )
                                    })
                                    .unwrap_or_default();
                                // Record every claimed id in this connection's
                                // permanent fetched history BEFORE the request
                                // goes out — re-requesting any of them on this
                                // connection is a BAD_PROTOCOL offense.
                                for id in &claimed {
                                    fetched_ids
                                        .insert(*id, BlockId::from_raw(*id).num() as i64);
                                }
                                claimed.iter().map(|id| id.to_vec()).collect()
                            } else {
                                if let Some(head_now) = self.height_now().filter(|_| self.first_advert_fetch) {
                                    fetched_ids.retain(|_, n| *n >= head_now);
                                }
                                let mut chunk = Vec::new();
                                while chunk.len() < FETCH_CHUNK_SIZE {
                                    let Some(hash) = pending_fetch_queue.pop_front() else { break };
                                    if let Ok(raw) = <[u8; 32]>::try_from(hash.as_slice()) {
                                        // Since it was queued another connection
                                        // may have brought it, or its announcement
                                        // had it asked for on this one.
                                        let num = BlockId::from_raw(raw).num() as i64;
                                        if tip_fetch.map_or(false, |t| t.id == raw)
                                            || self.already_have_canonical(num, &raw)
                                        {
                                            continue;
                                        }
                                        // An announcement that follows does not
                                        // have it asked for again.
                                        if self.first_advert_fetch {
                                            fetched_ids.insert(raw, num);
                                        }
                                    }
                                    chunk.push(hash);
                                }
                                chunk
                            };
                            if to_fetch.is_empty() {
                                // Nothing claimable right now (pool path); loop
                                // re-evaluates (may switch to AskInventory).
                                continue;
                            }
                            blocks_in_flight += to_fetch.len();
                            last_block_pipeline_at = Instant::now();
                            if let Err(e) = tron_net::sync::send_fetch_inv_data(
                                &mut conn,
                                &to_fetch,
                            )
                            .await
                            {
                                return PeerOutcome::PeerFailure(format!(
                                    "send_fetch_inv_data (pipeline): {e}"
                                ));
                            }
                        }
                        PendingAction::AskInventory => {
                            if multi_peer {
                                // Refresh our offered window from the current
                                // shared head (also (re)establishes sync context
                                // so in-window FetchInvData stays accepted).
                                let Some(summary) = self.locator(prev_id.unwrap_or(genesis)) else { continue };
                                if let Err(e) =
                                    tron_net::sync::send_sync_request(&mut conn, &summary).await
                                {
                                    return PeerOutcome::PeerFailure(format!(
                                        "send_sync_request (pool refresh): {e}"
                                    ));
                                }
                            } else {
                                // safe: pending is `AskInventory` only when prev_id is Some.
                                let id = prev_id.expect("AskInventory requires prev_id");
                                // With first-advert fetch the head may have
                                // come from another peer that this one has
                                // not caught up with: a locator of the head
                                // alone would share no block with it (java
                                // and our server close on that). The full
                                // summary always shares one.
                                let locator = match self.first_advert_fetch {
                                    true => self.locator(id),
                                    false => Some(vec![id]),
                                };
                                let Some(locator) = locator else { continue };
                                if let Err(e) =
                                    tron_net::sync::send_sync_request(&mut conn, &locator).await
                                {
                                    return PeerOutcome::PeerFailure(format!(
                                        "send_sync_request (continue): {e}"
                                    ));
                                }
                            }
                            // Single-flight: block further SyncBlockChain sends
                            // until this request's ChainInventory comes back
                            // (or the reply deadline above expires).
                            awaiting_inventory = Some(Instant::now());
                            // The deferred tip re-poll just fired; the reply
                            // decides the next state (empty -> re-arm the defer at
                            // the throttle; non-empty -> bulk sync, stays cleared).
                            tip_repoll_after = None;
                        }
                        PendingAction::FetchTx => {
                            // One bounded `FetchInvData{type=TRX}` frame
                            // (≤1000 hashes per drain; remainder waits for
                            // the next free slot).
                            if let Err(reason) = drain_tx_fetch_requests(
                                &mut conn,
                                &mut pending_tx_fetch_queue,
                            )
                            .await
                            {
                                return PeerOutcome::PeerFailure(format!(
                                    "send FetchInvData(TRX): {reason}"
                                ));
                            }
                        }
                    }
                    // Loop around to re-evaluate `pending` (we may need
                    // to queue another request immediately, e.g. when
                    // a fresh ChainInventory just landed).
                    continue;
                }
                // Standby wakeup: a non-leader otherwise blocks on the
                // 60s frame read, which is too slow to notice the leader
                // stalling. Tick every 5s so it re-checks leadership and
                // can take over promptly. Leaders skip this (their loop is
                // already driven by the constant block stream).
                _ = tokio::time::sleep(Duration::from_secs(5)), if !am_leader => {
                    continue;
                }
                // An announced block requested here and not yet delivered:
                // wake at its deadline so the loop top settles it (and frees
                // this connection for the next announcement) on time.
                _ = tokio::time::sleep_until(tip_deadline.unwrap_or_else(tokio::time::Instant::now)),
                    if tip_deadline.is_some() =>
                {
                    continue;
                }
                // Something of our own could not be read: the loop top looks again.
                _ = tokio::time::sleep(self.halt.pause_left()), if look_again => {
                    continue;
                }
                // Leader drain tick (pool path): apply blocks delivered by
                // other workers even when this leader isn't itself receiving
                // frames. Cheap no-op when nothing is ready. It is also what
                // runs a drain the `Block` arm deferred in favour of reading
                // (`leader_drains_inline`); the sleep shortens then, so steady
                // traffic cannot hold that drain off indefinitely.
                _ = tokio::time::sleep(leader_drain_tick(
                        leader_drain_deferred,
                        last_leader_drain_at.elapsed(),
                    )),
                    if multi_peer
                        && am_leader
                        && (!expected.is_empty() || !self.ready_orphans.is_empty()) =>
                {
                    if let Some(pool) = self.fetch_pool.clone() {
                        let applied = self.drain_pool(
                            &pool,
                            &mut expected,
                            peer,
                            &mut prev_id,
                            &mut last_block_ts,
                        );
                        last_leader_drain_at = Instant::now();
                        leader_drain_deferred = false;
                        // Applying pooled blocks IS liveness: a leader can spend
                        // long stretches applying blocks fetched by OTHER workers
                        // while receiving no frames on its own connection.
                        // Without this it would trip the keepalive inbound
                        // deadline and drop itself mid-progress — which left the
                        // fleet thrashing leadership and could stall sync
                        // entirely. `drain_pool` is bounded per call
                        // (see its cap) so the loop keeps servicing keepalive
                        // pings + leadership re-checks between batches.
                        if applied > 0 {
                            last_inbound_at = Instant::now();
                        }
                    }
                    continue;
                }
                // The same for the leader of a single connection while its peer is silent: the top of the
                // loop tries what waits here.
                _ = tokio::time::sleep(Duration::from_millis(250)),
                    if !multi_peer && am_leader && !self.ready_orphans.is_empty() =>
                {
                    continue;
                }
                // Keepalive tick: wake on the ping deadline so the
                // periodic Ping goes out on schedule even while parked
                // on a slow frame read. A fetch worker that fires a
                // 100-block FetchInvData and then blocks awaiting the
                // response sends the peer nothing in the meantime;
                // without this branch the ping only got serviced when
                // some OTHER timer (5s standby / 150ms leader drain) or
                // an inbound frame surfaced the loop top — landing the
                // ping late enough to trip the peer's PING_TIMEOUT and
                // churn the worker off. The loop-top check actually
                // sends the ping (and resets `last_ping_sent_at`); here
                // we just guarantee we get there in time.
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(
                    last_ping_sent_at + KEEPALIVE_INTERVAL,
                )) => {
                    continue;
                }
                // Read branch: wait up to 60s for the next frame. The
                // timeout lets us periodically wake up to re-check the
                // cap and drain the mempool even on a silent peer.
                // Private-chain tests have no external gossip to wake this loop.
                _ = tokio::time::sleep(Duration::from_millis(100)), if cfg!(feature="devnet-fast") => { continue; }
                // The persistent private network has no external gossip to
                // drive idle relays. Wake at its bounded configured interval,
                // so a1s tip deadline is not delayed until a10s keepalive.
                _ = tokio::time::sleep(self.local_poll_interval.unwrap_or(Duration::from_secs(60))),
                    if self.local_poll_interval.is_some() => { continue; }
                r = tokio::time::timeout(Duration::from_secs(60), conn.next_frame()) => r,
            };
            let frame = match read {
                Ok(Ok(Some(f))) => f,
                Ok(Ok(None)) => {
                    return PeerOutcome::PeerFailure(
                        "peer closed connection".to_string(),
                    )
                }
                Ok(Err(e)) => {
                    return PeerOutcome::PeerFailure(format!("frame: {e}"))
                }
                Err(_) => {
                    debug!("60s idle waiting for peer frame; loop continues");
                    // If a SyncBlockChain went unanswered for a full idle
                    // window, release the single-flight gate so we can retry
                    // (the peer dropped or ignored it). Largely subsumed by
                    // INVENTORY_REPLY_TIMEOUT at the loop top, but harmless.
                    awaiting_inventory = None;
                    continue;
                }
            };
            // Any frame counts as "peer alive" — refresh the keepalive
            // deadline. The dedicated Pong handler still needs to
            // exist so we don't disconnect noisy peers as "unhandled
            // frame type", but for liveness the frame-arrival itself
            // is the signal.
            last_inbound_at = Instant::now();

            // Mirror the bump on the shared NodeStatisticsTable + the
            // live peer registry so the resilience scheduler sees this
            // peer as recently-interactive.
            let now_ms = crate::node_statistics::unix_now_ms();
            if let Some(stats) = &self.node_statistics {
                stats.touch(peer).await;
            }
            if let Some(reg) = &self.peer_registry {
                reg.touch(peer, |s| s.last_interactive_ms = now_ms);
            }

            // Per-frame-type rate limit (`meter_frame`). Registered types
            // (SYNC_BLOCK_CHAIN, FETCH_INV_DATA, P2P_DISCONNECT) gate
            // through a token bucket; unregistered types pass unlimited.
            // A request the peer waits on and asks only once is answered
            // late, never dropped; the rest over the limit are dropped.
            match meter_frame(&p2p_rate_limiter, &frame).await {
                Metered::Pass => {}
                Metered::Delayed(wait) => {
                    if let Some(m) = &self.metrics {
                        m.inc_p2p_rate_limited();
                        m.inc_p2p_rate_delayed();
                    }
                    debug!(
                        peer,
                        ty = ?frame.ty,
                        wait_ms = wait.as_millis() as u64,
                        "P2P rate limit: let through to handling after a wait"
                    );
                }
                Metered::Dropped => {
                    if let Some(m) = &self.metrics {
                        m.inc_p2p_rate_limited();
                    }
                    debug!(peer, ty = ?frame.ty, "P2P rate limit: dropping frame");
                    continue;
                }
                Metered::Close => {
                    if let Some(m) = &self.metrics {
                        m.inc_p2p_rate_limited();
                    }
                    return PeerOutcome::PeerFailure(format!(
                        "peer's {:?} exceeded the rate limit; disconnecting (java BAD_PROTOCOL)",
                        frame.ty
                    ));
                }
            }

            // M-22b: trace every inbound frame so the exact post-handshake
            // exchange with a peer that then rejects us is visible (run with
            // `RUST_LOG=tron_node::sync=debug`). Pairs with the outbound
            // "sent SyncBlockChain locator" / fetch logs.
            debug!(peer, frame = ?frame.ty, len = frame.payload.len(), "rx frame");

            match frame.ty {
                MessageType::Inventory => {
                    // Adv broadcast from peer: java-tron's `AdvService`
                    // wraps new blocks (and pending txs) in
                    // `InventoryMessage` (proto `Inventory`,
                    // wire type 0x06). This is the actual live-tip
                    // notification path — when peer learns of a new
                    // block and we're in its adv-eligible bucket
                    // (`!needSyncFromPeer && !needSyncFromUs`), it
                    // sends us an `Inventory{type=BLOCK, ids=[hash]}`.
                    // The `Inventory` proto is shaped differently from
                    // `BlockInventory`: `ids` is a flat
                    // `Vec<Vec<u8>>` (raw 32-byte hashes), not the
                    // `{hash, number}` pair list used by sync.
                    let inv =
                        match tron_proto::decode_lenient::<tron_proto::Inventory>(&frame.payload) {
                            Ok(i) => i,
                            Err(e) => {
                                warn!(error = %e, "decode Inventory");
                                continue;
                            }
                        };
                    let is_block = inv.r#type
                        == tron_proto::inventory::InventoryType::Block as i32;
                    debug!(
                        ids = inv.ids.len(),
                        ty = inv.r#type,
                        is_block,
                        "Inventory (adv) received"
                    );
                    if is_block {
                        // Live-tip adv path: gate every hash through
                        // FetchBlockScheduler (single-slot, head+1
                        // only). Bulk-sync goes through the
                        // BlockChainInventory branch below — that path
                        // bypasses the scheduler intentionally.
                        let Some(head) = self.height_now() else {
                            // Which of them is the next one cannot be told. The peer is asked for its list
                            // instead, when it can.
                            tip_repoll_after = None;
                            continue;
                        };
                        let now_ms = std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .map(|d| d.as_millis() as u64)
                            .unwrap_or(0);
                        for hash in inv.ids {
                            if hash.len() != 32 {
                                continue;
                            }
                            let mut raw = [0u8; 32];
                            raw.copy_from_slice(&hash);
                            let id = BlockId::from_raw(raw);
                            let block_num = id.num() as i64;
                            // Track this peer's currency + raise the shared
                            // network-tip estimate, bounded to a sane window
                            // above our head so a bogus far-future advert can't
                            // poison leader preemption.
                            if block_num <= head + SANE_TIP_AHEAD {
                                my_peer_tip = my_peer_tip.max(block_num);
                                ahead_peer.note_advertised(block_num);
                                if let Some(l) = &self.leadership {
                                    l.observe_network_tip(block_num);
                                }
                            }
                            // Competing fork block at/below our head (a
                            // DIFFERENT id than what we hold): the head+1
                            // scheduler gate would drop it, but it's the
                            // advert-path analogue of the ChainInventory fork
                            // fetch — route it like a head+1 dispatch
                            // so khaos can build the rival branch and reorg.
                            if block_num <= head
                                && !self.already_have_canonical(block_num, &raw)
                            {
                                if multi_peer {
                                    if am_leader && expected.is_empty() {
                                        if let Some(pool) = &self.fetch_pool {
                                            let new =
                                                pool.push_wants([(block_num, raw)]);
                                            if !new.is_empty() {
                                                offered_max =
                                                    offered_max.max(block_num);
                                            }
                                            for nid in new {
                                                expected.push_back(nid);
                                            }
                                        }
                                    }
                                } else if !self.first_advert_fetch || am_worker {
                                    pending_fetch_queue.push_back(hash);
                                }
                                continue;
                            }
                            // First-advert fetch: whichever connection hears
                            // of head+1 first takes the node-wide slot and
                            // fetches it from its own peer — only an id this
                            // peer announced, never twice on this connection.
                            if self.first_advert_fetch {
                                if let Some(l) = &self.leadership {
                                    if tip_ignored_until.map_or(false, |t| Instant::now() < t)
                                        || tip_fetch.is_some()
                                        || fetched_ids.contains_key(&raw)
                                    {
                                        continue;
                                    }
                                    match l.claim_tip(
                                        block_num,
                                        raw,
                                        head,
                                        &tip_holder,
                                        self.config.fetch_block_timeout,
                                    ) {
                                        crate::fetch_block::FetchDecision::Dispatch => {
                                            tip_fetch = Some(TipFetch {
                                                id: raw,
                                                num: block_num,
                                                sent: None,
                                            });
                                        }
                                        _ => debug!(
                                            block_num,
                                            head,
                                            "announced block not next or taken by another connection"
                                        ),
                                    }
                                    continue;
                                }
                            }
                            match fetch_block_scheduler.try_fetch(
                                block_num,
                                raw,
                                peer,
                                head,
                                now_ms,
                            ) {
                                crate::fetch_block::FetchDecision::Dispatch => {
                                    if multi_peer {
                                        // Pool path: `pending_fetch_queue` is
                                        // never drained here, so queueing the
                                        // hash would leak it forever AND leave
                                        // tip-following purely poll-based
                                        // (SyncBlockChain refresh every ~3s).
                                        // Instead the LEADER routes the adv'd
                                        // head+1 straight into the pool +
                                        // apply queue, cutting tip latency to
                                        // one fetch round-trip. Only when
                                        // `expected` is empty (the normal
                                        // at-tip state) so the apply queue
                                        // stays chain-ordered; `push_wants`
                                        // dedups against the pool. Fetching an
                                        // advertised hash is in-context for
                                        // this peer even past its sync window
                                        // (java-tron allows adv fetches), so
                                        // raising `offered_max` to a block the
                                        // peer itself advertised is safe.
                                        // Workers drop the adv: only the
                                        // leader defines the apply order, and
                                        // a want no leader expects would just
                                        // rot in `ready`.
                                        if am_leader && expected.is_empty() {
                                            if let Some(pool) = &self.fetch_pool {
                                                let new =
                                                    pool.push_wants([(block_num, raw)]);
                                                if !new.is_empty() {
                                                    offered_max =
                                                        offered_max.max(block_num);
                                                }
                                                for nid in new {
                                                    expected.push_back(nid);
                                                }
                                            }
                                        }
                                    } else {
                                        pending_fetch_queue.push_back(hash);
                                    }
                                }
                                crate::fetch_block::FetchDecision::Defer
                                | crate::fetch_block::FetchDecision::NotNextBlock => {
                                    debug!(
                                        block_num,
                                        head,
                                        "fetch_block_scheduler dropped adv hash"
                                    );
                                }
                            }
                        }
                    } else {
                        // Tx inventory (type=TRX). See
                        // `process_tx_inventory_advertise`.
                        process_tx_inventory_advertise(
                            &inv.ids,
                            self.mempool.as_deref(),
                            &mut peer_adv_receive,
                            &mut peer_adv_receive_order,
                            &mut pending_tx_fetch_queue,
                            MAX_PEER_ADV_RECEIVE,
                        );
                    }
                }
                MessageType::BlockInventory => {
                    // Legacy / defensive path. Current mainnet
                    // java-tron does not emit type 0x12 directly —
                    // `SyncBlockChainMessage` (0x08) inherits from
                    // `BlockInventoryMessage` but always overrides the
                    // wire type. Kept as a no-op-style queue push in
                    // case a forked peer emits the bare form.
                    let raw = frame.payload.clone();
                    let inv =
                        match tron_proto::decode_lenient::<tron_proto::BlockInventory>(&frame.payload) {
                            Ok(i) => i,
                            Err(e) => {
                                let hex_preview = hex::encode(
                                    &raw[..raw.len().min(64)],
                                );
                                warn!(
                                    error = %e,
                                    len = raw.len(),
                                    hex_head = %hex_preview,
                                    "decode BlockInventory"
                                );
                                continue;
                            }
                        };
                    debug!(
                        ids = inv.ids.len(),
                        ty = inv.r#type,
                        "BlockInventory; queueing (legacy path)"
                    );
                    // Same single-slot gate as Inventory(BLOCK) above.
                    // BlockInventory carries `BlockId{hash, num}` pairs
                    // directly so we don't need to decode the num from
                    // the hash prefix; use the explicit field.
                    let Some(head) = self.height_now() else {
                        tip_repoll_after = None;
                        continue;
                    };
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as u64)
                        .unwrap_or(0);
                    for b in inv.ids.iter() {
                        if b.hash.len() != 32 {
                            continue;
                        }
                        let mut raw = [0u8; 32];
                        raw.copy_from_slice(&b.hash);
                        // Competing fork block at/below head — advert-path
                        // analogue of the ChainInventory fork fetch; see the
                        // Inventory(BLOCK) arm above.
                        if b.number <= head
                            && !self.already_have_canonical(b.number, &raw)
                        {
                            if multi_peer {
                                if am_leader && expected.is_empty() {
                                    if let Some(pool) = &self.fetch_pool {
                                        let new = pool.push_wants([(b.number, raw)]);
                                        if !new.is_empty() {
                                            offered_max = offered_max.max(b.number);
                                        }
                                        for nid in new {
                                            expected.push_back(nid);
                                        }
                                    }
                                }
                            } else if !self.first_advert_fetch || am_worker {
                                pending_fetch_queue.push_back(b.hash.clone());
                            }
                            continue;
                        }
                        // First-advert fetch, as in the Inventory(BLOCK) arm.
                        if self.first_advert_fetch {
                            if let Some(l) = &self.leadership {
                                if BlockId::from_raw(raw).num() as i64 != b.number
                                    || tip_ignored_until.map_or(false, |t| Instant::now() < t)
                                    || tip_fetch.is_some()
                                    || fetched_ids.contains_key(&raw)
                                {
                                    continue;
                                }
                                if l.claim_tip(
                                    b.number,
                                    raw,
                                    head,
                                    &tip_holder,
                                    self.config.fetch_block_timeout,
                                ) == crate::fetch_block::FetchDecision::Dispatch
                                {
                                    tip_fetch = Some(TipFetch {
                                        id: raw,
                                        num: b.number,
                                        sent: None,
                                    });
                                }
                                continue;
                            }
                        }
                        match fetch_block_scheduler.try_fetch(
                            b.number,
                            raw,
                            peer,
                            head,
                            now_ms,
                        ) {
                            crate::fetch_block::FetchDecision::Dispatch => {
                                // Same routing as the Inventory(BLOCK) arm
                                // above — see the rationale there.
                                if multi_peer {
                                    if am_leader && expected.is_empty() {
                                        if let Some(pool) = &self.fetch_pool {
                                            let new =
                                                pool.push_wants([(b.number, raw)]);
                                            if !new.is_empty() {
                                                offered_max = offered_max.max(b.number);
                                            }
                                            for nid in new {
                                                expected.push_back(nid);
                                            }
                                        }
                                    }
                                } else {
                                    pending_fetch_queue.push_back(b.hash.clone());
                                }
                            }
                            crate::fetch_block::FetchDecision::Defer
                            | crate::fetch_block::FetchDecision::NotNextBlock => {
                                debug!(
                                    block_num = b.number,
                                    head,
                                    "fetch_block_scheduler dropped legacy adv hash"
                                );
                            }
                        }
                    }
                }
                MessageType::BlockChainInventory => {
                    // Peer's response to our `SyncBlockChain`. Carries
                    // up to `SYNC_FETCH_BATCH_NUM` (2000) block ids
                    // starting at the unfork point (first id is our
                    // last-shared block; skip it). Queue the rest; the
                    // select! send branch drains them in 100-id chunks
                    // per the peer's MAX_BLOCK_FETCH_PER_PEER cap.
                    let chain_inv =
                        match tron_proto::decode_lenient::<tron_proto::ChainInventory>(&frame.payload) {
                            Ok(c) => c,
                            Err(e) => {
                                warn!(error = %e, "decode ChainInventory");
                                // The reply DID arrive (just undecodable) —
                                // re-open the single-flight gate now rather
                                // than wedging until its deadline.
                                awaiting_inventory = None;
                                continue;
                            }
                        };
                    // The outstanding SyncBlockChain has been answered — we
                    // may issue the next one once this window drains.
                    awaiting_inventory = None;
                    let appended: usize;
                    if multi_peer {
                        // Our peer's offered window ceiling = highest block it
                        // listed; we only ever fetch ids ≤ this from it.
                        if let Some(last) = chain_inv.ids.last() {
                            offered_max = offered_max.max(last.number);
                        }
                        // Housekeeping: prune fetched-history entries at/below
                        // the applied head — dead weight on a long-lived
                        // connection. (A re-offered fork block at head with a
                        // different id may be re-fetched; harmless — idempotent
                        // and pool-deduped.)
                        // The list itself is good without it; what this peer is worth is not judged then.
                        let head_now = self.height_now();
                        if let Some(head) = head_now {
                            fetched_ids.retain(|_, n| *n >= head);
                        }
                        // Remember OUR offered window (leader and worker
                        // alike) for a potential leadership takeover — see
                        // `my_window` at its declaration. Replaced wholesale
                        // each window.
                        my_window.clear();
                        for b in chain_inv.ids.iter().skip(1) {
                            if b.hash.len() == 32 {
                                let mut id = [0u8; 32];
                                id.copy_from_slice(&b.hash);
                                my_window.push((b.number, id));
                                if BlockId::from_raw(id).num() as i64 == b.number {
                                    ahead_peer.note_advertised(b.number);
                                    // A listed block is shown, like an
                                    // advertised one: it counts for this
                                    // peer's currency and the network tip,
                                    // inside the same sane window.
                                    if head_now.is_some_and(|head| b.number > head && b.number <= head + SANE_TIP_AHEAD) {
                                        my_peer_tip = my_peer_tip.max(b.number);
                                        if let Some(l) = &self.leadership {
                                            l.observe_network_tip(b.number);
                                        }
                                    }
                                }
                            }
                        }
                        if am_leader {
                            // Leader defines the canonical fetch set (pool
                            // `want`) and the apply order (`expected`). Workers
                            // (incl. this leader) claim from `want` within their
                            // own window.
                            //
                            // Two filters keep the apply queue sound:
                            //   * skip ids we already hold canonically
                            //     (`already_have_canonical`, by id not height):
                            //     a stale-head takeover must not re-enqueue
                            //     already-applied blocks, but a DIFFERENT id at
                            //     a height we hold (a fork at/below head) IS
                            //     fetched so khaos can build the rival branch
                            //     and reorg; a `num > head` filter would drop
                            //     exactly that block.
                            //   * extend `expected` ONLY with ids `push_wants`
                            //     newly inserted — ids the pool already tracks
                            //     are already in `expected` (the takeover
                            //     rebuild put them there), and a duplicate
                            //     `expected` entry wedges the drain forever
                            //     (its body can only be taken once).
                            let wants: Vec<(i64, [u8; 32])> = my_window
                                .iter()
                                .filter(|(n, id)| !self.already_have_canonical(*n, id))
                                .copied()
                                .collect();
                            appended = wants.len();
                            if let Some(pool) = &self.fetch_pool {
                                for nid in pool.push_wants(wants) {
                                    expected.push_back(nid);
                                }
                            }
                        } else {
                            appended = chain_inv.ids.len().saturating_sub(1);
                        }
                    } else {
                        let head_now = self.height_now();
                        for b in chain_inv.ids.iter().skip(1) {
                            if let Ok(raw) = <[u8; 32]>::try_from(b.hash.as_slice()) {
                                if BlockId::from_raw(raw).num() as i64 == b.number {
                                    ahead_peer.note_advertised(b.number);
                                    my_peer_tip = my_peer_tip.max(b.number);
                                    // A listed block counts for the network
                                    // tip as on the pool path, inside the
                                    // same sane window above our head.
                                    if head_now.is_some_and(|head| b.number > head && b.number <= head + SANE_TIP_AHEAD) {
                                        if let Some(l) = &self.leadership {
                                            l.observe_network_tip(b.number);
                                        }
                                    }
                                }
                                // A peer behind us lists what we have above
                                // the last block of ours it found in the
                                // locator; java `ChainInventoryMsgHandler`
                                // drops those too.
                                if self.already_have_canonical(b.number, &raw) {
                                    continue;
                                }
                            }
                            pending_fetch_queue.push_back(b.hash.clone());
                        }
                        appended = pending_fetch_queue.len();
                    }
                    // Resilience-policy input: an empty window with nothing
                    // remaining means we're caught up to this peer — we no
                    // longer need sync FROM it (java-tron's needSyncFromPeer).
                    if let Some(reg) = &self.peer_registry {
                        let caught_up = appended == 0 && chain_inv.remain_num == 0;
                        // The list begins at the last block of ours the peer has.
                        let shared = chain_inv.ids.first().and_then(|b| {
                            let id = <[u8; 32]>::try_from(b.hash.as_slice()).ok()?;
                            self.already_have_canonical(b.number, &id).then(|| BlockId::from_raw(id))
                        });
                        reg.touch(peer, |s| {
                            s.need_sync_from_peer = !caught_up;
                            s.block_both_have = shared.or(s.block_both_have);
                        });
                    }
                    debug!(
                        queued = appended,
                        remain = chain_inv.remain_num,
                        "ChainInventory queued"
                    );
                    // An empty inventory + `remain_num=0` means the peer
                    // says "you're caught up" — there are no blocks after
                    // our common ancestor. New tip blocks arrive via
                    // Inventory adverts, NOT this loop, so throttle before
                    // the outer loop's AskInventory branch re-fires;
                    // otherwise it spins at `REQ_MIN_INTERVAL` (~0.4s) and
                    // hammers the peer with empty round-trips. Every caught-up
                    // peer does this, and every dead-end peer we briefly lead
                    // from.
                    let contradicted = |our_head: &i64| {
                        inventory_contradicts_announced_head(chain_inv.ids.len(), chain_inv.remain_num, peer_head, *our_head)
                    };
                    if let Some(our_head) = self.height_now().filter(contradicted) {
                        // The peer's Hello put its head above ours, yet it
                        // lists nothing after our head. It can never feed
                        // us, while its claimed head keeps it retained as an
                        // "ahead" peer and eligible to lead: as leader it
                        // answers every re-poll the same way and the node
                        // stands still behind the tip with real offers from
                        // other connections unused. Drop it and skip it in
                        // rotation.
                        info!(
                            peer,
                            announced_head = peer_head,
                            our_head,
                            "peer announced a head above ours but offers no block after \
                             our head; dropping it and rotating"
                        );
                        if let Some(ps) = &self.peer_state {
                            ps.mark_avoid(peer, crate::peer_state::AVOID_BEHIND_MS);
                        }
                        if am_leader {
                            self.release_leadership(peer);
                        }
                        return PeerOutcome::CaughtUp;
                    }
                    if appended == 0 && chain_inv.remain_num == 0 {
                        // This peer has nothing after our head. While that
                        // holds, a peer that announced a higher head may
                        // take the lead after a short grace.
                        if am_leader {
                            if let Some(l) = &self.leadership {
                                l.note_exhausted(peer);
                            }
                        }
                        // Dead-end detection: an empty inventory means we've
                        // caught up to THIS peer's head. If our head is still
                        // far behind wall-clock, this peer is a laggard/lite
                        // node that can't get us to the tip — don't sit on it
                        // for a full LEADERSHIP_STALE window. Release the
                        // leadership slot and rotate to another peer (which
                        // may be at the tip), instead of spinning empty
                        // round-trips against a dead-end. At/near the tip
                        // (head recent) this never fires, so caught-up peers
                        // are retained and feed us new blocks via adverts.
                        let behind_ms =
                            crate::node_statistics::unix_now_ms() as i64 - last_block_ts;
                        if am_leader
                            && last_block_ts > 0
                            && behind_ms > DEAD_END_LAG_MS
                            && self.height_now().is_some_and(|head| !ahead_peer.should_retain(head, Instant::now()))
                        {
                            info!(
                                peer,
                                behind_s = behind_ms / 1000,
                                "dead-end peer: caught up to it but still behind the tip; \
                                 releasing leadership and rotating to find a peer at the tip"
                            );
                            // It handshook eligible but can't feed our
                            // catch-up — same avoid-cooldown as a behind-at-
                            // handshake peer, so rotation (this driver AND the
                            // rest of the fleet) skips it instead of re-dialing
                            // it straight into its post-disconnect ban window.
                            if let Some(ps) = &self.peer_state {
                                ps.mark_avoid(peer, crate::peer_state::AVOID_BEHIND_MS);
                            }
                            self.release_leadership(peer);
                            return PeerOutcome::CaughtUp;
                        }
                        // Caught up to this peer. Don't block-sleep + re-poll
                        // every tail_interval — that re-arms the peer's
                        // needSyncFromUs and gets our tx adverts dropped. Defer
                        // the next SyncBlockChain re-poll; new tip blocks arrive
                        // via Inventory(BLOCK) adverts (the READ branch keeps
                        // running) and our tx adverts are accepted in the meantime.
                        tip_repoll_after = Some(Instant::now() + self.tip_repoll_interval());
                        offer_local_txs = true;
                    }
                }
                MessageType::Block => {
                    // Retain the raw wire bytes before prost consumes them on
                    // decode — `accept_block` validates `txTrieRoot` against
                    // these original bytes. `Bytes::clone` is a cheap
                    // refcount bump.
                    //
                    // They are java's: what java leaves out of a block it
                    // receives (`BlockCapsule.sanitize`) is not checked, stored
                    // or relayed here either.
                    let received = frame.payload;
                    let knows_pq = tron_chainbase::fork::chain_knows_pq();
                    let Some((block, kept)) = tron_types::wire::receive_block(&received, knows_pq) else {
                        warn!(%peer, "a Block message that cannot be read");
                        continue;
                    };
                    let received_len = received.len();
                    let raw_block_bytes = kept.map_or(received, Bytes::from);
                    let block_num = block
                        .block_header
                        .as_ref()
                        .and_then(|h| h.raw_data.as_ref())
                        .map(|r| r.number)
                        .unwrap_or(-1);
                    // java `BlockMsgHandler.processMessage` opens with two
                    // cheap admission checks — oversize message, and a
                    // timestamp a full slot or more in the future — and raises
                    // BAD_MESSAGE on either before the block reaches any
                    // handler. Applying the same bounds keeps our fork tree in
                    // step with our peers': a block every java node dropped
                    // must not become a branch we could reorg onto.
                    let block_ts = block
                        .block_header
                        .as_ref()
                        .and_then(|h| h.raw_data.as_ref())
                        .map(|r| r.timestamp)
                        .unwrap_or(0);
                    if let Err(e) = tron_consensus::check_block_message_admission(
                        received_len,
                        block_ts,
                        now_ms as i64,
                    ) {
                        warn!(num = block_num, %peer, error = %e, "reject inbound block");
                        continue;
                    }
                    let tx_count = block.transactions.len();
                    // The block pipeline is alive on this connection.
                    last_block_pipeline_at = Instant::now();
                    // Resilience-policy input: when our latest block arrived
                    // (java-tron's `block_recv_ms`) — the isolation-breakout
                    // rule fires only when NO peer has delivered one recently.
                    if let Some(reg) = &self.peer_registry {
                        reg.note_block(now_ms);
                        let id = block_id_from_block(&block).ok();
                        reg.touch(peer, |s| {
                            s.block_recv_ms = now_ms;
                            s.block_both_have = id.or(s.block_both_have);
                        });
                    }
                    // Release the live-tip single-slot scheduler if the
                    // arriving block matches the in-flight adv fetch.
                    // Bulk-sync arrivals (which don't go through the
                    // scheduler) leave the slot alone via the matching
                    // hash check inside `complete_if_matches`.
                    if let Ok(id) = block_id_from_block(&block) {
                        fetch_block_scheduler.complete_if_matches(id.as_bytes());
                        if self.first_advert_fetch {
                            if let Some(l) = &self.leadership {
                                l.complete_tip(id.as_bytes());
                            }
                        }
                    }
                    // Tip-test / follow-tip mode short-circuit: just count +
                    // display. No validation, no execution, no fork tree, no
                    // store write. The point is to observe the live block tail
                    // streaming in, not to apply it (we hold no state).
                    //
                    // We DO advance `prev_id` to the highest received
                    // block so the outer loop's `AskInventory` branch
                    // fires when the fetch queue drains — that's what
                    // keeps the peer streaming us more inventory
                    // instead of dropping us as "client done" after
                    // the first 100-block batch.
                    if self.config.tip_test || self.config.follow_tip {
                        self.stats.blocks_applied += 1;
                        if let Some(m) = &self.metrics {
                            m.inc_blocks_applied();
                        }
                        blocks_in_flight = blocks_in_flight.saturating_sub(1);
                        if let Ok(id) = block_id_from_block(&block) {
                            prev_id = Some(id);
                            // Follow-tip: advance the spoofed head pointer to
                            // this block as we display it. We hold no state, so
                            // "head" is purely the advertised cursor — but it
                            // must track the tip for the live-tail mechanics to
                            // work: the `Inventory(BLOCK)` adv path only fetches
                            // `head + 1`, and the window-refresh gate waits for
                            // `head >= offered_max`. Without advancing it, head
                            // would freeze at the initial spoof and we'd stall
                            // after the first live block. Only ever moves
                            // forward (a late/duplicate lower block is ignored),
                            // mirroring a real head pointer. tip_test
                            // bulk-fetches, without the head+1 gate.
                            if self.config.follow_tip && self.height_now().is_some_and(|head| block_num > head) {
                                let dp = DynamicPropertiesStore::new(
                                    self.state.dyn_props.clone(),
                                );
                                dp.save_latest_block_header_number(block_num);
                                dp.save_latest_block_header_hash(id.as_bytes());
                                last_block_ts = block
                                    .block_header
                                    .as_ref()
                                    .and_then(|h| h.raw_data.as_ref())
                                    .map(|r| r.timestamp)
                                    .unwrap_or(last_block_ts);
                            }
                        }
                        if let Some(explore) = &self.explore {
                            // `--explore` dashboard: fold this block into the
                            // shared session stats (deduped by number across
                            // all drivers). The renderer task paints it; no
                            // per-block log line (it would corrupt the frame).
                            let now_ms = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .map(|d| d.as_millis() as i64)
                                .unwrap_or(0);
                            explore.observe_block(&block, &raw_block_bytes, block_num, peer, now_ms);
                        } else if self.config.follow_tip {
                            // Polished live-view line for the follow-tip demo.
                            // Every block by default (progress_log_interval
                            // gates frequency only when set >1). Shows the
                            // advancing tip height, tx count, and block age.
                            self.log_follow_tip_block(&block, block_num, tx_count, peer);
                        } else if self.config.progress_log_interval > 0
                            && self.stats.blocks_applied
                                % self.config.progress_log_interval
                                == 0
                        {
                            info!(
                                tip_test = true,
                                peer = peer,
                                block = block_num,
                                txs = tx_count,
                                received = self.stats.blocks_applied,
                                "tip-test block received"
                            );
                        }
                        continue;
                    }
                    // A head+1 block fetched on its announcement: applied
                    // here under the fleet apply lock whatever our role — the
                    // shared fork tree and the canonical-id check make a
                    // block another connection already brought a no-op.
                    let tip_block = block_id_from_block(&block)
                        .ok()
                        .filter(|id| tip_requested.remove(id.as_bytes()).is_some());
                    if let Some(id) = tip_block {
                        if matches!(tip_fetch, Some(t) if t.id == *id.as_bytes()) {
                            tip_fetch = None;
                        }
                        if self.already_have_canonical(block_num, id.as_bytes()) {
                            continue;
                        }
                        let head_before_apply = self.height_now();
                        let raw = raw_block_bytes.clone();
                        let disposition = tron_rpc::blocking::run_in_place(|| {
                            let lead = self.leadership.clone();
                            let _apply_guard = lead.as_ref().map(|l| l.lock_apply());
                            self.apply_block(
                                &block,
                                raw_block_bytes,
                                block_num,
                                peer,
                                &mut prev_id,
                                &mut last_block_ts,
                            )
                        });
                        match disposition {
                            BlockDisposition::Applied => {
                                tip_strikes = 0;
                                if let Some(head) = head_before_apply {
                                    ahead_peer.note_requested_block(block_num, head, Instant::now());
                                }
                                if let Some(l) = self.leadership.clone() {
                                    l.note_tip_source(*id.as_bytes(), peer);
                                    let streak = l.note_first_delivery(peer);
                                    if !am_leader && streak >= TIP_FIRST_DELIVERIES_TO_LEAD {
                                        let from = l.leader().unwrap_or_default();
                                        if l.try_preempt(peer, PREEMPT_COOLDOWN) {
                                            info!(
                                                peer,
                                                from = from.as_str(),
                                                block = block_num,
                                                first_in_a_row = streak,
                                                "block source changed: this peer keeps bringing the next block first"
                                            );
                                        }
                                    }
                                }
                            }
                            BlockDisposition::Failed(_) => {
                                tip_strikes += 1;
                                if tip_strikes >= FORK_PEER_STRIKE_LIMIT {
                                    tip_strikes = 0;
                                    tip_ignored_until = Some(
                                        Instant::now()
                                            + Duration::from_millis(FORK_PEER_COOLDOWN_MS),
                                    );
                                    info!(peer, "peer's announced blocks keep failing; \
                                        ignoring its announcements for a while");
                                }
                            }
                            BlockDisposition::StorageFailed(_) => self.keep_for_later(block, raw, am_leader),
                            BlockDisposition::Known | BlockDisposition::Churn(_) => {}
                        }
                        continue;
                    }
                    // Multi-peer pool path: every worker (leader or standby)
                    // deposits the block it fetched into the shared pool; only
                    // the leader applies, draining the pool in chain order.
                    // Decrement the in-flight counter only for blocks WE
                    // requested on this connection — an unsolicited push (a
                    // fast-forward relay, a broadcast) must not drift the
                    // counter below the true outstanding count, or the
                    // pipeline gate over-fetches past its depth.
                    if multi_peer {
                        if let Ok(id) = block_id_from_block(&block) {
                            if fetched_ids.contains_key(id.as_bytes()) {
                                if let Some(head) = self.height_now() {
                                    ahead_peer.note_requested_block(block_num, head, Instant::now());
                                }
                                blocks_in_flight = blocks_in_flight.saturating_sub(1);
                            }
                            if let Some(pool) = &self.fetch_pool {
                                pool.deliver(*id.as_bytes(), raw_block_bytes.to_vec());
                            }
                        }
                        if am_leader {
                            // Read before draining while the peer still owes
                            // us blocks: its remaining frames are already
                            // written, and a drain here would keep us off the
                            // socket for up to `MAX_DRAIN_TIME` per frame.
                            // The drain tick picks the deferred work up.
                            if !leader_drains_inline(
                                blocks_in_flight,
                                last_leader_drain_at.elapsed(),
                            ) {
                                leader_drain_deferred = true;
                            } else if let Some(pool) = self.fetch_pool.clone() {
                                self.drain_pool(
                                    &pool,
                                    &mut expected,
                                    peer,
                                    &mut prev_id,
                                    &mut last_block_ts,
                                );
                                last_leader_drain_at = Instant::now();
                                leader_drain_deferred = false;
                            }
                        }
                        continue;
                    }
                    // Single-peer path: standby drivers don't apply blocks —
                    // the active syncer owns the head. We shouldn't receive any
                    // (we never requested), but drop defensively so a
                    // late-arriving or broadcast block can't race the shared
                    // head and spawn spurious unlinked/parent rejections.
                    if !am_leader {
                        blocks_in_flight = blocks_in_flight.saturating_sub(1);
                        debug!(
                            peer,
                            block = block_num,
                            "standby; dropping block (active syncer owns the head)"
                        );
                        continue;
                    }
                    let head_before_apply = self.height_now();
                    let raw = raw_block_bytes.clone();
                    // Single-block apply (steady-state near-tip path).
                    // Same offload rationale as `drain_pool`: keep the
                    // synchronous apply off the async worker so it can't
                    // starve the co-located RPC accept loop (no-op off the
                    // multi-threaded runtime; see `tron_rpc::blocking`).
                    let disposition = tron_rpc::blocking::run_in_place(|| {
                        // Fleet single-applier lock, held across the apply. No
                        // pipeline on this path, so the commit is synchronous
                        // and one block wide is the right granularity. `lead`
                        // is a local Arc clone so the guard does not borrow
                        // `self`.
                        let lead = self.leadership.clone();
                        let _apply_guard = lead.as_ref().map(|l| l.lock_apply());
                        self.apply_block(
                            &block,
                            raw_block_bytes,
                            block_num,
                            peer,
                            &mut prev_id,
                            &mut last_block_ts,
                        )
                    });
                    // The leader brought this block: it breaks any run of
                    // first deliveries by another connection.
                    if self.first_advert_fetch && disposition == BlockDisposition::Applied {
                        if let (Some(l), Ok(id)) = (&self.leadership, block_id_from_block(&block)) {
                            l.note_tip_source(*id.as_bytes(), peer);
                            l.note_first_delivery(peer);
                        }
                    }
                    if let Ok(id) = block_id_from_block(&block) {
                        if self.already_have_canonical(block_num, id.as_bytes()) {
                            if let Some(head) = head_before_apply {
                                ahead_peer.note_requested_block(block_num, head, Instant::now());
                            }
                        }
                    }
                    // Count *every* Block frame received (including
                    // rejected ones), not just accepted ones — a peer
                    // that sent us a bad block still consumed one of
                    // our in-flight slots, and if we only counted
                    // accepted ones we'd stall whenever validation
                    // rejected anything. The select! send branch
                    // re-evaluates `pending` on the next loop turn and
                    // issues the next request when the rate window
                    // re-opens (or immediately if we've crossed the
                    // pipeline low-water mark).
                    blocks_in_flight = blocks_in_flight.saturating_sub(1);
                    if matches!(disposition, BlockDisposition::StorageFailed(_)) {
                        self.keep_for_later(block, raw, am_leader);
                    }
                }
                MessageType::P2pPing => {
                    // java-tron's app-level Ping/Pong payload is the
                    // single byte 0xC0 (RLP empty list). An empty
                    // payload triggers BAD_MESSAGE from the parser.
                    //
                    // A send failure is fatal for the whole pass: with the
                    // bounded send, an error can mean a PARTIAL frame went
                    // out, and any further write on this connection would
                    // feed the peer garbage mid-stream.
                    if let Err(e) = conn
                        .send_frame(Frame {
                            ty: MessageType::P2pPong,
                            payload: Bytes::from_static(&[0xC0]),
                        })
                        .await
                    {
                        return PeerOutcome::PeerFailure(format!("send P2pPong: {e}"));
                    }
                }
                MessageType::Libp2pKeepAlivePing => {
                    // libp2p KeepAlivePong carries a `KeepAliveMessage`
                    // proto with a fresh timestamp. The peer's
                    // `PongMessage.valid()` requires `ts > 0` AND
                    // `ts <= now + NETWORK_TIME_DIFF` — an empty
                    // payload parses as ts=0 and fails with BAD_MESSAGE
                    // (libp2p disconnect reason 11). The same happens to
                    // a timestamp more than a second ahead of the peer's
                    // clock, so it is backdated (`tron_net::keepalive`).
                    let pong = tron_proto::libp2p::KeepAliveMessage {
                        timestamp: tron_net::keepalive::keepalive_timestamp_ms(),
                    };
                    // Fatal on failure — same partial-frame rationale as the
                    // P2pPong reply above.
                    if let Err(e) = conn
                        .send_frame(Frame {
                            ty: MessageType::Libp2pKeepAlivePong,
                            payload: Bytes::from(pong.encode_to_vec()),
                        })
                        .await
                    {
                        return PeerOutcome::PeerFailure(format!(
                            "send keepalive pong: {e}"
                        ));
                    }
                }
                MessageType::Libp2pKeepAlivePong => {
                    // Reply to our outbound Ping. The deadline refresh
                    // already happened on frame arrival; no further
                    // work needed. Logged at trace to keep noise low.
                    tracing::trace!("keepalive pong from peer");
                }
                MessageType::Libp2pDisconnect => {
                    // Decode the reason byte AND its enum name so the log is
                    // human-readable, not a bare number. This is the libp2p
                    // connection-layer enum (`DisconnectReasonCode`), distinct
                    // from the app-layer `ReasonCode` used by P2pDisconnect.
                    let reason = tron_proto::decode_lenient::<tron_proto::libp2p::P2pDisconnectMessage>(&frame.payload)
                    .map(|d| d.reason)
                    .unwrap_or(-1);
                    let name = tron_proto::libp2p::DisconnectReasonCode::try_from(reason)
                        .map(|r| r.as_str_name())
                        .unwrap_or("UNKNOWN");
                    return PeerOutcome::PeerFailure(format!(
                        "peer libp2p-disconnected code={reason} ({name})"
                    ));
                }
                MessageType::P2pDisconnect => {
                    // App-layer `ReasonCode` (e.g. 4 = TOO_MANY_PEERS — the
                    // peer is at capacity, not a fault on our side).
                    let reason = tron_proto::decode_lenient::<tron_proto::DisconnectMessage>(&frame.payload)
                        .map(|d| d.reason)
                        .unwrap_or(-1);
                    let name = tron_proto::ReasonCode::try_from(reason)
                        .map(|r| r.as_str_name())
                        .unwrap_or("UNKNOWN");
                    return PeerOutcome::PeerFailure(format!(
                        "peer app-disconnected code={reason} ({name})"
                    ));
                }
                MessageType::Trx => {
                    // Single-tx broadcast: payload IS the wire-encoded
                    // `Transaction`. Submit raw bytes to the mempool —
                    // it handles decode, signer recovery, expiration,
                    // dedup, and capacity. On accept, the mempool's
                    // broadcast channel will fan the tx back out to
                    // other peers via `drain_pending_txs`.
                    if let Some(mp) = &self.mempool {
                        let outcome = mp.submit(&frame.payload);
                        log_inbound_tx_outcome(&outcome);
                    }
                }
                MessageType::Trxs => {
                    if let Some(mp) = &self.mempool {
                        match transactions_of_batch(&frame.payload) {
                            Some(batch) => {
                                for raw in batch {
                                    let outcome = mp.submit(raw);
                                    log_inbound_tx_outcome(&outcome);
                                }
                            }
                            None => {
                                debug!("malformed Trxs frame; ignoring");
                            }
                        }
                    }
                }
                MessageType::TrxInventory => {
                    // 0x13 — defined in java-tron's `MessageTypes` but
                    // not used on the wire for normal tx propagation.
                    // Tx advertisements ride 0x06 `Inventory` with
                    // type=TRX (handled above). Silently ignore so a
                    // peer running an alternative path doesn't trip
                    // the unhandled-frame disconnect.
                    debug!("ignoring TrxInventory (0x13) frame; tx adv rides 0x06");
                }
                MessageType::FetchInvData => {
                    // Peer is asking us to send back the bodies for
                    // these hashes (either blocks or txs). TRX requests
                    // route through the mempool; BLOCK requests route
                    // through the BlockStore. A miss on either ends the
                    // connection.
                    if let Err(reason) = serve_tx_fetch_inv_data(
                        &mut conn,
                        frame.payload,
                        self.mempool.as_deref(),
                        Some(&self.blocks_backend),
                        peer,
                    )
                    .await
                    {
                        return PeerOutcome::PeerFailure(reason);
                    }
                }
                MessageType::ItemNotFound => {
                    // The peer is telling us some of our FetchInvData ids will
                    // never arrive. Two things MUST happen for blocks, or the
                    // miss quietly degrades this connection:
                    //   * decrement `blocks_in_flight` by the missing count —
                    //     it only counts down on received Block frames, so an
                    //     unaccounted miss leaks it toward the per-peer in-flight
                    //     cap, where this connection stops fetching (and a leader
                    //     stops refreshing) for good;
                    //   * hand the ids straight back to the pool so a
                    //     DIFFERENT connection fetches them now, instead of
                    //     the leader idling out the stall-reclaim window. They
                    //     stay in OUR fetched history — java-tron caches even
                    //     not-found hashes, so re-requesting here would be a
                    //     BAD_PROTOCOL disconnect.
                    match tron_proto::decode_lenient::<tron_proto::Inventory>(&frame.payload) {
                        Ok(inv) => {
                            let is_block = inv.r#type
                                == tron_proto::inventory::InventoryType::Block as i32;
                            if is_block {
                                let ids: Vec<[u8; 32]> = inv
                                    .ids
                                    .iter()
                                    .filter(|raw| raw.len() == 32)
                                    .map(|raw| {
                                        let mut id = [0u8; 32];
                                        id.copy_from_slice(raw);
                                        id
                                    })
                                    .collect();
                                blocks_in_flight =
                                    blocks_in_flight.saturating_sub(ids.len());
                                if let Some(pool) = &self.fetch_pool {
                                    pool.reclaim_ids(ids.iter());
                                }
                                warn!(
                                    peer,
                                    missing = ids.len(),
                                    "peer reported ItemNotFound for requested blocks; \
                                     returned them to the fetch pool for other peers"
                                );
                            } else {
                                // Tx misses are routine (evicted/expired on
                                // the peer between adv and pull) — not worth
                                // a warn.
                                debug!(
                                    peer,
                                    missing = inv.ids.len(),
                                    "peer reported ItemNotFound for requested txs"
                                );
                            }
                        }
                        Err(e) => {
                            warn!(error = %e, "decode ItemNotFound");
                        }
                    }
                }
                MessageType::PbftMsg => {
                    // Decode + forward into the PbftRuntime if we
                    // have one. Errors are non-fatal — drop the msg
                    // and continue.
                    if let Some(channels) = &self.pbft_channels {
                        match tron_proto::decode_lenient::<tron_proto::PbftMessage>(frame.payload.as_ref()) {
                            Ok(msg) => {
                                // best-effort — channel may have no
                                // subscribers if the runtime exited.
                                let _ = channels.inbound.send(msg);
                            }
                            Err(e) => {
                                debug!(error = %e, "PBFT msg decode failed");
                            }
                        }
                    }
                }
                MessageType::SyncBlockChain => {
                    // A peer wants to sync FROM us: it sent its chain locator
                    // and expects a `BlockChainInventory` of the ids we hold
                    // past the highest block we share. Without this reply the
                    // peer waits a few hundred ms, gets nothing, and drops us
                    // with BAD_PROTOCOL (reason 2) — java-tron's
                    // SyncBlockChainMsgHandler is mandatory, not optional, and
                    // its absence was why public peers rejected us while our
                    // own node (whose head matched ours) tolerated it. (M-22b)
                    let inv = match tron_proto::decode_lenient::<tron_proto::BlockInventory>(&frame.payload)
                    {
                        Ok(i) => i,
                        Err(e) => {
                            // No reply is possible, and the peer waits for
                            // one (see the rate-limit note above). java
                            // raises BAD_MESSAGE and disconnects.
                            return PeerOutcome::PeerFailure(format!(
                                "undecodable SyncBlockChain from peer: {e}"
                            ));
                        }
                    };
                    let mut tried = 0;
                    let (ids, remain) = loop {
                        tried += 1;
                        match self.serve_sync_block_chain(&inv.ids) {
                            Ok(answer) => break answer,
                            Err(e) => self.look_failed(&format!("the blocks a peer asks for: {e}")),
                        }
                        // The peer waits some seconds for the answer. It gets a true one or none.
                        if tried == ANSWER_TRIES {
                            return PeerOutcome::LocalFailure("the blocks a peer asks for cannot be read".into());
                        }
                        tokio::time::sleep(self.halt.pause_left()).await;
                    };
                    // Empty ids means the peer's locator shares no block with
                    // our main chain — routine for a snapshot-synced node,
                    // whose index starts at the snapshot base: any peer whose
                    // whole chain sits below it (or that is on another chain)
                    // shares nothing. java-tron never replies with an empty
                    // inventory here — `getLostBlockIds` throws and it
                    // disconnects with `INCOMPATIBLE_CHAIN` — and a java peer
                    // that receives one rejects it in
                    // `ChainInventoryMsgHandler.check()` ("blockIds is empty")
                    // and drops US with `BAD_PROTOCOL`. Mirror java: close the
                    // connection instead of emitting a reply the peer refuses.
                    // The inbound listener handles this case identically.
                    if ids.is_empty() {
                        return PeerOutcome::PeerFailure(
                            "peer syncs from us but shares no common block; \
                             disconnecting (java INCOMPATIBLE_CHAIN)"
                                .to_string(),
                        );
                    }
                    // "That is all I have" below the head we claimed is a
                    // reply java-tron 4.8.3 refuses (SYNC_FAIL); close
                    // instead. Covers an index gap, a head lowered by a
                    // reorg, and the spoofed-head modes (tip-test /
                    // follow-tip / explore), whose index cannot back the
                    // head they announce.
                    if chain_inventory_ends_below_announced_head(
                        &ids,
                        remain,
                        announced_head_num,
                    ) {
                        return PeerOutcome::PeerFailure(format!(
                            "cannot serve peer's sync up to the head announced on this \
                             connection ({announced_head_num}); disconnecting (java SYNC_FAIL)"
                        ));
                    }
                    let reply =
                        tron_net::sync::chain_inventory_from_ids(&ids, remain);
                    if let Err(e) =
                        tron_net::sync::send_chain_inventory(&mut conn, &reply).await
                    {
                        return PeerOutcome::PeerFailure(format!(
                            "send_chain_inventory: {e}"
                        ));
                    }
                    // Resilience-policy input: java-tron's needSyncFromUs —
                    // the peer still needs blocks from us while we hold more
                    // than this batch covered.
                    if let Some(reg) = &self.peer_registry {
                        reg.touch(peer, |s| s.need_sync_from_us = remain > 0);
                    }
                    debug!(
                        peer,
                        served = ids.len(),
                        remain,
                        locator = inv.ids.len(),
                        "served SyncBlockChain"
                    );
                }
                other => {
                    debug!(ty = ?other, "unhandled frame in dispatch loop");
                }
            }
        }
    }

    /// Expose the node_id this driver advertises. Stable for the
    /// driver's lifetime; differs across processes.
    pub fn node_id(&self) -> &[u8] {
        &self.node_id
    }

    /// Read the current head from `DynamicPropertiesStore`. Returns
    /// `None` on a fresh node (no head pointer yet).
    pub fn resume_head(&self) -> Option<BlockId> {
        let dp = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        let hash = dp.latest_block_header_hash().ok().flatten()?;
        Some(BlockId::from_raw(hash))
    }

    /// The height of the last block for the log: if it cannot be read, the last one this driver has read, and -1
    /// if there is none. The head may have gone down since. So whoever answers a peer, or decides about a peer
    /// or a block, asks [`Self::height_now`] or [`Self::try_head_number`].
    pub fn head_number(&self) -> i64 {
        use std::sync::atomic::Ordering::Relaxed;
        match self.try_head_number() {
            Ok(head) => {
                self.known_head.store(head, Relaxed);
                head
            }
            Err(_) => self.known_head.load(Relaxed),
        }
    }

    /// The height of the last block as it is now, 0 before the first one. If it cannot be read that is told as a
    /// fault of our own, and nothing is to be decided by it.
    fn height_now(&self) -> Option<i64> {
        match self.try_head_number() {
            Ok(head) => {
                self.known_head.store(head, std::sync::atomic::Ordering::Relaxed);
                Some(head)
            }
            Err(e) => {
                self.look_failed(&format!("the height of the last block: {e}"));
                None
            }
        }
    }

    /// Something of our own that a peer is to be told or judged by cannot be read. It is told as any failure of a
    /// store, once a series, and asked for again after the pause, which is not put off by those who ask in it.
    fn look_failed(&self, why: &str) {
        if !self.halt.pauses() {
            let next = self.known_head.load(std::sync::atomic::Ordering::Relaxed).saturating_add(1);
            self.halt.store_failed(next, why, self.unpublished.as_ref().map(|(kb, _)| kb.num));
        }
    }

    /// The height of the last block, 0 before the first one. A height above 0 is taken as it is stored. Without one
    /// [`tron_chainbase::last_block`] tells whether the chain has not begun or has lost its last block.
    pub(crate) fn try_head_number(&self) -> Result<i64, tron_chainbase::StoreError> {
        use tron_chainbase::dynamic_properties_keys as keys;
        let settings = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        match settings.try_height(keys::LATEST_BLOCK_HEADER_NUMBER, "the head's number")? {
            Some(head) if head > 0 => Ok(head),
            _ => {
                let last = tron_chainbase::last_block(&settings, self.state.block_index.as_ref())?;
                Ok(last.map_or(0, |last| last.num() as i64))
            }
        }
    }

    /// What the Hello of this node says of its chain. Everything is read before a peer is dialled: if that fails
    /// no peer has seen anything of us, and none is to blame.
    fn our_blocks(&self) -> Result<OurBlocks, String> {
        let index = self.state.block_index.as_ref();
        let of_the_network = || genesis_block_id(&tron_types::chain().genesis_inputs());
        let genesis = match index.map(|index| BlockIndexStore::new(index.clone()).get(0)) {
            Some(Ok(genesis)) => genesis,
            None | Some(Err(tron_chainbase::StoreError::NotFound)) => of_the_network(),
            Some(Err(e)) => return Err(format!("our genesis block cannot be read: {e}")),
        };
        // While the final block cannot be told it is the genesis block, final on every chain. It is read before the
        // last one, which it is never above.
        let solid = self.solid_block_id().unwrap_or(genesis);
        let last = crate::greeting::our_last_block(&self.state.dyn_props, index)?;
        let (node_type, lowest) = crate::greeting::held_blocks(index)?;
        Ok(OurBlocks { genesis, solid, last, node_type, lowest })
    }

    /// True iff `block_index[num]` already maps to exactly `id` — i.e. a
    /// block we've applied on our canonical chain, not a competing fork
    /// block at the same height. Drives id-based fetch decisions: an id we
    /// already hold canonically is skipped, but a DIFFERENT id at a height
    /// we hold (a fork at/below head, e.g. a 1-block tip-fork) is fetched
    /// so khaos can build the rival branch and the reorg path switch to it.
    /// Mirrors java-tron, which reconciles sync by block id, never by
    /// height.
    fn already_have_canonical(&self, num: i64, id: &[u8; 32]) -> bool {
        let Some(bi) = self.state.block_index.as_ref() else {
            return false;
        };
        BlockIndexStore::new(bi.clone())
            .get(num)
            .map(|ours| &ours.as_bytes()[..] == &id[..])
            .unwrap_or(false)
    }

    /// The last block applied to the state, `None` on a fresh node, an error if that cannot
    /// be told ([`crate::storage::named_last_block`]). It is read through
    /// the pipeline view: while its commit is under way the base store still has the block
    /// before, and a block that follows it would be taken for one of another branch.
    fn executed_head(&self) -> Result<Option<BlockId>, crate::storage::StorageError> {
        let dp = DynamicPropertiesStore::new(self.exec_state_view().dyn_props.clone());
        crate::storage::named_last_block(&dp, self.state.block_index.as_ref())
    }

    /// Our final block for the P2P Hello `solid` field, `None` while it cannot be told.
    /// Never the head for it: the final block lags behind it, and a peer may refuse us for
    /// the lie.
    fn solid_block_id(&self) -> Option<BlockId> {
        crate::greeting::final_block(&self.state.dyn_props, self.state.block_index.as_ref())
    }

    /// Build the `SyncBlockChain` locator — a direct port of java-tron's
    /// `SyncService.getBlockChainSummary`.
    ///
    /// Anchor at our **lowest** stored block (java-tron's `syncBeginNumber`)
    /// and walk **up** to head, halving the remaining gap each step
    /// (`low += (high - low + 2) / 2`). The result is ascending, dense near
    /// head, and — critically — `ids[0]` is the *deepest* block we hold.
    ///
    /// Why the deepest-anchor matters: java-tron's `SyncBlockChainMsgHandler`
    /// `check()` validates `containBlockInMainChain(blockIds.get(0))` and
    /// disconnects with `BAD_PROTOCOL` if that first/deepest id isn't on the
    /// peer's main chain; it then serves blocks after the *highest* summary id
    /// it shares. An arbitrary `head − 2^k` point as anchor gets refused by
    /// stricter peers; our true lowest block is the one most certain to be in
    /// any peer's main chain.
    ///
    /// The halving cadence keeps the id count ~log2(head − lowest) regardless
    /// of range, so no explicit frame cap is needed.
    ///
    /// Returns empty when there's no usable index (fresh node) — the caller
    /// falls back to the genesis/head id.
    /// A failed read is an error: a locator without the blocks that could not be read would have the peer begin
    /// further down, or at the genesis block.
    fn build_chain_summary(&self) -> Result<Vec<BlockId>, tron_chainbase::StoreError> {
        // Tip-follow / explore mode: we hold NO backfill (only the genesis
        // block sits in the index) but our head is spoofed to a real recent
        // tip. Anchoring at the lowest indexed block (genesis) makes the peer
        // try to serve us the whole chain from block 1 — which it FETCH_FAILs
        // (lite peers pruned it) — instead of the live tail. So anchor the
        // locator at our spoofed head: it's a real, recent block id on every
        // peer's main chain, and java-tron serves the blocks *after* it, i.e.
        // the live tip stream we actually want.
        if self.config.tip_test || self.config.follow_tip {
            if let Some(head) = self.resume_head() {
                return Ok(vec![head]);
            }
        }
        let head_num = self.try_head_number()?;
        let Some(bi) = &self.state.block_index else {
            return Ok(Vec::new());
        };
        let block_index = BlockIndexStore::new(bi.clone());

        // `low` = our sync-begin point (lowest stored block). Bail if we can't
        // size it or it's somehow past head.
        let low = match block_index.lowest()? {
            Some(n) if n <= head_num => n,
            _ => return Ok(Vec::new()),
        };

        let mut ids: Vec<BlockId> = Vec::new();
        let mut n = low;
        while n <= head_num {
            match block_index.get(n) {
                Ok(id) => ids.push(id),
                Err(tron_chainbase::StoreError::NotFound) => {}
                Err(e) => return Err(e),
            }
            // Halve the remaining gap to head; the `+2` keeps the step ≥ 1
            // (no infinite loop) and lands exactly on head as the final id.
            n += (head_num - n + 2) / 2;
        }
        Ok(ids)
    }

    /// [`Self::build_chain_summary`], or `alone` where there is none. `None`: it cannot be read now, which is told as
    /// a fault of our own, and the peer is not asked.
    fn locator(&self, alone: BlockId) -> Option<Vec<BlockId>> {
        match self.build_chain_summary() {
            Ok(summary) if summary.is_empty() => Some(vec![alone]),
            Ok(summary) => Some(summary),
            Err(e) => {
                self.look_failed(&format!("the blocks to tell a peer of: {e}"));
                None
            }
        }
    }

    /// The sync did not move and begins anew with another connection. That is no fault of the peer while a store of
    /// this node fails.
    fn begun_anew(&self, reason: &str) -> PeerOutcome {
        match self.halt.a_store_fails() {
            true => PeerOutcome::LocalFailure(reason.into()),
            false => PeerOutcome::PeerFailure(reason.into()),
        }
    }

    /// Build the `BlockChainInventory` reply for a peer that sent us a
    /// `SyncBlockChain` locator (it wants to catch up FROM us).
    ///
    /// Finds the highest block in the peer's locator that sits on our main
    /// chain — the common ancestor — and returns our block ids from there
    /// onward (the shared block first, so the peer can verify the link),
    /// capped at `SYNC_FETCH_BATCH_NUM`, plus how many more blocks we hold
    /// beyond the batch (`remain_num`).
    ///
    /// Returns `(empty, 0)` when we have no index or share no block with the
    /// peer — still a valid "nothing for you" reply, which is what keeps the
    /// peer from timing out and dropping us with BAD_PROTOCOL. (M-22b)
    fn serve_sync_block_chain(
        &self,
        locator: &[tron_proto::block_inventory::BlockId],
    ) -> Result<(Vec<BlockId>, i64), tron_chainbase::StoreError> {
        let Some(bi) = &self.state.block_index else {
            return Ok((Vec::new(), 0));
        };
        serve_sync_block_chain_ids(
            &BlockIndexStore::new(bi.clone()),
            self.try_head_number()?,
            locator,
        )
    }

    /// Validate + persist + execute a single block. Returns the
    /// granular outcome so the driver can keep separate counters for
    /// validation rejection vs execution rejection.
    ///
    /// **KhaosDb integration**: every block also goes through the
    /// in-memory fork tree before executing. This gives us:
    ///   * **Dedup**: blocks already in the linked store are
    ///     short-circuited as `AlreadyKnown` — no re-execution, no
    ///     storage churn.
    ///   * **Orphan buffering**: blocks whose parent isn't yet in the
    ///     fork tree get stashed in the unlinked store and reported as
    ///     `RejectedValidation("unlinked")`. The caller can re-push
    ///     them once the gap fills (sync driver does this implicitly
    ///     when the parent later arrives).
    ///   * **Fork detection**: a block that lands on a sibling chain
    ///     (same parent as our head, different witness) is recorded
    ///     in the fork tree without disturbing the executed head. If
    ///     the sibling chain later grows past our head's number, the
    ///     `kReorgRequired` outcome leads to the change of branch.
    ///
    /// **Fleet callers must hold the single-applier lock.** This method
    /// mutates the shared chain state and does NOT take the apply lock
    /// itself. In a multi-driver fleet it must only be reached through a
    /// path that holds [`SyncLeadership::lock_apply`] — the pool-drain batch
    /// ([`Self::drain_pool`]), the near-tip single-block path, or
    /// [`Self::accept_block_synced`] — otherwise two drivers can mutate the
    /// shared stores concurrently. Lock-free direct calls are for
    /// single-applier contexts only (offline replay, the SR runtime's own
    /// tree, tests).
    pub fn accept_block(&mut self, block: &Block, prev_id: Option<BlockId>) -> AcceptOutcome {
        if self.left_to_assist() {
            self.pending_raw_block = None;
            return block_id_from_block(block).map(AcceptOutcome::AlreadyKnown)
                .unwrap_or_else(|e|AcceptOutcome::RejectedValidation(format!("{e:?}")));
        }
        let outcome = self.accept_block_inner(block, prev_id);
        self.refeed_ready_orphans();
        outcome
    }

    /// Whether blocks come from a partner now. If they do, or did since the last time this was asked, what
    /// waits here is of a state that is gone.
    fn left_to_assist(&mut self) -> bool {
        let Some(assist) = &self.assisted_sync else { return false };
        let assisted = assist.is_assisted();
        let generation = assist.generation.load(std::sync::atomic::Ordering::Acquire);
        if assisted || generation != self.assist_generation {
            self.ready_orphans.clear();
        }
        if !assisted {
            self.assist_generation = generation;
        }
        assisted
    }

    /// Drain `ready_orphans`: re-run each stashed orphan whose parent linked
    /// during the primary accept through the FULL acceptance path, oldest
    /// first, with its original wire bytes restored (so txTrieRoot + bandwidth
    /// size against the original encoding, not a prost re-encode). A re-accept
    /// that links can queue its own waiters, so a stashed chain cascades in
    /// ascending order. An orphan that fails re-acceptance is dropped — like a
    /// failed network delivery, the sync flow re-fetches it. Runs under the
    /// caller's apply lock (same scope as the primary accept), so no
    /// linked-but-unstored block is ever exposed to another driver.
    ///
    /// Bounded by wall-clock time, like a pool-drain batch: a long stashed
    /// chain (a thousand blocks at catch-up speed is minutes of apply) must
    /// not run inside ONE accept. That held the fleet apply lock and kept the
    /// driver off its event loop the whole time — confirmed reads waited,
    /// every peer dropped us with PING_TIMEOUT. What does not fit stays
    /// queued and continues on the next accept or the next drain tick
    /// ([`Self::drain_pool`]). Nothing linkable is ever discarded: these
    /// blocks were already delivered, the fetch pool will not ask for them
    /// again, and dropping one pinned the head right below it until the
    /// stall watchdog reset the sync.
    ///
    /// Returns how many were tried.
    fn refeed_ready_orphans(&mut self) -> usize {
        if self.halt.is_set() || self.halt.pauses() {
            return 0;
        }
        let started = Instant::now();
        let mut fed = 0usize;
        while fed == 0 || started.elapsed() < self.refeed_budget {
            let Some((orphan, raw)) = self.ready_orphans.pop_front() else {
                break;
            };
            fed += 1;
            let num = orphan
                .block_header
                .as_ref()
                .and_then(|h| h.raw_data.as_ref())
                .map(|r| r.number)
                .unwrap_or(-1);
            let raw = raw.map(Bytes::from);
            self.pending_raw_block = raw.clone();
            let outcome = self.accept_block_inner(&orphan, None);
            debug!(block = num, ?outcome, "re-accepted stashed orphan after its parent linked");
            if matches!(outcome, AcceptOutcome::StorageFailed(_)) {
                // It is as good as before, and nobody would fetch it again. The last block of a
                // branch may be here already, with the others of it.
                if !block_id_from_block(&orphan).is_ok_and(|id| self.waits(&id)) {
                    self.ready_orphans.push_front((orphan, raw.map(Vec::from)));
                }
                break;
            }
        }
        fed
    }

    /// `block` waits here and is tried as after a store has failed. How many blocks the chain has gained.
    #[cfg(test)]
    pub(crate) fn try_again_for_test(&mut self, block: Block) -> usize {
        self.ready_orphans.push_back((block, None));
        self.refeed_alone()
    }

    /// Whether the block is among those that are tried again.
    fn waits(&self, id: &BlockId) -> bool {
        self.ready_orphans.iter().any(|(block, _)| block_id_from_block(block).is_ok_and(|of| of == *id))
    }

    /// The leader keeps a block that is in no pool and was not applied for a store failed: it is
    /// as good as before, and is tried again after the pause. One that would not link then is not
    /// kept, nor more of them than a branch may have.
    fn keep_for_later(&mut self, block: Block, raw: Bytes, am_leader: bool) {
        if !am_leader || self.halt.is_set() || self.ready_orphans.len() >= WALK_HORIZON {
            return;
        }
        let (Ok(id), Some(parent)) = (block_id_from_block(&block), parent_of(&block)) else { return };
        let named = self.state.block_index.as_ref().map(|index| BlockIndexStore::new(index.clone()).get(parent.num() as i64));
        let links = self.waits(&parent)
            || self.khaos.contains_in_linked(&parent)
            || match named {
                Some(Ok(named)) => named == parent,
                Some(Err(tron_chainbase::StoreError::NotFound)) | None => false,
                // The store that fails may be the very one that would tell. A few are kept unseen; whether
                // they link is found out when they are tried.
                Some(Err(_)) => self.ready_orphans.len() < KEPT_UNSEEN,
            };
        if links && !self.waits(&id) {
            self.ready_orphans.push_back((block, Some(raw.to_vec())));
        }
    }

    /// [`Self::refeed_ready_orphans`] for the leader of a single connection, which has no pool to drain.
    /// How many blocks the chain has gained: a store that goes on failing does not make a silent peer a good one. What
    /// waits still is looked at again by the timer of the loop, whatever this returns.
    fn refeed_alone(&mut self) -> usize {
        tron_rpc::blocking::run_in_place(|| {
            let lead = self.leadership.clone();
            let _apply_guard = lead.as_ref().map(|l| l.lock_apply());
            let before = self.stats.blocks_applied;
            self.refeed_ready_orphans_if_any();
            self.stats.blocks_applied - before
        })
    }

    fn refeed_ready_orphans_if_any(&mut self) -> usize {
        if self.left_to_assist() || self.ready_orphans.is_empty() {
            0
        } else {
            self.refeed_ready_orphans()
        }
    }

    fn accept_block_inner(&mut self, block: &Block, prev_id: Option<BlockId>) -> AcceptOutcome {
        let outcome = self.try_accept_block(block, prev_id);
        let height = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref())
            .map(|raw| raw.number).unwrap_or(-1);
        crate::execution_policy::enforce_outcome(height, &outcome);
        if let AcceptOutcome::StorageFailed(reason) = &outcome {
            let under_commit = self.unpublished.as_ref().map(|(kb, _)| kb.num);
            // The first two have been told of already.
            if self.halt.is_set() {
            } else if self.halt.last_block_is_unknown() {
                self.halt.wait_for_the_last_block(under_commit);
            } else {
                self.halt.store_failed(height, reason, under_commit);
            }
        }
        outcome
    }

    fn try_accept_block(&mut self, block: &Block, prev_id: Option<BlockId>) -> AcceptOutcome {
        // `txTrieRoot`: for blocks received from the network the peer loop
        // stashes the raw wire bytes, so we hash each transaction's original
        // bytes (prost's `BTreeMap` map round-trip reorders `ret` map
        // entries and would otherwise spuriously fail the merkle). In-memory
        // callers (tests / SR runtime) leave it `None` and fall back to the
        // decoded check, which is exact for their canonically-encoded blocks.
        // Capture each tx's ORIGINAL wire facts (size + wire tx id) from the
        // same raw bytes the txTrieRoot check uses, so the bandwidth charge
        // matches java's getSerializedSize AND the tx id / signature-
        // recovery preimage matches java's sha256(getRawData().toByteArray())
        // even when raw_data carries unknown fields prost's canonical
        // re-encode drops. In-memory callers (None) carry prost-canonical
        // blocks and fall back to the prost-derived values downstream.
        // `raw_opt` is retained through the fn so it can also be handed to
        // `khaos.push_with_raw` — the fork tree keeps the wire bytes both for
        // a byte-exact orphan re-acceptance and for byte-exact fork-switch
        // re-applies.
        let raw_opt = self.pending_raw_block.take();
        if self.halt.is_set() {
            return AcceptOutcome::StorageFailed(
                "the stores have failed; no block is taken until the node is started again".into(),
            );
        }
        let executed_head = match self.executed_head() {
            Ok(head) => head,
            Err(e) => {
                let reason = format!("the last block cannot be read: {e}");
                self.halt.last_block(Err(&reason));
                return AcceptOutcome::StorageFailed(reason);
            }
        };
        self.halt.last_block(Ok(()));
        if let Err(reason) = self.settle_final(executed_head) {
            return AcceptOutcome::StorageFailed(reason);
        }
        // Whether the block follows the executed head. If not it is a fork / reorg
        // candidate: its txs are anchored to a different branch and must not be
        // ref_block-validated against our canonical index. On a fresh node the normal
        // linear-sync gates run.
        let extends = executed_head.is_none_or(|head| parent_of(block) == Some(head));
        let (trie_check, original_wire) = match raw_opt.as_deref() {
            Some(raw) => (
                verify_tx_trie_root_raw(block, raw),
                tx_wire_infos_from_block_bytes(raw),
            ),
            None => (verify_tx_trie_root(block), None),
        };
        if let Err(e) = trie_check {
            return AcceptOutcome::RejectedValidation(format!("tx_trie: {e:?}"));
        }
        // Block-signature authorization, per java-tron's
        // `BlockCapsule.validateSignature`: the signature must recover to
        // the producer's witness-permission key when `ALLOW_MULTI_SIGN` is
        // on (mainnet — SRs may sign with a delegated cold/hot key), else
        // to the witness account address. `expected_block_signer` reads the
        // producer account from current (parent) state to pick the right
        // one; passing `None` here would unconditionally demand the account
        // key and reject every delegated-signer block (~1/4 of mainnet).
        // This does NOT check slot scheduling — who's *due* this slot is a
        // separate consensus concern (`tron-consensus`); here we only prove
        // the block was signed by a key authorized for its claimed witness.
        // Read through the pipeline view: the producer account may have been
        // touched by the immediately-preceding block, whose commit can still
        // be in flight mid-drain.
        match self.verify_signer(block) {
            Ok(()) => {}
            Err(NotApplied::Store(reason)) => return AcceptOutcome::StorageFailed(reason),
            Err(failure) => return AcceptOutcome::RejectedValidation(failure.to_string()),
        }

        // DPoS consensus gate — java `DposService.validBlock`. A block can be
        // structurally valid (signed by an authorized witness, correct
        // tx-trie / ref_block / parent) yet consensus-INVALID: produced for
        // the wrong slot, by a witness not scheduled for that slot, or with a
        // non-advancing / misaligned timestamp. Runs only once the chain is
        // past genesis with a populated active-witness schedule — mirroring
        // java's `getLatestBlockHeaderNumber() == 0` early-return — so it's
        // inert pre-genesis and on context-less in-memory pushes.
        // Defer this gate for FORK blocks, exactly like the ref_block gate
        // below. The slot-monotonicity + scheduled-witness checks are anchored
        // at the HEAD's slot; for a fork candidate that head is our orphan
        // branch, not the fork's parent, so a competing same-or-earlier-slot
        // tip-fork sibling would be rejected here BEFORE khaos.push and the
        // node would stay on the minority branch. java runs
        // validBlock inside processBlock/switchFork against the
        // eraseBlock-rolled-back fork parent. The witness SIGNATURE is still
        // verified above for every block. The slot of one on a branch is
        // checked in `apply_new_of_branch`, when the state is that of its parent.
        if extends {
            match self.validate_block_consensus_gate(block, executed_head) {
                Ok(()) => {}
                Err(NotApplied::Store(reason)) => return AcceptOutcome::StorageFailed(reason),
                Err(failure) => {
                    self.stats.blocks_rejected_validation += 1;
                    return AcceptOutcome::RejectedValidation(failure.to_string());
                }
            }
        }

        let id = match block_id_from_block(block) {
            Ok(id) => id,
            Err(e) => return AcceptOutcome::RejectedValidation(format!("block id: {e:?}")),
        };
        // Here every block passes before anything is kept of it, also one of a branch the chain
        // may change to later.
        if self.halt.another_was_final(&id) {
            return AcceptOutcome::RejectedSolidifiedDiverged(id);
        }

        // A block committed by the private producer or another coordinated
        // applier may never have passed through this driver's Khaos view.
        // Identity-based dedup uses the executed canonical index, not height
        // alone. Different hashes retain every normal fork/solidity check.
        #[cfg(feature = "private-network")]
        if executed_head.is_some_and(|head| id.num() <= head.num())
            && self.already_have_canonical(id.num() as i64, id.as_bytes()) {
            return AcceptOutcome::AlreadyKnown(id);
        }

        // Per-tx ref_block / chain-id replay check. The check is
        // anchored at the PARENT (`block_num - 1`) — the current
        // block isn't in `block_index` yet at this point (sync.rs
        // populates `block_index` further down, just before handing
        // off to the executor). java-tron's
        // `Manager.pushBlock → validateTransaction` rejects the whole
        // block if any tx fails, since a structurally-invalid tx in
        // a valid-looking block means the producer or a relay
        // tampered with the contents.
        // Only gate a block that cleanly EXTENDS our executed head. A block
        // whose parent is not our head is a fork / reorg candidate: its txs
        // are anchored to ITS branch, so validating them against our
        // canonical `block_index` (a different chain at the shared heights)
        // spuriously fails (`ref_block_hash mismatch`) and — fatally —
        // rejects it before khaos can record the branch, so the reorg that
        // would switch to it never fires. java-tron validates tapos inside
        // applyBlock on the branch being applied (after khaosDb.push /
        // during switchFork), never as a pre-push gate against the canonical
        // chain. Mirror that: defer fork blocks to khaos; if one wins a
        // reorg, `apply_new_of_branch` checks it before it is applied.
        if extends {
            match self.check_ref_blocks(block) {
                Ok(()) => {}
                Err(NotApplied::Store(reason)) => return AcceptOutcome::StorageFailed(reason),
                Err(failure) => return AcceptOutcome::RejectedValidation(failure.to_string()),
            }
        }

        // Seed KhaosDb whenever the tree is empty: on the first block of the
        // session (not in `new()`, `state` may have no head yet), and again if
        // its only root was removed because that block failed. `KhaosDb::start`
        // OVERWRITES the head, so a tree another driver of the fleet or the
        // producer has filled is adopted as it is.
        if self.khaos.head().is_none() {
            if let Some(head_id) = executed_head {
                // Resume from disk: seed KhaosDb with a WINDOW of recent
                // ancestors (oldest-first), not just the head. A shallow
                // tip-fork — a competing block at or just below our head —
                // can only reorg if its common ancestor is in the fork
                // tree; seeding only the head orphans the entire competing
                // branch (its parent missing) and wedges the node forever,
                // even across restarts. During normal operation khaos
                // accumulates this window as blocks apply; on a fresh start
                // we rebuild it, like java-tron repopulating KhaosDatabase
                // on boot.
                let block_store = BlockStore::new(self.blocks_backend.clone());
                let head_num = head_id.num() as i64;
                let mut seeded = false;
                if let Some(bi) = &self.state.block_index {
                    let chain = stored_ancestry(bi, &self.blocks_backend, head_num, &head_id)
                        .unwrap_or_else(|e| {
                            warn!(head_num, "recent chain not loaded into the fork tree, the head alone: {e}");
                            Vec::new()
                        });
                    // The first one is only what the others stand on, and is never applied again.
                    if let Some(((first, _), rest)) = chain.split_first() {
                        if self.khaos.start(first.clone()).is_ok() {
                            for (block, bytes) in rest {
                                let _ = self.khaos.push_with_raw(block.clone(), Some(bytes));
                            }
                            seeded = true;
                        }
                    }
                }
                // Fallback to head-only seeding if the window load failed
                // (index gap or inconsistency, or no usable block_index).
                if !seeded {
                    if let Ok(head_block) = block_store.get(&head_id) {
                        if block_id_from_block(&head_block).is_ok_and(|id| id == head_id) {
                            let _ = self.khaos.start(head_block);
                        }
                    }
                }
                // An empty tree takes any block as its root. With the head
                // unreadable only its own child may become one; a spoofed head
                // (tip-test, follow-tip) has no blocks behind it by design.
                if self.khaos.head().is_none()
                    && !self.config.tip_test
                    && !self.config.follow_tip
                    && !(extends && id.num() as i64 == head_num + 1)
                {
                    self.stats.blocks_rejected_validation += 1;
                    return AcceptOutcome::RejectedValidation(
                        "unlinked block (the executed head is not readable)".into(),
                    );
                }
            }
            // Fall through even if seeding failed (no head yet on a
            // fresh node) — `khaos.push` handles the empty-DB case.
        }

        // Dedup via KhaosDb: if we've already seen this block, skip
        // execution. Catches the common case of a peer re-sending
        // inventory we already processed.
        if self.khaos.contains_in_linked(&id) {
            return AcceptOutcome::AlreadyKnown(id);
        }

        // Before the fork tree, as java's `Manager.pushBlock`: such a block is
        // on no branch, whatever is built on it.
        let shielded = block.transactions.iter().filter(|tx| tron_executor::is_shielded_transfer(tx)).count();
        if shielded > tron_executor::SHIELDED_TRANSFERS_IN_BLOCK {
            self.stats.blocks_rejected_validation += 1;
            return AcceptOutcome::RejectedValidation(format!(
                "num: {}, shielded transaction count > {}",
                id.num(),
                tron_executor::SHIELDED_TRANSFERS_IN_BLOCK
            ));
        }

        // NOTE: we deliberately do NOT hard-reject on a parent-link
        // mismatch against the caller's `prev_id` here. `prev_id` is only
        // a per-stream cursor hint, and it goes stale in two routine
        // cases: (a) a leadership handoff, where the new leader's cursor
        // lags the shared on-disk head, and (b) a sibling/fork block that
        // arrives interleaved with the canonical chain. KhaosDb (below) is
        // the authority on fork-tree linkage — it returns `Unlinked` for a
        // genuine orphan — and the clean-extension path re-checks the
        // parent link against the *executed head* from DPS, which is what
        // we've actually applied. Gating on `prev_id` here would reject a
        // valid sibling/fork, or a valid extension seen by a non-leader
        // stream, before KhaosDb could classify it: the head would stop, our
        // SyncBlockChain locator regress, and the serving peer answer
        // BAD_PROTOCOL (java-tron's SyncBlockChainMsgHandler rejects a
        // regressing locator). java-tron drives sync entirely from the fork
        // tree, not a stream cursor.
        let _ = prev_id;

        // Push into KhaosDb to record the fork-tree position. Three
        // outcomes:
        //   * Ok(head) — linked; head may or may not have changed.
        //   * Err(Unlinked) — orphan, stashed; tell caller to gap-fill.
        //   * Err(BadNumber/Malformed) — reject outright.
        let prev_head_arc = self.khaos.head();
        let prev_head_num = prev_head_arc.as_ref().map(|h| h.num).unwrap_or(0);
        let khaos_head = match self.khaos.push_with_raw(block.clone(), raw_opt.as_deref()) {
            // `PushOutcome` also classifies extension vs reorg vs sibling;
            // only the resulting head matters here.
            Ok(outcome) => {
                // Any orphan that was waiting on THIS block is now linkable.
                // Queue it (with its original wire bytes) for a full
                // re-acceptance, drained by the `accept_block` wrapper under
                // the caller's apply lock. Linked in-khaos instead, it would never
                // be persisted to block_store, and the solidified-containment gate,
                // which walks the parents in block_store, would reject every head
                // promotion.
                // If this block is later removed on a persist/execute failure,
                // a re-fed child simply re-stashes as unlinked.
                self.ready_orphans
                    .extend(self.khaos.take_orphans_waiting_on(&id));
                outcome.into_head()
            }
            Err(tron_consensus::KhaosPushError::Unlinked) => {
                self.stats.blocks_rejected_validation += 1;
                return AcceptOutcome::RejectedValidation(
                    "unlinked block (parent not in fork tree)".into(),
                );
            }
            Err(tron_consensus::KhaosPushError::BadNumber { parent_num, block_num }) => {
                return AcceptOutcome::RejectedValidation(format!(
                    "bad block number: parent {parent_num}, block {block_num}"
                ));
            }
            Err(tron_consensus::KhaosPushError::Malformed) => {
                return AcceptOutcome::RejectedValidation("malformed block header".into());
            }
        };

        // Persist the block bytes BEFORE executing so even a partial
        // executor failure leaves them recoverable for the RPC layer and
        // for reorg re-application. `block_store` is keyed by id (hash),
        // so storing a sibling fork can't clobber the canonical block.
        //
        // `block_index` (num → id), by contrast, IS a canonical map that
        // RPC `getblockbynum` and ref_block validation read — so it must
        // NOT be written here, before we know whether this block is on
        // the canonical chain. A side fork at height N would otherwise
        // repoint `block_index[N]` away from the canonical block. The
        // index is written only once the block is confirmed canonical:
        // below for a clean head extension, and in `perform_reorg*` for a
        // block promoted by a fork switch.
        let block_store = BlockStore::new(self.blocks_backend.clone());
        // Store the ORIGINAL wire bytes verbatim when we have them (java
        // `BlockCapsule.getData()` semantics) — a prost re-encode would
        // normalize unknown-field/non-canonical bytes, losing the exact
        // per-tx encodings later raw reads (tx ids, sizes, dumps) rely on.
        let put_res = match raw_opt.as_deref() {
            Some(raw) => block_store.put_raw(&id, raw),
            None => block_store.put(&id, block),
        };
        if let Err(e) = put_res {
            // The block was linked into khaos above; a store failure must
            // remove it so a re-delivery re-attempts instead of being
            // short-circuited by the `contains_in_linked → AlreadyKnown` dedup
            // below (java `removeBlk`-on-failure semantics).
            self.khaos.forget(&id, prev_head_arc);
            return AcceptOutcome::StorageFailed(format!("block_store.put: {e}"));
        }

        // Solidified-containment gate: KhaosDb already picked
        // `khaos_head` by longest-chain rule, but TRON's full
        // fork-choice rule requires the new head's chain to contain
        // the latest solidified block. If it doesn't, revert the
        // head pointer and treat the block as a rejected fork.
        if prev_head_arc.as_ref().map(|head| head.id) != Some(khaos_head.id) {
            let refused = match self.gate_new_head_against_solidified(&khaos_head, executed_head) {
                Ok(true) => None,
                Ok(false) => {
                    warn!(
                        head = ?khaos_head.id,
                        head_num = khaos_head.num,
                        "rejecting head promotion: candidate diverges from latest solidified"
                    );
                    Some(AcceptOutcome::RejectedSolidifiedDiverged(khaos_head.id))
                }
                // Neither yes nor no, and no fault of who sent the block. It is
                // forgotten, so that it is judged when it comes again.
                Err(reason) => {
                    self.khaos.forget(&id, prev_head_arc.clone());
                    Some(AcceptOutcome::StorageFailed(format!(
                        "whether the branch holds the final block cannot be told: {reason}"
                    )))
                }
            };
            if let Some(refused) = refused {
                // Revert head pointer so the refused fork can't
                // silently absorb the next block as well.
                if let Some(prev) = prev_head_arc {
                    self.khaos.set_head(prev);
                }
                return refused;
            }
        }

        // Fork-switch detection. If the new head in KhaosDb has a
        // *different* id than our just-pushed block, this block did not
        // win the longest-chain race — it sits on a sibling fork that's
        // still shorter than or equal to the canonical head. It's
        // correctly recorded in the fork tree but not executed against
        // state. When a later block extends this fork past the canonical
        // head, KhaosDb promotes it and the `needs_reorg` path below
        // rolls state over to it.
        if khaos_head.id != id {
            return AcceptOutcome::SideFork(id);
        }
        let _ = prev_head_num;

        // The block became KhaosDb's head. Is it a clean extension of
        // the canonical chain (parent == executor's current head) or a
        // fork switch (parent points at a sibling we previously walked
        // past)?
        //
        // We compare against the actual executed head from dyn_props,
        // NOT the caller-supplied `prev_id` — the dispatcher loop may
        // pass a per-stream parent that doesn't reflect the canonical
        // tip. The DPS hash is authoritative for "what we've actually
        // executed against."
        let needs_reorg = match (khaos_head.parent(), executed_head) {
            (Some(p), Some(prev)) => p.id != prev,
            // No parent in the fork tree (pruned or genesis) — can't
            // tell; trust the executor's parent-link check above.
            (None, _) => false,
            // First block of the session (no executed head yet) — let
            // the executor handle parent-link validation.
            (Some(_), None) => false,
        };
        if let (true, Some(executed_head)) = (needs_reorg, executed_head) {
            // Both reorg paths read the executed head from the BASE
            // stores and mutate them directly (rollback + re-apply), so
            // nothing may be left pending in the apply pipeline.
            self.flush_pipeline();
            if self.halt.is_set() {
                return AcceptOutcome::StorageFailed("the block before could not be committed".into());
            }
            // The flag is still that of the last block that extended the chain. A block of
            // a branch may be taken back at once, and leaves no checkpoint.
            self.exec_config.defer_store_fsync = false;
            if let Some(undo_store) = self.undo_store.clone() {
                return self.perform_reorg(block, id, executed_head, prev_head_arc, undo_store);
            }
            return AcceptOutcome::ReorgRequired(id, khaos_head.num);
        }
        let _ = prev_head_num;

        // Clean canonical extension: this block's parent is the executed
        // head, so it's on the main chain. Record it in the num → id
        // index before execute; if it fails [`Self::give_up`] takes the entry back,
        // and after a stop `reconcile_stores_to_head` does. Side forks returned
        // above and never reach here, so they don't pollute the index.
        if let Err(failure) = self.name_block(&id) {
            return self.give_up(&id, prev_head_arc, failure);
        }

        // Catch-up fast path: while well behind wall-clock we're bulk-syncing,
        // so execute the block's transactions optimistically in parallel
        // (Block-STM — byte-identical to serial, see `ExecConfig::parallel_exec`).
        // Near the tip blocks are tiny and
        // arrive every 3s, so the MVCC overhead isn't worth it — fall back to
        // the serial loop. The serial path is always the source of truth (a non-converged
        // round commits nothing and falls back to it). Gated by the
        // `vm.parallel_exec` master switch AND a per-block work gate
        // so light blocks (a few transfers) don't pay the parallel overhead.
        self.exec_config.parallel_exec = self.parallel_exec_enabled
            && is_catching_up(block)
            && tron_executor::block_worth_parallel(&block.transactions);

        // Catch-up fast path: while the block we're applying is well
        // behind wall-clock we're doing bulk sync, so defer the expensive
        // per-store WAL fsync (batched into a barrier inside the commit —
        // see `ExecConfig::defer_store_fsync`). At/near the tip every block
        // fsyncs for full per-block durability. Either way no data is lost:
        // a crash replays the retained cross-store manifests on restart.
        // Only applies on this canonical-extension path; the rarer reorg /
        // reapply paths keep full per-block fsync.
        self.exec_config.defer_store_fsync = is_catching_up(block);

        // Execute. The executor commits dyn_props head + applies every
        // tx atomically inside a session. With an undo store, also
        // persist a per-block undo log for any future reorg. If a
        // cross-store checkpoint is attached, route through it so the
        // block's writes land behind one durable manifest (recovered
        // on next startup if we crash mid-flush).
        // Expected parent is the authoritative executed head, not the
        // stream-hint `prev_id` (see the clean-extension note above).
        //
        // Mid-drain with `vm.pipelined_apply`, the undo+checkpoint route
        // goes through the pipeline instead: same execution, same writes
        // in the same order, but the commit + undo-log I/O runs on a
        // background committer thread, overlapped with the NEXT block's
        // execution. `Ok` then means "executed and visible through the
        // pipeline view"; that it is committed is known at the next apply or at
        // the drain-batch flush, and only there others are told of the block. A
        // commit failure surfaces there too and stops the node as a classic-path
        // commit error does.
        let applied = if self.pipeline_open && self.pipeline.is_some() {
            return match self.execute_in_pipeline(block, executed_head, original_wire.as_deref()) {
                Ok(applied) => {
                    self.unpublished = Some((khaos_head, applied));
                    AcceptOutcome::Accepted(id)
                }
                Err(failure) => self.give_up(&id, prev_head_arc, failure),
            };
        } else {
            self.execute(block, executed_head, original_wire.as_deref())
        };
        match applied {
            Ok(applied) => {
                self.publish(block, &id, applied);
                AcceptOutcome::Accepted(id)
            }
            Err(failure) => self.give_up(&id, prev_head_arc, failure),
        }
    }

    /// The commit of the block `id` is known to have succeeded: clients may see it, and
    /// everybody is told of it.
    fn publish(&mut self, block: &Block, id: &BlockId, applied: Applied) {
        self.becomes_last(block, id, &applied.0);
        self.tell(block, id, applied, None);
    }

    /// Clients may see the block, and it is counted in. This is asked of the state right after it.
    fn becomes_last(&mut self, block: &Block, id: &BlockId, report: &tron_executor::BlockExecutionReport) {
        self.show(block_commit::as_last(id, block));
        self.count_in(id, report);
        self.update_solidified(id.num() as i64);
        #[cfg(test)]
        self.step("shown", id.num() as i64);
    }

    /// Everybody is told of the last block. With `final_num`, the final height after it, the
    /// state is not looked at: what needs it is left to [`Self::becomes_committed`].
    fn tell(&self, block: &Block, id: &BlockId, (report, results): Applied, final_num: Option<i64>) {
        self.notify_index(block, id, &report, results, final_num);
        match final_num {
            Some(_) => self.publish_block_to_pubsub(block, id, &report),
            None => self.announce(block, id, &report, None),
        }
        #[cfg(test)]
        self.step("told", id.num() as i64);
    }

    #[cfg(test)]
    fn step(&self, what: &'static str, num: i64) {
        if let Some(on_step) = &self.on_step {
            on_step(what, num);
        }
    }

    /// Where the note of a change of branch is. Without checkpoints, as in a test, there is none.
    fn data_dir(&self) -> Option<std::path::PathBuf> {
        self.checkpoint.as_ref()?.root_path().parent().map(Into::into)
    }

    /// Note durably that the branch `old`, newest first, is being left for the one that ends with `to`.
    fn note_change(&self, old: &Branch, to: BlockId) -> Result<(), NotApplied> {
        let Some(dir) = self.data_dir() else { return Ok(()) };
        let Some(common) = old.back().and_then(|kb| parent_of(&kb.block)) else { return Ok(()) };
        let left = crate::cut_change::Left { common, blocks: old.iter().rev().map(|kb| kb.id).collect(), to: Some(to) };
        crate::cut_change::write(&dir, &left).map_err(|e| NotApplied::Store(format!("the note of a change of branch: {e}")))
    }

    /// The chain stands on a whole branch again.
    fn end_change(&self) -> Result<(), String> {
        let ended = self.data_dir().map_or(Ok(()), |dir| crate::cut_change::end(&dir));
        ended.map_err(|e| format!("the note of a change of branch: {e}"))
    }

    /// If a stop has cut a change of branch, go back to the branch it was leaving. The start does it
    /// before anybody is answered and before a block is taken. If it is cut itself the next start
    /// does it again. After an error the start may not go on; the note stays.
    pub(crate) fn end_cut_change(&mut self) -> Result<(), String> {
        let Some(dir) = self.data_dir() else { return Ok(()) };
        // One that is not seen may have been removed by a process that did not get it to the disk: after
        // a loss of power it would be there again, and of a chain that has gone on.
        let Some(left) = crate::cut_change::left(&dir)? else { return self.end_change() };
        let head = self.executed_head().map_err(|e| e.to_string())?.ok_or("there is no last block")?;
        let old = *left.blocks.last().ok_or("no branch")?;
        // A repair that goes below both branches proves that and takes the note away itself
        // (`final_blocks::repair`).
        if head.num() < left.common.num() {
            return Err(format!("the last block is {}, below block {} the branches part at", head.num(), left.common.num()));
        }
        // The state is of the old branch if the change had not begun, or was given up. A final height above the common
        // block proves that the other branch was applied whole: when the change began it was not above
        // (`gate_new_head_against_solidified`), and until the note goes it is written at one place alone, with all
        // blocks applied (`write_final_of_branch`). To go back would put another block in the place of a final one. So
        // the chain stays on the other branch, though its last blocks may have been lost since, and taken back by the
        // repair, which has kept the names of those that were final. The network brings them again.
        let settings = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        let final_num = crate::storage::final_height(&settings).map_err(|e| e.to_string())?;
        if final_num > left.common.num() as i64 {
            let last = head.num() as i64;
            if let Some(height) = (last + 1..=final_num).find(|height| self.halt.awaited_at(*height).is_none()) {
                return Err(format!("the last block is {last}, block {height} was final, and which one it was is not known"));
            }
            let index = BlockIndexStore::new(self.state.block_index.clone().ok_or("no index of blocks")?);
            left.is_left_by_the_chain(head, self.halt.awaited_at(last + 1), &index, &self.blocks_backend).map_err(|why| {
                format!("block {final_num} is final, above block {} the branches part at: {why}", left.common.num())
            })?;
            info!(last, final_num, whole = left.to == Some(head), "a stop came at the end of a change of branch; the new branch stays");
            self.state.dyn_props.sync_wal().map_err(|e| format!("the final height is not on disk: {e}"))?;
        } else if head != old {
            warn!(from = head.num(), to = old.num(), "a stop has cut a change of branch; going back to the branch it was leaving");
            self.back_to_left_branch(&left, head)?;
        }
        // Before the note goes: the other branch may be longer, and its names are above the last block.
        self.unname_above_last_block().map_err(|e| format!("the index of blocks: {e}"))?;
        self.end_change()
    }

    fn back_to_left_branch(&mut self, left: &crate::cut_change::Left, head: BlockId) -> Result<(), String> {
        use tron_chainbase::{dynamic_properties_keys as keys, UndoStoreId};
        let undo = self.undo_store.clone().ok_or("no undo log")?;
        let first = left.common.num() as i64 + 1;
        // All is looked at before anything is changed. The last block is the one the index names at its
        // height, so this is asked of it too if it is as high as the common one.
        let index = BlockIndexStore::new(self.state.block_index.clone().ok_or("no index of blocks")?);
        let named = index.get(left.common.num() as i64).map_err(|e| format!("the block the branches part at: {e}"))?;
        if named != left.common {
            return Err(format!("the branches part at {:?}, but the chain has {named:?} there", left.common));
        }
        let blocks = self.blocks_of(left)?;
        for num in first..=head.num() as i64 {
            let record = undo.get(num).map_err(|e| format!("the undo record of block {num}: {e:?}"))?;
            let record = record.ok_or_else(|| format!("no undo record for block {num}"))?;
            let to_common = record.entries.iter().any(|entry| {
                entry.store == UndoStoreId::DynProps
                    && entry.key == keys::LATEST_BLOCK_HEADER_HASH
                    && entry.before.as_deref() == Some(&left.common.as_bytes()[..])
            });
            if num == first && !to_common {
                return Err(format!("block {num} was not applied to the block both branches have"));
            }
        }
        for num in (first..=head.num() as i64).rev() {
            self.take_back(num, &undo).map_err(|e| e.to_string())?;
        }
        self.taken_back_from(Some(first));
        let now = self.executed_head().map_err(|e| e.to_string())?;
        if now != Some(left.common) {
            return Err(format!("taken back to {now:?}, not to {:?}", left.common));
        }
        // Whether the chain has a transaction is asked of every block that is applied. The mark for it may
        // be lost, or be of a block of the other branch from which no way leads down any more, for a block
        // is lost: it would hold here, and end with the first block that is applied. So it is made out here
        // whole, by all blocks of the last day. The start does the same once more at its end.
        if let Some(chain) = &self.state.chain {
            let settings = DynamicPropertiesStore::new(self.state.dyn_props.clone());
            chain.complete(&settings).map_err(|e| format!("the transactions of the chain: {e}"))?;
        }
        self.exec_config.defer_store_fsync = false;
        for kb in &blocks {
            self.apply_of_branch(kb, &kb.block).map_err(|e| format!("block {} of the branch: {e}", kb.num))?;
        }
        let now = self.executed_head().map_err(|e| e.to_string())?;
        if now.as_ref() != left.blocks.last() {
            return Err(format!("the last block is {now:?} after all"));
        }
        Ok(())
    }

    /// The blocks of the branch from the disk, each proven by its own bytes to be the one that is named,
    /// upon the one before it and with the transactions its header tells of.
    fn blocks_of(&self, left: &crate::cut_change::Left) -> Result<Vec<Arc<tron_consensus::KhaosBlock>>, String> {
        let store = BlockStore::new(self.blocks_backend.clone());
        let mut parent = left.common;
        let mut blocks = Vec::with_capacity(left.blocks.len());
        for id in &left.blocks {
            let told = |why: String| format!("block {} of the branch: {why}", id.num());
            let raw = store.get_raw(id).map_err(|e| told(e.to_string()))?;
            let block = tron_executor::stored_block(id, &raw).map_err(told)?;
            if parent_of(&block) != Some(parent) {
                return Err(told("what is stored is another block".into()));
            }
            parent = *id;
            blocks.push(tron_consensus::KhaosBlock::new_with_raw(block, Some(raw)).ok_or_else(|| told("no header".into()))?);
        }
        Ok(blocks)
    }

    /// Whether others can be told of the block under commit beside the commit of the next one,
    /// which changes the state meanwhile: nobody waits for the state to be at rest, the
    /// archive and the log end with the block before it, and no events are made, which take
    /// the names of a contract from the state. Asked once for each block; who comes later has
    /// the next one.
    fn may_tell_beside(&self) -> bool {
        let waited_for = self.undo_store.as_ref().is_some_and(|undo| undo.changes().waited_for());
        let Some((kb, (report, _))) = &self.unpublished else { return false };
        let no_events = self.event_bus.as_ref().is_none_or(EventBus::is_empty);
        !waited_for
            && no_events
            && self.index_hook.as_ref().is_none_or(|hook| hook.end_before(&kb.block, report))
    }

    /// The last block of the pipeline is committed. All is done that takes the state right after
    /// it; what is given back is left to [`Self::tell`].
    fn becomes_committed(&mut self) -> Option<(Arc<tron_consensus::KhaosBlock>, Applied, i64)> {
        let (kb, applied) = self.unpublished.take()?;
        self.becomes_last(&kb.block, &kb.id, &applied.0);
        self.drop_included_txs_from_mempool(&applied.0);
        let settings = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        let final_num = self.halt.final_to_tell.read(&settings);
        Some((kb, applied, final_num))
    }

    /// The chain has gone over to `branch`, whose blocks, oldest first, have done what
    /// `applied` says. They are told of only now, one by one as if they had come so: of a
    /// branch that was refused nobody hears anything here. `final_num` was the final height before the change.
    fn publish_branch(
        &mut self,
        branch: &[(&tron_consensus::KhaosBlock, &Block)],
        applied: &[OfBranch],
        mut final_num: i64,
    ) {
        for ((kb, block), of) in branch.iter().zip(applied) {
            self.count_in(&kb.id, &of.report);
            let raised = of.final_block.as_ref().ok().copied().flatten().filter(|solid| *solid > final_num);
            self.tell_final(raised);
            final_num = raised.unwrap_or(final_num);
            self.announce(block, &kb.id, &of.report, Some(final_num));
        }
    }

    /// The block is in the chain.
    fn count_in(&mut self, id: &BlockId, report: &tron_executor::BlockExecutionReport) {
        self.halt.store_works(id.num() as i64);
        self.stats.blocks_applied += 1;
        if let Some(m) = &self.metrics {
            m.inc_blocks_applied();
            // Reflect the new head pointer in the gauge too —
            // operators care about how far the node has progressed.
            m.set_head_block_number(id.num() as i64);
        }
        self.apply_sr_rotation(report);
    }

    /// Tell the subscribers of a block that has been counted in. `final_num`: the final height after it, if that is
    /// not the stored one.
    fn announce(
        &self,
        block: &Block,
        id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
        final_num: Option<i64>,
    ) {
        self.emit_block_events(block, id, report, final_num);
        self.publish_block_to_pubsub(block, id, report);
        self.drop_included_txs_from_mempool(report);
    }

    /// [`Self::publish`] the last block the pipeline has committed, unless that is done.
    fn publish_committed(&mut self) {
        if let Some((kb, applied)) = self.unpublished.take() {
            self.publish(&kb.block, &kb.id, applied);
        }
    }

    /// The last block is committed and told of, and the next one is not under commit yet:
    /// whoever waits for that may read.
    fn give_way(&self) {
        /// The most a block waits for them.
        const MOMENT: Duration = Duration::from_millis(5);
        if let Some(undo) = &self.undo_store {
            undo.changes().give_way(MOMENT);
        }
    }

    /// Clients see the chain up to this block from now on.
    fn show(&self, last: tron_rpc::LastBlock) {
        if let Some(filters) = self.names().filters {
            filters.show(last);
        }
    }

    /// The blocks `old`, newest first, are about to be taken back: clients see those
    /// before them.
    fn show_before(&self, old: &Branch) -> Result<(), NotApplied> {
        let Some(oldest) = old.back() else { return Ok(()) };
        let raw = oldest.block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
        let Some(parent) = raw.and_then(|raw| <[u8; 32]>::try_from(&raw.parent_hash[..]).ok()) else { return Ok(()) };
        let id = BlockId::from_raw(parent);
        let below = match oldest.parent() {
            Some(below) => block_commit::as_last(&id, &below.block),
            None => match BlockStore::new(self.blocks_backend.clone()).get(&id) {
                Ok(below) => block_commit::as_last(&id, &below),
                // Its time alone is not known then.
                Err(tron_chainbase::StoreError::NotFound) => tron_rpc::LastBlock { id, time: 0 },
                Err(e) => return Err(NotApplied::Store(format!("the block before the branches: {e}"))),
            },
        };
        self.show(below);
        Ok(())
    }

    /// Execute a block on the state as it is, store its results and commit, with the undo
    /// log and the checkpoint.
    fn execute(
        &self,
        block: &Block,
        expected_parent: Option<BlockId>,
        original_wire: Option<&[TxWireInfo]>,
    ) -> Result<Applied, NotApplied> {
        let undo_store = self.undo_store.as_ref();
        let run = || block_commit::execute(block, &self.halt.final_owed, &self.state.dyn_props, self.state.chain.as_ref(), self.index_hook.as_deref(), |store| {
            match (undo_store, &self.checkpoint, &self.assisted_sync) {
                (Some(undo), Some(checkpoint), Some(partners)) => tron_executor::execute_block_with_observer(
                    &self.state,
                    block,
                    expected_parent,
                    undo,
                    checkpoint,
                    &self.exec_config,
                    original_wire,
                    &block_commit::Recorded { partners: partners.as_ref(), store },
                ),
                (undo, checkpoint, _) => tron_executor::execute_block_recorded(
                    &self.state,
                    block,
                    expected_parent,
                    undo,
                    checkpoint.as_ref().filter(|_| undo.is_some()),
                    &self.exec_config,
                    original_wire,
                    store,
                ),
            }
        });
        let applied = match (undo_store, &self.checkpoint) {
            (Some(undo), Some(checkpoint)) => block_commit::commit_once(&self.state, undo, checkpoint, run),
            _ => run(),
        };
        applied.map_err(|failure| match failure {
            // Without either the state is written as the block is executed.
            NotApplied::Store(reason) if undo_store.is_none() => {
                NotApplied::Commit(reason)
            }
            failure => failure,
        })
    }

    /// [`Self::execute`] with the commit left to the pipeline.
    fn execute_in_pipeline(
        &mut self,
        block: &Block,
        expected_parent: Option<BlockId>,
        original_wire: Option<&[TxWireInfo]>,
    ) -> Result<Applied, NotApplied> {
        // Without it the state is read as it is stored, which is that of the block
        // before once its commit is joined.
        let mut pipeline = self.pipeline.take().expect("the pipeline is open");
        let (hook, config) = (self.index_hook.clone(), self.exec_config);
        let chain = self.state.chain.clone();
        let (halt, settings) = (self.halt.clone(), self.state.dyn_props.clone());
        let applied = block_commit::execute(block, &halt.final_owed, &settings, chain.as_ref(), hook.as_deref(), |store| {
            let prepared = pipeline.prepare(block, expected_parent, &config, original_wire)?;
            let beside = self.may_tell_beside();
            pipeline.join()?;
            let told_beside = match beside {
                true => self.becomes_committed(),
                false => {
                    self.publish_committed();
                    self.give_way();
                    None
                }
            };
            // The final height after the block before is written first. While it is not, this one waits, and the
            // state is that of the block before.
            let handed = match halt.final_owed.any() {
                true => Err(tron_executor::BlockExecError::Checkpoint(tron_chainbase::CheckpointError::Io(
                    "the final height after the block before is not written yet".into(),
                ))),
                false => pipeline.hand_over(prepared, store),
            };
            #[cfg(test)]
            if let Ok(report) = &handed {
                self.step("handed over", report.block_id.num() as i64);
            }
            // Also if the next one was not handed over: this one is the last block all the same.
            if let Some((kb, applied, final_num)) = told_beside {
                self.tell(&kb.block, &kb.id, applied, Some(final_num));
            }
            handed
        });
        let commit_failed = pipeline.commit_failed();
        self.pipeline = Some(pipeline);
        applied.map_err(|failure| {
            if !commit_failed {
                return failure;
            }
            self.unpublished = None;
            NotApplied::Commit(format!("the block before: {failure}"))
        })
    }

    /// The block did not become the last one: java `Manager.pushBlock` does
    /// `removeBlk` on any apply throwable, so that the block is retryable. Left in
    /// the fork tree every re-delivery would be `AlreadyKnown`, and the head could
    /// never advance past a block that failed once. The index names nothing above
    /// the last block then.
    ///
    /// After a commit that failed nothing is touched: the next start may find that
    /// the block was committed after all, with its name and its results.
    fn give_up(
        &mut self,
        id: &BlockId,
        head_before: Option<Arc<tron_consensus::KhaosBlock>>,
        failure: NotApplied,
    ) -> AcceptOutcome {
        if let NotApplied::Commit(reason) = failure {
            return self.stop(reason);
        }
        self.khaos.forget(id, head_before);
        if let Err(e) = self.unname_above_last_block() {
            return self.stop(format!("{failure}; the index of blocks: {e}"));
        }
        match failure {
            NotApplied::Refused(reason) => {
                self.stats.blocks_rejected_validation += 1;
                AcceptOutcome::RejectedValidation(reason)
            }
            NotApplied::Block(reason) => AcceptOutcome::RejectedExecution(reason),
            NotApplied::Store(reason) | NotApplied::Commit(reason) => AcceptOutcome::StorageFailed(reason),
        }
    }

    /// Nothing is applied any more, by nobody, until the node is started again.
    fn stop(&self, reason: String) -> AcceptOutcome {
        self.halt.set(&reason);
        AcceptOutcome::StorageFailed(reason)
    }

    fn names(&self) -> ChainNames<'_> {
        let hook = self.index_hook.as_deref();
        ChainNames {
            blocks: &self.blocks_backend,
            index: self.state.block_index.as_ref(),
            hook,
            filters: block_commit::filters_of(hook, self.pubsub.as_ref()),
        }
    }

    /// Let the index name `id` at its height, durably. Before the block is executed,
    /// so that up to the head the index always names the blocks the state stands on.
    fn name_block(&self, id: &BlockId) -> Result<(), NotApplied> {
        let names = self.names();
        let named = names.name(id).and_then(|()| names.make_durable());
        named.map_err(|e| NotApplied::Store(format!("the name of block {}: {e}", id.num())))
    }

    /// Take the names above the last block away, which a pipeline may still be
    /// committing. Returns the blocks they were of.
    fn unname_above_last_block(&self) -> Result<Vec<BlockId>, crate::storage::StorageError> {
        let dp = DynamicPropertiesStore::new(self.exec_state_view().dyn_props.clone());
        // The first block of all may be named already, so the index does not say here
        // whether the chain has begun.
        let last = crate::storage::last_block(&dp, None)?;
        Ok(self.names().unname_above(last.map_or(0, |last| last.num() as i64))?)
    }

    /// Whether every transaction of `block` names a block of the chain below it (java
    /// `Manager.validateTapos`). The index must name the blocks up to its parent.
    fn check_ref_blocks(&self, block: &Block) -> Result<(), NotApplied> {
        let (true, Some(index)) = (self.strict_ref_block, &self.state.block_index) else { return Ok(()) };
        let raw = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref());
        let parent = raw.map_or(0, |raw| raw.number).saturating_sub(1);
        for (i, tx) in block.transactions.iter().enumerate() {
            // One without `raw_data` has no contract, and the executor refuses the block for it.
            let Some(raw) = tx.raw_data.as_ref() else { continue };
            crate::ref_block::validate_ref_block(raw, parent, index).map_err(|e| {
                let reason = format!("ref_block (tx {i}): {e}");
                match e {
                    crate::ref_block::RefBlockError::Store(_) => NotApplied::Store(reason),
                    _ => NotApplied::Refused(reason),
                }
            })?;
        }
        Ok(())
    }

    /// Apply one block of the branch the chain changes to. Its slot, its witness and the blocks
    /// its transactions name could not be judged when it came: only now the state and the index
    /// are those of its parent. java does the same in `applyBlock`, on a branch too. The blocks of
    /// the old branch have been judged and are not asked again.
    fn apply_new_of_branch(&self, kb: &tron_consensus::KhaosBlock, block: &Block) -> Result<OfBranch, NotApplied> {
        self.validate_block_consensus_gate(block, parent_of(block))?;
        self.check_ref_blocks(block)?;
        self.apply_of_branch(kb, block)
    }

    /// Apply one block of a branch the chain changes to, or changes back to. What is final
    /// by it is only noted: that counts once the whole branch is taken.
    fn apply_of_branch(&self, kb: &tron_consensus::KhaosBlock, block: &Block) -> Result<OfBranch, NotApplied> {
        self.name_block(&kb.id)?;
        // The fork tree retained each branch block's ORIGINAL wire bytes
        // (khaos push_with_raw), so the re-apply derives per-tx wire ids +
        // sizes exactly like the first-acceptance path. `None` (seeded or
        // in-memory blocks) falls back to prost-derived values.
        let wire = kb.raw.as_deref().and_then(tx_wire_infos_from_block_bytes);
        let (report, results) = self.execute(block, None, wire.as_deref())?;
        self.show(block_commit::as_last(&kb.id, block));
        // Block by block: also when a later one fails, the results, the archive
        // and the firehose have what was applied and what was taken back.
        self.notify_index(block, &kb.id, &report, results, None);
        Ok(OfBranch { report, final_block: self.final_height().after(kb.num) })
    }

    /// Block `num` of the new branch was not applied, or one of the old branch not taken
    /// back. Take back those of the new one that were applied, `applied`, and apply the
    /// `taken_back` newest of the old one again (java `Manager.switchFork`, whose catch
    /// does the same). A failure on this way stops the node.
    fn back_to_old_branch(
        &mut self,
        num: i64,
        failure: NotApplied,
        applied: &[i64],
        taken_back: usize,
        path_old: &Branch,
        path_new: &Branch,
    ) -> AcceptOutcome {
        let reason = format!("change of branch failed at block {num}: {failure}");
        error!(block = num, applied = applied.len(), taken_back, %failure, "change of branch failed; reverting to original chain");
        if matches!(failure, NotApplied::Commit(_)) {
            return self.stop(reason);
        }
        let restored = self.restore(applied, taken_back, path_old).and_then(|()| {
            self.unname_above_last_block().map_err(|e| NotApplied::Store(format!("the index of blocks: {e}")))
        });
        if let Err(failure) = restored {
            // After a commit that failed nothing is touched, as in `give_up`. Otherwise
            // the last block is known, and the next start takes away what is above it if
            // that cannot be had now.
            if !matches!(failure, NotApplied::Commit(_)) {
                if let Err(e) = self.unname_above_last_block() {
                    warn!(error = %e, "names above the last block are left in the index");
                }
            }
            return self.stop(format!("{reason}; the original chain is not restored: {failure}"));
        }
        if let Err(e) = self.end_change() {
            return self.stop(format!("{reason}; {e}"));
        }
        // The ENTIRE new branch leaves the fork tree. Left there, every
        // re-delivery of it would short-circuit to `AlreadyKnown` and the
        // switch would never be re-attempted, while the head stays frozen.
        // `remove` re-elects the head to the highest remaining linked block
        // (possibly an unrelated sibling), so pin it to the one just restored.
        // If a store failed the branch is as good as before. It waits as a whole, oldest first:
        // nobody would send its older blocks again.
        for kb in path_new {
            if matches!(failure, NotApplied::Store(_)) && !self.waits(&kb.id) {
                self.ready_orphans.push_front((kb.block.clone(), kb.raw.as_deref().map(<[u8]>::to_vec)));
            }
            self.khaos.remove(&kb.id);
        }
        if let Some(old_head) = path_old.front().and_then(|kb| self.khaos.get(&kb.id)) {
            self.khaos.set_head(old_head);
        }
        self.show_again(path_old);
        warn!(failed_block = num, reapplied = taken_back, "reorg aborted; original chain restored");
        let reason = format!("{reason} (original chain restored; head unchanged)");
        match failure {
            NotApplied::Refused(_) => {
                self.stats.blocks_rejected_validation += 1;
                AcceptOutcome::RejectedValidation(reason)
            }
            NotApplied::Block(_) => AcceptOutcome::RejectedExecution(reason),
            NotApplied::Store(_) | NotApplied::Commit(_) => AcceptOutcome::StorageFailed(reason),
        }
    }

    /// Take the blocks `applied` back and apply the `taken_back` newest of `path_old`, which
    /// is newest first, again.
    fn restore(&self, applied: &[i64], taken_back: usize, path_old: &Branch) -> Result<(), NotApplied> {
        let newest_first: Vec<i64> = applied.iter().rev().copied().collect();
        let oldest = applied.first().copied();
        let undo_store = self.undo_store.as_ref().ok_or_else(|| NotApplied::Commit("no undo log".into()))?;
        for num in newest_first {
            self.take_back(num, undo_store)?;
        }
        // All of them, or those of the old branch alone: one of these was not taken back.
        self.taken_back_from(oldest.or(path_old.iter().take(taken_back).last().map(|kb| kb.num)));
        for kb in path_old.iter().take(taken_back).rev() {
            self.apply_of_branch(kb, &kb.block)?;
        }
        Ok(())
    }

    /// Before the first block of the branch `old` is taken back. An error of the store leaves
    /// all as it was; after one of the commit nobody knows what the disk has.
    ///
    /// A node that catches up has kept the checkpoints of its last blocks. All are of commits
    /// that succeeded: one that failed has stopped it (`halt`), and it does not come here.
    /// The newest one is asked all the same whether it is of the last block.
    /// From here on every block, taken back or applied, is one commit that leaves none.
    fn begin_change(&self, old: &Branch) -> Result<(), NotApplied> {
        if let Some(checkpoint) = &self.checkpoint {
            old.front()
                .map_or(Ok(()), |last| newest_is_of(checkpoint, &last.id))
                .and_then(|()| tron_executor::settle_checkpoints(&self.state, checkpoint).map_err(|e| e.to_string()))
                .map_err(|e| NotApplied::Commit(format!("no block taken back, the stores are not on disk: {e}")))?;
        }
        // By the states of the other branch a lower one may be reckoned.
        let synced = self.halt.final_owed.make_durable(&self.state.dyn_props);
        synced.map_err(|e| NotApplied::Commit(format!("no block taken back, the final height is not on disk: {e}")))?;
        self.show_before(old)
    }

    /// Take the last block, `num`, back: the only way to do it with an undo log.
    fn take_back(&self, num: i64, undo_store: &tron_chainbase::BlockUndoStore) -> Result<(), NotApplied> {
        let failed = |e| NotApplied::Commit(format!("block {num} not taken back: {e}"));
        let Some(checkpoint) = &self.checkpoint else {
            return tron_executor::rollback_block(&self.state, num, undo_store).map(|_| ()).map_err(failed);
        };
        block_commit::commit_once(&self.state, undo_store, checkpoint, || {
            tron_executor::rollback_block_with_checkpoint(&self.state, num, undo_store, checkpoint).map_err(failed)
        })
    }

    /// The state is that before block `num`, those from it on having been taken back.
    fn taken_back_from(&self, num: Option<i64>) {
        if let (Some(hook), Some(num)) = (&self.index_hook, num) {
            hook.taken_back_to(num - 1);
        }
    }

    /// The branch `old`, newest first, is the chain after all.
    fn show_again(&self, old: &Branch) {
        if let Some(newest) = old.front() {
            self.show(block_commit::as_last(&newest.id, &newest.block));
        }
    }

    /// Push `newHeads` + per-log notifications to the WebSocket
    /// pubsub broker. No-op when no broker is attached. Called
    /// after each successful block-apply; the report carries the
    /// VM logs already grouped by tx.
    fn publish_block_to_pubsub(
        &self,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
    ) {
        let Some(broker) = self.pubsub.as_ref() else {
            return;
        };
        broker.publish_head(tron_rpc::pubsub::head_event_from_block(block, block_id.as_bytes()));
        let block_number = block_id.num() as i64;
        let block_hash = *block_id.as_bytes();
        for tx_result in &report.tx_results {
            for (log_index, vm_log) in tx_result.vm_logs.iter().enumerate() {
                broker.publish_log(tron_rpc::pubsub::log_event_from_vm_log(
                    vm_log,
                    block_number,
                    &block_hash,
                    &tx_result.tx_id,
                    log_index,
                ));
            }
        }
    }

    /// Tell the archive, the firehose, the filters and the index follower of a
    /// block whose state is committed and whose `results` are stored. Fires once
    /// per applied block on the clean extension and on both reorg paths, before the
    /// block is announced: whoever is told of it can read its results. `final_num`: see
    /// [`Self::tell`].
    fn notify_index(
        &self,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
        results: Option<crate::index_hook::StoredResults>,
        final_num: Option<i64>,
    ) {
        let (Some(hook), Some(results)) = (&self.index_hook, results) else {
            // The hook would tell the filters. Without results they know of blocks alone.
            if let Some(broker) = &self.pubsub {
                let parent = crate::index_hook::parent_id(block);
                broker.filters().block_applied(*block_id, parent, Vec::new());
            }
            return;
        };
        hook.announce_next(block, block_id, report, results, final_num);
    }

    /// Drop every transaction in `block` from the mempool's pending
    /// pool. Called after a successful block-apply so peer-relayed
    /// txs (which entered our mempool via the pull-based inventory
    /// cycle) don't sit around once they're on chain. Mirrors the
    /// `mempool.remove_all` in `SrRuntime::try_produce` — same
    /// rationale, applied to the inbound (sync) side.
    ///
    /// No-op when no mempool is attached.
    fn drop_included_txs_from_mempool(&self, report: &tron_executor::BlockExecutionReport) {
        let Some(mempool) = self.mempool.as_ref() else {
            return;
        };
        // The executor's per-tx ids are wire-derived (sha256 of each tx's
        // ORIGINAL raw_data span) — the same ids the pool keys by, so removal
        // matches even for txs whose raw_data carries unknown fields a prost
        // re-encode would drop. All-zero ids mark structurally-empty txs.
        let ids = report.tx_results.iter().map(|r| r.tx_id).filter(|id| *id != [0u8; 32]);
        mempool.remove_all(&ids.collect::<Vec<_>>());
        // Age out stale/expired pending txs on every applied block (java runs
        // PendingManager per block); complements the 5s sampler sweep.
        mempool.evict_expired(tron_mempool::now_ms());
    }

    /// The transactions of the blocks taken back go into the pool again, those the
    /// new branch has not (`new_branch`, its blocks as they were applied): java
    /// `Manager.eraseBlock`, `PendingManager.close` and `Manager.rePush`. What the
    /// new head does not allow is dropped without a word, as in java.
    ///
    /// Only after the whole change, for the pool judges by the state of the head.
    /// Until then the pool knows them as included, as before.
    fn repush_reorged_txs(&self, reverted_blocks: &Branch, new_branch: &[OfBranch]) {
        let Some(mempool) = self.mempool.as_ref() else {
            return;
        };
        let stay: std::collections::HashSet<[u8; 32]> =
            new_branch.iter().flat_map(|of| of.report.tx_results.iter().map(|result| result.tx_id)).collect();
        let mut total = 0usize;
        let mut accepted = 0usize;
        let mut dropped = 0usize;
        let mut block_count = 0usize;
        for kb in reverted_blocks {
            block_count += 1;
            let (taken, not_taken) = give_back(mempool, &kb.block, kb.raw.as_deref(), &stay);
            total += taken + not_taken;
            accepted += taken;
            dropped += not_taken;
        }
        if total > 0 {
            info!(
                reverted_blocks = block_count,
                txs_total = total,
                txs_repushed = accepted,
                txs_dropped = dropped,
                "mempool repushed txs from reorged blocks"
            );
        }
    }

    /// Fold this block's [`MaintenanceRotation`] (if any) into the
    /// shared [`tron_consensus::SrEpochSnapshot`]. Mirrors java-tron's
    /// `MaintenanceManager.applyBlock` populating `beforeWitness` /
    /// `currentWitness` / `beforeMaintenanceTime` so the PBFT runtime
    /// can validate cross-rotation votes correctly.
    fn apply_sr_rotation(&self, report: &tron_executor::BlockExecutionReport) {
        let Some(rot) = &report.maintenance else {
            return;
        };
        let Some(snap) = &self.sr_snapshot else {
            return;
        };
        let Ok(mut guard) = snap.write() else {
            warn!("sr snapshot poisoned; skipping rotation update");
            return;
        };
        guard.rotate(
            rot.prev_active.clone(),
            rot.new_active.clone(),
            rot.before_maintenance_time_ms,
        );
    }

    /// Whether the block is signed by the key its witness has named. The state is read through the
    /// pipeline view. A read that fails is a fault of the stores and not of the block, whatever
    /// the answer would have been.
    fn verify_signer(&self, block: &Block) -> Result<(), NotApplied> {
        let failed = Arc::new(std::sync::OnceLock::new());
        let watched = |store: &Arc<dyn KvBackend>| -> Arc<dyn KvBackend> {
            Arc::new(SessionBackend::watched(store.clone(), failed.clone()))
        };
        let view = self.exec_state_view();
        let watching = StateBackends { accounts: watched(&view.accounts), dyn_props: watched(&view.dyn_props), ..view.clone() };
        let signed = tron_executor::verify_block_signer(block, &watching);
        if let Some(e) = failed.get() {
            return Err(NotApplied::Store(format!("witness sig: a read failed: {e}")));
        }
        signed.map_err(|e| {
            let reason = format!("witness sig: {e}");
            if block_commit::is_store_failure(&e) { NotApplied::Store(reason) } else { NotApplied::Refused(reason) }
        })
    }

    /// DPoS consensus gate — port of java `DposService.validBlock`
    /// (consensus/.../dpos/DposService.java:113-149).
    ///
    /// `last` is the block it is applied upon, whose state is asked: the last block, or the
    /// parent on a branch. Without one, or with the first block of all, the block passes as
    /// java's `getLatestBlockHeaderNumber() == 0` lets it. Otherwise
    /// [`tron_consensus::validate_block_consensus`] enforces, in java's order:
    /// timestamp grid alignment (gated), strict slot monotonicity (ungated), non-zero relative
    /// slot (gated), and the scheduled-witness identity (ungated).
    ///
    /// A chain that has begun has the time of its last block, the flag of maintenance and the
    /// schedule. If one of them is not there or cannot be read, the stores are at fault and not the
    /// block. Only a driver of a test may have a state without them; it does not ask for the blocks
    /// its transactions name either.
    fn validate_block_consensus_gate(&self, block: &Block, last: Option<BlockId>) -> Result<(), NotApplied> {
        use tron_chainbase::dynamic_properties_keys as keys;
        if last.is_none_or(|last| last.num() == 0) {
            return Ok(());
        }
        let strict = self.strict_ref_block;
        let lost = |what: &str| match strict {
            true => Err(NotApplied::Store(format!("the stores do not have {what}"))),
            false => Ok(()),
        };
        let not_read = |e: tron_chainbase::StoreError| NotApplied::Store(format!("the slot of the next block: {e}"));

        // Read through the pipeline view so that what the block before wrote is seen, as the
        // schedule after a maintenance.
        let view = self.exec_state_view();
        let dp = DynamicPropertiesStore::new(view.dyn_props.clone());
        let Some(head_time) = dp.try_latest_block_header_timestamp().map_err(not_read)? else {
            return lost("the time of the last block");
        };
        // Only a chain begun here has it in the database. java takes it from its configuration, where
        // that of mainnet and of Nile is 0, and so does whoever counts slots by the state
        // (`DynamicPropertiesStore::head_slot`). It is not written: that it is there tells of a
        // chain begun here.
        let genesis_time = match dp.try_get_long(keys::GENESIS_BLOCK_TIMESTAMP).map_err(not_read)? {
            Some(time) => time,
            None if strict => 0,
            None => return Ok(()),
        };
        let schedule = view.witness_schedule.as_ref().map(|store| WitnessScheduleStore::new(store.clone()).load_active());
        let active = schedule.transpose().map_err(not_read)?.flatten().unwrap_or_default();
        if active.is_empty() {
            return lost("the schedule of witnesses");
        }
        // `lastHeadBlockIsMaintenance()` = `getStateFlag() == 1`.
        let head_was_maintenance = match dp.try_get_long(keys::STATE_FLAG).map_err(not_read)? {
            Some(flag) => flag == 1,
            None if strict => return lost("the flag of maintenance"),
            None => false,
        };
        // Not there means off, as before the proposal.
        let allow_opt = dp.try_get_long(keys::CONSENSUS_LOGIC_OPTIMIZATION).map_err(not_read)? == Some(1);
        tron_consensus::validate_block_consensus(block, &active, head_time, genesis_time, head_was_maintenance, allow_opt)
            .map_err(|e| NotApplied::Refused(format!("consensus: {e:?}")))
    }

    /// The final height by the state after the last block, read through the pipeline view so that what that block
    /// wrote is seen while its commit is under way. The stored height is that of the base store: no block writes it.
    fn final_height(&self) -> FinalHeight<'_> {
        let view = self.exec_state_view();
        FinalHeight {
            owed: &self.halt.final_owed,
            settings: &self.state.dyn_props,
            witnesses: &view.witnesses,
            schedule: view.witness_schedule.as_ref(),
        }
    }

    /// Move the final block to that of the state after `last`, the last block applied, and tell of it. If it cannot be
    /// written nobody hears of it, and the next block waits for it ([`Self::settle_final`]).
    fn update_solidified(&self, last: i64) {
        let finals = self.final_height();
        match finals.move_to(finals.after(last)) {
            Ok(raised) => self.tell_final(raised),
            Err(e) => error!(error = %e, last, "the final height is not written; no block is taken before it is"),
        }
    }

    /// Before a block is judged, whatever its branch: the final height after `last`, the last block, is written if that
    /// was not possible before.
    fn settle_final(&self, last: Option<BlockId>) -> Result<(), String> {
        let raised = self.final_height().settle(last.map_or(0, |last| last.num() as i64))?;
        self.tell_final(raised);
        Ok(())
    }

    /// Tell of the final height, if it has risen.
    fn tell_final(&self, raised: Option<i64>) {
        let Some(solid) = raised else { return };
        if let Some(m) = &self.metrics {
            m.set_solidified_block_number(solid);
        }
        // solidityTrigger — java posts one whenever the solidified
        // pointer advances (EventPluginLoader SOLIDITY topic).
        if let Some(bus) = &self.event_bus {
            if !bus.is_empty() {
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis() as i64)
                    .unwrap_or(0);
                bus.emit_solidified_block(&tron_eventer::trigger::SolidifiedBlockEvent::new(solid, now_ms));
            }
        }
    }

    /// Recompute the solidified pointer from the persisted witness store at
    /// startup, before processing anything new.
    ///
    /// Without this a node resumed at or near `solid + WALK_HORIZON`
    /// deadlocks: `gate_new_head_against_solidified` rejects the next block
    /// before any apply can run [`Self::update_solidified`]. Because the
    /// per-witness `LatestBlockNum` values are durable in the witness store,
    /// the startup recompute is identical to the per-block path —
    /// [`Self::update_solidified`] reads the same persisted state.
    fn seed_solidified_from_disk(&mut self) {
        let head = match self.try_head_number() {
            Ok(head) => head,
            // As in [`Self::reconcile_stores_to_head`]: this is asked once, at the start.
            Err(e) => return self.halt.set(&format!("the height of the last block cannot be read: {e}")),
        };
        if head < 1 {
            return;
        }
        let dp = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        let before = crate::storage::final_height(&dp).ok();
        self.update_solidified(head);
        let after = crate::storage::final_height(&dp).ok();
        // Only the first driver to seed actually moves the pointer; the
        // rest find it already advanced. Log just the real advance.
        if after > before {
            info!(head, solidified = ?after, "seeded DPoS solidified block from disk at startup");
        }
    }

    /// Prune any `block_store` / `block_index` entries ahead of the executed
    /// head at startup.
    ///
    /// `accept_block` persists a block (`block_store` + `block_index`)
    /// *before* the solidified-containment gate and before execution, so a
    /// block that is persisted then gate-rejected is left on disk
    /// yet never executed. `block_index` then leads the executed head; the
    /// inventory-dedup treats the orphan as already-held and never
    /// re-fetches it, so the head can't advance past it and every later
    /// block fails parent-link.
    ///
    /// Removing the orphans restores the invariant that the block stores
    /// never lead the executed head, so the gap is cleanly re-fetched and
    /// re-executed. Runs at each driver's start under the fleet's apply lock,
    /// so a block another applier is in the middle of is never taken for an
    /// orphan; bounded by the reversible window as a backstop. Results are stored
    /// after the name and before the state is committed, so those of every block up
    /// to the head are there, and of the rest none is left. If the orphans cannot be
    /// removed no block is taken.
    fn reconcile_stores_to_head(&mut self) {
        let block_store = BlockStore::new(self.blocks_backend.clone());
        let pruned = self.unname_above_last_block().and_then(|orphans| {
            orphans.iter().try_for_each(|id| block_store.delete(id))?;
            Ok(orphans.len())
        });
        match pruned {
            Ok(0) => self.show_last(),
            Ok(pruned) => {
                self.show_last();
                warn!(
                head = self.head_number(),
                pruned,
                "pruned persist-before-gate block(s) ahead of the executed head; they will be re-fetched and re-executed"
                );
            }
            Err(e) => self.halt.set(&format!("blocks above the last one cannot be removed: {e}")),
        }
    }

    /// Clients see the chain up to the last block of the state, to which nothing is being
    /// written. A chain without a block has nothing to hide yet.
    fn show_last(&self) {
        let props = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        match tron_rpc::LastBlock::of_state(&props) {
            Ok(Some(last)) => self.show(last),
            Ok(None) => {}
            Err(e) => self.halt.set(&format!("the last block cannot be read: {e}")),
        }
    }

    /// TRON's solidified-containment rule on a head switch: whether the chain of the new
    /// head holds the latest solidified block. An error says that it cannot be told, and
    /// nothing may be changed then.
    ///
    /// Without a block applied yet, or none final yet, there is nothing to hold. A block
    /// whose parent is the executed head holds all that the executed chain does; that is
    /// ~every block during sync, and nothing is read for it.
    ///
    /// Any other is judged by where its chain and the executed one meet: at the final
    /// height or above it, both hold the final block. The chains are walked by the parent
    /// hashes, from the executed head, which side-fork pushes don't move; `block_index`
    /// isn't asked. The fork tree has the blocks of both, and the store is asked only for
    /// one it doesn't have. So a node started from a snapshot, whose store has no blocks
    /// below the head, judges as well as any: its tree begins with the head, a branch
    /// that leaves the chain at the head or above is linked to it and meets it there, and
    /// one that leaves below is not linked and does not come this far.
    fn gate_new_head_against_solidified(
        &mut self,
        new_head: &tron_consensus::KhaosBlock,
        executed_head: Option<BlockId>,
    ) -> Result<bool, String> {
        let Some(executed_head) = executed_head else { return Ok(true) };
        if new_head.parent_id() == Some(executed_head) {
            return Ok(true);
        }

        // The final block follows from the last block once that is committed and told
        // of, so a block still in the pipeline is waited for: a branch is not judged by
        // the final block of the one before it. Whoever changes the branch waits too.
        self.flush_pipeline();
        if self.halt.is_set() {
            return Err("the block before could not be committed".into());
        }
        // The block that was waited for may owe its height.
        self.settle_final(Some(executed_head))?;
        // Every chain has the height from its first start on, 0 while no block is final. It is
        // read before it is worked out anew, which would write over it.
        let last = executed_head.num() as i64;
        let stored = crate::storage::final_height(&DynamicPropertiesStore::new(self.state.dyn_props.clone()));
        let stored = stored.map_err(|e| format!("the final height: {e}"))?;
        let by_witnesses = self.final_height().by_witnesses().map_err(|e| format!("the final height: {e}"))?.unwrap_or(0);
        let final_num = stored.max(by_witnesses);
        if final_num > last {
            return Err(format!("the final height is {stored}, {by_witnesses} by the witnesses, and the last block {last}"));
        }
        self.tell_final(self.final_height().move_to(Ok(Some(by_witnesses)))?);
        if final_num < 1 {
            return Ok(true);
        }

        let blocks = BlockStore::new(self.blocks_backend.clone());
        let parent = |id: &BlockId| -> Result<BlockId, String> {
            let parent = match self.khaos.get(id) {
                Some(block) => block.parent_id(),
                None => parent_of(&blocks.get(id).map_err(|e| format!("block {id:?}: {e}"))?),
            };
            parent.filter(|parent| parent.num() + 1 == id.num()).ok_or(format!("block {id:?} names no parent"))
        };
        let (mut old, mut new) = (executed_head, new_head.id);
        // A branch is no longer than what the fork tree holds.
        for _ in 0..2 * WALK_HORIZON {
            if old == new {
                return Ok(true);
            }
            if new.num() as i64 <= final_num && old.num() as i64 <= final_num {
                return Ok(false);
            }
            let higher = if old.num() > new.num() { &mut old } else { &mut new };
            *higher = parent(higher)?;
        }
        Err(format!("block {:?} and the last one do not meet in {WALK_HORIZON} blocks", new_head.id))
    }

    /// Hand the executor's per-tx outcomes to the eventer bus (when
    /// attached) so downstream subscribers see one block trigger +
    /// one transaction trigger per tx, plus a contract-event /
    /// contract-log trigger per successful VM log. The bus's own
    /// `is_empty` check makes this a one-instruction noop on nodes
    /// that don't subscribe.
    fn emit_block_events(
        &self,
        block: &Block,
        id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
        final_num: Option<i64>,
    ) {
        let Some(bus) = &self.event_bus else {
            return;
        };
        if bus.is_empty() {
            return;
        }
        let dyn_props = tron_chainbase::DynamicPropertiesStore::new(self.state.dyn_props.clone());
        let latest_solid = final_num.unwrap_or_else(|| self.halt.final_to_tell.read(&dyn_props));
        let outcomes: Vec<tron_eventer::TxOutcomeSlice> = report
            .tx_results
            .iter()
            .map(|r| tron_eventer::TxOutcomeSlice {
                tx_id: r.tx_id,
                // java-tron `TransactionLogTrigger.result` is the
                // `contractRet` enum string; `contractResult` is the hex
                // of the VM return data. The two are separate fields.
                result: contract_ret_string(r.receipt.result).to_string(),
                contract_result_hex: if r.vm_return_data.is_empty() {
                    String::new()
                } else {
                    hex::encode(&r.vm_return_data)
                },
                energy_usage: r.receipt.energy_usage,
                origin_energy_usage: r.receipt.origin_energy_usage,
                energy_usage_total: r.receipt.energy_usage_total,
                energy_fee: r.receipt.energy_fee,
                net_usage: r.receipt.net_usage,
                net_fee: r.receipt.net_fee,
            })
            .collect();
        tron_eventer::emit_block_and_transactions(
            bus,
            block,
            id.as_bytes(),
            &outcomes,
            latest_solid,
        );
        self.emit_vm_logs(bus, block, id, report, latest_solid);
    }

    /// For each successful VM-bound tx, walk the captured `vm_logs`,
    /// ABI-decode each one via `decode_one_log`, and emit a
    /// `ContractEvent` (decoded) or `ContractLogEvent` (raw fallback)
    /// on the bus. Mirrors java-tron's `LogsFilter` post-execution
    /// emit: only successful txs surface logs, and the per-event
    /// ABI decode is best-effort (missing ABI → raw log).
    fn emit_vm_logs(
        &self,
        bus: &EventBus,
        block: &Block,
        block_id: &BlockId,
        report: &tron_executor::BlockExecutionReport,
        latest_solid: i64,
    ) {
        // Pull the per-block timestamp once.
        let timestamp_ms = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .map(|r| r.timestamp)
            .unwrap_or(0);
        let block_number = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .map(|r| r.number)
            .unwrap_or(0);
        let block_hash_hex = hex::encode(block_id.as_bytes());

        let abi_store = tron_chainbase::AbiStore::new(self.state.abi.clone());
        let contract_store =
            tron_chainbase::ContractStore::new(self.state.contracts.clone());

        for (tx, result) in block.transactions.iter().zip(report.tx_results.iter()) {
            if !matches!(result.outcome, tron_executor::TxOutcome::Success) {
                continue;
            }
            if result.vm_logs.is_empty() {
                continue;
            }

            // origin_address = tx's owner (signer). caller_address for
            // the top-level frame equals origin; nested CALL frames'
            // callers aren't preserved through the executor's flat log
            // list (revm collapses logs across frames). java-tron's
            // logsfilter accepts this approximation — consumers that
            // want per-frame caller info read the trace anyway.
            // java posts base58check addresses on contract triggers.
            let origin_b58 = tx
                .raw_data
                .as_ref()
                .and_then(|r| r.contract.first())
                .and_then(|c| c.parameter.as_ref())
                .map(|any| extract_owner_address_b58(&any.value))
                .unwrap_or_default();
            let tx_id_hex = hex::encode(result.tx_id);

            for (log_index, vm_log) in result.vm_logs.iter().enumerate() {
                // EVM 20-byte → TRON 21-byte (prepend 0x41), then hex.
                let mut tron_addr = [0u8; 21];
                tron_addr[0] = 0x41;
                tron_addr[1..].copy_from_slice(&vm_log.address);
                let contract_addr_b58 = tron_crypto::base58check::encode_check(&tron_addr);
                let creator_b58 = contract_store
                    .get(&tron_crypto::address::Address::from_raw(tron_addr))
                    .ok()
                    .flatten()
                    .map(|c| {
                        if c.origin_address.len() == 21 {
                            tron_crypto::base58check::encode_check(&c.origin_address)
                        } else {
                            String::new()
                        }
                    })
                    .unwrap_or_default();

                let ctx = crate::abi_event_decoder::EventLogContext {
                    time_stamp: timestamp_ms,
                    block_number,
                    block_hash_hex: block_hash_hex.clone(),
                    transaction_id_hex: tx_id_hex.clone(),
                    contract_address_hex: contract_addr_b58,
                    origin_address_hex: origin_b58.clone(),
                    caller_address_hex: origin_b58.clone(),
                    creator_address_hex: creator_b58,
                    unique_id: format!("{}_{}", tx_id_hex, log_index),
                    removed: false,
                    latest_solidified_block_number: latest_solid,
                };

                let decoded = crate::abi_event_decoder::decode_one_log(
                    &ctx,
                    &tron_addr,
                    &vm_log.topics,
                    &vm_log.data,
                    |addr| {
                        // ContractStore key is the 21-byte form.
                        let mut buf = [0u8; 21];
                        if addr.len() == 21 {
                            buf.copy_from_slice(addr);
                        } else {
                            return None;
                        }
                        abi_store
                            .get(&tron_crypto::address::Address::from_raw(buf))
                            .ok()
                            .flatten()
                    },
                );
                match decoded {
                    crate::abi_event_decoder::DecodedLog::Event(ev) => {
                        bus.emit_contract_event(&ev);
                    }
                    crate::abi_event_decoder::DecodedLog::Log(log) => {
                        bus.emit_contract_log(&log);
                    }
                }
            }
        }
    }

    /// Roll back the divergent canonical chain to the most-recent
    /// common ancestor with the new head's chain, then apply the new
    /// fork's blocks in order. Called by `accept_block` when KhaosDb
    /// signals a fork switch and an undo store is attached.
    ///
    /// **Atomicity**: if any block on the new fork fails to apply, we
    /// roll back our partial new-fork progress AND re-apply the
    /// original chain blocks so the executed head returns to its
    /// pre-reorg state. Matches java-tron's `Manager.switchFork`
    /// try/catch-and-rebuild logic.
    fn perform_reorg(
        &mut self,
        new_block: &Block,
        new_block_id: BlockId,
        executed_head: BlockId,
        head_before: Option<Arc<tron_consensus::KhaosBlock>>,
        undo_store: tron_chainbase::BlockUndoStore,
    ) -> AcceptOutcome {
        // Walk back from each tip to the most-recent common ancestor.
        // path_old = blocks on the canonical chain that must be rolled
        // back (newest→oldest). path_new = blocks on the new fork that
        // must be re-applied (we'll reverse it for oldest-first apply).
        let (path_old, path_new) = match self.khaos.get_branch(&executed_head, &new_block_id) {
            Ok(pair) => pair,
            Err(e) => {
                warn!(?e, "khaos.get_branch failed during reorg");
                // The candidate was linked into khaos before this reorg was
                // dispatched; with no common ancestor we cannot switch to it, so
                // remove it (java `Manager.switchFork` removes the candidate
                // branch on `NonCommonBlockException`). Leaving it linked would
                // let a re-delivery be AlreadyKnown-swallowed and the switch
                // never re-attempted.
                self.khaos.forget(&new_block_id, head_before);
                return AcceptOutcome::RejectedValidation(format!(
                    "reorg failed: no common ancestor: {e:?}"
                ));
            }
        };

        // Undo-coverage gate: verify EVERY old-chain block has an undo record
        // BEFORE rolling any of them back. `rollback_block` consumes (deletes)
        // each record as it replays, so discovering a missing record mid-walk
        // would leave a partial-rollback hybrid state — the newer blocks
        // already unwound, the older ones still applied, and no clean way
        // forward. Checking up front turns that into a clean refusal with the
        // chain untouched. This also bounds a reorg to undo coverage
        // structurally: below the coverage floor (from-genesis / pre-PBFT, or a
        // pruned undo log) we refuse rather than corrupt.
        for kb in &path_old {
            match undo_store.get(kb.num) {
                Ok(Some(_)) => {}
                Ok(None) => {
                    warn!(
                        block = kb.num,
                        "reorg refused: undo record missing for an old-chain block; \
                         refusing to roll back past undo coverage (chain untouched)"
                    );
                    self.khaos.forget(&new_block_id, head_before);
                    return AcceptOutcome::RejectedValidation(format!(
                        "reorg refused: missing undo record at block {} \
                         (would roll back past undo coverage)",
                        kb.num
                    ));
                }
                Err(e) => {
                    self.khaos.forget(&new_block_id, head_before);
                    warn!(?e, block = kb.num, "reorg refused: undo record decode failed");
                    return AcceptOutcome::StorageFailed(format!(
                        "reorg refused: undo record decode failed at block {}: {e:?}",
                        kb.num
                    ));
                }
            }
        }

        // Roll back the old chain, newest first. Each block consumes
        // its undo record. Coverage was verified above, so a rollback error
        // here is a genuine apply fault, not a missing-record short-circuit.
        let begun = self.note_change(&path_old, new_block_id).and_then(|()| self.begin_change(&path_old));
        if let Err(failure) = begun {
            return match self.end_change() {
                Ok(()) => self.give_up(&new_block_id, head_before, failure),
                Err(e) => self.stop(format!("{failure}; {e}")),
            };
        }
        for (taken_back, kb) in path_old.iter().enumerate() {
            if let Err(failure) = self.take_back(kb.num, &undo_store) {
                return self.back_to_old_branch(kb.num, failure, &[], taken_back, &path_old, &path_new);
            }
        }

        self.taken_back_from(path_new.back().map(|kb| kb.num));

        // Apply the new fork, oldest first. If a later block fails, those
        // applied are taken back, newest first, and the old chain is applied
        // again.
        let branch = oldest_first(&path_new, &new_block_id, new_block);
        let mut applied: Vec<OfBranch> = Vec::with_capacity(branch.len());
        for (kb, block) in &branch {
            let failure = match self.apply_new_of_branch(kb, block) {
                Ok(of) => {
                    // The next block changes the state it would be reckoned by.
                    let unknown = of.final_block.as_ref().err().map(|e| format!("the final height after it: {e}"));
                    applied.push(of);
                    unknown.map(NotApplied::Store)
                }
                Err(failure) => Some(failure),
            };
            if let Some(failure) = failure {
                let nums: Vec<i64> = branch[..applied.len()].iter().map(|(kb, _)| kb.num).collect();
                return self.back_to_old_branch(kb.num, failure, &nums, path_old.len(), &path_old, &path_new);
            }
        }
        // The last step of which there is a way back.
        let final_before = match self.write_final_of_branch(&applied) {
            Ok(before) => before,
            Err(failure) => {
                let nums: Vec<i64> = branch.iter().map(|(kb, _)| kb.num).collect();
                return self.back_to_old_branch(new_block_id.num() as i64, failure, &nums, path_old.len(), &path_old, &path_new);
            }
        };
        if let Err(e) = self.end_change() {
            return self.stop(e);
        }
        self.publish_branch(&branch, &applied, final_before);
        self.repush_reorged_txs(&path_old, &applied);

        info!(
            old_chain_rolled_back = path_old.len(),
            new_chain_applied = branch.len(),
            new_head = %hex::encode(&new_block_id.as_bytes()[..8]),
            "REORG: switched canonical chain"
        );
        AcceptOutcome::Accepted(new_block_id)
    }

    /// Write what has become final by the blocks of a branch, all of them applied, before the note of the change
    /// goes: the highest height, which may be that after a block in the middle. A start reckons by the last block
    /// alone. Returns the height before. With an error it is as it was, or, if that is not known, of the commit.
    fn write_final_of_branch(&self, applied: &[OfBranch]) -> Result<i64, NotApplied> {
        let settings = DynamicPropertiesStore::new(self.state.dyn_props.clone());
        let read = || crate::storage::final_height(&settings).map_err(|e| format!("the final height: {e}"));
        let before = read().map_err(NotApplied::Store)?;
        let highest = applied.iter().filter_map(|of| of.final_block.as_ref().ok().copied().flatten()).max();
        if let Err(why) = self.final_height().move_to(Ok(highest)) {
            // The blocks it was reckoned by are taken back.
            self.halt.final_owed.forget();
            return Err(if read() == Ok(before) { NotApplied::Store(why) } else { NotApplied::Commit(why) });
        }
        let synced = self.halt.final_owed.make_durable(&self.state.dyn_props);
        synced.map_err(|e| NotApplied::Commit(format!("the final height is not on disk: {e}")))?;
        Ok(before)
    }

    /// Read-only view of the in-memory fork tree. Useful for tests +
    /// the `dump-state` snapshot.
    pub fn khaos(&self) -> &Arc<tron_consensus::KhaosDb> {
        &self.khaos
    }

    pub fn stats(&self) -> DriverStats {
        self.stats.clone()
    }
}

/// Whether the newest checkpoint, if there is any, is of the block `last`. Any other belongs to a
/// commit that did not end: it is the only whole copy of that block's rows and stays.
fn newest_is_of(checkpoint: &tron_chainbase::CheckPointV2, last: &BlockId) -> Result<(), String> {
    let Some(newest) = checkpoint.list().map_err(|e| e.to_string())?.pop() else { return Ok(()) };
    let rows = checkpoint.read(newest).map_err(|e| e.to_string())?;
    let properties = tron_chainbase::UndoStoreId::DynProps.db_name();
    let hash = tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
    let named = rows.iter().rev().find(|row| row.key == hash && row.db_name == properties);
    match named.and_then(|row| row.value.as_deref()) == Some(last.as_bytes().as_slice()) {
        true => Ok(()),
        false => Err(format!("checkpoint {newest} is not of the last block {last:?}: its commit did not end")),
    }
}

// `give_back` catches a panic of the pool under the lock of the appliers.
const _: () = assert!(cfg!(panic = "unwind"), "the node must be built with panics that unwind");

/// Give the pool the transactions of a block that was taken back, but those in `stay`.
/// Returns how many it has now and how many it did not take.
pub(crate) fn give_back(
    mempool: &TxMempool,
    block: &Block,
    raw: Option<&[u8]>,
    stay: &std::collections::HashSet<[u8; 32]>,
) -> (usize, usize) {
    use prost::Message as _;
    let (mut accepted, mut dropped) = (0, 0);
    // Re-push each tx's ORIGINAL wire bytes when they were retained — a prost
    // re-encode of the decoded tx normalizes away unknown raw_data fields, mutating
    // the signed bytes (peers verify the signature over the original preimage and
    // would reject the altered relay). Falls back to the re-encode without them.
    let spans = raw
        .and_then(tron_types::tx_spans_from_block_bytes)
        .filter(|s| s.len() == block.transactions.len());
    for (i, tx) in block.transactions.iter().enumerate() {
        let span = spans.as_ref().map(|s| s[i]);
        let id = span
            .and_then(tron_types::tx_id_from_tx_bytes)
            .or_else(|| tx.raw_data.as_ref().map(|rd| tron_crypto::hash::sha256(&rd.encode_to_vec())));
        if id.is_some_and(|id| stay.contains(&id)) {
            continue;
        }
        // It is in no block of the chain any more: the pool may take it.
        if let Some(id) = id {
            mempool.forget_included(&id);
        }
        let reencoded;
        let raw: &[u8] = match span {
            Some(s) => s,
            None => {
                reencoded = tx.encode_to_vec();
                &reencoded
            }
        };
        // The pool judges it by the state, and a read that fails there may panic. The change of branch is
        // over and the lock of the appliers is held: a transaction less in the pool is all that may come of it.
        let taken = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| mempool.take_back(raw)));
        match taken {
            // In the pool already is fine; the next block will pick it up.
            Ok(Ok(_) | Err(MempoolError::Duplicate)) => accepted += 1,
            Ok(Err(_)) | Err(_) => dropped += 1,
        }
    }
    (accepted, dropped)
}

/// The blocks of a branch down to where it leaves the other, newest first.
type Branch = std::collections::VecDeque<Arc<tron_consensus::KhaosBlock>>;

/// The blocks of `branch`, oldest first. The one that has just come, `id`, is as it came.
fn oldest_first<'a>(
    branch: &'a Branch,
    id: &BlockId,
    came: &'a Block,
) -> Vec<(&'a tron_consensus::KhaosBlock, &'a Block)> {
    branch.iter().rev().map(|kb| (&**kb, if kb.id == *id { came } else { &kb.block })).collect()
}

/// What a block of a branch did, kept until it is known whether the branch is taken.
struct OfBranch {
    report: tron_executor::BlockExecutionReport,
    /// The final block by the state after it.
    final_block: Result<Option<i64>, tron_chainbase::StoreError>,
}

/// See [`SyncDriver::our_blocks`].
struct OurBlocks {
    genesis: BlockId,
    solid: BlockId,
    /// `None` before the first block.
    last: Option<BlockId>,
    node_type: i32,
    lowest: i64,
}

/// One pass's outcome — drives the supervisor's next move.
#[derive(Debug)]
enum PeerOutcome {
    /// Peer reported no more blocks — idle and retry. Never
    /// constructed: the dispatch loop just stays open waiting for new
    /// `BlockInventory`.
    #[allow(dead_code)]
    CaughtUp,
    /// `max_blocks` cap hit.
    CapReached,
    /// Peer dial/handshake/read error — rotate.
    PeerFailure(String),
    /// A store of this node fails. The peer has done nothing: it is neither counted nor avoided, and dialled again
    /// after the pause.
    LocalFailure(String),
}

/// Per-block outcome from `accept_block`.
#[derive(Debug)]
pub enum AcceptOutcome {
    /// Applied to state. In a batch of the pipeline its commit goes on beside the next
    /// block, and others are told of it once that has succeeded.
    Accepted(BlockId),
    /// KhaosDb dedup hit — we already saw this block. Not an error.
    AlreadyKnown(BlockId),
    /// Block linked into the fork tree on a side branch that's not
    /// the canonical head. Recorded for reorg analysis but NOT
    /// applied to state. Not an error.
    SideFork(BlockId),
    /// Another branch overtook our head, and this driver has nothing to roll
    /// the state back with (no undo store). Carries the new head's number
    /// for logging.
    ReorgRequired(BlockId, i64),
    /// Block was on a fork that KhaosDb wanted to promote (longer
    /// than the current head), but the chain back from it does NOT
    /// contain the latest solidified block — promoting it would
    /// silently rewrite finalized history. KhaosDb's head pointer
    /// has been reverted; the block is recorded in the fork tree but
    /// not applied to state. Mirrors java-tron's solidified-containment
    /// guard ("longest chain containing the last solidified block").
    RejectedSolidifiedDiverged(BlockId),
    RejectedValidation(String),
    RejectedExecution(String),
    /// A store of this node could not be read or written. The block is not
    /// applied, and the chain is as it was; or, if that cannot be had, no block
    /// is taken until the node is started again.
    StorageFailed(String),
}

/// Log a per-tx mempool submission outcome at the right level. Spam-
/// shaped failures (Duplicate, Expired) go to `debug` so a noisy peer
/// doesn't fill the log; real-shape failures (BadSignature, Decode)
/// go to `debug` too because peer-controlled inputs are not our bug.
/// Successful submits are silent — `TxMempool` already broadcasts and
/// `drain_pending_txs` traces the outbound side.
fn log_inbound_tx_outcome(outcome: &Result<[u8; 32], MempoolError>) {
    match outcome {
        Ok(_) => {}
        Err(e) => debug!(?e, "peer tx rejected by mempool"),
    }
}

/// Most tx hashes one `Inventory` frame carries, so that a pathologically
/// large pool cannot overflow it; the rest go in the next ones.
const TX_ADV_PER_FRAME: usize = 4096;

/// What is still to be announced to one peer: each tx hash once, the first
/// come first, kept until it is sent.
#[derive(Default)]
struct TxOffers {
    queue: std::collections::VecDeque<[u8; 32]>,
    queued: std::collections::HashSet<[u8; 32]>,
}
impl TxOffers {
    fn push(&mut self, id: [u8; 32]) {
        if self.queued.insert(id) {
            self.queue.push_back(id);
        }
    }
    fn pop(&mut self) -> Option<[u8; 32]> {
        let id = self.queue.pop_front()?;
        self.queued.remove(&id);
        Some(id)
    }
}

/// Drain the mempool broadcast channel and advertise newly-accepted
/// tx hashes to `conn` as one `Inventory{type=TRX, ids=[...]}` frame.
/// Mirrors java-tron's `AdvService.broadcast` → `consumerInvToSpread`
/// → `InventoryMessage` flow: the peer receives just the hashes and
/// pulls the bodies via `FetchInvData` if it doesn't have them.
///
/// Filters against `adv_receive` so we don't echo a hash back to the
/// peer that just told us about it (matches java-tron's
/// `peer.getAdvInvReceive() == null` check). Non-blocking via
/// `try_recv`. On a lagged receiver it re-advertises the full resident
/// pending set, so no accepted tx (including our own local submissions)
/// is silently dropped from relay. With `offer_local` it also announces the
/// pending transactions submitted at this node, whenever they came. What
/// does not fit in the frame stays in `offers` for the next drains.
async fn drain_pending_tx_inventory<S>(
    conn: &mut PeerConnection<S>,
    rx: &mut broadcast::Receiver<[u8; 32]>,
    mempool: &TxMempool,
    adv_receive: &std::collections::HashSet<[u8; 32]>,
    offers: &mut TxOffers,
    offer_local: bool,
    peer: &str,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use prost::Message as _;
    let mut lagged = false;
    loop {
        match rx.try_recv() {
            Ok(tx_id) => offers.push(tx_id),
            Err(broadcast::error::TryRecvError::Empty) => break,
            Err(broadcast::error::TryRecvError::Lagged(n)) => {
                // The channel overflowed and this receiver skipped `n` tx_ids.
                // Don't lose them: the full resident pending set is announced
                // below, so no accepted tx — including our own local
                // submissions — is ever silently dropped from relay.
                warn!(dropped = n, "mempool broadcast channel lagged; self-healing from pending set");
                lagged = true;
                continue;
            }
            Err(broadcast::error::TryRecvError::Closed) => break,
        }
    }
    if lagged {
        mempool.pending_ids().into_iter().for_each(|id| offers.push(id));
    } else if offer_local {
        mempool.local_pending_ids().into_iter().for_each(|id| offers.push(id));
    }
    let mut to_advertise: Vec<Vec<u8>> = Vec::new();
    while to_advertise.len() < TX_ADV_PER_FRAME {
        let Some(id) = offers.pop() else { break };
        // Skip hashes the peer already told us about — they have it (or they
        // advertised it from someone who did), so re-announcing is wasted
        // bytes — and those no longer resident in the mempool (evicted or
        // included meanwhile), which are no news any more.
        if !adv_receive.contains(&id) && mempool.get(&id).is_some() {
            to_advertise.push(id.to_vec());
        }
    }
    if to_advertise.is_empty() {
        return Ok(());
    }
    // Trace relay of locally-submitted (operator) transactions, per peer —
    // lets an operator confirm their own broadcast is reaching the network.
    for id in &to_advertise {
        if id.len() == 32 {
            let mut h = [0u8; 32];
            h.copy_from_slice(id);
            if mempool.get(&h).map_or(false, |p| p.local) {
                info!(tx = %hex::encode(id), peer = %peer, "advertised local transaction to peer");
            }
        }
    }
    let count = to_advertise.len();
    let payload = tron_proto::Inventory {
        r#type: tron_proto::inventory::InventoryType::Trx as i32,
        ids: to_advertise,
    }
    .encode_to_vec();
    if let Err(e) = conn
        .send_frame(Frame {
            ty: MessageType::Inventory,
            payload: Bytes::from(payload),
        })
        .await
    {
        return Err(format!("send tx Inventory: {e}"));
    }
    debug!(count, "advertised tx hashes");
    Ok(())
}

/// Apply an inbound `Inventory{type=TRX, ids=[...]}` to per-peer state:
///   * Record every well-formed 32-byte hash in `adv_receive` (so we
///     don't echo it back in our outbound advertise drain).
///   * Queue every hash we don't already have in the mempool onto
///     `fetch_queue` for the next `FetchInvData` drain.
///
/// Mirrors java-tron's `AdvService.add(item)` for `InventoryType.TRX`.
/// Malformed (non-32-byte) ids are silently skipped — the connection
/// layer doesn't reject them so neither does this stage.
fn process_tx_inventory_advertise(
    ids: &[Vec<u8>],
    mempool: Option<&TxMempool>,
    adv_receive: &mut std::collections::HashSet<[u8; 32]>,
    adv_receive_order: &mut std::collections::VecDeque<[u8; 32]>,
    fetch_queue: &mut std::collections::VecDeque<[u8; 32]>,
    max_adv_receive: usize,
) {
    for raw in ids {
        if raw.len() != 32 {
            continue;
        }
        let mut h = [0u8; 32];
        h.copy_from_slice(raw);
        fifo_set_insert(adv_receive, adv_receive_order, h, max_adv_receive);
        let already_have = mempool.map(|mp| mp.get(&h).is_some()).unwrap_or(false);
        if !already_have {
            fetch_queue.push_back(h);
        }
    }
}

/// How far a branch is followed back: what the fork tree keeps.
const WALK_HORIZON: usize = 1024;

/// How many blocks wait for a store that works while nobody can tell whether they link.
const KEPT_UNSEEN: usize = 16;

/// The id of the parent the header names.
pub(crate) fn parent_of(block: &Block) -> Option<BlockId> {
    let raw = block.block_header.as_ref()?.raw_data.as_ref()?;
    Some(BlockId::from_raw(raw.parent_hash[..].try_into().ok()?))
}

/// Depth of the recent-ancestor window seeded into KhaosDb on start. Bounded
/// by khaos capacity (1024) and far deeper than any DPoS-final fork.
const SEED_WINDOW: i64 = 256;

/// The stored main chain's last blocks, oldest first, for an empty fork tree.
/// Whole or not at all: every block is the one its index row names, stands on
/// the one before it, and the last is the executed head itself — never another
/// block of that height, and never an empty window. Each with its bytes, for the sizes and the
/// ids of its transactions are of these if it has to be applied again.
pub(crate) fn stored_ancestry(
    index: &Arc<dyn KvBackend>,
    blocks: &Arc<dyn KvBackend>,
    head_num: i64,
    head_id: &BlockId,
) -> Result<Vec<(Block, Vec<u8>)>, String> {
    let index = BlockIndexStore::new(index.clone());
    let blocks = BlockStore::new(blocks.clone());
    let lowest = index.lowest().map_err(|e| e.to_string())?.unwrap_or(head_num);
    let mut chain = Vec::new();
    let mut previous: Option<BlockId> = None;
    for number in head_num.saturating_sub(SEED_WINDOW).max(lowest)..=head_num {
        let id = index.get(number).map_err(|e| e.to_string())?;
        let bytes = blocks.get_raw(&id).map_err(|e| e.to_string())?;
        let block = tron_types::wire::read_block(&bytes).map_err(|e| format!("block {number}: {e}"))?;
        let raw = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .ok_or("ancestry header missing")?;
        let actual = block_id_from_block(&block).map_err(|e| format!("ancestry identity: {e:?}"))?;
        if actual != id
            || raw.number != number
            || previous.is_some_and(|p| raw.parent_hash.as_slice() != p.as_bytes())
        {
            return Err(format!("the stored chain is inconsistent at block {number}"));
        }
        previous = Some(id);
        chain.push((block, bytes));
    }
    if previous.as_ref() != Some(head_id) {
        return Err(format!("the stored chain does not end at the executed head {head_num}"));
    }
    Ok(chain)
}

/// Core of [`SyncDriver::serve_sync_block_chain`], factored out so the inbound
/// peer server ([`crate::inbound`]) shares one source of truth. Given a peer's
/// `SyncBlockChain` locator, our head, and our block index, find the highest
/// locator entry that sits on our main chain (the common ancestor) and return
/// our block ids from there to head — the shared block first so the peer can
/// verify the link — capped at `SYNC_FETCH_BATCH_NUM`, plus how many more blocks
/// we hold beyond the batch (`remain_num`). `(empty, 0)` when we share no block.
/// A failed read is an error: it says neither that a block is not shared nor that ours end there.
pub fn serve_sync_block_chain_ids(
    block_index: &BlockIndexStore,
    our_head: i64,
    locator: &[tron_proto::block_inventory::BlockId],
) -> Result<(Vec<BlockId>, i64), tron_chainbase::StoreError> {
    // The locator is dense near the peer's head and sparse below; keep the
    // highest entry whose id matches our main-chain block at that number.
    // Only up to our head: while a block is applied the index holds it
    // before the head moves to it, and a locator naming it (a producer's
    // poll right after it produced it) would otherwise pick it as the
    // shared block and serve nothing — read as "no common block" and the
    // peer disconnected.
    let mut common: Option<i64> = None;
    for entry in locator {
        if entry.hash.len() != 32 || !(0..=our_head).contains(&entry.number) {
            continue;
        }
        let mut raw = [0u8; 32];
        raw.copy_from_slice(&entry.hash);
        let their_id = BlockId::from_raw(raw);
        match block_index.get(entry.number) {
            Ok(ours) if ours == their_id => common = Some(common.map_or(entry.number, |c| c.max(entry.number))),
            Ok(_) | Err(tron_chainbase::StoreError::NotFound) => {}
            Err(e) => return Err(e),
        }
    }
    let Some(start) = common else {
        return Ok((Vec::new(), 0));
    };

    const SYNC_FETCH_BATCH_NUM: i64 = 2000;
    let end = (start + SYNC_FETCH_BATCH_NUM).min(our_head);
    let mut ids = Vec::new();
    for num in start..=end {
        match block_index.get(num) {
            Ok(id) => ids.push(id),
            Err(tron_chainbase::StoreError::NotFound) => break,
            Err(e) => return Err(e),
        }
    }
    // `remain_num` is derived from the LAST id actually emitted, not from the
    // intended `end`. java `SyncBlockChainMsgHandler` computes `headID.getNum()
    // - blockIds.peekLast().getNum()` and reports 0 for a single-id answer, and
    // the receiving peer cross-checks the pair in
    // `ChainInventoryMsgHandler.check`, disconnecting with `BAD_PROTOCOL` on
    // either "remain: X, blockIds size: N" (non-zero remain with fewer than
    // `SYNC_FETCH_BATCH_NUM` ids) or "not continuous block".
    //
    // A gap in the index truncates the walk short of `end`. There is no
    // remain value that satisfies both rules for a short batch, and we cannot
    // serve past the gap in any case, so the truncated answer reports 0 — "this
    // is all I have". The peer treats us as caught up and re-locates from its
    // new tip, which is the same outcome java produces when its head sits at
    // the last block it can actually serve. Whether that answer may go out
    // on a given connection is the caller's call: see
    // `chain_inventory_ends_below_announced_head`.
    let walk_complete = ids.last().map(|l| l.num() as i64) == Some(end);
    let remain = match ids.last() {
        Some(last) if walk_complete && ids.len() > 1 => (our_head - last.num() as i64).max(0),
        _ => 0,
    };
    Ok((ids, remain))
}

/// How often the blocks a peer asks for are read, a pause apart, before its connection is given up. java waits 10 s
/// for the answer (`PeerStatusCheck`).
pub(crate) const ANSWER_TRIES: usize = 5;

/// `true` when `(ids, remain)` — an answer from
/// [`serve_sync_block_chain_ids`] — must not be sent on a connection where we
/// have claimed to hold blocks up to `announced_head`: it is terminal
/// (`remain == 0`, "this is all I have") yet ends below that head.
///
/// From 4.8.3 java `ChainInventoryMsgHandler.check` rejects such a reply with
/// `SYNC_FAILED` ("lastNum N (remainNum=0) is below hello head H"; likewise
/// when it ends more than one block below a block we advertised in the 15 s
/// before the request). `announced_head` is therefore the Hello head, raised
/// to one below every block announced since. There is no truthful alternative to send:
/// a non-zero remain needs a full batch (2000 ids, else `BAD_MESSAGE` →
/// `BAD_PROTOCOL` and a one-hour ban), and we cannot serve past the point
/// the walk stopped. java's comment on the rule names the remedy — "allow a
/// fresh HELLO on reconnect" — so the caller closes the connection.
///
/// A healthy node never hits this: its walk reaches the current head, which
/// only grows. It fires for an index gap, for a head a reorg lowered below
/// what was announced, and for the spoofed-head modes (tip-test /
/// follow-tip / explore), which announce a head their index cannot back.
/// Peers before 4.8.3 accepted the reply and took us for caught up while we
/// claimed otherwise; they lose nothing by reconnecting instead.
pub fn chain_inventory_ends_below_announced_head(
    ids: &[BlockId],
    remain: i64,
    announced_head: i64,
) -> bool {
    remain == 0 && ids.last().is_some_and(|last| (last.num() as i64) < announced_head)
}

/// `true` when a peer's `BlockChainInventory` says "nothing after your head"
/// (at most the shared block, `remain 0`) although its Hello announced a
/// head more than one block above our current head. Heads only grow, so an
/// honest peer in that position lists the blocks between; one block of slack
/// covers a head that was replaced by a sibling since the Hello. An unknown
/// Hello head (`-1`) never matches.
fn inventory_contradicts_announced_head(
    ids: usize,
    remain: i64,
    hello_head: i64,
    our_head: i64,
) -> bool {
    remain == 0 && ids <= 1 && hello_head > our_head + 1
}

/// Whether a driver that is not the leader may try for the slot: eligible
/// always; and, when the slot is held (so it can only be taken from a
/// stalled leader), its peer must have shown a block above our head.
fn may_claim_leadership(eligible: bool, proven: bool, slot_led: bool) -> bool {
    eligible && (proven || !slot_led)
}

/// What to do with an inbound frame that is over its rate limit.
#[derive(Debug, PartialEq)]
enum OverLimit {
    /// Ignore the frame (java's plain drop).
    Drop,
    /// Serve it once the next permit is due.
    AnswerAfter(Duration),
    /// Close the connection.
    Close,
}

/// A `FetchInvData` of transactions. Decoded only for a frame already over
/// its limit; an undecodable payload is not one.
fn is_transaction_fetch(frame: &Frame) -> bool {
    frame.ty == MessageType::FetchInvData
        && tron_proto::decode_lenient::<tron_proto::Inventory>(frame.payload.as_ref())
            .is_ok_and(|inv| inv.r#type == tron_proto::inventory::InventoryType::Trx as i32)
}

/// Longest an over-limit request is held back before it is answered. The
/// default rate needs a third of a second; a requester gives up after tens
/// of seconds. Beyond this the limit was configured to refuse, not to pace.
const SYNC_REQUEST_MAX_DELAY: Duration = Duration::from_secs(2);

/// Requests whose sender waits for the reply and does not ask again are
/// never dropped silently: answered late, or the connection is closed when
/// the wait (`time_to_permit` of its bucket) is unreasonable.
///   * `SyncBlockChain`: the requester sits on `syncChainRequested` until
///     its `PeerStatusCheck` gives up; java answers over the limit with a
///     disconnect, we answer late and keep a connection that is merely quick.
///   * `FetchInvData` of transactions: a peer asks for the bodies of what we
///     advertised once. Dropped, its transactions never reached it — with two
///     of a producer's paced fetches read close together (this node applying
///     a block in between) a private network lost 19 of 1000 transactions.
/// Every other limited type (block fetches, undecodable payloads, unknown
/// inventory types, disconnects) keeps java's plain drop.
fn over_limit_action(frame: &Frame, time_to_permit: Option<Duration>) -> OverLimit {
    if frame.ty != MessageType::SyncBlockChain && !is_transaction_fetch(frame) {
        return OverLimit::Drop;
    }
    match time_to_permit {
        Some(wait) if wait <= SYNC_REQUEST_MAX_DELAY => OverLimit::AnswerAfter(wait),
        _ => OverLimit::Close,
    }
}

/// What the per-type limit made of one inbound frame.
#[derive(Debug, PartialEq)]
enum Metered {
    /// A permit was there: serve now.
    Pass,
    /// Over the limit, then let through to handling once the permit was
    /// paid: the sum of the waits asked for (sleeps, not the clock).
    Delayed(Duration),
    /// Over the limit: ignore the frame.
    Dropped,
    /// Over the limit with an unreasonable wait: close the connection.
    Close,
}

/// The driver's rate decision for `frame`, waiting where `over_limit_action`
/// says to answer late. The permit is paid before the frame is served: the
/// wait is repeated while the bucket still has none (the refill is float
/// arithmetic), within `SYNC_REQUEST_MAX_DELAY` in all.
async fn meter_frame(limiter: &crate::p2p_rate_limiter::P2pRateLimiter, frame: &Frame) -> Metered {
    let ty = frame.ty.as_byte();
    if limiter.try_acquire(ty) {
        return Metered::Pass;
    }
    match over_limit_action(frame, limiter.time_to_permit(ty)) {
        OverLimit::Drop => Metered::Dropped,
        OverLimit::Close => Metered::Close,
        OverLimit::AnswerAfter(first) => {
            let mut waited = Duration::ZERO;
            let mut wait = first;
            loop {
                tokio::time::sleep(wait).await;
                waited += wait;
                if limiter.try_acquire(ty) {
                    return Metered::Delayed(waited);
                }
                wait = limiter.time_to_permit(ty).unwrap_or(Duration::ZERO).max(Duration::from_millis(1));
                if waited + wait > SYNC_REQUEST_MAX_DELAY {
                    return Metered::Close;
                }
            }
        }
    }
}

/// Serve an inbound `FetchInvData` request by looking up each
/// requested id and sending the corresponding body frame.
///   * `type=TRX` → look up in `mempool`; reply with the bodies batched
///     into `Trxs` (`TransactionsMessage`) frames — java-tron's only
///     tx-fetch response framing.
///   * `type=BLOCK` → look up in `blocks` store via `BlockStore`;
///     reply with one `Block` frame per hit. Mirrors java-tron's
///     `FetchInvDataMsgHandler.processMessage` block path which reads
///     `blockStore.get(blockId)` and serves the matching capsule.
///
/// An id we don't hold ends the connection with `FETCH_FAIL`, as java's
/// `DB_ITEM_NOT_FOUND` does: the peer then asks another at once. Left without
/// an answer it would wait 15 s for one (`PeerStatusCheck`) and leave all the
/// same. An `ItemNotFound` frame is unknown to it (`NO_SUCH_MESSAGE`).
///
/// Returns why the connection is over — this, or a failed send — so the
/// caller can drop the peer.
pub(crate) async fn serve_tx_fetch_inv_data<S>(
    conn: &mut PeerConnection<S>,
    payload: Bytes,
    mempool: Option<&TxMempool>,
    blocks: Option<&Arc<dyn KvBackend>>,
    peer: &str,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let inv = match tron_proto::decode_lenient::<tron_proto::Inventory>(&payload) {
        Ok(i) => i,
        Err(e) => {
            warn!(error = %e, "decode FetchInvData");
            return Ok(());
        }
    };
    let is_trx = inv.r#type == tron_proto::inventory::InventoryType::Trx as i32;
    let is_block = inv.r#type == tron_proto::inventory::InventoryType::Block as i32;
    if !is_trx && !is_block {
        debug!(
            ids = inv.ids.len(),
            ty = inv.r#type,
            "ignoring FetchInvData of unknown inventory type"
        );
        return Ok(());
    }
    if is_trx {
        // java-tron's `FetchInvDataMsgHandler` answers a TRX `FetchInvData`
        // with one or more `TransactionsMessage` (TRXS, 0x03) BATCHES — never a
        // lone `TRX` (0x01) frame. A peer's inbound dispatch
        // (`P2pEventHandlerImpl`) has a `case TRXS:` but NO `case TRX:`, so a
        // bare 0x01 frame falls through to `default` →
        // `P2pException(NO_SUCH_MESSAGE)` → the peer disconnects us and drops the
        // tx WITHOUT pushing or re-broadcasting it. Serving individual `Trx`
        // frames is therefore invisible to the network: peers fetch the body but
        // never relay it onward (8 full relay peers pulled our tx, none
        // re-broadcast). Mirror java exactly: accumulate the requested bodies and
        // flush them as `Trxs` batches, size-capped at java's
        // `FetchInvDataMsgHandler.MAX_SIZE` (1 MB of serialized tx).
        const MAX_TRXS_BATCH_BYTES: usize = 1_000_000;
        // The `Transactions` message, each transaction in the pool's own bytes:
        // written anew it could lose fields and come under another id than the
        // one asked for, over which a java peer leaves.
        let mut batch: Vec<u8> = Vec::new();
        let mut batch_bytes = 0usize;
        // java-tron 4.8.2 disconnects a peer whose Transactions message repeats a
        // tx, so never serve the same id twice even if the fetch request did.
        let mut served: std::collections::HashSet<[u8; 32]> = std::collections::HashSet::new();
        for raw in &inv.ids {
            let Ok(h) = <[u8; 32]>::try_from(raw.as_slice()) else {
                return Err(fetch_failed(conn, raw).await);
            };
            if !served.insert(h) {
                continue;
            }
            match mempool.and_then(|mempool| mempool.body(&h)) {
                Some((bytes, local)) => {
                    if local {
                        info!(tx = %hex::encode(&h), peer = %peer, "served local transaction to fetching peer");
                    }
                    batch_bytes += bytes.len();
                    tron_proto::wire::put_bytes(&mut batch, 1, &bytes);
                    if batch_bytes > MAX_TRXS_BATCH_BYTES {
                        if let Err(e) = conn
                            .send_frame(Frame {
                                ty: MessageType::Trxs,
                                payload: Bytes::from(std::mem::take(&mut batch)),
                            })
                            .await
                        {
                            return Err(format!("send Trxs response: {e}"));
                        }
                        batch_bytes = 0;
                    }
                }
                None => return Err(fetch_failed(conn, raw).await),
            }
        }
        if !batch.is_empty() {
            if let Err(e) = conn
                .send_frame(Frame {
                    ty: MessageType::Trxs,
                    payload: Bytes::from(batch),
                })
                .await
            {
                return Err(format!("send Trxs response: {e}"));
            }
        }
    } else {
        // BLOCK: serve from BlockStore using the BlockId as key.
        let store = blocks.map(|blocks| BlockStore::new(blocks.clone()));
        for raw in &inv.ids {
            let id = <[u8; 32]>::try_from(raw.as_slice()).ok().map(BlockId::from_raw);
            // As it is stored: written anew it could have another root of
            // transactions than its header says.
            match store.as_ref().zip(id).and_then(|(store, id)| store.get_raw(&id).ok()) {
                Some(block) => {
                    if let Err(e) = conn
                        .send_frame(Frame {
                            ty: MessageType::Block,
                            payload: Bytes::from(block),
                        })
                        .await
                    {
                        return Err(format!("send Block response: {e}"));
                    }
                }
                None => return Err(fetch_failed(conn, raw).await),
            }
        }
    }
    Ok(())
}

/// Tells the peer that what it asked for is not here, the last word on this
/// connection. Returns why it is over.
async fn fetch_failed<S>(conn: &mut PeerConnection<S>, id: &[u8]) -> String
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let _ = conn.disconnect(tron_proto::ReasonCode::FetchFail).await;
    format!("FETCH_FAIL: the peer asked for {}, which is not here", hex::encode(id))
}

/// Each transaction of a `Transactions` message in the bytes it came in. `None`
/// for a malformed message.
pub(crate) fn transactions_of_batch(payload: &[u8]) -> Option<Vec<&[u8]>> {
    // The transactions of a block have the same field number.
    tron_types::tx_spans_from_block_bytes(payload)
}

/// Drain `queue` of tx hashes to fetch (collected from inbound
/// `Inventory{type=TRX}` frames) into one outbound
/// `FetchInvData{type=TRX, ids=[...]}` frame. Caps per drain at
/// `MAX_TX_FETCH_PER_BATCH` to mirror java-tron's
/// `MAX_TRX_FETCH_PER_PEER`; leftover hashes stay queued for the next
/// outer pass. Returns `Ok(())` when the queue is empty.
async fn drain_tx_fetch_requests<S>(
    conn: &mut PeerConnection<S>,
    queue: &mut std::collections::VecDeque<[u8; 32]>,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use prost::Message as _;
    const MAX_TX_FETCH_PER_BATCH: usize = 1000;
    if queue.is_empty() {
        return Ok(());
    }
    let take = queue.len().min(MAX_TX_FETCH_PER_BATCH);
    let mut ids: Vec<Vec<u8>> = Vec::with_capacity(take);
    // java-tron drops a peer whose FetchInvData repeats a hash; a tx announced
    // twice before its fetch went out is queued twice.
    let mut seen = std::collections::HashSet::with_capacity(take);
    for _ in 0..take {
        if let Some(h) = queue.pop_front() {
            if seen.insert(h) {
                ids.push(h.to_vec());
            }
        }
    }
    if ids.is_empty() {
        return Ok(());
    }
    let count = ids.len();
    let payload = tron_proto::Inventory {
        r#type: tron_proto::inventory::InventoryType::Trx as i32,
        ids,
    }
    .encode_to_vec();
    if let Err(e) = conn
        .send_frame(Frame {
            ty: MessageType::FetchInvData,
            payload: Bytes::from(payload),
        })
        .await
    {
        return Err(format!("send FetchInvData frame: {e}"));
    }
    debug!(count, "requested tx bodies via FetchInvData");
    Ok(())
}

/// Forward SR-produced blocks to `conn`. The send shape depends on
/// `is_fast_forward`:
///   * `true`  → full `Block` frame (low-latency direct push, matches
///     java-tron's `RelayService.broadcast` to `fastForwardNodes`).
///   * `false` → `Inventory{type=BLOCK, ids=[block_id]}` advertisement
///     (peer pulls the body via `FetchInvData` if it wants it). This
///     mirrors java-tron's `AdvService.broadcast` fan-out for
///     non-fast-forward peers.
///
/// Treats `Lagged` as a warning; `Closed` as a no-op.
///
/// Returns the highest block number announced by this call (`None` when
/// nothing was sent), so the caller can track the head it has claimed on
/// the connection.
async fn drain_produced_blocks<S>(
    conn: &mut PeerConnection<S>,
    rx: &mut broadcast::Receiver<crate::sr_runtime::ProducedBlockNotice>,
    is_fast_forward: bool,
) -> Result<Option<i64>, String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use prost::Message as _;
    let mut announced: Option<i64> = None;
    loop {
        match rx.try_recv() {
            Ok(notice) => {
                let block_num = notice.block_num;
                if is_fast_forward {
                    if let Err(e) = conn
                        .send_frame(Frame {
                            ty: MessageType::Block,
                            payload: Bytes::from(notice.encoded),
                        })
                        .await
                    {
                        return Err(format!("send Block frame: {e}"));
                    }
                    debug!(
                        block_num = notice.block_num,
                        hash = %hex::encode(&notice.block_id.as_bytes()[..8]),
                        "force-pushed produced block to fast-forward peer"
                    );
                } else {
                    let inv = tron_proto::Inventory {
                        r#type: tron_proto::inventory::InventoryType::Block as i32,
                        ids: vec![notice.block_id.as_bytes().to_vec()],
                    };
                    if let Err(e) = conn
                        .send_frame(Frame {
                            ty: MessageType::Inventory,
                            payload: Bytes::from(inv.encode_to_vec()),
                        })
                        .await
                    {
                        return Err(format!("send block Inventory: {e}"));
                    }
                    debug!(
                        block_num = notice.block_num,
                        hash = %hex::encode(&notice.block_id.as_bytes()[..8]),
                        "advertised produced block to peer"
                    );
                }
                announced = Some(announced.map_or(block_num, |a| a.max(block_num)));
            }
            Err(broadcast::error::TryRecvError::Empty) => return Ok(announced),
            Err(broadcast::error::TryRecvError::Lagged(n)) => {
                warn!(
                    dropped = n,
                    "produced-block broadcast channel lagged; some notices skipped"
                );
                continue;
            }
            Err(broadcast::error::TryRecvError::Closed) => return Ok(announced),
        }
    }
}

/// Mirror of [`drain_produced_blocks`] for outbound PBFT vote
/// messages. Each msg is encoded as a `MessageType::PbftMsg` frame.
async fn drain_pbft_outbound<S>(
    conn: &mut PeerConnection<S>,
    rx: &mut broadcast::Receiver<tron_proto::PbftMessage>,
) -> Result<(), String>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    use prost::Message as _;
    loop {
        match rx.try_recv() {
            Ok(msg) => {
                let payload = msg.encode_to_vec();
                if let Err(e) = conn
                    .send_frame(Frame {
                        ty: MessageType::PbftMsg,
                        payload: Bytes::from(payload),
                    })
                    .await
                {
                    return Err(format!("send PbftMsg frame: {e}"));
                }
                debug!("broadcasted PBFT msg to peer");
            }
            Err(broadcast::error::TryRecvError::Empty) => return Ok(()),
            Err(broadcast::error::TryRecvError::Lagged(n)) => {
                warn!(dropped = n, "PBFT outbound channel lagged");
                continue;
            }
            Err(broadcast::error::TryRecvError::Closed) => return Ok(()),
        }
    }
}

/// Insert `hash` into a bounded FIFO set/queue pair, evicting the
/// oldest entry when the size cap is reached. Used by the peer-loop
/// adv-receive cache so memory stays bounded on long-lived peer
/// connections. Returns `true` when the hash was newly inserted.
fn fifo_set_insert(
    set: &mut std::collections::HashSet<[u8; 32]>,
    order: &mut std::collections::VecDeque<[u8; 32]>,
    hash: [u8; 32],
    cap: usize,
) -> bool {
    if !set.insert(hash) {
        return false;
    }
    order.push_back(hash);
    while order.len() > cap {
        if let Some(stale) = order.pop_front() {
            set.remove(&stale);
        }
    }
    true
}

/// Render a `Transaction.Result.contractResult` enum value as the
/// uppercase string java-tron's `contractRet.toString()` produces — the
/// value posted on `TransactionLogTrigger.result`. The proto-generated
/// `as_str_name` returns the constant names verbatim (`SUCCESS`,
/// `OUT_OF_TIME`, `TRANSFER_FAILED`, ...). Non-VM transactions carry
/// `DEFAULT` (0); an unrecognised value maps to `UNKNOWN`.
fn contract_ret_string(result: i32) -> &'static str {
    use tron_proto::transaction::result::ContractResult;
    ContractResult::try_from(result)
        .unwrap_or(ContractResult::Unknown)
        .as_str_name()
}

/// Extract the `owner_address` (first protobuf field, tag=1, wire-type
/// 2 = length-delimited bytes) from an encoded TRON contract parameter
/// blob, returning the hex form of the 21-byte address. Every TRON
/// contract type starts with this field, so a single protobuf-prefix
/// peek covers all of them — cheaper than full-decode dispatch on
/// `ContractType`. Returns the empty string on malformed input.
fn extract_owner_address_b58(any_value: &[u8]) -> String {
    // Tag byte for field=1 wire-type=2 is `(1 << 3) | 2 = 0x0a`.
    if any_value.len() < 2 || any_value[0] != 0x0a {
        return String::new();
    }
    let len = any_value[1] as usize;
    // TRON addresses are always 21 bytes (0x41 prefix + 20-byte hash).
    if len != 21 || any_value.len() < 2 + 21 {
        return String::new();
    }
    tron_crypto::base58check::encode_check(&any_value[2..2 + 21])
}

/// Classify a `PeerFailure` reason as *expected* discovery-pool churn —
/// peers that are unreachable, at capacity, or deduping us — rather than a
/// rejection that suggests a problem on OUR side. Expected churn is logged
/// at debug so the steady-state log stays readable; everything else (a
/// protocol/version/message rejection) stays at warn, where a real
/// incompatibility is actually visible.
///
/// Reason strings carry the decoded enum name (e.g. `TOO_MANY_PEERS`), so we
/// match on those rather than raw numbers. The default is "treat as a real
/// rejection" — better to over-warn on an unrecognised reason than hide a
/// genuine "they don't like us" signal.
fn is_expected_peer_failure(reason: &str) -> bool {
    // Never even established a TCP connection — dead / firewalled host.
    reason.starts_with("dial:")
        // Peer accepted TCP but dropped us before/at handshake for its own
        // capacity / policy reasons (their choice, not our bug).
        || reason.contains("connection closed before peer Hello")
        || reason.contains("TOO_MANY_PEERS")          // peer is full
        || reason.contains("DUPLICATE_PEER")          // already connected to our id
        || reason.contains("RANDOM_ELIMINATION")      // peer trimmed its peer set
        || reason.contains("RECENT_DISCONNECT")       // peer's reconnect cooldown
        || reason.contains("DISCOVER_MODE")           // peer is discovery-only
        || reason.contains("LIGHT_NODE_SYNC_FAIL")    // one of us has cut what the other needs
        || reason.contains("TIME_OUT")                // peer-side idle/ping timeout
}

/// Whether a failure is "a peer named in our configuration is not listening".
/// Such a peer is redialed at the fixed initial interval: `configured` is true
/// for a driver bound to configured peers (it has no discovery pool), and a
/// `dial:` reason means no TCP connection was established.
fn is_configured_peer_unreachable(configured: bool, reason: &str) -> bool {
    configured && reason.starts_with("dial:")
}

/// Whether to tell the operator that a configured peer and this node have not
/// the blocks to sync: true at the first such failure of the peer only. A
/// discovered peer is not told of, there are others.
fn history_gap_to_tell(told: &mut std::collections::HashSet<String>, configured: bool, peer: &str, reason: &str) -> bool {
    configured && reason.contains("(LIGHT_NODE_SYNC_FAIL)") && told.insert(peer.to_string())
}

/// Per-peer backoff: `initial × 2^failures`, capped at 5 minutes.
pub fn backoff_for(initial: Duration, failures: u32) -> Duration {
    let f = failures.min(8); // 2^8 = 256× initial
    let scaled = initial.checked_mul(1u32 << f).unwrap_or(initial);
    scaled.min(Duration::from_secs(300))
}

/// Generate a 64-byte pseudo-random node_id.
///
/// java-tron expects this to be the uncompressed-pubkey form (X || Y,
/// no 0x04 prefix). Mainnet peers don't actually verify it for full
/// nodes, so we don't need a real secp256k1 keypair — but they DO
/// dedup by node_id, so reusing the same value across reconnects
/// trips DUPLICATE_PEER until the peer's window expires.
///
/// We seed from `(monotonic_now_ns ^ pid)` and hash through sha256
/// twice to produce 64 bytes. Non-cryptographic but trivially unique
/// across process restarts and reconnect attempts within a process.
/// Whether the block we're about to apply is far enough behind wall-clock
/// that we're in bulk catch-up rather than following the tip. Drives the
/// deferred-fsync fast path in `accept_block`. Uses the same 90s threshold
/// as the progress logger's tip detection.
/// Node-side full-`accept_block` apply timer (env-gated `APPLY_TIMING`), the
/// companion to the executor's `[apply]` line. Reports the TOTAL per-block apply
/// time every 200 blocks so the overhead beyond tx-exec (txTrieRoot, fork-tree,
/// block_index, events, mempool drop) is visible — and so apply-bound vs
/// fetch-bound is decidable (`accept_avg × blk/s ≈ 1.0` ⇒ apply-bound).
mod node_apply_timing {
    use std::sync::atomic::{AtomicU64, Ordering};

    static ACCEPT_US: AtomicU64 = AtomicU64::new(0);
    static N: AtomicU64 = AtomicU64::new(0);
    const SAMPLE: u64 = 200;

    pub fn enabled() -> bool {
        static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *ON.get_or_init(|| {
            std::env::var("APPLY_TIMING")
                .map(|v| v != "0" && !v.is_empty())
                .unwrap_or(false)
        })
    }

    pub fn record(accept_us: u64) {
        ACCEPT_US.fetch_add(accept_us, Ordering::Relaxed);
        let n = N.fetch_add(1, Ordering::Relaxed) + 1;
        if n % SAMPLE == 0 {
            let a = ACCEPT_US.swap(0, Ordering::Relaxed) as f64 / n as f64 / 1000.0;
            N.store(0, Ordering::Relaxed);
            eprintln!(
                "[accept] /{n} blk: accept_avg={a:.1}ms/blk (full apply incl. overhead) → {:.0} blk/s apply ceiling",
                1000.0 / a.max(0.001),
            );
        }
    }
}

fn is_catching_up(block: &Block) -> bool {
    const TIP_MS: i64 = 90_000;
    let block_ts = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref())
        .map(|r| r.timestamp)
        .unwrap_or(0);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    now_ms.saturating_sub(block_ts) > TIP_MS
}

pub(crate) fn random_node_id() -> Vec<u8> {
    use tron_crypto::hash::sha256;
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let pid = std::process::id() as u64;
    let mut seed = [0u8; 16];
    seed[..8].copy_from_slice(&now_ns.to_le_bytes());
    seed[8..].copy_from_slice(&pid.to_le_bytes());
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&sha256(&seed));
    let mut next = [0u8; 32];
    next.copy_from_slice(&out);
    out.extend_from_slice(&sha256(&next));
    out
}

#[cfg(test)]
mod node_id_tests {
    use super::random_node_id;

    #[test]
    fn random_node_id_is_64_bytes() {
        assert_eq!(random_node_id().len(), 64);
    }

    #[test]
    fn random_node_id_differs_between_calls() {
        // Across two calls in the same process the nanosecond clock
        // advances — should produce distinct ids.
        let a = random_node_id();
        std::thread::sleep(std::time::Duration::from_millis(2));
        let b = random_node_id();
        assert_ne!(a, b);
    }
}

/// Block-ids to claim in one cooperative-fetch `FetchInvData` chunk for a peer
/// that already has `in_flight` blocks outstanding.
///
/// The size is the remaining headroom under the per-peer in-flight cap
/// (`per_peer_cap`), clamped to the wire-batch ceiling (`wire_cap`). Capping at
/// the per-peer headroom is what keeps the fetch fan-out spread across the
/// fleet: a worker never pulls more than its own cap in one request, so a fast
/// peer can't vacuum the whole want set — the rest stays claimable by OTHER
/// peers in the same tick. Returns `0` when the peer is already at its cap (the
/// caller then issues no request, leaving the slot for another peer).
fn fetch_chunk_size(in_flight: usize, per_peer_cap: usize, wire_cap: usize) -> usize {
    per_peer_cap.saturating_sub(in_flight).min(wire_cap)
}

/// Cadence of the leader's drain tick on a quiet socket (pool path).
const LEADER_DRAIN_TICK: Duration = Duration::from_millis(150);

/// How long after a drain the leader keeps reading its own socket before it
/// drains again while the peer still owes it blocks. Frames already in the
/// socket buffer are read in well under this; keeping it short bounds what
/// the deferral can cost catch-up throughput (at most this much apply idle
/// per drain cycle while frames keep streaming).
const LEADER_READ_PRIORITY_WINDOW: Duration = Duration::from_millis(200);

/// Whether a leader that just read a `Block` frame applies from the pool right
/// away (`true`) or goes back to the socket first (`false`).
///
/// A drain blocks this task — and with it the socket read — for up to
/// `MAX_DRAIN_TIME`. Draining after every frame therefore reads a batch at
/// one frame per drain, while the peer wrote the whole batch at once: from
/// 4.8.3 java-tron closes a connection whose write is not flushed within
/// 10 s (`WriteBufferHandler`, a Netty `WriteTimeoutHandler`) and bans the
/// address for 60 s. So while the peer still owes us blocks
/// (`blocks_in_flight > 0`) the frames already on the wire are read first —
/// depositing one into the pool is cheap — and the drain is left to the tick
/// (see [`leader_drain_tick`]) or to the first frame that arrives once
/// [`LEADER_READ_PRIORITY_WINDOW`] has passed since the last drain finished.
/// The reader is then never away for more than one drain.
///
/// With nothing in flight the answer is always `true`: at the tip a block is
/// applied the moment it arrives, as before.
fn leader_drains_inline(blocks_in_flight: usize, since_last_drain: Duration) -> bool {
    blocks_in_flight == 0 || since_last_drain >= LEADER_READ_PRIORITY_WINDOW
}

/// Sleep of the leader's drain tick. Normally [`LEADER_DRAIN_TICK`]; once a
/// drain has been deferred by [`leader_drains_inline`] it is cut to whatever
/// is left of [`LEADER_READ_PRIORITY_WINDOW`], so a socket that never stays
/// quiet for a whole tick (steady non-block traffic) cannot postpone the
/// deferred drain past that window.
fn leader_drain_tick(drain_deferred: bool, since_last_drain: Duration) -> Duration {
    if drain_deferred {
        LEADER_DRAIN_TICK.min(LEADER_READ_PRIORITY_WINDOW.saturating_sub(since_last_drain))
    } else {
        LEADER_DRAIN_TICK
    }
}

/// Pick the next rotation cursor after leaving a peer: a random candidate
/// different from `cursor` whose peer isn't archive-demoted, falling back to
/// a linear scan. Returns `cursor` unchanged only when no other eligible
/// slot exists. Shared by the failure-hop and dead-end-hop paths.
fn pick_next_cursor(
    rng: &mut XorShift64,
    cursor: usize,
    shuffled: &[usize],
    archive_incapable: &[bool],
) -> usize {
    let pool_len = shuffled.len();
    if pool_len <= 1 {
        return 0;
    }
    let mut next = cursor;
    for _ in 0..pool_len {
        let candidate = rng.next_usize_below(pool_len);
        if candidate != cursor && !archive_incapable[shuffled[candidate]] {
            next = candidate;
            break;
        }
    }
    // Fallback: linear scan if random sampling didn't find an undemoted slot.
    if next == cursor || archive_incapable[shuffled[next]] {
        for offset in 1..pool_len {
            let candidate = (cursor + offset) % pool_len;
            if !archive_incapable[shuffled[candidate]] {
                next = candidate;
                break;
            }
        }
    }
    next
}

/// Tiny xorshift64 PRNG — used to randomize peer dial order per
/// session. Non-cryptographic; just needs to be deterministic-given-seed
/// and produce a usable spread for shuffle + bounded `next_usize_below`.
///
/// Pulled in instead of the `rand` crate to keep tron-node's
/// dependency surface minimal — peer selection isn't a security
/// boundary.
pub(crate) struct XorShift64 {
    state: u64,
}

impl XorShift64 {
    /// Seed from the system clock + process id. Distinct across
    /// process restarts and across concurrent invocations.
    pub(crate) fn seed_from_clock() -> Self {
        let now_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(1);
        let pid = std::process::id() as u64;
        // xorshift requires a non-zero state.
        let seed = (now_ns ^ pid.wrapping_mul(0x9E37_79B9_7F4A_7C15)).max(1);
        Self { state: seed }
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        // Marsaglia's xorshift64 — period 2^64 - 1, good enough for
        // shuffling small peer lists.
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    /// Uniform-ish integer in `[0, bound)`. Uses simple modulo, which
    /// has a tiny bias for non-power-of-2 bounds; acceptable here.
    pub(crate) fn next_usize_below(&mut self, bound: usize) -> usize {
        if bound <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % bound
    }

    /// In-place Fisher–Yates shuffle.
    pub(crate) fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.next_usize_below(i + 1);
            slice.swap(i, j);
        }
    }
}

#[cfg(test)]
mod leader_read_priority_tests {
    use super::{
        leader_drain_tick, leader_drains_inline, SyncDriver, LEADER_DRAIN_TICK,
        LEADER_READ_PRIORITY_WINDOW,
    };
    use std::time::Duration;

    #[allow(non_snake_case)]
    fn MS(ms: u64) -> Duration {
        Duration::from_millis(ms)
    }

    /// Nothing in flight (the tip, or the last block of a batch): the block
    /// is applied on arrival whatever the clock says.
    #[test]
    fn nothing_in_flight_always_drains_inline() {
        assert!(leader_drains_inline(0, Duration::ZERO));
        assert!(leader_drains_inline(0, MS(10)));
        assert!(leader_drains_inline(0, Duration::from_secs(60)));
    }

    /// Blocks still owed: read first, until the window since the last drain
    /// has passed.
    #[test]
    fn blocks_in_flight_defer_the_drain_until_the_window_passes() {
        for in_flight in [1usize, 31, 63, 100] {
            assert!(!leader_drains_inline(in_flight, Duration::ZERO));
            assert!(!leader_drains_inline(in_flight, LEADER_READ_PRIORITY_WINDOW - MS(1)));
            assert!(leader_drains_inline(in_flight, LEADER_READ_PRIORITY_WINDOW));
            assert!(leader_drains_inline(in_flight, Duration::from_secs(5)));
        }
    }

    #[test]
    fn tick_keeps_its_cadence_unless_a_drain_is_owed() {
        for since in [Duration::ZERO, MS(900), Duration::from_secs(30)] {
            assert_eq!(leader_drain_tick(false, since), LEADER_DRAIN_TICK);
        }
        // Owed, early in the window: the ordinary tick.
        assert_eq!(leader_drain_tick(true, MS(10)), LEADER_DRAIN_TICK);
        // Owed, window nearly over: only the remainder.
        assert_eq!(
            leader_drain_tick(true, LEADER_READ_PRIORITY_WINDOW - MS(50)),
            MS(50)
        );
        // Owed and overdue: fire at once.
        assert_eq!(leader_drain_tick(true, LEADER_READ_PRIORITY_WINDOW), Duration::ZERO);
        assert_eq!(leader_drain_tick(true, Duration::from_secs(9)), Duration::ZERO);
    }

    /// The point of the change, as arithmetic: the longest the leader stays
    /// off its socket is one drain plus the read window, which must fit
    /// java-tron's 10 s write timeout with room for one slow block — and a
    /// deferred drain is never owed for longer than the window.
    #[test]
    fn reader_blackout_stays_inside_the_java_write_timeout() {
        const JAVA_WRITE_TIMEOUT: Duration = Duration::from_secs(10);
        assert!(SyncDriver::MAX_DRAIN_TIME + LEADER_READ_PRIORITY_WINDOW <= JAVA_WRITE_TIMEOUT / 2);
        // Whatever the elapsed time, a deferred drain is due within the window.
        for ms in (0..=2_000).step_by(50) {
            let since = MS(ms);
            assert!(since + leader_drain_tick(true, since) <= LEADER_READ_PRIORITY_WINDOW.max(since));
        }
    }
}

#[cfg(test)]
mod fetch_chunk_size_tests {
    use super::fetch_chunk_size;

    #[test]
    fn full_headroom_when_idle_capped_at_wire_batch() {
        // Idle peer (0 in-flight) under a 64 cap: claim up to the wire-batch
        // ceiling (100), so a fresh worker fills its pipe in one request.
        assert_eq!(fetch_chunk_size(0, 64, 100), 64);
        // A larger cap is still bounded by the wire-batch ceiling.
        assert_eq!(fetch_chunk_size(0, 200, 100), 100);
    }

    #[test]
    fn shrinks_to_remaining_headroom_under_the_cap() {
        // 40 already outstanding, cap 64 → only 24 more may be claimed, so the
        // rest of the want set stays claimable by OTHER peers in the same tick.
        assert_eq!(fetch_chunk_size(40, 64, 100), 24);
    }

    #[test]
    fn zero_at_or_over_the_cap_so_the_slot_goes_to_another_peer() {
        // At the cap: no request — back-pressure holds, the slot is left for a
        // different peer to fetch the remaining backlog (spreads the fan-out).
        assert_eq!(fetch_chunk_size(64, 64, 100), 0);
        // Over the cap (a transient overshoot) is also zero, never negative.
        assert_eq!(fetch_chunk_size(70, 64, 100), 0);
    }
}

#[cfg(test)]
mod pick_next_cursor_tests {
    use super::{pick_next_cursor, XorShift64};

    #[test]
    fn hops_away_from_the_current_cursor() {
        let mut rng = XorShift64 { state: 0xDEAD_BEEF };
        let shuffled: Vec<usize> = (0..8).collect();
        let demoted = vec![false; 8];
        for cursor in 0..8 {
            let next = pick_next_cursor(&mut rng, cursor, &shuffled, &demoted);
            assert_ne!(next, cursor, "must leave the failing peer's slot");
            assert!(next < 8);
        }
    }

    #[test]
    fn skips_archive_demoted_slots() {
        let mut rng = XorShift64 { state: 7 };
        let shuffled: Vec<usize> = (0..4).collect();
        // Only slot 2 is eligible besides the cursor's own.
        let mut demoted = vec![true; 4];
        demoted[2] = false;
        for _ in 0..32 {
            assert_eq!(pick_next_cursor(&mut rng, 0, &shuffled, &demoted), 2);
        }
    }

    #[test]
    fn single_slot_pool_returns_zero() {
        let mut rng = XorShift64 { state: 1 };
        assert_eq!(pick_next_cursor(&mut rng, 0, &[0], &[false]), 0);
        assert_eq!(pick_next_cursor(&mut rng, 0, &[], &[]), 0);
    }
}

#[cfg(test)]
mod xorshift_tests {
    use super::XorShift64;

    #[test]
    fn shuffle_preserves_set() {
        let mut rng = XorShift64::seed_from_clock();
        let mut v: Vec<usize> = (0..16).collect();
        rng.shuffle(&mut v);
        let mut sorted = v.clone();
        sorted.sort();
        assert_eq!(sorted, (0..16).collect::<Vec<_>>());
    }

    #[test]
    fn shuffle_actually_reorders_eventually() {
        // It's possible (1/16!) that a shuffle produces the identity,
        // but exceedingly unlikely. Run a few seeds; at least one
        // must reorder.
        let mut any_changed = false;
        for s in 1u64..16 {
            let mut rng = XorShift64 { state: s };
            let mut v: Vec<usize> = (0..16).collect();
            rng.shuffle(&mut v);
            if v != (0..16).collect::<Vec<_>>() {
                any_changed = true;
                break;
            }
        }
        assert!(any_changed, "16 shuffles all returned identity ordering");
    }

    #[test]
    fn next_usize_below_is_bounded() {
        let mut rng = XorShift64 { state: 0x1234_5678 };
        for _ in 0..1000 {
            assert!(rng.next_usize_below(7) < 7);
            assert_eq!(rng.next_usize_below(1), 0);
            assert_eq!(rng.next_usize_below(0), 0);
        }
    }
}

#[cfg(test)]
mod trx_inventory_tests {
    //! Coverage for the java-tron pull-based tx propagation cycle:
    //!   1. Outbound advertise: `drain_pending_tx_inventory` turns
    //!      mempool broadcasts into `Inventory{type=TRX}` frames.
    //!   2. Adv-receive filter: hashes the peer already told us about
    //!      are not re-advertised back.
    //!   3. Outbound fetch: `drain_tx_fetch_requests` packs queued
    //!      hashes into `FetchInvData{type=TRX}` frames with bounded
    //!      batch size.
    //!   4. fifo_set_insert keeps the per-peer adv-receive cache
    //!      bounded.
    //!
    //! Plus an end-to-end duplex test where a synthetic peer drives
    //! the full pull-based handshake: peer advertises a tx hash, our
    //! node requests it via `FetchInvData`, peer sends the body, our
    //! mempool ingests it.
    //!
    //! Inbound `FetchInvData` serving (a peer asks us for tx bodies)
    //! is covered by the duplex test in
    //! `tests/trx_inventory_serve.rs` since it requires running the
    //! full peer loop.
    use super::*;
    use std::collections::{HashSet, VecDeque};
    use tokio::io::duplex;
    use tron_mempool::{MempoolConfig, TxMempool};
    use tron_net::PeerConnection;

    /// `keccak256("Transfer")` first 32 bytes — just a recognisable
    /// pattern for test hashes.
    fn h(byte: u8) -> [u8; 32] {
        [byte; 32]
    }

    pub(super) fn build_signed_transfer_bytes(seed: u8) -> Vec<u8> {
        use tron_proto::transaction::{contract::ContractType, Contract, Raw};
        use tron_proto::{Transaction, TransferContract};
        let mut owner = [0u8; 21];
        owner[0] = 0x41;
        owner[1..].fill(seed);
        let mut to = [0u8; 21];
        to[0] = 0x41;
        to[1..].fill(seed.wrapping_add(1));
        let tc = TransferContract {
            owner_address: owner.to_vec(),
            to_address: to.to_vec(),
            amount: 100,
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let mut tx = Transaction {
            raw_data: Some(Raw {
                contract: vec![Contract {
                    r#type: ContractType::TransferContract as i32,
                    parameter: Some(prost_types::Any {
                        type_url: "type.googleapis.com/protocol.TransferContract".into(),
                        value: tc.encode_to_vec(),
                    }),
                    ..Default::default()
                }],
                expiration: now_ms + 60_000,
                timestamp: now_ms,
                ..Default::default()
            }),
            signature: vec![],
            ret: vec![],
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        let priv_key = {
            let mut k = [0u8; 32];
            k[0] = 0x10;
            k[31] = seed;
            k
        };
        tron_types::sign_transaction(&mut tx, &priv_key).unwrap();
        tx.encode_to_vec()
    }

    #[test]
    fn fifo_set_insert_returns_true_on_first_insert_and_evicts_oldest() {
        let mut set: HashSet<[u8; 32]> = HashSet::new();
        let mut order: VecDeque<[u8; 32]> = VecDeque::new();
        assert!(fifo_set_insert(&mut set, &mut order, h(1), 3));
        assert!(fifo_set_insert(&mut set, &mut order, h(2), 3));
        assert!(fifo_set_insert(&mut set, &mut order, h(3), 3));
        // Re-insert is a no-op (already present, return false).
        assert!(!fifo_set_insert(&mut set, &mut order, h(2), 3));
        assert_eq!(set.len(), 3);
        // Inserting a 4th evicts the oldest entry (h(1)).
        assert!(fifo_set_insert(&mut set, &mut order, h(4), 3));
        assert!(!set.contains(&h(1)));
        assert!(set.contains(&h(2)));
        assert!(set.contains(&h(3)));
        assert!(set.contains(&h(4)));
        assert_eq!(set.len(), 3);
    }

    #[tokio::test]
    async fn drain_pending_tx_inventory_advertises_recent_mempool_submissions() {
        let mempool = TxMempool::new(MempoolConfig::default());
        let mut rx = mempool.subscribe();
        let id1 = mempool.submit(&build_signed_transfer_bytes(1)).unwrap();
        let id2 = mempool.submit(&build_signed_transfer_bytes(2)).unwrap();
        // Empty adv-receive: both hashes go on the wire.
        let adv_receive: HashSet<[u8; 32]> = HashSet::new();

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_pending_tx_inventory(&mut us, &mut rx, &mempool, &adv_receive, &mut TxOffers::default(), false, "test-peer")
            .await
            .expect("drain ok");

        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Inventory);
        let inv = tron_proto::Inventory::decode(frame.payload).unwrap();
        assert_eq!(inv.r#type, tron_proto::inventory::InventoryType::Trx as i32);
        assert_eq!(inv.ids.len(), 2);
        let ids: HashSet<_> = inv.ids.iter().map(|v| v.as_slice().to_vec()).collect();
        assert!(ids.contains(&id1.to_vec()));
        assert!(ids.contains(&id2.to_vec()));
    }

    #[tokio::test]
    async fn drain_skips_hashes_already_advertised_by_the_peer() {
        let mempool = TxMempool::new(MempoolConfig::default());
        let mut rx = mempool.subscribe();
        let id1 = mempool.submit(&build_signed_transfer_bytes(11)).unwrap();
        let id2 = mempool.submit(&build_signed_transfer_bytes(12)).unwrap();

        // Pretend the peer advertised id1 to us → exclude from adv.
        let mut adv_receive: HashSet<[u8; 32]> = HashSet::new();
        adv_receive.insert(id1);

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_pending_tx_inventory(&mut us, &mut rx, &mempool, &adv_receive, &mut TxOffers::default(), false, "test-peer")
            .await
            .expect("drain ok");

        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Inventory);
        let inv = tron_proto::Inventory::decode(frame.payload).unwrap();
        assert_eq!(inv.ids.len(), 1, "id1 must be filtered out");
        assert_eq!(inv.ids[0], id2.to_vec());
    }

    /// The ids of the one frame a drain sends; none if it sends none.
    async fn announced(rx: &mut broadcast::Receiver<[u8; 32]>, mempool: &TxMempool, offers: &mut TxOffers, offer_local: bool) -> Vec<[u8; 32]> {
        let (a_s, b_s) = duplex(1024 * 1024);
        let (mut us, mut peer) = (PeerConnection::new(a_s), PeerConnection::new(b_s));
        drain_pending_tx_inventory(&mut us, rx, mempool, &HashSet::new(), offers, offer_local, "test-peer").await.unwrap();
        drop(us);
        let Ok(Some(frame)) = peer.next_frame().await else { return vec![] };
        assert!(!matches!(peer.next_frame().await, Ok(Some(_))), "one frame a drain");
        let ids = tron_proto::Inventory::decode(frame.payload).unwrap().ids;
        ids.into_iter().map(|id| id.try_into().unwrap()).collect()
    }

    /// Submitted again and again between two drains, a transaction is
    /// announced once and takes no other's place; submitted again after a
    /// drain, it is announced again.
    #[tokio::test]
    async fn a_tx_submitted_many_times_before_a_drain_is_announced_once() {
        let mempool = TxMempool::new(MempoolConfig { broadcast_buffer: 2 * TX_ADV_PER_FRAME, ..Default::default() });
        // Accepted before the peer was connected.
        let before = mempool.submit_local(&build_signed_transfer_bytes(1)).unwrap();
        let mut rx = mempool.subscribe();
        let bytes = build_signed_transfer_bytes(2);
        let id = mempool.submit_local(&bytes).unwrap();
        for _ in 0..TX_ADV_PER_FRAME {
            mempool.submit_local(&bytes).unwrap_err();
        }
        let mut offers = TxOffers::default();
        assert_eq!(announced(&mut rx, &mempool, &mut offers, true).await, vec![id, before]);
        assert!(announced(&mut rx, &mempool, &mut offers, false).await.is_empty());
        mempool.submit_local(&bytes).unwrap_err();
        assert_eq!(announced(&mut rx, &mempool, &mut offers, false).await, vec![id]);
    }

    /// More pending than a frame carries: the rest is announced by the next
    /// drain with nothing submitted meanwhile, each once, whether they are
    /// offered or a lagged channel is healed.
    #[tokio::test]
    async fn what_does_not_fit_in_a_frame_is_announced_by_the_next() {
        let count = TX_ADV_PER_FRAME + 100;
        let config = |buffer| MempoolConfig { max_size: 2 * count, per_sender_cap: 2 * count, broadcast_buffer: buffer, ..Default::default() };
        for lagged in [false, true] {
            let mempool = TxMempool::new(config(if lagged { 16 } else { 1024 }));
            let early = mempool.subscribe();
            let mut ids: Vec<[u8; 32]> = (0..count)
                .map(|n| {
                    let mut tx = tron_proto::Transaction::decode(build_signed_transfer_bytes(1).as_slice()).unwrap();
                    tx.raw_data.as_mut().unwrap().data = n.to_be_bytes().to_vec();
                    tx.signature.clear();
                    tron_types::sign_transaction(&mut tx, &[0x10; 32]).unwrap();
                    mempool.submit_local(&tx.encode_to_vec()).unwrap()
                })
                .collect();
            let mut rx = if lagged { early } else { mempool.subscribe() };
            let mut offers = TxOffers::default();
            let mut told = announced(&mut rx, &mempool, &mut offers, !lagged).await;
            assert_eq!(told.len(), TX_ADV_PER_FRAME);
            told.extend(announced(&mut rx, &mempool, &mut offers, false).await);
            assert!(announced(&mut rx, &mempool, &mut offers, false).await.is_empty());
            told.sort();
            ids.sort();
            assert!(told == ids, "lagged {lagged}: {} of {}", told.len(), ids.len());
        }
    }

    #[tokio::test]
    async fn drain_with_empty_channel_sends_no_frame() {
        let mempool = TxMempool::new(MempoolConfig::default());
        let mut rx = mempool.subscribe();
        let adv_receive: HashSet<[u8; 32]> = HashSet::new();

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_pending_tx_inventory(&mut us, &mut rx, &mempool, &adv_receive, &mut TxOffers::default(), false, "test-peer")
            .await
            .expect("drain ok");

        // Nothing was sent — close our side; peer's next_frame returns None.
        drop(us);
        let f = peer.next_frame().await;
        assert!(
            matches!(f, Ok(None) | Err(_)),
            "no frame should have been written"
        );
    }

    #[tokio::test]
    async fn drain_skips_hash_when_tx_evicted_between_broadcast_and_drain() {
        let mempool = TxMempool::new(MempoolConfig::default());
        let mut rx = mempool.subscribe();
        let id = mempool.submit(&build_signed_transfer_bytes(20)).unwrap();
        // Drop the tx before draining — simulates expiration / removal.
        mempool.remove(&id);
        let adv_receive: HashSet<[u8; 32]> = HashSet::new();

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_pending_tx_inventory(&mut us, &mut rx, &mempool, &adv_receive, &mut TxOffers::default(), false, "test-peer")
            .await
            .expect("drain ok");
        drop(us);
        let f = peer.next_frame().await;
        assert!(
            matches!(f, Ok(None) | Err(_)),
            "evicted tx must not be advertised"
        );
    }

    #[tokio::test]
    async fn drain_tx_fetch_requests_packs_queue_into_one_fetchinvdata() {
        let mut queue: VecDeque<[u8; 32]> = VecDeque::new();
        queue.push_back(h(1));
        queue.push_back(h(2));
        queue.push_back(h(3));

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_tx_fetch_requests(&mut us, &mut queue)
            .await
            .expect("ok");

        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::FetchInvData);
        let inv = tron_proto::Inventory::decode(frame.payload).unwrap();
        assert_eq!(inv.r#type, tron_proto::inventory::InventoryType::Trx as i32);
        assert_eq!(inv.ids.len(), 3);
        assert!(queue.is_empty());
    }

    #[tokio::test]
    async fn drain_tx_fetch_requests_caps_at_max_per_batch() {
        let mut queue: VecDeque<[u8; 32]> = VecDeque::new();
        // 1500 distinct hashes; cap is 1000.
        for i in 0..1500u32 {
            let mut b = [0u8; 32];
            b[..4].copy_from_slice(&i.to_be_bytes());
            queue.push_back(b);
        }
        let (a_s, b_s) = duplex(128 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_tx_fetch_requests(&mut us, &mut queue)
            .await
            .expect("ok");

        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::FetchInvData);
        let inv = tron_proto::Inventory::decode(frame.payload).unwrap();
        assert_eq!(inv.ids.len(), 1000, "must cap one batch at 1000 hashes");
        assert_eq!(queue.len(), 500, "remainder stays queued");
    }

    #[tokio::test]
    async fn drain_tx_fetch_requests_empty_queue_is_noop() {
        let mut queue: VecDeque<[u8; 32]> = VecDeque::new();
        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        drain_tx_fetch_requests(&mut us, &mut queue)
            .await
            .expect("ok");
        drop(us);
        let f = peer.next_frame().await;
        assert!(matches!(f, Ok(None) | Err(_)), "no frame sent on empty queue");
    }

    // ────────────────────────────────────────────────────────────
    // serve_tx_fetch_inv_data — inbound fetch handler
    // ────────────────────────────────────────────────────────────

    #[tokio::test]
    async fn serve_responds_with_trxs_batch_for_known_hashes() {
        use prost::Message as _;
        let mempool = TxMempool::new(MempoolConfig::default());
        let id1 = mempool.submit(&build_signed_transfer_bytes(31)).unwrap();
        let id2 = mempool.submit(&build_signed_transfer_bytes(32)).unwrap();

        let req = tron_proto::Inventory {
            r#type: tron_proto::inventory::InventoryType::Trx as i32,
            ids: vec![id1.to_vec(), id2.to_vec()],
        };

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        serve_tx_fetch_inv_data(
            &mut us,
            Bytes::from(req.encode_to_vec()),
            Some(&mempool),
            None,
            "test-peer",
        )
        .await
        .expect("serve ok");

        // Expect ONE Trxs (0x03) batch frame carrying both txs in request
        // order — java-tron's FetchInvDataMsgHandler answers a TRX fetch with
        // TransactionsMessage batches, and a peer's inbound dispatch has no
        // `case TRX:` so a lone Trx (0x01) frame would be rejected.
        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Trxs);
        let batch = tron_proto::Transactions::decode(frame.payload).unwrap();
        assert_eq!(batch.transactions.len(), 2, "both txs in one batch");
        for (tx, &expected_id) in batch.transactions.iter().zip(&[id1, id2]) {
            let raw = tx.raw_data.as_ref().unwrap().encode_to_vec();
            let id = tron_crypto::hash::sha256(&raw);
            assert_eq!(id, expected_id, "batched tx body must match requested hash");
        }
    }

    /// A signed transaction with a field nobody knows in its signed part, as
    /// some wallets make them: its bytes and its id.
    fn transfer_with_unknown_field() -> (Vec<u8>, [u8; 32]) {
        use prost::Message as _;
        let tx = tron_proto::Transaction::decode(build_signed_transfer_bytes(33).as_slice()).unwrap();
        let mut raw_data = tx.raw_data.unwrap().encode_to_vec();
        raw_data.extend_from_slice(&[0xa0, 0x01, 0x03]);
        let id = tron_crypto::hash::sha256(&raw_data);
        let signature =
            tron_crypto::signature::RecoverableSignature::sign_prehash(&[0x11; 32], &id).unwrap().to_bytes();
        let mut bytes = Vec::new();
        for (number, content) in [(1u32, &raw_data[..]), (2, &signature[..])] {
            prost::encoding::encode_key(number, prost::encoding::WireType::LengthDelimited, &mut bytes);
            prost::encoding::encode_varint(content.len() as u64, &mut bytes);
            bytes.extend_from_slice(content);
        }
        (bytes, id)
    }

    /// What a peer fetches it gets in the bytes it came in: written anew, a
    /// transaction would lose the unknown field and come under another id
    /// ("trx … without request"), and the root of a block would not be its own.
    /// A java peer leaves over the first and bans over the second.
    #[tokio::test]
    async fn a_fetched_transaction_and_block_keep_their_unknown_fields() {
        use prost::Message as _;
        use tron_chainbase::{BlockStore as BS, KvBackend as KB, MemBackend};
        let (tx, tx_id) = transfer_with_unknown_field();
        let mempool = TxMempool::new(MempoolConfig::default());
        assert_eq!(mempool.submit(&tx), Ok(tx_id));
        let framed = |number: u8, content: &[u8]| {
            let mut out = vec![number << 3 | 2];
            prost::encoding::encode_varint(content.len() as u64, &mut out);
            out.extend_from_slice(content);
            out
        };
        let transactions = framed(1, &tx);
        let header = tron_proto::BlockHeader {
            raw_data: Some(tron_proto::block_header::Raw { number: 42, ..Default::default() }),
            ..Default::default()
        };
        let block = [transactions.clone(), framed(2, &header.encode_to_vec())].concat();
        let block_id = tron_types::block_id_from_block(&tron_proto::Block::decode(block.as_slice()).unwrap()).unwrap();
        let blocks: Arc<dyn KB> = Arc::new(MemBackend::new());
        BS::new(blocks.clone()).put_raw(&block_id, &block).unwrap();

        for (kind, id, ty, expected) in [
            (tron_proto::inventory::InventoryType::Trx, tx_id, MessageType::Trxs, transactions),
            (tron_proto::inventory::InventoryType::Block, *block_id.as_bytes(), MessageType::Block, block),
        ] {
            let request = tron_proto::Inventory { r#type: kind as i32, ids: vec![id.to_vec()] };
            let (a_s, b_s) = duplex(64 * 1024);
            let (mut us, mut peer) = (PeerConnection::new(a_s), PeerConnection::new(b_s));
            serve_tx_fetch_inv_data(
                &mut us,
                Bytes::from(request.encode_to_vec()),
                Some(&mempool),
                Some(&blocks),
                "test-peer",
            )
            .await
            .expect("serve ok");
            let frame = peer.next_frame().await.unwrap().expect("frame");
            assert_eq!(frame.ty, ty);
            assert_eq!(hex::encode(&frame.payload), hex::encode(&expected));
        }
    }

    #[tokio::test]
    async fn serve_block_request_returns_block_frame_when_in_blocks_store() {
        use prost::Message as _;
        use tron_chainbase::{BlockStore as BS, KvBackend as KB, MemBackend};
        use tron_proto::{block_header::Raw as Hdr, Block, BlockHeader};
        use tron_types::block_id_from_block;
        let backend: Arc<dyn KB> = Arc::new(MemBackend::new());
        let store = BS::new(backend.clone());
        let block = Block {
            block_header: Some(BlockHeader {
                raw_data: Some(Hdr {
                    number: 42,
                    parent_hash: vec![0u8; 32],
                    timestamp: 1_700_000_000_000,
                    tx_trie_root: vec![],
                    ..Default::default()
                }),
                witness_signature: vec![],
                pq_auth_sig: None,
            }),
            transactions: vec![],
        };
        let id = block_id_from_block(&block).expect("id");
        store.put(&id, &block).unwrap();

        let req = tron_proto::Inventory {
            r#type: tron_proto::inventory::InventoryType::Block as i32,
            ids: vec![id.as_bytes().to_vec()],
        };
        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        serve_tx_fetch_inv_data(
            &mut us,
            Bytes::from(req.encode_to_vec()),
            None,
            Some(&backend),
            "test-peer",
        )
        .await
        .expect("serve ok");

        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Block);
        let decoded = Block::decode(frame.payload).unwrap();
        let decoded_id = block_id_from_block(&decoded).unwrap();
        assert_eq!(decoded_id, id);
    }

    /// Asked for what it does not have, java ends the connection with
    /// FETCH_FAIL (`FetchInvDataMsgHandler`), and the peer asks another at once;
    /// left without an answer it waits 15 s, asks nobody meanwhile and leaves.
    /// The blocks before the missing one are sent, transactions are not.
    #[tokio::test]
    async fn a_fetch_of_what_we_do_not_have_ends_the_connection() {
        use prost::Message as _;
        use tron_chainbase::{BlockStore as BS, KvBackend as KB, MemBackend};
        use tron_proto::inventory::InventoryType::{Block, Trx};
        let mempool = TxMempool::new(MempoolConfig::default());
        let tx = mempool.submit(&build_signed_transfer_bytes(41)).unwrap().to_vec();
        let blocks: Arc<dyn KB> = Arc::new(MemBackend::new());
        let [first, last] = [41, 43].map(|number| {
            let header = tron_proto::block_header::Raw { number, ..Default::default() };
            let block = tron_proto::Block {
                block_header: Some(tron_proto::BlockHeader { raw_data: Some(header), ..Default::default() }),
                ..Default::default()
            };
            let id = tron_types::block_id_from_block(&block).unwrap();
            BS::new(blocks.clone()).put(&id, &block).unwrap();
            id.as_bytes().to_vec()
        });
        let missing = h(0xff).to_vec();
        for (what, kind, ids, mempool, blocks, served) in [
            ("a transaction", Trx, vec![tx.clone(), missing.clone()], Some(&mempool), None, 0),
            ("a transaction without a pool", Trx, vec![tx], None, None, 0),
            ("what is no id", Trx, vec![vec![0xaa; 8]], Some(&mempool), None, 0),
            ("a block between two", Block, vec![first.clone(), missing, last], None, Some(&blocks), 1),
            ("a block without a store", Block, vec![first], Some(&mempool), None, 0),
        ] {
            let request = tron_proto::Inventory { r#type: kind as i32, ids };
            let (a_s, b_s) = duplex(64 * 1024);
            let (mut us, mut peer) = (PeerConnection::new(a_s), PeerConnection::new(b_s));
            let ended =
                serve_tx_fetch_inv_data(&mut us, Bytes::from(request.encode_to_vec()), mempool, blocks, "test-peer").await;
            assert!(ended.as_ref().is_err_and(|why| why.contains("FETCH_FAIL")), "{what}: {ended:?}");
            for _ in 0..served {
                assert_eq!(peer.next_frame().await.unwrap().expect("frame").ty, MessageType::Block, "{what}");
            }
            let frame = peer.next_frame().await.unwrap().expect("a word before the end");
            assert_eq!(frame.ty, MessageType::P2pDisconnect, "{what}");
            let reason = tron_proto::DisconnectMessage::decode(frame.payload).unwrap().reason;
            assert_eq!(reason, tron_proto::ReasonCode::FetchFail as i32, "{what}");
            drop(us);
            assert!(matches!(peer.next_frame().await, Ok(None) | Err(_)), "{what}: nothing more");
        }
    }

    /// A transaction announced and then taken into a block, or let go, is still
    /// given to the peer that asks for it (java `AdvService.trxCache`).
    #[tokio::test]
    async fn an_announced_transaction_is_served_after_it_left_the_pool() {
        use prost::Message as _;
        let mempool = TxMempool::new(MempoolConfig::default());
        let included = mempool.submit(&build_signed_transfer_bytes(42)).unwrap();
        let discarded = mempool.submit(&build_signed_transfer_bytes(43)).unwrap();
        assert!(mempool.remove(&included));
        assert!(mempool.discard_pending(&discarded));
        let request = tron_proto::Inventory {
            r#type: tron_proto::inventory::InventoryType::Trx as i32,
            ids: vec![included.to_vec(), discarded.to_vec()],
        };
        let (a_s, b_s) = duplex(64 * 1024);
        let (mut us, mut peer) = (PeerConnection::new(a_s), PeerConnection::new(b_s));
        serve_tx_fetch_inv_data(&mut us, Bytes::from(request.encode_to_vec()), Some(&mempool), None, "test-peer")
            .await
            .expect("both are known");
        drop(us);
        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Trxs);
        let served = transactions_of_batch(&frame.payload).unwrap();
        let ids: Vec<_> = served.iter().map(|tx| tron_types::tx_id_from_tx_bytes(tx).unwrap()).collect();
        assert_eq!(ids, [included, discarded]);
    }

    #[tokio::test]
    async fn drain_produced_blocks_advertises_to_non_fast_forward_peer() {
        use prost::Message as _;
        use tokio::sync::broadcast as bc;
        use tron_types::BlockId;
        let (tx, mut rx) = bc::channel::<crate::sr_runtime::ProducedBlockNotice>(8);
        // Hand-roll a notice (we don't need a real produced block).
        let mut id_raw = [0u8; 32];
        id_raw[0..8].copy_from_slice(&42u64.to_be_bytes());
        id_raw[8..].fill(0xab);
        let notice = crate::sr_runtime::ProducedBlockNotice {
            block_id: BlockId::from_raw(id_raw),
            block_num: 42,
            encoded: vec![0u8; 16], // arbitrary bytes; non-FF path doesn't send this
        };
        let _ = tx.send(notice);

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        let announced = drain_produced_blocks(&mut us, &mut rx, false)
            .await
            .expect("drain ok");
        assert_eq!(announced, Some(42), "reports the height it announced");

        // Non-FF peer must get an Inventory(BLOCK) advertisement, NOT a
        // Block frame.
        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Inventory);
        let inv = tron_proto::Inventory::decode(frame.payload).unwrap();
        assert_eq!(
            inv.r#type,
            tron_proto::inventory::InventoryType::Block as i32
        );
        assert_eq!(inv.ids.len(), 1);
        assert_eq!(inv.ids[0], id_raw.to_vec());
    }

    #[tokio::test]
    async fn drain_produced_blocks_pushes_full_block_to_fast_forward_peer() {
        use tokio::sync::broadcast as bc;
        use tron_types::BlockId;
        let (tx, mut rx) = bc::channel::<crate::sr_runtime::ProducedBlockNotice>(8);
        let mut id_raw = [0u8; 32];
        id_raw[0..8].copy_from_slice(&42u64.to_be_bytes());
        id_raw[8..].fill(0xcd);
        let payload_bytes = vec![1u8, 2, 3, 4, 5];
        let notice = crate::sr_runtime::ProducedBlockNotice {
            block_id: BlockId::from_raw(id_raw),
            block_num: 42,
            encoded: payload_bytes.clone(),
        };
        let _ = tx.send(notice);

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        let announced = drain_produced_blocks(&mut us, &mut rx, true)
            .await
            .expect("drain ok");
        assert_eq!(announced, Some(42), "a pushed block is an announcement too");
        assert_eq!(
            drain_produced_blocks(&mut us, &mut rx, true).await.expect("drain ok"),
            None,
            "nothing queued, nothing announced"
        );

        // FF peer gets the full Block frame with the pre-encoded
        // bytes verbatim.
        let frame = peer.next_frame().await.unwrap().expect("frame");
        assert_eq!(frame.ty, MessageType::Block);
        assert_eq!(frame.payload.as_ref(), payload_bytes.as_slice());
    }

    // ────────────────────────────────────────────────────────────
    // process_tx_inventory_advertise — inbound advertise handler
    // ────────────────────────────────────────────────────────────

    #[test]
    fn advertise_queues_unknown_hashes_and_records_adv_receive() {
        let mempool = TxMempool::new(MempoolConfig::default());
        let known_id = mempool.submit(&build_signed_transfer_bytes(51)).unwrap();
        let unknown_a = h(0x77);
        let unknown_b = h(0x88);

        let ids = vec![known_id.to_vec(), unknown_a.to_vec(), unknown_b.to_vec()];
        let mut adv_receive: HashSet<[u8; 32]> = HashSet::new();
        let mut adv_receive_order: VecDeque<[u8; 32]> = VecDeque::new();
        let mut fetch_queue: VecDeque<[u8; 32]> = VecDeque::new();

        process_tx_inventory_advertise(
            &ids,
            Some(&mempool),
            &mut adv_receive,
            &mut adv_receive_order,
            &mut fetch_queue,
            1_000,
        );

        // All 3 hashes recorded in adv-receive (so we don't echo any back).
        assert_eq!(adv_receive.len(), 3);
        assert!(adv_receive.contains(&known_id));
        assert!(adv_receive.contains(&unknown_a));
        assert!(adv_receive.contains(&unknown_b));
        // Only the two unknown hashes queued for fetch.
        assert_eq!(fetch_queue.len(), 2);
        let queued: HashSet<_> = fetch_queue.iter().copied().collect();
        assert!(queued.contains(&unknown_a));
        assert!(queued.contains(&unknown_b));
        assert!(!queued.contains(&known_id));
    }

    #[test]
    fn advertise_drops_malformed_short_hash() {
        let mempool = TxMempool::new(MempoolConfig::default());
        let ids = vec![vec![0xaa; 4], h(0x42).to_vec()]; // first is 4-byte garbage

        let mut adv_receive: HashSet<[u8; 32]> = HashSet::new();
        let mut adv_receive_order: VecDeque<[u8; 32]> = VecDeque::new();
        let mut fetch_queue: VecDeque<[u8; 32]> = VecDeque::new();

        process_tx_inventory_advertise(
            &ids,
            Some(&mempool),
            &mut adv_receive,
            &mut adv_receive_order,
            &mut fetch_queue,
            1_000,
        );
        assert_eq!(adv_receive.len(), 1);
        assert!(adv_receive.contains(&h(0x42)));
        assert_eq!(fetch_queue.len(), 1);
        assert_eq!(fetch_queue.front(), Some(&h(0x42)));
    }

    #[test]
    fn advertise_without_mempool_queues_every_well_formed_hash() {
        let ids = vec![h(0xaa).to_vec(), h(0xbb).to_vec()];
        let mut adv_receive: HashSet<[u8; 32]> = HashSet::new();
        let mut adv_receive_order: VecDeque<[u8; 32]> = VecDeque::new();
        let mut fetch_queue: VecDeque<[u8; 32]> = VecDeque::new();

        process_tx_inventory_advertise(
            &ids,
            None,
            &mut adv_receive,
            &mut adv_receive_order,
            &mut fetch_queue,
            1_000,
        );
        assert_eq!(adv_receive.len(), 2);
        assert_eq!(fetch_queue.len(), 2);
    }

    #[test]
    fn advertise_respects_adv_receive_cap_with_fifo_eviction() {
        // Cap 3; advertise 5 hashes → only last 3 retained in adv-receive.
        let ids: Vec<Vec<u8>> = (0..5u8).map(|i| h(i).to_vec()).collect();
        let mut adv_receive: HashSet<[u8; 32]> = HashSet::new();
        let mut adv_receive_order: VecDeque<[u8; 32]> = VecDeque::new();
        let mut fetch_queue: VecDeque<[u8; 32]> = VecDeque::new();

        process_tx_inventory_advertise(
            &ids,
            None,
            &mut adv_receive,
            &mut adv_receive_order,
            &mut fetch_queue,
            3,
        );
        assert_eq!(adv_receive.len(), 3);
        // The oldest two should be evicted; newest three retained.
        assert!(adv_receive.contains(&h(2)));
        assert!(adv_receive.contains(&h(3)));
        assert!(adv_receive.contains(&h(4)));
        assert!(!adv_receive.contains(&h(0)));
        assert!(!adv_receive.contains(&h(1)));
        // Fetch queue receives ALL ids regardless of adv-receive cap.
        assert_eq!(fetch_queue.len(), 5);
    }

    #[tokio::test]
    async fn serve_with_empty_payload_is_noop() {
        use prost::Message as _;
        let mempool = TxMempool::new(MempoolConfig::default());
        let req = tron_proto::Inventory {
            r#type: tron_proto::inventory::InventoryType::Trx as i32,
            ids: vec![],
        };

        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);

        serve_tx_fetch_inv_data(
            &mut us,
            Bytes::from(req.encode_to_vec()),
            Some(&mempool),
            None,
            "test-peer",
        )
        .await
        .expect("serve ok");
        drop(us);
        let f = peer.next_frame().await;
        assert!(
            matches!(f, Ok(None) | Err(_)),
            "empty id list → no Trx or ItemNotFound frame"
        );
    }
}

#[cfg(test)]
mod solidify_tests {
    //! DPoS solidified-block advancement during sync
    //! (`SyncDriver::update_solidified`). The consensus math itself lives
    //! in `tron_consensus::latest_solid_block`; here we pin the wiring:
    //! the rolling window advances `LATEST_SOLIDIFIED_BLOCK_NUM` to
    //! head − (threshold − 1) once enough distinct witnesses are seen,
    //! never moves it backward, and stays put when it can't size the
    //! threshold.

    use super::*;
    use tron_chainbase::WitnessStore;
    use tron_chainbase::MemBackend;
    use tron_crypto::address::Address;
    use tron_proto::block_header::Raw as BlockHeaderRaw;
    use tron_proto::BlockHeader;

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(MemBackend::new())
    }

    fn mem_state() -> StateBackends {
        StateBackends {
            accounts: mem(),
            witnesses: mem(),
            votes: mem(),
            delegation: mem(),
            delegated_resources: mem(),
            delegated_resource_account_index: None,
            dyn_props: mem(),
            proposals: mem(),
            name_index: mem(),
            id_index: mem(),
            asset_v1: mem(),
            asset_v2: mem(),
            contracts: mem(),
            abi: mem(),
            exchange_v1: mem(),
            exchange_v2: mem(),
            market_orders: mem(),
            market_account: mem(),
            nullifiers: mem(),
            merkle_trees: None,
            code: Some(mem()),
            storage_row: Some(mem()),
            contract_state: Some(mem()),
            chain: None,
            block_index: Some(mem()),
            witness_schedule: Some(mem()),
            reward_vi: None,
            account_asset: None,
        }
    }

    fn driver_with(state: StateBackends, blocks_be: Arc<dyn KvBackend>) -> SyncDriver {
        let cfg = SyncConfig {
            peers: vec![],
            max_blocks: None,
            tail_interval: Duration::from_millis(1),
            initial_backoff: Duration::from_millis(1),
            blocks_backend: blocks_be,
            progress_log_interval: 0,
            advertise_port: 18_888,
            tip_test: false,
            p2p_rate_limits: Default::default(),
            fetch_block_timeout: Duration::from_millis(200),
            fetch_inflight_per_peer: 64,
            peer_is_fast_forward: false,
            follow_tip: false,
        };
        SyncDriver::new(state, cfg)
    }

    /// Follow-tip advertises the LEARNED tip, not the (empty) DB head.
    ///
    /// In `--follow-tip` the runtime probes a peer for the live tip and writes
    /// it into `DynamicPropertiesStore` before the driver starts (the same
    /// head spoof `--tip-test` uses). This proves the outbound Hello's head —
    /// sourced from `resume_head()` / `head_number()` — then reports that
    /// spoofed tip even though the node holds no blocks at all, so peers treat
    /// us as caught-up and stream the live tail instead of trying to backfill.
    #[test]
    fn follow_tip_advertises_spoofed_tip_not_empty_db_head() {
        let state = mem_state();
        let blocks_be: Arc<dyn KvBackend> = mem();

        // A fresh, empty node: no head pointer at all.
        let driver = driver_with(state.clone(), blocks_be.clone());
        assert_eq!(driver.head_number(), 0, "empty DB starts at head 0");
        assert!(driver.resume_head().is_none(), "empty DB has no head id");

        // Spoof the head exactly as `follow_tip_spoof_head` does after a probe.
        let tip_num: i64 = 83_400_111;
        let mut tip_hash = [0u8; 32];
        tip_hash[..8].copy_from_slice(&(tip_num as u64).to_be_bytes());
        tip_hash[31] = 0xcd;
        {
            let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
            dp.save_latest_block_header_number(tip_num);
            dp.save_latest_block_header_hash(&tip_hash);
        }

        // A follow-tip driver over the spoofed state now advertises the tip.
        let cfg = SyncConfig {
            peers: vec![],
            max_blocks: None,
            tail_interval: Duration::from_millis(1),
            initial_backoff: Duration::from_millis(1),
            blocks_backend: blocks_be,
            progress_log_interval: 1,
            advertise_port: 18_888,
            tip_test: false,
            p2p_rate_limits: Default::default(),
            fetch_block_timeout: Duration::from_millis(200),
            fetch_inflight_per_peer: 64,
            peer_is_fast_forward: false,
            follow_tip: true,
        };
        let driver = SyncDriver::new(state, cfg);
        assert_eq!(
            driver.head_number(),
            tip_num,
            "follow-tip head_number reports the learned tip"
        );
        let head = driver.resume_head().expect("spoofed head id present");
        assert_eq!(head.num(), tip_num as u64, "resume_head carries the learned tip number");
        assert_eq!(head.as_bytes(), &tip_hash, "resume_head carries the learned tip hash");
    }

    /// A spoofed-head node (tip-test / follow-tip / explore) announces a head
    /// its index cannot back. The only thing it could tell a peer that syncs
    /// from it is "genesis is all I have", which contradicts that head and
    /// which java-tron 4.8.3 answers with SYNC_FAIL — so the answer is
    /// recognised as unsendable against the head the Hello carries.
    #[test]
    fn spoofed_head_cannot_answer_a_sync_request_it_would_contradict() {
        let state = mem_state();
        let mut genesis_raw = [0x11u8; 32];
        genesis_raw[..8].fill(0);
        let genesis = BlockId::from_raw(genesis_raw);
        BlockIndexStore::new(state.block_index.clone().unwrap())
            .put(&genesis)
            .unwrap();
        let tip_num: i64 = 83_400_111;
        let mut tip_hash = [0u8; 32];
        tip_hash[..8].copy_from_slice(&(tip_num as u64).to_be_bytes());
        tip_hash[31] = 0xcd;
        {
            let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
            dp.save_latest_block_header_number(tip_num);
            dp.save_latest_block_header_hash(&tip_hash);
        }
        let driver = driver_with(state, mem());
        let hello_head = driver.resume_head().expect("spoofed head").num() as i64;
        assert_eq!(hello_head, tip_num);

        // A fresh peer's locator is its genesis — the one block we share.
        let locator = vec![tron_proto::block_inventory::BlockId {
            hash: genesis.as_bytes().to_vec(),
            number: 0,
        }];
        let (ids, remain) = driver.serve_sync_block_chain(&locator).unwrap();
        assert_eq!(ids, vec![genesis]);
        assert_eq!(remain, 0);
        assert!(chain_inventory_ends_below_announced_head(&ids, remain, hello_head));
    }

    #[test]
    fn terminal_reply_rule_compares_the_last_id_with_the_announced_head() {
        let id = |num: u64| {
            let mut raw = [0xabu8; 32];
            raw[..8].copy_from_slice(&num.to_be_bytes());
            BlockId::from_raw(raw)
        };
        let ids = vec![id(18), id(19), id(20)];
        // Terminal and short of the announced head: must not be sent.
        assert!(chain_inventory_ends_below_announced_head(&ids, 0, 21));
        // Terminal at or above it: fine (our head grew since the Hello).
        assert!(!chain_inventory_ends_below_announced_head(&ids, 0, 20));
        assert!(!chain_inventory_ends_below_announced_head(&ids, 0, 7));
        // Not terminal: the peer is told more follows, whatever the head.
        assert!(!chain_inventory_ends_below_announced_head(&ids, 5, 25));
        // The empty answer is the caller's separate no-common-block case.
        assert!(!chain_inventory_ends_below_announced_head(&[], 0, 25));
    }

    /// A free slot goes to any eligible peer; a held one (takeable only
    /// when its leader stalls) only to a peer that has shown a block above
    /// our head. The field case: a stalled leader replaced by a peer that
    /// was itself behind us.
    #[test]
    fn stalled_leader_is_replaced_only_by_a_peer_that_has_shown_a_block() {
        assert!(may_claim_leadership(true, false, false), "free slot, eligible");
        assert!(may_claim_leadership(true, true, false));
        assert!(!may_claim_leadership(true, false, true), "held slot, nothing shown");
        assert!(may_claim_leadership(true, true, true), "held slot, block shown");
        assert!(!may_claim_leadership(false, true, false), "ineligible never claims");
        assert!(!may_claim_leadership(false, true, true));

        let l = SyncLeadership::new();
        assert!(!l.is_led());
        assert!(l.claim_or_check("silent", Duration::ZERO, may_claim_leadership(true, false, l.is_led())));
        assert!(l.is_led());
        // Stalled at once (stale = 0), but the challenger has shown nothing.
        assert!(!l.claim_or_check("behind", Duration::ZERO, may_claim_leadership(true, false, l.is_led())));
        assert!(l.claim_or_check("feeder", Duration::ZERO, may_claim_leadership(true, true, l.is_led())));
    }

    /// Two nodes restarted together, equally behind: each takes the other as
    /// its source and gets "nothing after your head". A peer that announced
    /// a higher head then takes the lead after the grace — not before it,
    /// not from a leader that still gives blocks, and not twice in a row
    /// within the cooldown.
    #[test]
    fn a_leader_with_nothing_to_give_yields_to_a_peer_that_announced_more() {
        let grace = Duration::from_millis(40);
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("equal", LEADERSHIP_STALE, true));

        // The leader has not said it is empty: an announcement takes nothing.
        std::thread::sleep(grace);
        assert!(!l.claim_from_exhausted("ahead", grace, Duration::ZERO));

        // It says so; the grace runs from its last block (here: its claim).
        l.note_exhausted("equal");
        assert!(!l.claim_from_exhausted("ahead", Duration::from_secs(3600), Duration::ZERO));
        assert!(l.claim_from_exhausted("ahead", grace, Duration::ZERO));
        assert!(l.claim_or_check("ahead", LEADERSHIP_STALE, false), "the slot is its own now");
        assert!(!l.claim_or_check("equal", LEADERSHIP_STALE, true));

        // The new leader starts unexhausted; a word from the old one changes nothing.
        l.note_exhausted("equal");
        std::thread::sleep(grace);
        assert!(!l.claim_from_exhausted("third", grace, Duration::ZERO));

        // A leader that then delivers a block is no longer exhausted.
        l.note_exhausted("ahead");
        l.note_progress("ahead");
        std::thread::sleep(grace);
        assert!(!l.claim_from_exhausted("third", grace, Duration::ZERO));

        // Exhausted again, but the slot changed hands too recently.
        l.note_exhausted("ahead");
        std::thread::sleep(grace);
        assert!(!l.claim_from_exhausted("third", grace, Duration::from_secs(3600)));
        assert!(l.claim_from_exhausted("third", grace, Duration::ZERO));

        // A free slot is not this rule's business.
        l.release("third");
        assert!(!l.claim_from_exhausted("fourth", Duration::ZERO, Duration::ZERO));
    }

    fn inventory_fetch(ty: i32, ids: Vec<Vec<u8>>) -> Frame {
        use prost::Message as _;
        Frame {
            ty: MessageType::FetchInvData,
            payload: Bytes::from(tron_proto::Inventory { r#type: ty, ids }.encode_to_vec()),
        }
    }

    /// Two fetches of transactions read back to back at 3/s: through the
    /// driver's own rate decision and serving, both are answered — the
    /// second after waiting for, and paying, the next permit.
    #[tokio::test]
    async fn over_limit_transaction_fetches_are_answered_late_not_lost() {
        use prost::Message as _;
        use super::trx_inventory_tests::build_signed_transfer_bytes;
        use tokio::io::duplex;
        use tron_mempool::{MempoolConfig, TxMempool};
        use tron_net::PeerConnection;
        let trx = tron_proto::inventory::InventoryType::Trx as i32;
        let mempool = TxMempool::new(MempoolConfig::default());
        let id1 = mempool.submit(&build_signed_transfer_bytes(51)).unwrap();
        let id2 = mempool.submit(&build_signed_transfer_bytes(52)).unwrap();
        let limiter = crate::p2p_rate_limiter::P2pRateLimiter::new();
        limiter.register(MessageType::FetchInvData.as_byte(), 3.0);
        let (a_s, b_s) = duplex(64 * 1024);
        let mut us = PeerConnection::new(a_s);
        let mut peer = PeerConnection::new(b_s);
        let mut outcomes = Vec::new();
        for id in [id1, id2] {
            let frame = inventory_fetch(trx, vec![id.to_vec()]);
            let metered = meter_frame(&limiter, &frame).await;
            assert!(matches!(metered, Metered::Pass | Metered::Delayed(_)), "{metered:?}");
            outcomes.push(metered);
            serve_tx_fetch_inv_data(&mut us, frame.payload, Some(&mempool), None, "test-peer")
                .await
                .expect("serve ok");
        }
        assert_eq!(outcomes[0], Metered::Pass);
        let Metered::Delayed(wait) = outcomes[1] else { panic!("second fetch: {:?}", outcomes[1]) };
        assert!(wait > Duration::ZERO && wait <= SYNC_REQUEST_MAX_DELAY, "{wait:?}");
        assert!(!limiter.try_acquire(MessageType::FetchInvData.as_byte()), "the waited permit was spent");
        for expected in [id1, id2] {
            let frame = tokio::time::timeout(Duration::from_secs(5), peer.next_frame())
                .await
                .expect("an answer within 5 s")
                .unwrap()
                .expect("an answer to every fetch");
            assert_eq!(frame.ty, MessageType::Trxs);
            let batch = tron_proto::Transactions::decode(frame.payload).unwrap();
            assert_eq!(batch.transactions.len(), 1);
            let raw = batch.transactions[0].raw_data.as_ref().unwrap().encode_to_vec();
            assert_eq!(tron_crypto::hash::sha256(&raw), expected);
        }
    }

    /// Over the limit, block fetches, undecodable payloads, unknown
    /// inventory types and disconnects are dropped as before; a fetch of
    /// transactions whose wait is unreasonable closes the connection.
    #[tokio::test]
    async fn over_limit_other_frames_are_dropped_and_an_unreasonable_wait_closes() {
        let fetch = MessageType::FetchInvData.as_byte();
        let limiter = crate::p2p_rate_limiter::P2pRateLimiter::new();
        limiter.register(fetch, 3.0);
        limiter.register(MessageType::P2pDisconnect.as_byte(), 3.0);
        assert!(limiter.try_acquire(fetch));
        assert!(limiter.try_acquire(MessageType::P2pDisconnect.as_byte()));
        let block = inventory_fetch(tron_proto::inventory::InventoryType::Block as i32, vec![vec![1; 32]]);
        let unknown = inventory_fetch(7, vec![vec![1; 32]]);
        let garbage = Frame { ty: MessageType::FetchInvData, payload: Bytes::from_static(&[0xff, 0xff]) };
        let disconnect = Frame { ty: MessageType::P2pDisconnect, payload: Bytes::new() };
        for frame in [&block, &unknown, &garbage, &disconnect] {
            assert_eq!(meter_frame(&limiter, frame).await, Metered::Dropped, "{:?}", frame.ty);
        }
        // A rate that needs ten seconds a permit: refused at once, unserved.
        limiter.register(fetch, 0.1);
        assert!(limiter.try_acquire(fetch));
        let trx = inventory_fetch(tron_proto::inventory::InventoryType::Trx as i32, vec![vec![1; 32]]);
        let started = std::time::Instant::now();
        assert_eq!(meter_frame(&limiter, &trx).await, Metered::Close);
        assert!(started.elapsed() < Duration::from_millis(100), "no wait before refusing");
    }

    /// The request a peer waits on is answered late, not dropped and not
    /// refused; the connection closes only when the wait is unreasonable.
    /// The other limited types keep java's plain drop.
    #[test]
    fn over_limit_sync_request_is_answered_late_and_others_are_dropped() {
        let sync = Frame { ty: MessageType::SyncBlockChain, payload: Bytes::new() };
        let limiter = crate::p2p_rate_limiter::P2pRateLimiter::new();
        limiter.register(sync.ty.as_byte(), 3.0);
        assert!(limiter.try_acquire(sync.ty.as_byte()));
        assert!(!limiter.try_acquire(sync.ty.as_byte()));
        // At 3 per second the next permit is at most a third of a second away.
        let wait = limiter.time_to_permit(sync.ty.as_byte()).unwrap();
        assert!(wait > Duration::ZERO && wait <= Duration::from_millis(334), "{wait:?}");
        assert_eq!(over_limit_action(&sync, Some(wait)), OverLimit::AnswerAfter(wait));
        // Margin for the float arithmetic of the refill, not for timing.
        std::thread::sleep(wait + Duration::from_millis(20));
        assert!(limiter.try_acquire(sync.ty.as_byte()), "the permit waited for is there");

        assert_eq!(
            over_limit_action(&sync, Some(SYNC_REQUEST_MAX_DELAY)),
            OverLimit::AnswerAfter(SYNC_REQUEST_MAX_DELAY)
        );
        assert_eq!(
            over_limit_action(&sync, Some(SYNC_REQUEST_MAX_DELAY + Duration::from_millis(1))),
            OverLimit::Close
        );
        // A rate of zero never refills: refuse.
        limiter.register(sync.ty.as_byte(), 0.0);
        assert!(limiter.try_acquire(sync.ty.as_byte()));
        assert_eq!(
            over_limit_action(&sync, limiter.time_to_permit(sync.ty.as_byte())),
            OverLimit::Close
        );
        let block = inventory_fetch(tron_proto::inventory::InventoryType::Block as i32, vec![vec![1; 32]]);
        assert_eq!(over_limit_action(&block, Some(Duration::from_millis(10))), OverLimit::Drop);
        let trx = inventory_fetch(tron_proto::inventory::InventoryType::Trx as i32, vec![vec![1; 32]]);
        let wait = Duration::from_millis(10);
        assert_eq!(over_limit_action(&trx, Some(wait)), OverLimit::AnswerAfter(wait));
        let disconnect = Frame { ty: MessageType::P2pDisconnect, payload: Bytes::new() };
        assert_eq!(over_limit_action(&disconnect, None), OverLimit::Drop);
    }

    /// The case from the field: Hello head 88776108, our head 88776100, and
    /// the peer's inventory is the shared block alone.
    #[test]
    fn empty_inventory_from_a_peer_that_announced_a_higher_head_is_a_contradiction() {
        assert!(inventory_contradicts_announced_head(1, 0, 88_776_108, 88_776_100));
        assert!(inventory_contradicts_announced_head(0, 0, 88_776_108, 88_776_100));
        // We caught up with what it announced: an ordinary peer at the tip.
        assert!(!inventory_contradicts_announced_head(1, 0, 88_776_108, 88_776_108));
        assert!(!inventory_contradicts_announced_head(1, 0, 88_776_108, 88_776_107));
        assert!(!inventory_contradicts_announced_head(1, 0, 88_776_100, 88_776_108));
        // It does list blocks, or says more follow.
        assert!(!inventory_contradicts_announced_head(9, 0, 88_776_108, 88_776_100));
        assert!(!inventory_contradicts_announced_head(1, 5, 88_776_108, 88_776_100));
        // Peer skipped its Hello head.
        assert!(!inventory_contradicts_announced_head(1, 0, -1, 88_776_100));
    }

    #[test]
    fn advertise_host_defaults_to_loopback_and_refuses_unusable_addresses() {
        let driver = driver_with(mem_state(), mem());
        assert_eq!(driver.advertise_host, "127.0.0.1");
        let driver = driver.with_advertise_host("203.0.113.7");
        assert_eq!(driver.advertise_host, "203.0.113.7");
        // Never the unspecified address, whatever the caller passes.
        let driver = driver.with_advertise_host("0.0.0.0");
        assert_eq!(driver.advertise_host, "203.0.113.7");
    }

    fn witness(i: usize) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1] = (i >> 8) as u8;
        a[2] = i as u8;
        a
    }

    fn block_by(num: i64, witness_addr: &[u8; 21]) -> Block {
        Block {
            transactions: Vec::new(),
            block_header: Some(BlockHeader {
                raw_data: Some(BlockHeaderRaw {
                    number: num,
                    witness_address: witness_addr.to_vec(),
                    ..Default::default()
                }),
                witness_signature: Vec::new(),
                pq_auth_sig: None,
            }),
        }
    }

    /// Seed `n` distinct active witnesses into the schedule store.
    fn seed_witnesses(state: &StateBackends, n: usize) {
        let ws = WitnessScheduleStore::new(state.witness_schedule.clone().unwrap());
        let list: Vec<Address> = (0..n).map(|i| Address::from_raw(witness(i))).collect();
        ws.save_active(&list).unwrap();
    }

    /// Record witness `idx`'s stored `latest_block_num`, mirroring the
    /// executor's per-block write that `update_solidified` reads. Solid math
    /// (`DposService.updateSolidBlock`) reads exactly this field per active
    /// witness, so the tests drive it through the witness store rather than
    /// through any in-memory window.
    fn set_witness_latest(state: &StateBackends, idx: usize, num: i64) {
        let ws = WitnessStore::new(state.witnesses.clone());
        let addr = Address::from_raw(witness(idx));
        let w = tron_proto::Witness {
            address: addr.as_bytes().to_vec(),
            latest_block_num: num,
            ..Default::default()
        };
        ws.put(&addr, &w).unwrap();
    }

    /// java's solid-position index for `n` active witnesses:
    /// `(int)(n * (1 - 70/100))` — 8 for the 27-SR mainnet set.
    fn solid_position(n: usize) -> usize {
        (n as i64 * 30 / 100) as usize
    }

    /// Where the stored height cannot be told none is written in its place, and nobody hears of
    /// one: what was final would be judged by it from then on. What was reckoned stays owed.
    #[test]
    fn a_final_height_that_cannot_be_read_is_not_replaced() {
        use tron_eventer::listeners::{ChannelListener, TriggerMessage};
        let key = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
        let long = |height: i64| Some(height.to_be_bytes().to_vec());
        let rows = [
            (None, false),
            (Some(vec![1]), false),
            (Some(vec![]), false),
            (long(-1), false),
            (Some(vec![0; 9]), false),
            (long(0), true),
            (long(5), true),
            (long(7), false),
        ];
        let mut wrong = Vec::new();
        for (row, moves) in rows {
            let state = mem_state();
            seed_witnesses(&state, 1);
            set_witness_latest(&state, 0, 6);
            DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_block_header_number(8);
            if let Some(bytes) = &row {
                state.dyn_props.put(key, bytes).unwrap();
            }
            let (listener, mut told) = ChannelListener::pair(16);
            let mut driver =
                driver_with(state.clone(), mem()).with_event_bus(tron_eventer::EventBus::builder().add(listener).build());
            driver.update_solidified(8);
            driver.seed_solidified_from_disk();
            let expected = if moves { long(6) } else { row.clone() };
            let heard = matches!(told.try_recv(), Ok(TriggerMessage::SolidifiedBlock(_)));
            let owes = driver.halt.final_owed.any();
            if state.dyn_props.get(key).unwrap() != expected || heard != moves || owes != (!moves && row != long(7)) {
                wrong.push((row, state.dyn_props.get(key).unwrap(), heard));
            }
        }
        assert!(wrong.is_empty(), "{wrong:?}");
    }

    #[test]
    fn solid_picks_java_sorted_position_in_steady_state() {
        // java `DposService.updateSolidBlock`: sort the 27 active witnesses'
        // latest-block numbers ascending and take index (int)(27*0.3)=8 —
        // the 9th-smallest = head-18 when each witness's latest is one of
        // head, head-1, ..., head-26.
        const N: usize = 27;
        let state = mem_state();
        seed_witnesses(&state, N);
        let driver = driver_with(state.clone(), mem());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        dp.save_latest_solidified_block_num(0);

        // Steady-state: a full clean rotation has every witness produce once,
        // so witness `(num-1) % N` has latest_block_num = its most recent
        // block. Replay blocks 1..=HEAD, updating the producer's latest each
        // time, then recompute as the executor + applyBlock would.
        let head = 100i64;
        for num in 1..=head {
            set_witness_latest(&state, ((num - 1) as usize) % N, num);
            driver.update_solidified(num);
        }

        // Witness i (0..27) last produced block `head - ((head-1-i) % N)`.
        // The 27 latest values are exactly {head-26 .. head} → sorted, index
        // 8 = head - (26 - 8) = head - 18.
        let pos = solid_position(N); // 8
        let expected = head - (N as i64 - 1 - pos as i64); // head - 18
        assert_eq!(
            dp.latest_solidified_block_num().unwrap_or(0),
            expected,
            "solid must equal sorted-ascending[{pos}] = head-{}",
            N as i64 - 1 - pos as i64
        );
        // Not the distinct-witness window's head-17.
        assert_eq!(expected, head - 18);
    }

    #[test]
    fn solid_is_sorted_position_for_arbitrary_latest_nums() {
        // Direct check of the sort+index pick against a known multiset.
        const N: usize = 27;
        let state = mem_state();
        seed_witnesses(&state, N);
        let driver = driver_with(state.clone(), mem());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        dp.save_latest_solidified_block_num(0);

        // Assign witness i a latest of (i+1)*10 — sorted ascending is
        // [10,20,...,270]; index 8 → 90.
        for i in 0..N {
            set_witness_latest(&state, i, (i as i64 + 1) * 10);
        }
        driver.update_solidified(270);
        assert_eq!(dp.latest_solidified_block_num().unwrap_or(0), 90);
    }

    #[test]
    fn solid_zero_when_too_few_witnesses_have_produced() {
        // java defaults a never-produced witness's latest to 0. With only
        // the top `position` witnesses having produced, the sorted entry at
        // `position` is still 0 → solid stays 0.
        const N: usize = 27;
        let state = mem_state();
        seed_witnesses(&state, N);
        let driver = driver_with(state.clone(), mem());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        dp.save_latest_solidified_block_num(0);

        let pos = solid_position(N); // 8
        // Only `pos` witnesses have produced (latest > 0); the remaining
        // N-pos are 0. Sorted ascending the entry at index `pos` is the
        // first non-zero, but here we give exactly `pos` producers so
        // indices 0..pos are 0 and index `pos` is the smallest non-zero.
        for i in 0..pos {
            set_witness_latest(&state, i, 100 + i as i64);
        }
        driver.update_solidified(107);
        // sorted = [0;19] ++ [100..107] (8 producers); index 8 falls in
        // the zero region.
        assert_eq!(
            dp.latest_solidified_block_num().unwrap_or(0),
            0,
            "fewer than 70% produced → solid index lands on a zero default"
        );
    }

    /// The dialler tells a neighbour the same as a server does (`inbound`): no final block
    /// rather than one that is not known.
    #[test]
    fn the_final_block_of_a_hello_is_read_strictly() {
        let state = mem_state();
        let (props, index) = (DynamicPropertiesStore::new(state.dyn_props.clone()), state.block_index.clone().unwrap());
        let id = |height: i64| BlockId::from_raw([&height.to_be_bytes()[..], &[7; 24]].concat().try_into().unwrap());
        for height in 0..=9 {
            BlockIndexStore::new(index.clone()).put(&id(height)).unwrap();
        }
        props.save_latest_block_header_number(8);
        let driver = driver_with(state.clone(), mem());
        let long = |height: i64| height.to_be_bytes().to_vec();
        let rows = [(long(5), Some(5)), (vec![5], None), (vec![], None), (long(-1), None), (long(9), None)];
        for (bytes, told) in rows {
            state.dyn_props.put(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, &bytes).unwrap();
            assert_eq!(driver.solid_block_id(), told.map(id), "{bytes:?}");
        }
    }

    #[test]
    fn solid_never_regresses() {
        const N: usize = 27;
        let state = mem_state();
        seed_witnesses(&state, N);
        let driver = driver_with(state.clone(), mem());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

        // A higher solid is already on disk (e.g. from PBFT finality).
        dp.save_latest_solidified_block_num(1000);

        // A rotation that computes a much lower DPoS solid (~head-18).
        for num in 1..=40i64 {
            set_witness_latest(&state, ((num - 1) as usize) % N, num);
            driver.update_solidified(num);
            assert_eq!(
                dp.latest_solidified_block_num().unwrap_or(0),
                1000,
                "solid must never move backward (java: newSolidNum < oldSolidNum guard)"
            );
        }
    }

    /// A final height above the last block, by rows of witnesses that no chain writes, is
    /// neither stored nor told to those who follow the events.
    #[test]
    fn solid_is_never_above_the_last_block() {
        let state = mem_state();
        seed_witnesses(&state, 1);
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        dp.save_latest_solidified_block_num(3);
        set_witness_latest(&state, 0, 6);
        let driver = driver_with(state, mem());
        driver.update_solidified(5);
        assert_eq!(dp.latest_solidified_block_num(), Some(3));
        driver.update_solidified(6);
        assert_eq!(dp.latest_solidified_block_num(), Some(6));
    }

    #[test]
    fn solid_unchanged_without_an_active_witness_list() {
        // No active list seeded → java would throw on the empty get(position);
        // we leave the pointer untouched rather than guess (pre-genesis).
        let state = mem_state();
        let driver = driver_with(state.clone(), mem());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

        driver.update_solidified(1);
        assert_eq!(dp.latest_solidified_block_num(), None);
    }

    #[test]
    fn seed_from_disk_recovers_a_stuck_node() {
        // A node synced by a binary that never advanced solidity has a full
        // chain on disk and durable per-witness latest-block numbers, but a
        // frozen solid pointer. Startup must recompute solid from the witness
        // store, or the head-promotion gate rejects the next block forever
        // (apply gated on solid, solid advanced only by apply).
        const N: usize = 27;
        let state = mem_state();
        seed_witnesses(&state, N);
        let blocks_be = mem();
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

        // Persisted per-witness latest = clean rotation up to head=40.
        let head = 40i64;
        for num in 1..=head {
            set_witness_latest(&state, ((num - 1) as usize) % N, num);
        }
        dp.save_latest_block_header_number(head);
        // Stuck state: solid never advanced.
        dp.save_latest_solidified_block_num(0);

        // Startup seeding (what `run()` calls before the peer loop).
        let mut driver = driver_with(state.clone(), blocks_be);
        driver.seed_solidified_from_disk();

        let pos = solid_position(N); // 8
        let expected = head - (N as i64 - 1 - pos as i64); // head - 18
        assert_eq!(
            dp.latest_solidified_block_num().unwrap_or(0),
            expected,
            "seed must advance solid to java's sorted[{pos}] = head-18, unjamming the gate"
        );
    }

    #[test]
    fn reconcile_prunes_blocks_ahead_of_executed_head() {
        // A persist-before-gate orphan (block on disk, never executed)
        // leads the executed head and gets skipped on re-sync. Startup
        // reconciliation must drop it so it's re-fetched.
        const N: usize = 27;
        let state = mem_state();
        let blocks_be = mem();
        let bi = BlockIndexStore::new(state.block_index.clone().unwrap());
        let bs = BlockStore::new(blocks_be.clone());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

        // Executed head = 100, but blocks 101..=103 are persisted orphans.
        let head = 100i64;
        let mut orphans = vec![];
        for num in 1..=103i64 {
            let w = witness(((num - 1) as usize) % N);
            let block = block_by(num, &w);
            let id = block_id_from_block(&block).unwrap();
            bs.put(&id, &block).unwrap();
            bi.put(&id).unwrap();
            if num > head {
                orphans.push((num, id));
            }
        }
        dp.save_latest_block_header_number(head);
        dp.save_latest_block_header_hash(bi.get(head).unwrap().as_bytes());
        assert!(bi.get(101).is_ok() && bi.get(103).is_ok());

        let mut driver = driver_with(state.clone(), blocks_be);
        driver.reconcile_stores_to_head();

        // Orphans gone from both stores; head + in-window entries intact.
        for (num, id) in orphans {
            assert!(bi.get(num).is_err(), "index orphan {num} pruned");
            assert!(bs.get(&id).is_err(), "block-bytes orphan {num} pruned");
        }
        assert!(bi.get(head).is_ok(), "head index entry must remain");
        assert_eq!(
            dp.latest_block_header_number(),
            Some(head),
            "the head pointer must be left untouched"
        );
    }

    #[test]
    fn chain_summary_anchors_at_lowest_block_and_halves_to_head() {
        // Ports java-tron's SyncService.getBlockChainSummary: the locator is
        // ascending, ends at our head, and its FIRST id is our LOWEST stored
        // block (java-tron's syncBeginNumber) — the deepest, most-certainly-
        // canonical anchor, which the peer validates via
        // containBlockInMainChain(blockIds.get(0)). The gap halves toward head.
        let state = mem_state();
        let blocks_be = mem();
        let bi = BlockIndexStore::new(state.block_index.clone().unwrap());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

        // Snapshot-like base: a chain that starts well above genesis.
        let base = 83_278_566i64;
        let head = base + 65_535;
        for num in base..=head {
            let block = block_by(num, &witness((num as usize) % 27));
            bi.put(&block_id_from_block(&block).unwrap()).unwrap();
        }
        dp.save_latest_block_header_number(head);

        let driver = driver_with(state.clone(), blocks_be);
        let summary = driver.build_chain_summary().unwrap();

        let nums: Vec<i64> = summary.iter().map(|id| id.num() as i64).collect();
        assert!(nums.len() > 2, "locator should have several anchors: {nums:?}");
        assert!(nums.windows(2).all(|w| w[0] < w[1]), "ascending: {nums:?}");
        assert_eq!(*nums.last().unwrap(), head, "last id is our head");
        // The anchor is our true lowest block, NOT an arbitrary head-2^k point.
        assert_eq!(
            *nums.first().unwrap(),
            base,
            "first id must be the lowest stored block: {nums:?}"
        );
        // Dense near head: the final gap is a single block.
        assert_eq!(nums[nums.len() - 2], head - 1, "tail must be dense: {nums:?}");
        // Every id resolves to the matching block_index entry.
        for id in &summary {
            assert_eq!(bi.get(id.num() as i64).unwrap(), *id);
        }
    }

    /// Build a peer locator (`block_inventory::BlockId` list) from the
    /// canonical ids at the given numbers, mimicking what a peer sends in a
    /// `SyncBlockChain`.
    fn locator_of(
        ids_by_num: &std::collections::HashMap<i64, BlockId>,
        nums: &[i64],
    ) -> Vec<tron_proto::block_inventory::BlockId> {
        nums.iter()
            .map(|&n| tron_proto::block_inventory::BlockId {
                hash: ids_by_num[&n].as_bytes().to_vec(),
                number: n,
            })
            .collect()
    }

    /// Index a `head`-long chain into `state`, set the head pointer, and
    /// return the driver plus the num→id map for building locators.
    fn driver_with_chain(
        head: i64,
    ) -> (SyncDriver, std::collections::HashMap<i64, BlockId>) {
        let state = mem_state();
        let blocks_be = mem();
        let bi = BlockIndexStore::new(state.block_index.clone().unwrap());
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        let mut ids_by_num = std::collections::HashMap::new();
        for num in 1..=head {
            let block = block_by(num, &witness((num as usize) % 27));
            let id = block_id_from_block(&block).unwrap();
            bi.put(&id).unwrap();
            ids_by_num.insert(num, id);
        }
        dp.save_latest_block_header_number(head);
        (driver_with(state, blocks_be), ids_by_num)
    }

    #[test]
    fn serve_sync_block_chain_serves_from_shared_block_to_head() {
        // A peer 200 blocks behind sends its locator (tops out at 300). We
        // must reply with our ids from the shared block 300 onward — the
        // shared block first so it can verify the link — contiguous to head.
        let head = 500i64;
        let (driver, ids) = driver_with_chain(head);
        let locator = locator_of(&ids, &[300, 299, 297, 293, 285, 269, 237, 173, 45, 1]);

        let (served, remain) = driver.serve_sync_block_chain(&locator).unwrap();

        assert_eq!(served.first().unwrap().num() as i64, 300, "shared block first");
        assert_eq!(served.last().unwrap().num() as i64, head, "served up to head");
        assert_eq!(served.len(), (head - 300 + 1) as usize);
        assert!(
            served.windows(2).all(|w| w[1].num() == w[0].num() + 1),
            "contiguous run"
        );
        assert_eq!(remain, 0, "nothing beyond our head");
    }

    /// A block being applied is in the index before the head moves to it.
    /// A peer's locator naming that block (its producer's poll right after
    /// producing it) is served from the highest shared block at or below
    /// our head — not answered with nothing, which the inbound server
    /// reads as "no common block" and disconnects.
    #[test]
    fn serve_sync_block_chain_ignores_a_block_indexed_ahead_of_the_head() {
        let head = 3131i64;
        let (mut driver, ids) = driver_with_chain(head + 1);
        // The head as the store has it while block head+1 is applied.
        DynamicPropertiesStore::new(driver.state.dyn_props.clone()).save_latest_block_header_number(head);
        // The producer's summary at head+1: ..., head-1, head+1.
        let locator = locator_of(&ids, &[1, 1567, 2350, 2742, 2938, 3036, 3085, 3109, 3121, 3127, 3130, head + 1]);
        let (served, remain) = driver.serve_sync_block_chain(&locator).unwrap();
        assert_eq!(served.first().map(|id| id.num() as i64), Some(3130), "shared block at or below our head");
        assert_eq!(served.last().map(|id| id.num() as i64), Some(head), "served up to our head, not past it");
        assert_eq!(served.len(), 2);
        assert_eq!(remain, 0);
        // Sparse: the block being applied and one deep match only — served
        // from that match, one batch, the rest counted up to our head.
        let (served, remain) = driver.serve_sync_block_chain(&locator_of(&ids, &[1, head + 1])).unwrap();
        assert_eq!(served.first().map(|id| id.num() as i64), Some(1));
        assert_eq!(served.last().map(|id| id.num() as i64), Some(2001));
        assert!(served.windows(2).all(|w| w[1].num() == w[0].num() + 1), "contiguous run");
        assert_eq!(remain, head - 2001);
        // That block alone shares nothing we may serve from.
        let (served, remain) = driver.serve_sync_block_chain(&locator_of(&ids, &[head + 1])).unwrap();
        assert!(served.is_empty());
        assert_eq!(remain, 0);
        // Once the head moved to it, it is the shared block again.
        DynamicPropertiesStore::new(driver.state.dyn_props.clone()).save_latest_block_header_number(head + 1);
        let (served, remain) = driver.serve_sync_block_chain(&locator_of(&ids, &[head + 1])).unwrap();
        assert_eq!(served, vec![ids[&(head + 1)]]);
        assert_eq!(remain, 0);
        let (served, remain) = driver.serve_sync_block_chain(&locator).unwrap();
        assert_eq!(served.first().map(|id| id.num() as i64), Some(head + 1));
        assert_eq!(served.len(), 1);
        assert_eq!(remain, 0);
        // The driver has read that head. Then it goes down, the name of the block above stays, and the height
        // cannot be read: there is no answer, for the one by the height read before would serve that block.
        assert_eq!(driver.head_number(), head + 1);
        let settings = driver.state.dyn_props.clone();
        DynamicPropertiesStore::new(settings.clone()).save_latest_block_header_number(head);
        driver.state.dyn_props = Arc::new(NoHeight(settings.clone()));
        assert_eq!(driver.head_number(), head + 1, "for the log");
        assert!(driver.serve_sync_block_chain(&locator).is_err());
        assert!(driver.serve_sync_block_chain(&locator_of(&ids, &[head + 1])).is_err());
        driver.state.dyn_props = settings;
        let (served, _) = driver.serve_sync_block_chain(&locator).unwrap();
        assert_eq!(served.iter().map(|id| id.num() as i64).collect::<Vec<_>>(), [head - 1, head]);
    }

    /// Settings whose height of the last block cannot be read.
    struct NoHeight(Arc<dyn KvBackend>);
    impl KvBackend for NoHeight {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            match key == tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER {
                true => Err(tron_chainbase::KvError::Backend("a bad sector".into())),
                false => self.0.get(key),
            }
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
    }

    #[test]
    fn serve_sync_block_chain_caps_batch_and_reports_remain() {
        // From a deep common ancestor we send at most SYNC_FETCH_BATCH_NUM
        // (2000) ids and report the rest via remain_num so the peer keeps
        // asking.
        let head = 5000i64;
        let (driver, ids) = driver_with_chain(head);
        let locator = locator_of(&ids, &[1000, 999, 997, 993, 1]);

        let (served, remain) = driver.serve_sync_block_chain(&locator).unwrap();

        // 1000..=3000 inclusive = 2001 ids (shared block + 2000-block batch).
        assert_eq!(served.first().unwrap().num() as i64, 1000);
        assert_eq!(served.last().unwrap().num() as i64, 3000);
        assert_eq!(served.len(), 2001);
        assert_eq!(remain, head - 3000, "remaining blocks beyond the batch");
    }

    #[test]
    fn serve_sync_block_chain_empty_when_no_shared_block() {
        // A locator whose ids don't match our chain (wrong hashes / a fork we
        // don't have) yields an empty reply — a valid "nothing for you" that
        // still keeps the peer from timing out.
        let head = 100i64;
        let (driver, _ids) = driver_with_chain(head);
        // Numbers we have, but bogus hashes → no match.
        let bogus: Vec<tron_proto::block_inventory::BlockId> = [50i64, 25, 1]
            .iter()
            .map(|&n| tron_proto::block_inventory::BlockId {
                hash: vec![0xab; 32],
                number: n,
            })
            .collect();

        let (served, remain) = driver.serve_sync_block_chain(&bogus).unwrap();

        assert!(served.is_empty(), "no shared block → empty reply");
        assert_eq!(remain, 0);
    }

    #[test]
    fn serve_sync_block_chain_handles_peer_ahead_of_us() {
        // A peer ahead of us sends a locator with blocks above our head plus
        // some we share. The common ancestor is our head (highest shared), so
        // we serve just [head] with remain 0 — telling it we have nothing new.
        let head = 300i64;
        let (driver, ids) = driver_with_chain(head);
        // Locator: phantom future blocks (we don't have them) + our head + deep.
        let mut locator = vec![
            tron_proto::block_inventory::BlockId { hash: vec![0x11; 32], number: 305 },
            tron_proto::block_inventory::BlockId { hash: vec![0x22; 32], number: 303 },
        ];
        locator.extend(locator_of(&ids, &[300, 296, 288, 1]));

        let (served, remain) = driver.serve_sync_block_chain(&locator).unwrap();

        assert_eq!(served.len(), 1, "only the shared head");
        assert_eq!(served[0].num() as i64, head);
        assert_eq!(remain, 0);
    }
}

#[cfg(test)]
mod peer_failure_log_tests {
    use super::is_expected_peer_failure;

    #[test]
    fn disconnect_codes_decode_to_readable_names() {
        // The two enums the two disconnect paths use. "reason code 4" means
        // different things in each, so the name is logged.
        assert_eq!(
            tron_proto::ReasonCode::try_from(4).unwrap().as_str_name(),
            "TOO_MANY_PEERS",
            "app-layer P2pDisconnect code 4 = peer is full"
        );
        assert_eq!(
            tron_proto::ReasonCode::try_from(2).unwrap().as_str_name(),
            "BAD_PROTOCOL"
        );
        assert_eq!(
            tron_proto::libp2p::DisconnectReasonCode::try_from(4)
                .unwrap()
                .as_str_name(),
            "DIFFERENT_VERSION",
            "libp2p-layer code 4 = version mismatch (a DIFFERENT enum)"
        );
    }

    #[test]
    fn forked_disconnect_decodes_and_matches_the_handler() {
        // Reason 22 (app-layer) must decode to "FORKED" so the disconnect
        // string the run loop builds contains "(FORKED)" — which is exactly
        // what the FORKED branch matches on (fixed cooldown + demote-on-repeat,
        // NOT the escalating per-peer backoff). If the proto name or the format
        // drifts, the gentle handling silently regresses to escalation.
        assert_eq!(
            tron_proto::ReasonCode::try_from(22).unwrap().as_str_name(),
            "FORKED"
        );
        let formatted = format!(
            "peer app-disconnected code={} ({})",
            22,
            tron_proto::ReasonCode::try_from(22).unwrap().as_str_name()
        );
        assert!(formatted.contains("(FORKED)"), "matcher would miss: {formatted}");
        // We match "(FORKED)", not the substring "code=22", precisely so a
        // 3-digit code (220..229) can't false-trip the FORKED handling.
        assert!(
            !"peer app-disconnected code=220 (SOMETHING_ELSE)".contains("(FORKED)")
        );
    }

    #[test]
    fn only_an_unreachable_configured_peer_is_redialed_at_the_fixed_interval() {
        // A configured peer that is not listening: fixed interval.
        assert!(crate::sync::is_configured_peer_unreachable(
            true,
            "dial: Connection refused (os error 111)"
        ));
        // A discovered peer keeps the growing backoff.
        assert!(!crate::sync::is_configured_peer_unreachable(
            false,
            "dial: Connection refused (os error 111)"
        ));
        // A configured peer that answered and turned us away keeps it too:
        // there the other side does count our attempts.
        for r in [
            "peer app-disconnected code=4 (TOO_MANY_PEERS)",
            "peer app-disconnected code=2 (BAD_PROTOCOL)",
            "handshake: connection closed before peer Hello arrived",
        ] {
            assert!(!crate::sync::is_configured_peer_unreachable(true, r), "{r}");
        }
    }

    /// A follower of one configured node that has cut the blocks it needs never
    /// gets on: the operator is told, once and not at every dial.
    #[test]
    fn a_configured_peer_without_the_needed_blocks_is_told_of_once() {
        use super::history_gap_to_tell;
        let refused_by = |who: &str| format!("{who} (LIGHT_NODE_SYNC_FAIL)");
        let mut told = std::collections::HashSet::new();
        assert!(history_gap_to_tell(&mut told, true, "a", &refused_by("refused after its hello")));
        assert!(!history_gap_to_tell(&mut told, true, "a", &refused_by("refused after its hello")));
        assert!(history_gap_to_tell(&mut told, true, "b", &refused_by("peer app-disconnected code=20")));
        assert!(!history_gap_to_tell(&mut told, true, "c", "dial: Connection refused (os error 111)"));
        // Among discovered peers there is another one to turn to.
        assert!(!history_gap_to_tell(&mut told, false, "d", &refused_by("refused after its hello")));
    }

    #[test]
    fn expected_churn_is_quiet_real_rejections_are_loud() {
        // Unreachable / full / deduped peers → expected churn (debug).
        for r in [
            "dial: Connection refused (os error 111)",
            "dial: No route to host (os error 113)",
            "dial: Connection timed out (os error 110)",
            "peer app-disconnected code=4 (TOO_MANY_PEERS)",
            "peer app-disconnected code=5 (DUPLICATE_PEER)",
            "handshake: connection closed before peer Hello arrived",
        ] {
            assert!(is_expected_peer_failure(r), "should be quiet: {r}");
        }
        // Protocol/version/message rejections → real signal (warn): these are
        // the ones that mean "we're doing something peers don't like".
        for r in [
            "peer app-disconnected code=2 (BAD_PROTOCOL)",
            "peer app-disconnected code=24 (INCOMPATIBLE_VERSION)",
            "peer libp2p-disconnected code=11 (BAD_MESSAGE)",
            "libp2p_handshake: frame error: unknown message type byte: 0x54",
        ] {
            assert!(!is_expected_peer_failure(r), "should be loud: {r}");
        }
    }
}

#[cfg(test)]
mod leadership_tests {
    //! Single-active-syncer coordination (`SyncLeadership`): exactly one
    //! driver leads at a time; a standby takes over only after the leader
    //! stalls past the threshold or releases.
    use super::{resume_needs_fresh_context, SyncLeadership};
    use std::time::Duration;

    const STALE: Duration = Duration::from_millis(40);

    fn id(num: u64, tag: u8) -> [u8; 32] {
        let mut raw = [tag; 32];
        raw[..8].copy_from_slice(&num.to_be_bytes());
        raw
    }

    /// One head+1 fetch for the whole node: the first connection to hear of
    /// the block takes it, the others are told to stay quiet until it
    /// arrives or its budget (half the fetch timeout) runs out.
    #[test]
    fn the_next_block_is_fetched_by_one_connection_at_a_time() {
        use crate::fetch_block::FetchDecision::*;
        let l = SyncLeadership::new();
        let t = Duration::from_millis(200);
        assert_eq!(l.claim_tip(11, id(11, 1), 10, "p#1", t), Dispatch);
        assert_eq!(l.claim_tip(11, id(11, 1), 10, "b#2", t), Defer, "held by p#1");
        assert_eq!(l.claim_tip(12, id(12, 1), 10, "b#2", t), NotNextBlock);
        l.complete_tip(&id(11, 9));
        assert_eq!(l.claim_tip(11, id(11, 1), 10, "b#2", t), Defer, "another id frees nothing");
        l.complete_tip(&id(11, 1));
        assert_eq!(l.claim_tip(12, id(12, 1), 11, "b#2", t), Dispatch, "arrival frees the slot");
        std::thread::sleep(Duration::from_millis(120));
        assert_eq!(l.claim_tip(12, id(12, 1), 11, "p#1", t), Dispatch, "budget ran out");
    }

    #[test]
    fn first_deliveries_count_in_a_row_per_peer() {
        let l = SyncLeadership::new();
        assert_eq!(l.note_first_delivery("p"), 1);
        assert_eq!(l.note_first_delivery("p"), 2);
        assert_eq!(l.note_first_delivery("b"), 1, "another peer breaks the run");
        assert_eq!(l.note_first_delivery("p"), 1);
        assert_eq!(l.note_first_delivery("p"), 2);
        assert_eq!(l.note_first_delivery("p"), 3);
    }

    #[test]
    fn a_block_source_is_remembered_for_recent_blocks_only() {
        let l = SyncLeadership::new();
        l.note_tip_source(id(1, 1), "p");
        assert_eq!(l.tip_source(&id(1, 1)).as_deref(), Some("p"));
        assert_eq!(l.tip_source(&id(1, 2)), None);
        for n in 2..=(super::TIP_SOURCES_KEPT as u64 + 1) {
            l.note_tip_source(id(n, 1), "b");
        }
        assert_eq!(l.tip_source(&id(1, 1)), None, "oldest forgotten");
        assert_eq!(l.tip_source(&id(2, 1)).as_deref(), Some("b"));
    }

    #[test]
    fn first_claimant_leads_and_blocks_others() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true), "first claimant wins the slot");
        assert!(l.claim_or_check("A", STALE, true), "incumbent retains");
        assert!(!l.claim_or_check("B", STALE, true), "challenger blocked while leader fresh");
    }

    #[test]
    fn progress_keeps_a_standby_from_preempting() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true));
        // Sleep past STALE but keep noting progress — A must keep the slot.
        for _ in 0..3 {
            std::thread::sleep(STALE / 2);
            l.note_progress("A");
            assert!(!l.claim_or_check("B", STALE, true), "fresh progress blocks preemption");
        }
        assert!(l.claim_or_check("A", STALE, true), "A still leads");
    }

    #[test]
    fn standby_takes_over_after_leader_stalls() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true));
        std::thread::sleep(STALE + Duration::from_millis(10));
        // A made no progress for > STALE → B preempts.
        assert!(l.claim_or_check("B", STALE, true), "B steals a stalled leader");
        assert!(!l.claim_or_check("A", STALE, true), "A is now the standby");
    }

    #[test]
    fn release_frees_the_slot_immediately() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true));
        l.release("A");
        // No need to wait out STALE — the slot is free.
        assert!(l.claim_or_check("B", STALE, true), "B leads right after A releases");
        // A releasing again (it no longer holds the slot) is a harmless no-op.
        l.release("A");
        assert!(l.claim_or_check("B", STALE, true), "B still leads");
    }

    #[test]
    fn note_progress_by_non_leader_is_a_noop() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true));
        // B isn't the leader; its (bogus) progress must not refresh A's timer.
        std::thread::sleep(STALE / 2);
        l.note_progress("B");
        std::thread::sleep(STALE / 2 + Duration::from_millis(10));
        assert!(l.claim_or_check("B", STALE, true), "A's timer was untouched, so B preempts");
    }

    /// Going back to its own sync is told to the drivers once, and the leader
    /// starts afresh only when the node is well below the tip (seen on
    /// mainnet: 9 400 blocks below, standing for 2.5 minutes until the
    /// watchdog reset it); at the tip the next block simply continues.
    #[test]
    fn return_to_own_sync_is_taken_once_and_resets_only_far_below_the_tip() {
        let l = SyncLeadership::new();
        assert!(!l.take_own_sync_resumes());
        l.note_own_sync_resumes();
        assert!(l.take_own_sync_resumes());
        assert!(!l.take_own_sync_resumes());

        assert!(resume_needs_fresh_context(88_773_289, 88_782_700));
        assert!(resume_needs_fresh_context(100, 121));
        assert!(!resume_needs_fresh_context(100, 120));
        assert!(!resume_needs_fresh_context(88_786_039, 88_786_041));
        // A tip estimate that was never raised is not "far below".
        assert!(!resume_needs_fresh_context(100, 0));
    }

    /// The fleet-wide head-idle clock ignores leadership churn: a standby
    /// that takes over a stalled slot inherits the chain's idle time instead
    /// of starting a fresh window, and only a rising head restarts it.
    #[test]
    fn head_idle_survives_leadership_handoffs() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true));
        l.note_head(100);
        std::thread::sleep(STALE + Duration::from_millis(10));
        let before = l.head_idle();
        assert!(before >= STALE, "idle clock runs while the head sits still");
        // A stalled past STALE, B takes the slot — the idle clock keeps counting.
        assert!(l.claim_or_check("B", STALE, true));
        assert!(l.head_idle() >= before, "a handoff must not restart the idle clock");
        // A stale or equal head report is not an advance.
        l.note_head(100);
        l.note_head(99);
        assert!(l.head_idle() >= before, "non-rising heads leave the clock alone");
        // Only a rising head restarts it.
        l.note_head(101);
        assert!(l.head_idle() < STALE, "a rising head restarts the idle clock");
    }

    /// A hard reset restarts the idle clock so the next leader gets a full
    /// window before the watchdog may fire again, instead of every successive
    /// leader resetting on the same stale reading.
    #[test]
    fn hard_reset_restarts_the_idle_clock() {
        let l = SyncLeadership::new();
        l.note_head(100);
        std::thread::sleep(STALE + Duration::from_millis(10));
        assert!(l.head_idle() >= STALE);
        l.note_reset();
        assert!(l.head_idle() < STALE, "a reset grants the next leader a fresh window");
        // Still no head advance: the clock keeps running from the reset.
        std::thread::sleep(STALE + Duration::from_millis(10));
        assert!(l.head_idle() >= STALE, "the grace is one window, not immunity");
    }

    /// The leader applying a block refreshes the fleet-wide idle clock even
    /// though it never reaches the loop iteration that reports the head, so a
    /// slow but live drain is not mistaken for a wedge by a standby.
    #[test]
    fn leader_progress_refreshes_the_idle_clock() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("A", STALE, true));
        l.note_head(100);
        std::thread::sleep(STALE + Duration::from_millis(10));
        assert!(l.head_idle() >= STALE);
        l.note_progress("A");
        assert!(l.head_idle() < STALE, "an applied block is a head advance");
        // A non-leader's bogus progress touches neither clock.
        std::thread::sleep(STALE + Duration::from_millis(10));
        l.note_progress("B");
        assert!(l.head_idle() >= STALE, "only the leader's progress counts");
    }

    #[test]
    fn ineligible_peer_cannot_take_the_slot() {
        let l = SyncLeadership::new();
        // A free slot is NOT handed to an ineligible (dramatically-behind)
        // peer — that's the fresh-node-at-head-0 case.
        assert!(!l.claim_or_check("fresh", STALE, false), "ineligible can't claim free slot");
        // An eligible peer takes it.
        assert!(l.claim_or_check("good", STALE, true));
        // Even after the leader goes stale, an ineligible challenger still
        // can't preempt it.
        std::thread::sleep(STALE + Duration::from_millis(10));
        assert!(!l.claim_or_check("fresh", STALE, false), "ineligible can't preempt a stalled leader");
        // The stalled leader still nominally holds it until an *eligible*
        // peer takes over.
        assert!(l.claim_or_check("good", STALE, false), "incumbent retains regardless of eligibility");
    }

    // ── Currency-based tip preemption (`try_preempt` / `observe_network_tip`) ──

    const COOL: Duration = Duration::from_millis(40);

    #[test]
    fn current_peer_preempts_a_lagging_leader_after_cooldown() {
        let l = SyncLeadership::new();
        assert!(l.claim_or_check("slow", STALE, true), "slow leader takes the free slot");
        // Right after the claim the cooldown blocks preemption — a freshly
        // promoted leader gets a grace window to prove it can keep up.
        assert!(!l.try_preempt("fast", COOL), "cooldown blocks an immediate preempt");
        assert!(l.claim_or_check("slow", STALE, false), "slow still leads inside the cooldown");
        // After the cooldown a current challenger steals the slot even though
        // the incumbent isn't fully stalled (it's just following the tip late).
        std::thread::sleep(COOL + Duration::from_millis(10));
        assert!(l.try_preempt("fast", COOL), "current peer preempts the lagging leader");
        assert!(!l.claim_or_check("slow", STALE, false), "slow is now the standby");
    }

    #[test]
    fn try_preempt_leaves_a_free_slot_to_the_eligibility_gated_path() {
        let l = SyncLeadership::new();
        // A free slot must NOT be grabbed by `try_preempt` (which skips the
        // eligibility gate) — it's left to `claim_or_check`.
        assert!(!l.try_preempt("fast", Duration::ZERO), "free slot is not preempted");
        assert!(l.claim_or_check("fast", STALE, true), "eligibility-gated claim takes the free slot");
        // The incumbent calling `try_preempt` is a harmless no-op retain.
        assert!(l.try_preempt("fast", Duration::ZERO), "incumbent retains via try_preempt");
    }

    #[test]
    fn observe_network_tip_is_monotonic() {
        let l = SyncLeadership::new();
        assert_eq!(l.network_tip(), 0);
        l.observe_network_tip(100);
        assert_eq!(l.network_tip(), 100);
        l.observe_network_tip(90); // lower → ignored
        assert_eq!(l.network_tip(), 100);
        l.observe_network_tip(105);
        assert_eq!(l.network_tip(), 105);
        l.observe_network_tip(0); // non-positive → ignored
        assert_eq!(l.network_tip(), 105);
    }
}

#[cfg(test)]
mod pipelined_apply_tests {
    //! Driver-level wiring of `vm.pipelined_apply`: with the pipeline
    //! window open, `accept_block` must (a) read the executed head and
    //! block-signer state through the pipeline VIEW — otherwise a chain
    //! extension whose parent commit is still in flight would be
    //! misclassified as a fork — and (b) end the batch with base state
    //! byte-identical to the classic synchronous path.

    use super::*;
    use hex_literal::hex;
    use tron_chainbase::{MemBackend, WitnessStore};
    use tron_crypto::address::Address;
    use tron_proto::BlockHeader;
    use tron_types::sign_block;

    mod cut_change;

    const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
    const ALICE_PRIV: [u8; 32] =
        hex!("1234567890123456789012345678901234567890123456789012345678901234");

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(MemBackend::new())
    }

    fn mem_state() -> StateBackends {
        StateBackends {
            accounts: mem(),
            witnesses: mem(),
            votes: mem(),
            delegation: mem(),
            delegated_resources: mem(),
            delegated_resource_account_index: None,
            dyn_props: mem(),
            proposals: mem(),
            name_index: mem(),
            id_index: mem(),
            asset_v1: mem(),
            asset_v2: mem(),
            contracts: mem(),
            abi: mem(),
            exchange_v1: mem(),
            exchange_v2: mem(),
            market_orders: mem(),
            market_account: mem(),
            nullifiers: mem(),
            merkle_trees: None,
            code: Some(mem()),
            storage_row: Some(mem()),
            contract_state: Some(mem()),
            chain: None,
            block_index: Some(mem()),
            witness_schedule: Some(mem()),
            reward_vi: None,
            account_asset: None,
        }
    }

    fn driver_with(state: StateBackends, blocks_be: Arc<dyn KvBackend>) -> SyncDriver {
        let cfg = SyncConfig {
            peers: vec![],
            max_blocks: None,
            tail_interval: Duration::from_millis(1),
            initial_backoff: Duration::from_millis(1),
            blocks_backend: blocks_be,
            progress_log_interval: 0,
            advertise_port: 18_888,
            tip_test: false,
            p2p_rate_limits: Default::default(),
            fetch_block_timeout: Duration::from_millis(200),
            fetch_inflight_per_peer: 64,
            peer_is_fast_forward: false,
            follow_tip: false,
        };
        SyncDriver::new(state, cfg)
    }

    fn signed_block(num: i64, parent_hash: [u8; 32]) -> Block {
        signed_by(&ALICE, &ALICE_PRIV, num, parent_hash)
    }

    fn signed_by(witness: &[u8; 21], key: &[u8; 32], num: i64, parent_hash: [u8; 32]) -> Block {
        let mut block = Block {
            transactions: Vec::new(),
            block_header: Some(BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw {
                    timestamp: 1_700_000_000_000 + num * 3000,
                    tx_trie_root: tron_types::calc_tx_trie_root(&[])
                        .map(|h| h.to_vec())
                        .unwrap_or_default(),
                    parent_hash: parent_hash.to_vec(),
                    number: num,
                    witness_id: 0,
                    witness_address: witness.to_vec(),
                    version: 28,
                    account_state_root: Vec::new(),
                    ..Default::default()
                }),
                witness_signature: Vec::new(),
                pq_auth_sig: None,
            }),
        };
        sign_block(&mut block, key).expect("sign");
        block
    }

    fn tmp_checkpoint_root(tag: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "tron-sync-pipeline-{tag}-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    /// Accept `n` chained signed blocks; returns the final head id.
    fn accept_chain(driver: &mut SyncDriver, n: i64) -> BlockId {
        let mut parent = [0u8; 32];
        let mut last = None;
        for num in 1..=n {
            let block = signed_block(num, parent);
            let outcome = driver.accept_block(&block, last);
            let AcceptOutcome::Accepted(id) = outcome else {
                panic!("block {num} not accepted: {outcome:?}");
            };
            parent = *id.as_bytes();
            last = Some(id);
        }
        last.unwrap()
    }

    /// With the pipeline open, a chain extension must be accepted even
    /// though the parent block's commit may still be in flight — the
    /// executed-head read goes through the pipeline view. The batch
    /// flush then leaves base state identical to the classic path.
    #[test]
    fn pipelined_accept_extends_chain_and_matches_classic_state() {
        // Classic reference driver (undo + checkpoint, no pipeline).
        let state_ref = mem_state();
        let root_ref = tmp_checkpoint_root("classic");
        let mut classic = driver_with(state_ref.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root_ref));
        accept_chain(&mut classic, 4);

        // Pipelined driver, window held open across the whole chain.
        let state_pip = mem_state();
        let root_pip = tmp_checkpoint_root("pipelined");
        let mut pipelined = driver_with(state_pip.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root_pip))
            .with_pipelined_apply();
        pipelined.open_pipeline();
        assert!(pipelined.pipeline_open, "pipeline must open on the undo+checkpoint path");
        let head = accept_chain(&mut pipelined, 4);

        // Mid-batch: the VIEW must already be at the head…
        let dp_view = DynamicPropertiesStore::new(pipelined.exec_state_view().dyn_props.clone());
        assert_eq!(dp_view.latest_block_header_number().unwrap(), 4);

        // …and after the batch flush, base agrees byte-for-byte.
        pipelined.close_pipeline();
        assert!(pipelined.pipeline.is_some(), "flush must not tear the pipeline down on success");
        let dp_base = DynamicPropertiesStore::new(state_pip.dyn_props.clone());
        assert_eq!(dp_base.latest_block_header_number().unwrap(), 4);
        assert_eq!(
            dp_base.latest_block_header_hash().unwrap().map(BlockId::from_raw),
            Some(head)
        );
        assert_eq!(
            state_ref.dyn_props.scan_all().unwrap(),
            state_pip.dyn_props.scan_all().unwrap(),
            "pipelined dyn_props must match the classic path"
        );
        assert_eq!(
            state_ref.accounts.scan_all().unwrap(),
            state_pip.accounts.scan_all().unwrap(),
            "pipelined accounts must match the classic path"
        );
        assert_eq!(
            state_ref.witnesses.scan_all().unwrap(),
            state_pip.witnesses.scan_all().unwrap(),
            "pipelined witnesses must match the classic path"
        );

        let _ = std::fs::remove_dir_all(&root_ref);
        let _ = std::fs::remove_dir_all(&root_pip);
    }

    /// The final height goes on with every block that is committed, while the next one is executed
    /// upon what is not in the stores yet. With one witness each block is final at once.
    #[test]
    fn the_final_height_goes_on_through_a_full_pipeline() {
        let state = mem_state();
        let witness = Address::from_raw(ALICE);
        WitnessScheduleStore::new(state.witness_schedule.clone().unwrap()).save_active(&[witness]).unwrap();
        let row = tron_proto::Witness { address: ALICE.to_vec(), ..Default::default() };
        WitnessStore::new(state.witnesses.clone()).put(&witness, &row).unwrap();
        let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
        settings.save_latest_solidified_block_num(0);
        let root = tmp_checkpoint_root("final-height");
        let mut driver = driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root))
            .with_pipelined_apply();
        let (mut parent, mut num) = ([0; 32], 0);
        for _ in 0..3 {
            driver.open_pipeline();
            for of_batch in 0..12 {
                num += 1;
                let block = signed_block(num, parent);
                parent = *block_id_from_block(&block).unwrap().as_bytes();
                assert!(matches!(driver.accept_block(&block, None), AcceptOutcome::Accepted(_)));
                assert!(driver.pipeline_open && driver.unpublished.is_some(), "block {num} is under way");
                assert_eq!(settings.latest_solidified_block_num(), Some(num - 1), "{of_batch} of its batch");
            }
            driver.close_pipeline();
            assert_eq!(settings.latest_solidified_block_num(), Some(num));
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The next block is executed while the one before is still being committed: what
    /// that one has is known by then.
    #[test]
    fn a_repeat_of_the_block_under_commit_is_refused() {
        let (index, blocks) = (mem(), mem());
        let chain = tron_chainbase::ChainTransactions::new(mem(), blocks.clone(), index.clone());
        let state = StateBackends { chain: Some(chain.clone()), block_index: Some(index), ..mem_state() };
        let root = tmp_checkpoint_root("repeat");
        let mut driver = driver_with(state.clone(), blocks)
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root))
            .with_pipelined_apply();
        let account = tron_proto::Account { address: ALICE.to_vec(), balance: 1_000_000_000, ..Default::default() };
        tron_chainbase::AccountStore::new(state.accounts.clone()).put(&Address::from_raw(ALICE), &account).unwrap();
        let transfer = tron_proto::TransferContract { owner_address: ALICE.to_vec(), to_address: [0x41; 21].to_vec(), amount: 1 };
        let contract = tron_proto::transaction::Contract {
            r#type: tron_proto::transaction::contract::ContractType::TransferContract as i32,
            parameter: Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.TransferContract".into(),
                value: prost::Message::encode_to_vec(&transfer),
            }),
            ..Default::default()
        };
        let raw = tron_proto::transaction::Raw { contract: vec![contract], expiration: 1_700_000_600_000, ..Default::default() };
        let mut tx = tron_proto::Transaction { raw_data: Some(raw), ..Default::default() };
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
        let id = tron_types::tx_id(&tx).unwrap();
        let with_tx = |num: i64, parent: &BlockId| {
            let mut block = signed_block(num, *parent.as_bytes());
            block.transactions.push(tx.clone());
            let raw = block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap();
            raw.tx_trie_root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
            sign_block(&mut block, &ALICE_PRIV).unwrap();
            block
        };
        driver.open_pipeline();
        let first = accept_chain(&mut driver, 1);
        let AcceptOutcome::Accepted(second) = driver.accept_block(&with_tx(2, &first), None) else { panic!("block 2") };
        assert!(driver.pipeline.as_ref().unwrap().is_pending());
        let outcome = driver.accept_block(&with_tx(3, &second), None);
        assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{outcome:?}");
        assert!(matches!(driver.accept_block(&signed_block(3, *second.as_bytes()), None), AcceptOutcome::Accepted(_)));
        driver.close_pipeline();
        let head = DynamicPropertiesStore::new(state.dyn_props.clone());
        assert_eq!((driver.head_number(), chain.has(&head, &[id])), (3, Ok(Some(id))));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The process ends when two blocks are entered, as a pipeline does, and not committed.
    /// The next start stands on the block before, or on genesis, and removes both. Then
    /// the same block is taken, and so is another one in its place.
    #[test]
    fn blocks_entered_and_not_committed_are_in_nobodys_way() {
        for (last, same) in [(0, true), (0, false), (2, true), (2, false)] {
            let about = format!("on block {last}, the same one: {same}");
            let (index, blocks) = (mem(), mem());
            let chain = tron_chainbase::ChainTransactions::new(mem(), blocks.clone(), index.clone());
            let state = StateBackends { chain: Some(chain.clone()), block_index: Some(index.clone()), ..mem_state() };
            let undo = tron_chainbase::BlockUndoStore::new(mem());
            let new_driver = || driver_with(state.clone(), blocks.clone()).with_undo_store(undo.clone());
            let before = match last {
                0 => {
                    let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
                    settings.save_latest_block_header_number(0);
                    settings.save_latest_block_header_hash(&[0; 32]);
                    BlockIndexStore::new(index.clone()).put(&BlockId::from_raw([0; 32])).unwrap();
                    BlockId::from_raw([0; 32])
                }
                last => accept_chain(&mut new_driver(), last),
            };
            let (mut parent, mut entered) = (before, Vec::new());
            for num in [last + 1, last + 2] {
                let block = signed_block(num, *parent.as_bytes());
                let id = block_id_from_block(&block).unwrap();
                BlockStore::new(blocks.clone()).put(&id, &block).unwrap();
                BlockIndexStore::new(index.clone()).put(&id).unwrap();
                chain.record(&id, &parent, 1_700_000_000_000 + num * 3000, &[[num as u8; 32]]).unwrap();
                parent = id;
                entered.push(block);
            }

            let head = DynamicPropertiesStore::new(state.dyn_props.clone());
            chain.complete(&head).unwrap();
            let mut driver = new_driver();
            let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
            let (_stop, stopped) = tokio::sync::broadcast::channel(1);
            runtime.block_on(driver.run(stopped));
            assert!(BlockStore::new(blocks.clone()).get(&parent).is_err(), "{about}: removed");
            let ids = [[last as u8 + 1; 32], [last as u8 + 2; 32]];
            assert_eq!(chain.has(&head, &ids), Ok(None), "{about}");

            let mut block = entered.remove(0);
            if !same {
                block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += 3000;
                sign_block(&mut block, &ALICE_PRIV).unwrap();
            }
            let outcome = driver.accept_block(&block, None);
            let AcceptOutcome::Accepted(id) = outcome else { panic!("{about}: {outcome:?}") };
            let mut next = signed_block(last + 2, *id.as_bytes());
            next.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += 3000;
            sign_block(&mut next, &ALICE_PRIV).unwrap();
            let outcome = driver.accept_block(&next, None);
            assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{about}: {outcome:?}");
            // Neither of these blocks has a transaction: the rows are of the ones left.
            assert_eq!(chain.has(&head, &ids), Ok(None), "{about}");
        }
    }

    /// A store that fails its writes when told to, and the reads of one row.
    struct Failing(MemBackend, std::sync::atomic::AtomicBool, std::sync::Mutex<Option<Vec<u8>>>);

    impl Failing {
        fn new() -> Arc<Self> {
            Arc::new(Self(MemBackend::new(), false.into(), Default::default()))
        }
        fn unreadable(&self, key: Option<&[u8]>) {
            *self.2.lock().unwrap() = key.map(<[u8]>::to_vec);
        }
        fn fail(&self, now: bool) {
            self.1.store(now, std::sync::atomic::Ordering::SeqCst);
        }
        fn write(&self) -> Result<(), tron_chainbase::KvError> {
            match self.1.load(std::sync::atomic::Ordering::SeqCst) {
                true => Err(tron_chainbase::KvError::Backend("a full disk".into())),
                false => Ok(()),
            }
        }
    }

    impl KvBackend for Failing {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            if self.2.lock().unwrap().as_deref() == Some(key) {
                return Err(tron_chainbase::KvError::Backend("a bad sector".into()));
            }
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.write()?;
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
        fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
            self.write()?;
            self.0.write_batch(ops)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
    }

    /// A store that cannot be put on disk either when it is to fail.
    struct Unsynced(Arc<Failing>);

    impl KvBackend for Unsynced {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
        fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
            self.0.write()
        }
    }

    /// Block 1 is old and keeps its checkpoint, block 2 is of just now and is to go to disk
    /// with all before it. Another store cannot be put on disk, or one of its own is not
    /// written. Both checkpoints stay, no other block is taken in the place of block 2, not
    /// in the next batch either, and the next start ends in block 2.
    #[test]
    fn a_commit_that_fails_when_the_node_comes_to_the_head_is_finished_at_the_start() {
        let bob_key = [7u8; 32];
        let public = tron_crypto::signature::public_key_from_private(&bob_key).unwrap();
        let bob = *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes();
        let id = |block: &Block| *block_id_from_block(block).unwrap().as_bytes();
        // Block 2 alone writes the row of its witness.
        let one = signed_block(1, [0; 32]);
        let mut two = signed_by(&bob, &bob_key, 2, id(&one));
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
        two.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp = now;
        sign_block(&mut two, &bob_key).unwrap();
        let other = signed_block(2, id(&one));
        let longer = signed_block(3, id(&other));

        let node = |tag: &str| {
            let (votes, props) = (Failing::new(), Failing::new());
            let state = StateBackends { votes: Arc::new(Unsynced(votes.clone())), dyn_props: props.clone(), ..mem_state() };
            for witness in [ALICE, bob] {
                let row = tron_proto::Witness { address: witness.to_vec(), ..Default::default() };
                WitnessStore::new(state.witnesses.clone()).put(&Address::from_raw(witness), &row).unwrap();
            }
            let (blocks, undo) = (mem(), tron_chainbase::BlockUndoStore::new(mem()));
            let checkpoint = tron_chainbase::CheckPointV2::new(&tmp_checkpoint_root(tag));
            let driver = driver_with(state.clone(), blocks.clone())
                .with_undo_store(undo.clone())
                .with_checkpoint(checkpoint.clone());
            (driver, state, blocks, undo, checkpoint, [votes, props])
        };
        let rows = |state: &StateBackends| {
            [&state.accounts, &state.witnesses, &state.dyn_props, state.block_index.as_ref().unwrap()].map(|store| {
                let mut rows = store.scan_all().unwrap();
                rows.sort();
                rows
            })
        };
        let (mut driver, state, .., checkpoint, _) = node("head-clean");
        for block in [&one, &two] {
            assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
        }
        assert!(checkpoint.list().unwrap().is_empty());
        let clean = rows(&state);

        let mut wrong = Vec::new();
        for (what, failing) in [("another store is not put on disk", 0), ("a store is not written", 1)] {
            for pipelined in [false, true] {
                let about = format!("{what}, pipelined {pipelined}");
                let (mut driver, state, blocks, undo, checkpoint, stores) = node(&format!("head-{failing}-{pipelined}"));
                assert!(matches!(driver.accept_block(&one, None), AcceptOutcome::Accepted(_)));
                let of_one = checkpoint.list().unwrap();
                assert_eq!(of_one.len(), 1);
                if pipelined {
                    driver = driver.with_pipelined_apply();
                }
                driver.open_pipeline();
                stores[failing].fail(true);
                let outcome = driver.accept_block(&two, None);
                assert_eq!(matches!(outcome, AcceptOutcome::Accepted(_)), pipelined, "{about}: {outcome:?}");
                driver.close_pipeline();
                stores[failing].fail(false);

                let left = checkpoint.list().unwrap();
                driver.open_pipeline();
                for block in [&other, &longer, &two] {
                    let outcome = driver.accept_block(block, None);
                    if !matches!(outcome, AcceptOutcome::StorageFailed(_)) {
                        wrong.push(format!("{about}: it goes on, {outcome:?}"));
                    }
                }
                driver.close_pipeline();
                if left.len() != 2 || left[0] != of_one[0] || checkpoint.list().unwrap() != left {
                    wrong.push(format!("{about}: {} checkpoints are left", left.len()));
                }

                tron_executor::replay_pending_checkpoints(&state, &checkpoint).unwrap();
                let repaired = tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &checkpoint, |_, _| Ok(Vec::new()));
                assert!(matches!(repaired, Ok(None)), "{about}: {repaired:?}");
                if rows(&state) != clean {
                    let head = DynamicPropertiesStore::new(state.dyn_props.clone()).latest_block_header_number();
                    wrong.push(format!("{about}: after the start another state, head {head:?}"));
                }
                let _ = std::fs::remove_dir_all(checkpoint.root_path());
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A block whose results cannot be stored is not applied, and the block before it,
    /// whose commit may still be under way, keeps its name. It stays in the pool and is
    /// applied when there is room again. A commit that fails stops all drivers.
    #[test]
    fn a_failing_store_in_the_pipeline_keeps_the_block_or_stops_the_drivers() {
        use prost::Message as _;
        let (state, results, undo) = (mem_state(), Failing::new(), Failing::new());
        let root = tmp_checkpoint_root("failing");
        let (pool, lead) = (Arc::new(SyncFetchPool::new()), Arc::new(SyncLeadership::new()));
        let broker = tron_rpc::PubSubBroker::new_arc();
        let mut heads = broker.subscribe_heads();
        let mut driver = driver_with(state.clone(), mem())
            .with_pubsub(broker)
            .with_undo_store(tron_chainbase::BlockUndoStore::new(undo.clone()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root))
            .with_index_hook(Arc::new(crate::index_hook::IndexHook::new(results.clone())))
            .with_fetch_pool(pool.clone())
            .with_leadership(lead.clone())
            .with_pipelined_apply();
        let mut chain = vec![signed_block(1, [0u8; 32])];
        for num in 2..=5 {
            let parent = block_id_from_block(chain.last().unwrap()).unwrap();
            chain.push(signed_block(num, *parent.as_bytes()));
        }
        let ids: Vec<BlockId> = chain.iter().map(|block| block_id_from_block(block).unwrap()).collect();
        let index = BlockIndexStore::new(state.block_index.clone().unwrap());

        driver.open_pipeline();
        for block in &chain[..2] {
            assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
        }
        results.fail(true);
        assert!(matches!(driver.accept_block(&chain[2], None), AcceptOutcome::StorageFailed(_)));
        assert_eq!(index.get(2).unwrap(), ids[1]);
        assert!(index.get(3).is_err());
        driver.close_pipeline();
        assert_eq!(driver.head_number(), 2);

        let raw = |n: usize| (ids[n].as_bytes().to_owned(), chain[n].encode_to_vec());
        pool.push_wants([(3, raw(2).0)]);
        pool.claim(1, i64::MAX, 1, 100, Duration::from_secs(60), |_| false);
        pool.deliver(raw(2).0, raw(2).1);
        let mut expected: std::collections::VecDeque<[u8; 32]> = [raw(2).0].into();
        let (mut prev, mut ts) = (None, 0i64);
        for _ in 0..2 {
            assert_eq!(driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut ts), 0);
            assert_eq!((pool.locate(&raw(2).0), expected.len()), ("ready", 1));
        }
        results.fail(false);
        driver.halt.end_pause(Duration::ZERO);
        assert_eq!(driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut ts), 1);
        assert_eq!(driver.head_number(), 3);

        undo.fail(true);
        driver.open_pipeline();
        while heads.try_recv().is_ok() {}
        assert!(matches!(driver.accept_block(&chain[3], None), AcceptOutcome::Accepted(_)), "it is executed");
        assert!(matches!(driver.accept_block(&chain[4], None), AcceptOutcome::StorageFailed(_)));
        assert!(heads.try_recv().is_err(), "the commit of block 4 has failed, and nobody is told of it");
        undo.fail(false);
        let mut other = driver_with(state.clone(), mem()).with_leadership(lead);
        for driver in [&mut driver, &mut other] {
            assert!(matches!(driver.accept_block(&chain[4], None), AcceptOutcome::StorageFailed(_)));
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The blocks of a log, in its order.
    fn logged(log: &crate::firehose::FirehoseWriter) -> Vec<i64> {
        use prost::Message as _;
        use tron_grpc::firehose_proto::{entry::Event, Entry};
        let entries = log.tail_handle().reader().read_from(1, 1000).unwrap();
        let height = |(_, bytes): (u64, Vec<u8>)| match Entry::decode(&bytes[..]).unwrap().event {
            Some(Event::Apply(block)) => block.height,
            other => panic!("{other:?}"),
        };
        entries.into_iter().map(height).collect()
    }

    /// While a block's commit is under way nobody is told of it, and it cannot be read.
    /// Each is told once, in order, when the commit has succeeded: at the next block, or
    /// when the batch ends. One whose commit failed is told to nobody, whichever of the
    /// two finds that out.
    #[test]
    fn a_block_of_the_pipeline_is_told_when_its_commit_has_succeeded() {
        for found_by_the_next in [true, false] {
            blocks_of_the_pipeline_are_told(found_by_the_next);
        }
    }

    fn blocks_of_the_pipeline_are_told(found_by_the_next: bool) {
        let (state, blocks, results) = (mem_state(), mem(), mem());
        let (dir, root) = (tempfile::tempdir().unwrap(), tmp_checkpoint_root(&format!("told-{found_by_the_next}")));
        let log = crate::firehose::FirehoseWriter::open(
            dir.path().join("firehose"),
            1 << 24,
            blocks.clone(),
            state.block_index.clone().unwrap(),
            results.clone(),
            state.dyn_props.clone(),
        );
        let log = Arc::new(log.unwrap());
        let broker = tron_rpc::PubSubBroker::new_arc();
        let hook = crate::index_hook::IndexHook::new(results.clone()).with_firehose(log.clone());
        hook.attach_filters(broker.filters().clone());
        let index = state.block_index.clone().unwrap();
        let rpc = tron_rpc::RpcState::new(state.accounts.clone(), blocks.clone(), index, mem(), state.dyn_props.clone(), 1)
            .with_transaction_ret(results)
            .with_pubsub(broker.clone());
        let mut driver = driver_with(state, blocks)
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root))
            .with_index_hook(Arc::new(hook))
            .with_pubsub(broker.clone())
            .with_pipelined_apply();
        let filter = broker.filters().create(tron_rpc::FilterKind::BlockHeader).unwrap();
        let mut heads = broker.subscribe_heads();
        // What everybody has been told since the last time.
        let mut told = || {
            let news: Vec<_> = std::iter::from_fn(|| heads.try_recv().ok()).map(|head| head.0["number"].clone()).collect();
            let (_, events) = broker.filters().changes(filter).unwrap();
            let events: Vec<_> = events.iter().map(|event| serde_json::json!(format!("0x{:x}", event.id.num()))).collect();
            assert_eq!(news, events);
            news
        };
        let last = |rpc: &tron_rpc::RpcState| rpc.dyn_props.latest_block_header_number().unwrap_or(0);

        let mut chain = vec![signed_block(1, [0u8; 32])];
        for num in 2..=8 {
            let parent = block_id_from_block(chain.last().unwrap()).unwrap();
            chain.push(signed_block(num, *parent.as_bytes()));
        }
        driver.accept_block(&chain[0], None);
        assert_eq!((told(), last(&rpc)), (vec!["0x1".into()], 1));
        driver.open_pipeline();
        for (n, news) in [(1, vec![]), (2, vec!["0x2".into()]), (3, vec!["0x3".into()])] {
            assert!(matches!(driver.accept_block(&chain[n], None), AcceptOutcome::Accepted(_)));
            assert_eq!((told(), last(&rpc)), (news, n as i64));
            assert!(rpc.block_index.get(n as i64 + 1).is_err());
            assert!(rpc.transaction_ret.as_ref().unwrap().get(n as i64 + 1).unwrap().is_none());
        }
        driver.close_pipeline();
        assert_eq!((told(), last(&rpc)), (vec!["0x4".into()], 4));
        driver.close_pipeline();
        assert_eq!(told(), [""; 0]);

        // From here on nothing can be written down before a commit.
        driver.open_pipeline();
        assert!(matches!(driver.accept_block(&chain[4], None), AcceptOutcome::Accepted(_)));
        driver.close_pipeline();
        assert_eq!(told(), ["0x5"]);
        std::fs::remove_dir_all(&root).unwrap();
        std::fs::write(&root, b"no directory").unwrap();
        driver.open_pipeline();
        assert!(matches!(driver.accept_block(&chain[5], None), AcceptOutcome::Accepted(_)), "it is executed");
        if found_by_the_next {
            assert!(matches!(driver.accept_block(&chain[6], None), AcceptOutcome::StorageFailed(_)));
        }
        driver.close_pipeline();
        assert!(matches!(driver.accept_block(&chain[7], None), AcceptOutcome::StorageFailed(_)));
        assert_eq!((told(), last(&rpc)), (vec![], 5));
        assert!(rpc.block_index.get(6).is_err());
        assert_eq!(logged(&log), [1, 2, 3, 4, 5]);
        std::fs::remove_file(&root).unwrap();
    }

    /// The results of a block and the changes of its balances go to disk together, once, and
    /// before its state: whichever way it is applied.
    #[test]
    fn a_new_block_puts_its_results_on_the_disk_once_and_before_its_state() {
        for way in ["pipeline", "checkpoint", "undo"] {
            let (state, blocks) = (mem_state(), mem());
            let (dir, root) = (tempfile::tempdir().unwrap(), tmp_checkpoint_root(&format!("once-{way}")));
            // At each sync: the last block of the state, and which heights have results and balances.
            let synced = Arc::new(std::sync::Mutex::new(Vec::new()));
            let rows = Arc::new(std::sync::OnceLock::<std::sync::Weak<dyn KvBackend>>::new());
            let results = {
                let (synced, rows, props) = (synced.clone(), rows.clone(), DynamicPropertiesStore::new(state.dyn_props.clone()));
                crate::storage::Watched::new(move || {
                    let results = rows.get().and_then(std::sync::Weak::upgrade).expect("the store itself");
                    let there = |key: Vec<u8>| results.get(&key).unwrap().is_some();
                    let of = |num: i64| [there(num.to_be_bytes().to_vec()), there(crate::firehose::balance_key(num))];
                    synced.lock().unwrap().push((props.latest_block_header_number().unwrap_or(0), [of(1), of(2)]));
                    Ok(())
                })
            };
            rows.set(Arc::downgrade(&results)).unwrap();
            let index = state.block_index.clone().unwrap();
            let log = crate::firehose::FirehoseWriter::open(
                dir.path().join("firehose"), 1 << 24, blocks.clone(), index, results.clone(), state.dyn_props.clone(),
            );
            let hook = crate::index_hook::IndexHook::new(results.clone()).with_firehose(Arc::new(log.unwrap()));
            let mut driver = driver_with(state.clone(), blocks)
                .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
                .with_index_hook(Arc::new(hook))
                .with_exec_config(tron_executor::ExecConfig { capture_state_deltas: true, ..driver_with(mem_state(), mem()).exec_config });
            if way != "undo" {
                driver = driver.with_checkpoint(tron_chainbase::CheckPointV2::new(&root));
            }
            if way == "pipeline" {
                driver = driver.with_pipelined_apply();
            }
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64;
            let new = |num: i64, parent: [u8; 32]| {
                let mut block = signed_block(num, parent);
                block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp = now - now % 3000 + (num - 2) * 3000;
                sign_block(&mut block, &ALICE_PRIV).unwrap();
                block
            };
            let one = new(1, [0; 32]);
            let two = new(2, *block_id_from_block(&one).unwrap().as_bytes());
            synced.lock().unwrap().clear();
            driver.open_pipeline();
            for block in [&one, &two] {
                assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)), "{way}");
            }
            driver.close_pipeline();
            let (both, none) = ([true; 2], [false; 2]);
            assert_eq!(*synced.lock().unwrap(), [(0, [both, none]), (1, [both, both])], "{way}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// What a store is asked for.
    enum Asks<'a> {
        Get(&'a [u8]),
        Write(&'a [tron_chainbase::WriteOp]),
        Sync,
    }

    /// A store that asks before all it does.
    struct Asking(Arc<dyn KvBackend>, Box<dyn Fn(Asks<'_>) -> Result<(), tron_chainbase::KvError> + Send + Sync>);

    impl Asking {
        fn new(
            rows: Arc<dyn KvBackend>,
            ask: impl Fn(Asks<'_>) -> Result<(), tron_chainbase::KvError> + Send + Sync + 'static,
        ) -> Arc<dyn KvBackend> {
            Arc::new(Self(rows, Box::new(ask)))
        }
    }

    impl KvBackend for Asking {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            (self.1)(Asks::Get(key))?;
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.write_batch(&[tron_chainbase::WriteOp::Put(key.to_vec(), value.to_vec())])
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
        fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
            (self.1)(Asks::Write(ops))?;
            self.0.write_batch(ops)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
        fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_from(start, limit)
        }
        fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
            (self.1)(Asks::Sync)?;
            self.0.sync_wal()
        }
    }

    fn a_full_disk() -> tron_chainbase::KvError {
        tron_chainbase::KvError::Backend("a full disk".into())
    }

    const BOB_PRIV: [u8; 32] = [7; 32];

    fn bob() -> [u8; 21] {
        let public = tron_crypto::signature::public_key_from_private(&BOB_PRIV).unwrap();
        *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes()
    }

    /// A block for each letter upon the block `parent`: of ALICE for an `a`, of bob for a `b`. Each
    /// writes the row of its witness.
    fn blocks_of(witnesses: &str, mut num: i64, mut parent: [u8; 32], later: i64) -> Vec<Block> {
        let mut made = Vec::new();
        for witness in witnesses.chars() {
            num += 1;
            let (address, key) = if witness == 'a' { (ALICE, ALICE_PRIV) } else { (bob(), BOB_PRIV) };
            let mut block = signed_by(&address, &key, num, parent);
            block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += later;
            sign_block(&mut block, &key).unwrap();
            parent = *block_id_from_block(&block).unwrap().as_bytes();
            made.push(block);
        }
        made
    }

    /// What a node leaves when it stops.
    struct Disk {
        state: StateBackends,
        blocks: Arc<dyn KvBackend>,
        results: Arc<dyn KvBackend>,
        undo: Arc<dyn KvBackend>,
        archive: Arc<dyn KvBackend>,
        /// The rows of the witnesses as the archive reads them.
        witnesses: Arc<dyn KvBackend>,
        log: tempfile::TempDir,
        root: std::path::PathBuf,
    }

    impl Drop for Disk {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    type Steps = Arc<std::sync::Mutex<Vec<(&'static str, i64)>>>;

    struct Node {
        driver: SyncDriver,
        undo: tron_chainbase::BlockUndoStore,
        archive: Arc<tron_index::ArchiveWriter>,
        log: Arc<crate::firehose::FirehoseWriter>,
        heads: tokio::sync::broadcast::Receiver<tron_rpc::pubsub::HeadEvent>,
        steps: Steps,
    }

    impl Disk {
        fn new(tag: &str) -> Self {
            let (blocks, index) = (mem(), mem());
            let chain = tron_chainbase::ChainTransactions::new(mem(), blocks.clone(), index.clone());
            let state = StateBackends { chain: Some(chain), block_index: Some(index), ..mem_state() };
            let witnesses = [ALICE, bob()].map(Address::from_raw);
            WitnessScheduleStore::new(state.witness_schedule.clone().unwrap()).save_active(&witnesses).unwrap();
            for witness in &witnesses {
                let row = tron_proto::Witness { address: witness.as_bytes().to_vec(), ..Default::default() };
                WitnessStore::new(state.witnesses.clone()).put(witness, &row).unwrap();
            }
            DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_solidified_block_num(0);
            Self {
                blocks,
                results: mem(),
                undo: mem(),
                archive: mem(),
                witnesses: state.witnesses.clone(),
                state,
                log: tempfile::tempdir().unwrap(),
                root: tmp_checkpoint_root(tag),
            }
        }

        fn head(&self) -> i64 {
            DynamicPropertiesStore::new(self.state.dyn_props.clone()).latest_block_header_number().unwrap_or(0)
        }

        /// A node on it that has done what a start does.
        fn start(&self) -> Node {
            self.begins().unwrap()
        }

        fn begins(&self) -> Result<Node, String> {
            self.begins_awaiting(Default::default())
        }

        /// With the final blocks that a repair has taken back.
        fn begins_awaiting(&self, awaited: crate::final_blocks::FinalBlocks) -> Result<Node, String> {
            let mut node = self.opens();
            node.driver = node.driver.awaiting_final_blocks(awaited);
            node.driver.end_cut_change()?;
            let settings = DynamicPropertiesStore::new(self.state.dyn_props.clone());
            self.state.chain.as_ref().unwrap().complete(&settings).map_err(|e| e.to_string())?;
            if self.head() > 0 {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                let (_stop, stopped) = tokio::sync::broadcast::channel(1);
                runtime.block_on(node.driver.run(stopped));
            }
            let noted = node.steps.clone();
            node.driver.on_step = Some(Arc::new(move |what, num| noted.lock().unwrap().push((what, num))));
            Ok(node)
        }

        /// A node whose stores, archive and log are open, and that has done nothing more.
        fn opens(&self) -> Node {
            use tron_chainbase::UndoStoreId as Id;
            std::fs::create_dir_all(&self.root).unwrap();
            let state = &self.state;
            let undo = tron_chainbase::BlockUndoStore::new(self.undo.clone());
            let checkpoint = tron_chainbase::CheckPointV2::new(&self.root);
            tron_executor::replay_pending_checkpoints(state, &checkpoint).unwrap();
            let live = vec![
                (Id::Accounts, state.accounts.clone()),
                (Id::Votes, state.votes.clone()),
                (Id::Delegation, state.delegation.clone()),
                (Id::Witnesses, self.witnesses.clone()),
                (Id::DynProps, state.dyn_props.clone()),
            ];
            let archive = Arc::new(tron_index::ArchiveWriter::new(self.archive.clone(), Some(undo.clone()), live));
            archive.check_or_init().unwrap();
            archive.align_with_chain().unwrap();
            let log = crate::firehose::FirehoseWriter::open(
                self.log.path().join("firehose"),
                1 << 24,
                self.blocks.clone(),
                state.block_index.clone().unwrap(),
                self.results.clone(),
                state.dyn_props.clone(),
            );
            let log = Arc::new(log.unwrap());
            let broker = tron_rpc::PubSubBroker::new_arc();
            let hook = crate::index_hook::IndexHook::new(self.results.clone()).with_archive(archive.clone()).with_firehose(log.clone());
            hook.attach_filters(broker.filters().clone());
            let config = tron_executor::ExecConfig { capture_state_deltas: true, ..driver_with(mem_state(), mem()).exec_config };
            let heads = broker.subscribe_heads();
            let driver = driver_with(state.clone(), self.blocks.clone())
                .with_undo_store(undo.clone())
                .with_checkpoint(checkpoint)
                .with_index_hook(Arc::new(hook))
                .with_pubsub(broker)
                .with_exec_config(config)
                .with_pipelined_apply();
            Node { driver, undo, archive, log, heads, steps: Steps::default() }
        }
    }

    impl Node {
        /// The next block is committed whole as soon as it is handed over, before anything else
        /// is done.
        fn commits_at_once(&mut self, disk: &Disk) {
            let (undo, noted) = (self.undo.clone(), self.steps.clone());
            let head = DynamicPropertiesStore::new(disk.state.dyn_props.clone());
            self.driver.on_step = Some(Arc::new(move |what, num| {
                while what == "handed over"
                    && !undo.is_broken()
                    && (undo.at_rest().is_none() || head.latest_block_header_number() != Some(num))
                {
                    std::thread::yield_now();
                }
                noted.lock().unwrap().push((what, num));
            }));
        }

        fn takes(&mut self, blocks: &[Block]) {
            for block in blocks {
                let outcome = self.driver.accept_block(block, None);
                assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
            }
        }

        /// The blocks others were told of since the last time.
        fn told(&mut self) -> Vec<i64> {
            let height = |head: tron_rpc::pubsub::HeadEvent| {
                i64::from_str_radix(head.0["number"].as_str().unwrap().trim_start_matches("0x"), 16).unwrap()
            };
            std::iter::from_fn(|| self.heads.try_recv().ok()).map(height).collect()
        }

        /// The rows of both witnesses after each block, as the archive has them.
        fn history(&self, last: i64) -> Vec<tron_index::AtHeight> {
            let mut rows = Vec::new();
            for (height, witness) in (1..=last).flat_map(|height| [(height, ALICE), (height, bob())]) {
                let ticket = self.archive.reader().ticket(height, Some(self.undo.changes().clone()));
                let row = ticket.read(|| ticket.value_at(tron_chainbase::UndoStoreId::Witnesses, &witness));
                rows.push(row.unwrap().unwrap());
            }
            rows
        }
    }

    /// Whether these are the rows of the block at `height` for the archive, which come at once.
    fn archives(asks: &Asks<'_>, height: i64) -> bool {
        matches!(asks, Asks::Write([.., tron_chainbase::WriteOp::Put(key, value)])
            if key.ends_with(b"head") && value[..] == height.to_be_bytes())
    }

    /// The archive and the log are the same after blocks of a pipeline as after single ones, with
    /// what was final after each, also when the archive could not be written for one of them.
    #[test]
    fn a_pipeline_leaves_the_archive_and_the_log_of_single_blocks() {
        let blocks = blocks_of("aababa", 0, [0; 32], 0);
        let single = Disk::new("single");
        let mut expected = single.start();
        expected.takes(&blocks);
        let entries = |node: &Node| node.log.tail_handle().reader().read_from(1, 1000).unwrap();
        for refused in [None, Some(2), Some(3), Some(5), Some(6)] {
            let mut disk = Disk::new(&format!("batch-{refused:?}"));
            let left = std::sync::atomic::AtomicBool::new(true);
            disk.archive = Asking::new(mem(), move |asks| {
                match refused.is_some_and(|height| archives(&asks, height)) && left.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    true => Err(a_full_disk()),
                    false => Ok(()),
                }
            });
            let mut node = disk.start();
            node.takes(&blocks[..1]);
            node.driver.open_pipeline();
            node.takes(&blocks[1..]);
            node.driver.close_pipeline();
            let mut last = 6;
            if refused == Some(last) {
                let next = blocks_of("b", last, *block_id_from_block(&blocks[5]).unwrap().as_bytes(), 0);
                expected.takes(&next);
                node.takes(&next);
                last += 1;
            }
            assert_eq!(node.history(last), expected.history(last), "{refused:?}");
            assert_eq!(entries(&node), entries(&expected), "{refused:?}");
            assert_eq!(node.told(), (1..=last).collect::<Vec<_>>());
            assert_eq!(node.archive.counters().coverage_resets.load(std::sync::atomic::Ordering::SeqCst), 0);
        }
    }

    /// A block is shown once it is committed, the next one is handed to the committer, and only
    /// then others are told of the first. It is the other way round while somebody waits for the
    /// state to be at rest or gets events, and for the last block of a batch.
    #[test]
    fn others_are_told_of_a_block_beside_the_commit_of_the_next() {
        struct Nobody;
        impl tron_eventer::EventListener for Nobody {}
        let blocks = blocks_of("abababab", 0, [0; 32], 0);
        let disk = Disk::new("order");
        let mut node = disk.start();
        node.commits_at_once(&disk);
        let steps = node.steps.clone();
        let done = || std::mem::take(&mut *steps.lock().unwrap());
        node.takes(&blocks[..1]);
        assert_eq!(done(), [("shown", 1), ("told", 1)]);
        node.driver.open_pipeline();
        node.takes(&blocks[1..2]);
        assert_eq!(done(), [("handed over", 2)]);
        node.takes(&blocks[2..4]);
        let beside = [("shown", 2), ("handed over", 3), ("told", 2), ("shown", 3), ("handed over", 4), ("told", 3)];
        assert_eq!(done(), beside);
        let waiting = node.undo.changes().wait();
        node.takes(&blocks[4..5]);
        assert_eq!(done(), [("shown", 4), ("told", 4), ("handed over", 5)]);
        drop(waiting);
        node.takes(&blocks[5..6]);
        assert_eq!(done(), [("shown", 5), ("handed over", 6), ("told", 5)]);
        node.driver.event_bus = Some(EventBus::new(vec![Arc::new(Nobody)]));
        node.takes(&blocks[6..7]);
        assert_eq!(done(), [("shown", 6), ("told", 6), ("handed over", 7)]);
        node.driver.event_bus = None;
        node.driver.close_pipeline();
        assert_eq!(done(), [("shown", 7), ("told", 7)]);
        assert_eq!(node.told(), [1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(logged(&node.log), [1, 2, 3, 4, 5, 6, 7]);
    }

    /// Bob makes blocks 3 and 5, and the archive cannot be written for block 3. It is mended with
    /// block 4 from the state, where his row must not be that of block 5 yet: that one is
    /// committed as soon as the archive has seen which block is the last and asks for the row.
    #[test]
    fn the_archive_is_mended_from_the_state_of_the_block_it_is_told_of() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let blocks = blocks_of("aababa", 0, [0; 32], 0);
        let single = Disk::new("whole");
        let mut expected = single.start();
        expected.takes(&blocks);

        let mut disk = Disk::new("mended");
        let (left, asked) = (AtomicBool::new(true), Arc::new(AtomicBool::new(false)));
        disk.archive = Asking::new(mem(), move |asks| match archives(&asks, 3) && left.swap(false, SeqCst) {
            true => Err(a_full_disk()),
            false => Ok(()),
        });
        let steps = Arc::new(std::sync::OnceLock::<Steps>::new());
        let (seen, may_begin) = (steps.clone(), asked.clone());
        disk.undo = Asking::new(mem(), move |asks| {
            let of_five = matches!(asks, Asks::Write([tron_chainbase::WriteOp::Put(key, _)]) if key[..] == 5i64.to_be_bytes());
            while of_five && !may_begin.load(SeqCst) && !seen.get().unwrap().lock().unwrap().contains(&("told", 4)) {
                std::thread::yield_now();
            }
            Ok(())
        });
        let (seen, row) = (steps.clone(), WitnessStore::new(disk.state.witnesses.clone()));
        disk.witnesses = Asking::new(disk.state.witnesses.clone(), move |asks| {
            let under_commit = matches!(asks, Asks::Get(key) if key == bob())
                && seen.get().is_some_and(|steps| steps.lock().unwrap().last() == Some(&("handed over", 5)));
            asked.fetch_or(under_commit, SeqCst);
            while under_commit && row.get(&Address::from_raw(bob())).unwrap().unwrap().latest_block_num != 5 {
                std::thread::yield_now();
            }
            Ok(())
        });
        let mut node = disk.start();
        steps.set(node.steps.clone()).unwrap();
        node.takes(&blocks[..1]);
        node.driver.open_pipeline();
        node.takes(&blocks[1..]);
        node.driver.close_pipeline();
        assert_eq!(node.history(6), expected.history(6));
        assert_eq!(node.told(), [1, 2, 3, 4, 5, 6]);
    }

    /// The transaction expires between blocks 4 and 5. Others are told of block 4 when block 5 is
    /// in the state already and may still fail: the transaction is there until that one is told of.
    #[test]
    fn the_pool_is_cleared_by_the_time_of_the_block_it_is_told_of() {
        use prost::Message as _;
        let blocks = blocks_of("ababab", 0, [0; 32], 0);
        let time = |n: usize| blocks[n - 1].block_header.as_ref().unwrap().raw_data.as_ref().unwrap().timestamp;
        let transfer = tron_proto::TransferContract { owner_address: ALICE.to_vec(), to_address: bob().to_vec(), amount: 1 };
        let contract = tron_proto::transaction::Contract {
            r#type: tron_proto::transaction::contract::ContractType::TransferContract as i32,
            parameter: Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.TransferContract".into(),
                value: transfer.encode_to_vec(),
            }),
            ..Default::default()
        };
        let raw = tron_proto::transaction::Raw { contract: vec![contract], expiration: time(5), timestamp: time(1), ..Default::default() };
        let mut tx = tron_proto::Transaction { raw_data: Some(raw), ..Default::default() };
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();

        let (disk, rows) = (Disk::new("pool"), mem());
        let mut node = disk.start();
        node.commits_at_once(&disk);
        node.takes(&blocks[..1]);
        let pool = tron_mempool::TxMempool::new(tron_mempool::MempoolConfig::default())
            .with_properties(DynamicPropertiesStore::new(disk.state.dyn_props.clone()))
            .with_persistence(rows.clone());
        let pool = Arc::new(pool);
        let id = pool.submit(&tx.encode_to_vec()).unwrap();
        node.driver.mempool = Some(pool.clone());
        let there = || (pool.get(&id).is_some(), rows.get(&id).unwrap().is_some());
        node.driver.open_pipeline();
        node.takes(&blocks[1..5]);
        assert_eq!((disk.head(), there()), (5, (true, true)));
        node.driver.close_pipeline();
        assert_eq!(there(), (false, false));
    }

    /// Somebody reads a row that no block has written since the archive began, so he needs the
    /// state and the archive at the same block. In a batch without a pause they are so only when
    /// the applier lets him. He comes when the next block is under commit already.
    #[test]
    fn a_reader_of_the_archive_is_answered_inside_of_a_long_batch() {
        let blocks = blocks_of(&"ab".repeat(100), 0, [0; 32], 0);
        let disk = Disk::new("reader");
        let other = Address::from_raw([0x41; 21]);
        let row = tron_proto::Witness { address: other.as_bytes().to_vec(), vote_count: 7, ..Default::default() };
        WitnessStore::new(disk.state.witnesses.clone()).put(&other, &row).unwrap();
        let mut node = disk.start();
        node.commits_at_once(&disk);
        node.takes(&blocks[..1]);
        node.driver.open_pipeline();
        node.takes(&blocks[1..4]);
        assert_eq!(node.steps.lock().unwrap().last(), Some(&("told", 3)));

        let changes = node.undo.changes().clone();
        let ticket = node.archive.reader().with_wait(Duration::from_secs(1)).ticket(2, Some(changes.clone()));
        let rows = WitnessStore::new(Arc::new(ticket.over(tron_chainbase::UndoStoreId::Witnesses, disk.state.witnesses.clone())));
        std::thread::scope(|threads| {
            let reader = threads.spawn(|| (0..5).find_map(|_| ticket.read(|| rows.get(&other).unwrap()).ok()));
            while !changes.waited_for() && !reader.is_finished() {
                std::thread::yield_now();
            }
            let mut left = blocks[4..].iter();
            while !reader.is_finished() {
                let Some(block) = left.next() else { break };
                node.takes(std::slice::from_ref(block));
            }
            assert!(reader.is_finished(), "nothing was told in {} blocks", blocks.len());
            assert_eq!(reader.join().unwrap().unwrap().unwrap().vote_count, 7);
        });
        assert!(!changes.waited_for());
        node.driver.close_pipeline();
    }

    /// Block 16 cannot be recorded, whichever of its rows is refused, and the commit of block 15
    /// succeeds or not. If it does, others are told of block 15 at once and once, and block 16 is
    /// taken later. If not, nobody hears of either and the node stops with everything left as it
    /// is. It stops after block 15 too if the disk goes on refusing, for the name of block 16
    /// cannot be taken back then. After the next start other blocks are taken in their place.
    #[test]
    fn a_block_that_cannot_be_recorded_takes_nothing_from_the_one_before() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let blocks = blocks_of(&"ab".repeat(9), 0, [0; 32], 0);
        let id = |n: usize| block_id_from_block(&blocks[n - 1]).unwrap();
        let cases = ["transactions", "results", "balances", "one sync", "disk"].into_iter();
        for (what, commits, body) in cases.flat_map(|what| [(what, true, true), (what, false, true), (what, false, false)]) {
            let about = format!("{what}, block 15 is committed: {commits}, block 16 is kept: {body}");
            let mut disk = Disk::new("not-recorded");
            let (refused, broken) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(!commits)));
            let of = |kind: &'static str| {
                let refused = refused.clone();
                Asking::new(mem(), move |asks| {
                    let asked = match asks {
                        _ if kind == "transactions" => "transactions",
                        Asks::Write([tron_chainbase::WriteOp::Put(key, _), ..]) if key[..] == 16i64.to_be_bytes() => "results",
                        Asks::Write(_) => "balances",
                        Asks::Sync if what == "one sync" && refused.swap(false, SeqCst) => return Err(a_full_disk()),
                        Asks::Sync => "disk",
                        Asks::Get(_) => return Ok(()),
                    };
                    match asked == what && !matches!(asks, Asks::Get(_)) && refused.load(SeqCst) {
                        true => Err(a_full_disk()),
                        false => Ok(()),
                    }
                })
            };
            let index = disk.state.block_index.clone().unwrap();
            disk.state.chain = Some(tron_chainbase::ChainTransactions::new(of("transactions"), disk.blocks.clone(), index.clone()));
            disk.results = of("results");
            let breaks = broken.clone();
            disk.undo = Asking::new(mem(), move |asks| {
                let of_it = matches!(asks, Asks::Write([tron_chainbase::WriteOp::Put(key, _)]) if key[..] == 15i64.to_be_bytes());
                if of_it && breaks.load(SeqCst) { Err(a_full_disk()) } else { Ok(()) }
            });
            let mut node = disk.start();
            node.driver.open_pipeline();
            node.takes(&blocks[..15]);
            refused.store(true, SeqCst);
            let outcome = node.driver.accept_block(&blocks[15], None);
            refused.store(false, SeqCst);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{about}: {outcome:?}");
            let last = if commits { 15 } else { 14 };
            let stops = !commits || what == "disk";
            assert_eq!(node.told(), (1..=last).collect::<Vec<_>>(), "{about}");
            assert_eq!((disk.head(), node.driver.halt.is_set()), (last, stops), "{about}");
            let names = BlockIndexStore::new(index);
            assert_eq!(names.get(16).is_ok(), stops, "{about}");
            if !stops {
                node.takes(&blocks[15..]);
                node.driver.close_pipeline();
                assert_eq!(node.told(), [16, 17, 18], "{about}");
                assert_eq!(logged(&node.log), (1..=18).collect::<Vec<_>>(), "{about}");
                continue;
            }

            node.driver.close_pipeline();
            assert_eq!(node.told(), [0; 0], "{about}");
            assert_eq!(names.get(16).unwrap(), id(16), "{about}");
            drop(node);
            broken.store(false, SeqCst);
            if !body {
                disk.blocks.delete(id(16).as_bytes()).unwrap();
            }
            let mut node = disk.start();
            assert_eq!((names.get(last).is_ok(), names.get(last + 1).is_err()), (true, true), "{about}");
            let others = blocks_of("bab", last, *id(last as usize).as_bytes(), 3000);
            node.driver.open_pipeline();
            node.takes(&others);
            node.driver.close_pipeline();
            assert_eq!(node.told(), (last + 1..=last + 3).collect::<Vec<_>>(), "{about}");
            assert_eq!(logged(&node.log), (1..=last + 3).collect::<Vec<_>>(), "{about}");
            assert_eq!(node.archive.reader().coverage().unwrap(), Some((0, last + 3)), "{about}");
        }
    }

    /// The node ends when block 5 is under commit and others are not told of block 4 yet, or only
    /// the log has it. After the next start nothing is missing.
    #[test]
    fn a_stop_before_others_are_told_is_made_up_for() {
        use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
        let blocks = blocks_of("abaabbab", 0, [0; 32], 0);
        let single = Disk::new("no-stop");
        let mut expected = single.start();
        expected.takes(&blocks);
        for before_all in [true, false] {
            let mut disk = Disk::new("stop");
            let left = AtomicBool::new(!before_all);
            disk.archive = Asking::new(mem(), move |asks| {
                if archives(&asks, 4) && left.swap(false, SeqCst) {
                    std::panic::resume_unwind(Box::new("the process ends"));
                }
                Ok(())
            });
            let mut node = disk.start();
            if before_all {
                node.driver.on_step = Some(Arc::new(|what, num| {
                    if (what, num) == ("handed over", 5) {
                        std::panic::resume_unwind(Box::new("the process ends"));
                    }
                }));
            }
            node.takes(&blocks[..1]);
            node.driver.open_pipeline();
            let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| node.takes(&blocks[1..])));
            assert!(ended.is_err());
            assert_eq!(node.told(), [1, 2, 3]);
            drop(node);

            assert_eq!(disk.head(), 5, "its commit was under way and has ended");
            let mut node = disk.start();
            node.driver.open_pipeline();
            node.takes(&blocks[5..]);
            node.driver.close_pipeline();
            assert_eq!(node.history(8), expected.history(8), "{before_all}");
            assert_eq!(logged(&node.log), [1, 2, 3, 4, 5, 6, 7, 8], "{before_all}");
        }
    }

    /// Two witnesses take turns, so a block makes the one before it final. Block 4 has
    /// made block 3 so, and its commit is under way still, when a longer branch comes: one
    /// that leaves the chain below block 3 is refused, one that leaves it there is taken,
    /// and after a commit that failed none is.
    #[test]
    fn a_branch_is_judged_by_the_final_block_of_the_last_block_of_the_pipeline() {
        let bob_key = [7u8; 32];
        let public = tron_crypto::signature::public_key_from_private(&bob_key).unwrap();
        let bob = *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes();
        for (leaves_at, commits) in [(2, true), (3, true), (3, false)] {
            let (state, blocks) = (mem_state(), Failing::new());
            DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_solidified_block_num(0);
            let witnesses = [ALICE, bob].map(Address::from_raw);
            WitnessScheduleStore::new(state.witness_schedule.clone().unwrap()).save_active(&witnesses).unwrap();
            for witness in &witnesses {
                let row = tron_proto::Witness { address: witness.as_bytes().to_vec(), ..Default::default() };
                WitnessStore::new(state.witnesses.clone()).put(witness, &row).unwrap();
            }
            let root = tmp_checkpoint_root(&format!("final-{leaves_at}-{commits}"));
            let broker = tron_rpc::PubSubBroker::new_arc();
            let mut heads = broker.subscribe_heads();
            let mut driver = driver_with(state.clone(), blocks.clone())
                .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
                .with_checkpoint(tron_chainbase::CheckPointV2::new(&root))
                .with_pubsub(broker.clone())
                .with_pipelined_apply();
            // The blocks after `parent` up to `last`, the odd ones of `odd`.
            let branch = |parent: Option<&Block>, last: i64, odd: usize| {
                let mut id = parent.map_or([0; 32], |block| *block_id_from_block(block).unwrap().as_bytes());
                let from = parent.map_or(1, |block| block.block_header.as_ref().unwrap().raw_data.as_ref().unwrap().number + 1);
                let mut made = Vec::new();
                for num in from..=last {
                    let (witness, key) = [(&ALICE, &ALICE_PRIV), (&bob, &bob_key)][(num as usize + odd) % 2];
                    let block = signed_by(witness, key, num, id);
                    id = *block_id_from_block(&block).unwrap().as_bytes();
                    made.push(block);
                }
                made
            };
            let chain = branch(None, 4, 1);
            let other = branch(Some(&chain[leaves_at - 1]), 5, 0);
            let mut told = || -> Vec<_> { std::iter::from_fn(|| heads.try_recv().ok()).map(|head| head.0["number"].clone()).collect() };
            let id = |block: &Block| block_id_from_block(block).unwrap();

            driver.open_pipeline();
            for block in &chain[..3] {
                assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
            }
            if !commits {
                driver.close_pipeline();
                std::fs::remove_dir_all(&root).unwrap();
                std::fs::write(&root, b"no directory").unwrap();
                driver.open_pipeline();
            }
            assert!(matches!(driver.accept_block(&chain[3], None), AcceptOutcome::Accepted(_)));
            assert_eq!(told(), ["0x1", "0x2", "0x3"]);
            let (last, shorter) = other.split_last().unwrap();
            for block in shorter {
                assert!(matches!(driver.accept_block(block, None), AcceptOutcome::SideFork(_)));
            }
            assert_eq!(told(), [""; 0], "a shorter branch has nothing committed sooner");

            // The recent blocks are in memory, and the store is not asked for them.
            blocks.unreadable(Some(id(&chain[3]).as_bytes()));
            let outcome = driver.accept_block(last, None);
            let shown = broker.filters().last_shown().unwrap().id;
            match (leaves_at, commits) {
                (2, _) => {
                    assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{outcome:?}");
                    assert_eq!((told(), shown), (vec!["0x4".into()], id(&chain[3])));
                    assert_eq!(driver.khaos.head().unwrap().id, id(&chain[3]));
                }
                (_, true) => {
                    assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
                    assert_eq!((told(), shown), (vec!["0x4".into(), "0x4".into(), "0x5".into()], id(last)));
                }
                (_, false) => {
                    assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
                    assert_eq!((told(), shown), (vec![], id(&chain[2])));
                }
            }
            driver.close_pipeline();
            assert_eq!(told(), [""; 0]);
            let head = DynamicPropertiesStore::new(state.dyn_props.clone()).latest_block_header_hash().unwrap().unwrap();
            assert_eq!(BlockId::from_raw(head), shown);
            let _ = std::fs::remove_dir_all(&root);
            let _ = std::fs::remove_file(&root);
        }
    }

    /// The last block, 5, was made by the witness of block 4, so block 3 is the final one
    /// still. A longer branch comes, and something needed to tell whether it holds block 3
    /// cannot be read or is not there: nothing changes, the block is not remembered, and
    /// when it comes again with everything readable it is judged by what is so. A height that is
    /// 0, as a start writes it where it was lost, is worked out anew from the witnesses first.
    /// Witnesses whose last blocks give a lower one, as after a change of the schedule, leave it
    /// as it is (java `DposService.updateSolidBlock`); a height above the last block cannot be.
    #[test]
    fn a_branch_that_cannot_be_judged_changes_nothing_and_is_judged_later() {
        let bob_key = [7u8; 32];
        let public = tron_crypto::signature::public_key_from_private(&bob_key).unwrap();
        let bob = *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes();
        let signers = [(&bob, &bob_key), (&ALICE, &ALICE_PRIV)];
        let id = |block: &Block| block_id_from_block(block).unwrap();
        let faults = ["last block", "final height", "a witness", "old branch", "no old branch", "new branch", "no new branch", "height of 0", "witnesses behind", "witnesses ahead"];
        for (leaves_at, fault) in [2, 3].into_iter().flat_map(|at| faults.map(|fault| (at, fault))) {
            let case = format!("{fault}, leaves at {leaves_at}");
            let (blocks, props, rows) = (Failing::new(), Failing::new(), Failing::new());
            let state = StateBackends { dyn_props: props.clone(), witnesses: rows.clone(), ..mem_state() };
            DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_solidified_block_num(0);
            let witnesses = [ALICE, bob].map(Address::from_raw);
            WitnessScheduleStore::new(state.witness_schedule.clone().unwrap()).save_active(&witnesses).unwrap();
            for witness in &witnesses {
                let row = tron_proto::Witness { address: witness.as_bytes().to_vec(), ..Default::default() };
                WitnessStore::new(state.witnesses.clone()).put(witness, &row).unwrap();
            }
            let broker = tron_rpc::PubSubBroker::new_arc();
            let mut driver = driver_with(state.clone(), blocks.clone())
                .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
                .with_pubsub(broker.clone());
            let mut chain: Vec<Block> = Vec::new();
            for num in 1..=5 {
                let parent = chain.last().map_or([0; 32], |block| *id(block).as_bytes());
                let (witness, key) = signers[num.min(4) as usize % 2];
                chain.push(signed_by(witness, key, num, parent));
            }
            let mut other = chain[..leaves_at].to_vec();
            for num in leaves_at as i64 + 1..=6 {
                let (witness, key) = signers[(num as usize + 1) % 2];
                other.push(signed_by(witness, key, num, *id(other.last().unwrap()).as_bytes()));
            }
            for block in &chain {
                assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
            }
            for block in &other[leaves_at..5] {
                assert!(matches!(driver.accept_block(block, None), AcceptOutcome::SideFork(_)));
            }
            let index = BlockIndexStore::new(state.block_index.clone().unwrap());
            let is_now = |driver: &SyncDriver, chain: &[Block]| {
                for (num, block) in (1..).zip(chain) {
                    assert_eq!(index.get(num).unwrap(), id(block), "{case}");
                }
                assert!(index.get(chain.len() as i64 + 1).is_err(), "{case}");
                let last = id(chain.last().unwrap());
                assert_eq!(driver.resume_head(), Some(last), "{case}");
                assert_eq!(broker.filters().last_shown().unwrap().id, last, "{case}");
                assert_eq!(driver.khaos.head().unwrap().id, last, "{case}");
            };
            is_now(&driver, &chain);
            let final_num = || DynamicPropertiesStore::new(state.dyn_props.clone()).latest_solidified_block_num();
            assert_eq!(final_num(), Some(3));

            // A block of either branch that is no more in memory is looked for in the store.
            let gone = match fault {
                "old branch" | "no old branch" => Some(&chain[3]),
                "new branch" | "no new branch" => Some(&other[3]),
                _ => None,
            };
            let in_memory = gone.map(|block| driver.khaos.get(&id(block)).unwrap());
            if let Some(block) = gone {
                driver.khaos.remove(&id(block));
                assert_eq!(driver.khaos.head().unwrap().id, id(&chain[4]));
            }
            let witness_rows = WitnessStore::new(state.witnesses.clone());
            let last_blocks = |num: i64| {
                for witness in &witnesses {
                    let row = witness_rows.get(witness).unwrap().unwrap();
                    witness_rows.put(witness, &tron_proto::Witness { latest_block_num: num, ..row }).unwrap();
                }
            };
            match (fault, gone) {
                ("witnesses behind", _) => last_blocks(1),
                ("witnesses ahead", _) => last_blocks(6),
                ("last block", _) => props.unreadable(Some(b"latest_block_header_hash")),
                ("final height", _) => props.unreadable(Some(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM)),
                ("a witness", _) => rows.unreadable(Some(&ALICE)),
                ("height of 0", _) => DynamicPropertiesStore::new(props.clone()).save_latest_solidified_block_num(0),
                ("old branch" | "new branch", Some(block)) => blocks.unreadable(Some(id(block).as_bytes())),
                (_, Some(block)) => blocks.delete(id(block).as_bytes()).unwrap(),
                _ => unreachable!(),
            }
            let refusals = if matches!(fault, "height of 0" | "witnesses behind") { 0 } else { 2 };
            for _ in 0..refusals {
                let outcome = driver.accept_block(&other[5], None);
                assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{case}: {outcome:?}");
                assert!(!driver.khaos.contains(&id(&other[5])), "{case}");
                assert_eq!(driver.khaos.head().unwrap().id, id(&chain[4]), "{case}");
                assert_eq!(driver.halt.last_block_is_unknown(), fault == "last block", "{case}");
            }

            for store in [&blocks, &props, &rows] {
                store.unreadable(None);
            }
            if fault == "witnesses ahead" {
                last_blocks(3);
            }
            is_now(&driver, &chain);
            if let Some(block) = gone {
                BlockStore::new(blocks.clone()).put(&id(block), block).unwrap();
                driver.khaos.push(block.clone()).unwrap();
            }
            let outcome = driver.accept_block(&other[5], None);
            assert!(!driver.halt.last_block_is_unknown(), "{case}");
            if leaves_at == 3 {
                assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{case}: {outcome:?}");
                is_now(&driver, &other);
            } else {
                assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{case}: {outcome:?}");
                assert_eq!(final_num(), Some(3), "{case}");
                is_now(&driver, &chain);
            }
            drop(in_memory);
        }
    }

    /// The time of slot 0 of the blocks below.
    const SLOT_0: i64 = 1_700_000_000_000;

    /// The witness whose turn the slot `turn` is by the schedule of [`three_witnesses`], and its key.
    fn on_turn(turn: i64) -> ([u8; 21], [u8; 32]) {
        let key = [ALICE_PRIV, BOB_PRIV, [9; 32]][((SLOT_0 / 3000 + turn) % 3) as usize];
        let public = tron_crypto::signature::public_key_from_private(&key).unwrap();
        (*Address::from_uncompressed_pubkey(&public).unwrap().as_bytes(), key)
    }

    /// A block of the slot `slot`, made by the witness whose turn the slot `turn` is.
    fn block_in(slot: i64, turn: i64, num: i64, parent: &BlockId) -> Block {
        let (address, key) = on_turn(turn);
        let mut block = signed_by(&address, &key, num, *parent.as_bytes());
        block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp = SLOT_0 + slot * 3000;
        sign_block(&mut block, &key).unwrap();
        block
    }

    /// A block for each slot, by its witness, upon `parent`.
    fn blocks_in(slots: &[i64], parent: BlockId) -> Vec<Block> {
        let mut parent = parent;
        let mut made = Vec::new();
        for slot in slots {
            let block = block_in(*slot, *slot, parent.num() as i64 + 1, &parent);
            parent = block_id_from_block(&block).unwrap();
            made.push(block);
        }
        made
    }

    /// The state before the first block of a chain with three witnesses who take turns. The time of its
    /// genesis block is not in it, as in a snapshot of mainnet or of Nile. No maintenance comes.
    fn three_witnesses(dyn_props: Arc<dyn KvBackend>, witness_schedule: Arc<dyn KvBackend>) -> StateBackends {
        let state = StateBackends { dyn_props, witness_schedule: Some(witness_schedule.clone()), ..mem_state() };
        let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
        settings.save_latest_solidified_block_num(0);
        settings.save_state_flag(0);
        settings.save_next_maintenance_time(i64::MAX);
        let mut witnesses = [0, 1, 2].map(|turn| (((SLOT_0 / 3000 + turn) % 3), Address::from_raw(on_turn(turn).0)));
        witnesses.sort_by_key(|(place, _)| *place);
        let witnesses = witnesses.map(|(_, witness)| witness);
        WitnessScheduleStore::new(witness_schedule).save_active(&witnesses).unwrap();
        for witness in &witnesses {
            let row = tron_proto::Witness { address: witness.as_bytes().to_vec(), ..Default::default() };
            WitnessStore::new(state.witnesses.clone()).put(witness, &row).unwrap();
        }
        state
    }

    /// A driver that asks for all a node asks for.
    fn strict_driver(state: &StateBackends, root: &std::path::Path) -> SyncDriver {
        driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(root))
            .with_strict_ref_block_check()
            .with_pipelined_apply()
    }

    /// All a block changes here.
    fn rows_of(state: &StateBackends) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
        [&state.dyn_props, &state.witnesses, &state.accounts, state.block_index.as_ref().unwrap()]
            .map(|store| store.scan_all().unwrap())
            .to_vec()
    }

    fn take(driver: &mut SyncDriver, block: &Block) {
        let outcome = driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
    }

    /// java `DposService.validBlock`: the witness must be the one whose turn the slot is, counted
    /// from the last block, and after a maintenance the two slots that are left out are not counted.
    /// A database from a snapshot has no time of the genesis block; it is 0 then. A block that is
    /// refused leaves nothing, and the right one is taken after it.
    #[test]
    fn a_block_out_of_its_turn_is_refused_also_without_a_genesis_time() {
        // After block 2 in slot 2: the flag of maintenance, the slot, whose turn is taken, and
        // whether that is right.
        let cases = [
            (0, 3, 3, true),
            (0, 3, 4, false),
            (0, 4, 4, true),
            (0, 4, 3, false),
            (0, 2, 2, false),
            (0, 1, 1, false),
            (1, 5, 3, true),
            (1, 5, 5, false),
        ];
        for (flag, slot, turn, right) in cases {
            for (genesis, piped) in [(None, false), (None, true), (Some(0), false), (Some(0), true)] {
                // The flag is set by hand, which a block under commit would write over.
                if piped && flag == 1 {
                    continue;
                }
                let case = format!("flag {flag}, slot {slot}, turn {turn}, genesis {genesis:?}, piped {piped}");
                let state = three_witnesses(mem(), mem());
                let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
                if let Some(time) = genesis {
                    settings.save_genesis_block_timestamp(time);
                }
                let root = tmp_checkpoint_root("turns");
                let mut driver = strict_driver(&state, &root);
                let chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
                let last = block_id_from_block(&chain[1]).unwrap();
                if piped {
                    driver.open_pipeline();
                }
                chain.iter().for_each(|block| take(&mut driver, block));
                if flag == 1 {
                    settings.save_state_flag(1);
                }
                let before = (!piped).then(|| rows_of(&state));

                let outcome = driver.accept_block(&block_in(slot, turn, 3, &last), None);
                match right {
                    true => assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{case}: {outcome:?}"),
                    false => {
                        assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{case}: {outcome:?}");
                        assert_eq!(driver.executed_head().unwrap(), Some(last), "{case}");
                        if let Some(before) = before {
                            assert!(rows_of(&state) == before, "{case}: a refused block has left something");
                        }
                        let (slot, turn) = if flag == 1 { (6, 4) } else { (5, 5) };
                        take(&mut driver, &block_in(slot, turn, 3, &last));
                    }
                }
                driver.close_pipeline();
                assert_eq!(settings.latest_block_header_number(), Some(3), "{case}");
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// The first block of all is before any turn: java asks nothing of it, whether the genesis block
    /// is the last block or there is none yet.
    #[test]
    fn the_first_block_may_be_of_any_witness() {
        for with_genesis in [false, true] {
            let state = three_witnesses(mem(), mem());
            let genesis = BlockId::from_raw([0; 32]);
            if with_genesis {
                let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
                settings.save_latest_block_header_number(0);
                settings.save_latest_block_header_hash(genesis.as_bytes());
                settings.save_latest_block_header_timestamp(SLOT_0);
                BlockIndexStore::new(state.block_index.clone().unwrap()).put(&genesis).unwrap();
            }
            for turn in [7, 8, 9] {
                let state = StateBackends {
                    dyn_props: copy_of(&state.dyn_props),
                    witnesses: copy_of(&state.witnesses),
                    block_index: state.block_index.as_ref().map(copy_of),
                    accounts: mem(),
                    ..state.clone()
                };
                let root = tmp_checkpoint_root("first");
                take(&mut strict_driver(&state, &root), &block_in(7, turn, 1, &genesis));
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// The votes turn the schedule round at a maintenance. The block after it, two slots left out, is of
    /// the witness whose turn it is by the new schedule, also while the commit of the maintenance is still
    /// under way and the store has the old one; the one of the old schedule is refused.
    #[test]
    fn the_block_after_a_maintenance_is_judged_by_the_new_schedule() {
        let begin = |schedule: Arc<dyn KvBackend>| {
            let state = three_witnesses(mem(), schedule);
            let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
            settings.put_long(b"MAINTENANCE_TIME_INTERVAL", 21_600_000);
            settings.save_next_maintenance_time(SLOT_0 + 3 * 3000);
            let old = schedule_of(&state);
            let votes = (1..).zip(&old).map(|(vote_count, witness)| tron_proto::Vote {
                vote_address: witness.as_bytes().to_vec(),
                vote_count,
            });
            let votes = tron_proto::Votes { address: ALICE.to_vec(), new_votes: votes.collect(), ..Default::default() };
            tron_chainbase::VotesStore::new(state.votes.clone()).put(&Address::from_raw(ALICE), &votes).unwrap();
            for witness in &old {
                let account = tron_proto::Account { address: witness.as_bytes().to_vec(), ..Default::default() };
                tron_chainbase::AccountStore::new(state.accounts.clone()).put(witness, &account).unwrap();
            }
            (state, old)
        };
        fn schedule_of(state: &StateBackends) -> Vec<Address> {
            WitnessScheduleStore::new(state.witness_schedule.clone().unwrap()).load_active().unwrap().unwrap()
        }
        let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
        let last = block_id_from_block(&chain[2]).unwrap();

        // What the maintenance makes of it, committed.
        let (state, old) = begin(mem());
        let root = tmp_checkpoint_root("turned");
        let mut driver = strict_driver(&state, &root);
        chain.iter().for_each(|block| take(&mut driver, block));
        let new = schedule_of(&state);
        assert_eq!(new, old.iter().rev().copied().collect::<Vec<_>>(), "the votes turn it round");
        assert_eq!(DynamicPropertiesStore::new(state.dyn_props.clone()).state_flag(), 1);
        let _ = std::fs::remove_dir_all(&root);

        // Slot 6 is the first one after the pause, slot 7 the second: the turn goes on from slot 3.
        let (slot, place) = [(6, 4), (7, 5)]
            .map(|(slot, turn)| (slot, ((SLOT_0 / 3000 + turn) % 3) as usize))
            .into_iter()
            .find(|(_, place)| old[*place] != new[*place])
            .unwrap();
        let by = |witness: &Address| {
            let turn = (0..3).find(|turn| on_turn(*turn).0 == *witness.as_bytes()).unwrap();
            block_in(slot, turn, 4, &last)
        };
        for piped in [false, true] {
            // The schedule is written only when nobody has this.
            let writes = Arc::new(std::sync::Mutex::new(()));
            let waits = writes.clone();
            let (state, _) = begin(Asking::new(mem(), move |asks| {
                if let Asks::Write(_) = asks {
                    drop(waits.lock());
                }
                Ok(())
            }));
            let root = tmp_checkpoint_root("turned");
            let mut driver = strict_driver(&state, &root);
            if piped {
                driver.open_pipeline();
            }
            chain[..2].iter().for_each(|block| take(&mut driver, block));
            let held = piped.then(|| writes.lock().unwrap());
            take(&mut driver, &chain[2]);
            assert_eq!(schedule_of(&state), if piped { &old[..] } else { &new[..] }, "piped {piped}");
            let judged = |witness: &Address| driver.validate_block_consensus_gate(&by(witness), Some(last));
            assert!(matches!(judged(&old[place]), Err(NotApplied::Refused(_))), "piped {piped}");
            assert!(judged(&new[place]).is_ok(), "piped {piped}");
            drop(held);
            let outcome = driver.accept_block(&by(&old[place]), None);
            assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "piped {piped}: {outcome:?}");
            take(&mut driver, &by(&new[place]));
            driver.close_pipeline();
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    fn copy_of(store: &Arc<dyn KvBackend>) -> Arc<dyn KvBackend> {
        let copy = mem();
        for (key, value) in store.scan_all().unwrap() {
            copy.put(&key, &value).unwrap();
        }
        copy
    }

    /// What tells the slot of the next block cannot be read, or is lost: that is no fault of the block
    /// and does not let it pass either. When it is there again the same block is taken.
    #[test]
    fn a_slot_that_cannot_be_told_is_a_fault_of_the_stores() {
        use tron_chainbase::dynamic_properties_keys as keys;
        // The key, and whether a chain that has begun must have it.
        let settings = [
            (keys::LATEST_BLOCK_HEADER_NUMBER, true),
            (keys::LATEST_BLOCK_HEADER_TIMESTAMP, true),
            (keys::STATE_FLAG, true),
            (keys::GENESIS_BLOCK_TIMESTAMP, false),
            (keys::CONSENSUS_LOGIC_OPTIMIZATION, false),
        ];
        let schedule = [(tron_chainbase::witness_schedule_keys::ACTIVE_WITNESSES, true)];
        for (of_schedule, (key, needed)) in
            settings.map(|row| (false, row)).into_iter().chain(schedule.map(|row| (true, row)))
        {
            for lost in [false, true] {
                if lost && !needed {
                    continue;
                }
                let case = format!("{}, lost: {lost}", String::from_utf8_lossy(key));
                let (props, schedule) = (Failing::new(), Failing::new());
                let state = three_witnesses(props.clone(), schedule.clone());
                let root = tmp_checkpoint_root("unread");
                let mut driver = strict_driver(&state, &root);
                let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
                chain[..2].iter().for_each(|block| take(&mut driver, block));
                let last = block_id_from_block(&chain[1]).unwrap();

                let store = if of_schedule { schedule } else { props };
                let value = store.get(key).unwrap();
                match lost {
                    true => store.delete(key).unwrap(),
                    false => store.unreadable(Some(key)),
                }
                let outcome = driver.accept_block(&chain[2], None);
                assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{case}: {outcome:?}");
                assert!(!driver.halt.is_set(), "{case}");

                store.unreadable(None);
                if let Some(value) = value {
                    store.put(key, &value).unwrap();
                }
                assert_eq!(driver.executed_head().unwrap(), Some(last), "{case}");
                take(&mut driver, &chain[2]);
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// A store that is asked for one row fails as long as `fails` says, and counts how often it was asked.
    #[derive(Default)]
    struct Fault {
        fails: std::sync::atomic::AtomicUsize,
        asked: std::sync::atomic::AtomicUsize,
    }

    impl Fault {
        fn over(self: &Arc<Self>, row: &'static [u8]) -> Arc<dyn KvBackend> {
            use std::sync::atomic::Ordering::SeqCst;
            let fault = self.clone();
            Asking::new(mem(), move |asks| {
                if !matches!(asks, Asks::Get(key) if key == row) {
                    return Ok(());
                }
                fault.asked.fetch_add(1, SeqCst);
                match fault.fails.fetch_update(SeqCst, SeqCst, |left| left.checked_sub(1)) {
                    Ok(_) => Err(tron_chainbase::KvError::Backend("a bad sector".into())),
                    Err(_) => Ok(()),
                }
            })
        }
        /// The next `times` times.
        fn fails(&self, times: usize) {
            self.fails.store(times, std::sync::atomic::Ordering::SeqCst);
            self.asked.store(0, std::sync::atomic::Ordering::SeqCst);
        }
        fn asked(&self) -> usize {
            self.asked.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    const SIGNERS: &[u8] = b"ALLOW_MULTI_SIGN";

    /// What the loop does with a block that has come over a single connection.
    fn comes_alone(driver: &mut SyncDriver, block: &Block, leads: bool) -> BlockDisposition {
        use prost::Message as _;
        let raw = Bytes::from(block.encode_to_vec());
        let num = block_id_from_block(block).unwrap().num() as i64;
        let disposition = driver.apply_block(block, raw.clone(), num, "p", &mut None, &mut 0);
        if matches!(disposition, BlockDisposition::StorageFailed(_)) {
            driver.keep_for_later(block.clone(), raw, leads);
        }
        disposition
    }

    const LONG: Duration = Duration::from_secs(3600);

    /// While a store fails the peer sends the same blocks over and over. They are not tried in the pause
    /// and do not put off its end, each is kept once, in its order, and is applied when the store works,
    /// without being sent again. What does not link is not kept, nor by one who does not lead.
    #[test]
    fn blocks_that_keep_coming_do_not_put_off_the_next_try() {
        let fault = Arc::new(Fault::default());
        let state = three_witnesses(fault.over(SIGNERS), mem());
        let root = tmp_checkpoint_root("again");
        let mut driver = strict_driver(&state, &root);
        let chain = blocks_in(&[1, 2, 3, 4], BlockId::from_raw([0; 32]));
        assert!(matches!(comes_alone(&mut driver, &chain[0], true), BlockDisposition::Applied));
        crate::critical_notifications::sent::take();

        fault.fails(1);
        assert!(matches!(comes_alone(&mut driver, &chain[1], false), BlockDisposition::StorageFailed(_)));
        driver.halt.end_pause(LONG);
        let ends = driver.halt.pause_ends();
        assert_eq!((fault.asked(), driver.ready_orphans.len()), (1, 0));
        let mut unknown = [9; 32];
        unknown[..8].copy_from_slice(&8u64.to_be_bytes());
        let stranger = &blocks_in(&[9], BlockId::from_raw(unknown))[0];
        for _ in 0..50 {
            for block in [&chain[1], &chain[2], &chain[3], stranger] {
                assert!(matches!(comes_alone(&mut driver, block, true), BlockDisposition::StorageFailed(_)));
            }
            assert_eq!(driver.refeed_alone(), 0);
        }
        assert_eq!((fault.asked(), driver.halt.pause_ends()), (1, ends), "it was tried in the pause");
        let waiting: Vec<_> = driver.ready_orphans.iter().map(|(block, _)| block_id_from_block(block).unwrap()).collect();
        let sent: Vec<_> = chain[1..].iter().map(|block| block_id_from_block(block).unwrap()).collect();
        assert_eq!(waiting, sent);

        driver.halt.end_pause(Duration::ZERO);
        while driver.refeed_alone() > 0 {}
        assert_eq!(driver.executed_head().unwrap(), Some(sent[2]));
        assert!(driver.ready_orphans.is_empty() && driver.halt.pause_ends().is_none());
        assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"]);
        assert!(driver.fork_reject_strikes.is_empty());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// After a start the tree of blocks is empty, and the index, which would tell that a block links, is what
    /// cannot be read. The block is kept all the same, and so are a few strangers: they are let go when they
    /// are tried.
    #[test]
    fn a_block_is_kept_when_nobody_can_tell_whether_it_links() {
        static SECOND: [u8; 8] = 2i64.to_be_bytes();
        let fault = Arc::new(Fault::default());
        let state = StateBackends { block_index: Some(fault.over(&SECOND)), ..three_witnesses(mem(), mem()) };
        let root = tmp_checkpoint_root("unseen");
        let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
        chain[..2].iter().for_each(|block| take(&mut strict_driver(&state, &root), block));

        let mut driver = strict_driver(&state, &root);
        fault.fails(usize::MAX);
        assert!(matches!(comes_alone(&mut driver, &chain[2], true), BlockDisposition::StorageFailed(_)));
        assert!(fault.asked() > 0);
        assert_eq!(driver.ready_orphans.len(), 1, "the only copy of the block is gone");
        let mut unknown = [7; 32];
        unknown[..8].copy_from_slice(&2u64.to_be_bytes());
        for turn in 0..2 * KEPT_UNSEEN as i64 {
            let stranger = block_in(4 + turn, turn, 3, &BlockId::from_raw(unknown));
            comes_alone(&mut driver, &stranger, true);
        }
        assert_eq!(driver.ready_orphans.len(), KEPT_UNSEEN);

        fault.fails(0);
        driver.halt.end_pause(Duration::ZERO);
        while driver.refeed_alone() > 0 {}
        assert_eq!(driver.executed_head().unwrap(), Some(block_id_from_block(&chain[2]).unwrap()));
        assert!(driver.ready_orphans.is_empty() && !driver.halt.is_set());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Ten failures in a row with a block of the pool: it stays there, one event is told, and nobody is to
    /// blame. The next row of failures is told again.
    #[test]
    fn a_block_of_the_pool_is_tried_until_the_store_works() {
        use prost::Message as _;
        let fault = Arc::new(Fault::default());
        let state = three_witnesses(fault.over(SIGNERS), mem());
        let root = tmp_checkpoint_root("pool-again");
        let pool = Arc::new(SyncFetchPool::new());
        let mut driver = strict_driver(&state, &root).with_fetch_pool(pool.clone());
        let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
        take(&mut driver, &chain[0]);
        crate::critical_notifications::sent::take();
        let (mut prev, mut time) = (None, 0);
        for block in &chain[1..] {
            let id = block_id_from_block(block).unwrap();
            let num = id.num() as i64;
            pool.push_wants([(num, *id.as_bytes())]);
            pool.claim(1, i64::MAX, 1, 100, Duration::from_secs(60), |_| false);
            pool.deliver(*id.as_bytes(), block.encode_to_vec());
            let mut expected: std::collections::VecDeque<[u8; 32]> = [*id.as_bytes()].into();
            fault.fails(10);
            for number in 1..=10 {
                for _ in 0..3 {
                    assert_eq!(driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut time), 0);
                    assert_eq!(fault.asked(), number, "one try, and none in the pause");
                    driver.halt.end_pause(LONG);
                }
                driver.halt.end_pause(Duration::ZERO);
                assert_eq!((pool.locate(id.as_bytes()), expected.len()), ("ready", 1));
            }
            assert_eq!(driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut time), 1);
            assert_eq!(driver.head_number(), num);
            assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"]);
            assert!(!driver.halt.is_set() && driver.fork_reject_strikes.is_empty());
        }
        let _ = std::fs::remove_dir_all(&root);
    }

    /// In the pipeline a block that is taken is not committed yet: it does not end a row of failures.
    /// Its commit does.
    #[test]
    fn a_block_under_commit_does_not_end_a_row_of_failures() {
        let fault = Arc::new(Fault::default());
        let state = three_witnesses(fault.over(SIGNERS), mem());
        let root = tmp_checkpoint_root("piped-again");
        let mut driver = strict_driver(&state, &root);
        let chain = blocks_in(&[1, 2, 3, 4], BlockId::from_raw([0; 32]));
        crate::critical_notifications::sent::take();
        driver.open_pipeline();
        take(&mut driver, &chain[0]);
        fault.fails(1);
        // Block 1 is under commit, and its end says nothing of the store that has failed.
        assert!(matches!(driver.accept_block(&chain[1], None), AcceptOutcome::StorageFailed(_)));
        driver.close_pipeline();
        assert_eq!(driver.head_number(), 1);
        assert!(driver.halt.pause_ends().is_some());
        driver.halt.end_pause(Duration::ZERO);
        driver.open_pipeline();
        take(&mut driver, &chain[1]);
        assert!(driver.halt.pause_ends().is_some(), "block 2 is not committed yet");
        driver.close_pipeline();
        assert!(driver.halt.pause_ends().is_none());
        assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"]);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// While the chain changes to a branch of three blocks a store fails, twice. The chain goes back each
    /// time, and the whole branch waits, each block of it once. It is taken without being sent again.
    #[test]
    fn a_branch_is_tried_again_as_a_whole() {
        let fault = Arc::new(Fault::default());
        let state = three_witnesses(fault.over(tron_chainbase::dynamic_properties_keys::STATE_FLAG), mem());
        let root = tmp_checkpoint_root("branch-again");
        let mut driver = strict_driver(&state, &root);
        let id = |block: &Block| block_id_from_block(block).unwrap();
        let chain = blocks_in(&[1, 2, 3, 4], BlockId::from_raw([0; 32]));
        chain.iter().for_each(|block| take(&mut driver, block));
        let branch = blocks_in(&[5, 6, 7], id(&chain[1]));
        for block in &branch[..2] {
            let outcome = driver.accept_block(block, None);
            assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{outcome:?}");
        }
        let before = rows_of(&state);
        crate::critical_notifications::sent::take();
        fault.fails(1);
        let outcome = driver.accept_block(&branch[2], None);
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
        for number in 1..=2 {
            assert_eq!(driver.executed_head().unwrap(), Some(id(&chain[3])));
            assert!(rows_of(&state) == before, "the old branch is not as it was");
            let waiting: Vec<_> = driver.ready_orphans.iter().map(|(block, _)| id(block)).collect();
            assert_eq!(waiting, branch.iter().map(id).collect::<Vec<_>>());
            if number == 1 {
                fault.fails(1);
                driver.halt.end_pause(Duration::ZERO);
                assert_eq!(driver.refeed_ready_orphans_if_any(), 3);
                assert_eq!(fault.fails.load(std::sync::atomic::Ordering::SeqCst), 0, "the second try has failed as well");
            }
        }
        driver.halt.end_pause(Duration::ZERO);
        while driver.refeed_alone() > 0 {}
        assert_eq!(driver.executed_head().unwrap(), Some(id(&branch[2])));
        assert!(driver.ready_orphans.is_empty() && !driver.halt.is_set());
        assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"]);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The same with time for one block at a time, and a store that fails in every change to the branch, but not on
    /// the way back from it, which would stop the node. In all these rounds nothing is
    /// progress, by which a silent peer would stay for ever: with a single connection, with a pool, and with the
    /// branch delivered by the pool. When the store works the branch is taken, though no round said that more waits.
    #[test]
    fn a_branch_tried_block_by_block_is_no_progress_until_it_is_taken() {
        use prost::Message as _;
        for way in ["alone", "beside a pool", "from the pool"] {
            let fault = Arc::new(Fault::default());
            let state = three_witnesses(fault.over(tron_chainbase::dynamic_properties_keys::STATE_FLAG), mem());
            let root = tmp_checkpoint_root("branch-by-block");
            let pool = Arc::new(SyncFetchPool::new());
            let mut driver = strict_driver(&state, &root).with_fetch_pool(pool.clone());
            driver.refeed_budget = Duration::ZERO;
            let id = |block: &Block| block_id_from_block(block).unwrap();
            let chain = blocks_in(&[1, 2, 3, 4], BlockId::from_raw([0; 32]));
            chain.iter().for_each(|block| take(&mut driver, block));
            let branch = blocks_in(&[5, 6, 7], id(&chain[1]));
            let mut expected = std::collections::VecDeque::new();
            if way == "from the pool" {
                for block in &branch {
                    let id = *id(block).as_bytes();
                    pool.push_wants([(BlockId::from_raw(id).num() as i64, id)]);
                    pool.claim(1, i64::MAX, 1, 100, Duration::from_secs(60), |_| false);
                    pool.deliver(id, block.encode_to_vec());
                    expected.push_back(id);
                }
            } else {
                for block in &branch[..2] {
                    assert!(matches!(driver.accept_block(block, None), AcceptOutcome::SideFork(_)));
                }
                fault.fails(1);
                assert!(matches!(driver.accept_block(&branch[2], None), AcceptOutcome::StorageFailed(_)));
            }
            let mut round = |driver: &mut SyncDriver| {
                driver.halt.end_pause(Duration::ZERO);
                match way {
                    "alone" => driver.refeed_alone(),
                    _ => driver.drain_pool(&pool, &mut expected, "p", &mut None, &mut 0),
                }
            };
            let (mut renewed, mut failed) = (0, 0);
            for _ in 0..30 {
                fault.fails(1);
                renewed += round(&mut driver);
                failed += usize::from(fault.fails.load(std::sync::atomic::Ordering::SeqCst) == 0);
                assert!(!driver.halt.is_set(), "{way}");
            }
            assert_eq!(renewed, 0, "{way}");
            assert!(failed >= 5, "{way}: the change of branch has failed {failed} times");
            assert_eq!(driver.executed_head().unwrap(), Some(id(&chain[3])), "{way}");
            assert_eq!(driver.ready_orphans.len(), 3, "{way}");

            fault.fails(0);
            let mut renewed = 0;
            for _ in 0..30 {
                renewed += round(&mut driver);
            }
            assert_eq!((driver.executed_head().unwrap(), renewed), (Some(id(&branch[2])), 3), "{way}");
            assert!(driver.ready_orphans.is_empty() && !driver.halt.is_set(), "{way}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// A node that makes its blocks and takes those of others: a driver and a producer over the same stores,
    /// with one lock. Blocks 1 and 2 are there, and block 3 is the producer's.
    fn with_a_producer(state: &StateBackends, root: &std::path::Path) -> (SyncDriver, crate::sr_runtime::SrRuntime) {
        let lead = Arc::new(SyncLeadership::new());
        let mut driver = strict_driver(state, root).with_leadership(lead.clone());
        blocks_in(&[1, 2], BlockId::from_raw([0; 32])).iter().for_each(|block| take(&mut driver, block));
        let producer = a_producer(state, &driver, lead, root);
        (driver, producer)
    }

    /// The producer of slot 3, over the stores of `driver`.
    fn a_producer(
        state: &StateBackends,
        driver: &SyncDriver,
        lead: Arc<SyncLeadership>,
        root: &std::path::Path,
    ) -> crate::sr_runtime::SrRuntime {
        use crate::sr_runtime::{SrIdentity, SrRuntime};
        let config = crate::config::WitnessConfig { key_hex: Some(hex::encode(on_turn(3).1)), ..Default::default() };
        let producer = SrRuntime::new(
            state.clone(),
            driver.blocks_backend.clone(),
            state.witness_schedule.clone().unwrap(),
            driver.khaos().clone(),
            driver.undo_store.clone().unwrap(),
            Arc::new(TxMempool::new(tron_mempool::MempoolConfig::default())),
            SrIdentity::from_config(&config).unwrap(),
            10,
        );
        producer.with_checkpoint(tron_chainbase::CheckPointV2::new(root)).with_shared_chain(lead)
    }

    /// What tells the slot of the next block cannot be read, or is lost, when the producer asks. It asks
    /// under the lock of the drivers: they go on with the same lock, their next try is not put off, and of
    /// all failures one event is told. When it is there again the block is made, and the next one is taken.
    #[test]
    fn a_producer_that_cannot_read_its_slot_disturbs_no_driver() {
        use tron_chainbase::dynamic_properties_keys as keys;
        // The key, and whether a chain that has begun must have it.
        let rows = [
            (keys::LATEST_BLOCK_HEADER_NUMBER, true),
            (keys::LATEST_BLOCK_HEADER_TIMESTAMP, true),
            (keys::GENESIS_BLOCK_TIMESTAMP, false),
            (keys::STATE_FLAG, true),
            (tron_chainbase::witness_schedule_keys::ACTIVE_WITNESSES, true),
        ];
        for (key, needed) in rows {
            for lost in [false, true] {
                if lost && !needed {
                    continue;
                }
                let case = format!("{}, lost: {lost}", String::from_utf8_lossy(key));
                let fault = Arc::new(Fault::default());
                let of_schedule = key == tron_chainbase::witness_schedule_keys::ACTIVE_WITNESSES;
                let store = fault.over(key);
                let state = match of_schedule {
                    true => three_witnesses(mem(), store.clone()),
                    false => three_witnesses(store.clone(), mem()),
                };
                let root = tmp_checkpoint_root("no-slot");
                let (mut driver, producer) = with_a_producer(&state, &root);
                let halt = driver.halt.clone();
                let attempt = || {
                    let now = SLOT_0 + 3 * 3000;
                    let made = || producer.try_produce_from(i64::MIN, now, Instant::now());
                    std::panic::catch_unwind(std::panic::AssertUnwindSafe(made)).expect("the attempt has panicked")
                };
                crate::critical_notifications::sent::take();
                let row = store.get(key).unwrap();
                if lost {
                    store.delete(key).unwrap();
                } else {
                    fault.fails(3);
                }
                for _ in 0..2 {
                    let made = attempt().map(|made| made.map(|made| made.block_num));
                    assert!(matches!(made, Err(crate::sr_runtime::SrRuntimeError::Storage(_))), "{case}: {made:?}");
                    assert!(!halt.pauses() && !halt.is_set(), "{case}: the drivers wait");
                }
                let of_last = key == keys::LATEST_BLOCK_HEADER_NUMBER;
                let event = if of_last { "node_last_block_unknown" } else { "node_store_failing" };
                assert_eq!(crate::critical_notifications::sent::take(), [event], "{case}");

                // A driver waits after a failure of its own.
                halt.store_failed(3, "a full disk", None);
                halt.end_pause(LONG);
                let ends = halt.pause_ends();
                assert!(attempt().is_err(), "{case}");
                assert_eq!(halt.pause_ends(), ends, "{case}: the producer has put it off");
                halt.end_pause(Duration::ZERO);

                if let Some(row) = row.filter(|_| lost) {
                    store.put(key, &row).unwrap();
                }
                crate::critical_notifications::sent::take();
                let made = attempt().unwrap().unwrap_or_else(|| panic!("{case}: no block is made"));
                assert_eq!((made.block_num, crate::critical_notifications::sent::take()), (3, Vec::new()), "{case}");
                assert!(halt.pause_ends().is_none(), "{case}");
                let next = &blocks_in(&[4], made.block_id)[0];
                let outcome = driver.accept_block_synced(next, None);
                assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{case}: {outcome:?}");
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// Whether swaps are taken cannot be read: that is no answer about the transaction, and not kept.
    #[test]
    fn a_swap_is_not_judged_while_the_setting_cannot_be_read() {
        use tron_proto::transaction::{contract::ContractType, Contract, Raw};
        let fault = Arc::new(Fault::default());
        let settings = fault.over(tron_chainbase::dynamic_properties_keys::ALLOW_HARDEN_EXCHANGE_CALCULATION);
        let state = three_witnesses(settings, mem());
        let swap = Contract { r#type: ContractType::ExchangeTransactionContract as i32, ..Default::default() };
        let tx = tron_proto::Transaction {
            raw_data: Some(Raw { contract: vec![swap], ..Default::default() }),
            ..Default::default()
        };
        let candidate = tron_executor::Candidate { tx: &tx, raw_data: &[], tx_id: [1; 32] };
        let gate = crate::sr_runtime::ProducerGate::new(&state, 2);
        fault.fails(1);
        assert!(matches!(gate.ask(&candidate), tron_executor::Gate::Fault(_)));
        for _ in 0..2 {
            assert!(matches!(gate.ask(&candidate), tron_executor::Gate::Refuse(why) if why == tron_executor::SWAP_REFUSED));
        }
        assert_eq!(fault.asked(), 2, "read once for all candidates");
    }

    /// The height of the last block cannot be read once: before a block of the pool is tried, or after one was
    /// refused. The block stays or is fetched again, one event is told, the window of the pipeline is closed,
    /// and the next try has the lock.
    #[test]
    fn a_height_that_is_not_read_leaves_the_pool_and_the_lock_as_they_were() {
        use prost::Message as _;
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        use tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER;
        // The read of this number fails, counted from 1.
        let (asked, fails_at) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let (count, at) = (asked.clone(), fails_at.clone());
        let props = Asking::new(mem(), move |asks| match asks {
            Asks::Get(LATEST_BLOCK_HEADER_NUMBER) if count.fetch_add(1, SeqCst) + 1 == at.load(SeqCst) => {
                Err(tron_chainbase::KvError::Backend("a bad sector".into()))
            }
            _ => Ok(()),
        });
        let fails = |number: usize| {
            asked.store(0, SeqCst);
            fails_at.store(number, SeqCst);
        };
        let state = three_witnesses(props, mem());
        let root = tmp_checkpoint_root("no-height");
        let pool = Arc::new(SyncFetchPool::new());
        let lead = Arc::new(SyncLeadership::new());
        let mut driver = strict_driver(&state, &root).with_fetch_pool(pool.clone()).with_leadership(lead);
        let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
        fails(1);
        assert_eq!(driver.head_number(), -1, "nothing is known yet");
        take(&mut driver, &chain[0]);
        assert_eq!(driver.head_number(), 1);
        fails(1);
        assert_eq!(driver.head_number(), 1, "as it was read before");
        crate::critical_notifications::sent::take();

        let (mut prev, mut time) = (None, 0);
        let mut drain = |driver: &mut SyncDriver, expected: &mut std::collections::VecDeque<[u8; 32]>| {
            let drained = || driver.drain_pool(&pool, expected, "p", &mut prev, &mut time);
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(drained)).expect("the drain has panicked")
        };
        let deliver = |peer: u64, num: i64, id: [u8; 32], block: &Block| {
            pool.push_wants([(num, id)]);
            assert_eq!(pool.claim(peer, i64::MAX, 1, 100, Duration::from_secs(60), |_| false), [id]);
            pool.deliver(id, block.encode_to_vec());
        };
        // That a block is no good is told once a height, by whichever test comes first.
        let told = || {
            let mut told = crate::critical_notifications::sent::take();
            told.retain(|code| *code != "node_block_not_applied");
            told
        };
        let failed_once = |driver: &SyncDriver, what: &str| {
            assert!(driver.halt.pauses() && !driver.halt.is_set() && !driver.pipeline_open, "{what}");
            assert_eq!(told(), ["node_store_failing"], "{what}");
            driver.halt.end_pause(Duration::ZERO);
        };

        // The first read of all is the one before the block is tried.
        let id = *block_id_from_block(&chain[1]).unwrap().as_bytes();
        deliver(1, 2, id, &chain[1]);
        let mut expected: std::collections::VecDeque<[u8; 32]> = [id].into();
        fails(1);
        assert_eq!(drain(&mut driver, &mut expected), 0);
        assert_eq!((asked.load(SeqCst), pool.locate(&id), expected.len()), (1, "ready", 1));
        failed_once(&driver, "before a block");
        assert_eq!(drain(&mut driver, &mut expected), 1);
        assert_eq!((driver.head_number(), expected.len()), (2, 0));
        assert!(driver.halt.pause_ends().is_none(), "the committed block ends the row of failures");

        // A block whose transactions are not those its header tells of. The last read of the height is the
        // one after it was refused.
        let mut bad = chain[2].clone();
        bad.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = vec![0xaa; 32];
        let bad_id = *block_id_from_block(&bad).unwrap().as_bytes();
        deliver(2, 3, bad_id, &bad);
        let mut expected: std::collections::VecDeque<[u8; 32]> = [bad_id].into();
        fails(0);
        assert_eq!(drain(&mut driver, &mut expected), 0);
        let last_read = asked.load(SeqCst);
        assert!(last_read > 1 && told().is_empty());
        deliver(3, 3, bad_id, &bad);
        fails(last_read);
        assert_eq!(drain(&mut driver, &mut expected), 0);
        assert_eq!(asked.load(SeqCst), last_read);
        assert_eq!((pool.locate(&bad_id), expected.front()), ("want", Some(&bad_id)));
        failed_once(&driver, "after a refused block");
        take(&mut driver, &chain[2]);
        assert!(driver.halt.pause_ends().is_none());

        // The start asks once, and must know it.
        fails(1);
        driver.seed_solidified_from_disk();
        assert!(driver.halt.is_set());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// After a change of branch the transactions go back to the pool, which judges them by the state. A read that
    /// fails there costs the transaction it was for; while it goes on failing none comes back. The pool works again
    /// with the next read that does.
    #[test]
    fn a_pool_that_cannot_judge_does_not_break_a_change_of_branch() {
        let fault = Arc::new(Fault::default());
        let settings = DynamicPropertiesStore::new(fault.over(b"TOTAL_SIGN_NUM"));
        let pool = TxMempool::new(tron_mempool::MempoolConfig::default()).with_properties(settings);
        let raw = tron_proto::transaction::Raw { contract: vec![Default::default()], ..Default::default() };
        let tx = tron_proto::Transaction { raw_data: Some(raw), ..Default::default() };
        let block = Block { transactions: vec![tx.clone(), tx], ..Default::default() };
        fault.fails(1);
        let given = || super::give_back(&pool, &block, None, &Default::default());
        let given = std::panic::catch_unwind(std::panic::AssertUnwindSafe(given));
        assert_eq!(given.ok(), Some((0, 2)), "both are asked for, and the pool takes neither");
        assert_eq!((fault.asked(), pool.pending_count()), (2, 0));

        let give = || std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| super::give_back(&pool, &block, None, &Default::default())));
        fault.fails(usize::MAX);
        for asked in [2, 4] {
            assert_eq!((give().ok(), fault.asked()), (Some((0, 2)), asked));
        }
        // What it says of them now is its own judgement, given without a panic.
        fault.fails(0);
        let raw = prost::Message::encode_to_vec(&block.transactions[0]);
        let judged = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pool.take_back(&raw)));
        assert!(matches!(judged, Ok(Err(MempoolError::NoSignatures))), "{judged:?}");
        assert_eq!((give().ok(), fault.asked()), (Some((0, 2)), 3));
    }

    /// Settings that do not take the final height as often as `fails` says, and all else.
    fn refusing_the_final_height(fails: &Arc<std::sync::atomic::AtomicUsize>) -> Arc<dyn KvBackend> {
        use std::sync::atomic::Ordering::SeqCst;
        let left = fails.clone();
        Asking::new(mem(), move |asks| match asks {
            Asks::Write([tron_chainbase::WriteOp::Put(key, _)])
                if key == tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM
                    && left.fetch_update(SeqCst, SeqCst, |left| left.checked_sub(1)).is_ok() =>
            {
                Err(a_full_disk())
            }
            _ => Ok(()),
        })
    }

    /// A schedule in which, from block `at` on, a witness whose last block is old has the place of `out`. What is
    /// reckoned falls with that block, as after a maintenance.
    struct Turned {
        rows: Arc<dyn KvBackend>,
        settings: Arc<dyn KvBackend>,
        at: i64,
        out: [u8; 21],
        /// How often it cannot be read while block `unread_at` is the last one.
        unread: std::sync::atomic::AtomicUsize,
        unread_at: std::sync::atomic::AtomicI64,
    }

    /// The witness who comes in.
    const OLD: [u8; 21] = [0x41; 21];

    impl Turned {
        fn over(settings: &Arc<dyn KvBackend>, at: i64, out: [u8; 21]) -> Arc<Self> {
            Arc::new(Self { rows: mem(), settings: settings.clone(), at, out, unread: 0.into(), unread_at: (at - 1).into() })
        }
    }

    impl KvBackend for Turned {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            use std::sync::atomic::Ordering::SeqCst;
            let last = DynamicPropertiesStore::new(self.settings.clone()).latest_block_header_number().unwrap_or(0);
            if last == self.unread_at.load(SeqCst) && self.unread.fetch_update(SeqCst, SeqCst, |left| left.checked_sub(1)).is_ok() {
                return Err(tron_chainbase::KvError::Backend("a bad sector".into()));
            }
            let mut row = self.rows.get(key)?;
            if let Some(row) = row.as_mut().filter(|_| last >= self.at) {
                let place = row.windows(21).position(|witness| witness == self.out).expect("it is in the schedule");
                row[place..place + 21].copy_from_slice(&OLD);
            }
            Ok(row)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.rows.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.rows.delete(key)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.rows.scan_all()
        }
    }

    /// The last block of [`OLD`] is `num`.
    fn an_old_witness(state: &StateBackends, num: i64) {
        let row = tron_proto::Witness { address: OLD.to_vec(), latest_block_num: num, ..Default::default() };
        WitnessStore::new(state.witnesses.clone()).put(&Address::from_raw(OLD), &row).unwrap();
    }

    fn final_num_of(state: &StateBackends) -> Option<i64> {
        DynamicPropertiesStore::new(state.dyn_props.clone()).latest_solidified_block_num()
    }

    /// Block 4 makes block 2 final, and that cannot be written or read. With block 5 the schedule changes, and block 1
    /// alone would be reckoned. Block 5 waits until the height is written, by the pause of a failing store and with one
    /// event. After a stop the replay of block 5 writes the height first too. Then a branch from block 1 is refused, as on
    /// a node without a failure, also after a start. No block is executed twice, and subscribers hear of block 2 when it is
    /// written.
    #[test]
    fn a_final_height_is_written_before_a_block_that_changes_the_schedule() {
        use std::sync::atomic::Ordering::SeqCst;
        use tron_eventer::listeners::{ChannelListener, TriggerMessage};
        let chain = blocks_in(&[1, 2, 3, 4, 7], BlockId::from_raw([0; 32]));
        let branch = blocks_in(&[8, 9, 10, 11, 12], block_id_from_block(&chain[0]).unwrap());
        // How often the height is not written and the schedule not read, whether the blocks come in one batch, and
        // whether the node starts anew before block 5.
        for (unwritten, unread, piped, by_a_start) in [
            (0, 0, false, false),
            (0, 0, true, false),
            (1, 0, false, false),
            (3, 0, false, false),
            (0, 1, false, false),
            (0, 3, false, false),
            (1, 0, false, true),
            (2, 0, false, true),
            (0, 1, false, true),
            (0, 2, false, true),
            (1, 0, true, false),
            (3, 0, true, false),
        ] {
            let case = format!("{unwritten} not written, {unread} not read, piped {piped}, a start {by_a_start}");
            let fails = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let settings = refusing_the_final_height(&fails);
            let schedule = Turned::over(&settings, 5, on_turn(2).0);
            let state = three_witnesses(settings, schedule.clone());
            an_old_witness(&state, 1);
            let root = tmp_checkpoint_root("final-owed");
            let undo = tron_chainbase::BlockUndoStore::new(mem());
            let blocks = mem();
            let metrics = tron_rpc::Metrics::new_arc();
            let (listener, mut told) = ChannelListener::pair(64);
            let bus = tron_eventer::EventBus::builder().add(listener).build();
            let begins = || {
                driver_with(state.clone(), blocks.clone())
                    .with_undo_store(undo.clone())
                    .with_checkpoint(tron_chainbase::CheckPointV2::new(&root))
                    .with_strict_ref_block_check()
                    .with_pipelined_apply()
                    .with_metrics(metrics.clone())
                    .with_event_bus(bus.clone())
            };
            let mut heard = || {
                let mut heard = Vec::new();
                while let Ok(message) = told.try_recv() {
                    if let TriggerMessage::SolidifiedBlock(event) = message {
                        heard.push(event.latest_solidified_block_number);
                    }
                }
                heard
            };
            let mut driver = begins();
            if piped {
                driver.open_pipeline();
            }
            crate::critical_notifications::sent::take();
            chain[..3].iter().for_each(|block| take(&mut driver, block));
            if !piped {
                fails.store(unwritten, SeqCst);
                schedule.unread.store(unread, SeqCst);
            }
            take(&mut driver, &chain[3]);
            if piped {
                // That of block 3 is written by now, and block 4 is under commit.
                fails.store(unwritten, SeqCst);
            }
            let failures = unwritten.max(unread);
            if failures > 0 && !piped {
                assert_eq!((final_num_of(&state), heard()), (Some(1), vec![1]), "{case}");
            }
            let waits = failures.saturating_sub(usize::from(!piped));
            if by_a_start {
                driver = begins();
            }
            for _ in 0..waits {
                let outcome = driver.accept_block(&chain[4], None);
                assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{case}: {outcome:?}");
                assert_eq!((driver.head_number(), final_num_of(&state)), (4, Some(1)), "{case}");
                assert!(driver.halt.pauses() && !driver.halt.is_set(), "{case}");
                driver.halt.end_pause(Duration::ZERO);
            }
            if by_a_start {
                // As `replay-blocks` does.
                let raw = Bytes::from(prost::Message::encode_to_vec(&chain[4]));
                let mut last = driver.resume_head();
                assert_eq!(driver.replay_apply_block(&chain[4], raw, 5, &mut last, &mut 0), 1, "{case}");
            } else {
                take(&mut driver, &chain[4]);
            }
            driver.close_pipeline();
            assert_eq!((fails.load(SeqCst), schedule.unread.load(SeqCst)), (0, 0), "{case}");
            let events = crate::critical_notifications::sent::take();
            assert_eq!(events, vec!["node_store_failing"; usize::from(waits > 0)], "{case}");
            assert_eq!((driver.head_number(), final_num_of(&state)), (5, Some(2)), "{case}");
            assert_eq!(metrics.solidified_block_number(), 2, "{case}");
            assert_eq!(metrics.sync_blocks_applied(), 5, "{case}: a block is counted twice");
            let heard = heard();
            assert_eq!(heard.last(), Some(&2), "{case}");
            assert!(heard.windows(2).all(|two| two[0] < two[1]), "{case}: {heard:?}");

            for anew in [false, true] {
                if anew {
                    driver = begins();
                    driver.seed_solidified_from_disk();
                }
                for block in &branch[..4] {
                    let outcome = driver.accept_block(block, None);
                    assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{case}: {outcome:?}");
                }
                let outcome = driver.accept_block(&branch[4], None);
                assert!(matches!(outcome, AcceptOutcome::RejectedSolidifiedDiverged(_)), "{case}, anew {anew}: {outcome:?}");
                assert_eq!((driver.head_number(), final_num_of(&state)), (5, Some(2)), "{case}, anew {anew}");
            }
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// The write of height 2 fails after block 4, and before block 5 the stored height cannot be told. Block 5 waits, by the
    /// pause of a failing store: the row is left as it is, nobody hears of a final block, and 2 stays owed. When the row
    /// is right again 2 is written and block 5 is taken, by which 1 alone would be reckoned.
    #[test]
    fn a_final_height_stays_owed_while_the_stored_one_cannot_be_told() {
        use std::sync::atomic::Ordering::SeqCst;
        use tron_eventer::listeners::{ChannelListener, TriggerMessage};
        let key = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
        let chain = blocks_in(&[1, 2, 3, 4, 7], BlockId::from_raw([0; 32]));
        for (row, unwritten) in [(None, 1), (Some(vec![]), 1), (Some(vec![1]), 1), (Some((-1i64).to_be_bytes().to_vec()), 1), (None, 0)] {
            let case = format!("{row:?}, {unwritten} not written");
            let fails = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let settings = refusing_the_final_height(&fails);
            let state = three_witnesses(settings.clone(), Turned::over(&settings, 5, on_turn(2).0));
            an_old_witness(&state, 1);
            let root = tmp_checkpoint_root("final-not-told");
            let metrics = tron_rpc::Metrics::new_arc();
            let (listener, mut told) = ChannelListener::pair(64);
            let mut driver = strict_driver(&state, &root)
                .with_metrics(metrics.clone())
                .with_event_bus(tron_eventer::EventBus::builder().add(listener).build());
            let mut heard = || {
                let mut heard = Vec::new();
                while let Ok(message) = told.try_recv() {
                    if let TriggerMessage::SolidifiedBlock(event) = message {
                        heard.push(event.latest_solidified_block_number);
                    }
                }
                heard
            };
            let spoil = || match &row {
                Some(row) => state.dyn_props.put(key, row).unwrap(),
                None => state.dyn_props.delete(key).unwrap(),
            };
            crate::critical_notifications::sent::take();
            chain[..3].iter().for_each(|block| take(&mut driver, block));
            assert_eq!(heard(), [1], "{case}");
            fails.store(unwritten, SeqCst);
            if unwritten == 0 {
                // It is so already when 2 is reckoned.
                spoil();
            }
            take(&mut driver, &chain[3]);
            spoil();
            for _ in 0..3 {
                let outcome = driver.accept_block(&chain[4], None);
                assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{case}: {outcome:?}");
                assert_eq!((driver.head_number(), state.dyn_props.get(key).unwrap()), (4, row.clone()), "{case}");
                assert_eq!((heard(), metrics.solidified_block_number()), (vec![], 1), "{case}");
                assert!(driver.halt.final_owed.any() && driver.halt.pauses() && !driver.halt.is_set(), "{case}");
                driver.halt.end_pause(Duration::ZERO);
            }
            assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"], "{case}");
            state.dyn_props.put(key, &1i64.to_be_bytes()).unwrap();
            take(&mut driver, &chain[4]);
            assert_eq!((driver.head_number(), final_num_of(&state), heard()), (5, Some(2), vec![2]), "{case}");
            assert_eq!((metrics.solidified_block_number(), driver.halt.final_owed.any()), (2, false), "{case}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// The same at the producer: its block 3 makes block 1 final. It makes no other block before that is written, tells of
    /// one failure, and after a stop reckons it anew before its first block, for no other may do it. With block 4 the
    /// schedule changes, and nothing would be reckoned as final.
    #[test]
    fn a_producer_makes_no_block_before_its_final_height_is_written() {
        use std::sync::atomic::Ordering::SeqCst;
        for (failures, by_a_start) in [(1, false), (3, false), (1, true), (2, true)] {
            let case = format!("{failures} failures, a start {by_a_start}");
            let fails = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let settings = refusing_the_final_height(&fails);
            let state = three_witnesses(settings.clone(), Turned::over(&settings, 4, on_turn(1).0));
            an_old_witness(&state, 0);
            let root = tmp_checkpoint_root("final-owed-by-own");
            let (driver, mut producer) = with_a_producer(&state, &root);
            let make = |producer: &crate::sr_runtime::SrRuntime, slot: i64| {
                producer.try_produce_from(i64::MIN, SLOT_0 + slot * 3000, Instant::now()).map(|made| made.map(|made| made.block_num))
            };
            crate::critical_notifications::sent::take();
            fails.store(failures, SeqCst);
            assert_eq!(make(&producer, 3).unwrap(), Some(3), "{case}");
            assert_eq!(final_num_of(&state), Some(0), "{case}");
            let mut halt = driver.halt.clone();
            if by_a_start {
                // One that no driver has reckoned for.
                let lead = Arc::new(SyncLeadership::new());
                halt = lead.halt.clone();
                producer = a_producer(&state, &driver, lead, &root);
            }
            for _ in 1..failures {
                let made = make(&producer, 6);
                assert!(made.is_err(), "{case}: {made:?}");
                assert_eq!((driver.head_number(), final_num_of(&state)), (3, Some(0)), "{case}");
                assert!(!halt.is_set(), "{case}");
            }
            assert_eq!(make(&producer, 6).unwrap(), Some(4), "{case}");
            assert_eq!((driver.head_number(), final_num_of(&state), fails.load(SeqCst)), (4, Some(1), 0), "{case}");
            let events = crate::critical_notifications::sent::take();
            assert_eq!(events, vec!["node_store_failing"; usize::from(failures > 1)], "{case}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// Settings on a disk that loses, with the power, what was written since the last sync.
    struct UntilSynced {
        rows: Arc<dyn KvBackend>,
        /// What was there before each write, in their order.
        before: std::sync::Mutex<Vec<(Vec<u8>, Option<Vec<u8>>)>>,
        syncs: std::sync::atomic::AtomicUsize,
    }

    impl UntilSynced {
        fn note(&self, key: &[u8]) {
            self.before.lock().unwrap().push((key.to_vec(), self.rows.get(key).unwrap()));
        }
        fn lose_power(&self) {
            for (key, before) in self.before.lock().unwrap().drain(..).rev() {
                match before {
                    Some(value) => self.rows.put(&key, &value).unwrap(),
                    None => self.rows.delete(&key).unwrap(),
                }
            }
        }
    }

    impl KvBackend for UntilSynced {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.rows.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.note(key);
            self.rows.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.note(key);
            self.rows.delete(key)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.rows.scan_all()
        }
        fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
            self.syncs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.before.lock().unwrap().clear();
            Ok(())
        }
    }

    /// The power is lost after block 5, which is one of maintenance: its checkpoint is on the disk, and of the settings
    /// only what was synced. The checkpoints bring the blocks again but not the final height, and by the new schedule
    /// block 1 alone would be reckoned. So the height is synced before the maintenance, and before no other block.
    #[test]
    fn a_final_height_is_on_the_disk_before_a_maintenance() {
        use std::sync::atomic::Ordering::SeqCst;
        for piped in [false, true] {
            let disk = Arc::new(UntilSynced { rows: mem(), before: Default::default(), syncs: 0.into() });
            let settings: Arc<dyn KvBackend> = disk.clone();
            let state = three_witnesses(settings.clone(), Turned::over(&settings, 5, on_turn(2).0));
            an_old_witness(&state, 1);
            let props = DynamicPropertiesStore::new(settings.clone());
            props.put_long(b"MAINTENANCE_TIME_INTERVAL", 21_600_000);
            props.save_next_maintenance_time(SLOT_0 + 7 * 3000);
            for witness in [on_turn(0).0, on_turn(1).0, on_turn(2).0, OLD] {
                let account = tron_proto::Account { address: witness.to_vec(), ..Default::default() };
                tron_chainbase::AccountStore::new(state.accounts.clone()).put(&Address::from_raw(witness), &account).unwrap();
            }
            settings.sync_wal().unwrap();
            disk.syncs.store(0, SeqCst);
            let root = tmp_checkpoint_root("final-synced");
            let mut driver = strict_driver(&state, &root);
            let chain = blocks_in(&[1, 2, 3, 4, 7], BlockId::from_raw([0; 32]));
            if piped {
                driver.open_pipeline();
            }
            chain[..4].iter().for_each(|block| take(&mut driver, block));
            assert_eq!(disk.syncs.load(SeqCst), 0, "piped {piped}: a sync for a block without maintenance");
            take(&mut driver, &chain[4]);
            assert_eq!(disk.syncs.load(SeqCst), 1, "piped {piped}");
            driver.close_pipeline();
            assert!(props.next_maintenance_time() > Some(SLOT_0 + 7 * 3000), "there was no maintenance");
            drop(driver);

            disk.lose_power();
            let checkpoint = tron_chainbase::CheckPointV2::new(&root);
            tron_executor::replay_pending_checkpoints(&state, &checkpoint).unwrap();
            let mut driver = strict_driver(&state, &root);
            driver.seed_solidified_from_disk();
            assert_eq!((driver.head_number(), final_num_of(&state)), (5, Some(2)), "piped {piped}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// Block 4 makes block 2 final, and that cannot be written, once. The block is in the chain and is not executed
    /// again; the stored height, the metric and what subscribers hear stay at 1, and the lock of the appliers is
    /// whole. Block 5 makes nothing more final, and brings what is owed; so does the next start.
    #[test]
    fn a_final_height_that_is_not_written_is_brought_by_the_next_block() {
        use std::sync::atomic::Ordering::SeqCst;
        use tron_eventer::listeners::ChannelListener;
        for by_a_start in [false, true] {
            let fails = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let state = three_witnesses(refusing_the_final_height(&fails), mem());
            let root = tmp_checkpoint_root("final-unwritten");
            let (metrics, lead) = (tron_rpc::Metrics::new_arc(), Arc::new(SyncLeadership::new()));
            let (listener, mut told) = ChannelListener::pair(64);
            let mut driver = strict_driver(&state, &root)
                .with_leadership(lead.clone())
                .with_metrics(metrics.clone())
                .with_event_bus(tron_eventer::EventBus::builder().add(listener).build());
            let mut known = || {
                let mut heard = Vec::new();
                while let Ok(message) = told.try_recv() {
                    if let tron_eventer::listeners::TriggerMessage::SolidifiedBlock(event) = message {
                        heard.push(event.latest_solidified_block_number);
                    }
                }
                let stored = DynamicPropertiesStore::new(state.dyn_props.clone()).latest_solidified_block_num();
                (stored, metrics.solidified_block_number(), heard)
            };
            // Slots 4 and 7 are of the same witness.
            let chain = blocks_in(&[1, 2, 3, 4, 7], BlockId::from_raw([0; 32]));
            let taken = |driver: &mut SyncDriver, block: &Block| {
                let take = || driver.accept_block_synced(block, None);
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(take));
                assert!(matches!(outcome, Ok(AcceptOutcome::Accepted(_))), "{outcome:?}");
            };
            chain[..3].iter().for_each(|block| taken(&mut driver, block));
            assert_eq!(known(), (Some(1), 1, vec![1]));

            fails.store(1, SeqCst);
            taken(&mut driver, &chain[3]);
            assert_eq!((fails.load(SeqCst), driver.head_number()), (0, 4), "the write was not asked for");
            assert_eq!(known(), (Some(1), 1, vec![]));
            assert_eq!((driver.halt.is_set(), metrics.sync_blocks_applied()), (false, 4));
            assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(lead.lock_apply()))).is_ok());

            match by_a_start {
                true => driver.seed_solidified_from_disk(),
                false => taken(&mut driver, &chain[4]),
            }
            assert_eq!(known(), (Some(2), 2, vec![2]), "by a start: {by_a_start}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// The same for a block of the node's own. The producer goes on, and its next block, which makes nothing more
    /// final, brings the height.
    #[test]
    fn a_producer_whose_final_height_is_not_written_goes_on() {
        use std::sync::atomic::Ordering::SeqCst;
        let fails = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let state = three_witnesses(refusing_the_final_height(&fails), mem());
        let root = tmp_checkpoint_root("final-of-own");
        let (driver, producer) = with_a_producer(&state, &root);
        let metrics = tron_rpc::Metrics::new_arc();
        let producer = producer.with_metrics(metrics.clone());
        let known = || (DynamicPropertiesStore::new(state.dyn_props.clone()).latest_solidified_block_num(), metrics.solidified_block_number());
        let made = |slot: i64| {
            let make = || producer.try_produce_from(i64::MIN, SLOT_0 + slot * 3000, Instant::now());
            let made = std::panic::catch_unwind(std::panic::AssertUnwindSafe(make)).expect("the producer has panicked");
            made.unwrap().expect("no block is made").block_num
        };
        fails.store(1, SeqCst);
        assert_eq!((made(3), fails.load(SeqCst)), (3, 0));
        assert_eq!((known(), driver.head_number()), ((Some(0), 0), 3));
        assert!(!driver.halt.is_set());
        // Slot 6 is of the same witness: block 1 stays the lowest of the last blocks of the three.
        assert_eq!((made(6), known()), (4, (Some(1), 1)));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A store goes on failing. Each try takes one from the budget, but it is no progress, by which a peer that
    /// has gone silent would stay for ever: alone and with a pool. The block waits, once.
    #[test]
    fn a_try_that_fails_is_no_sign_of_progress() {
        for with_pool in [false, true] {
            let fault = Arc::new(Fault::default());
            let state = three_witnesses(fault.over(SIGNERS), mem());
            let root = tmp_checkpoint_root("no-progress");
            let pool = Arc::new(SyncFetchPool::new());
            let mut driver = strict_driver(&state, &root).with_fetch_pool(pool.clone());
            let chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
            take(&mut driver, &chain[0]);
            fault.fails(usize::MAX);
            assert!(matches!(comes_alone(&mut driver, &chain[1], true), BlockDisposition::StorageFailed(_)));
            let tries = |driver: &mut SyncDriver| match with_pool {
                true => driver.drain_pool(&pool, &mut Default::default(), "p", &mut None, &mut 0),
                false => driver.refeed_alone(),
            };
            for number in 2..=20 {
                driver.halt.end_pause(Duration::ZERO);
                assert_eq!(tries(&mut driver), 0, "with a pool: {with_pool}");
                assert_eq!((fault.asked(), driver.ready_orphans.len()), (number, 1), "with a pool: {with_pool}");
            }
            fault.fails(0);
            driver.halt.end_pause(Duration::ZERO);
            assert_eq!(tries(&mut driver), 1, "with a pool: {with_pool}");
            assert_eq!((driver.head_number(), driver.ready_orphans.len()), (2, 0));
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// Which block is the last one cannot be read. That is told once, and asked again after the pause, however
    /// often the loop is woken. When it can be read the only copy of the next block is applied.
    #[test]
    fn a_last_block_that_cannot_be_read_is_asked_for_once_a_pause() {
        let fault = Arc::new(Fault::default());
        let state = three_witnesses(fault.over(tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH), mem());
        let root = tmp_checkpoint_root("unknown-again");
        let mut driver = strict_driver(&state, &root);
        let chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
        take(&mut driver, &chain[0]);
        crate::critical_notifications::sent::take();
        fault.fails(usize::MAX);
        assert!(matches!(comes_alone(&mut driver, &chain[1], true), BlockDisposition::StorageFailed(_)));
        for _ in 0..3 {
            driver.halt.end_pause(LONG);
            let (asked, ends) = (fault.asked(), driver.halt.pause_ends());
            assert!(ends.is_some(), "there is no pause");
            for _ in 0..50 {
                assert_eq!(driver.refeed_alone(), 0);
                assert!(matches!(comes_alone(&mut driver, &chain[1], true), BlockDisposition::StorageFailed(_)));
            }
            assert_eq!((fault.asked(), driver.halt.pause_ends()), (asked, ends), "it was asked in the pause");
            driver.halt.end_pause(Duration::ZERO);
            assert_eq!(driver.refeed_alone(), 0);
            assert!(fault.asked() > asked && driver.halt.pauses());
            assert_eq!(driver.ready_orphans.len(), 1);
        }
        assert_eq!(crate::critical_notifications::sent::take(), ["node_last_block_unknown"]);

        fault.fails(0);
        driver.halt.end_pause(Duration::ZERO);
        assert_eq!(driver.refeed_alone(), 1);
        assert_eq!(driver.executed_head().unwrap(), Some(block_id_from_block(&chain[1]).unwrap()));
        assert!(driver.ready_orphans.is_empty() && driver.halt.pause_ends().is_none() && !driver.halt.is_set());
        assert_eq!(crate::critical_notifications::sent::take(), [""; 0]);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// The only peer sends block 1 once, while a store fails, and then is silent but for the pings.
    /// The block is applied when the store works.
    #[tokio::test(flavor = "current_thread")]
    async fn a_block_is_tried_again_while_the_only_peer_is_silent() {
        tried_again_by_the_loop(None).await;
    }

    /// The same if something else wakes the loop all the time, more often than what waits is looked at.
    #[tokio::test(flavor = "current_thread")]
    async fn a_block_is_tried_again_while_the_loop_is_woken_all_the_time() {
        tried_again_by_the_loop(Some(Duration::from_millis(50))).await;
    }

    async fn tried_again_by_the_loop(woken: Option<Duration>) {
        use prost::Message as _;
        use tron_proto::{chain_inventory, inventory, ChainInventory, Inventory};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let bound = listener.local_addr().unwrap();
        let genesis = genesis_block_id(&tron_types::chain().genesis_inputs());
        let block = signed_block(1, *genesis.as_bytes());
        let id = block_id_from_block(&block).unwrap();
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut conn = PeerConnection::new(stream);
            let from = Endpoint {
                address: b"127.0.0.1".to_vec(),
                address_ipv6: Vec::new(),
                port: bound.port() as i32,
                node_id: vec![0xAA; 64],
            };
            let hello = Libp2pHelloInputs { from: from.clone(), network_id: 11_111, version: 2, timestamp_ms: 0 };
            conn.libp2p_handshake(hello).await.unwrap();
            let hello = HelloInputs {
                from,
                version: MAINNET_P2P_VERSION,
                timestamp_ms: 0,
                genesis,
                solid: genesis,
                head: genesis,
                node_type: 0,
                lowest_block_num: 0,
                code_version: b"mock/0.0.1",
            };
            conn.handshake(hello).await.unwrap();
            let frame = |ty, payload: Vec<u8>| Frame { ty, payload: payload.into() };
            let announced = Inventory { r#type: inventory::InventoryType::Block as i32, ids: vec![id.as_bytes().to_vec()] };
            conn.send_frame(frame(MessageType::Inventory, announced.encode_to_vec())).await.unwrap();
            let mut sent = false;
            while let Ok(Some(asked)) = conn.next_frame().await {
                match asked.ty {
                    MessageType::FetchInvData if !sent => {
                        sent = true;
                        conn.send_frame(frame(MessageType::Block, block.encode_to_vec())).await.unwrap();
                    }
                    MessageType::SyncBlockChain => {
                        let ids = vec![chain_inventory::BlockId { hash: genesis.as_bytes().to_vec(), number: 0 }];
                        let nothing_more = ChainInventory { ids, remain_num: 0 };
                        conn.send_frame(frame(MessageType::BlockChainInventory, nothing_more.encode_to_vec())).await.unwrap();
                    }
                    MessageType::Libp2pKeepAlivePing => {
                        let timestamp = tron_net::keepalive::keepalive_timestamp_ms();
                        let pong = tron_proto::libp2p::KeepAliveMessage { timestamp };
                        conn.send_frame(frame(MessageType::Libp2pKeepAlivePong, pong.encode_to_vec())).await.unwrap();
                    }
                    _ => {}
                }
            }
        });

        let fault = Arc::new(Fault::default());
        fault.fails(1);
        let state = StateBackends { dyn_props: fault.over(SIGNERS), ..mem_state() };
        // A chain has the name of its first block, which block 1 stands on.
        BlockIndexStore::new(state.block_index.clone().unwrap()).put(&genesis).unwrap();
        let mut driver = driver_with(state.clone(), mem()).with_undo_store(tron_chainbase::BlockUndoStore::new(mem()));
        driver.config.peers = vec![bound.to_string()];
        driver.local_poll_interval = woken;
        let (stop, stopped) = broadcast::channel(1);
        let run = tokio::spawn(async move {
            driver.run(stopped).await;
        });
        let mut begun = Instant::now();
        let mut failed = false;
        while DynamicPropertiesStore::new(state.dyn_props.clone()).latest_block_header_number() != Some(1) {
            if !failed && fault.asked() > 0 {
                (failed, begun) = (true, Instant::now());
            }
            // The next ping, which wakes the loop too, is ten seconds after the first one.
            let limit = Duration::from_secs(if failed { 5 } else { 30 });
            assert!(begun.elapsed() < limit, "woken {woken:?}: nobody tries the block again, asked {} times", fault.asked());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(fault.asked() >= 2, "woken {woken:?}");
        let _ = stop.send(());
        let _ = tokio::time::timeout(Duration::from_secs(5), run).await;
        peer.abort();
    }

    static BLOCK_0: [u8; 8] = 0i64.to_be_bytes();

    /// The height is 0 before the first block alone. A row that is lost, empty or no height is an error, and so is
    /// a name that cannot be read: a peer is told of nothing by them.
    #[test]
    fn a_height_that_cannot_be_read_is_none() {
        use tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER;
        let fault = Arc::new(Fault::default());
        let state = StateBackends { block_index: Some(fault.over(&BLOCK_0)), ..mem_state() };
        let genesis = genesis_block_id(&tron_types::chain().genesis_inputs());
        BlockIndexStore::new(state.block_index.clone().unwrap()).put(&genesis).unwrap();
        let mut driver = driver_with(state.clone(), mem()).with_undo_store(tron_chainbase::BlockUndoStore::new(mem()));
        assert_eq!(driver.height_now(), Some(0));
        let block = signed_block(1, *genesis.as_bytes());
        let id = block_id_from_block(&block).unwrap();
        take(&mut driver, &block);
        assert_eq!((driver.height_now(), driver.locator(id)), (Some(1), Some(vec![genesis, id])));

        crate::critical_notifications::sent::take();
        fault.fails(1);
        assert_eq!(driver.locator(id), None);
        assert_eq!(fault.asked(), 1);
        assert_eq!(driver.locator(id), Some(vec![genesis, id]));
        let below_0 = (-1i64).to_be_bytes().to_vec();
        for row in [None, Some(vec![]), Some(vec![0]), Some(below_0)] {
            match &row {
                Some(row) => state.dyn_props.put(LATEST_BLOCK_HEADER_NUMBER, row).unwrap(),
                None => state.dyn_props.delete(LATEST_BLOCK_HEADER_NUMBER).unwrap(),
            }
            assert_eq!((driver.height_now(), driver.locator(id)), (None, None), "{row:?}");
            assert!(driver.serve_sync_block_chain(&[]).is_err(), "{row:?}");
        }
        assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"], "once for all");
        state.dyn_props.put(LATEST_BLOCK_HEADER_NUMBER, &1i64.to_be_bytes()).unwrap();
        assert_eq!(driver.height_now(), Some(1));

        // Both rows of the last block are lost, and the index has a block above the genesis block: the chain has begun.
        // Neither a Hello nor an answer says that it has not.
        use tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
        let index = state.block_index.clone().unwrap();
        index.delete(&1i64.to_be_bytes()).unwrap();
        index.put(&2i64.to_be_bytes(), &[&2i64.to_be_bytes()[..], &[2; 24]].concat()).unwrap();
        let set = |key: &[u8], row: Option<&[u8]>| match row {
            Some(row) => state.dyn_props.put(key, row).unwrap(),
            None => state.dyn_props.delete(key).unwrap(),
        };
        let zero = 0i64.to_be_bytes();
        let lost: [(Option<&[u8]>, Option<&[u8]>); 7] = [
            (None, None),
            (None, Some(&[0])),
            (None, Some(&[7])),
            (Some(&zero), None),
            (Some(&zero), Some(&[0])),
            (Some(&zero), Some(&[7])),
            (Some(&zero), Some(id.as_bytes())),
        ];
        for (number, hash) in lost {
            set(LATEST_BLOCK_HEADER_NUMBER, number);
            set(LATEST_BLOCK_HEADER_HASH, hash);
            assert!(driver.our_blocks().is_err(), "{number:?} {hash:?}");
            assert_eq!((driver.height_now(), driver.locator(id)), (None, None), "{number:?} {hash:?}");
            assert!(driver.serve_sync_block_chain(&[]).is_err(), "{number:?} {hash:?}");
        }
        // A chain that has not begun: with its genesis block as the last one, or with nothing.
        index.delete(&2i64.to_be_bytes()).unwrap();
        let not_begun: [(Option<&[u8]>, Option<&[u8]>, _); 3] =
            [(Some(&zero), Some(genesis.as_bytes()), Some(genesis)), (Some(&zero), Some(&[0]), None), (None, None, None)];
        for (number, hash, last) in not_begun {
            set(LATEST_BLOCK_HEADER_NUMBER, number);
            set(LATEST_BLOCK_HEADER_HASH, hash);
            assert_eq!(driver.our_blocks().unwrap().last, last);
            assert_eq!((driver.height_now(), driver.locator(id)), (Some(0), Some(vec![genesis])));
        }
        // An id of one byte that is not java's zero is none of these.
        set(LATEST_BLOCK_HEADER_HASH, Some(&[7]));
        assert_eq!((driver.height_now(), driver.our_blocks().is_err()), (None, true));
    }

    /// For a height above 0 nothing else is read.
    #[test]
    fn a_height_above_0_is_one_read() {
        use tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
        let of_id = Arc::new(Fault::default());
        let index = Asking::new(mem(), |_| panic!("the index is asked"));
        let state = StateBackends { dyn_props: of_id.over(LATEST_BLOCK_HEADER_HASH), block_index: Some(index), ..mem_state() };
        DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_block_header_number(5);
        let driver = driver_with(state, mem());
        of_id.fails(0);
        assert_eq!((driver.height_now(), of_id.asked()), (Some(5), 0));
    }

    /// A peer that takes every connection, says that its last block is `head`, and has nothing after `last`.
    struct Neighbour {
        head: BlockId,
        last: BlockId,
        accepted: std::sync::atomic::AtomicUsize,
        answered: std::sync::atomic::AtomicUsize,
        /// Called before it answers.
        asked: Box<dyn Fn() + Send + Sync>,
        close: tokio::sync::Notify,
    }

    impl Neighbour {
        async fn serves(self: Arc<Self>, listener: tokio::net::TcpListener) {
            use prost::Message as _;
            use std::sync::atomic::Ordering::SeqCst;
            use tron_proto::{chain_inventory, ChainInventory};
            let genesis = genesis_block_id(&tron_types::chain().genesis_inputs());
            let port = listener.local_addr().unwrap().port() as i32;
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                self.accepted.fetch_add(1, SeqCst);
                let mut conn = PeerConnection::new(stream);
                let from = Endpoint { address: b"127.0.0.1".to_vec(), address_ipv6: Vec::new(), port, node_id: vec![0xAA; 64] };
                let hello = Libp2pHelloInputs { from: from.clone(), network_id: 11_111, version: 2, timestamp_ms: 0 };
                conn.libp2p_handshake(hello).await.unwrap();
                let hello = HelloInputs {
                    from,
                    version: MAINNET_P2P_VERSION,
                    timestamp_ms: 0,
                    genesis,
                    solid: genesis,
                    head: self.head,
                    node_type: 0,
                    lowest_block_num: 0,
                    code_version: b"mock/0.0.1",
                };
                conn.handshake(hello).await.unwrap();
                loop {
                    let frame = tokio::select! {
                        _ = self.close.notified() => break,
                        frame = conn.next_frame() => frame,
                    };
                    let Ok(Some(frame)) = frame else { break };
                    if frame.ty != MessageType::SyncBlockChain {
                        continue;
                    }
                    (self.asked)();
                    let ids = vec![chain_inventory::BlockId { hash: self.last.as_bytes().to_vec(), number: self.last.num() as i64 }];
                    let payload = ChainInventory { ids, remain_num: 0 }.encode_to_vec().into();
                    conn.send_frame(Frame { ty: MessageType::BlockChainInventory, payload }).await.unwrap();
                    self.answered.fetch_add(1, SeqCst);
                }
            }
        }
    }

    /// Block 1, as young as the last one of a chain that is not behind: its peer is no dead end.
    fn block_1_of_now(genesis: &BlockId) -> Block {
        let mut block = signed_block(1, *genesis.as_bytes());
        block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp = crate::node_statistics::unix_now_ms() as i64;
        sign_block(&mut block, &ALICE_PRIV).unwrap();
        block
    }

    /// Waits until `is` says so.
    async fn until(what: &str, is: impl Fn() -> bool) {
        let begun = Instant::now();
        while !is() {
            assert!(begun.elapsed() < Duration::from_secs(20), "never: {what}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// What this node says of its own chain in its Hello cannot be read, or is lost. No peer is dialled then, none is
    /// counted as failing, noted or avoided, and one event is told. When it can be read the same peer is dialled.
    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_look_at_our_own_chain_blames_no_peer() {
        use std::sync::atomic::Ordering::SeqCst;
        use tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH;
        for case in ["the id of the last block", "the genesis block", "a lost id"] {
            let (of_last, of_genesis) = (Arc::new(Fault::default()), Arc::new(Fault::default()));
            let state = StateBackends {
                dyn_props: of_last.over(LATEST_BLOCK_HEADER_HASH),
                block_index: Some(of_genesis.over(&BLOCK_0)),
                ..mem_state()
            };
            let genesis = genesis_block_id(&tron_types::chain().genesis_inputs());
            BlockIndexStore::new(state.block_index.clone().unwrap()).put(&genesis).unwrap();
            let block = block_1_of_now(&genesis);
            let id =block_id_from_block(&block).unwrap();

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let name = listener.local_addr().unwrap().to_string();
            let neighbour = Arc::new(Neighbour {
                head: id,
                last: id,
                accepted: 0.into(),
                answered: 0.into(),
                asked: Box::new(|| {}),
                close: Default::default(),
            });
            let peer = tokio::spawn(neighbour.clone().serves(listener));

            let temp = tempfile::tempdir().unwrap();
            let (metrics, noted) = (tron_rpc::Metrics::new_arc(), crate::node_statistics::NodeStatisticsTable::new());
            let avoided = crate::peer_state::PeerState::load(temp.path());
            let mut driver = driver_with(state.clone(), mem())
                .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
                .with_metrics(metrics.clone())
                .with_node_statistics(noted.clone())
                .with_peer_state(avoided.clone());
            take(&mut driver, &block);
            driver.config.peers = vec![name.clone()];
            let (stop, stopped) = broadcast::channel(1);
            let run = tokio::spawn(async move { driver.run(stopped).await });
            until("the first connection", || neighbour.answered.load(SeqCst) == 1).await;

            // The peer closes this one, which is counted. There is no other while the store fails.
            crate::critical_notifications::sent::take();
            match case {
                "the id of the last block" => of_last.fails(usize::MAX),
                "the genesis block" => of_genesis.fails(usize::MAX),
                _ => state.dyn_props.delete(LATEST_BLOCK_HEADER_HASH).unwrap(),
            }
            neighbour.close.notify_one();
            until("the end of the first connection", || metrics.sync_peer_failures() == 1).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            noted.remove(&name).await;
            tokio::time::sleep(Duration::from_millis(2300)).await;
            assert_eq!((metrics.sync_peer_failures(), neighbour.accepted.load(SeqCst)), (1, 1), "{case}");
            assert!(noted.get(&name).await.is_none_or(|noted| noted.local_disconnect_reason.is_none()), "{case}");
            assert!(!avoided.should_avoid(&name), "{case}");
            assert_eq!(crate::critical_notifications::sent::take(), ["node_store_failing"], "{case}");

            of_last.fails(0);
            of_genesis.fails(0);
            state.dyn_props.put(LATEST_BLOCK_HEADER_HASH, id.as_bytes()).unwrap();
            until("the second connection", || neighbour.answered.load(SeqCst) == 2).await;
            let _ = stop.send(());
            let stats = tokio::time::timeout(Duration::from_secs(5), run).await.unwrap().unwrap();
            assert_eq!((stats.peer_failures, stats.reconnects), (1, 2), "{case}");
            peer.abort();
        }
    }

    /// The peer said its last block is 3 and has nothing after our block 1. It is let go and avoided for that, but not
    /// while our own height cannot be read: which blocks are above it cannot be told then.
    #[tokio::test(flavor = "current_thread")]
    async fn a_peer_is_not_judged_by_a_height_that_cannot_be_read() {
        use std::sync::atomic::Ordering::SeqCst;
        for reads in [true, false] {
            let fault = Arc::new(Fault::default());
            let state = StateBackends { dyn_props: fault.over(tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER), ..mem_state() };
            let genesis = genesis_block_id(&tron_types::chain().genesis_inputs());
            BlockIndexStore::new(state.block_index.clone().unwrap()).put(&genesis).unwrap();
            let block = block_1_of_now(&genesis);
            let mut third = [3; 32];
            third[..8].copy_from_slice(&3u64.to_be_bytes());

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let name = listener.local_addr().unwrap().to_string();
            let of_peer = fault.clone();
            let neighbour = Arc::new(Neighbour {
                head: BlockId::from_raw(third),
                last: block_id_from_block(&block).unwrap(),
                accepted: 0.into(),
                answered: 0.into(),
                asked: Box::new(move || {
                    if !reads {
                        of_peer.fails(usize::MAX);
                    }
                }),
                close: Default::default(),
            });
            let peer = tokio::spawn(neighbour.clone().serves(listener));

            let temp = tempfile::tempdir().unwrap();
            let avoided = crate::peer_state::PeerState::load(temp.path());
            let metrics = tron_rpc::Metrics::new_arc();
            let mut driver = driver_with(state, mem())
                .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
                .with_metrics(metrics.clone())
                .with_peer_state(avoided.clone());
            take(&mut driver, &block);
            assert_eq!(driver.head_number(), 1);
            driver.config.peers = vec![name.clone()];
            let (stop, stopped) = broadcast::channel(1);
            let run = tokio::spawn(async move { driver.run(stopped).await });
            if reads {
                until("the peer is avoided", || avoided.should_avoid(&name)).await;
            } else {
                until("the answer", || neighbour.answered.load(SeqCst) == 1).await;
                tokio::time::sleep(Duration::from_millis(1500)).await;
                assert!(!avoided.should_avoid(&name));
                assert_eq!((metrics.sync_peer_failures(), neighbour.accepted.load(SeqCst)), (0, 1));
                assert!(fault.asked() > 0);
            }
            let _ = stop.send(());
            let _ = tokio::time::timeout(Duration::from_secs(5), run).await;
            peer.abort();
        }
    }

    /// Who must have signed a block cannot be told: that is no fault of the block. When it can be told
    /// again the same block is taken, and one signed by another is refused.
    #[test]
    fn a_signer_that_cannot_be_told_is_a_fault_of_the_stores() {
        for fault in ["account", "a broken account", "flag"] {
            let (props, accounts) = (Failing::new(), Failing::new());
            let state = StateBackends { accounts: accounts.clone(), ..three_witnesses(props.clone(), mem()) };
            DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"ALLOW_MULTI_SIGN", 1);
            let root = tmp_checkpoint_root("signer");
            let mut driver = strict_driver(&state, &root);
            let mut chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
            let first = block_id_from_block(&chain[0]).unwrap();
            // The witness of block 2 lets another key sign, and says so in its account: whoever takes
            // what cannot be read for absent refuses the block.
            let its_key = [5; 32];
            let public = tron_crypto::signature::public_key_from_private(&its_key).unwrap();
            let signer = *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes();
            let (witness, _) = on_turn(2);
            let mut account = tron_proto::Account { address: witness.to_vec(), ..Default::default() };
            let named = tron_proto::Key { address: signer.to_vec(), weight: 1 };
            account.witness_permission = Some(tron_proto::Permission { keys: vec![named], ..Default::default() });
            let rows = tron_chainbase::AccountStore::new(state.accounts.clone());
            rows.put(&Address::from_raw(witness), &account).unwrap();
            sign_block(&mut chain[1], &its_key).unwrap();
            take(&mut driver, &chain[0]);

            let row = accounts.get(&witness).unwrap().unwrap();
            match fault {
                "account" => accounts.unreadable(Some(&witness)),
                "a broken account" => accounts.put(&witness, &[0xff]).unwrap(),
                _ => props.unreadable(Some(b"ALLOW_MULTI_SIGN")),
            }
            let outcome = driver.accept_block(&chain[1], None);
            assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{fault}: {outcome:?}");
            assert_eq!(driver.executed_head().unwrap(), Some(first), "{fault}");

            accounts.unreadable(None);
            props.unreadable(None);
            accounts.put(&witness, &row).unwrap();
            let mut other = chain[1].clone();
            sign_block(&mut other, &on_turn(3).1).unwrap();
            let outcome = driver.accept_block(&other, None);
            assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{fault}: {outcome:?}");
            take(&mut driver, &chain[1]);
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// The blocks of a branch are judged when the chain changes to it, each upon the one before it
    /// (java `Manager.switchFork`, `applyBlock`). One of them that is out of its turn, the last or one in
    /// the middle, leaves the old branch as it was.
    #[test]
    fn a_block_out_of_its_turn_does_not_come_in_by_a_branch() {
        // Of blocks 3 and 4 upon block 2 in slot 2: the slot, and whose turn is taken.
        let wrong = [[(4, 4), (5, 6)], [(4, 5), (5, 5)], [(4, 4), (4, 4)], [(2, 2), (4, 4)]];
        for pair in wrong {
            let case = format!("{pair:?}");
            let state = three_witnesses(mem(), mem());
            let root = tmp_checkpoint_root("branch");
            let mut driver = strict_driver(&state, &root);
            let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
            chain.iter().for_each(|block| take(&mut driver, block));
            let id = |block: &Block| block_id_from_block(block).unwrap();
            let before = rows_of(&state);

            let third = block_in(pair[0].0, pair[0].1, 3, &id(&chain[1]));
            let fourth = block_in(pair[1].0, pair[1].1, 4, &id(&third));
            let outcome = driver.accept_block(&third, None);
            assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{case}: {outcome:?}");
            let outcome = driver.accept_block(&fourth, None);
            assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{case}: {outcome:?}");
            assert_eq!(driver.executed_head().unwrap(), Some(id(&chain[2])), "{case}");
            assert!(rows_of(&state) == before, "{case}: the old branch is not as it was");

            let right = blocks_in(&[4, 6], id(&chain[1]));
            for block in &right {
                driver.accept_block(block, None);
            }
            assert_eq!(driver.executed_head().unwrap(), Some(id(&right[1])), "{case}");
            assert_eq!(driver.halt.is_set(), false, "{case}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// While the chain changes to a branch the flag of maintenance cannot be read, once: the chain
    /// goes back, nobody is to blame, and the branch is taken when it comes again.
    #[test]
    fn a_branch_whose_slot_cannot_be_told_is_taken_later() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let armed = Arc::new(AtomicBool::new(false));
        let once = armed.clone();
        let props = Asking::new(mem(), move |asks| match asks {
            Asks::Get(key)
                if key == tron_chainbase::dynamic_properties_keys::STATE_FLAG && once.swap(false, Ordering::SeqCst) =>
            {
                Err(tron_chainbase::KvError::Backend("a bad sector".into()))
            }
            _ => Ok(()),
        });
        let state = three_witnesses(props, mem());
        let root = tmp_checkpoint_root("branch-unread");
        let mut driver = strict_driver(&state, &root);
        let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
        chain.iter().for_each(|block| take(&mut driver, block));
        let id = |block: &Block| block_id_from_block(block).unwrap();
        let before = rows_of(&state);
        let branch = blocks_in(&[4, 5], id(&chain[1]));
        let outcome = driver.accept_block(&branch[0], None);
        assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{outcome:?}");

        armed.store(true, Ordering::SeqCst);
        let outcome = driver.accept_block(&branch[1], None);
        assert!(!armed.load(Ordering::SeqCst), "the flag was not asked for");
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
        assert!(!driver.halt.is_set());
        assert_eq!(driver.executed_head().unwrap(), Some(id(&chain[2])));
        assert!(rows_of(&state) == before, "the old branch is not as it was");

        for block in &branch {
            driver.accept_block(block, None);
        }
        assert_eq!(driver.executed_head().unwrap(), Some(id(&branch[1])));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// [`block_in`] of the witness whose turn it is, with a transfer that names the block `named`, changed
    /// by `change` before it is signed.
    fn with_transfer(
        slot: i64,
        num: i64,
        parent: &BlockId,
        named: &BlockId,
        change: impl FnOnce(&mut tron_proto::transaction::Raw),
    ) -> Block {
        use prost::Message;
        let transfer =
            tron_proto::TransferContract { owner_address: ALICE.to_vec(), to_address: RECEIVER.to_vec(), amount: 5 };
        let mut raw = tron_proto::transaction::Raw {
            ref_block_bytes: named.as_bytes()[6..8].to_vec(),
            ref_block_hash: named.as_bytes()[8..16].to_vec(),
            expiration: SLOT_0 + 60_000,
            contract: vec![tron_proto::transaction::Contract {
                r#type: tron_proto::transaction::contract::ContractType::TransferContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.TransferContract".into(),
                    value: transfer.encode_to_vec(),
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        change(&mut raw);
        let mut tx = tron_proto::Transaction { raw_data: Some(raw), ..Default::default() };
        tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
        let mut block = block_in(slot, slot, num, parent);
        block.transactions = vec![tx];
        let root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
        block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = root;
        sign_block(&mut block, &on_turn(slot).1).unwrap();
        block
    }

    const RECEIVER: [u8; 21] = [0x41; 21];

    /// Alice has money, the receiver has an account, and the chain a first block.
    fn with_money(state: &StateBackends) {
        // The first block, whose id a call asks for.
        BlockIndexStore::new(state.block_index.clone().unwrap()).put(&BlockId::from_raw([0; 32])).unwrap();
        for (address, balance) in [(ALICE, 1_000_000_000), (RECEIVER, 0)] {
            let account = tron_proto::Account { address: address.to_vec(), balance, ..Default::default() };
            tron_chainbase::AccountStore::new(state.accounts.clone()).put(&Address::from_raw(address), &account).unwrap();
        }
    }

    /// A block with a transaction that may not be in it is refused as one with a wrong signature is:
    /// nobody halts, nothing of it stays, and another block of that height is taken. What this build
    /// does not know is told otherwise, for no other block will come.
    #[test]
    fn a_block_with_a_transaction_that_may_not_be_in_it_makes_room_for_another() {
        type Change = fn(&mut tron_proto::transaction::Raw);
        let cases: [(&str, Change, bool); 5] = [
            ("expired", |raw| raw.expiration = SLOT_0 + 2 * 3000, true),
            ("two contracts", |raw| raw.contract.push(raw.contract[0].clone()), true),
            ("no parameter", |raw| raw.contract[0].parameter = None, true),
            ("a block that is not there", |raw| raw.ref_block_hash = vec![1; 8], true),
            ("a contract of tomorrow", |raw| raw.contract[0].r#type = 99, false),
        ];
        for (what, change, refused) in cases {
            for piped in [false, true] {
                let case = format!("{what}, piped {piped}");
                let state = three_witnesses(mem(), mem());
                with_money(&state);
                let root = tmp_checkpoint_root("may-not");
                let mut driver = strict_driver(&state, &root);
                let chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
                let id = |block: &Block| block_id_from_block(block).unwrap();
                if piped {
                    driver.open_pipeline();
                }
                chain.iter().for_each(|block| take(&mut driver, block));
                let before = (!piped).then(|| rows_of(&state));
                let last = id(&chain[1]);

                let outcome = driver.accept_block(&with_transfer(3, 3, &last, &id(&chain[0]), change), None);
                let as_it_must = match refused {
                    true => matches!(outcome, AcceptOutcome::RejectedValidation(_)),
                    false => matches!(outcome, AcceptOutcome::RejectedExecution(_)),
                };
                assert!(as_it_must, "{case}: {outcome:?}");
                assert!(!driver.halt.is_set(), "{case}");
                assert_eq!(driver.executed_head().unwrap(), Some(last), "{case}");
                if let Some(before) = before {
                    assert!(rows_of(&state) == before, "{case}: something of the block is left");
                }

                take(&mut driver, &with_transfer(4, 3, &last, &id(&chain[0]), |_| ()));
                driver.close_pipeline();
                let receiver = tron_chainbase::AccountStore::new(state.accounts.clone()).get(&Address::from_raw(RECEIVER)).unwrap();
                assert_eq!(receiver.unwrap().balance, 5, "{case}");
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// A block says OUT_OF_TIME of a call that fails or ends before java looks at its clock. That is
    /// a fault of the block and no doubt about this node: nobody halts, with the strict check of the
    /// results or without it, nothing of the block stays, and the right block of that height is taken.
    #[test]
    fn a_block_that_says_out_of_time_without_a_look_at_the_clock_makes_room_for_another() {
        use prost::Message;
        use tron_proto::transaction::contract::ContractType;
        use tron_proto::transaction::result::ContractResult::{
            self, IllegalOperation, OutOfEnergy, OutOfTime, StackTooSmall,
        };
        const CONTRACT: [u8; 21] = [0x41; 21];
        // The code, the energy and what is computed.
        let cases: [(&str, &[u8], i64, ContractResult); 5] = [
            ("no instruction", &[0x0c], 100, IllegalOperation),
            ("no operands", &[0x01], 100, StackTooSmall),
            ("one unit short", &[0x60, 1], 2, OutOfEnergy),
            ("the price", &[0x60, 1], 3, OutOfTime),
            // java's machine starts for a deployment without code too, and for no such call.
            ("no code", &[], 100, OutOfTime),
        ];
        for (what, code, energy, computed) in cases {
            for (deployment, strict, piped) in
                [(false, false, false), (false, true, false), (false, true, true), (true, false, false), (true, true, false), (true, true, true)]
            {
                if code.is_empty() && !deployment {
                    continue;
                }
                let case = format!("{what}, deployment {deployment}, strict {strict}, piped {piped}");
                let state = three_witnesses(mem(), mem());
                with_money(&state);
                let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
                settings.put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
                settings.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
                let hash = tron_crypto::hash::keccak256(code);
                let mut contract = tron_proto::Account { address: CONTRACT.to_vec(), ..Default::default() };
                if !code.is_empty() {
                    contract.code = code.to_vec();
                    contract.code_hash = hash.to_vec();
                    tron_chainbase::CodeStore::new(state.code.clone().unwrap()).put(&hash, code).unwrap();
                }
                tron_chainbase::AccountStore::new(state.accounts.clone()).put(&Address::from_raw(CONTRACT), &contract).unwrap();
                let row = tron_proto::SmartContract { contract_address: CONTRACT.to_vec(), ..Default::default() };
                tron_chainbase::ContractStore::new(state.contracts.clone()).put(&Address::from_raw(CONTRACT), &row).unwrap();

                let root = tmp_checkpoint_root("out-of-time");
                let mut driver = strict_driver(&state, &root);
                let config = tron_executor::ExecConfig { verify_contract_ret: strict, ..driver.exec_config };
                driver = driver.with_exec_config(config);
                let chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
                let id = |block: &Block| block_id_from_block(block).unwrap();
                if piped {
                    driver.open_pipeline();
                }
                chain.iter().for_each(|block| take(&mut driver, block));
                let before = (!piped).then(|| rows_of(&state));
                let last = id(&chain[1]);

                // The same call in a block of the slot `slot`, which says that it ended with `result`.
                let block = |slot: i64, result: ContractResult| {
                    let (kind, name, value) = if deployment {
                        let create = tron_proto::CreateSmartContract {
                            owner_address: ALICE.to_vec(),
                            new_contract: Some(tron_proto::SmartContract {
                                origin_address: ALICE.to_vec(),
                                bytecode: code.to_vec(),
                                origin_energy_limit: 10_000,
                                ..Default::default()
                            }),
                            ..Default::default()
                        };
                        (ContractType::CreateSmartContract, "CreateSmartContract", create.encode_to_vec())
                    } else {
                        let trigger = tron_proto::TriggerSmartContract {
                            owner_address: ALICE.to_vec(),
                            contract_address: CONTRACT.to_vec(),
                            ..Default::default()
                        };
                        (ContractType::TriggerSmartContract, "TriggerSmartContract", trigger.encode_to_vec())
                    };
                    let mut block = with_transfer(slot, 3, &last, &id(&chain[0]), |raw| {
                        raw.fee_limit = energy * 100;
                        raw.contract[0].r#type = kind as i32;
                        raw.contract[0].parameter =
                            Some(prost_types::Any { type_url: format!("type.googleapis.com/protocol.{name}"), value });
                    });
                    let ret = tron_proto::transaction::Result { contract_ret: result as i32, ..Default::default() };
                    block.transactions[0].ret = vec![ret];
                    let root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
                    block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = root;
                    sign_block(&mut block, &on_turn(slot).1).unwrap();
                    block
                };

                if computed != OutOfTime {
                    let outcome = driver.accept_block(&block(3, OutOfTime), None);
                    let AcceptOutcome::RejectedValidation(why) = &outcome else { panic!("{case}: {outcome:?}") };
                    assert!(why.contains("did not run out of time") && why.contains(computed.as_str_name()), "{case}: {why}");
                    assert!(!driver.halt.is_set(), "{case}");
                    assert_eq!(driver.executed_head().unwrap(), Some(last), "{case}");
                    if let Some(before) = before {
                        assert!(rows_of(&state) == before, "{case}: something of the block is left");
                    }
                }
                let right = block(4, computed);
                take(&mut driver, &right);
                assert_eq!(driver.executed_head().unwrap(), Some(id(&right)), "{case}");
                driver.close_pipeline();
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// A block with a call of a contract without code: java throws for it, so nobody has such a
    /// block. It is refused whatever it says of the call and whatever it sends, nobody halts, nothing
    /// of it stays, and the block that calls a contract with a STOP is taken in its place.
    #[test]
    fn a_block_that_calls_a_contract_without_code_makes_room_for_another() {
        use prost::Message;
        use tron_proto::transaction::contract::ContractType::TriggerSmartContract;
        use tron_proto::transaction::result::ContractResult::{self, OutOfTime, Revert, Success};
        const EMPTY: [u8; 21] = [0x41; 21];
        const STOPS: [u8; 21] = hex!("414242424242424242424242424242424242424242");
        for (value, empty_row, recorded) in
            [(0, false, Some(Success)), (5, false, Some(Success)), (0, true, Some(OutOfTime)), (5, true, Some(Revert)), (0, false, None)]
        {
            for (strict, piped) in [(false, false), (true, false), (true, true)] {
                let case = format!("value {value}, empty row {empty_row}, {recorded:?}, strict {strict}, piped {piped}");
                let state = three_witnesses(mem(), mem());
                with_money(&state);
                DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
                let codes = tron_chainbase::CodeStore::new(state.code.clone().unwrap());
                for (address, code) in [(EMPTY, empty_row.then_some(&[][..])), (STOPS, Some(&[0u8][..]))] {
                    let account = tron_proto::Account { address: address.to_vec(), ..Default::default() };
                    let contract = tron_proto::SmartContract { contract_address: address.to_vec(), ..Default::default() };
                    let address = Address::from_raw(address);
                    tron_chainbase::AccountStore::new(state.accounts.clone()).put(&address, &account).unwrap();
                    tron_chainbase::ContractStore::new(state.contracts.clone()).put(&address, &contract).unwrap();
                    if let Some(code) = code {
                        codes.put(address.as_bytes(), code).unwrap();
                    }
                }
                let root = tmp_checkpoint_root("no-code");
                let mut driver = strict_driver(&state, &root);
                let config = tron_executor::ExecConfig { verify_contract_ret: strict, ..driver.exec_config };
                driver = driver.with_exec_config(config);
                let chain = blocks_in(&[1, 2], BlockId::from_raw([0; 32]));
                let id = |block: &Block| block_id_from_block(block).unwrap();
                if piped {
                    driver.open_pipeline();
                }
                chain.iter().for_each(|block| take(&mut driver, block));
                let before = (!piped).then(|| rows_of(&state));
                let last = id(&chain[1]);
                let block = |slot: i64, callee: [u8; 21], result: Option<ContractResult>| {
                    let call = tron_proto::TriggerSmartContract {
                        owner_address: ALICE.to_vec(),
                        contract_address: callee.to_vec(),
                        call_value: value,
                        ..Default::default()
                    };
                    let mut block = with_transfer(slot, 3, &last, &id(&chain[0]), |raw| {
                        raw.fee_limit = 100_000;
                        raw.contract[0].r#type = TriggerSmartContract as i32;
                        raw.contract[0].parameter = Some(prost_types::Any {
                            type_url: "type.googleapis.com/protocol.TriggerSmartContract".into(),
                            value: call.encode_to_vec(),
                        });
                    });
                    let ret = |code| tron_proto::transaction::Result { contract_ret: code as i32, ..Default::default() };
                    block.transactions[0].ret = result.map(ret).into_iter().collect();
                    let root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
                    block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = root;
                    sign_block(&mut block, &on_turn(slot).1).unwrap();
                    block
                };

                let outcome = driver.accept_block(&block(3, EMPTY, recorded), None);
                let AcceptOutcome::RejectedValidation(why) = &outcome else { panic!("{case}: {outcome:?}") };
                assert!(why.contains("has no code"), "{case}: {why}");
                assert!(!driver.halt.is_set(), "{case}");
                assert_eq!(driver.executed_head().unwrap(), Some(last), "{case}");
                if let Some(before) = before {
                    assert!(rows_of(&state) == before, "{case}: something of the block is left");
                }
                let right = block(4, STOPS, Some(Success));
                take(&mut driver, &right);
                assert_eq!(driver.executed_head().unwrap(), Some(id(&right)), "{case}");
                driver.close_pipeline();
                let called = tron_chainbase::AccountStore::new(state.accounts.clone()).get(&Address::from_raw(STOPS)).unwrap();
                assert_eq!(called.unwrap().balance, value, "{case}");
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// What java `VMActuator.validate` throws for is in no block of java's: a call or a deployment
    /// that our machine could run is refused all the same. Nobody halts, nothing of the block stays, and
    /// another block of that height is taken. What java lets through, before a rule began or without the
    /// proposal, is taken. The door of the pool and the selection for a block of our own say the same,
    /// but that they do not ask for a result.
    #[test]
    fn a_block_with_a_call_java_does_not_validate_makes_room_for_another() {
        use prost::Message;
        use tron_chainbase::{AccountStore, CodeStore, ContractStore};
        use tron_proto::transaction::contract::ContractType;
        use tron_proto::transaction::result::ContractResult::Success;
        use tron_proto::{CreateSmartContract, SmartContract, TriggerSmartContract};
        const STOPS: [u8; 21] = hex!("414242424242424242424242424242424242424242");
        const CREATOR: [u8; 21] = hex!("414343434343434343434343434343434343434343");
        enum Kind {
            Call(fn(&mut TriggerSmartContract)),
            Deploy(fn(&mut CreateSmartContract)),
        }
        use Kind::{Call, Deploy};
        // The state before the block; the address is the one a deployment gets.
        type State = fn(&StateBackends, &DynamicPropertiesStore, &Address);
        fn of(create: &mut CreateSmartContract) -> &mut SmartContract {
            create.new_contract.as_mut().unwrap()
        }
        fn creator_gives(state: &StateBackends, limit: i64) {
            let account = tron_proto::Account { address: CREATOR.to_vec(), ..Default::default() };
            AccountStore::new(state.accounts.clone()).put(&Address::from_raw(CREATOR), &account).unwrap();
            let row = SmartContract {
                contract_address: STOPS.to_vec(),
                origin_address: CREATOR.to_vec(),
                origin_energy_limit: limit,
                ..Default::default()
            };
            ContractStore::new(state.contracts.clone()).put(&Address::from_raw(STOPS), &row).unwrap();
        }
        const AS_IT_IS: State = |_, _, _| ();
        // What is wrong, whether the energy limit's hard fork is passed, the state, the transaction,
        // whether the block says how it ended, and why it is refused.
        let cases: [(&str, bool, State, Kind, bool, Option<&str>); 40] = [
            ("a call", true, AS_IT_IS, Call(|_| ()), true, None),
            ("a deployment", true, AS_IT_IS, Deploy(|_| ()), true, None),
            ("no VM", true, |_, s, _| s.put_long(b"ALLOW_CREATION_OF_CONTRACTS", 0), Call(|_| ()), true, Some("VM work is off, need")),
            ("no VM", true, |_, s, _| s.put_long(b"ALLOW_CREATION_OF_CONTRACTS", 0), Deploy(|_| ()), true, Some("vm work is off, need")),
            ("no result", true, AS_IT_IS, Call(|_| ()), false, Some("does not say how the call ended")),
            ("no result", true, AS_IT_IS, Deploy(|_| ()), false, Some("does not say how the call ended")),
            ("no contract", true, |b, _, _| b.contracts.delete(&STOPS).unwrap(), Call(|_| ()), true, Some("No contract or not a smart contract")),
            ("no code", true, |b, _, _| b.code.as_ref().unwrap().delete(&STOPS).unwrap(), Call(|_| ()), true, Some(tron_executor::NO_CODE)),
            ("call value", true, AS_IT_IS, Call(|c| c.call_value = -1), true, Some("callValue must be >= 0")),
            ("call value", false, AS_IT_IS, Call(|c| c.call_value = -1), true, None),
            ("call value", true, AS_IT_IS, Deploy(|c| of(c).call_value = -1), true, Some("callValue must be >= 0")),
            ("token value", true, AS_IT_IS, Call(|c| c.call_token_value = -1), true, Some("tokenValue must be >= 0")),
            ("token value", true, AS_IT_IS, Deploy(|c| c.call_token_value = -1), true, Some("tokenValue must be >= 0")),
            ("no token", true, AS_IT_IS, Call(|c| c.call_token_value = 1), true, Some("invalid arguments with tokenValue")),
            ("no token", true, AS_IT_IS, Deploy(|c| c.call_token_value = 1), true, Some("invalid arguments with tokenValue")),
            ("token", true, AS_IT_IS, Call(|c| c.token_id = 1_000_000), true, Some("tokenId must be > 1000000")),
            ("token", true, AS_IT_IS, Call(|c| c.token_id = 1), true, Some("tokenId must be > 1000000")),
            ("token", true, AS_IT_IS, Call(|c| c.token_id = 1_000_001), true, None),
            ("token", true, AS_IT_IS, Deploy(|c| c.token_id = 1_000_000), true, Some("tokenId must be > 1000000")),
            ("token, one signature", true, |_, s, _| s.put_long(b"ALLOW_MULTI_SIGN", 0), Call(|c| c.token_id = 1), true, None),
            ("token, not sent", true, |_, s, _| s.put_long(b"ALLOW_TVM_TRANSFER_TRC10", 0), Call(|c| c.token_id = 1), true, None),
            ("fee limit", true, |_, s, _| s.put_long(b"MAX_FEE_LIMIT", 99_999), Call(|_| ()), true, Some("")),
            ("fee limit", true, |_, s, _| s.put_long(b"MAX_FEE_LIMIT", 99_999), Deploy(|_| ()), true, Some("")),
            ("creator's limit", true, |b, _, _| creator_gives(b, -1), Call(|_| ()), true, Some("originEnergyLimit can't be < 0")),
            ("creator's limit", false, |b, _, _| creator_gives(b, -1), Call(|_| ()), true, None),
            ("creator's limit", true, |b, _, _| creator_gives(b, 0), Call(|_| ()), true, None),
            ("another's", true, AS_IT_IS, Deploy(|c| of(c).origin_address = CREATOR.to_vec()), true, Some("OwnerAddress is not equals OriginAddress")),
            ("name", true, AS_IT_IS, Deploy(|c| of(c).name = vec![b'a'; 33]), true, Some("contractName's length")),
            ("name", true, AS_IT_IS, Deploy(|c| of(c).name = vec![b'a'; 32]), true, None),
            // 16 characters of two bytes, and 17.
            ("name, in bytes", true, AS_IT_IS, Deploy(|c| of(c).name = "\u{e9}".repeat(16).into()), true, None),
            ("name, in bytes", true, AS_IT_IS, Deploy(|c| of(c).name = "\u{e9}".repeat(17).into()), true, Some("contractName's length")),
            ("name, not UTF-8", true, AS_IT_IS, Deploy(|c| of(c).name = vec![0xff]), true, Some("Cannot get CreateSmartContract")),
            ("percent", true, AS_IT_IS, Deploy(|c| of(c).consume_user_resource_percent = -1), true, Some("percent must be")),
            ("percent", true, AS_IT_IS, Deploy(|c| of(c).consume_user_resource_percent = 101), true, Some("percent must be")),
            ("percent", true, AS_IT_IS, Deploy(|c| of(c).consume_user_resource_percent = 100), true, None),
            (
                "an account there",
                true,
                |b, _, made| {
                    let account = tron_proto::Account { address: made.as_bytes().to_vec(), balance: 1, ..Default::default() };
                    AccountStore::new(b.accounts.clone()).put(made, &account).unwrap();
                },
                Deploy(|_| ()),
                true,
                Some("Trying to create a contract with existing contract address: T"),
            ),
            ("own limit", true, AS_IT_IS, Deploy(|c| of(c).origin_energy_limit = 0), true, Some("The originEnergyLimit must be > 0")),
            ("own limit", true, AS_IT_IS, Deploy(|c| of(c).origin_energy_limit = -1), true, Some("The originEnergyLimit must be > 0")),
            ("own limit", false, AS_IT_IS, Deploy(|c| of(c).origin_energy_limit = 0), true, None),
            ("own limit", false, AS_IT_IS, Deploy(|c| of(c).origin_energy_limit = -1), true, None),
        ];
        for (number, (what, forked, prepare, kind, says, refused)) in cases.iter().enumerate() {
            for (strict, piped) in [(false, false), (true, false), (true, true)] {
                let case = format!("{number}: {what}, forked {forked}, strict {strict}, piped {piped}");
                let id = |block: &Block| block_id_from_block(block).unwrap();
                let mut below = [0; 32];
                if *forked {
                    below[..8].copy_from_slice(&tron_chainbase::ENERGY_LIMIT_HARD_FORK_BLOCK.to_be_bytes());
                }
                let below = BlockId::from_raw(below);
                let chain = blocks_in(&[1, 2], below);
                let last = id(&chain[1]);
                let (name, r#type, value) = match kind {
                    Call(change) => {
                        let mut call = TriggerSmartContract {
                            owner_address: ALICE.to_vec(),
                            contract_address: STOPS.to_vec(),
                            ..Default::default()
                        };
                        change(&mut call);
                        ("TriggerSmartContract", ContractType::TriggerSmartContract, call.encode_to_vec())
                    }
                    Deploy(change) => {
                        let mut create = CreateSmartContract {
                            owner_address: ALICE.to_vec(),
                            new_contract: Some(SmartContract {
                                origin_address: ALICE.to_vec(),
                                bytecode: vec![0],
                                origin_energy_limit: 1,
                                ..Default::default()
                            }),
                            ..Default::default()
                        };
                        change(&mut create);
                        ("CreateSmartContract", ContractType::CreateSmartContract, create.encode_to_vec())
                    }
                };
                let height = last.num() as i64 + 1;
                let mut block = with_transfer(3, height, &last, &id(&chain[0]), |raw| {
                    raw.fee_limit = 100_000;
                    raw.contract[0].r#type = r#type as i32;
                    raw.contract[0].parameter =
                        Some(prost_types::Any { type_url: format!("type.googleapis.com/protocol.{name}"), value });
                });
                if *says {
                    block.transactions[0].ret =
                        vec![tron_proto::transaction::Result { contract_ret: Success as i32, ..Default::default() }];
                    let root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
                    block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = root;
                    sign_block(&mut block, &on_turn(3).1).unwrap();
                }

                let state = three_witnesses(mem(), mem());
                with_money(&state);
                let settings = DynamicPropertiesStore::new(state.dyn_props.clone());
                for name in [
                    &b"ALLOW_CREATION_OF_CONTRACTS"[..],
                    b"ALLOW_TVM_TRANSFER_TRC10",
                    b"ALLOW_MULTI_SIGN",
                    b"ALLOW_TVM_CONSTANTINOPLE",
                ] {
                    settings.put_long(name, 1);
                }
                let stops = Address::from_raw(STOPS);
                let account = tron_proto::Account { address: STOPS.to_vec(), ..Default::default() };
                let row = SmartContract { contract_address: STOPS.to_vec(), ..Default::default() };
                AccountStore::new(state.accounts.clone()).put(&stops, &account).unwrap();
                ContractStore::new(state.contracts.clone()).put(&stops, &row).unwrap();
                CodeStore::new(state.code.clone().unwrap()).put(&STOPS, &[0]).unwrap();
                let tx_id = tron_types::tx_id(&block.transactions[0]).unwrap();
                let made = tron_tvm::execute::derive_top_level_contract_address(&tx_id, &ALICE);
                prepare(&state, &settings, &Address::from_raw(made));

                let root = tmp_checkpoint_root("validate");
                let mut driver = strict_driver(&state, &root);
                let config = tron_executor::ExecConfig { verify_contract_ret: strict, ..driver.exec_config };
                driver = driver.with_exec_config(config);
                if piped {
                    driver.open_pipeline();
                }
                chain.iter().for_each(|block| take(&mut driver, block));
                let before = (!piped).then(|| rows_of(&state));

                if !piped && !strict {
                    let refused = refused.filter(|_| *says);
                    let mut asked = block.transactions[0].clone();
                    asked.ret.clear();
                    let pool = tron_mempool::TxMempool::new(Default::default())
                        .with_properties(DynamicPropertiesStore::new(state.dyn_props.clone()))
                        .with_refusals(crate::mempool_validator::refusals(&state))
                        .with_validator(crate::mempool_validator::build(&state));
                    match (pool.submit_local(&asked.encode_to_vec()), refused) {
                        (Ok(_), None) => {}
                        (Err(tron_mempool::MempoolError::ValidationFailed(said)), Some(why)) => {
                            use tron_mempool::RefusalCode;
                            let code = if *what == "no code" { RefusalCode::Other } else { RefusalCode::ContractValidate };
                            assert!(!said.not_judged && said.reason.contains(why), "{case}: the pool: {said:?}");
                            assert_eq!(said.code, code, "{case}: the pool: {said:?}");
                        }
                        (said, _) => panic!("{case}: the pool: {said:?}"),
                    }

                    let draft = tron_executor::BlockDraft {
                        parent: last,
                        number: height,
                        timestamp_ms: SLOT_0 + 3 * 3000,
                        witness_address: on_turn(3).0.to_vec(),
                        version: 28,
                    };
                    let limits = tron_executor::SelectionLimits {
                        max_transactions: 10,
                        max_pq_transactions: 10,
                        empty_block_size: 200,
                        deadline: None,
                    };
                    let pass = |_: &tron_executor::Candidate<'_>| tron_executor::Gate::Pass;
                    let selection =
                        tron_executor::select_transactions(&state, &draft, &[asked], limits, &config, &pass).unwrap();
                    match refused {
                        None => assert_eq!(selection.kept, [0], "{case}: the selection: {:?}", selection.dropped),
                        Some(why) => {
                            let dropped = format!("{:?}", selection.dropped);
                            assert!(selection.kept.is_empty() && dropped.contains(why), "{case}: the selection: {dropped}");
                        }
                    }
                }

                let outcome = driver.accept_block(&block, None);
                let head = match refused {
                    Some(why) => {
                        let AcceptOutcome::RejectedValidation(said) = &outcome else { panic!("{case}: {outcome:?}") };
                        assert!(said.contains(why), "{case}: {said}");
                        assert!(!driver.halt.is_set(), "{case}");
                        assert_eq!(driver.executed_head().unwrap(), Some(last), "{case}");
                        if let Some(before) = before {
                            assert!(rows_of(&state) == before, "{case}: something of the block is left");
                        }
                        let another = with_transfer(4, height, &last, &id(&chain[0]), |_| ());
                        take(&mut driver, &another);
                        id(&another)
                    }
                    None => {
                        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{case}: {outcome:?}");
                        id(&block)
                    }
                };
                assert_eq!(driver.executed_head().unwrap(), Some(head), "{case}");
                driver.close_pipeline();
                let _ = std::fs::remove_dir_all(&root);
            }
        }
    }

    /// On a branch a transaction may name only blocks of that branch and those below it (java
    /// `validateTapos` in `applyBlock`), and may have expired no more than elsewhere. One that does not
    /// hold, in the last block or in one below it, leaves the old branch as it was.
    #[test]
    fn a_branch_does_not_come_in_with_a_transaction_of_the_old_one() {
        for (what, place) in [("names the old branch", 3), ("names the old branch", 4), ("expired", 3), ("expired", 4)] {
            let case = format!("{what}, block {place}");
            let state = three_witnesses(mem(), mem());
            with_money(&state);
            let root = tmp_checkpoint_root("tapos");
            let mut driver = strict_driver(&state, &root);
            let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
            chain.iter().for_each(|block| take(&mut driver, block));
            let id = |block: &Block| block_id_from_block(block).unwrap();
            let before = rows_of(&state);

            let made = |slot, num, parent: &BlockId, bad: bool| match (bad, what) {
                (false, _) => block_in(slot, slot, num, parent),
                (true, "expired") => with_transfer(slot, num, parent, &id(&chain[0]), |raw| raw.expiration = SLOT_0 + 6000),
                (true, _) => with_transfer(slot, num, parent, &id(&chain[2]), |_| ()),
            };
            let third = made(4, 3, &id(&chain[1]), place == 3);
            let fourth = made(5, 4, &id(&third), place == 4);
            let outcome = driver.accept_block(&third, None);
            assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{case}: {outcome:?}");
            let outcome = driver.accept_block(&fourth, None);
            assert!(matches!(outcome, AcceptOutcome::RejectedValidation(_)), "{case}: {outcome:?}");
            assert_eq!(driver.executed_head().unwrap(), Some(id(&chain[2])), "{case}");
            assert!(rows_of(&state) == before, "{case}: the old branch is not as it was");
            assert!(!driver.halt.is_set(), "{case}");

            // One that names a block of the new branch, which the index has only while the chain changes.
            let third = block_in(4, 4, 3, &id(&chain[1]));
            let fourth = with_transfer(6, 4, &id(&third), &id(&third), |_| ());
            driver.accept_block(&third, None);
            let outcome = driver.accept_block(&fourth, None);
            assert_eq!(driver.executed_head().unwrap(), Some(id(&fourth)), "{case}: {outcome:?}");
            let _ = std::fs::remove_dir_all(&root);
        }
    }

    /// While the chain changes to a branch the block a transaction names cannot be read, once: that is
    /// no fault of the branch, and it is taken when it comes again.
    #[test]
    fn a_branch_whose_named_block_cannot_be_read_is_taken_later() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let armed = Arc::new(AtomicBool::new(false));
        let once = armed.clone();
        // Nobody else asks for the name of block 1 then.
        let index: Arc<dyn KvBackend> = Asking::new(mem(), move |asks| match asks {
            Asks::Get(key) if key == 1i64.to_be_bytes() && once.swap(false, Ordering::SeqCst) => {
                Err(tron_chainbase::KvError::Backend("a bad sector".into()))
            }
            _ => Ok(()),
        });
        let state = StateBackends { block_index: Some(index), ..three_witnesses(mem(), mem()) };
        with_money(&state);
        let root = tmp_checkpoint_root("tapos-unread");
        let mut driver = strict_driver(&state, &root);
        let chain = blocks_in(&[1, 2, 3], BlockId::from_raw([0; 32]));
        chain.iter().for_each(|block| take(&mut driver, block));
        let id = |block: &Block| block_id_from_block(block).unwrap();
        let before = rows_of(&state);
        let third = block_in(4, 4, 3, &id(&chain[1]));
        let fourth = with_transfer(5, 4, &id(&third), &id(&chain[0]), |_| ());
        driver.accept_block(&third, None);

        armed.store(true, Ordering::SeqCst);
        let outcome = driver.accept_block(&fourth, None);
        assert!(!armed.load(Ordering::SeqCst), "the name was not asked for");
        assert!(matches!(outcome, AcceptOutcome::StorageFailed(_)), "{outcome:?}");
        assert!(!driver.halt.is_set());
        assert_eq!(driver.executed_head().unwrap(), Some(id(&chain[2])));
        assert!(rows_of(&state) == before, "the old branch is not as it was");

        for block in [&third, &fourth] {
            driver.accept_block(block, None);
        }
        assert_eq!(driver.executed_head().unwrap(), Some(id(&fourth)));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Without `with_pipelined_apply`, opening the window is a no-op and
    /// the classic synchronous path runs (guards against accidental
    /// always-on pipelining for drivers that never opted in).
    #[test]
    fn pipeline_does_not_open_unless_enabled() {
        let state = mem_state();
        let root = tmp_checkpoint_root("disabled");
        let mut driver = driver_with(state, mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_checkpoint(tron_chainbase::CheckPointV2::new(&root));
        driver.open_pipeline();
        assert!(!driver.pipeline_open);
        assert!(driver.pipeline.is_none());
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Block 3 arrives BEFORE its parent block 2 and is stashed as an orphan;
    /// when 2 links, 3 must be re-accepted through the FULL path — persisted
    /// to block_store, indexed, executed — not silently linked in-tree. Linked
    /// but not persisted, it would make the solidified-containment gate's
    /// block_store parent walk hit `NotFound` and reject every head promotion.
    #[test]
    fn out_of_order_orphan_is_reaccepted_persisted_and_executed() {
        use prost::Message as _;
        let state = mem_state();
        let blocks_be = mem();
        let mut driver = driver_with(state.clone(), blocks_be.clone())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()));

        let b1 = signed_block(1, [0u8; 32]);
        let id1 = block_id_from_block(&b1).unwrap();
        let b2 = signed_block(2, *id1.as_bytes());
        let id2 = block_id_from_block(&b2).unwrap();
        let b3 = signed_block(3, *id2.as_bytes());
        let id3 = block_id_from_block(&b3).unwrap();

        assert!(matches!(driver.accept_block(&b1, None), AcceptOutcome::Accepted(_)));

        // b3 arrives before its parent b2 → stashed as an orphan.
        driver.pending_raw_block = Some(Bytes::from(b3.encode_to_vec()));
        assert!(
            matches!(driver.accept_block(&b3, None),
                AcceptOutcome::RejectedValidation(ref r) if r.contains("unlinked")),
            "b3 must be stashed as unlinked"
        );

        // b2 arrives: it applies AND the stashed b3 is re-fed in the SAME call.
        // If b3 were only linked, it would become the khaos head without being
        // stored: accepting b2 returns SideFork and the head never advances.
        assert!(
            matches!(driver.accept_block(&b2, None), AcceptOutcome::Accepted(_)),
            "b2 must apply cleanly, not SideFork behind a promoted-but-unstored orphan"
        );

        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        assert_eq!(
            dp.latest_block_header_number().unwrap(),
            3,
            "the orphan b3 must EXECUTE (head advances to 3)"
        );
        assert!(
            BlockStore::new(blocks_be).get(&id3).is_ok(),
            "the orphan b3 must be PERSISTED to block_store — the wedge root was linked-but-unstored"
        );
        assert_eq!(
            BlockIndexStore::new(state.block_index.clone().unwrap()).get(3).unwrap(),
            id3,
            "the orphan b3 must be INDEXED"
        );
        assert!(driver.khaos().contains_in_linked(&id3));
    }

    /// A stashed chain longer than one re-feed pass is applied in pieces and
    /// never dropped. Re-feeding ~1000 stashed descendants inside ONE accept
    /// holds the apply lock for minutes, until every peer is gone with
    /// PING_TIMEOUT; and a block that is dropped was already delivered, so the
    /// fetch pool never asks for it again and the head stays right below it.
    #[test]
    fn long_orphan_chain_is_refed_in_bounded_passes_without_dropping() {
        use prost::Message as _;
        let state = mem_state();
        let mut driver = driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()));
        // One orphan per pass.
        driver.refeed_budget = Duration::ZERO;

        let mut chain = vec![signed_block(1, [0u8; 32])];
        for n in 2..=6 {
            let parent = block_id_from_block(chain.last().unwrap()).unwrap();
            chain.push(signed_block(n, *parent.as_bytes()));
        }
        assert!(matches!(driver.accept_block(&chain[0], None), AcceptOutcome::Accepted(_)));
        // Blocks 3..=6 arrive before block 2.
        for b in chain[2..].iter().rev() {
            driver.pending_raw_block = Some(Bytes::from(b.encode_to_vec()));
            assert!(matches!(driver.accept_block(b, None),
                AcceptOutcome::RejectedValidation(ref r) if r.contains("unlinked")));
        }
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        let head = || dp.latest_block_header_number().unwrap();

        // Block 2 applies and the pass re-feeds exactly one descendant.
        assert!(matches!(driver.accept_block(&chain[1], None), AcceptOutcome::Accepted(_)));
        assert_eq!(head(), 3);
        assert_eq!(driver.ready_orphans.len(), 1, "block 4 waits for the next pass");

        // Each later pass (the leader's drain tick) continues the chain.
        assert_eq!(driver.refeed_ready_orphans_if_any(), 1);
        assert_eq!(head(), 4);
        assert_eq!(driver.refeed_ready_orphans_if_any(), 1);
        assert_eq!(driver.refeed_ready_orphans_if_any(), 1);
        assert_eq!(head(), 6, "the whole stashed chain is applied, nothing dropped");
        assert_eq!(driver.refeed_ready_orphans_if_any(), 0);
    }

    /// A confirmed-state read must get the apply lock promptly while an
    /// applier releases and immediately retakes it, as bulk sync does batch
    /// after batch. On mainnet catch-up `walletsolidity/getnowblock` waited
    /// past 25 s on the unfair mutex and the indexer reported a lost node.
    #[test]
    fn a_reader_is_not_starved_by_a_back_to_back_applier() {
        let leadership = Arc::new(SyncLeadership::new());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let applier = {
            let (leadership, stop) = (leadership.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut batches = 0u64;
                while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                    let _apply = leadership.lock_apply();
                    std::thread::sleep(Duration::from_millis(5));
                    batches += 1;
                }
                batches
            })
        };
        std::thread::sleep(Duration::from_millis(30));
        let mut worst = Duration::ZERO;
        for _ in 0..40 {
            std::thread::sleep(Duration::from_millis(3));
            let asked = Instant::now();
            drop(leadership.lock_apply_for_read());
            worst = worst.max(asked.elapsed());
        }
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(applier.join().unwrap() >= 10, "the applier must keep making progress");
        assert!(worst < Duration::from_millis(100), "a read waited {worst:?}");
        assert!(!leadership.readers_waiting());
    }

    /// An answer that panics while it reads under the apply lock changed nothing:
    /// blocks are applied after it, and other answers read.
    #[test]
    fn a_read_that_panics_does_not_stop_the_applier() {
        let leadership = Arc::new(SyncLeadership::new());
        let gate = leadership.committed_read_gate();
        let answer = || gate.read(&mut || panic!("a test of a panic"));
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(answer)).is_err());
        drop(leadership.lock_apply());
        assert!(gate.read(&mut || Ok(serde_json::Value::Null)).is_ok());
    }

    /// The stores can fail without a change of the state being counted. No read of the final
    /// state has an answer from then on, in the words of the gate.
    #[test]
    fn a_stopped_node_gives_no_final_state() {
        let leadership = Arc::new(SyncLeadership::new());
        let props = mem();
        let dp = DynamicPropertiesStore::new(props.clone());
        dp.save_latest_block_header_number(1);
        dp.save_latest_solidified_block_num(1);
        let undo = tron_chainbase::BlockUndoStore::new(mem());
        let rpc = tron_rpc::RpcState::new(mem(), mem(), mem(), mem(), props.clone(), 1)
            .with_final_state(undo.clone(), vec![(tron_chainbase::UndoStoreId::DynProps, props)])
            .with_may_read(leadership.may_read())
            .with_committed_read_gate(leadership.committed_read_gate());
        let reads = std::cell::Cell::new(0);
        let ask = |stop: bool| {
            tron_rpc::methods::at_final_state(&rpc, |_| {
                reads.set(reads.get() + 1);
                if stop {
                    leadership.halt.set("a test of a failed store");
                }
                Ok(())
            })
            .map_err(|e| e.message)
        };
        assert_eq!((ask(false), reads.get()), (Ok(()), 1));
        let refused = "the stores have failed; the node must be started again";
        assert_eq!((ask(true), reads.get()), (Err(refused.into()), 2), "stopped in the middle of the read");
        assert_eq!((ask(false), reads.get()), (Err(refused.into()), 2), "stopped before the read");
        assert!(undo.changes().at_rest().is_some(), "the count of changes knows nothing of it");
        let gated = leadership.committed_read_gate().read(&mut || Ok(serde_json::Value::Null));
        assert_eq!(gated.unwrap_err().message, refused);
    }

    /// Pins the PRODUCTION single-applier guard on the pool-drain path
    /// (`drain_pool`), not just the `accept_block_synced` test entry: while
    /// another holder owns the fleet apply lock, `drain_pool` must BLOCK
    /// before it mutates — the head cannot advance — and it applies only once
    /// the lock is released. Ablation: drop the `lock_apply()` acquisition in
    /// `drain_pool` and the block is applied while the lock is held (head
    /// advances inside the held window), tripping the mid-window assertion.
    /// A leader that is displaced while it still holds a stashed block must
    /// not take it out of the fleet: the pool has forgotten the id, so the
    /// next leader's queue would start above a hole nobody refetches.
    #[test]
    fn displaced_leader_returns_stashed_blocks_to_the_pool() {
        use prost::Message as _;
        let state = mem_state();
        let pool = Arc::new(SyncFetchPool::new());
        let mut driver = driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_fetch_pool(pool.clone());
        driver.refeed_budget = Duration::ZERO;

        let mut chain = vec![signed_block(1, [0u8; 32])];
        for n in 2..=5 {
            let parent = block_id_from_block(chain.last().unwrap()).unwrap();
            chain.push(signed_block(n, *parent.as_bytes()));
        }
        let ids: Vec<[u8; 32]> = chain
            .iter()
            .map(|b| *block_id_from_block(b).unwrap().as_bytes())
            .collect();
        assert!(matches!(driver.accept_block(&chain[0], None), AcceptOutcome::Accepted(_)));
        for b in chain[2..].iter().rev() {
            driver.pending_raw_block = Some(Bytes::from(b.encode_to_vec()));
            driver.accept_block(b, None);
        }
        assert!(matches!(driver.accept_block(&chain[1], None), AcceptOutcome::Accepted(_)));
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        let head = || dp.latest_block_header_number().unwrap();
        assert_eq!(head(), 3);
        assert_eq!(driver.ready_orphans.len(), 1, "block 4 is held by this driver only");
        assert_eq!(pool.locate(&ids[3]), "untracked");

        // Displaced: the held body goes back where the next leader finds it.
        assert_eq!(driver.return_orphans_to_pool(), 1);
        assert!(driver.ready_orphans.is_empty());
        assert_eq!(pool.locate(&ids[3]), "ready");

        // The takeover rebuild inherits it and the chain continues.
        let mut expected: std::collections::VecDeque<[u8; 32]> = pool
            .ordered_ids_above(head() - 1)
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        assert_eq!(expected.front(), Some(&ids[3]));
        let (mut prev, mut ts) = (None, 0i64);
        driver.drain_pool(&pool, &mut expected, "next-leader", &mut prev, &mut ts);
        driver.refeed_ready_orphans_if_any();
        assert_eq!(head(), 5, "nothing was lost with the displaced leader");
    }

    /// A head-of-line block that fails to apply is fetched again from another
    /// connection a bounded number of times instead of silently vanishing.
    #[test]
    fn failed_head_of_line_block_is_refetched_then_given_up() {
        use prost::Message as _;
        let state = mem_state();
        let pool = Arc::new(SyncFetchPool::new());
        let mut driver = driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_fetch_pool(pool.clone());
        let g = signed_block(1, [0u8; 32]);
        let gid = block_id_from_block(&g).unwrap();
        assert!(matches!(driver.accept_block(&g, None), AcceptOutcome::Accepted(_)));

        // Block 2 with a transaction root that does not match its body.
        let mut bad = signed_block(2, *gid.as_bytes());
        bad.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = vec![0xAA; 32];
        let bad_id = *block_id_from_block(&bad).unwrap().as_bytes();
        let outcome = driver.try_accept_block(&bad, None);
        assert!(
            matches!(BlockDisposition::of(&outcome), BlockDisposition::Failed(_)),
            "fixture must fail validation, got {outcome:?}"
        );

        pool.push_wants([(2i64, bad_id)]);
        let mut expected: std::collections::VecDeque<[u8; 32]> = [bad_id].into();
        let (mut prev, mut ts) = (None, 0i64);
        for attempt in 1..=SyncDriver::MAX_REFETCH_ATTEMPTS as u64 {
            let got = pool.claim(attempt, i64::MAX, 1, 100, Duration::from_secs(60), |_| false);
            assert_eq!(got, vec![bad_id], "attempt {attempt}: offered to a fresh connection");
            pool.deliver(bad_id, bad.encode_to_vec());
            assert_eq!(driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut ts), 0);
            assert_eq!(pool.locate(&bad_id), "want");
            assert_eq!(driver.refetch_attempts.get(&bad_id).copied().map(u64::from), Some(attempt));
            assert_eq!(expected.front(), Some(&bad_id), "still the head of the queue");
        }
        // Out of attempts: dropped, so it cannot block the queue forever.
        let got = pool.claim(99, i64::MAX, 1, 100, Duration::from_secs(60), |_| false);
        assert_eq!(got, vec![bad_id]);
        pool.deliver(bad_id, bad.encode_to_vec());
        driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut ts);
        assert_eq!(pool.locate(&bad_id), "untracked");
        assert!(expected.is_empty());
    }

    /// A queue that starts above a gap must not burn its blocks: they stay
    /// pooled until the head reaches them, and entries the head has already
    /// passed are dropped instead of blocking the front.
    #[test]
    fn drain_keeps_blocks_above_a_gap_and_drops_entries_already_applied() {
        use prost::Message as _;
        let state = mem_state();
        let pool = Arc::new(SyncFetchPool::new());
        let mut driver = driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_fetch_pool(pool.clone());
        let mut chain = vec![signed_block(1, [0u8; 32])];
        for n in 2..=6 {
            let parent = block_id_from_block(chain.last().unwrap()).unwrap();
            chain.push(signed_block(n, *parent.as_bytes()));
        }
        let ids: Vec<[u8; 32]> = chain
            .iter()
            .map(|b| *block_id_from_block(b).unwrap().as_bytes())
            .collect();
        assert!(matches!(driver.accept_block(&chain[0], None), AcceptOutcome::Accepted(_)));
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        let head = || dp.latest_block_header_number().unwrap();
        let deliver = |n: usize| {
            pool.push_wants([(n as i64 + 1, ids[n])]);
            pool.claim(n as u64, i64::MAX, 8, 100, Duration::from_secs(60), |_| false);
            pool.deliver(ids[n], chain[n].encode_to_vec());
        };

        // The queue holds 5 and 6 only; 2..4 are unknown to it (the gap).
        deliver(4);
        deliver(5);
        let mut expected: std::collections::VecDeque<[u8; 32]> = [ids[4], ids[5]].into();
        let (mut prev, mut ts) = (None, 0i64);
        assert_eq!(driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut ts), 0);
        assert_eq!(head(), 1);
        assert_eq!(expected.len(), 2, "nothing consumed");
        assert_eq!(pool.locate(&ids[4]), "ready");
        assert_eq!(pool.locate(&ids[5]), "ready");

        // The gap is learnt later and lands BEHIND the far blocks in the
        // queue; block 2 is also applied out of band while still queued.
        deliver(1);
        deliver(2);
        deliver(3);
        expected.extend([ids[1], ids[2], ids[3]]);
        assert!(matches!(driver.accept_block(&chain[1], None), AcceptOutcome::Accepted(_)));
        assert_eq!(head(), 2);
        let applied = driver.drain_pool(&pool, &mut expected, "p", &mut prev, &mut ts);
        assert_eq!(applied, 4, "3, 4, 5 and 6 applied in order");
        assert_eq!(head(), 6);
        assert!(expected.is_empty());
        for id in &ids[1..] {
            assert_eq!(pool.locate(id), "untracked");
        }
    }

    /// A driver that starts while a block is being applied — stored and
    /// indexed, the head not yet on it — leaves the block alone: only one that
    /// nobody is applying is an orphan of a former run. Deleted, it would be a
    /// hole in the chain this node then serves, and no follower would pass it.
    #[test]
    fn a_starting_driver_leaves_the_block_that_is_being_applied() {
        let state = mem_state();
        let blocks_be = mem();
        let index = BlockIndexStore::new(state.block_index.clone().unwrap());
        let blocks = BlockStore::new(blocks_be.clone());
        let head = DynamicPropertiesStore::new(state.dyn_props.clone());
        let leadership = Arc::new(SyncLeadership::new());
        let mut driver = driver_with(state.clone(), blocks_be).with_leadership(leadership.clone());

        // The applier (the producer or another driver) is in the middle of
        // block 1: its bytes and index entry are written, the head is not.
        let applying = leadership.lock_apply();
        head.save_latest_block_header_number(0);
        let block = signed_block(1, [0u8; 32]);
        let id = block_id_from_block(&block).unwrap();
        blocks.put(&id, &block).unwrap();
        index.put(&id).unwrap();

        std::thread::scope(|s| {
            let started = s.spawn(move || {
                let (_stop, shutdown) = broadcast::channel(1);
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(driver.run(shutdown))
            });
            // It either waits for the applier or is through its start.
            while !leadership.appliers_waiting() && !started.is_finished() {
                std::thread::yield_now();
            }
            head.save_latest_block_header_number(1);
            drop(applying);
            started.join().unwrap();
        });
        assert!(index.get(1).is_ok(), "the index lost the block that was being applied");
        assert!(blocks.get(&id).is_ok(), "the store lost the block that was being applied");
    }

    /// What a stop in the middle of a block left — its bytes and index entry,
    /// the head not on it, nobody applying it — is cleared by the start, and
    /// the same block is then taken and executed as a new one.
    #[test]
    fn a_starting_driver_clears_a_block_cut_short_and_takes_it_again() {
        let state = mem_state();
        let blocks_be = mem();
        let index = BlockIndexStore::new(state.block_index.clone().unwrap());
        let blocks = BlockStore::new(blocks_be.clone());
        let head = DynamicPropertiesStore::new(state.dyn_props.clone());
        let leadership = Arc::new(SyncLeadership::new());
        let mut driver = driver_with(state.clone(), blocks_be)
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_leadership(leadership.clone());
        let first = signed_block(1, [0u8; 32]);
        let first_id = block_id_from_block(&first).unwrap();
        assert!(matches!(driver.accept_block(&first, None), AcceptOutcome::Accepted(_)));
        let cut = signed_block(2, *first_id.as_bytes());
        let id = block_id_from_block(&cut).unwrap();
        blocks.put(&id, &cut).unwrap();
        index.put(&id).unwrap();
        assert_eq!(head.latest_block_header_number(), Some(1));

        let (_stop, shutdown) = broadcast::channel(1);
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(driver.run(shutdown));
        assert!(index.get(2).is_err() && blocks.get(&id).is_err(), "the block cut short is cleared");
        assert!(index.get(1).is_ok() && blocks.get(&first_id).is_ok(), "the executed one stays");
        drop(leadership.lock_apply_for_read());

        assert!(matches!(driver.accept_block(&cut, None), AcceptOutcome::Accepted(_)));
        assert_eq!(head.latest_block_header_number(), Some(2));
        assert!(index.get(2).is_ok() && blocks.get(&id).is_ok());
    }

    #[test]
    fn drain_pool_blocks_on_the_fleet_apply_lock() {
        use prost::Message as _;

        let state = mem_state();
        let leadership = Arc::new(SyncLeadership::new());
        let shared = Arc::new(tron_consensus::KhaosDb::new());
        let pool = Arc::new(SyncFetchPool::new());
        let mut driver = driver_with(state.clone(), mem())
            .with_undo_store(tron_chainbase::BlockUndoStore::new(mem()))
            .with_leadership(leadership.clone())
            .with_shared_khaos(shared.clone())
            .with_fetch_pool(pool.clone());

        // Genesis applied (head = 1); block 2 queued in the pool, ready.
        let g = signed_block(1, [0u8; 32]);
        let gid = block_id_from_block(&g).unwrap();
        assert!(matches!(driver.accept_block(&g, None), AcceptOutcome::Accepted(_)));
        let b2 = signed_block(2, *gid.as_bytes());
        let id2 = block_id_from_block(&b2).unwrap();
        pool.push_wants([(2i64, *id2.as_bytes())]);
        pool.deliver(*id2.as_bytes(), b2.encode_to_vec());
        let mut expected: std::collections::VecDeque<[u8; 32]> = std::collections::VecDeque::new();
        expected.push_back(*id2.as_bytes());

        let head_num = || {
            DynamicPropertiesStore::new(state.dyn_props.clone())
                .latest_block_header_number()
                .unwrap_or(0)
        };
        assert_eq!(head_num(), 1);

        // Hold the fleet apply lock, then run drain_pool on another thread.
        let guard = leadership.lock_apply();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let applied = std::thread::scope(|s| {
            let b = barrier.clone();
            let pool_t = pool.clone();
            let h = s.spawn(move || {
                let mut prev = None;
                let mut ts = 0i64;
                b.wait();
                driver.drain_pool(&pool_t, &mut expected, "probe", &mut prev, &mut ts)
            });
            barrier.wait();
            // While WE hold the lock, drain_pool cannot apply — the head must
            // stay put no matter how long we wait.
            std::thread::sleep(Duration::from_millis(150));
            assert_eq!(head_num(), 1, "drain_pool applied while the fleet apply lock was held");
            drop(guard); // release → drain_pool proceeds
            h.join().unwrap()
        });

        assert_eq!(applied, 1, "the pooled block applies once the lock is free");
        assert_eq!(head_num(), 2, "head advanced after the lock was released");
    }

    /// A block with more than one shielded transfer never enters the fork tree
    /// (java `Manager.pushBlock`); one is not too many.
    #[test]
    fn a_block_with_two_shielded_transfers_is_refused_before_the_fork_tree() {
        use tron_proto::transaction::{contract::ContractType, Contract, Raw};
        let block_with = |shielded: i64| {
            let mut block = signed_block(1, [0u8; 32]);
            block.transactions = (0..shielded)
                .map(|n| tron_proto::Transaction {
                    raw_data: Some(Raw {
                        contract: vec![Contract { r#type: ContractType::ShieldedTransferContract as i32, ..Default::default() }],
                        timestamp: n,
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect();
            let raw = block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap();
            raw.tx_trie_root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
            sign_block(&mut block, &ALICE_PRIV).expect("sign");
            block
        };
        for (shielded, refused) in [(1, false), (2, true)] {
            let mut driver = driver_with(mem_state(), mem());
            let block = block_with(shielded);
            let outcome = driver.try_accept_block(&block, None);
            let too_many = "num: 1, shielded transaction count > 1";
            assert_eq!(
                matches!(&outcome, AcceptOutcome::RejectedValidation(why) if why == too_many),
                refused,
                "{shielded}: {outcome:?}"
            );
            // The one alone came as far as its execution, which finds it in no block for its time.
            let executed = matches!(&outcome, AcceptOutcome::RejectedValidation(why) if why.contains("may not be in the block"));
            assert_eq!(executed, !refused, "{shielded}: {outcome:?}");
            assert!(!driver.khaos.contains_in_linked(&block_id_from_block(&block).unwrap()), "{shielded}");
        }
    }
}
