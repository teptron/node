//! Validating transaction mempool with broadcast hooks.
//!
//! [`TxMempool`] is the concrete `tron_rpc::Mempool` implementation
//! used by the daemon. It:
//!
//! * Decodes incoming protobuf `Transaction` bytes.
//! * Recovers signers from `tx.signature[]` (rejects on format /
//!   recovery failure).
//! * Checks `raw_data.expiration` falls in the accepted window —
//!   `now < expiration <= now + MAXIMUM_TIME_UNTIL_EXPIRATION` (24h),
//!   matching java-tron's `Manager.validateCommon`.
//! * Dedups by `tx_id = sha256(raw_data.encode())`.
//! * Caps total pending at `max_size` (default 2000, matching java-tron's
//!   `Manager.MAX_TRANSACTION_PENDING`). A full pool hard-rejects
//!   (java-tron's `isTooManyPending` -> `SERVER_BUSY`) — it does NOT
//!   evict live txs to make room. A running age-out sweep
//!   (`pending_timeout_ms`, java's `PendingManager`) keeps the pool
//!   churning so the cap stays transient, and operator submits may use
//!   a reserved slice (`local_reserved`) peer relay cannot touch.
//! * Pushes accepted `tx_id`s onto a tokio `broadcast` channel so the
//!   sync driver (or any other subscriber) can fan out to peers.
//!
//! What this module does NOT do:
//!
//! * Re-execute the tx — only validates statelessly inside this module.
//!   State-aware validation (fee, permission, contract-specific checks)
//!   is opt-in via [`TxMempool::with_validator`]: the caller provides a
//!   closure that runs the actuator dispatch against current state.
//!   tron-node wires this in production so peer-rejected txs never
//!   enter our pending set.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use tokio::sync::broadcast;
use tracing::{debug, warn};
use tron_chainbase::{DynamicPropertiesStore, KvBackend};
use tron_crypto::pq::PqScheme;
use tron_proto::transaction::contract::ContractType;
use tron_proto::Transaction;
use tron_rpc::mempool::{Mempool, SubmitOutcome};
pub use tron_rpc::mempool::RefusalCode;
use tron_types::{is_from_shielded_address, wire::TxSizes};

/// Mempool configuration. Sensible defaults are exposed via
/// [`MempoolConfig::default`]; tweak before passing to `TxMempool::new`.
#[derive(Debug, Clone)]
pub struct MempoolConfig {
    /// Maximum number of pending txs. java-tron pins this at 2000.
    pub max_size: usize,
    /// How many of them may have post-quantum signatures, java's
    /// `node.pqTransInPendingMaxCounts`.
    pub max_pq: usize,
    /// How many of them may be shielded transfers, java's
    /// `node.shieldedTransInPendingMaxCounts`.
    pub max_shielded: usize,
    /// Broadcast channel capacity. When subscribers fall behind by
    /// more than this many txs, the oldest are dropped from the
    /// channel (the txs stay in the mempool — only the broadcast
    /// notification is lost).
    pub broadcast_buffer: usize,
    /// Maximum wire size of a single accepted tx. Defaults to java-tron's
    /// `TRANSACTION_MAX_BYTE_SIZE` (500 KiB) — anything larger is invalid
    /// on-chain anyway, so rejecting it costs nothing and stops one
    /// oversized tx from eating more memory than hundreds of normal ones.
    pub per_tx_max_bytes: usize,
    /// Maximum total wire bytes across all pending txs. Bounds mempool
    /// memory independently of `max_size`: 2000 × 500 KiB would be ~1 GiB.
    pub max_bytes: usize,
    /// Maximum pending txs from a single signer. Stops one account from
    /// monopolizing all `max_size` slots and crowding everyone else out.
    /// (An attacker with many keys can Sybil around this — it mainly
    /// bounds accidental single-sender floods and raises the bar.)
    pub per_sender_cap: usize,
    /// Upper bound on how far in the future `raw_data.expiration` may sit,
    /// in milliseconds, relative to the reference clock. Matches java-tron's
    /// `Constant.MAXIMUM_TIME_UNTIL_EXPIRATION` (24h): `Manager.validateCommon`
    /// rejects any tx whose `expiration > headBlockTime + MAXIMUM_TIME_UNTIL_EXPIRATION`.
    /// Admitting a tx beyond this would relay it to peers that all reject it
    /// on receive, so the same ceiling is enforced at admission.
    pub max_future_expiration_ms: i64,
    /// How long (ms) a tx may wait in the pool before it is aged out,
    /// independent of its own `expiration`. Mirrors java-tron's
    /// `node.pendingTransactionTimeout` (`PendingManager`, default 60s):
    /// java clears `pendingTransactions` every block and only re-queues
    /// entries younger than this. A running sweep (driven by the node)
    /// applies the same age-out here so the pool churns and the cap can
    /// never latch. `0` disables age-out (per-tx expiration only).
    pub pending_timeout_ms: i64,
    /// Slots within `max_size` reserved for locally-submitted (operator
    /// RPC/gRPC) txs. Peer-relayed submits are capped at
    /// `max_size - local_reserved`; local submits may use the full
    /// `max_size`. java keeps `pendingTransactions` tiny via a per-block
    /// clear, so its single cap-check (local path only) rarely fires; we
    /// keep a persistent pool, so this reservation gives the operator the
    /// same "always able to broadcast" guarantee under a peer-tx flood.
    pub local_reserved: usize,
    /// How long (ms) a recently-included tx_id is remembered so an
    /// already-mined tx that a peer re-advertises (or a client re-submits)
    /// is not re-admitted and re-relayed. Mirrors java-tron's
    /// `transactionIdCache` (`expireAfterWrite(1h)`).
    pub recently_included_ttl_ms: i64,
    /// Hard cap on the recent-inclusion set; the oldest entries are dropped
    /// past this. Mirrors java-tron's `Manager.TX_ID_CACHE_SIZE` (100k),
    /// bounding memory on a busy chain where the TTL alone would retain more.
    pub recently_included_max: usize,
}

/// java-tron `Constant.MAXIMUM_TIME_UNTIL_EXPIRATION` — one day, in
/// milliseconds. The widest window `Manager.validateCommon` accepts
/// between a tx's `expiration` and the reference block time.
pub const MAXIMUM_TIME_UNTIL_EXPIRATION_MS: i64 = 24 * 60 * 60 * 1_000;

impl Default for MempoolConfig {
    fn default() -> Self {
        Self {
            max_size: 2000,
            max_pq: 1000,
            max_shielded: 10,
            broadcast_buffer: 1024,
            per_tx_max_bytes: 500 * 1024,
            max_bytes: 128 * 1024 * 1024,
            per_sender_cap: 256,
            max_future_expiration_ms: MAXIMUM_TIME_UNTIL_EXPIRATION_MS,
            pending_timeout_ms: 60_000,
            local_reserved: 256,
            recently_included_ttl_ms: 60 * 60 * 1_000,
            recently_included_max: 100_000,
        }
    }
}

/// All the reasons a `submit` can fail.
#[derive(Debug, thiserror::Error, PartialEq, Eq, Clone)]
pub enum MempoolError {
    #[error("decode transaction: {0}")]
    Decode(String),
    #[error("transaction has no raw_data")]
    MissingRawData,
    #[error("transaction has no signatures")]
    NoSignatures,
    #[error("transaction expired (expiration {expiration_ms} <= now {now_ms})")]
    Expired { expiration_ms: i64, now_ms: i64 },
    #[error("transaction expiration too far in the future (expiration {expiration_ms} > now {now_ms} + {max_window_ms})")]
    ExpirationTooFar {
        expiration_ms: i64,
        now_ms: i64,
        max_window_ms: i64,
    },
    #[error("signer recovery failed: {0}")]
    BadSignature(String),
    /// This and the next three are told in java's words
    /// (`Wallet.broadcastTransaction`).
    #[error("Validate signature error: total signature count {count} exceeds {max}")]
    TooManySignatures { count: usize, max: i64 },
    #[error("Validate signature error: Signature size is {len}")]
    BadSignatureLength { len: usize },
    #[error("Validate signature error: pq_auth_sig not allowed: no post-quantum scheme is activated")]
    PqNotAllowed,
    #[error("Validate signature error: pq_auth_sig size is out of bounds")]
    PqOutOfBounds,
    #[error("duplicate tx_id (already in mempool)")]
    Duplicate,
    #[error("transaction was recently included in a block")]
    AlreadyIncluded,
    #[error("mempool full ({size} / {max})")]
    Full { size: usize, max: usize },
    #[error("PQ pending pool is full.")]
    PqFull,
    #[error("Transaction was rejected locally.")]
    ShieldedFull,
    #[error("transaction too large ({size} bytes > {max})")]
    TxTooLarge { size: usize, max: usize },
    #[error("mempool byte budget exhausted ({current} + {incoming} > {max})")]
    BytesFull {
        current: usize,
        incoming: usize,
        max: usize,
    },
    #[error("per-sender pending limit reached ({pending} >= {cap})")]
    SenderLimit { pending: usize, cap: usize },
    /// The words java puts before it come with the answer
    /// (`RefusalCode::java_message`).
    #[error("{0}")]
    ValidationFailed(Refusal),
}

/// A refusal of the state-aware validator: why, by its code, and the text
/// wallets see.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    pub code: RefusalCode,
    pub reason: String,
    /// The state could not be asked, so this says nothing of the transaction.
    pub not_judged: bool,
}
impl Refusal {
    pub fn new(code: RefusalCode, reason: impl Into<String>) -> Self {
        Self { code, reason: reason.into(), not_judged: false }
    }
    /// The state could not be asked: the same transaction may be good when it can.
    pub fn not_judged(reason: impl Into<String>) -> Self {
        Self { code: RefusalCode::Other, reason: reason.into(), not_judged: true }
    }
}
impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.reason)
    }
}
/// A refusal named by its text alone is the contract's own checks'.
impl From<String> for Refusal {
    fn from(reason: String) -> Self {
        Self::new(RefusalCode::ContractValidate, reason)
    }
}
impl From<&str> for Refusal {
    fn from(reason: &str) -> Self {
        Self::new(RefusalCode::ContractValidate, reason)
    }
}

/// What the pool knows of a transaction when it asks the validator: the
/// transaction, its `raw_data` in java's bytes, its sizes, the id the network names it by,
/// and the signers recovered against that id — so the validator checks
/// permissions on the same signers without recovering them again.
pub struct Admission<'a> {
    pub tx: &'a Transaction,
    pub raw_data: &'a [u8],
    pub sizes: TxSizes,
    pub tx_id: &'a [u8; 32],
    pub signers: &'a [tron_crypto::address::Address],
}

/// java `PQAuthSigValidator.isLengthWithinBounds` for each signature: a scheme it
/// has, the lengths of that scheme, and no field it does not know.
fn pq_within_bounds(tx: &Transaction, bytes: &[u8]) -> bool {
    use prost::Message as _;
    const PQ_AUTH_SIG: u32 = 6;
    let came = tron_types::wire::spans(bytes, PQ_AUTH_SIG).unwrap_or_default();
    tx.pq_auth_sig.iter().zip(came).all(|(pq, came)| {
        PqScheme::from_wire(pq.scheme).is_some_and(|scheme| {
            pq.public_key.len() == scheme.public_key_len() && scheme.signature_len_valid(pq.signature.len())
        }) && pq.encoded_len() == came.len()
    })
}

/// java `Manager.isShieldedTransaction`.
fn is_shielded(tx: &Transaction) -> bool {
    let contract = tx.raw_data.as_ref().and_then(|raw| raw.contract.first());
    contract.is_some_and(|contract| contract.r#type == ContractType::ShieldedTransferContract as i32)
}

impl MempoolError {
    /// Whether it is a judgement of the transaction. The others are of the moment:
    /// there is no room, or the state cannot be asked.
    fn is_final(&self) -> bool {
        match self {
            MempoolError::Full { .. }
            | MempoolError::PqFull
            | MempoolError::ShieldedFull
            | MempoolError::BytesFull { .. }
            | MempoolError::SenderLimit { .. } => false,
            MempoolError::ValidationFailed(refusal) => !refusal.not_judged,
            _ => true,
        }
    }
    /// Short, fixed label used as the `reason` value in the Prometheus
    /// `tron_node_mempool_rejected_by_reason_total` counter. Stable
    /// across releases so dashboards don't break.
    pub fn metric_reason(&self) -> &'static str {
        match self {
            MempoolError::Decode(_) => "decode",
            MempoolError::MissingRawData => "missing_raw_data",
            MempoolError::NoSignatures => "no_signatures",
            MempoolError::Expired { .. } => "expired",
            MempoolError::ExpirationTooFar { .. } => "expiration_too_far",
            MempoolError::BadSignature(_) => "bad_signature",
            MempoolError::TooManySignatures { .. } => "too_many_signatures",
            MempoolError::BadSignatureLength { .. } => "bad_signature_length",
            MempoolError::PqNotAllowed => "pq_not_allowed",
            MempoolError::PqOutOfBounds => "pq_out_of_bounds",
            MempoolError::PqFull => "pq_full",
            MempoolError::ShieldedFull => "shielded_full",
            MempoolError::Duplicate => "duplicate",
            MempoolError::AlreadyIncluded => "already_included",
            MempoolError::Full { .. } => "full",
            MempoolError::TxTooLarge { .. } => "tx_too_large",
            MempoolError::BytesFull { .. } => "bytes_full",
            MempoolError::SenderLimit { .. } => "sender_limit",
            MempoolError::ValidationFailed(refusal) if refusal.code == RefusalCode::Expiration => "expired",
            MempoolError::ValidationFailed(_) => "validation_failed",
        }
    }
    /// The code of `Return.response_code` the refusal is told by.
    pub fn refusal_code(&self) -> RefusalCode {
        match self {
            MempoolError::Decode(_) | MempoolError::MissingRawData => RefusalCode::Other,
            MempoolError::NoSignatures
            | MempoolError::BadSignature(_)
            | MempoolError::TooManySignatures { .. }
            | MempoolError::BadSignatureLength { .. }
            | MempoolError::PqNotAllowed
            | MempoolError::PqOutOfBounds => RefusalCode::Signature,
            MempoolError::Expired { .. } | MempoolError::ExpirationTooFar { .. } => RefusalCode::Expiration,
            MempoolError::Duplicate | MempoolError::AlreadyIncluded => RefusalCode::Duplicate,
            MempoolError::Full { .. }
            | MempoolError::PqFull
            | MempoolError::ShieldedFull
            | MempoolError::BytesFull { .. }
            | MempoolError::SenderLimit { .. } => RefusalCode::Busy,
            MempoolError::TxTooLarge { .. } => RefusalCode::TooBig,
            MempoolError::ValidationFailed(refusal) => refusal.code,
        }
    }
}

/// State-aware validator hook. Called after the cheap stateless checks
/// (decode / sig / expiration / dedup) but before the tx is inserted
/// into the pending map, with the pool's lock released. Return
/// `Err(refusal)` to reject the tx; it surfaces as
/// `MempoolError::ValidationFailed`, told by the refusal's code.
///
/// Production setups wire this to `tron_actuator::dispatch_validate` and
/// the permission check against current state so peers don't reject our
/// broadcasts. Test / standalone setups can omit it.
pub type TxValidatorFn = Box<dyn Fn(&Admission<'_>) -> Result<(), Refusal> + Send + Sync>;

/// What the chain refuses whoever signed it: asked before the signatures are
/// looked at, so that the sender is told this and not that they are missing or
/// wrong. The refusal surfaces as the validator's does.
pub type TxRefusalFn = Box<dyn Fn(&Transaction) -> Result<(), Refusal> + Send + Sync>;

/// The calendar clock a pool judges expirations and ages by, in ms since
/// the Unix epoch. The node's pool reads the host's ([`now_ms`]); a chain
/// in memory under test may give its own, so that everything on it moves
/// through calendar time together. The windows themselves are the
/// configuration's either way.
pub type ClockFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// Who hands a transaction to the pool.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    Peer,
    /// This node's own client.
    Client,
    /// A block that a change of branch took back.
    UndoneBlock,
}

/// A tx waiting in the mempool.
#[derive(Debug, Clone)]
pub struct PendingTx {
    pub tx: Transaction,
    pub raw_bytes: Vec<u8>,
    pub tx_id: [u8; 32],
    /// When `submit` accepted this tx. Used by the eviction sweeper
    /// when no entries are past `raw_data.expiration` yet.
    pub received_at_ms: i64,
    /// `raw_data.expiration`. The eviction sweeper drops entries
    /// past this point.
    pub expiration_ms: i64,
    /// Primary signer (first recovered signer) of this tx, used to key
    /// the per-sender cap. `None` only if no signer could be determined.
    pub sender: Option<[u8; 21]>,
    /// True if submitted locally (operator RPC/gRPC) rather than relayed from
    /// a peer — used to trace our own broadcasts through the relay path.
    pub local: bool,
}

pub struct TxMempool {
    inner: Mutex<Inner>,
    /// The order of the pool's changes: every change of the pending set
    /// (admission, inclusion, discard, eviction) holds it from its change in
    /// memory through its write to disk, so the disk sees the changes of one
    /// id in the order memory did — a late delete never erases the put of an
    /// id admitted again meanwhile, nor a late put revive one let go. Taken
    /// before `inner`, never across the validator; reads do not take it.
    order: Mutex<()>,
    broadcast: broadcast::Sender<[u8; 32]>,
    config: MempoolConfig,
    properties: Option<DynamicPropertiesStore>,
    refusals: Option<TxRefusalFn>,
    validator: Option<TxValidatorFn>,
    /// Optional on-disk persistence. When attached, every accepted tx
    /// is written under `tx_id → raw_bytes` so the pool survives a
    /// restart. Removed on eviction (expiration) and on `remove`
    /// (called by the SR runtime when a tx is included in a block).
    /// java-tron doesn't persist its pending queue; this node does
    /// because reboots are operationally cheap and re-relaying valid
    /// txs from disk avoids losing work that hasn't been included yet.
    persistence: Option<Arc<dyn KvBackend>>,
    /// Optional metrics sink. Wired by the daemon; tests usually omit.
    /// Updated on every `submit` outcome (accepted / rejected-by-reason)
    /// and on each `evict_expired` sweep.
    metrics: Option<Arc<tron_rpc::Metrics>>,
    /// The calendar clock; the host's when none is given.
    clock: Option<ClockFn>,
}

struct Inner {
    pending: HashMap<[u8; 32], PendingTx>,
    /// Recently-included tx_ids → expiry_ms. java `transactionIdCache`:
    /// remembers mined txs so a re-advertised/re-submitted already-included
    /// tx isn't re-admitted. Checked prune-on-read; TTL/size-bounded by the
    /// sweep + the FIFO order queue below.
    recently_included: HashMap<[u8; 32], i64>,
    /// FIFO insertion order over `recently_included`, for size-cap eviction.
    recently_included_order: std::collections::VecDeque<[u8; 32]>,
    left: Left,
    /// The rows on disk that could not be judged yet, by their keys
    /// ([`TxMempool::judge_waiting`]).
    waiting: std::collections::VecDeque<Vec<u8>>,
    /// How many of them were looked at to take some out.
    #[cfg(test)]
    looked_at: usize,
    /// Which rows there are on disk is not known: nobody has listed them yet, or that
    /// failed.
    unlisted: bool,
}

impl Inner {
    /// Takes a transaction out of the pool; its bytes stay for the peers.
    fn take_out(&mut self, tx_id: &[u8; 32], now_ms: i64, max_bytes: usize) -> bool {
        let Some(tx) = self.pending.remove(tx_id) else { return false };
        self.left.keep(tx, now_ms);
        self.left.trim(now_ms, LEFT_MAX, max_bytes);
        true
    }

    /// Takes those of `tx_ids` that wait on disk out of the queue and gives them back. The
    /// others keep their order. One walk through the queue, however many are asked for.
    fn take_waiting(&mut self, tx_ids: &[[u8; 32]]) -> HashSet<Vec<u8>> {
        let mut taken = HashSet::new();
        if self.waiting.is_empty() {
            return taken;
        }
        #[cfg(test)]
        {
            self.looked_at += self.waiting.len();
        }
        let asked: HashSet<&[u8]> = tx_ids.iter().map(|id| &id[..]).collect();
        self.waiting.retain(|key| {
            let gone = asked.contains(&key[..]);
            if gone {
                taken.insert(key.clone());
            }
            !gone
        });
        taken
    }
}

/// Transactions that left the pool, for the peers it announced them to: a peer
/// may ask for one after a block took it. java keeps every transaction it
/// announced as long and as many (`AdvService.trxCache`).
#[derive(Default)]
struct Left {
    /// The bytes, and whether the transaction was this node's own.
    bodies: HashMap<[u8; 32], (Vec<u8>, bool)>,
    /// When each left, the oldest first.
    order: std::collections::VecDeque<(i64, [u8; 32])>,
    size: usize,
}

/// Twice java's `MAX_RESULT_SIZE_IN_TX`.
const ROOM_FOR_RESULTS: usize = 2 * 64;

/// How many of the rows that wait one pass judges.
const WAITING_IN_A_PASS: usize = 100;

const LEFT_TTL_MS: i64 = 60 * 60 * 1_000;
const LEFT_MAX: usize = 50_000;

impl Left {
    fn keep(&mut self, tx: PendingTx, now_ms: i64) {
        let size = tx.raw_bytes.len();
        self.size += size;
        match self.bodies.insert(tx.tx_id, (tx.raw_bytes, tx.local)) {
            // Here from before, perhaps under other signatures.
            Some((before, _)) => self.size -= before.len(),
            None => self.order.push_back((now_ms, tx.tx_id)),
        }
    }

    fn trim(&mut self, now_ms: i64, max: usize, max_bytes: usize) {
        while let Some(&(left_at, id)) = self.order.front() {
            if now_ms - left_at < LEFT_TTL_MS && self.order.len() <= max && self.size <= max_bytes {
                break;
            }
            self.order.pop_front();
            if let Some((bytes, _)) = self.bodies.remove(&id) {
                self.size -= bytes.len();
            }
        }
    }
}

impl TxMempool {
    pub fn new(config: MempoolConfig) -> Self {
        let (tx, _rx) = broadcast::channel(config.broadcast_buffer.max(1));
        Self {
            inner: Mutex::new(Inner {
                pending: HashMap::new(),
                recently_included: HashMap::new(),
                recently_included_order: std::collections::VecDeque::new(),
                left: Left::default(),
                waiting: std::collections::VecDeque::new(),
                #[cfg(test)]
                looked_at: 0,
                unlisted: true,
            }),
            order: Mutex::new(()),
            broadcast: tx,
            config,
            properties: None,
            refusals: None,
            validator: None,
            persistence: None,
            metrics: None,
            clock: None,
        }
    }

    /// Judge expirations and ages by `clock` instead of the host's.
    pub fn with_clock(mut self, clock: ClockFn) -> Self {
        self.clock = Some(clock);
        self
    }

    /// Now, by the pool's clock.
    fn now(&self) -> i64 {
        self.clock.as_ref().map_or_else(now_ms, |clock| clock())
    }

    /// What an expiry is past at. With a chain the time of its head, as java has it,
    /// and `None` while that is not known: nothing expires then. The pool's clock
    /// only where there is no chain.
    fn expired_at(&self, now_ms: i64) -> Option<i64> {
        let Some(properties) = &self.properties else { return Some(now_ms) };
        properties.try_latest_block_header_timestamp().unwrap_or_else(|e| {
            warn!(error = %e, "the time of the head cannot be read; nothing leaves the pool by its expiry");
            None
        })
    }

    /// Attach a metrics sink. Tracks accepted / rejected-by-reason
    /// counters and the pending-size gauge.
    pub fn with_metrics(mut self, metrics: Arc<tron_rpc::Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    pub fn new_arc(config: MempoolConfig) -> Arc<Self> {
        Arc::new(Self::new(config))
    }

    /// Attach the chain's properties: the time of its head, how many signatures a
    /// transaction may have, and whether post-quantum ones are allowed.
    pub fn with_properties(mut self, properties: DynamicPropertiesStore) -> Self {
        self.properties = Some(properties);
        self
    }

    /// Attach what is refused before the signatures are looked at. See
    /// [`TxRefusalFn`].
    pub fn with_refusals(mut self, refusals: TxRefusalFn) -> Self {
        self.refusals = Some(refusals);
        self
    }

    /// Attach a state-aware validator that runs after the cheap checks
    /// (decode / sig / expiration / dedup) but before insertion. See
    /// [`TxValidatorFn`] for the contract.
    pub fn with_validator(mut self, validator: TxValidatorFn) -> Self {
        self.validator = Some(validator);
        self
    }

    /// Attach an on-disk persistence backend. Every accepted tx will be
    /// written as `tx_id → raw_bytes`; entries are deleted on `remove`
    /// and on expiration eviction. Pair with [`Self::reload_from_disk`]
    /// after construction to repopulate the in-memory pool.
    pub fn with_persistence(mut self, backend: Arc<dyn KvBackend>) -> Self {
        self.persistence = Some(backend);
        self
    }

    /// Subscribe to the broadcast channel. Each accepted `submit`
    /// emits the tx_id, and so does a pending one submitted locally
    /// again. Use [`Self::get`] to fetch the full tx body.
    pub fn subscribe(&self) -> broadcast::Receiver<[u8; 32]> {
        self.broadcast.subscribe()
    }

    /// Submit a peer-relayed transaction (the P2P relay path).
    ///
    /// Capped at `max_size - local_reserved` so operator submissions
    /// always retain headroom. Returns the canonical `tx_id` on success.
    /// Side effects: inserts into the pending map; bumps the broadcast
    /// channel. The age-out/expiration sweep runs first so a stale-but-
    /// full pool doesn't reject a fresh tx.
    pub fn submit(&self, raw: &[u8]) -> Result<[u8; 32], MempoolError> {
        self.submit_metered(raw, Source::Peer)
    }

    /// Submit a locally-originated transaction (operator RPC/gRPC path).
    ///
    /// Like [`Self::submit`] but may use the full `max_size`, including
    /// the `local_reserved` slice peer relay cannot — so the node's own
    /// broadcasts are never starved by a peer-tx flood. Mirrors java-tron,
    /// where only the local `broadcastTransaction` path is cap-checked.
    pub fn submit_local(&self, raw: &[u8]) -> Result<[u8; 32], MempoolError> {
        self.submit_metered(raw, Source::Client)
    }

    /// Takes back a transaction of a block that has left the chain, java
    /// `Manager.rePush`: once the branch has changed, by the state of the new head,
    /// and for those the new branch has not. It is judged as any other, but is not
    /// asked to live until the next slot, as those are who hand one in, and neither
    /// `max_size` nor `per_sender_cap` holds for it. The room in bytes (`max_bytes`)
    /// and that for post-quantum and shielded ones (`max_pq`, `max_shielded`) does.
    /// Its sender stays who it was.
    pub fn take_back(&self, raw: &[u8]) -> Result<[u8; 32], MempoolError> {
        self.submit_metered(raw, Source::UndoneBlock)
    }

    fn submit_metered(&self, raw: &[u8], source: Source) -> Result<[u8; 32], MempoolError> {
        let result = self.submit_inner(raw, source);
        if let Some(m) = &self.metrics {
            match &result {
                Ok(_) => {
                    m.inc_mempool_accepted();
                    m.set_mempool_size(self.pending_count() as i64);
                }
                Err(e) => {
                    m.record_mempool_rejected(e.metric_reason());
                }
            }
        }
        result
    }

    /// Inner submit body. Wrapped by [`submit`] so every exit path
    /// runs through one metrics accounting site (instead of sprinkling
    /// counter bumps into every `return Err(...)`).
    fn submit_inner(&self, raw: &[u8], source: Source) -> Result<[u8; 32], MempoolError> {
        let now_ms = self.now();

        // From here on the transaction is what java would have made of it: these
        // bytes are kept, relayed and packed, their hash is the id.
        let raw = tron_types::wire::transaction_as_java_keeps_it(raw, tron_chainbase::fork::chain_knows_pq())
            .ok_or_else(|| MempoolError::Decode("not a protobuf message".into()))?;
        // java measures this form, not the received one, and leaves room for two
        // results (`Manager.validateCommon`): it refuses a block with a
        // transaction above that.
        let size = raw.len() + ROOM_FOR_RESULTS;
        if size > self.config.per_tx_max_bytes {
            return Err(MempoolError::TxTooLarge { size, max: self.config.per_tx_max_bytes });
        }
        let tx = tron_proto::decode_lenient::<Transaction>(&raw)
            .map_err(|e| MempoolError::Decode(e.to_string()))?;
        let raw_data = tx
            .raw_data
            .as_ref()
            .ok_or(MempoolError::MissingRawData)?;

        if let Some(properties) = &self.properties {
            let count = tron_chainbase::fork::total_signature_count(&tx);
            let max = properties.get_long(b"TOTAL_SIGN_NUM").unwrap_or(5);
            if count as i64 > max {
                return Err(MempoolError::TooManySignatures { count, max });
            }
        }
        // java-tron 4.8.2 rejects (and disconnects the sender over) any tx whose
        // signature is outside `[PER_SIGN_LENGTH, MAX_PER_SIGN_LENGTH]` = 65..=68
        // bytes (`SignUtils.isValidLength`, checked on broadcast and relay). If
        // we admitted a longer one we would relay it and be dropped by peers.
        for sig in &tx.signature {
            if sig.len() < 65 || sig.len() > 68 {
                return Err(MempoolError::BadSignatureLength { len: sig.len() });
            }
        }
        if !tx.pq_auth_sig.is_empty() && self.properties.as_ref().is_some_and(|p| !p.any_pq_scheme_allowed()) {
            return Err(MempoolError::PqNotAllowed);
        }
        if self.properties.is_some() && !pq_within_bounds(&tx, &raw) {
            return Err(MempoolError::PqOutOfBounds);
        }
        // Snapshot what we need from raw_data so the borrow doesn't
        // leak into the moved-tx insertion below.
        let expiration_ms = raw_data.expiration;
        // java judges the expiry by the time of the head: the next slot here, the
        // window in the validator (`Manager.validateCommon`). A pool without a chain
        // has only the clock. No value means "unset": zero is long past.
        if self.properties.is_some() {
            if source != Source::UndoneBlock {
                self.ask_for_next_slot(expiration_ms)?;
            }
        } else {
            if expiration_ms <= now_ms {
                return Err(MempoolError::Expired { expiration_ms, now_ms });
            }
            if expiration_ms > now_ms + self.config.max_future_expiration_ms {
                return Err(MempoolError::ExpirationTooFar {
                    expiration_ms,
                    now_ms,
                    max_window_ms: self.config.max_future_expiration_ms,
                });
            }
        }

        if let Some(refusals) = &self.refusals {
            refusals(&tx).map_err(MempoolError::ValidationFailed)?;
        }
        // Where the chain's software knows post-quantum signatures, a
        // transaction may be authorised by those alone.
        if tron_chainbase::fork::total_signature_count(&tx) == 0 && !raw_data.contract.first().is_some_and(is_from_shielded_address)
        {
            return Err(MempoolError::NoSignatures);
        }

        // The hash of `raw_data` in java's form (`TransactionCapsule.getRawHash`),
        // unknown fields and all: the id the rest of the network uses.
        let raw_bytes = tron_types::raw_data_from_tx_bytes(&raw).ok_or(MempoolError::MissingRawData)?;
        let tx_id = tron_crypto::hash::sha256(raw_bytes);

        // Recover at least one signer to ensure the signature bytes
        // are well-formed and recoverable, against the SAME preimage
        // (the wire tx id) the network verifies. Doesn't check the
        // signer is in any permission — that's an actuator-layer concern.
        let signers = tron_types::recover_all_signers_with_id(&tx, &tx_id)
            .map_err(|e| MempoolError::BadSignature(e.to_string()))?;
        // Primary signer keys the per-sender cap below.
        let sender = signers.first().map(|a| *a.as_bytes());

        // Dup check first — cheap and avoids running the (potentially
        // expensive) state-aware validator on a tx we'd reject anyway.
        // A racing submitter could insert the same tx_id between this
        // check and the final insertion below; the lock at insertion
        // catches it with a second check.
        {
            self.refuse_known(&mut self.lock(), &tx_id, source, now_ms)?;
        }

        // State-aware validation (opt-in). Runs the actuator dispatch
        // against current state to catch fee insufficiency, missing
        // permissions, contract-specific preconditions — anything a
        // peer would reject on receive. Skipped when no validator is
        // attached (test / standalone setups).
        if let Some(v) = &self.validator {
            let sizes = TxSizes::of(&raw).ok_or_else(|| MempoolError::Decode("not a protobuf message".into()))?;
            if let Err(refusal) = v(&Admission { tx: &tx, raw_data: raw_bytes, sizes, tx_id: &tx_id, signers: &signers }) {
                return Err(MempoolError::ValidationFailed(refusal));
            }
        }

        let expired_at = self.expired_at(now_ms);
        // From here to the disk write, in the pool's order of changes.
        let order = self.ordered();
        let mut inner = self.lock();
        // Re-check dup after dropping + re-acquiring the lock around
        // the validator call.
        self.refuse_known(&mut inner, &tx_id, source, now_ms)?;

        // Age out expired / timed-out txs before the cap check, so a
        // steady stream of fresh txs (and the running sweep) keep the
        // pool churning instead of latching at the cap.
        let evicted =
            Self::evict_expired_inner(&mut inner, expired_at, now_ms, self.config.pending_timeout_ms, self.config.max_bytes);
        let pending = PendingTx {
            tx,
            raw_bytes: raw.clone(),
            tx_id,
            received_at_ms: now_ms,
            expiration_ms,
            sender,
            local: match source {
                Source::Peer => false,
                Source::Client => true,
                Source::UndoneBlock => inner.left.bodies.get(&tx_id).is_some_and(|(_, local)| *local),
            },
        };
        let admitted = self.admit_inner(&mut inner, pending, source);
        drop(inner);

        // On disk in the same turn of the order, outside the pool's lock:
        // what the sweep took out of memory leaves the disk too (else a
        // reload brings back what timed out before it expired), whether or
        // not this transaction was admitted; then this one, if it was.
        // Persist after the in-memory insert so a crash between the
        // insert and broadcast leaves a recoverable on-disk entry.
        // A persistence write failure is best-effort and logged — the
        // in-memory pending entry is still authoritative for this
        // process; a crash before the persist would have produced
        // identical observable state.
        if let Some(p) = &self.persistence {
            for id in &evicted {
                if let Err(e) = p.delete(id) {
                    debug!(error = %e, "mempool persistence delete failed");
                }
            }
            if admitted.is_ok() {
                if let Err(e) = p.put(&tx_id, &raw) {
                    debug!(error = %e, "mempool persistence put failed");
                }
            }
        }
        drop(order);
        admitted?;

        // Best-effort broadcast — if no subscribers, send() errors
        // with NoReceivers; that's fine, the tx still lives in the
        // pending map for any future subscriber to pull via get().
        match self.broadcast.send(tx_id) {
            Ok(n) => debug!(tx_id = %hex_short(&tx_id), subscribers = n, "broadcast"),
            Err(_) => debug!(tx_id = %hex_short(&tx_id), "broadcast: no subscribers"),
        }
        Ok(tx_id)
    }

    /// java `checkExpiration` with `getNextBlockSlotTime`, of a client
    /// (`Wallet.broadcastTransaction`) and of a peer (`TransactionsMsgHandler`) alike.
    /// In a block proposal 88 decides on that, here nothing does.
    fn ask_for_next_slot(&self, expiration: i64) -> Result<(), MempoolError> {
        let Some(properties) = &self.properties else { return Ok(()) };
        let refused = |refusal| Err(MempoolError::ValidationFailed(refusal));
        match properties.try_next_block_slot_time() {
            Ok(Some(next)) if expiration < next => {
                let why = format!("Transaction expiration time is {expiration}, but next slot time is {next}");
                refused(Refusal::new(RefusalCode::Expiration, why))
            }
            Ok(Some(_)) => Ok(()),
            Ok(None) => refused(Refusal::not_judged("the time of the head is unknown")),
            Err(e) => refused(Refusal::not_judged(format!("the time of the head cannot be read: {e}"))),
        }
    }

    /// Refuses a transaction the pool holds, or one mined recently: not to be
    /// admitted or relayed again (java `transactionIdCache`; stale records
    /// are ignored). One held that comes from this node's own client is in no
    /// block yet, and the peers may not have heard of it (none was connected,
    /// or they were syncing): it is announced once more, and is ours to
    /// announce from now on, whoever brought it first.
    fn refuse_known(&self, inner: &mut Inner, tx_id: &[u8; 32], source: Source, now_ms: i64) -> Result<(), MempoolError> {
        if let Some(held) = inner.pending.get_mut(tx_id) {
            if source == Source::Client {
                held.local = true;
                let _ = self.broadcast.send(*tx_id);
            }
            return Err(MempoolError::Duplicate);
        }
        match inner.recently_included.get(tx_id) {
            Some(&expiry) if now_ms < expiry => Err(MempoolError::AlreadyIncluded),
            _ => Ok(()),
        }
    }

    /// The pool's caps, then the transaction in: under the pool's lock.
    fn admit_inner(&self, inner: &mut Inner, pending: PendingTx, source: Source) -> Result<(), MempoolError> {
        let (raw, sender) = (&pending.raw_bytes, pending.sender);
        // Peer relay is held below `max_size - local_reserved`; operator
        // (local) submits may use the full `max_size`. java-tron checks
        // its cap only on the local path and never make-room-evicts, so a
        // full pool is a transient hard reject (its `SERVER_BUSY`).
        let cap = match source {
            Source::Peer => self.config.max_size.saturating_sub(self.config.local_reserved),
            Source::Client => self.config.max_size,
            Source::UndoneBlock => usize::MAX,
        };
        // Strictly-greater, matching java-tron `Manager.isTooManyPending`
        // (`size > maxTransactionPendingSize`) — the pool admits up to `cap`.
        if inner.pending.len() > cap {
            return Err(MempoolError::Full {
                size: inner.pending.len(),
                max: cap,
            });
        }

        // One pass over the pending set for the byte budget and the
        // per-sender cap (n <= max_size, so this stays cheap).
        let mut current_bytes = 0usize;
        let mut sender_pending = 0usize;
        let mut pq_pending = 0usize;
        let mut shielded_pending = 0usize;
        for p in inner.pending.values() {
            current_bytes += p.raw_bytes.len();
            pq_pending += !p.tx.pq_auth_sig.is_empty() as usize;
            shielded_pending += is_shielded(&p.tx) as usize;
            if sender.is_some() && p.sender == sender {
                sender_pending += 1;
            }
        }
        if !pending.tx.pq_auth_sig.is_empty() && pq_pending >= self.config.max_pq {
            return Err(MempoolError::PqFull);
        }
        if is_shielded(&pending.tx) && shielded_pending >= self.config.max_shielded {
            return Err(MempoolError::ShieldedFull);
        }
        if current_bytes + raw.len() > self.config.max_bytes {
            return Err(MempoolError::BytesFull {
                current: current_bytes,
                incoming: raw.len(),
                max: self.config.max_bytes,
            });
        }
        if source != Source::UndoneBlock && sender.is_some() && sender_pending >= self.config.per_sender_cap {
            return Err(MempoolError::SenderLimit {
                pending: sender_pending,
                cap: self.config.per_sender_cap,
            });
        }

        inner.pending.insert(pending.tx_id, pending);
        Ok(())
    }

    /// A turn in the pool's order of changes (the `order` field).
    fn ordered(&self) -> std::sync::MutexGuard<'_, ()> {
        self.order.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The pool, also after a panic of whoever held it: whoever applies blocks
    /// needs it, and any set of transactions is a pool.
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn pending_count(&self) -> usize {
        self.lock().pending.len()
    }

    pub fn pending_ids(&self) -> Vec<[u8; 32]> {
        self.lock().pending.keys().copied().collect()
    }

    /// The pending txs submitted at this node, without those only relayed to
    /// it. The disk does not keep which was which: all brought back from it
    /// at a start count as submitted here ([`Self::reload_from_disk`]).
    pub fn local_pending_ids(&self) -> Vec<[u8; 32]> {
        self.lock().pending.values().filter(|p| p.local).map(|p| p.tx_id).collect()
    }

    pub fn get(&self, tx_id: &[u8; 32]) -> Option<PendingTx> {
        self.lock().pending.get(tx_id).cloned()
    }

    /// The bytes of a transaction for a peer that asks for it: one in the pool,
    /// or one that left it in the last hour. And whether it is this node's own.
    pub fn body(&self, tx_id: &[u8; 32]) -> Option<(Vec<u8>, bool)> {
        let inner = self.lock();
        let pending = inner.pending.get(tx_id).map(|tx| (tx.raw_bytes.clone(), tx.local));
        pending.or_else(|| inner.left.bodies.get(tx_id).cloned())
    }

    /// Drop `tx_id` from the pending pool. Called by the SR runtime
    /// after a tx gets included in a produced block — otherwise the
    /// same tx would get re-broadcast on every block. One that only waits on disk
    /// goes from there as well, or the next start would restore it.
    pub fn remove(&self, tx_id: &[u8; 32]) -> bool {
        self.remove_all(std::slice::from_ref(tx_id)) == 1
    }

    /// [`Self::remove`] of all transactions of a block at once. How many were in the pool.
    pub fn remove_all(&self, tx_ids: &[[u8; 32]]) -> usize {
        if tx_ids.is_empty() {
            return 0;
        }
        let now = self.now();
        let _order = self.ordered();
        let mut removed = 0;
        let mut on_disk = Vec::new();
        {
            let mut inner = self.lock();
            let waited = inner.take_waiting(tx_ids);
            for tx_id in tx_ids {
                let pending = inner.take_out(tx_id, now, self.config.max_bytes);
                removed += usize::from(pending);
                // Its row is there if it was in the pool or waited, and may be while nobody
                // knows which there are. Of all others in a block there is none to delete.
                if self.persistence.is_some() && (pending || inner.unlisted || waited.contains(&tx_id[..])) {
                    on_disk.push(tx_id);
                }
                // Mark as recently-included regardless of whether it was resident,
                // so a re-advertised mined tx we never held still isn't admitted +
                // re-relayed (java `transactionIdCache`).
                let expiry = now + self.config.recently_included_ttl_ms;
                if inner.recently_included.insert(*tx_id, expiry).is_none() {
                    inner.recently_included_order.push_back(*tx_id);
                }
                let max = self.config.recently_included_max;
                while inner.recently_included.len() > max {
                    match inner.recently_included_order.pop_front() {
                        Some(old) => {
                            inner.recently_included.remove(&old);
                        }
                        None => break,
                    }
                }
            }
        }
        if let Some(p) = &self.persistence {
            for tx_id in on_disk {
                if let Err(e) = p.delete(tx_id) {
                    debug!(error = %e, "mempool persistence delete failed");
                }
            }
        }
        if removed > 0 {
            if let Some(m) = &self.metrics {
                m.set_mempool_size(self.pending_count() as i64);
            }
        }
        removed
    }

    /// Let a pending tx go that a block will not take: the producer's trial
    /// run found it invalid on the state the block's accepted prefix leaves.
    /// Unlike [`Self::remove`] it marks nothing as included — the tx was not,
    /// and it may come again once its conditions hold, without a false
    /// DUP_TRANSACTION_ERROR in between — and it never touches the mark of a
    /// tx that really was included. Out of memory and off the disk in one
    /// turn of the pool's order of changes, so an admission of the same id
    /// after it is written after its delete. `false` when it was not pending.
    pub fn discard_pending(&self, tx_id: &[u8; 32]) -> bool {
        let order = self.ordered();
        let removed = self.lock().take_out(tx_id, self.now(), self.config.max_bytes);
        if removed {
            if let Some(p) = &self.persistence {
                if let Err(e) = p.delete(tx_id) {
                    debug!(error = %e, "mempool persistence delete failed");
                }
            }
        }
        drop(order);
        if removed {
            if let Some(m) = &self.metrics {
                m.set_mempool_size(self.pending_count() as i64);
            }
        }
        removed
    }

    /// Whether `tx_id` is marked as recently included (a block took it).
    pub fn is_recently_included(&self, tx_id: &[u8; 32]) -> bool {
        self.lock().recently_included.contains_key(tx_id)
    }

    /// Forget a recent-inclusion record so the tx can be re-admitted. Called
    /// on reorg for txs from reverted (now non-canonical) blocks — they are
    /// no longer included and must be eligible for the winning fork.
    pub fn forget_included(&self, tx_id: &[u8; 32]) {
        // Drop from the lookup map; the order-queue entry is trimmed lazily by
        // the sweep (a tombstone pointing at an absent key is a no-op).
        self.lock().recently_included.remove(tx_id);
    }

    /// Remove every tx that is expired by the time of the head (by `now_ms` in a
    /// pool without a chain) or has
    /// waited longer than `pending_timeout_ms` (received-age, java's
    /// `PendingManager` sweep). Returns the number evicted. The node
    /// drives this on a timer so the pool churns; `submit` also runs it
    /// implicitly before the cap check.
    pub fn evict_expired(&self, now_ms: i64) -> usize {
        let expired_at = self.expired_at(now_ms);
        let order = self.ordered();
        let mut inner = self.lock();
        let evicted_ids =
            Self::evict_expired_inner(&mut inner, expired_at, now_ms, self.config.pending_timeout_ms, self.config.max_bytes);
        inner.left.trim(now_ms, LEFT_MAX, self.config.max_bytes);
        // Prune expired recent-inclusion records + trim the stale order-queue
        // front so neither the map nor the queue grows without bound.
        inner.recently_included.retain(|_, &mut e| e > now_ms);
        while let Some(front) = inner.recently_included_order.front().copied() {
            if inner.recently_included.contains_key(&front) {
                break;
            }
            inner.recently_included_order.pop_front();
        }
        let n = evicted_ids.len();
        drop(inner);
        if let Some(p) = &self.persistence {
            for id in &evicted_ids {
                if let Err(e) = p.delete(id) {
                    debug!(error = %e, "mempool persistence delete failed");
                }
            }
        }
        drop(order);
        if let Some(m) = &self.metrics {
            if n > 0 {
                m.inc_mempool_evicted_expired(n as u64);
                m.set_mempool_size(self.pending_count() as i64);
            }
        }
        n
    }

    fn evict_expired_inner(
        inner: &mut Inner,
        expired_at: Option<i64>,
        now_ms: i64,
        pending_timeout_ms: i64,
        max_bytes: usize,
    ) -> Vec<[u8; 32]> {
        let mut to_remove: Vec<[u8; 32]> = Vec::new();
        for (id, p) in inner.pending.iter() {
            // Per-tx expiration (java `Manager.validateCommon`)...
            let expired = expired_at.is_some_and(|at| p.expiration_ms <= at);
            // ...or received-age past the pending timeout (java
            // `PendingManager`, default 60s), independent of expiration.
            let timed_out = pending_timeout_ms > 0
                && now_ms.saturating_sub(p.received_at_ms) > pending_timeout_ms;
            if expired || timed_out {
                to_remove.push(*id);
            }
        }
        for id in &to_remove {
            inner.take_out(id, now_ms, max_bytes);
        }
        if !to_remove.is_empty() {
            // Routine housekeeping (txs age out of the pool constantly at the
            // tip) — debug, not warn, so it doesn't spam the operator log.
            debug!(evicted = to_remove.len(), now_ms, "expired txs evicted");
        }
        to_remove
    }

    /// Repopulate the in-memory pool from the persistence backend.
    /// Each on-disk entry is re-run through `submit`, so the same
    /// validation gate (decode, signature recovery, expiration,
    /// state-aware validator) applies — stale entries are skipped
    /// and pruned from the backend in one pass. What cannot be judged now, has no
    /// room, or whose check panics stays there for [`Self::judge_waiting`].
    ///
    /// Returns a `ReloadStats` summarizing what happened.
    ///
    /// Idempotent: calling twice produces no additional inserts the
    /// second time (the dedup check rejects, and a rejected re-submit
    /// keeps the on-disk row — see the explicit `delete` below for
    /// the only paths that prune from disk).
    pub fn reload_from_disk(&self) -> ReloadStats {
        let backend = match self.persistence.as_ref() {
            Some(p) => p,
            None => return ReloadStats::default(),
        };
        let mut stats = ReloadStats::default();
        {
            let mut inner = self.lock();
            inner.waiting.clear();
            inner.unlisted = true;
        }
        let entries = match backend.scan_all() {
            Ok(rows) => rows,
            Err(e) => {
                warn!(error = %e, "the transactions on disk cannot be listed; they are asked for again");
                return stats;
            }
        };
        stats.scanned = entries.len();
        for (key, raw) in entries {
            self.lock().waiting.push_back(key.clone());
            self.judge_row(&key, &mut stats, |stats| self.restore(backend, &key, &raw, stats));
        }
        self.lock().unlisted = false;
        if stats.scanned > 0 {
            debug!(
                scanned = stats.scanned,
                restored = stats.restored,
                dropped = stats.dropped,
                skipped = stats.skipped,
                waiting = stats.waiting,
                "mempool reload complete"
            );
        }
        stats
    }

    /// Judges again, at most [`WAITING_IN_A_PASS`] at a time, those on disk that could
    /// not be judged before. The node calls it on a timer.
    pub fn judge_waiting(&self) -> ReloadStats {
        let mut stats = ReloadStats::default();
        let Some(backend) = self.persistence.as_ref() else { return stats };
        if self.lock().unlisted && !self.list_waiting(backend) {
            return stats;
        }
        let turn = self.lock().waiting.len().min(WAITING_IN_A_PASS);
        for _ in 0..turn {
            let key = {
                let mut inner = self.lock();
                let Some(key) = inner.waiting.pop_front() else { break };
                // At the back before it is judged: whatever becomes of that, it is
                // not lost, and the next ones have their turn first.
                inner.waiting.push_back(key.clone());
                key
            };
            stats.scanned += 1;
            self.judge_row(&key, &mut stats, |stats| match backend.get(&key) {
                Ok(Some(raw)) => self.restore(backend, &key, &raw, stats),
                // It came in by another way meanwhile, and has left the pool.
                Ok(None) => true,
                Err(e) => {
                    debug!(error = %e, "a transaction on disk cannot be read");
                    stats.waiting += 1;
                    false
                }
            });
        }
        stats
    }

    /// Judges the row of `key`, which stands in the queue already, and takes it out of
    /// there if `judge` is done with it. The panic of one check is no fault of the
    /// others: that one waits.
    fn judge_row(&self, key: &[u8], stats: &mut ReloadStats, judge: impl FnOnce(&mut ReloadStats) -> bool) {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| judge(stats))) {
            Ok(true) => {
                let mut inner = self.lock();
                if let Some(at) = inner.waiting.iter().rposition(|waits| waits == key) {
                    inner.waiting.remove(at);
                }
            }
            Ok(false) => {}
            Err(_) => {
                warn!("the check of a transaction on disk panicked; it waits");
                stats.waiting += 1;
            }
        }
    }

    /// Asks the disk which rows there are; those not in the pool wait. Judges none.
    /// `false` if the disk does not say.
    fn list_waiting(&self, backend: &Arc<dyn KvBackend>) -> bool {
        let rows = match backend.scan_all() {
            Ok(rows) => rows,
            Err(e) => {
                warn!(error = %e, "the transactions on disk cannot be listed; they are asked for again");
                return false;
            }
        };
        let mut inner = self.lock();
        let pending = |key: &[u8]| <[u8; 32]>::try_from(key).is_ok_and(|id| inner.pending.contains_key(&id));
        let waiting = rows.into_iter().map(|(key, _)| key).filter(|key| !pending(key)).collect();
        inner.waiting = waiting;
        inner.unlisted = false;
        true
    }

    /// One row of the disk: into the pool or off the disk. `false` if it has to wait.
    fn restore(&self, backend: &Arc<dyn KvBackend>, key: &[u8], raw: &[u8], stats: &mut ReloadStats) -> bool {
        // Our own previously-accepted txs — the operator (full-cap) path, not the
        // peer cap.
        match self.submit_local(raw) {
            Ok(_) => stats.restored += 1,
            // Already in pending: the row is its own.
            Err(MempoolError::Duplicate) => stats.skipped += 1,
            Err(e) if !e.is_final() => {
                debug!(reason = %e, "a persisted tx waits");
                stats.waiting += 1;
                return false;
            }
            Err(e) => {
                debug!(reason = %e, "dropped stale persisted tx");
                stats.dropped += 1;
                let _order = self.ordered();
                // The same one may have been admitted meanwhile.
                if <[u8; 32]>::try_from(key).is_ok_and(|id| self.lock().pending.contains_key(&id)) {
                    return true;
                }
                if let Err(e) = backend.delete(key) {
                    debug!(error = %e, "mempool persistence delete failed");
                }
            }
        }
        true
    }
}

/// Summary of a [`TxMempool::reload_from_disk`] or [`TxMempool::judge_waiting`] call.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReloadStats {
    /// Total rows read from the backend.
    pub scanned: usize,
    /// Rows that were re-submitted into the in-memory pool.
    pub restored: usize,
    /// Rows that failed re-validation and were deleted from disk.
    pub dropped: usize,
    /// Rows already present in the in-memory pool (idempotency path).
    pub skipped: usize,
    /// Rows that stay on disk and are judged again.
    pub waiting: usize,
}

impl Mempool for TxMempool {
    fn submit_tron(&self, raw: &[u8]) -> SubmitOutcome {
        match self.submit_local(raw) {
            Ok(id) => SubmitOutcome::Accepted(id),
            Err(e) => SubmitOutcome::Rejected { code: e.refusal_code(), reason: e.to_string() },
        }
    }

    fn pending_count(&self) -> usize {
        self.pending_count()
    }

    fn pending_snapshot(&self) -> Vec<tron_rpc::mempool::MempoolEntry> {
        let inner = self.lock();
        inner
            .pending
            .values()
            .map(|p| tron_rpc::mempool::MempoolEntry {
                tx_id: p.tx_id,
                raw_bytes: p.raw_bytes.clone(),
                received_at_ms: p.received_at_ms,
            })
            .collect()
    }
}

/// Wall-clock milliseconds since the Unix epoch — the reference clock
/// for expiration/age-out. Public so the node's sweeper task can pass a
/// consistent `now` into [`TxMempool::evict_expired`].
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn hex_short(b: &[u8; 32]) -> String {
    let mut s = String::with_capacity(16);
    for byte in &b[..8] {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;
    use hex_literal::hex;
    use tron_proto::transaction::{Contract as TxContract, Raw as TxRaw};
    use tron_proto::TransferContract;

    const PRIV: [u8; 32] =
        hex!("1234567890123456789012345678901234567890123456789012345678901234");

    fn signed_tx(amount: i64, expiration_offset_ms: i64) -> Vec<u8> {
        let owner = derive_address(&PRIV);
        let tc = TransferContract {
            owner_address: owner.to_vec(),
            to_address: vec![0x41; 21],
            amount,
        };
        let mut tx = Transaction {
            raw_data: Some(TxRaw {
                contract: vec![TxContract {
                    r#type: ContractType::TransferContract as i32,
                    parameter: Some(prost_types::Any {
                        type_url: "type.googleapis.com/protocol.TransferContract".into(),
                        value: tc.encode_to_vec(),
                    }),
                    ..Default::default()
                }],
                expiration: now_ms() + expiration_offset_ms,
                timestamp: now_ms(),
                ..Default::default()
            }),
            signature: vec![],
            ret: vec![],
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        tron_types::sign_transaction(&mut tx, &PRIV).unwrap();
        tx.encode_to_vec()
    }

    /// Whoever applies blocks takes their transactions out of the pool.
    #[test]
    fn an_answer_that_panics_does_not_stop_the_applier() {
        let pool = TxMempool::new(MempoolConfig::default());
        let id = pool.submit_local(&signed_tx(1, 60_000)).unwrap();
        std::thread::scope(|scope| {
            let answer = scope.spawn(|| {
                let _held = pool.inner.lock().unwrap();
                panic!("a test of a panic");
            });
            assert!(answer.join().is_err());
        });
        assert!(pool.remove(&id));
        assert_eq!(pool.pending_count(), 0);
        pool.submit_local(&signed_tx(2, 60_000)).unwrap();
    }

    fn derive_address(priv_key: &[u8; 32]) -> [u8; 21] {
        let dummy = [0x42u8; 32];
        let sig =
            tron_crypto::signature::RecoverableSignature::sign_prehash(priv_key, &dummy).unwrap();
        let pubkey = sig.recover_uncompressed_pubkey(&dummy).unwrap();
        let h = tron_crypto::hash::keccak256(&pubkey[1..]);
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1..].copy_from_slice(&h[12..]);
        a
    }

    /// `tag(field,wiretype=2) || varint(len) || payload`.
    fn ld_field(field_num: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![(field_num << 3) | 2];
        let mut len = payload.len() as u64;
        loop {
            let mut b = (len & 0x7f) as u8;
            len >>= 7;
            if len != 0 {
                b |= 0x80;
            }
            out.push(b);
            if len == 0 {
                break;
            }
        }
        out.extend_from_slice(payload);
        out
    }

    #[test]
    fn submit_keys_tx_by_original_wire_id_when_raw_data_has_unknown_fields() {
        // The energy-rental builder pattern: a canonical raw_data with an
        // unknown varint field (field 20, `a0 01 03`) appended. java keys the
        // tx (and verifies its signature) over the ORIGINAL bytes; the pool
        // must do the same so relay/dedup/removal agree with the network.
        let owner = derive_address(&PRIV);
        let tc = TransferContract {
            owner_address: owner.to_vec(),
            to_address: vec![0x41; 21],
            amount: 5,
        };
        let raw = TxRaw {
            contract: vec![TxContract {
                r#type: ContractType::TransferContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.TransferContract".into(),
                    value: tc.encode_to_vec(),
                }),
                ..Default::default()
            }],
            expiration: now_ms() + 600_000,
            timestamp: now_ms(),
            ..Default::default()
        };
        let mut raw_bytes = raw.encode_to_vec();
        raw_bytes.extend_from_slice(&[0xa0, 0x01, 0x03]); // unknown field 20

        // Sign over the WIRE id — what the network's builders do.
        let wire_id = tron_crypto::hash::sha256(&raw_bytes);
        let sig = tron_crypto::signature::RecoverableSignature::sign_prehash(&PRIV, &wire_id)
            .unwrap();
        let tx_wire = [
            ld_field(1, &raw_bytes),
            ld_field(2, &sig.to_bytes().to_vec()),
        ]
        .concat();

        let m = TxMempool::new(MempoolConfig::default());
        let id = m.submit(&tx_wire).expect("wire tx with unknown field admits");
        assert_eq!(id, wire_id, "pool must key the tx under the wire id");

        // The prost re-encode id differs — the id nobody looks up.
        let decoded = Transaction::decode(tx_wire.as_slice()).unwrap();
        assert_ne!(id, tron_types::tx_id(&decoded).unwrap());

        // Lookup + removal by the REAL id work; the original bytes are what
        // gets relayed.
        let pending = m.get(&wire_id).expect("lookup by wire id");
        assert_eq!(pending.raw_bytes, tx_wire);
        assert!(m.remove(&wire_id));
    }

    /// A client may send a transaction in an encoding java would not write:
    /// java reads it and from then on has it in its own, whose hash is its id and
    /// what the signature must be over. A signature over the bytes as they came
    /// is somebody else's.
    #[test]
    fn the_id_and_the_bytes_are_those_java_makes() {
        use tron_crypto::signature::RecoverableSignature;
        let tx = Transaction::decode(signed_tx(1, 60_000).as_slice()).unwrap();
        let canonical = [tx.raw_data.as_ref().unwrap().encode_to_vec(), vec![0xa0, 0x01, 0x03]].concat();
        // An unknown field first, and a zero written out (field 18).
        let came = [vec![0xa0, 0x01, 0x03, 0x90, 0x01, 0x00], tx.raw_data.unwrap().encode_to_vec()].concat();
        let id = tron_crypto::hash::sha256(&canonical);
        let signature = RecoverableSignature::sign_prehash(&PRIV, &id).unwrap().to_bytes();
        let m = TxMempool::new(MempoolConfig::default());
        let wire = [ld_field(2, &signature), ld_field(1, &came)].concat();
        assert_eq!(m.submit(&wire), Ok(id));
        let pending = m.get(&id).unwrap();
        assert_eq!(pending.raw_bytes, [ld_field(1, &canonical), ld_field(2, &signature)].concat());
        assert_eq!(pending.sender, Some(derive_address(&PRIV)));

        let over_the_bytes = RecoverableSignature::sign_prehash(&PRIV, &tron_crypto::hash::sha256(&came)).unwrap();
        let wire = [ld_field(1, &came), ld_field(2, &over_the_bytes.to_bytes())].concat();
        let m = TxMempool::new(MempoolConfig::default());
        if m.submit(&wire).is_ok() {
            assert_ne!(m.get(&id).expect("under java's id").sender, Some(derive_address(&PRIV)));
        }
    }

    /// What java does not know of a transaction, and the results its sender
    /// wrote, are gone once it is in the pool, in every form the pool keeps it
    /// (java `sanitize` and `resetResult`): peers and blocks get none of it. The
    /// signed part stays as it came, unknown fields and all, and so does the id.
    #[test]
    fn what_java_does_not_know_does_not_enter_the_pool() {
        let tx = Transaction::decode(signed_tx(1, 60_000).as_slice()).unwrap();
        let mut raw_data = tx.raw_data.as_ref().unwrap().encode_to_vec();
        raw_data.extend_from_slice(&[0xa0, 0x01, 0x03]); // unknown field 20
        let id = tron_crypto::hash::sha256(&raw_data);
        let sig = tron_crypto::signature::RecoverableSignature::sign_prehash(&PRIV, &id).unwrap();
        let clean = [ld_field(1, &raw_data), ld_field(2, &sig.to_bytes())].concat();
        // Written by the sender after the signature: a result, a post-quantum
        // signature (unknown to mainnet's java), fields 10 and 15.
        let result = tron_proto::transaction::Result { fee: 7, ..Default::default() };
        let extras = [
            ld_field(5, &result.encode_to_vec()),
            ld_field(6, &[]),
            ld_field(10, &raw_data),
            ld_field(15, b"stray"),
        ];
        for local in [true, false] {
            let backend: std::sync::Arc<dyn KvBackend> = std::sync::Arc::new(tron_chainbase::MemBackend::new());
            let m = TxMempool::new(MempoolConfig::default()).with_persistence(backend.clone());
            let wire = [clean.clone(), extras.concat()].concat();
            let submitted = if local { m.submit_local(&wire) } else { m.submit(&wire) };
            assert_eq!(submitted, Ok(id));
            let pending = m.get(&id).unwrap();
            assert_eq!(pending.tx, Transaction::decode(clean.as_slice()).unwrap());
            assert_eq!(pending.raw_bytes, clean);
            assert_eq!(backend.get(&id).unwrap(), Some(clean.clone()));
        }
    }

    #[test]
    fn submit_signed_tx_returns_tx_id_and_bumps_pending_count() {
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, 60_000);
        let id = m.submit(&bytes).expect("accept");
        assert_eq!(m.pending_count(), 1);
        assert!(m.get(&id).is_some());
    }

    /// java-tron 4.8.2 admits only 65..=68-byte signatures on broadcast/relay.
    #[test]
    fn submit_rejects_signature_outside_65_to_68_bytes() {
        for len in [64usize, 69, 130] {
            let m = TxMempool::new(MempoolConfig::default());
            let mut tx = Transaction::decode(signed_tx(1, 60_000).as_slice()).unwrap();
            let mut sig = tx.signature[0].clone();
            sig.resize(len, 0);
            tx.signature = vec![sig];
            let err = m.submit(&tx.encode_to_vec()).unwrap_err();
            assert!(
                matches!(err, MempoolError::BadSignatureLength { len: l } if l == len),
                "len {len} → {err:?}"
            );
        }
    }

    /// A 68-byte (word-padded `v`) signature is still admitted.
    #[test]
    fn submit_accepts_68_byte_padded_signature() {
        let m = TxMempool::new(MempoolConfig::default());
        let mut tx = Transaction::decode(signed_tx(1, 60_000).as_slice()).unwrap();
        let mut sig = tx.signature[0].clone();
        sig.resize(68, 0);
        tx.signature = vec![sig];
        assert!(m.submit(&tx.encode_to_vec()).is_ok());
    }

    #[test]
    fn submit_unsigned_tx_rejected() {
        let m = TxMempool::new(MempoolConfig::default());
        let tx = Transaction {
            raw_data: Some(TxRaw {
                expiration: now_ms() + 60_000,
                ..Default::default()
            }),
            signature: vec![],
            ret: vec![],
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        };
        let err = m.submit(&tx.encode_to_vec()).unwrap_err();
        assert!(matches!(err, MempoolError::NoSignatures));
    }

    /// java `Manager.pushTransaction`: a transfer out of a shielded address comes
    /// without a signature, and no more than ten shielded ones wait.
    #[test]
    fn shielded_transfers_come_unsigned_and_wait_by_ten() {
        let m = TxMempool::new(MempoolConfig::default());
        let shielded = |timestamp: i64, sender: &[u8]| {
            let transfer =
                tron_proto::ShieldedTransferContract { transparent_from_address: sender.to_vec(), ..Default::default() };
            let contract = TxContract {
                r#type: ContractType::ShieldedTransferContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.ShieldedTransferContract".into(),
                    value: transfer.encode_to_vec(),
                }),
                ..Default::default()
            };
            let raw = TxRaw { contract: vec![contract], expiration: now_ms() + 60_000, timestamp, ..Default::default() };
            Transaction { raw_data: Some(raw), ..Default::default() }
        };
        let refused = m.submit(&shielded(0, &derive_address(&PRIV)).encode_to_vec()).unwrap_err();
        assert_eq!(refused, MempoolError::NoSignatures);

        let mut signed = shielded(1, &derive_address(&PRIV));
        tron_types::sign_transaction(&mut signed, &PRIV).unwrap();
        let first = m.submit(&signed.encode_to_vec()).unwrap();
        for timestamp in 2..=10 {
            m.submit(&shielded(timestamp, b"").encode_to_vec()).unwrap();
        }
        let refused = m.submit(&shielded(11, b"").encode_to_vec()).unwrap_err();
        assert_eq!((refused.refusal_code(), refused.to_string()), (RefusalCode::Busy, "Transaction was rejected locally.".into()));
        m.submit(&signed_tx(1, 60_000)).expect("any other transaction");
        assert!(m.remove(&first));
        m.submit(&shielded(11, b"").encode_to_vec()).expect("in the place of the one a block took");
    }

    #[test]
    fn submit_expired_tx_rejected() {
        let m = TxMempool::new(MempoolConfig::default());
        // expiration 60s ago.
        let bytes = signed_tx(1, -60_000);
        let err = m.submit(&bytes).unwrap_err();
        assert!(matches!(err, MempoolError::Expired { .. }));
    }

    /// java `Manager.validateCommon` knows no expiry that means "none": zero and
    /// below are as past as the time of the head.
    #[test]
    fn an_expiry_is_judged_whatever_its_value() {
        let now = now_ms();
        let pool = TxMempool::new(MempoolConfig::default()).with_clock(Arc::new(move || now));
        let submit = |expiration: i64| {
            let mut tx = Transaction::decode(signed_tx(1, 0).as_slice()).unwrap();
            tx.raw_data.as_mut().unwrap().expiration = expiration;
            tx.signature.clear();
            tron_types::sign_transaction(&mut tx, &PRIV).unwrap();
            pool.submit(&tx.encode_to_vec())
        };
        for expiration in [i64::MIN, -1, 0, 1, now] {
            assert!(matches!(submit(expiration), Err(MempoolError::Expired { .. })), "{expiration}");
        }
        submit(now + 1).unwrap();
        assert_eq!(pool.pending_count(), 1);
    }

    /// Where there is a chain the time of its head decides, not the clock: after
    /// missed slots, or while the node catches up, java still takes and keeps what
    /// the next block may hold.
    #[test]
    fn with_a_chain_the_expiry_is_judged_by_its_head() {
        let now = now_ms();
        let rows = Arc::new(tron_chainbase::MemBackend::new());
        let head = |time: i64| DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(time);
        head(now - 60_000);
        let pool = TxMempool::new(MempoolConfig::default())
            .with_clock(Arc::new(move || now))
            .with_properties(DynamicPropertiesStore::new(rows.clone()))
            .with_refusals(Box::new(|_| Ok(())));
        pool.submit(&signed_tx(1, -30_000)).unwrap();
        assert_eq!(pool.evict_expired(now), 0);
        head(now - 40_000);
        pool.submit(&signed_tx(2, -20_000)).unwrap();
        assert_eq!(pool.pending_count(), 2);
        head(now - 25_000);
        assert_eq!(pool.evict_expired(now), 1);
        assert_eq!(pool.pending_count(), 1);
    }

    /// java `rePush` asks nobody whether there is room (`isTooManyPending` is asked of
    /// a client), and one sender's share is of what is handed in.
    #[test]
    fn what_a_branch_took_back_needs_no_room() {
        let full = MempoolConfig { max_size: 0, ..Default::default() };
        let one_each = MempoolConfig { per_sender_cap: 1, ..Default::default() };
        for config in [full, one_each] {
            let pool = TxMempool::new(config);
            pool.submit_local(&signed_tx(1, 60_000)).unwrap();
            let second = signed_tx(2, 60_000);
            assert_eq!(pool.submit_local(&second).unwrap_err().refusal_code(), RefusalCode::Busy);
            let id = pool.take_back(&second).unwrap();
            assert_eq!(pool.pending_count(), 2);
            assert!(!pool.get(&id).unwrap().local, "it never was this node's own");
        }
    }

    /// Rows of which some cannot be read.
    #[derive(Default)]
    struct Rows {
        kept: tron_chainbase::MemBackend,
        unreadable: Mutex<Option<&'static [u8]>>,
    }
    impl KvBackend for Rows {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            match *self.unreadable.lock().unwrap() == Some(key) {
                true => Err(tron_chainbase::KvError::Backend("a bad sector".into())),
                false => self.kept.get(key),
            }
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.kept.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.kept.delete(key)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            match *self.unreadable.lock().unwrap() == Some(LIST) {
                true => Err(tron_chainbase::KvError::Backend("a bad sector".into())),
                false => self.kept.scan_all(),
            }
        }
    }
    const LIST: &[u8] = b"the list of rows";
    const TIME: &[u8] = b"latest_block_header_timestamp";

    fn pool_over(rows: &Arc<Rows>, now: i64) -> TxMempool {
        TxMempool::new(MempoolConfig::default())
            .with_clock(Arc::new(move || now))
            .with_properties(DynamicPropertiesStore::new(rows.clone()))
            .with_refusals(Box::new(|_| Ok(())))
    }

    /// While the time of the head is not known nobody can say what has expired: the
    /// clock of the machine is no answer. How long one waits is counted all the same.
    #[test]
    fn while_the_time_of_the_head_is_not_known_nothing_expires() {
        for unreadable in [false, true] {
            let now = now_ms();
            let rows = Arc::new(Rows::default());
            let head = |time: i64| DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(time);
            let lose = || match unreadable {
                true => *rows.unreadable.lock().unwrap() = Some(TIME),
                false => rows.delete(TIME).unwrap(),
            };
            head(now - 60_000);
            let pool = pool_over(&rows, now);
            pool.submit(&signed_tx(1, -30_000)).unwrap();
            lose();
            assert_eq!(pool.evict_expired(now), 0, "unreadable: {unreadable}");
            // Known again, it decides again.
            *rows.unreadable.lock().unwrap() = None;
            head(now - 40_000);
            assert_eq!(pool.evict_expired(now), 0);
            head(now - 25_000);
            assert_eq!(pool.evict_expired(now), 1);

            pool.submit(&signed_tx(2, 600_000)).unwrap();
            lose();
            assert_eq!(pool.evict_expired(now + 59_000), 0);
            assert_eq!(pool.evict_expired(now + 61_000), 1, "a minute is a minute");
        }
    }

    /// Whoever hands one in meanwhile is told that it cannot be judged, not that it
    /// has expired.
    #[test]
    fn at_the_door_an_unknown_head_is_told_as_such() {
        let now = now_ms();
        let rows = Arc::new(Rows::default());
        let properties = DynamicPropertiesStore::new(rows.clone());
        let pool = pool_over(&rows, now);
        let refused = |tx: &[u8]| pool.submit(tx).unwrap_err().refusal_code();
        let good = signed_tx(1, 600_000);
        assert_eq!(refused(&good), RefusalCode::Other, "no time");
        properties.save_latest_block_header_timestamp(now);
        for row in [TIME, b"state_flag"] {
            *rows.unreadable.lock().unwrap() = Some(row);
            for tx in [&good, &signed_tx(2, -1_000)] {
                assert_eq!(refused(tx), RefusalCode::Other, "{}", String::from_utf8_lossy(row));
            }
        }
        *rows.unreadable.lock().unwrap() = None;
        // After a maintenance the next slot is the third.
        properties.save_state_flag(1);
        assert_eq!(refused(&signed_tx(3, 8_000)), RefusalCode::Expiration);
        pool.submit(&good).unwrap();
        properties.save_state_flag(0);
        pool.submit(&signed_tx(3, 8_000)).unwrap();
    }

    fn passed(scanned: usize, restored: usize, dropped: usize, skipped: usize, waiting: usize) -> ReloadStats {
        ReloadStats { scanned, restored, dropped, skipped, waiting }
    }

    /// A disk with `raws` in it, as a pool that was stopped leaves it.
    fn left_behind(raws: &[&[u8]]) -> (Arc<Rows>, Vec<[u8; 32]>) {
        let disk = Arc::new(Rows::default());
        let ids = raws.iter().map(|raw| tron_types::tx_id(&Transaction::decode(*raw).unwrap()).unwrap()).collect::<Vec<_>>();
        ids.iter().zip(raws).for_each(|(id, raw)| disk.put(id, raw).unwrap());
        (disk, ids)
    }

    /// While the head cannot be asked, at a start, nobody can say of a transaction on
    /// disk that it is no good. It stays there, and is judged when the head is known.
    #[test]
    fn what_cannot_be_judged_at_a_start_is_judged_later() {
        let mut wrong = Vec::new();
        for lost in [None, Some(TIME), Some(&b"state_flag"[..])] {
            let now = now_ms();
            let rows = Arc::new(Rows::default());
            let properties = DynamicPropertiesStore::new(rows.clone());
            properties.save_latest_block_header_timestamp(now);
            let (disk, ids) = left_behind(&[&signed_tx(1, 600_000), &signed_tx(2, -60_000)]);
            disk.put(&[7; 32], b"\xff\xff\xff").unwrap();
            match lost {
                None => rows.delete(TIME).unwrap(),
                lost => *rows.unreadable.lock().unwrap() = lost,
            }
            let pool = pool_over(&rows, now).with_persistence(disk.clone());
            let mut seen = vec![pool.reload_from_disk(), pool.judge_waiting()];
            let kept = [ids[0], ids[1], [7; 32]].map(|id| disk.contains(&id).unwrap());
            *rows.unreadable.lock().unwrap() = None;
            properties.save_latest_block_header_timestamp(now);
            seen.extend([pool.judge_waiting(), pool.judge_waiting()]);
            let right = [passed(3, 0, 1, 0, 2), passed(2, 0, 0, 0, 2), passed(2, 1, 1, 0, 0), passed(0, 0, 0, 0, 0)];
            let ended = (kept, pool.local_pending_ids(), disk.scan_all().unwrap().len());
            if seen != right || ended != ([true, true, false], vec![ids[0]], 1) {
                wrong.push((lost.map(String::from_utf8_lossy), seen, ended));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// Its bytes can come again while it waits, or a block with it.
    #[test]
    fn who_comes_again_while_it_waits_is_there_once() {
        let now = now_ms();
        let rows = Arc::new(Rows::default());
        let raws = [1, 2, 3].map(|n| signed_tx(n, 600_000));
        let (disk, ids) = left_behind(&[&raws[0], &raws[1], &raws[2]]);
        let pool = pool_over(&rows, now).with_persistence(disk.clone());
        assert_eq!(pool.reload_from_disk(), passed(3, 0, 0, 0, 3));
        DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(now);

        pool.submit(&raws[0]).unwrap();
        assert!(!pool.get(&ids[0]).unwrap().local);
        pool.remove(&ids[1]);
        pool.submit(&raws[2]).unwrap();
        pool.discard_pending(&ids[2]);
        assert_eq!(pool.judge_waiting(), passed(2, 0, 0, 1, 0), "a block has the second, the third is gone");
        assert_eq!(pool.local_pending_ids(), [ids[0]], "ours, as all from the disk are");
        assert_eq!(disk.scan_all().unwrap().len(), 1);
        assert_eq!(pool.judge_waiting(), passed(0, 0, 0, 0, 0));
    }

    /// A block takes out its own, from the pool, from among those that wait and off the disk,
    /// and leaves the others in their order: all of them at once as one after another.
    /// The queue is walked through once and not for each transaction.
    #[test]
    fn a_block_goes_through_those_that_wait_once() {
        let now = now_ms();
        let raws = [1, 2, 3, 4, 5, 6, 7].map(|n| signed_tx(n, 600_000));
        let after = |take: &dyn Fn(&TxMempool, &[[u8; 32]]) -> usize| {
            let rows = Arc::new(Rows::default());
            let (disk, ids) = left_behind(&raws[..6].iter().map(Vec::as_slice).collect::<Vec<_>>());
            let pool = pool_over(&rows, now).with_persistence(disk.clone());
            pool.reload_from_disk();
            DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(now);
            // Two are in the pool, one of them still in the queue as well.
            let pending = [&raws[0], &raws[6]].map(|raw| pool.submit(raw).unwrap());
            let before = pool.lock().waiting.clone();
            let block = [pending[0], ids[2], [9; 32], ids[4], [0xee; 32]];
            let taken = take(&pool, &block);
            let looked_at = std::mem::take(&mut pool.lock().looked_at);
            let inner = pool.lock();
            let marked: Vec<_> = inner.recently_included_order.iter().copied().collect();
            let waiting: Vec<_> = inner.waiting.iter().cloned().collect();
            let mut on_disk: Vec<_> = disk.scan_all().unwrap().into_iter().map(|(key, _)| key).collect();
            on_disk.sort();
            let left: Vec<_> = before.iter().filter(|key| !block.iter().any(|id| *key == id)).cloned().collect();
            assert_eq!((before.len(), &waiting), (6, &left));
            assert_eq!(marked, block);
            ((taken, waiting, marked, on_disk, inner.pending.keys().copied().collect::<Vec<_>>()), looked_at)
        };
        let (one_by_one, _) = after(&|pool, block| block.iter().filter(|id| pool.remove(id)).count());
        let (at_once, looked_at) = after(&|pool, block| pool.remove_all(block));
        assert_eq!(at_once, one_by_one);
        assert_eq!((at_once.0, at_once.1.len(), at_once.3.len()), (1, 3, 4));
        assert_eq!(looked_at, 6);
    }

    /// An empty block asks neither for the time nor for those that wait.
    #[test]
    fn an_empty_block_takes_nothing_from_the_pool() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let now = now_ms();
        let rows = Arc::new(Rows::default());
        let raws = [1, 2].map(|n| signed_tx(n, 600_000));
        let (disk, _) = left_behind(&[&raws[0], &raws[1]]);
        let (asked, count) = (Arc::new(AtomicUsize::new(0)), Arc::<AtomicUsize>::default());
        let counted = asked.clone();
        let clock = Arc::new(move || {
            counted.fetch_add(1, SeqCst);
            now
        });
        let pool = pool_over(&rows, now).with_clock(clock).with_persistence(disk);
        pool.reload_from_disk();
        let take = |ids: &[[u8; 32]]| {
            asked.store(0, SeqCst);
            count.store(pool.lock().looked_at, SeqCst);
            let removed = pool.remove_all(ids);
            (removed, asked.load(SeqCst), pool.lock().looked_at - count.load(SeqCst))
        };
        assert_eq!(take(&[]), (0, 0, 0));
        assert_eq!(take(&[[9; 32]]), (0, 1, 2), "or this is no test of anything");
    }

    /// A block with one that waits takes its row off the disk at once, whether the
    /// rows were listed or not: nothing brings it back at the next start. One that
    /// comes again when the block is taken back has its row again.
    #[test]
    fn a_block_takes_the_row_of_one_that_waits() {
        let mut wrong = Vec::new();
        for case in ["it waits", "the rows cannot be listed", "nobody asked for the rows"] {
            let now = now_ms();
            let rows = Arc::new(Rows::default());
            let raw = signed_tx(1, 600_000);
            let (disk, ids) = left_behind(&[&raw, &signed_tx(2, 600_000)]);
            let pool = pool_over(&rows, now).with_persistence(disk.clone());
            let list = |readable: bool| *disk.unreadable.lock().unwrap() = (!readable).then_some(LIST);
            list(case != "the rows cannot be listed");
            if case != "nobody asked for the rows" {
                pool.reload_from_disk();
            }
            assert!(!pool.remove(&ids[0]), "it was not in the pool");
            let there = |disk: &Rows| ids.iter().map(|id| disk.contains(id).unwrap()).collect::<Vec<_>>();
            let after_the_block = there(&disk);
            list(true);
            DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(now);
            // As the next start would find it.
            let raws = disk.scan_all().unwrap();
            let left = left_behind(&raws.iter().map(|(_, raw)| raw.as_slice()).collect::<Vec<_>>()).0;
            let restored = pool_over(&rows, now).with_persistence(left).reload_from_disk().restored;

            pool.forget_included(&ids[0]);
            pool.take_back(&raw).unwrap();
            pool.judge_waiting();
            let ended = (there(&disk), pool.pending_count());
            if (after_the_block.as_slice(), restored) != (&[false, true], 1) || ended != (vec![true, true], 2) {
                wrong.push((case, after_the_block, restored, ended));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// One refused for good while the same one comes in by another way: the row on disk
    /// is of the one that waits in the pool.
    #[test]
    fn a_late_refusal_does_not_take_the_row_of_one_admitted_meanwhile() {
        let raw = signed_tx(1, 600_000);
        let (disk, ids) = left_behind(&[&raw]);
        let itself: Arc<std::sync::OnceLock<std::sync::Weak<TxMempool>>> = Arc::default();
        let (of_pool, asked) = (itself.clone(), std::sync::atomic::AtomicUsize::new(0));
        let pool = Arc::new(TxMempool::new(MempoolConfig::default()).with_persistence(disk.clone()).with_validator(Box::new(
            move |_: &Admission<'_>| match asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => {
                    of_pool.get().unwrap().upgrade().unwrap().submit(&raw).unwrap();
                    Err("no money".into())
                }
                _ => Ok(()),
            },
        )));
        itself.set(Arc::downgrade(&pool)).unwrap();
        assert_eq!(pool.reload_from_disk(), passed(1, 0, 1, 0, 0));
        assert_eq!(pool.pending_ids(), ids);
        assert!(disk.contains(&ids[0]).unwrap());
    }

    /// No room is no fault of a transaction, and there will be some.
    #[test]
    fn what_finds_the_pool_full_at_a_start_waits_for_room() {
        let mut wrong = Vec::new();
        let one = MempoolConfig { max_size: 0, ..Default::default() };
        let one_each = MempoolConfig { per_sender_cap: 1, ..Default::default() };
        let bytes = MempoolConfig { max_bytes: signed_tx(1, 600_000).len() + 10, ..Default::default() };
        for config in [one, one_each, bytes] {
            let (disk, _) = left_behind(&[&signed_tx(1, 600_000), &signed_tx(2, 600_000)]);
            let pool = TxMempool::new(config).with_persistence(disk.clone());
            let seen = [pool.reload_from_disk(), pool.judge_waiting()];
            for id in pool.pending_ids() {
                pool.remove(&id);
            }
            let then = pool.judge_waiting();
            if (seen, then) != ([passed(2, 1, 0, 0, 1), passed(1, 0, 0, 0, 1)], passed(1, 1, 0, 0, 0)) {
                wrong.push((seen, then));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// However many wait, a pass takes so many of them, each in its turn.
    #[test]
    fn a_pass_over_those_that_wait_is_bounded() {
        let now = now_ms();
        let rows = Arc::new(Rows::default());
        let raws: Vec<_> = (1..=WAITING_IN_A_PASS as i64 * 2 + 50).map(|n| signed_tx(n, 600_000)).collect();
        let (disk, _) = left_behind(&raws.iter().map(Vec::as_slice).collect::<Vec<_>>());
        let pool = pool_over(&rows, now).with_persistence(disk);
        assert_eq!(pool.reload_from_disk().waiting, raws.len());
        assert_eq!(pool.judge_waiting().scanned, WAITING_IN_A_PASS);
        DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(now);
        let restored = [(); 4].map(|()| pool.judge_waiting().restored);
        assert_eq!(restored, [WAITING_IN_A_PASS, WAITING_IN_A_PASS, 50, 0]);
        assert_eq!(pool.pending_count(), raws.len());
    }

    /// So many and no more also when the rows could not be listed at the start: to ask
    /// for the list again is not to judge all that is in it.
    #[test]
    fn a_pass_is_bounded_also_when_the_rows_are_listed_late() {
        let now = now_ms();
        let rows = Arc::new(Rows::default());
        let raws: Vec<_> = (1..=WAITING_IN_A_PASS as i64 * 2 + 50).map(|n| signed_tx(n, 600_000)).collect();
        let (disk, ids) = left_behind(&raws.iter().map(Vec::as_slice).collect::<Vec<_>>());
        let pool = pool_over(&rows, now).with_persistence(disk.clone());
        *disk.unreadable.lock().unwrap() = Some(LIST);
        assert_eq!([pool.reload_from_disk(), pool.judge_waiting()], [passed(0, 0, 0, 0, 0); 2]);
        *disk.unreadable.lock().unwrap() = None;
        DynamicPropertiesStore::new(rows.clone()).save_latest_block_header_timestamp(now);
        // One came from a peer meanwhile: its row is its own, and it is no one's turn.
        pool.submit(&raws[0]).unwrap();
        let seen = [(); 4].map(|()| pool.judge_waiting());
        let all = WAITING_IN_A_PASS;
        assert_eq!(seen, [passed(all, all, 0, 0, 0), passed(all, all, 0, 0, 0), passed(49, 49, 0, 0, 0), passed(0, 0, 0, 0, 0)]);
        assert_eq!(pool.pending_count(), raws.len());
        assert!(!pool.get(&ids[0]).unwrap().local);
    }

    /// One whose check fails or panics every time goes to the back, and takes nobody's
    /// turn: not in its own pass and not in the next.
    #[test]
    fn whoever_cannot_be_judged_holds_up_nobody() {
        let mut wrong = Vec::new();
        for how in ["panics", "fails", "is not read"] {
            let raws: Vec<_> = (1..=WAITING_IN_A_PASS as i64 + 50).map(|n| signed_tx(n, 600_000)).collect();
            let (disk, _) = left_behind(&raws.iter().map(Vec::as_slice).collect::<Vec<_>>());
            let first = disk.scan_all().unwrap()[0].0.clone();
            let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let (runs, bad) = (started.clone(), first.clone());
            let pool = TxMempool::new(MempoolConfig::default()).with_persistence(disk.clone()).with_validator(Box::new(
                move |asked: &Admission<'_>| match runs.load(std::sync::atomic::Ordering::SeqCst) {
                    false => Err(Refusal::not_judged("a bad sector")),
                    true if how == "is not read" || bad != asked.tx_id => Ok(()),
                    true if how == "panics" => panic!("a test of a panic"),
                    true => Err(Refusal::not_judged("a bad sector")),
                },
            ));
            assert_eq!(pool.reload_from_disk().waiting, raws.len());
            started.store(true, std::sync::atomic::Ordering::SeqCst);
            if how == "is not read" {
                *disk.unreadable.lock().unwrap() = Some(Box::leak(first.clone().into_boxed_slice()));
            }
            let pass = || std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pool.judge_waiting())).ok();
            let seen = [pass(), pass(), pass()];
            *disk.unreadable.lock().unwrap() = None;
            let right = [passed(WAITING_IN_A_PASS, WAITING_IN_A_PASS - 1, 0, 0, 1), passed(51, 50, 0, 0, 1), passed(1, 0, 0, 0, 1)];
            if seen != right.map(Some) || pool.pending_count() != raws.len() - 1 || !disk.contains(&first).unwrap() {
                wrong.push((how, seen, pool.pending_count()));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The disk of the pool itself can fail, and a check can panic: what was not judged
    /// for that has its turn again.
    #[test]
    fn a_failure_of_the_disk_or_of_a_check_forgets_nobody() {
        let (disk, ids) = left_behind(&[&signed_tx(1, 600_000)]);
        let fails = |what: Option<&'static [u8]>| *disk.unreadable.lock().unwrap() = what;
        let broken = Arc::new(Mutex::new(Some(Refusal::not_judged("a bad sector"))));
        let of_check = broken.clone();
        let pool = TxMempool::new(MempoolConfig::default()).with_persistence(disk.clone()).with_validator(Box::new(
            move |_: &Admission<'_>| match of_check.lock().unwrap_or_else(|e| e.into_inner()).clone() {
                Some(refusal) if refusal.reason == "panic" => panic!("a test of a panic"),
                Some(refusal) => Err(refusal),
                None => Ok(()),
            },
        ));
        fails(Some(LIST));
        assert_eq!(pool.reload_from_disk(), passed(0, 0, 0, 0, 0));
        assert_eq!(pool.judge_waiting(), passed(0, 0, 0, 0, 0));
        fails(None);
        assert_eq!(pool.judge_waiting(), passed(1, 0, 0, 0, 1), "listed, and the check fails");
        fails(Some(Box::leak(Box::new(ids[0]))));
        assert_eq!(pool.judge_waiting(), passed(1, 0, 0, 0, 1), "its row cannot be read");
        fails(None);
        *broken.lock().unwrap() = Some(Refusal::not_judged("panic"));
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pool.judge_waiting()));
        assert_eq!(panicked.ok(), Some(passed(1, 0, 0, 0, 1)), "a panic is the failure of one and ends no pass");
        *broken.lock().unwrap_or_else(|e| e.into_inner()) = None;
        assert_eq!(pool.judge_waiting(), passed(1, 1, 0, 0, 0));
        assert_eq!(pool.pending_ids(), ids);
    }

    /// Also the pass at a start, over all rows: whose check panics stays on disk and
    /// waits, the others come back at once, and a later pass takes it when its check works.
    #[test]
    fn a_check_that_panics_at_a_start_keeps_back_only_its_own() {
        let mut wrong = Vec::new();
        for panicking in [&[0][..], &[1], &[2], &[0, 1, 2]] {
            let raws = [1, 2, 3].map(|n| signed_tx(n, 600_000));
            let (disk, _) = left_behind(&raws.each_ref().map(Vec::as_slice));
            let rows = disk.scan_all().unwrap();
            let bad: Vec<_> = panicking.iter().map(|at| rows[*at].0.clone()).collect();
            let works = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let of_check = works.clone();
            let pool = TxMempool::new(MempoolConfig::default()).with_persistence(disk.clone()).with_validator(Box::new(
                move |asked: &Admission<'_>| {
                    let broken = !of_check.load(std::sync::atomic::Ordering::SeqCst) && bad.iter().any(|id| *id == asked.tx_id);
                    assert!(!broken, "a test of a panic");
                    Ok(())
                },
            ));
            let pass = |pass: fn(&TxMempool) -> ReloadStats| {
                let seen = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| pass(&pool))).ok();
                (seen, pool.pending_count(), disk.scan_all().unwrap() == rows)
            };
            let mut seen = vec![pass(TxMempool::reload_from_disk), pass(TxMempool::judge_waiting)];
            works.store(true, std::sync::atomic::Ordering::SeqCst);
            seen.extend([pass(TxMempool::judge_waiting), pass(TxMempool::judge_waiting)]);
            let n = panicking.len();
            let right = [
                (Some(passed(3, 3 - n, 0, 0, n)), 3 - n, true),
                (Some(passed(n, 0, 0, 0, n)), 3 - n, true),
                (Some(passed(n, n, 0, 0, 0)), 3, true),
                (Some(passed(0, 0, 0, 0, 0)), 3, true),
            ];
            if seen != right {
                wrong.push((panicking, seen));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn submit_expiration_too_far_in_future_rejected() {
        // java-tron `Manager.validateCommon` rejects any tx whose
        // expiration exceeds `reference + MAXIMUM_TIME_UNTIL_EXPIRATION`
        // (24h). One hour past the ceiling must be rejected so we never
        // relay a tx that every peer would reject on receive.
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, MAXIMUM_TIME_UNTIL_EXPIRATION_MS + 60 * 60 * 1_000);
        let err = m.submit(&bytes).unwrap_err();
        assert!(matches!(err, MempoolError::ExpirationTooFar { .. }), "got {err:?}");
        assert_eq!(m.pending_count(), 0);
    }

    #[test]
    fn submit_expiration_just_inside_window_accepted() {
        // The boundary is inclusive on the upper side in java
        // (`expiration > reference + window` rejects, so `==` passes).
        // A tx a minute under the ceiling must be admitted. Use a margin
        // so the wall-clock read inside `submit` can't tip it over.
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, MAXIMUM_TIME_UNTIL_EXPIRATION_MS - 60 * 1_000);
        m.submit(&bytes).expect("inside the 24h window");
        assert_eq!(m.pending_count(), 1);
    }

    /// A pool given a calendar clock a day ahead of the host's judges by it
    /// alone: a fresh transaction made by that clock is taken although the
    /// host's pool finds it too far ahead; one that expired by that clock is
    /// refused although the host's pool would take it; the window is still
    /// one day from that clock, no wider.
    #[test]
    fn a_pool_with_its_own_clock_judges_expirations_by_it() {
        const DAY: i64 = 24 * 60 * 60 * 1_000;
        let ahead = || TxMempool::new(MempoolConfig::default()).with_clock(Arc::new(|| now_ms() + DAY));
        // Made a minute before it expires, by the clock a day ahead.
        let fresh = signed_tx(1, DAY + 60_000);
        let host = TxMempool::new(MempoolConfig::default());
        assert!(matches!(host.submit(&fresh).unwrap_err(), MempoolError::ExpirationTooFar { .. }));
        let m = ahead();
        m.submit(&fresh).expect("fresh by its clock");
        assert_eq!(m.pending_count(), 1);
        // Made by the host's clock: expired a day ahead.
        let old = signed_tx(2, 60_000);
        host.submit(&old).expect("fresh by the host's clock");
        assert!(matches!(ahead().submit(&old).unwrap_err(), MempoolError::Expired { .. }));
        // The window is the configuration's, from the pool's clock.
        let m = ahead();
        m.submit(&signed_tx(3, 2 * DAY - 60_000)).expect("just inside the window");
        let err = m.submit(&signed_tx(4, 2 * DAY + 60 * 60 * 1_000)).unwrap_err();
        assert!(matches!(err, MempoolError::ExpirationTooFar { max_window_ms: MAXIMUM_TIME_UNTIL_EXPIRATION_MS, .. }), "{err:?}");
    }

    /// What left the pool, however it left, is still there for a peer that asks,
    /// for an hour and within the bounds; it is not in the pool for anything else.
    #[test]
    fn what_left_the_pool_is_kept_for_the_peers_for_an_hour() {
        use std::sync::atomic::{AtomicI64, Ordering};
        let start = now_ms();
        let clock = Arc::new(AtomicI64::new(start));
        let hand = clock.clone();
        let m = TxMempool::new(MempoolConfig { pending_timeout_ms: 60_000, ..Default::default() })
            .with_clock(Arc::new(move || hand.load(Ordering::SeqCst)));
        let raws = [1, 2, 3].map(|n| signed_tx(n, 600_000));
        let [included, discarded, aged] = [0, 1, 2].map(|n| match n {
            0 => m.submit_local(&raws[0]).unwrap(),
            n => m.submit(&raws[n]).unwrap(),
        });
        assert!(m.remove(&included));
        assert!(m.discard_pending(&discarded));
        assert_eq!(m.evict_expired(start + 61_000), 1);
        for (id, raw, local) in [(included, &raws[0], true), (discarded, &raws[1], false), (aged, &raws[2], false)] {
            assert_eq!(m.body(&id), Some((raw.clone(), local)));
            assert!(m.get(&id).is_none());
        }
        assert_eq!(m.pending_count(), 0);
        // It may come again and leave again, and is there once.
        m.submit(&raws[1]).unwrap();
        assert!(m.discard_pending(&discarded));
        assert_eq!(m.inner.lock().unwrap().left.order.len(), 3);

        clock.store(start + LEFT_TTL_MS, Ordering::SeqCst);
        m.evict_expired(start + LEFT_TTL_MS);
        assert!(m.body(&included).is_none() && m.body(&discarded).is_none());
        assert!(m.body(&aged).is_some(), "it left a minute later");
    }

    #[test]
    fn of_what_left_the_pool_the_oldest_goes_first() {
        let tx = |n: u8, size: usize| PendingTx {
            tx: Transaction::default(),
            raw_bytes: vec![n; size],
            tx_id: [n; 32],
            received_at_ms: 0,
            expiration_ms: 0,
            sender: None,
            local: false,
        };
        let mut left = Left::default();
        for n in 0..5 {
            left.keep(tx(n, 10), n as i64);
        }
        left.trim(5, 4, 1_000);
        assert_eq!(left.order.front(), Some(&(1, [1; 32])), "by their count");
        left.trim(5, 4, 25);
        assert_eq!((left.order.len(), left.bodies.len(), left.size), (2, 2, 20), "by their bytes");
        left.trim(LEFT_TTL_MS + 3, 4, 1_000);
        assert_eq!(left.order, [(4, [4; 32])], "by their age");
    }

    #[test]
    fn submit_duplicate_rejected() {
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, 60_000);
        m.submit(&bytes).unwrap();
        let err = m.submit(&bytes).unwrap_err();
        assert!(matches!(err, MempoolError::Duplicate));
    }

    #[test]
    fn submit_full_hard_rejected_at_cap() {
        let m = TxMempool::new(MempoolConfig {
            max_size: 2,
            broadcast_buffer: 8,
            local_reserved: 0,
            ..MempoolConfig::default()
        });
        // java's strictly-greater cap (`size > max_size`) admits up to and
        // including max_size + 1 pending; with max_size=2 the 4th is rejected.
        for amount in [1i64, 2, 3] {
            m.submit(&signed_tx(amount, 60_000)).unwrap();
        }
        let err = m.submit(&signed_tx(4, 60_000)).unwrap_err();
        assert!(matches!(err, MempoolError::Full { .. }));
    }

    #[test]
    fn evict_expired_ages_out_timed_out_but_unexpired_txs() {
        // A tx whose per-tx `expiration` is far in the future is still
        // aged out once it has waited longer than `pending_timeout_ms`
        // (java-tron's PendingManager 60s sweep). This is the churn that
        // keeps the pool from latching at the cap.
        let m = TxMempool::new(MempoolConfig {
            pending_timeout_ms: 60_000,
            ..MempoolConfig::default()
        });
        // expiration ~1h out, so it is NOT expiration-expired.
        m.submit(&signed_tx(1, 3_600_000)).unwrap();
        assert_eq!(m.pending_count(), 1);
        // Not yet timed out at +30s.
        assert_eq!(m.evict_expired(now_ms() + 30_000), 0);
        assert_eq!(m.pending_count(), 1);
        // Timed out at +61s (> 60s received-age) even though unexpired.
        assert_eq!(m.evict_expired(now_ms() + 61_000), 1);
        assert_eq!(m.pending_count(), 0);
    }

    #[test]
    fn local_submit_uses_reserved_slice_when_peers_fill_pool() {
        // Peers can fill only `max_size - local_reserved` (= 1); the
        // operator's own (local) submit may still use the reserved slot.
        let m = TxMempool::new(MempoolConfig {
            max_size: 2,
            local_reserved: 1,
            ..MempoolConfig::default()
        });
        // peer cap = max_size - local_reserved = 1; strictly-greater admits
        // up to len 2 (peers fill the pool to max_size).
        m.submit(&signed_tx(1, 60_000)).unwrap();
        m.submit(&signed_tx(2, 60_000)).unwrap();
        // A further peer tx is rejected — peers can't touch the reserve.
        let err = m.submit(&signed_tx(3, 60_000)).unwrap_err();
        assert!(matches!(err, MempoolError::Full { .. }), "got {err:?}");
        // The operator still gets in, using the reserved slot (full cap).
        m.submit_local(&signed_tx(4, 60_000)).unwrap();
        assert_eq!(m.pending_count(), 3);
        // Now even local is full at the absolute cap.
        let err = m.submit_local(&signed_tx(5, 60_000)).unwrap_err();
        assert!(matches!(err, MempoolError::Full { .. }), "got {err:?}");
    }

    #[test]
    fn recently_included_tx_not_readmitted() {
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, 60_000);
        let id = m.submit(&bytes).unwrap();
        // "mine" it: remove() (the block-apply path) records a recent inclusion.
        assert!(m.remove(&id));
        assert_eq!(m.pending_count(), 0);
        // The same now-mined tx, re-advertised/re-submitted, is rejected — not
        // re-admitted into the pool (java transactionIdCache behaviour).
        let err = m.submit(&bytes).unwrap_err();
        assert!(matches!(err, MempoolError::AlreadyIncluded), "got {err:?}");
        assert_eq!(m.pending_count(), 0);
        // On a reorg, forget_included clears the record so the reverted tx can
        // be re-admitted to the pool for the winning fork.
        m.forget_included(&id);
        m.submit(&bytes).unwrap();
        assert_eq!(m.pending_count(), 1);
    }

    #[test]
    fn submit_oversize_tx_rejected() {
        // A per-tx byte cap smaller than any real signed tx.
        let m = TxMempool::new(MempoolConfig {
            per_tx_max_bytes: 16,
            ..MempoolConfig::default()
        });
        let err = m.submit(&signed_tx(1, 60_000)).unwrap_err();
        assert!(matches!(err, MempoolError::TxTooLarge { .. }), "got {err:?}");
        assert_eq!(m.pending_count(), 0);
    }

    /// java measures a transaction without what it drops of it, and leaves room
    /// for two results (`Manager.validateCommon`).
    #[test]
    fn the_size_limit_counts_what_the_pool_keeps_and_room_for_the_results() {
        let clean = signed_tx(1, 60_000);
        let padded = [clean.clone(), ld_field(15, &[0; 500])].concat();
        let submit = |max: usize, bytes: &[u8]| {
            TxMempool::new(MempoolConfig { per_tx_max_bytes: max, ..MempoolConfig::default() }).submit(bytes)
        };
        for bytes in [&clean, &padded] {
            submit(clean.len() + 128, bytes).expect("fits");
            let refused = submit(clean.len() + 127, bytes);
            assert_eq!(refused, Err(MempoolError::TxTooLarge { size: clean.len() + 128, max: clean.len() + 127 }));
        }
    }

    #[test]
    fn submit_rejected_when_total_byte_budget_exhausted() {
        // Budget admits exactly one tx of this size; the second
        // distinct tx pushes the total over and is rejected.
        let first = signed_tx(1, 60_000);
        let m = TxMempool::new(MempoolConfig {
            max_bytes: first.len(),
            ..MempoolConfig::default()
        });
        m.submit(&first).expect("first fits exactly");
        let err = m.submit(&signed_tx(2, 60_000)).unwrap_err();
        assert!(matches!(err, MempoolError::BytesFull { .. }), "got {err:?}");
        assert_eq!(m.pending_count(), 1);
    }

    #[test]
    fn submit_rejected_when_sender_cap_exceeded() {
        // All `signed_tx` outputs share one signer (PRIV), so the
        // cap trips after `per_sender_cap` distinct txs from it.
        let m = TxMempool::new(MempoolConfig {
            per_sender_cap: 2,
            ..MempoolConfig::default()
        });
        m.submit(&signed_tx(1, 60_000)).unwrap();
        m.submit(&signed_tx(2, 60_000)).unwrap();
        let err = m.submit(&signed_tx(3, 60_000)).unwrap_err();
        assert!(matches!(err, MempoolError::SenderLimit { .. }), "got {err:?}");
        assert_eq!(m.pending_count(), 2);
    }

    #[test]
    fn evict_expired_drops_old_entries() {
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, 60_000);
        m.submit(&bytes).unwrap();
        assert_eq!(m.pending_count(), 1);
        // Manual future "now" past the tx's expiration.
        let way_future = now_ms() + 120_000;
        let evicted = m.evict_expired(way_future);
        assert_eq!(evicted, 1);
        assert_eq!(m.pending_count(), 0);
    }

    #[tokio::test]
    async fn broadcast_channel_delivers_tx_id_on_submit() {
        let m = TxMempool::new(MempoolConfig::default());
        let mut rx = m.subscribe();
        let bytes = signed_tx(42, 60_000);
        let id = m.submit(&bytes).unwrap();
        let received = rx.recv().await.expect("recv");
        assert_eq!(received, id);
    }

    /// A tx given by a client and by a peer at once: whichever of them is
    /// past the first look for it while the other is admitted, the pool holds
    /// it once and as its own, and announces it for its client.
    #[test]
    fn a_tx_a_peer_brings_while_its_client_submits_it_is_the_nodes_own() {
        use std::sync::mpsc::channel;
        for local_waits in [true, false] {
            let ((entered, at_validator), (go, may_go)) = (channel(), channel::<()>());
            let (first, may_go) = (std::sync::atomic::AtomicBool::new(true), Mutex::new(may_go));
            let entered = Mutex::new(entered);
            let m = Arc::new(TxMempool::new(MempoolConfig::default()).with_validator(Box::new(move |_: &Admission<'_>| {
                if first.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    entered.lock().unwrap().send(()).unwrap();
                    may_go.lock().unwrap().recv().unwrap();
                }
                Ok(())
            })));
            let mut rx = m.subscribe();
            let bytes = signed_tx(1, 60_000);
            let submit = |m: &TxMempool, bytes: &[u8], local: bool| if local { m.submit_local(bytes) } else { m.submit(bytes) };
            let waiting = std::thread::spawn({
                let (m, bytes) = (m.clone(), bytes.clone());
                move || submit(&m, &bytes, local_waits)
            });
            at_validator.recv().unwrap();
            let id = submit(&m, &bytes, !local_waits).unwrap();
            assert_eq!(rx.try_recv().unwrap(), id);
            go.send(()).unwrap();
            assert_eq!(waiting.join().unwrap(), Err(MempoolError::Duplicate));
            assert_eq!((m.pending_count(), m.local_pending_ids()), (1, vec![id]), "{local_waits}");
            assert_eq!(rx.try_recv().ok(), local_waits.then_some(id), "announced for its client");
            // A peer bringing it again changes nothing.
            assert_eq!(m.submit(&bytes), Err(MempoolError::Duplicate));
            assert!(rx.try_recv().is_err());
            assert_eq!(m.local_pending_ids(), vec![id]);
        }
    }

    #[test]
    fn rpc_mempool_trait_routes_through() {
        // Ensure the tron_rpc::Mempool blanket impl reaches submit().
        let m: std::sync::Arc<dyn tron_rpc::mempool::Mempool> =
            TxMempool::new_arc(MempoolConfig::default());
        let bytes = signed_tx(1, 60_000);
        match m.submit_tron(&bytes) {
            tron_rpc::mempool::SubmitOutcome::Accepted(_) => {}
            other => panic!("expected Accepted, got {other:?}"),
        }
        assert_eq!(m.pending_count(), 1);
    }

    /// Every refusal a wallet gets through the RPC trait says why by its
    /// code: a duplicate in the pool and one just included alike, expired,
    /// unsigned, too large, and the validator's own code.
    #[test]
    fn each_refusal_through_the_rpc_trait_is_told_by_its_code() {
        use tron_rpc::mempool::{Mempool as _, SubmitOutcome};
        let code = |m: &TxMempool, bytes: &[u8]| match m.submit_tron(bytes) {
            SubmitOutcome::Rejected { code, .. } => code,
            other => panic!("expected a refusal, got {other:?}"),
        };
        let m = TxMempool::new(MempoolConfig::default());
        let bytes = signed_tx(1, 60_000);
        let id = match m.submit_tron(&bytes) {
            SubmitOutcome::Accepted(id) => id,
            other => panic!("expected Accepted, got {other:?}"),
        };
        assert_eq!(code(&m, &bytes), RefusalCode::Duplicate, "held");
        assert!(m.remove(&id));
        assert_eq!(code(&m, &bytes), RefusalCode::Duplicate, "just included");
        assert_eq!(code(&m, &signed_tx(2, -60_000)), RefusalCode::Expiration);
        let mut unsigned = Transaction::decode(signed_tx(3, 60_000).as_slice()).unwrap();
        unsigned.signature.clear();
        assert_eq!(code(&m, &unsigned.encode_to_vec()), RefusalCode::Signature);
        let small = TxMempool::new(MempoolConfig { per_tx_max_bytes: 8, ..MempoolConfig::default() });
        assert_eq!(code(&small, &signed_tx(4, 60_000)), RefusalCode::TooBig);
        let refusing = TxMempool::new(MempoolConfig::default())
            .with_validator(Box::new(|_: &Admission<'_>| Err(Refusal::new(RefusalCode::Signature, "not the owner's"))));
        assert_eq!(code(&refusing, &signed_tx(5, 60_000)), RefusalCode::Signature);
        assert_eq!(MempoolError::Decode("x".into()).refusal_code(), RefusalCode::Other);
        assert_eq!(MempoolError::Full { size: 1, max: 1 }.refusal_code(), RefusalCode::Busy);
        assert_eq!(MempoolError::SenderLimit { pending: 1, cap: 1 }.refusal_code(), RefusalCode::Busy);
    }

    /// The validator is given the signers the pool recovered, against the
    /// id the pool names the transaction by.
    #[test]
    fn the_validator_is_given_the_recovered_signers_and_the_wire_id() {
        let seen = std::sync::Arc::new(std::sync::Mutex::new(None));
        let kept = seen.clone();
        let m = TxMempool::new(MempoolConfig::default()).with_validator(Box::new(move |a: &Admission<'_>| {
            *kept.lock().unwrap() = Some((*a.tx_id, a.signers.to_vec()));
            Ok(())
        }));
        let bytes = signed_tx(1, 60_000);
        let id = m.submit(&bytes).unwrap();
        let tx = Transaction::decode(bytes.as_slice()).unwrap();
        let (given, signers) = seen.lock().unwrap().clone().unwrap();
        assert_eq!(given, id);
        assert_eq!(signers, tron_types::recover_all_signers_with_id(&tx, &id).unwrap());
    }

    #[test]
    fn validator_rejection_surfaces_as_validation_failed() {
        // Validator that rejects every tx — verifies the hook fires
        // and the reason propagates verbatim into the error variant.
        let m = TxMempool::new(MempoolConfig::default()).with_validator(Box::new(
            |_: &Admission<'_>| Err("insufficient balance for fee".into()),
        ));
        let bytes = signed_tx(1, 60_000);
        let err = m.submit(&bytes).unwrap_err();
        match err {
            MempoolError::ValidationFailed(refusal) => {
                assert_eq!(refusal, Refusal::new(RefusalCode::ContractValidate, "insufficient balance for fee"));
            }
            other => panic!("expected ValidationFailed, got: {other:?}"),
        }
        // The tx was NOT inserted — pending stays empty.
        assert_eq!(m.pending_count(), 0);
    }

    #[test]
    fn validator_pass_admits_tx_normally() {
        let m = TxMempool::new(MempoolConfig::default())
            .with_validator(Box::new(|_: &Admission<'_>| Ok(())));
        let bytes = signed_tx(1, 60_000);
        m.submit(&bytes).expect("validator passed, tx accepted");
        assert_eq!(m.pending_count(), 1);
    }

    #[test]
    fn persistence_writes_raw_bytes_under_tx_id_on_submit() {
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let bytes = signed_tx(1, 60_000);
        let id = m.submit(&bytes).unwrap();
        let on_disk = backend.get(&id).unwrap().expect("persisted");
        assert_eq!(on_disk, bytes);
    }

    #[test]
    fn persistence_deletes_entry_on_remove() {
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let bytes = signed_tx(1, 60_000);
        let id = m.submit(&bytes).unwrap();
        assert!(backend.contains(&id).unwrap());
        assert!(m.remove(&id));
        assert!(!backend.contains(&id).unwrap());
    }

    /// A tx a block will not take leaves the pool and its persistence, marked
    /// as nothing: submitted again it is admitted (no false duplicate), and
    /// the mark of a tx that was included is never touched.
    #[test]
    fn a_discarded_tx_leaves_unmarked_and_may_come_again() {
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let (dropped, included) = (signed_tx(1, 60_000), signed_tx(2, 60_000));
        let (d, i) = (m.submit(&dropped).unwrap(), m.submit(&included).unwrap());
        assert!(m.remove(&i), "included");
        assert!(m.discard_pending(&d));
        assert!(m.get(&d).is_none() && !backend.contains(&d).unwrap());
        assert!(!m.is_recently_included(&d), "not marked as included");
        assert!(m.is_recently_included(&i), "the included one's mark stays");
        // Discarding what is not pending changes nothing, the mark included.
        assert!(!m.discard_pending(&i));
        assert!(!m.discard_pending(&d));
        assert!(m.is_recently_included(&i));
        assert_eq!(m.submit(&dropped).unwrap(), d, "admitted again");
        assert!(matches!(m.submit(&included), Err(_)), "the included one stays a duplicate");
    }

    #[test]
    fn persistence_deletes_entries_on_evict_expired() {
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let bytes = signed_tx(1, 60_000);
        let id = m.submit(&bytes).unwrap();
        assert!(backend.contains(&id).unwrap());
        let future = now_ms() + 120_000;
        let evicted = m.evict_expired(future);
        assert_eq!(evicted, 1);
        assert!(!backend.contains(&id).unwrap());
    }

    #[test]
    fn persistence_remove_of_unknown_id_does_not_touch_backend() {
        // Nearly all transactions of a block are unknown here: they cost no write, also
        // while others wait. Only as long as the rows are not listed can any be there.
        let (disk, writes) = HeldDisk::new();
        let raw = signed_tx(1, 600_000);
        let id = tron_types::tx_id(&Transaction::decode(raw.as_slice()).unwrap()).unwrap();
        disk.inner.put(&id, &raw).unwrap();
        let pool = TxMempool::new(MempoolConfig::default())
            .with_persistence(disk.clone())
            .with_validator(Box::new(|_: &Admission<'_>| Err(Refusal::not_judged("a bad sector"))));
        let block = || (1..=3).filter(|n| pool.remove(&[*n; 32])).count();
        let written = || writes.try_iter().collect::<Vec<_>>();
        assert_eq!((block(), written()), (0, vec!["delete"; 3]), "nobody knows the rows yet");
        assert_eq!(pool.reload_from_disk(), passed(1, 0, 0, 0, 1));
        assert_eq!((block(), written()), (0, vec![]), "one waits, and it is none of these");
        assert!(!pool.remove(&id));
        assert_eq!(written(), ["delete"]);
        assert_eq!((block(), written()), (0, vec![]), "none waits");
    }

    /// A disk that holds the next write of a kind (`"put"` / `"delete"`)
    /// between two barriers — entered, then let go — and tells of every
    /// write it makes.
    struct HeldDisk {
        inner: tron_chainbase::MemBackend,
        hold: std::sync::Mutex<Option<&'static str>>,
        entered: std::sync::Barrier,
        release: std::sync::Barrier,
        writes: std::sync::Mutex<std::sync::mpsc::Sender<&'static str>>,
    }
    impl HeldDisk {
        fn new() -> (std::sync::Arc<Self>, std::sync::mpsc::Receiver<&'static str>) {
            let (tx, rx) = std::sync::mpsc::channel();
            let disk = Self {
                inner: tron_chainbase::MemBackend::new(),
                hold: std::sync::Mutex::new(None),
                entered: std::sync::Barrier::new(2),
                release: std::sync::Barrier::new(2),
                writes: std::sync::Mutex::new(tx),
            };
            (std::sync::Arc::new(disk), rx)
        }
        fn write(&self, kind: &'static str) {
            let held = {
                let mut hold = self.hold.lock().unwrap();
                if *hold == Some(kind) {
                    *hold = None;
                    true
                } else {
                    false
                }
            };
            if held {
                self.entered.wait();
                self.release.wait();
            }
            let _ = self.writes.lock().unwrap().send(kind);
        }
    }
    impl KvBackend for HeldDisk {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.inner.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.write("put");
            self.inner.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
            self.write("delete");
            self.inner.delete(key)
        }
        fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
            self.inner.write_batch(ops)
        }
        fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.inner.scan_all()
        }
        fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.inner.scan_prefix(prefix)
        }
    }

    /// The delete of a discard held on its way to disk, the same id
    /// admitted again meanwhile (its conditions restored): the admission's
    /// put comes only after that delete, so the id is pending in memory and
    /// on disk — also after a restart from the disk.
    #[test]
    fn a_late_delete_of_a_discard_never_erases_the_admission_after_it() {
        let (disk, writes) = HeldDisk::new();
        let backend: std::sync::Arc<dyn KvBackend> = disk.clone();
        let pool = std::sync::Arc::new(TxMempool::new(MempoolConfig::default()).with_persistence(backend.clone()));
        let raw = signed_tx(1, 600_000);
        let id = pool.submit(&raw).unwrap();
        assert_eq!(writes.recv().unwrap(), "put");

        *disk.hold.lock().unwrap() = Some("delete");
        let discard = {
            let pool = pool.clone();
            std::thread::spawn(move || pool.discard_pending(&id))
        };
        disk.entered.wait(); // out of memory, its delete not yet on disk
        let again = {
            let (pool, raw) = (pool.clone(), raw.clone());
            std::thread::spawn(move || pool.submit(&raw))
        };
        let early = writes.recv_timeout(std::time::Duration::from_millis(300));
        assert!(early.is_err(), "the admission wrote ({early:?}) before the discard's delete");
        disk.release.wait();
        assert!(discard.join().unwrap());
        assert_eq!(again.join().unwrap().unwrap(), id);
        assert_eq!((writes.recv().unwrap(), writes.recv().unwrap()), ("delete", "put"));
        assert_eq!(pool.pending_ids(), vec![id]);
        assert!(backend.contains(&id).unwrap());

        let restarted = TxMempool::new(MempoolConfig::default()).with_persistence(backend.clone());
        assert_eq!(restarted.reload_from_disk().restored, 1);
        assert_eq!(restarted.pending_ids(), vec![id]);
    }

    /// The same for one that only waited: a block takes it, is taken back, and it
    /// is admitted. Its row is deleted before it is written, never after.
    #[test]
    fn a_late_delete_for_a_block_never_erases_the_admission_after_it() {
        let (disk, writes) = HeldDisk::new();
        let raw = signed_tx(1, 600_000);
        let id = tron_types::tx_id(&Transaction::decode(raw.as_slice()).unwrap()).unwrap();
        disk.inner.put(&id, &raw).unwrap();
        let judged = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let can_be = judged.clone();
        let pool = TxMempool::new(MempoolConfig::default()).with_persistence(disk.clone()).with_validator(Box::new(
            move |_: &Admission<'_>| match can_be.load(std::sync::atomic::Ordering::SeqCst) {
                true => Ok(()),
                false => Err(Refusal::not_judged("a bad sector")),
            },
        ));
        let pool = Arc::new(pool);
        assert_eq!(pool.reload_from_disk(), passed(1, 0, 0, 0, 1));
        judged.store(true, std::sync::atomic::Ordering::SeqCst);

        *disk.hold.lock().unwrap() = Some("delete");
        let block = {
            let pool = pool.clone();
            std::thread::spawn(move || pool.remove(&id))
        };
        // Its delete is not on disk yet; without one there is nothing to wait for.
        for _ in 0..300 {
            if disk.hold.lock().unwrap().is_none() || block.is_finished() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(disk.hold.lock().unwrap().is_none(), "the row stays on disk");
        disk.entered.wait();
        pool.forget_included(&id);
        let again = {
            let pool = pool.clone();
            std::thread::spawn(move || pool.take_back(&raw))
        };
        let early = writes.recv_timeout(std::time::Duration::from_millis(300));
        assert!(early.is_err(), "the admission wrote ({early:?}) before the delete");
        disk.release.wait();
        assert!(!block.join().unwrap());
        assert_eq!(again.join().unwrap().unwrap(), id);
        assert_eq!((writes.recv().unwrap(), writes.recv().unwrap()), ("delete", "put"));
        assert_eq!(pool.pending_ids(), [id]);
        assert!(disk.contains(&id).unwrap());
    }

    /// The other way: the put of an admission held on its way to disk, the
    /// id let go meanwhile — the discard's delete comes after that put, so
    /// the id is neither pending nor on disk, and a restart brings it back
    /// to nothing.
    #[test]
    fn a_late_put_of_an_admission_never_revives_a_discard_after_it() {
        let (disk, writes) = HeldDisk::new();
        let backend: std::sync::Arc<dyn KvBackend> = disk.clone();
        let pool = std::sync::Arc::new(TxMempool::new(MempoolConfig::default()).with_persistence(backend.clone()));
        let raw = signed_tx(1, 600_000);
        *disk.hold.lock().unwrap() = Some("put");
        let admit = {
            let (pool, raw) = (pool.clone(), raw.clone());
            std::thread::spawn(move || pool.submit(&raw))
        };
        disk.entered.wait(); // in memory, its put not yet on disk
        let id = pool.pending_ids()[0];
        let discard = {
            let pool = pool.clone();
            std::thread::spawn(move || pool.discard_pending(&id))
        };
        let early = writes.recv_timeout(std::time::Duration::from_millis(300));
        assert!(early.is_err(), "the discard wrote ({early:?}) before the admission's put");
        disk.release.wait();
        assert_eq!(admit.join().unwrap().unwrap(), id);
        assert!(discard.join().unwrap());
        assert_eq!((writes.recv().unwrap(), writes.recv().unwrap()), ("put", "delete"));
        assert!(pool.pending_ids().is_empty());
        assert!(!backend.contains(&id).unwrap());
        let restarted = TxMempool::new(MempoolConfig::default()).with_persistence(backend.clone());
        assert_eq!(restarted.reload_from_disk().scanned, 0);
    }

    /// A transaction that waited past the pending timeout and has not
    /// expired is swept out by the next submit — out of memory and off the
    /// disk, so a restart from the disk does not bring it back; the one
    /// submitted stays, on disk too.
    #[test]
    fn the_sweep_of_a_submit_takes_what_timed_out_off_the_disk_too() {
        let backend: std::sync::Arc<dyn KvBackend> = std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let config = MempoolConfig { pending_timeout_ms: 1, ..MempoolConfig::default() };
        let pool = TxMempool::new(config.clone()).with_persistence(backend.clone());
        let old = pool.submit(&signed_tx(1, 600_000)).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        let new = pool.submit(&signed_tx(2, 600_000)).unwrap();
        assert_eq!(pool.pending_ids(), vec![new], "the old one timed out");
        assert!(!backend.contains(&old).unwrap(), "off the disk with it");
        assert!(backend.contains(&new).unwrap());
        let restarted = TxMempool::new(MempoolConfig::default()).with_persistence(backend.clone());
        let stats = restarted.reload_from_disk();
        assert_eq!((stats.scanned, stats.restored), (1, 1));
        assert_eq!(restarted.pending_ids(), vec![new]);
    }

    #[test]
    fn reload_from_disk_restores_pending_pool() {
        // Round-trip: submit through one mempool with persistence,
        // build a second mempool against the same backend, reload —
        // pending entries must come back.
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let first = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let id1 = first.submit(&signed_tx(1, 600_000)).unwrap();
        let id2 = first.submit(&signed_tx(2, 600_000)).unwrap();
        assert_eq!(first.pending_count(), 2);

        // Simulate restart with a fresh mempool over the same backend.
        let second = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        assert_eq!(second.pending_count(), 0);
        let stats = second.reload_from_disk();
        assert_eq!(stats.scanned, 2);
        assert_eq!(stats.restored, 2);
        assert_eq!(stats.dropped, 0);
        assert_eq!(stats.skipped, 0);
        assert_eq!(second.pending_count(), 2);
        assert!(second.get(&id1).is_some());
        assert!(second.get(&id2).is_some());
    }

    #[test]
    fn reload_from_disk_drops_expired_entries_and_prunes_backend() {
        // A persisted tx whose expiration is in the past at reload
        // time must not enter the pending pool, AND must be deleted
        // from disk so the next restart doesn't try again.
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        // Submit with a generous expiration so the first mempool
        // accepts it; then manually rewind the persisted bytes by
        // re-encoding with an already-past expiration.
        let expired_bytes = signed_tx(1, -1);
        // Compute tx_id by decoding so the backend key matches what
        // submit() would have written.
        let tx = Transaction::decode(expired_bytes.as_slice()).unwrap();
        let id = tron_types::tx_id(&tx).unwrap();
        backend.put(&id, &expired_bytes).unwrap();

        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let stats = m.reload_from_disk();
        assert_eq!(stats.scanned, 1);
        assert_eq!(stats.restored, 0);
        assert_eq!(stats.dropped, 1);
        assert_eq!(m.pending_count(), 0);
        assert!(
            !backend.contains(&id).unwrap(),
            "stale persisted tx must be pruned"
        );
    }

    #[test]
    fn reload_from_disk_skips_already_pending_entries() {
        // Calling reload twice (or after some submits) must not
        // double-insert, and must not delete on-disk rows for the
        // duplicates.
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let id = m.submit(&signed_tx(1, 600_000)).unwrap();
        let stats = m.reload_from_disk();
        assert_eq!(stats.scanned, 1);
        assert_eq!(stats.restored, 0);
        assert_eq!(stats.skipped, 1);
        assert_eq!(stats.dropped, 0);
        // Row still on disk.
        assert!(backend.contains(&id).unwrap());
        assert_eq!(m.pending_count(), 1);
    }

    #[test]
    fn reload_from_disk_no_persistence_is_a_noop() {
        // Without a backend attached, reload returns default zero
        // stats. Useful so callers don't need to branch.
        let m = TxMempool::new(MempoolConfig::default());
        assert_eq!(m.reload_from_disk(), ReloadStats::default());
    }

    #[test]
    fn reload_from_disk_drops_malformed_rows() {
        // Garbage bytes under a tx_id-shaped key — must drop the row
        // (decode failure) without panicking.
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        backend.put(&[7u8; 32], b"\xff\xff\xff").unwrap();
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let stats = m.reload_from_disk();
        assert_eq!(stats.scanned, 1);
        assert_eq!(stats.dropped, 1);
        assert_eq!(stats.restored, 0);
        assert!(!backend.contains(&[7u8; 32]).unwrap());
    }

    #[test]
    fn persistence_rejected_tx_not_written_to_disk() {
        // A tx that fails stateless validation (e.g. expired) must
        // not get written to the backend.
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_persistence(backend.clone());
        let bytes = signed_tx(1, -60_000);
        assert!(m.submit(&bytes).is_err());
        assert!(backend.scan_all().unwrap().is_empty());
    }

    #[test]
    fn persistence_validator_rejection_not_written_to_disk() {
        // Same guarantee for state-aware validator rejections.
        let backend: std::sync::Arc<dyn KvBackend> =
            std::sync::Arc::new(tron_chainbase::MemBackend::new());
        let m = TxMempool::new(MempoolConfig::default())
            .with_validator(Box::new(|_: &Admission<'_>| Err("fee too low".into())))
            .with_persistence(backend.clone());
        assert!(m.submit(&signed_tx(1, 60_000)).is_err());
        assert!(backend.scan_all().unwrap().is_empty());
    }

    #[test]
    fn validator_runs_after_cheap_checks() {
        // Counter-validator. Should NOT fire for txs that fail cheap
        // checks (expired, dup, sig) — expensive validate would be a
        // waste on a tx we'd reject anyway.
        use std::sync::atomic::{AtomicUsize, Ordering};
        let calls = std::sync::Arc::new(AtomicUsize::new(0));
        let calls_clone = calls.clone();
        let m = TxMempool::new(MempoolConfig::default()).with_validator(Box::new(
            move |_: &Admission<'_>| {
                calls_clone.fetch_add(1, Ordering::SeqCst);
                Ok(())
            },
        ));
        // Expired — must reject without invoking validator.
        let expired = signed_tx(1, -60_000);
        assert!(matches!(m.submit(&expired).unwrap_err(), MempoolError::Expired { .. }));
        assert_eq!(calls.load(Ordering::SeqCst), 0, "validator must not run on expired");
        // Valid — validator fires exactly once.
        let good = signed_tx(2, 60_000);
        m.submit(&good).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        // Duplicate of the just-accepted — validator must not re-run.
        assert!(matches!(m.submit(&good).unwrap_err(), MempoolError::Duplicate));
        assert_eq!(calls.load(Ordering::SeqCst), 1, "validator must not re-run on duplicate");
    }
}
