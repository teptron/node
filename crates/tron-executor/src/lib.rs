//! Block-level orchestrator.
//!
//! [`execute_block`] is the entry point. Given a [`StateBackends`]
//! handle to the per-store base KV backends, a [`Block`], and the
//! expected parent [`BlockId`] (or `None` for the genesis case), it:
//!
//! 1. **Structural validation** via [`tron_types`] (read-only against base):
//!    * `parent_hash` links to `expected_parent`
//!    * `tx_trie_root` matches the recomputed Merkle root
//!    * `witness_signature` recovers to `witness_address`
//!
//! 2. **Per-transaction loop with atomic rollback**: for each tx:
//!    * Fork a [`TxSession`] — wraps every store's backend in a
//!      [`tron_chainbase::SessionBackend`], so writes during validate /
//!      execute go to a private overlay.
//!    * Compute `tx_id = sha256(raw_data.encode())`
//!    * `dispatch_validate` → on error: revert the session, record
//!      [`TxOutcome::Invalid`].
//!    * `dispatch_execute` → on error: revert, record
//!      [`TxOutcome::ExecutionFailed`]. On success: commit, record
//!      [`TxOutcome::Success`].
//!    * Either way the session's writes don't leak across tx boundaries —
//!      a failed tx leaves the state untouched.
//!
//! 3. **Head-pointer update** on the base [`DynamicPropertiesStore`]:
//!    * `latest_block_header_number`
//!    * `latest_block_header_timestamp`
//!    * `latest_block_header_hash` (32-byte BlockId)
//!
//! Returns a [`BlockExecutionReport`] with the new head BlockId and
//! per-transaction outcomes.

#[cfg(feature = "bench-profile")]
pub mod bench_profile;

pub mod adaptive;
pub mod bandwidth;
pub mod energy;
pub mod parallel;
pub mod pipeline;
pub mod resource;
pub mod watchdog;

pub use tron_consensus::bytestring_hash_code;
pub use pipeline::ApplyPipeline;
pub use vm_validate::{validate_vm_contract, NO_CODE};
pub mod select;
mod vm_validate;
pub use select::{
    how_it_ended, select_candidates, select_transactions, BlockDraft, Candidate, Dropped, Gate, SelectError, Selection,
    SelectionLimits,
};

use std::sync::Arc;

use prost::Message;
use rayon::prelude::*;
use tron_actuator::{
    dispatch_execute, dispatch_validate,
    permission::check_transaction_permission_with_signers, ActuatorError, ActuatorStores,
};
use tron_chainbase::{
    AbiStore, AccountIdIndexStore, AccountIndexStore, AccountStore, AssetIssueStore,
    AssetIssueV2Store, ContractStore, DelegatedResourceStore, DelegationStore,
    DynamicPropertiesStore, ExchangeStore, ExchangeV2Store, IncrementalMerkleTreeStore,
    KvBackend, MarketAccountStore, MarketOrderStore, NullifierStore, ProposalStore, SessionBackend,
    VotesStore, WitnessStore,
};
use tron_chainbase::stores::incremental_merkle_tree_store::{CURRENT_TREE_KEY, LAST_TREE_KEY};
use tron_crypto::hash::sha256;
use tron_proto::transaction::contract::ContractType;
use tron_proto::{Block, Transaction};
use tron_types::{
    block_id_from_block, recover_all_signers, recover_all_signers_with_id, verify_parent_link,
    verify_tx_trie_root, wire::TxSizes, BlockId, BlockValidateError, TxWireInfo,
};
use tron_crypto::address::Address;
use tron_tvm::shielded::IncrementalMerkleTree;

// =============================================================================
// Exec config
// =============================================================================

/// Executor-side knobs driven by `vm.*` in the node config. Defaults
/// match java-tron's `VmConfig` defaults — all recording is OFF — so
/// `execute_block` (which uses `ExecConfig::default()`) matches mainnet
/// behavior. Callers that want internal-tx traces materialised must opt
/// in by passing an explicit config via [`execute_block_with_config`] /
/// [`execute_block_with_undo_with_config`].
#[derive(Debug, Clone, Copy)]
pub struct ExecConfig {
    /// `vm.saveInternalTx`. When set, every per-frame CALL / CREATE /
    /// SELFDESTRUCT trace captured by the TVM inspector is materialised
    /// onto [`TxResult::internal_transactions`]. Defaults to `false`
    /// (java-tron parity).
    pub save_internal_tx: bool,
    /// `vm.vmTrace`. Records the same internal-transaction traces as
    /// `save_internal_tx`. java-tron writes per-opcode traces under this
    /// knob; tron-tvm has none.
    pub vm_trace: bool,
    /// `vm.saveFeaturedInternalTx`. Accepted, without effect: no actuator
    /// records internal transactions of system contracts (delegate /
    /// freeze / etc.).
    pub save_featured_internal_tx: bool,
    /// Require the block to carry a valid `witness_signature`. Defaults
    /// to `true` (production safety). Set to `false` ONLY for the
    /// block-production dry-run path that computes `account_state_root`
    /// on an in-construction, not-yet-signed block — see
    /// `dry_run_for_state_root` and `sr_runtime`'s state-root branch.
    pub require_signature: bool,
    /// Enforce `Transaction.raw_data.fee_limit` as the per-tx VM
    /// energy budget. Defaults to `true` — VM execution computes
    /// `vm_energy_limit = fee_limit / dyn_props.energy_fee()` and txs
    /// with `fee_limit <= 0` are rejected with
    /// `TxOutcome::InvalidFeeLimit`, mirroring java-tron's
    /// `validateFeeLimit` gate.
    ///
    /// Set to `false` for synthetic test fixtures that build VM txs
    /// via `..Default::default()` (which leaves `fee_limit = 0`) —
    /// the executor falls back to a generous fixed cap so the test's
    /// VM call has room to run. Production must keep this on or
    /// every node will compute a different energy charge than its
    /// peers for the same tx (consensus break).
    pub require_fee_limit: bool,
    /// Recompute and check the block's `txTrieRoot` during execution.
    /// Defaults to `true`. The **sync driver sets this `false`**: it
    /// validates `txTrieRoot` against each block's *original wire bytes*
    /// in `accept_block`, whereas the executor only sees the
    /// decoded block, whose prost re-encode reorders `ret` map entries and
    /// would spuriously mismatch. Genesis / replay / direct `execute_block`
    /// callers keep it on (their blocks are canonical).
    pub verify_tx_trie: bool,
    /// Defer per-store fsync on block commit (catch-up fast path).
    ///
    /// Defaults to `false` → every block fsyncs each mutated store's WAL
    /// (full per-block durability). The **sync driver sets this `true`
    /// while catching up** (block timestamp far behind wall-clock): the
    /// per-block cross-store manifest is still written and fsync'd (the
    /// durable consistency anchor), but the per-store WAL fsyncs — the
    /// expensive part — are batched into a barrier every
    /// [`DEFER_FSYNC_BARRIER_BLOCKS`] blocks. A crash loses nothing: on
    /// restart `replay_pending_checkpoints` replays the retained manifests
    /// (idempotent, cross-store-atomic) so the stores reach the latest
    /// committed block. Only the WAL-fsync *frequency* changes, never
    /// durability or consistency. Reverts to per-block fsync at the tip.
    pub defer_store_fsync: bool,
    /// Execute a block's transactions with the Block-STM optimistic parallel
    /// scheduler instead of the serial loop. The state is the same byte for byte.
    /// The default; the sync driver sets it for a block that is worth it. See
    /// `crate::parallel`.
    pub parallel_exec: bool,
    /// Capture the block's committed write-set (per-store post-images +
    /// pre-images) onto [`BlockExecutionReport::state_deltas`]. Pure
    /// observation of the block-session drain — zero effect on what is
    /// written or how. Powers the opt-in historical-state archive
    /// (`[index] capture_state_deltas`); requires the undo (BlockSession)
    /// commit path, since that is where the write-set is materialized. Defaults to `false` (no allocation, no clone).
    pub capture_state_deltas: bool,
    /// **Tripwire** for silent VM state divergence. When a VM tx
    /// (`TriggerSmartContract` / `CreateSmartContract`) executes to a
    /// *success-vs-failure* result that disagrees with the block's stored
    /// `ret[0].contractRet`, java-tron's `TransactionTrace.check()` rejects the
    /// block ("different resultCode"). A SUCCESS tx mutates state while a failed
    /// one doesn't, so this disagreement is exactly the class of silent
    /// divergence the address-derivation bugs produced (a tx that canon
    /// SUCCEEDed but we no-opped). Every difference is logged regardless of
    /// this flag. With this flag `true` the block is refused as java refuses
    /// it: for a success/failure disagreement, for another failure code, and
    /// for a contract call that carries no result ("null resultCode").
    /// A recorded `OUT_OF_TIME` is followed where java would come to look at its
    /// clock: it may come of the producer's. Where java would not, the block is
    /// refused whatever this flag says ([`BlockExecError::NotOutOfTime`]).
    /// `OUT_OF_TIME` computed here for a call recorded otherwise
    /// is a difference like any other. Defaults to `false` (log-only) so an
    /// imperfect mapping can't wedge sync.
    pub verify_contract_ret: bool,
    /// The block is one this node has just made and signed (java's
    /// `generatedByMyself`). It decides only what the receipt of a call that ran out of
    /// time tells: java does not run the call again, so there is no instruction to name
    /// and no penalty.
    pub own_block: bool,
}

impl Default for ExecConfig {
    fn default() -> Self {
        Self {
            save_internal_tx: false,
            vm_trace: false,
            save_featured_internal_tx: false,
            // Default-strict: anything that touches state with an
            // unsigned block must opt out explicitly. Avoids the
            // accidental "executor trusted the caller" footgun where a
            // bypass of `sync::accept_block` (the layer that normally
            // validates) silently applies a peer-injected block.
            require_signature: true,
            // Same reasoning — without this, a tx with `fee_limit = 0`
            // (the proto default; trivially the case for any test
            // fixture using `..Default::default()`) would get the
            // fallback energy budget instead of the one derived from the
            // caller's stated `fee_limit`.
            require_fee_limit: true,
            // Strict by default; the sync driver opts out because it does
            // the authoritative raw-bytes check itself (see field docs).
            verify_tx_trie: true,
            // Full per-block durability by default; the sync driver opts
            // into deferral only while catching up (see field docs).
            defer_store_fsync: false,
            // Block-STM parallel execution by default; byte-identical to the
            // serial path (the sync driver engages it only while bulk-syncing).
            parallel_exec: true,
            // Archive capture is an explicit archive-node opt-in.
            capture_state_deltas: false,
            // Log-only by default: the success/failure tripwire always logs,
            // but hard-rejection is opt-in so a coarse failure-code mapping
            // can never wedge sync.
            verify_contract_ret: false,
            own_block: false,
        }
    }
}

/// During catch-up (`defer_store_fsync`), flush every store's WAL + clear
/// the retained cross-store manifests once this many blocks have
/// accumulated. Bounds how much WAL replay a crash-recovery has to do and
/// how many manifest dirs pile up, while keeping the expensive per-store
/// fsync amortized ~1/N. Recovery is correct for any value (replay handles
/// whatever is retained); this only trades barrier frequency vs. accumulated
/// manifests.
pub const DEFER_FSYNC_BARRIER_BLOCKS: usize = 64;

impl ExecConfig {
    /// Convenience: do any of the trace knobs require populating
    /// [`TxResult::internal_transactions`]? Used inside `execute_vm_tx`
    /// to gate the per-frame trace materialisation.
    pub fn record_internal_txs(&self) -> bool {
        self.save_internal_tx || self.vm_trace
    }

    /// Defaults with the peer-block-level policy gates relaxed:
    /// `require_signature = false` and `require_fee_limit = false`. For
    /// the block-production dry-run path (which applies an UNSIGNED,
    /// in-construction block to compute its `account_state_root`) and
    /// for tests that exercise `execute_block*` directly with synthetic
    /// blocks whose VM-bound txs are built via `..Default::default()`
    /// (so `fee_limit = 0`).
    ///
    /// Production code paths that actually apply peer-received blocks
    /// must NEVER use this helper — the strict default applies.
    pub fn unsigned() -> Self {
        Self {
            require_signature: false,
            require_fee_limit: false,
            ..Self::default()
        }
    }
}

#[cfg(test)]
mod exec_config_tests {
    use super::*;

    #[test]
    fn default_is_java_tron_parity() {
        let c = ExecConfig::default();
        assert!(!c.save_internal_tx);
        assert!(!c.vm_trace);
        assert!(!c.save_featured_internal_tx);
        assert!(!c.record_internal_txs());
        // Default-strict gates: anything that touches state must opt
        // out of these explicitly. Mirrors the on-wire policies a
        // real peer-received block goes through.
        assert!(c.require_signature);
        assert!(c.require_fee_limit);
    }

    #[test]
    fn unsigned_helper_relaxes_peer_block_gates() {
        let c = ExecConfig::unsigned();
        assert!(!c.require_signature);
        assert!(!c.require_fee_limit);
        // Trace knobs untouched — `unsigned` is about peer-block-level
        // policy, not about whether internal-tx recording is on.
        assert!(!c.save_internal_tx);
        assert!(!c.vm_trace);
        assert!(!c.save_featured_internal_tx);
    }

    #[test]
    fn record_internal_txs_truth_table() {
        // OFF / OFF → no.
        assert!(!ExecConfig::default().record_internal_txs());
        // save_internal_tx alone → yes.
        assert!(ExecConfig { save_internal_tx: true, ..Default::default() }.record_internal_txs());
        // vm_trace alone → yes.
        assert!(ExecConfig { vm_trace: true, ..Default::default() }.record_internal_txs());
        // Both → still yes.
        assert!(ExecConfig {
            save_internal_tx: true,
            vm_trace: true,
            ..Default::default()
        }
        .record_internal_txs());
        // save_featured_internal_tx alone records nothing.
        assert!(!ExecConfig {
            save_featured_internal_tx: true,
            ..Default::default()
        }
        .record_internal_txs());
    }
}

#[cfg(test)]
mod fee_limit_tests {
    use super::*;

    /// Strict mode + the canonical mainnet `DEFAULT_ENERGY_FEE = 100`:
    /// every 100 sun of `fee_limit` buys one unit of energy.
    /// A generous `max_fee_limit` for tests that exercise the energy-division
    /// path rather than the upper-bound gate (java's genesis default is
    /// 1_000_000_000 sun; `i64::MAX` keeps any fee_limit below the cap).
    const TEST_MAX_FEE_LIMIT: i64 = i64::MAX;

    #[test]
    fn strict_mode_divides_fee_limit_by_energy_fee() {
        assert_eq!(compute_vm_energy_limit(1_000_000, 100, TEST_MAX_FEE_LIMIT, true), Ok(10_000));
        assert_eq!(compute_vm_energy_limit(100, 100, TEST_MAX_FEE_LIMIT, true), Ok(1));
        // Truncates toward zero (i.e. caller paid for partial energy
        // but doesn't get a full unit — matches java-tron's integer
        // division).
        assert_eq!(compute_vm_energy_limit(99, 100, TEST_MAX_FEE_LIMIT, true), Ok(0));
    }

    /// `fee_limit == 0` is VALID in java (`feeLimit >= 0`): a caller who pays
    /// energy entirely from staked resources sets no TRX burn cap. The energy
    /// budget derived from it is simply 0 (the VM then runs on the contract's
    /// own staked energy). Rejecting it diverged from java.
    #[test]
    fn strict_mode_accepts_zero_fee_limit() {
        assert_eq!(compute_vm_energy_limit(0, 100, TEST_MAX_FEE_LIMIT, true), Ok(0));
    }

    /// Strict mode rejects `fee_limit < 0` and `fee_limit > max_fee_limit` —
    /// byte-for-byte java's `VMActuator.validate` gate.
    #[test]
    fn strict_mode_rejects_negative_or_over_max_fee_limit() {
        assert_eq!(
            compute_vm_energy_limit(-1, 100, TEST_MAX_FEE_LIMIT, true),
            Err(TxOutcome::InvalidFeeLimit { fee_limit: -1 })
        );
        assert_eq!(
            compute_vm_energy_limit(i64::MIN, 100, TEST_MAX_FEE_LIMIT, true),
            Err(TxOutcome::InvalidFeeLimit { fee_limit: i64::MIN })
        );
        // Over the mainnet ceiling (1e9 sun): rejected before energy derivation.
        let max = 1_000_000_000;
        assert_eq!(compute_vm_energy_limit(max, 100, max, true), Ok(max as u64 / 100));
        assert_eq!(
            compute_vm_energy_limit(max + 1, 100, max, true),
            Err(TxOutcome::InvalidFeeLimit { fee_limit: max + 1 })
        );
    }

    /// Lenient mode (`ExecConfig::unsigned()` / test fixtures): the
    /// fee_limit is ignored entirely and the fallback is returned.
    /// Required so test fixtures built via
    /// `..Default::default()` (so `fee_limit = 0`) keep running.
    #[test]
    fn lenient_mode_always_returns_test_fallback() {
        assert_eq!(compute_vm_energy_limit(0, 100, TEST_MAX_FEE_LIMIT, false), Ok(TEST_FALLBACK_ENERGY_LIMIT));
        assert_eq!(compute_vm_energy_limit(-1, 100, TEST_MAX_FEE_LIMIT, false), Ok(TEST_FALLBACK_ENERGY_LIMIT));
        // Even a real-looking fee_limit is ignored in lenient mode —
        // the helper's job is to keep test fixtures predictable, not
        // to interpolate.
        assert_eq!(compute_vm_energy_limit(1_000_000, 100, TEST_MAX_FEE_LIMIT, false), Ok(TEST_FALLBACK_ENERGY_LIMIT));
    }

    /// Defensive clamp against a misconfigured `energy_fee = 0` (or
    /// negative). Division-by-zero would panic; the helper substitutes
    /// 1 sun/energy so the derived budget is large but finite.
    #[test]
    fn clamps_energy_fee_to_at_least_one() {
        // energy_fee = 0 → treated as 1 → energy_limit = fee_limit
        // (capped by MAX).
        assert_eq!(
            compute_vm_energy_limit(500, 0, TEST_MAX_FEE_LIMIT, true),
            Ok(500)
        );
        assert_eq!(
            compute_vm_energy_limit(500, -42, TEST_MAX_FEE_LIMIT, true),
            Ok(500)
        );
    }

    /// java applies no ceiling to the consensus energy limit —
    /// `VMActuator.java:506-513` caps only the `isConstantCall` branch, with
    /// `CommonParameter.maxEnergyLimitForConstant`. The `fee_limit` upper-bound
    /// gate is the only bound, so a large `fee_limit` derives a large budget
    /// rather than a clamped one. (Uses `TEST_MAX_FEE_LIMIT` so the gate
    /// doesn't reject these first.)
    #[test]
    fn fee_limit_derived_budget_is_uncapped() {
        assert_eq!(
            compute_vm_energy_limit(i64::MAX, 1, TEST_MAX_FEE_LIMIT, true),
            Ok(i64::MAX as u64)
        );
        // Past 1B energy: derived, not clamped.
        let past_old_ceiling = 1_000_000_001i64 * 100;
        assert_eq!(
            compute_vm_energy_limit(past_old_ceiling, 100, TEST_MAX_FEE_LIMIT, true),
            Ok(1_000_000_001)
        );
    }
}

// =============================================================================
// State backends
// =============================================================================

/// The base KV backends that together form one TRON node's state.
/// `execute_block` forks per-tx [`SessionBackend`]s over each of these
/// to give atomic per-tx commit/revert semantics.
#[derive(Clone)]
pub struct StateBackends {
    pub accounts: Arc<dyn KvBackend>,
    pub witnesses: Arc<dyn KvBackend>,
    pub votes: Arc<dyn KvBackend>,
    pub delegation: Arc<dyn KvBackend>,
    pub delegated_resources: Arc<dyn KvBackend>,
    /// Bidirectional `(from, to)` delegation index. `None` in unit-test
    /// setups that don't exercise delegate/undelegate; the production node
    /// always attaches it so the RPC index stays in sync with java-tron.
    pub delegated_resource_account_index: Option<Arc<dyn KvBackend>>,
    pub dyn_props: Arc<dyn KvBackend>,
    pub proposals: Arc<dyn KvBackend>,
    pub name_index: Arc<dyn KvBackend>,
    pub id_index: Arc<dyn KvBackend>,
    pub asset_v1: Arc<dyn KvBackend>,
    pub asset_v2: Arc<dyn KvBackend>,
    pub contracts: Arc<dyn KvBackend>,
    pub abi: Arc<dyn KvBackend>,
    pub exchange_v1: Arc<dyn KvBackend>,
    pub exchange_v2: Arc<dyn KvBackend>,
    pub market_orders: Arc<dyn KvBackend>,
    pub market_account: Arc<dyn KvBackend>,
    pub nullifiers: Arc<dyn KvBackend>,
    /// Optional shielded-transfer incremental Merkle tree store.
    /// When `None`, anchor checks and commitment appends are skipped.
    pub merkle_trees: Option<Arc<dyn KvBackend>>,
    /// EVM-side stores. Only consulted on `CreateSmartContract` /
    /// `TriggerSmartContract`. Optional because not
    /// every caller (e.g. unit tests of non-VM contracts) wants to
    /// stand up the full EVM state.
    pub code: Option<Arc<dyn KvBackend>>,
    pub storage_row: Option<Arc<dyn KvBackend>>,
    pub contract_state: Option<Arc<dyn KvBackend>>,
    pub block_index: Option<Arc<dyn KvBackend>>,
    /// Which transactions the chain has: a block that repeats one is refused. Never
    /// written by an execution. `None` where nobody follows the chain (a simulation,
    /// a state of the past, unit tests).
    pub chain: Option<tron_chainbase::ChainTransactions>,
    /// Witness-schedule store (active witness list + shuffled order).
    /// Read at block-execution time to know which witness was scheduled
    /// for each slot — needed by `total_missed` attribution. Optional
    /// because unit tests of single-contract paths don't need it; in
    /// production it's always attached.
    pub witness_schedule: Option<Arc<dyn KvBackend>>,
    /// `reward-vi` store — READ-ONLY pass-through (block execution never
    /// writes it; java-tron's `RewardViCalService` computes it once,
    /// merkle-pinned). Consulted by reward settlement / queries for
    /// voters whose reward window predates the new reward algorithm
    /// (`ALLOW_OLD_REWARD_OPT`). Not session-wrapped, not undo-logged,
    /// not checkpointed — there is nothing to roll back.
    pub reward_vi: Option<Arc<dyn KvBackend>>,
    /// `account-asset` store: per-account TRC-10 balance rows. Block
    /// execution only READS it (through `tron_chainbase::import_all_asset`);
    /// rows are written at block commit, when account writes are converted
    /// to java-tron's stored form (see [`split_drained_accounts`]). `None`
    /// keeps TRC-10 balances inline in the account row (unit tests, tools).
    pub account_asset: Option<Arc<dyn KvBackend>>,
}

// =============================================================================
// Per-transaction session
// =============================================================================

/// A bundle of session-wrapped backends that all commit/revert
/// together. Constructed once per transaction by the executor.
struct TxSession {
    accounts: Arc<SessionBackend>,
    witnesses: Arc<SessionBackend>,
    votes: Arc<SessionBackend>,
    delegation: Arc<SessionBackend>,
    delegated_resources: Arc<SessionBackend>,
    delegated_resource_account_index: Option<Arc<SessionBackend>>,
    dyn_props: Arc<SessionBackend>,
    proposals: Arc<SessionBackend>,
    name_index: Arc<SessionBackend>,
    id_index: Arc<SessionBackend>,
    asset_v1: Arc<SessionBackend>,
    asset_v2: Arc<SessionBackend>,
    contracts: Arc<SessionBackend>,
    abi: Arc<SessionBackend>,
    exchange_v1: Arc<SessionBackend>,
    exchange_v2: Arc<SessionBackend>,
    market_orders: Arc<SessionBackend>,
    market_account: Arc<SessionBackend>,
    nullifiers: Arc<SessionBackend>,
    merkle_trees: Option<Arc<SessionBackend>>,
    /// EVM-side session-wrapped backends. `None` when the executor was
    /// built without EVM stores; VM-bound contracts then reject.
    code: Option<Arc<SessionBackend>>,
    storage_row: Option<Arc<SessionBackend>>,
    contract_state: Option<Arc<SessionBackend>>,
    block_index: Option<Arc<SessionBackend>>,
    /// READ-ONLY pass-through (never session-wrapped — block execution
    /// never writes the reward-vi store).
    reward_vi: Option<Arc<dyn KvBackend>>,
}

impl TxSession {
    fn fork(base: &StateBackends) -> Self {
        Self {
            accounts: Arc::new(SessionBackend::new(base.accounts.clone())),
            witnesses: Arc::new(SessionBackend::new(base.witnesses.clone())),
            votes: Arc::new(SessionBackend::new(base.votes.clone())),
            delegation: Arc::new(SessionBackend::new(base.delegation.clone())),
            delegated_resources: Arc::new(SessionBackend::new(base.delegated_resources.clone())),
            delegated_resource_account_index: base
                .delegated_resource_account_index
                .as_ref()
                .map(|b| Arc::new(SessionBackend::new(b.clone()))),
            dyn_props: Arc::new(SessionBackend::new(base.dyn_props.clone())),
            proposals: Arc::new(SessionBackend::new(base.proposals.clone())),
            name_index: Arc::new(SessionBackend::new(base.name_index.clone())),
            id_index: Arc::new(SessionBackend::new(base.id_index.clone())),
            asset_v1: Arc::new(SessionBackend::new(base.asset_v1.clone())),
            asset_v2: Arc::new(SessionBackend::new(base.asset_v2.clone())),
            contracts: Arc::new(SessionBackend::new(base.contracts.clone())),
            abi: Arc::new(SessionBackend::new(base.abi.clone())),
            exchange_v1: Arc::new(SessionBackend::new(base.exchange_v1.clone())),
            exchange_v2: Arc::new(SessionBackend::new(base.exchange_v2.clone())),
            market_orders: Arc::new(SessionBackend::new(base.market_orders.clone())),
            market_account: Arc::new(SessionBackend::new(base.market_account.clone())),
            nullifiers: Arc::new(SessionBackend::new(base.nullifiers.clone())),
            merkle_trees: base
                .merkle_trees
                .as_ref()
                .map(|b| Arc::new(SessionBackend::new(b.clone()))),
            code: base
                .code
                .as_ref()
                .map(|b| Arc::new(SessionBackend::new(b.clone()))),
            storage_row: base
                .storage_row
                .as_ref()
                .map(|b| Arc::new(SessionBackend::new(b.clone()))),
            contract_state: base
                .contract_state
                .as_ref()
                .map(|b| Arc::new(SessionBackend::new(b.clone()))),
            block_index: base
                .block_index
                .as_ref()
                .map(|b| Arc::new(SessionBackend::new(b.clone()))),
            reward_vi: base.reward_vi.clone(),
        }
    }

    fn commit(&self) -> Result<(), tron_chainbase::KvError> {
        self.accounts.commit()?;
        self.witnesses.commit()?;
        self.votes.commit()?;
        self.delegation.commit()?;
        self.delegated_resources.commit()?;
        self.dyn_props.commit()?;
        self.proposals.commit()?;
        self.name_index.commit()?;
        self.id_index.commit()?;
        self.asset_v1.commit()?;
        self.asset_v2.commit()?;
        self.contracts.commit()?;
        self.abi.commit()?;
        self.exchange_v1.commit()?;
        self.exchange_v2.commit()?;
        self.market_orders.commit()?;
        self.market_account.commit()?;
        self.nullifiers.commit()?;
        if let Some(s) = &self.delegated_resource_account_index {
            s.commit()?;
        }
        if let Some(s) = &self.merkle_trees {
            s.commit()?;
        }
        if let Some(s) = &self.code {
            s.commit()?;
        }
        if let Some(s) = &self.storage_row {
            s.commit()?;
        }
        if let Some(s) = &self.contract_state {
            s.commit()?;
        }
        if let Some(s) = &self.block_index {
            s.commit()?;
        }
        Ok(())
    }

    fn revert(&self) {
        self.accounts.revert();
        self.witnesses.revert();
        self.votes.revert();
        self.delegation.revert();
        self.delegated_resources.revert();
        self.dyn_props.revert();
        self.proposals.revert();
        self.name_index.revert();
        self.id_index.revert();
        self.asset_v1.revert();
        self.asset_v2.revert();
        self.contracts.revert();
        self.abi.revert();
        self.exchange_v1.revert();
        self.exchange_v2.revert();
        self.market_orders.revert();
        self.market_account.revert();
        self.nullifiers.revert();
        if let Some(s) = &self.delegated_resource_account_index {
            s.revert();
        }
        if let Some(s) = &self.merkle_trees {
            s.revert();
        }
        if let Some(s) = &self.code {
            s.revert();
        }
        if let Some(s) = &self.storage_row {
            s.revert();
        }
        if let Some(s) = &self.contract_state {
            s.revert();
        }
        if let Some(s) = &self.block_index {
            s.revert();
        }
    }

    /// A [`StateBackends`] view over this session's per-store overlays (each
    /// `Arc<SessionBackend>` upcast to `Arc<dyn KvBackend>`). Lets the shared
    /// `execute_one_tx_isolated` core run over the session exactly as the
    /// parallel path runs it over the versioned backend — writes flow into the
    /// session's `pending`, `commit`/`revert` are driven by [`TxIsolation`].
    /// `witness_schedule` is `None` (never mutated per-tx; the session doesn't
    /// wrap it).
    fn view(&self) -> StateBackends {
        let up = |b: &Arc<SessionBackend>| -> Arc<dyn KvBackend> { b.clone() };
        let upo = |b: &Option<Arc<SessionBackend>>| -> Option<Arc<dyn KvBackend>> {
            b.as_ref().map(|x| x.clone() as Arc<dyn KvBackend>)
        };
        StateBackends {
            accounts: up(&self.accounts),
            witnesses: up(&self.witnesses),
            votes: up(&self.votes),
            delegation: up(&self.delegation),
            delegated_resources: up(&self.delegated_resources),
            delegated_resource_account_index: upo(&self.delegated_resource_account_index),
            dyn_props: up(&self.dyn_props),
            proposals: up(&self.proposals),
            name_index: up(&self.name_index),
            id_index: up(&self.id_index),
            asset_v1: up(&self.asset_v1),
            asset_v2: up(&self.asset_v2),
            contracts: up(&self.contracts),
            abi: up(&self.abi),
            exchange_v1: up(&self.exchange_v1),
            exchange_v2: up(&self.exchange_v2),
            market_orders: up(&self.market_orders),
            market_account: up(&self.market_account),
            nullifiers: up(&self.nullifiers),
            merkle_trees: upo(&self.merkle_trees),
            code: upo(&self.code),
            storage_row: upo(&self.storage_row),
            contract_state: upo(&self.contract_state),
            block_index: upo(&self.block_index),
            chain: None,
            witness_schedule: None,
            reward_vi: self.reward_vi.clone(),
            account_asset: None,
        }
    }
}

/// Per-tx write isolation for the shared `execute_one_tx_isolated` core. The
/// serial path commits/reverts a [`TxSession`] (a copy-on-write overlay over the
/// block state); the Block-STM parallel path writes straight into the
/// [`VersionedBackend`] capture, so "commit" is a no-op (the scheduler publishes
/// the capture's write-set afterward) and "revert" discards this tx's buffered
/// writes + accumulator deltas (keeping the read-set, which still drives
/// validation/dependencies). Both produce byte-identical state.
enum TxIsolation<'a> {
    Session(&'a TxSession),
    Capture(&'a tron_chainbase::blockstm::TxCaptureCell),
}

impl TxIsolation<'_> {
    fn revert(&self) {
        match self {
            Self::Session(s) => s.revert(),
            Self::Capture(c) => {
                let mut g = c.borrow_mut();
                g.writes.clear();
                g.deltas.clear();
                // The deferred free-net contribution dies with the write-set:
                // a reverted tx drops its bandwidth charge (the serial session
                // would discard the PUBLIC_NET write too), so it must contribute
                // nothing to the commit-time fold. Mirrors the `writes.clear()`.
                g.public_net_bytes = None;
                // Same for the deferred per-contract energy deltas: a serial outer
                // revert here would undo the ContractState writes too. (A VM-frame
                // revert is already handled upstream — those writes never reach
                // the versioned backend, so nothing was captured.)
                g.contract_energy.clear();
                g.contract_energy_boundary = false;
            }
        }
    }
    fn commit(&self) -> Result<(), tron_chainbase::KvError> {
        match self {
            Self::Session(s) => s.commit(),
            // Writes are already in the capture; the scheduler publishes them.
            Self::Capture(_) => Ok(()),
        }
    }

    /// Record this tx's free-net `bytes` contribution to the chain-global
    /// `PUBLIC_NET_USAGE` for the deferred-sequential fold (parallel/Capture
    /// only). No-op in the serial path, where the bandwidth charge is applied to
    /// the per-tx session normally. Called right after a `BandwidthCharge::Free`,
    /// so it shares the bandwidth write's revert/commit lifecycle exactly.
    fn record_public_net_bytes(&self, bytes: i64) {
        if let Self::Capture(c) = self {
            c.borrow_mut().public_net_bytes = Some(bytes);
        }
    }
}

/// Holder for the typed Store wrappers around a [`TxSession`]'s backends.
/// Existence is just to keep the stores alive for the borrow checker —
/// the [`ActuatorStores`] handed to actuators borrows from here.
struct SessionStoreOwners {
    accounts: AccountStore,
    witnesses: WitnessStore,
    votes: VotesStore,
    delegation: DelegationStore,
    delegated_resources: DelegatedResourceStore,
    delegated_resource_account_index: Option<tron_chainbase::DelegatedResourceAccountIndexStore>,
    dyn_props: DynamicPropertiesStore,
    proposals: ProposalStore,
    name_index: AccountIndexStore,
    id_index: AccountIdIndexStore,
    asset_v1: AssetIssueStore,
    asset_v2: AssetIssueV2Store,
    contracts: ContractStore,
    abi: AbiStore,
    exchange_v1: ExchangeStore,
    exchange_v2: ExchangeV2Store,
    market_orders: MarketOrderStore,
    market_account: MarketAccountStore,
    nullifiers: NullifierStore,
    merkle_trees: Option<IncrementalMerkleTreeStore>,
    reward_vi: Option<tron_chainbase::RewardViStore>,
}

impl SessionStoreOwners {
    /// Build typed actuator stores over a [`StateBackends`] view — either a
    /// serial [`TxSession`]'s overlay (via [`TxSession::view`]) or the Block-STM
    /// versioned backend. Writes land wherever the view's backends route them.
    fn from_state(state: &StateBackends) -> Self {
        Self {
            accounts: AccountStore::new(state.accounts.clone()),
            witnesses: WitnessStore::new(state.witnesses.clone()),
            votes: VotesStore::new(state.votes.clone()),
            delegation: DelegationStore::new(state.delegation.clone()),
            delegated_resources: DelegatedResourceStore::new(state.delegated_resources.clone()),
            delegated_resource_account_index: state
                .delegated_resource_account_index
                .as_ref()
                .map(|b| tron_chainbase::DelegatedResourceAccountIndexStore::new(b.clone())),
            dyn_props: DynamicPropertiesStore::new(state.dyn_props.clone()),
            proposals: ProposalStore::new(state.proposals.clone()),
            name_index: AccountIndexStore::new(state.name_index.clone()),
            id_index: AccountIdIndexStore::new(state.id_index.clone()),
            asset_v1: AssetIssueStore::new(state.asset_v1.clone()),
            asset_v2: AssetIssueV2Store::new(state.asset_v2.clone()),
            contracts: ContractStore::new(state.contracts.clone()),
            abi: AbiStore::new(state.abi.clone()),
            exchange_v1: ExchangeStore::new(state.exchange_v1.clone()),
            exchange_v2: ExchangeV2Store::new(state.exchange_v2.clone()),
            market_orders: MarketOrderStore::new(state.market_orders.clone()),
            market_account: MarketAccountStore::new(state.market_account.clone()),
            nullifiers: NullifierStore::new(state.nullifiers.clone()),
            merkle_trees: state
                .merkle_trees
                .as_ref()
                .map(|b| IncrementalMerkleTreeStore::new(b.clone())),
            reward_vi: state
                .reward_vi
                .as_ref()
                .map(|b| tron_chainbase::RewardViStore::new(b.clone())),
        }
    }

    fn as_actuator_stores(&self) -> ActuatorStores<'_> {
        ActuatorStores {
            accounts: &self.accounts,
            witnesses: &self.witnesses,
            votes: &self.votes,
            delegation: &self.delegation,
            delegated_resources: &self.delegated_resources,
            delegated_resource_account_index: self.delegated_resource_account_index.as_ref(),
            dyn_props: &self.dyn_props,
            proposals: &self.proposals,
            name_index: &self.name_index,
            id_index: &self.id_index,
            asset_v1: &self.asset_v1,
            asset_v2: &self.asset_v2,
            contracts: &self.contracts,
            abi: &self.abi,
            exchange_v1: &self.exchange_v1,
            exchange_v2: &self.exchange_v2,
            market_orders: &self.market_orders,
            market_account: &self.market_account,
            nullifiers: &self.nullifiers,
            merkle_trees: self.merkle_trees.as_ref(),
            reward_vi: self.reward_vi.as_ref(),
        }
    }
}

// =============================================================================
// Per-VM-call inner session (nested over TxSession)
// =============================================================================

/// Inner session layer dedicated to VM-frame state mutations. Wraps
/// every backend the TVM (revm + precompiles + TronHost staking + TRC-10
/// inspector) may write to in a second [`SessionBackend`] over the
/// per-tx session. On [`commit`](Self::commit) the buffered writes
/// flow into the per-tx session; on [`revert`](Self::revert) they're
/// discarded.
///
/// Mirrors java-tron's `Program.java` `Deposit` pattern — every VM
/// frame runs against a child deposit committed on success, dropped
/// on revert. Without this layer, a `VmOutcome::Revert` (or `Halt`,
/// `Timeout`) followed by `session.commit()` on the per-tx session
/// would persist contract storage writes / balance changes / freeze /
/// vote / delegate effects that revm's journal said should be undone
/// — a hard consensus break against every other node.
///
/// Backends the VM only READS (`witnesses`, `delegation`, `block_index`,
/// `contracts`) pass through unwrapped — nothing to revert. `dyn_props` IS
/// wrapped here because the staking opcodes write the chain-global
/// TOTAL_*_WEIGHT accumulators through it, and those must roll back on a frame
/// revert (java scopes them to the frame's child repository). The per-tx
/// session's bandwidth + energy charge writes use the OUTER `TxSession`
/// dyn_props handle (a different, unwrapped handle) and so survive regardless
/// of VM-side commit/revert — matching java-tron's "energy is paid even on
/// revert" rule.
struct VmSession {
    accounts: Arc<SessionBackend>,
    code: Arc<SessionBackend>,
    storage_row: Arc<SessionBackend>,
    contract_state: Arc<SessionBackend>,
    votes: Arc<SessionBackend>,
    delegated_resources: Arc<SessionBackend>,
    // DELEGATERESOURCE / UNDELEGATERESOURCE opcode bridges write the
    // bidirectional `DelegatedResourceAccountIndex` rows through this handle
    // (java `DelegateResourceProcessor`/`UnDelegateResourceProcessor`). The
    // store is RPC-only (never read into consensus). Like the delegation
    // record, it uses BOTH rollback mechanisms: the staking journal reverses
    // inner-frame writes (per-frame revert) and this session discards them on
    // a whole-tx revert (committed once on the top-level VM success). `None`
    // in setups that don't attach the index (read-only callers / unit tests).
    delegated_resource_account_index: Option<Arc<SessionBackend>>,
    // Staking opcodes (FREEZEBALANCEV2 / UNFREEZEBALANCEV2 / CANCELALLUNFREEZEV2
    // / suicide) write the chain-global TOTAL_*_WEIGHT accumulators through this
    // handle. java-tron runs those in the contract frame's child repository,
    // committed only when the frame succeeds — so they must be discarded on a
    // frame revert exactly like the account writes.
    dyn_props: Arc<SessionBackend>,
    // The TVM reward-settle path (VOTEWITNESS / WITHDRAWREWARD /
    // UNFREEZEBALANCEV2 / SELFDESTRUCT → `VoteRewardUtil.withdrawReward`) writes
    // the voter's begin-cycle / end-cycle / account-vote rows through this
    // handle. java scopes those to the frame's `RepositoryImpl.delegationCache`,
    // flushed to the parent only on frame `commit()` and discarded on revert —
    // so a WHOLE-tx VM revert must drop them here, exactly like the votes /
    // delegated-resource writes. (The inner-frame-revert variant is covered by
    // the staking journal's `Delegation` reverser, the same dual mechanism the
    // votes / delegated-resource rows use.)
    delegation: Arc<SessionBackend>,
    // A nested CREATE/CREATE2 writes the new contract's `SmartContract` row and
    // its empty ABI row when the VM state is committed, and SELFDESTRUCT
    // deletes them. java keeps both in the frame's repository, so a
    // transaction that fails after the VM finished (the deploy cannot pay for
    // storing its code) leaves neither behind.
    contracts: Arc<SessionBackend>,
    abi: Arc<SessionBackend>,
}

impl VmSession {
    /// Wrap the per-tx session's VM-writeable backends in a fresh
    /// inner session. The four EVM-store handles (`code`, `storage`,
    /// `contract_state`) are required by the caller's gate above —
    /// `execute_vm_tx` rejects with `NotImplemented` if any of them
    /// is missing on the per-tx session.
    fn wrap(
        // Parents are `Arc<dyn KvBackend>` so the VM frame nests over EITHER a
        // serial per-tx `SessionBackend` or a Block-STM `VersionedBackend` — the
        // VM-frame revert semantics (commit on Success, discard on Revert/Halt)
        // are identical either way.
        accounts: Arc<dyn KvBackend>,
        code: Arc<dyn KvBackend>,
        storage_row: Arc<dyn KvBackend>,
        contract_state: Arc<dyn KvBackend>,
        votes: Arc<dyn KvBackend>,
        delegated_resources: Arc<dyn KvBackend>,
        delegated_resource_account_index: Option<Arc<dyn KvBackend>>,
        dyn_props: Arc<dyn KvBackend>,
        delegation: Arc<dyn KvBackend>,
        contracts: Arc<dyn KvBackend>,
        abi: Arc<dyn KvBackend>,
    ) -> Self {
        Self {
            accounts: Arc::new(SessionBackend::new(accounts)),
            code: Arc::new(SessionBackend::new(code)),
            storage_row: Arc::new(SessionBackend::new(storage_row)),
            contract_state: Arc::new(SessionBackend::new(contract_state)),
            votes: Arc::new(SessionBackend::new(votes)),
            delegated_resources: Arc::new(SessionBackend::new(delegated_resources)),
            delegated_resource_account_index: delegated_resource_account_index
                .map(|b| Arc::new(SessionBackend::new(b))),
            dyn_props: Arc::new(SessionBackend::new(dyn_props)),
            delegation: Arc::new(SessionBackend::new(delegation)),
            contracts: Arc::new(SessionBackend::new(contracts)),
            abi: Arc::new(SessionBackend::new(abi)),
        }
    }

    /// Flush every wrapped backend's pending writes into the per-tx
    /// session. Called once per VM frame on `VmOutcome::Success`.
    fn commit(&self) -> Result<(), tron_chainbase::KvError> {
        self.accounts.commit()?;
        self.code.commit()?;
        self.storage_row.commit()?;
        self.contract_state.commit()?;
        self.votes.commit()?;
        self.delegated_resources.commit()?;
        if let Some(s) = &self.delegated_resource_account_index {
            s.commit()?;
        }
        self.dyn_props.commit()?;
        self.delegation.commit()?;
        self.contracts.commit()?;
        self.abi.commit()?;
        Ok(())
    }

    /// Discard every wrapped backend's pending writes. Called once per
    /// VM frame on `VmOutcome::Revert` / `Halt` / `Timeout` /
    /// `CallTokenIgnored` / `PreflightError`. The per-tx session is
    /// untouched.
    fn revert(&self) {
        self.accounts.revert();
        self.code.revert();
        self.storage_row.revert();
        self.contract_state.revert();
        self.votes.revert();
        self.delegated_resources.revert();
        if let Some(s) = &self.delegated_resource_account_index {
            s.revert();
        }
        self.dyn_props.revert();
        self.delegation.revert();
        self.contracts.revert();
        self.abi.revert();
    }
}

// =============================================================================
// Per-tx outcome + report
// =============================================================================

#[derive(Debug, Clone, PartialEq)]
pub enum TxOutcome {
    Success,
    MissingRawData,
    NoContract,
    MissingParameter,
    UnknownContractType(i32),
    Invalid(ActuatorError),
    ExecutionFailed(ActuatorError),
    /// `raw_data.expiration` was already in the past at the moment this
    /// block was applied. The mempool catches this at submit time
    /// against wall-clock — but a peer-pushed block bypasses the
    /// mempool, so the executor enforces against the block's timestamp.
    /// Matches java-tron's `TransactionUtil.validateTransactionExpiration`
    /// rejection at block-apply.
    Expired {
        expiration_ms: i64,
        block_timestamp_ms: i64,
    },
    /// VM-bound contract tx had `raw_data.fee_limit <= 0` while the
    /// executor's `require_fee_limit` gate was on. java-tron's
    /// `validateFeeLimit` rejects these at validation; we enforce at
    /// block-apply so the VM's energy budget is always derived from
    /// the caller's stated `fee_limit`, never a hardcoded fallback.
    InvalidFeeLimit { fee_limit: i64 },
    /// The transaction exceeds `Constant.TRANSACTION_MAX_BYTE_SIZE`
    /// (500 KiB). java-tron's `Manager.validateCommon` rejects these with
    /// `TooBigTransactionException` (lines 814-828): either the serialized
    /// size with cleared `ret` plus `2 * MAX_RESULT_SIZE_IN_TX` (128) headroom,
    /// or the raw tx data length, exceeds the limit. Enforced at block-apply
    /// for the same reason as the expiration check — a peer-pushed block
    /// bypasses the mempool's pre-acceptance validation.
    TooBig { size_bytes: i64, max_size: i64 },
    /// The block says that the call ran out of time, and java would not have come to
    /// look at the clock: it computes `computed`.
    NotOutOfTime { computed: tron_proto::transaction::result::ContractResult },
}

impl TxOutcome {
    pub fn is_success(&self) -> bool {
        matches!(self, TxOutcome::Success)
    }
}

/// Per-transaction resource receipt, mirroring java-tron's
/// `protocol.ResourceReceipt` semantics. Captured at execution time —
/// the bandwidth charge fills the net side, `pay_energy_bill`'s
/// returned split fills the energy side — identically on the serial
/// and Block-STM paths (both run `execute_one_tx_isolated`).
///
/// The flat multi-sign / memo fees ride here as well — java-tron keeps
/// them as transient `ReceiptCapsule` members that never enter the
/// proto `ResourceReceipt`, and the stored `TransactionInfo.fee` sums
/// them in (`TransactionUtil.buildTransactionInfoInstance`):
/// `fee = ret.fee + energy_fee + net_fee + multi_sign_fee + memo_fee`.
/// The actuator side (`ret.fee`) lives on [`TxResult::actuator_fee`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxReceipt {
    /// Energy covered by the caller's frozen quota.
    pub energy_usage: i64,
    /// Energy paid in TRX (sun).
    pub energy_fee: i64,
    /// Energy covered by the contract origin's quota (the
    /// `consume_user_resource_percent` split).
    pub origin_energy_usage: i64,
    /// Total energy the VM consumed.
    pub energy_usage_total: i64,
    /// Bandwidth bytes covered by quotas (frozen / free / asset-issuer).
    pub net_usage: i64,
    /// Bandwidth paid in TRX (sun).
    pub net_fee: i64,
    /// `protocol.Transaction.Result.contractResult` value: DEFAULT(0)
    /// for non-VM contracts (java-tron leaves it unset there),
    /// SUCCESS/REVERT/OUT_OF_ENERGY/OUT_OF_TIME/UNKNOWN for VM txs.
    pub result: i32,
    /// Dynamic-energy penalty included in `energy_usage_total`
    /// (java-tron `ProgramResult.energyPenaltyTotal` →
    /// `ResourceReceipt.energy_penalty_total`). `0` when the tx touched
    /// no penalized contract.
    pub energy_penalty_total: i64,
    /// Flat fee for a transaction carrying more than one signature
    /// (java-tron `Manager.consumeMultiSignFee` →
    /// `ReceiptCapsule.multiSignFee`, transient — never in the proto
    /// `ResourceReceipt`, but summed into `TransactionInfo.fee`).
    pub multi_sign_fee: i64,
    /// Flat fee for a non-empty memo (`raw_data.data`) — java-tron
    /// `Manager.consumeMemoFee` → `ReceiptCapsule.memoFee`, transient.
    pub memo_fee: i64,
}

#[derive(Debug, Clone)]
pub struct TxResult {
    pub tx_id: [u8; 32],
    pub contract_type: Option<ContractType>,
    pub outcome: TxOutcome,
    /// Per-frame CALL / CREATE traces recorded by the TVM inspector,
    /// in execution order. Empty for non-VM contracts. Each entry is
    /// already wire-encoded (`tron_proto::InternalTransaction`) with
    /// `hash` pointing at the parent transaction id and `rejected`
    /// reflecting both this frame's outcome and any ancestor revert.
    pub internal_transactions: Vec<tron_proto::InternalTransaction>,
    /// Successful LOG opcode emissions from the VM, in emission order.
    /// Only populated when `outcome == TxOutcome::Success`; reverted /
    /// halted txs surface no logs (java-tron behavior — logsfilter
    /// only fires for committed contract executions).
    pub vm_logs: Vec<tron_tvm::execute::VmLog>,
    /// Resource receipt — see [`TxReceipt`].
    pub receipt: TxReceipt,
    /// The VM's return data: the return value of a success (of a deployment
    /// the code its constructor returned), the payload of a REVERT, the code of
    /// a deployment that could not be kept. Empty for all else.
    pub vm_return_data: Vec<u8>,
    /// java's `runtimeError`: why the contract's run failed. Empty for all else.
    pub runtime_error: String,
    /// TRX burned by the actuator itself (java-tron's
    /// `ProgramResult.ret.fee`): account-creation fee in system
    /// contracts, asset-issue fee, witness-create fee, exchange-create
    /// fee, permission-update fee, … Summed into the stored
    /// `TransactionInfo.fee` alongside the receipt fees.
    pub actuator_fee: i64,
    /// The non-fee `ret`-derived fields (`unfreezeAmount`, `assetIssueID`,
    /// `exchangeId`, …) a non-VM actuator records in its
    /// `TransactionResultCapsule`. `TransactionUtil.buildTransactionInfoInstance`
    /// copies these straight onto the stored `TransactionInfo`; the index
    /// hook does the same from here. Empty for VM txs (the VM path fills the
    /// proto fields directly) and for rejected/failed txs.
    pub ret_extras: tron_actuator::TransactionRetExtras,
}

impl TxResult {
    /// All-empty scaffold for struct-update syntax at the many
    /// early-reject construction sites (`TxResult { tx_id, outcome,
    /// ..TxResult::empty() }`) — rejected txs charge nothing, so every
    /// auxiliary field is its default.
    fn empty() -> Self {
        Self {
            tx_id: [0u8; 32],
            contract_type: None,
            outcome: TxOutcome::MissingRawData,
            internal_transactions: Vec::new(),
            vm_logs: Vec::new(),
            receipt: TxReceipt::default(),
            vm_return_data: Vec::new(),
            runtime_error: String::new(),
            actuator_fee: 0,
            ret_extras: tron_actuator::TransactionRetExtras::default(),
        }
    }
}

/// SR-list rotation observed during block apply. Populated only when
/// the block crossed a maintenance boundary and a real rotation ran
/// (i.e. not on block 1, which skips `doMaintenance` per java-tron).
/// Callers — primarily the sync driver — feed this into the in-memory
/// [`tron_consensus::SrEpochSnapshot`] so the PBFT runtime can accept
/// cross-rotation votes signed by the pre-rotation SR set.
#[derive(Debug, Clone)]
pub struct MaintenanceRotation {
    /// Active list **before** this block's rotation overwrote
    /// `WitnessScheduleStore`. Becomes the snapshot's `before`.
    pub prev_active: Vec<tron_crypto::address::Address>,
    /// Active list installed by this block's rotation. Becomes the
    /// snapshot's `current`.
    pub new_active: Vec<tron_crypto::address::Address>,
    /// `NEXT_MAINTENANCE_TIME` value AT the moment of rotation —
    /// before this block bumped it. PBFT messages with `epoch <=`
    /// this value validate against the `before` list; messages with
    /// strictly greater epoch validate against `current`. Mirrors
    /// java-tron's `MaintenanceManager.beforeMaintenanceTime`.
    pub before_maintenance_time_ms: i64,
}

/// One committed key mutation from a block's write-set, captured at
/// the block-session drain when [`ExecConfig::capture_state_deltas`]
/// is on. `before` is the value prior to the block (the undo
/// pre-image), `after` the committed post-image (`None` = deleted).
/// Exactly one entry per `(store, key)` — the session overlay
/// collapses intra-block rewrites to the final value, which is
/// precisely the per-height version the historical-state archive
/// stores. Byte-identical on the serial and parallel execution paths
/// (the deferred-fold keys land in the drain as ordinary puts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedDelta {
    pub store: tron_chainbase::UndoStoreId,
    pub key: Vec<u8>,
    pub before: Option<Vec<u8>>,
    pub after: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct BlockExecutionReport {
    pub block_id: BlockId,
    pub tx_results: Vec<TxResult>,
    /// Set when this block crossed a maintenance boundary AND ran
    /// `doMaintenance` (i.e. `block_num != 1`). Callers apply it to
    /// the shared [`tron_consensus::SrEpochSnapshot`] so PBFT
    /// validates cross-rotation votes the way java-tron does. `None`
    /// for ordinary blocks.
    pub maintenance: Option<MaintenanceRotation>,
    /// The block's committed write-set, present iff
    /// [`ExecConfig::capture_state_deltas`] was on AND the block ran
    /// the undo (BlockSession) commit path. Sorted by `(store, key)`
    /// for deterministic consumption.
    pub state_deltas: Option<Vec<CapturedDelta>>,
}

impl BlockExecutionReport {
    pub fn successes(&self) -> usize {
        self.tx_results.iter().filter(|r| r.outcome.is_success()).count()
    }
    pub fn failures(&self) -> usize {
        self.tx_results.len() - self.successes()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BlockExecError {
    #[error("block structural validation failed: {0}")]
    Structural(#[from] BlockValidateError),
    #[error("block has no header / raw_data")]
    NoHeader,
    /// java 4.8.3 `Manager.validateTransactionSignatureLengths`: a signature shorter
    /// than 65 bytes, or under `ALLOW_STRICT_ECDSA_VALIDATION` longer than 68.
    #[error("transaction signature size is {0}")]
    TransactionSignatureLength(usize),
    /// java throws for such a transaction, and the block with it does not come in.
    #[error("tx {tx_id} may not be in the block: {reason}")]
    NotIncludable { tx_id: String, reason: String },
    /// The call fails or ends before java looks at the clock, on every machine
    /// (`TransactionTrace.check`: "Different resultCode").
    #[error("tx {tx_id} did not run out of time as the block says: the result is {computed}")]
    NotOutOfTime { tx_id: String, computed: &'static str },
    /// The network has it, or it would not be in a block: this build is behind.
    #[error("tx {tx_id} needs a rule this build does not know: {rule}")]
    UnknownRule { tx_id: String, rule: String },
    #[error("{SWAP_REFUSED}")]
    SwapRefused,
    #[error(
        "The result count {results} of this transaction {tx_id} is greater than its contract count {contracts}"
    )]
    TooManyResults { tx_id: String, results: usize, contracts: usize },
    /// java `Manager.validateDup`.
    #[error("Dup transaction {tx_id}")]
    Repeated { tx_id: String },
    #[error(
        "account_state_root mismatch at block {block_num}: expected {expected}, computed {computed}"
    )]
    StateRootMismatch {
        block_num: i64,
        expected: String,
        computed: String,
    },
    #[error(
        "contractRet mismatch at block {block_num} tx {tx_id}: \
         block says {expected}, we computed {computed}"
    )]
    ContractRetMismatch {
        block_num: i64,
        tx_id: String,
        expected: String,
        computed: String,
    },
    #[error("cross-store checkpoint flush failed: {0}")]
    Checkpoint(#[from] tron_chainbase::CheckpointError),
    #[error("store error: {0}")]
    Store(#[from] tron_chainbase::StoreError),
    #[error("kv backend error: {0}")]
    Kv(#[from] tron_chainbase::KvError),
    #[error("block needs store '{0}' but it isn't attached on this node")]
    OptionalStoreNotAttached(&'static str),
}

impl BlockExecError {
    /// Whether the stores may hold a part of a block, all of which its manifest has.
    pub fn is_unfinished(&self) -> bool {
        matches!(self, Self::Checkpoint(tron_chainbase::CheckpointError::Unfinished(_)))
    }

    /// Whether the block breaks a rule, so that it is refused and another one is waited for.
    /// No difference between what it says of its results and what this node computes, but
    /// for an `OUT_OF_TIME` where no clock is looked at.
    pub fn is_refusal(&self) -> bool {
        matches!(
            self,
            Self::Structural(_)
                | Self::TransactionSignatureLength(_)
                | Self::SwapRefused
                | Self::TooManyResults { .. }
                | Self::Repeated { .. }
                | Self::NotIncludable { .. }
                | Self::NotOutOfTime { .. }
        )
    }
}

// =============================================================================
// Entry point
// =============================================================================

/// Execute `block` against `state`. Each transaction runs inside its own
/// [`TxSession`]; failures **do not leak** to subsequent transactions.
///
/// Uses [`ExecConfig::default`] — i.e. java-tron defaults (no internal-
/// tx recording). For test or operator setups that want traces, call
/// [`execute_block_with_config`].
pub fn execute_block(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(state, block, expected_parent, None, None, &ExecConfig::default(), None)
}

/// As [`execute_block`], but with an explicit `ExecConfig`. The config
/// flows through to `execute_vm_tx`, where it gates per-frame trace
/// materialisation onto `TxResult::internal_transactions`.
pub fn execute_block_with_config(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    config: &ExecConfig,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(state, block, expected_parent, None, None, config, None)
}

/// As [`execute_block_with_config`], additionally carrying each tx's
/// ORIGINAL wire facts ([`TxWireInfo`], captured from the raw block
/// bytes at ingest) so tx ids, signature-recovery preimages and
/// bandwidth sizes match java even for txs whose wire form a prost
/// round-trip would normalize.
pub fn execute_block_with_config_and_wire(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(state, block, expected_parent, None, None, config, original_wire)
}

/// Execute `block` and persist a complete undo log to `undo_store`
/// keyed by the block's number. The log captures every (store, key,
/// before_image) needed by [`rollback_block`] to reverse this block's
/// state mutations during a reorg.
///
/// On the happy path this is exactly [`execute_block`] plus a single
/// write to the undo store. Performance overhead: one extra `get` per
/// key written during the block (to capture pre-images). Block-time
/// overhead is small relative to the EVM work.
pub fn execute_block_with_undo(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: &tron_chainbase::BlockUndoStore,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(
        state,
        block,
        expected_parent,
        Some(undo_store),
        None,
        &ExecConfig::default(),
        None,
    )
}

/// As [`execute_block_with_undo`], but with an explicit `ExecConfig`.
pub fn execute_block_with_undo_and_config(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: &tron_chainbase::BlockUndoStore,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(
        state,
        block,
        expected_parent,
        Some(undo_store),
        None,
        config,
        original_wire,
    )
}

/// Like [`execute_block_with_undo`] but additionally wires the cross-
/// store atomic-flush primitive ([`tron_chainbase::CheckPointV2`]) so
/// every per-store write a block makes lands behind one durable
/// manifest. On crash mid-flush, the next startup replays the
/// manifest and restores cross-store consistency.
///
/// This is the production-runtime path. Tests that only care about
/// per-store atomicity (or that don't want a temp checkpoint dir on
/// disk) can keep using [`execute_block_with_undo`].
pub fn execute_block_with_undo_and_checkpoint(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: &tron_chainbase::BlockUndoStore,
    checkpoint: &tron_chainbase::CheckPointV2,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(
        state,
        block,
        expected_parent,
        Some(undo_store),
        Some(checkpoint),
        &ExecConfig::default(),
        None,
    )
}

/// [`execute_block_with_undo_and_checkpoint`] with an explicit
/// `ExecConfig`.
pub fn execute_block_with_undo_checkpoint_and_config(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: &tron_chainbase::BlockUndoStore,
    checkpoint: &tron_chainbase::CheckPointV2,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_inner(
        state,
        block,
        expected_parent,
        Some(undo_store),
        Some(checkpoint),
        config,
        original_wire,
    )
}

/// Decisive apply-phase profiler, env-gated by `APPLY_TIMING` (set to anything
/// but `0`/empty). When catch-up sync is apply-bound, this answers the one
/// question that picks the optimization: is the per-block cost *transaction
/// execution* (the only thing Block-STM parallelism cuts) or *commit I/O* the
/// block-session flush + per-block checkpoint-manifest fsync + undo-log write,
/// none of which parallelism touches? Accumulates the three phases and prints
/// one averaged line every `SAMPLE` blocks via `eprintln!` (matching
/// `BLOCKSTM_DEBUG` — the executor has no `tracing` dep). The single active
/// syncer drives this, so the relaxed atomics never really contend.
mod apply_timing {
    use std::sync::atomic::{AtomicU64, Ordering};

    static EXEC_US: AtomicU64 = AtomicU64::new(0);
    static COMMIT_US: AtomicU64 = AtomicU64::new(0);
    static UNDO_US: AtomicU64 = AtomicU64::new(0);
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

    /// `exec` = `execute_block_logic` (tx execution, parallel or serial).
    /// `commit` = block-session flush + checkpoint manifest write/fsync.
    /// `undo` = undo-log `put`.
    pub fn record(exec_us: u64, commit_us: u64, undo_us: u64) {
        EXEC_US.fetch_add(exec_us, Ordering::Relaxed);
        COMMIT_US.fetch_add(commit_us, Ordering::Relaxed);
        UNDO_US.fetch_add(undo_us, Ordering::Relaxed);
        let n = N.fetch_add(1, Ordering::Relaxed) + 1;
        if n % SAMPLE == 0 {
            let e = EXEC_US.swap(0, Ordering::Relaxed) as f64 / n as f64 / 1000.0;
            let c = COMMIT_US.swap(0, Ordering::Relaxed) as f64 / n as f64 / 1000.0;
            let u = UNDO_US.swap(0, Ordering::Relaxed) as f64 / n as f64 / 1000.0;
            N.store(0, Ordering::Relaxed);
            eprintln!(
                "[apply] /{n} blk: exec_avg={e:.1}ms  commit_avg={c:.1}ms  \
                 undo_avg={u:.2}ms  (exec+commit+undo={:.1}ms/blk → {:.0} blk/s)",
                e + c + u,
                1000.0 / (e + c + u).max(0.001),
            );
        }
    }
}

/// Optional durable recorder for a block's final write-set. Called after
/// successful execution/drain and BEFORE the cross-store commit. An error
/// rejects the block without publishing any consensus-store mutations.
pub trait BlockCommitObserver: Send + Sync {
    fn prepare(
        &self,
        block: &Block,
        report: &BlockExecutionReport,
        undo: &tron_chainbase::BlockUndoRecord,
    ) -> Result<(), String>;
}

/// Execute with the ordinary checkpoint/undo contract and a pre-commit
/// recorder. Keeps the recorder scoped to this caller (never a global hook,
/// RPC simulation, or another in-process node). The observer always receives
/// complete, sorted deltas, even when archive capture is otherwise disabled.
pub fn execute_block_with_observer(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: &tron_chainbase::BlockUndoStore,
    checkpoint: &tron_chainbase::CheckPointV2,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
    observer: &dyn BlockCommitObserver,
) -> Result<BlockExecutionReport, BlockExecError> {
    let session = BlockSession::wrap(state);
    let mut report = session.execute(block, expected_parent, config, original_wire)?;
    let drained = drain_block_session(session, state, true)
        .map_err(|e| BlockExecError::Checkpoint(tron_chainbase::CheckpointError::Io(e.to_string())))?;
    report.state_deltas = drained.deltas;
    let mut record = drained.record;
    record.entries.sort_by(|a,b| (a.store as u8, &a.key).cmp(&(b.store as u8, &b.key)));
    observer.prepare(block, &report, &record)
        .map_err(|e| BlockExecError::Checkpoint(tron_chainbase::CheckpointError::Io(
            format!("block recorder refused commit: {e}"),
        )))?;
    let height = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref())
        .map(|r| r.number).unwrap_or(0);
    undo_store.changing(|| {
        commit_with_record(height, &drained.stores, &record, undo_store, checkpoint, state, config.defer_store_fsync)
    })?;
    Ok(report)
}

/// Writes down what a block did, once it has been executed and before its state is
/// committed. The state deltas are in the report, if they are captured. An error rejects
/// the block, and nothing of it is committed.
pub type RecordBlock<'a> = &'a (dyn Fn(&BlockExecutionReport) -> Result<(), String> + Sync);

fn not_recorded(reason: String) -> BlockExecError {
    BlockExecError::Checkpoint(tron_chainbase::CheckpointError::Io(format!("block not recorded: {reason}")))
}

/// Execute with whichever of the undo log and the checkpoint there is, and with a
/// recorder. Nothing is written before the recorder has agreed.
#[allow(clippy::too_many_arguments)]
pub fn execute_block_recorded(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: Option<&tron_chainbase::BlockUndoStore>,
    checkpoint: Option<&tron_chainbase::CheckPointV2>,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
    record: RecordBlock<'_>,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_with(state, block, expected_parent, undo_store, checkpoint, config, original_wire, Some(record))
}

fn execute_block_inner(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: Option<&tron_chainbase::BlockUndoStore>,
    checkpoint: Option<&tron_chainbase::CheckPointV2>,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_with(state, block, expected_parent, undo_store, checkpoint, config, original_wire, None)
}

#[allow(clippy::too_many_arguments)]
fn execute_block_with(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    undo_store: Option<&tron_chainbase::BlockUndoStore>,
    checkpoint: Option<&tron_chainbase::CheckPointV2>,
    config: &ExecConfig,
    original_wire: Option<&[TxWireInfo]>,
    record: Option<RecordBlock<'_>>,
) -> Result<BlockExecutionReport, BlockExecError> {
    let record = |report: &BlockExecutionReport| record.map_or(Ok(()), |record| record(report)).map_err(not_recorded);
    // Undo path: wrap every base backend in a top-level SessionBackend
    // ("block session"). The per-tx sessions inside execute_one_tx
    // become nested overlays — when they commit, writes flow to the
    // block session's overlay, not directly to base. At the end of
    // execute_block_logic we capture the undo log + commit the block
    // session to base.
    //
    // Two commit paths:
    //   * With a CheckPointV2 attached — writes go through a manifest
    //     for cross-store atomicity (the production path).
    //   * Without — each store's session commits independently via
    //     its own write_batch; per-store atomicity only (tests + the
    //     pre-checkpoint code path).
    if let Some(undo_store) = undo_store {
        let timing = apply_timing::enabled();
        let block_session = BlockSession::wrap(state);
        let t_exec = timing.then(std::time::Instant::now);
        let mut report = block_session.execute(block, expected_parent, config, original_wire)?;
        let exec_us = t_exec.map(|t| t.elapsed().as_micros() as u64).unwrap_or(0);
        let drained = drain_block_session(block_session, state, config.capture_state_deltas)?;
        report.state_deltas = drained.deltas;
        record(&report)?;
        let block_num = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .map(|r| r.number)
            .unwrap_or(0);
        undo_store.changing(|| -> Result<_, BlockExecError> {
            let Some(checkpoint) = checkpoint else {
                for (_, store, ops) in &drained.stores {
                    store.write_batch(ops)?;
                }
                return Ok(undo_store.put(block_num, &drained.record)?);
            };
            let took = commit_with_record(
                block_num,
                &drained.stores,
                &drained.record,
                undo_store,
                checkpoint,
                state,
                config.defer_store_fsync,
            )?;
            if timing {
                apply_timing::record(exec_us, took.commit_us, took.undo_us);
            }
            Ok(())
        })?;
        return Ok(report);
    }
    // Nobody can take the block back then. So all the more nothing of one that is refused, be it by its
    // last transaction, may be in the stores.
    let block_session = BlockSession::wrap(state);
    let mut report = block_session.execute(block, expected_parent, config, original_wire)?;
    let drained = drain_block_session(block_session, state, config.capture_state_deltas)?;
    report.state_deltas = drained.deltas;
    record(&report)?;
    for (_, store, ops) in &drained.stores {
        store.write_batch(ops)?;
    }
    Ok(report)
}

/// Block-level session: wraps every base backend on a [`StateBackends`]
/// in a [`SessionBackend`]. Per-tx sessions inside the executor nest
/// over this block-level session so they commit to the block overlay
/// rather than directly to base. At the end of block execution,
/// [`drain_block_session`] takes the writes and the undo log out of it.
struct BlockSession {
    accounts: Arc<SessionBackend>,
    witnesses: Arc<SessionBackend>,
    votes: Arc<SessionBackend>,
    delegation: Arc<SessionBackend>,
    delegated_resources: Arc<SessionBackend>,
    delegated_resource_account_index: Option<Arc<SessionBackend>>,
    dyn_props: Arc<SessionBackend>,
    proposals: Arc<SessionBackend>,
    name_index: Arc<SessionBackend>,
    id_index: Arc<SessionBackend>,
    asset_v1: Arc<SessionBackend>,
    asset_v2: Arc<SessionBackend>,
    contracts: Arc<SessionBackend>,
    abi: Arc<SessionBackend>,
    exchange_v1: Arc<SessionBackend>,
    exchange_v2: Arc<SessionBackend>,
    market_orders: Arc<SessionBackend>,
    market_account: Arc<SessionBackend>,
    nullifiers: Arc<SessionBackend>,
    merkle_trees: Option<Arc<SessionBackend>>,
    code: Option<Arc<SessionBackend>>,
    storage_row: Option<Arc<SessionBackend>>,
    contract_state: Option<Arc<SessionBackend>>,
    block_index: Option<Arc<SessionBackend>>,
    chain: Option<tron_chainbase::ChainTransactions>,
    witness_schedule: Option<Arc<SessionBackend>>,
    /// READ-ONLY pass-through — see `StateBackends::reward_vi`.
    reward_vi: Option<Arc<dyn tron_chainbase::KvBackend>>,
    /// `account-asset` rows as of just before this block (pass-through,
    /// never written during execution) — see `StateBackends::account_asset`.
    account_asset: Option<Arc<dyn tron_chainbase::KvBackend>>,
    /// The first read of the stores that failed.
    failed: Arc<std::sync::OnceLock<String>>,
}

/// An error if a read of the stores has failed, see [`SessionBackend::watched`].
fn all_was_read(failed: &std::sync::OnceLock<String>) -> Result<(), tron_chainbase::KvError> {
    match failed.get() {
        Some(e) => Err(tron_chainbase::KvError::Backend(format!("a read failed: {e}"))),
        None => Ok(()),
    }
}

impl BlockSession {
    fn wrap(state: &StateBackends) -> Self {
        let failed = Arc::new(std::sync::OnceLock::new());
        let session = |store: &Arc<dyn tron_chainbase::KvBackend>| {
            Arc::new(SessionBackend::watched(store.clone(), failed.clone()))
        };
        let read_only = |store: &Arc<dyn tron_chainbase::KvBackend>| session(store) as Arc<dyn tron_chainbase::KvBackend>;
        Self {
            accounts: session(&state.accounts),
            witnesses: session(&state.witnesses),
            votes: session(&state.votes),
            delegation: session(&state.delegation),
            delegated_resources: session(&state.delegated_resources),
            delegated_resource_account_index: state
                .delegated_resource_account_index
                .as_ref()
                .map(&session),
            dyn_props: session(&state.dyn_props),
            proposals: session(&state.proposals),
            name_index: session(&state.name_index),
            id_index: session(&state.id_index),
            asset_v1: session(&state.asset_v1),
            asset_v2: session(&state.asset_v2),
            contracts: session(&state.contracts),
            abi: session(&state.abi),
            exchange_v1: session(&state.exchange_v1),
            exchange_v2: session(&state.exchange_v2),
            market_orders: session(&state.market_orders),
            market_account: session(&state.market_account),
            nullifiers: session(&state.nullifiers),
            merkle_trees: state
                .merkle_trees
                .as_ref()
                .map(&session),
            code: state.code.as_ref().map(&session),
            storage_row: state
                .storage_row
                .as_ref()
                .map(&session),
            contract_state: state
                .contract_state
                .as_ref()
                .map(&session),
            chain: state.chain.clone(),
            block_index: state
                .block_index
                .as_ref()
                .map(&session),
            witness_schedule: state
                .witness_schedule
                .as_ref()
                .map(&session),
            reward_vi: state.reward_vi.as_ref().map(read_only),
            account_asset: state.account_asset.as_ref().map(read_only),
            failed: failed.clone(),
        }
    }

    /// Execute `block` over this session. A read of the stores that failed is told before
    /// anything else: what was made of it is not the block's result, and nothing of it may
    /// be committed. [`drain_block_session_over`] asks once more, for it reads as well.
    fn execute(
        &self,
        block: &Block,
        expected_parent: Option<BlockId>,
        config: &ExecConfig,
        original_wire: Option<&[TxWireInfo]>,
    ) -> Result<BlockExecutionReport, BlockExecError> {
        let done = execute_block_logic(&self.as_state_backends(), block, expected_parent, config, original_wire);
        all_was_read(&self.failed)?;
        done
    }

    /// Produce a [`StateBackends`] whose backends are the session
    /// overlays from this `BlockSession`. The executor calls into this
    /// for the duration of one block.
    fn as_state_backends(&self) -> StateBackends {
        StateBackends {
            accounts: self.accounts.clone(),
            witnesses: self.witnesses.clone(),
            votes: self.votes.clone(),
            delegation: self.delegation.clone(),
            delegated_resources: self.delegated_resources.clone(),
            delegated_resource_account_index: self
                .delegated_resource_account_index
                .clone()
                .map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            dyn_props: self.dyn_props.clone(),
            proposals: self.proposals.clone(),
            name_index: self.name_index.clone(),
            id_index: self.id_index.clone(),
            asset_v1: self.asset_v1.clone(),
            asset_v2: self.asset_v2.clone(),
            contracts: self.contracts.clone(),
            abi: self.abi.clone(),
            exchange_v1: self.exchange_v1.clone(),
            exchange_v2: self.exchange_v2.clone(),
            market_orders: self.market_orders.clone(),
            market_account: self.market_account.clone(),
            nullifiers: self.nullifiers.clone(),
            merkle_trees: self.merkle_trees.clone().map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            code: self.code.clone().map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            storage_row: self.storage_row.clone().map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            contract_state: self
                .contract_state
                .clone()
                .map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            block_index: self.block_index.clone().map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            chain: self.chain.clone(),
            witness_schedule: self
                .witness_schedule
                .clone()
                .map(|s| s as Arc<dyn tron_chainbase::KvBackend>),
            reward_vi: self.reward_vi.clone(),
            account_asset: self.account_asset.clone(),
        }
    }
}

/// One block's fully-drained write-set, ready to commit: per-store
/// batches paired with the base backend they flush to, plus the undo
/// record (pre-images) and optional captured deltas built from the
/// same drain pass.
pub(crate) struct DrainedBlock {
    /// `(store, base_backend, ops)` for every store the block wrote,
    /// in `StoreId` variant order (replay determinism). Stores with
    /// no writes are omitted.
    pub(crate) stores: Vec<(
        tron_chainbase::UndoStoreId,
        Arc<dyn tron_chainbase::KvBackend>,
        Vec<tron_chainbase::WriteOp>,
    )>,
    pub(crate) record: tron_chainbase::BlockUndoRecord,
    pub(crate) deltas: Option<Vec<CapturedDelta>>,
    /// The account writes exactly as execution left them (TRC-10 balances
    /// still inline), when they differ from the stored-form batch in
    /// `stores`. The pipelined applier parks THESE in its read overlay: an
    /// inline balance always wins over an `account-asset` row, so the next
    /// block reads correct balances while this block's rows are still on
    /// their way to disk.
    pub(crate) accounts_as_executed: Option<Vec<tron_chainbase::WriteOp>>,
}

/// The `account-asset` row view to split account writes against, when the
/// conversion applies: the store is attached and `ALLOW_ASSET_OPTIMIZATION`
/// is on (java-tron `SnapshotRoot.needOptAsset`).
fn asset_split_rows(
    dyn_props: &Arc<tron_chainbase::SessionBackend>,
    account_asset: &Option<Arc<dyn tron_chainbase::KvBackend>>,
) -> Option<Arc<dyn tron_chainbase::KvBackend>> {
    let rows = account_asset.as_ref()?;
    let dp = tron_chainbase::DynamicPropertiesStore::new(
        dyn_props.clone() as Arc<dyn tron_chainbase::KvBackend>
    );
    (dp.get_long(b"ALLOW_ASSET_OPTIMIZATION") == Some(1)).then(|| rows.clone())
}

/// Convert one block's drained account writes to java-tron's stored form
/// (`SnapshotRoot.processAccount`): each written account loses its inline
/// TRC-10 maps and gains `asset_optimized`, and the balances become
/// `account-asset` row writes. `ops` and `undo` are parallel (same key
/// order); `rows` is the `account-asset` view as of just before the block.
///
/// Returns the row writes with their pre-images, parallel and key-sorted,
/// ready to be recorded as [`UndoStoreId::AccountAsset`] — so a rollback or
/// a replica restores the rows together with the account.
///
/// [`UndoStoreId::AccountAsset`]: tron_chainbase::UndoStoreId::AccountAsset
pub(crate) fn split_drained_accounts(
    ops: &mut [tron_chainbase::WriteOp],
    undo: &[(Vec<u8>, Option<Vec<u8>>)],
    rows: &dyn tron_chainbase::KvBackend,
) -> Result<
    (Vec<tron_chainbase::WriteOp>, Vec<(Vec<u8>, Option<Vec<u8>>)>),
    tron_chainbase::KvError,
> {
    use tron_chainbase::WriteOp;
    let store_err = |e: tron_chainbase::StoreError| {
        tron_chainbase::KvError::Backend(format!("account-asset split: {e}"))
    };
    let mut asset_ops: std::collections::BTreeMap<Vec<u8>, WriteOp> =
        std::collections::BTreeMap::new();
    for (op, (_, before)) in ops.iter_mut().zip(undo.iter()) {
        let produced = match op {
            WriteOp::Put(key, value) if !value.is_empty() => {
                match tron_chainbase::split_account_assets(key, value, before.is_some(), rows)
                    .map_err(store_err)?
                {
                    Some(split) => {
                        *value = split.account;
                        split.asset_ops
                    }
                    None => Vec::new(),
                }
            }
            WriteOp::Put(key, _) | WriteOp::Delete(key) => {
                tron_chainbase::deleted_account_asset_ops(key, rows).map_err(store_err)?
            }
        };
        for row in produced {
            let key = match &row {
                WriteOp::Put(k, _) | WriteOp::Delete(k) => k.clone(),
            };
            asset_ops.insert(key, row);
        }
    }
    let asset_ops: Vec<WriteOp> = asset_ops.into_values().collect();
    let keys: Vec<&[u8]> = asset_ops
        .iter()
        .map(|op| match op {
            WriteOp::Put(k, _) | WriteOp::Delete(k) => k.as_slice(),
        })
        .collect();
    let before = rows.multi_get(&keys)?;
    if before.len() != keys.len() {
        return Err(tron_chainbase::KvError::Backend(
            "account-asset undo multi_get result count differs".into(),
        ));
    }
    drop(keys);
    // An account is written back with every balance it was loaded with, and
    // a block usually moves one of them. Rows that already hold the value
    // are not written again: on mainnet they were 85% of this store's
    // writes (and of its undo entries and replica deltas).
    let mut kept_ops = Vec::with_capacity(asset_ops.len());
    let mut asset_undo = Vec::with_capacity(asset_ops.len());
    for (op, before) in asset_ops.into_iter().zip(before) {
        let unchanged = match (&op, &before) {
            (WriteOp::Put(_, value), Some(stored)) => value == stored,
            (WriteOp::Delete(_), None) => true,
            _ => false,
        };
        if unchanged {
            continue;
        }
        let key = match &op {
            WriteOp::Put(k, _) | WriteOp::Delete(k) => k.clone(),
        };
        asset_undo.push((key, before));
        kept_ops.push(op);
    }
    Ok((kept_ops, asset_undo))
}

/// Drain every per-store session of `session`, capturing pre-images
/// for undo. The pre-image reads go through each session's PARENT
/// (whatever the session was wrapped over — base stores on the
/// classic path, the pending overlay on the pipelined path), so they
/// capture the true pre-block state in both. `targets` supplies the
/// BASE backend each batch will later flush to via [`commit_drained`].
pub(crate) fn drain_block_session(
    session: BlockSession,
    targets: &StateBackends,
    capture_deltas: bool,
) -> Result<DrainedBlock, tron_chainbase::KvError> {
    drain_block_session_over(session, targets, capture_deltas, None)
}

/// [`drain_block_session`] for a session whose account parent may still
/// show the PREVIOUS block's accounts as executed (the pipelined applier's
/// read overlay). `committed_accounts` holds that block's account rows in
/// the form they are being written to disk, so the pre-images recorded for
/// undo are what the base store will actually contain.
pub(crate) fn drain_block_session_over(
    session: BlockSession,
    targets: &StateBackends,
    capture_deltas: bool,
    committed_accounts: Option<&tron_chainbase::PendingOverlay>,
) -> Result<DrainedBlock, tron_chainbase::KvError> {
    use tron_chainbase::{KvBackend, UndoStoreId as Id, WriteOp};

    let mut record = tron_chainbase::BlockUndoRecord::new();
    let mut deltas: Option<Vec<CapturedDelta>> = capture_deltas.then(Vec::new);
    let mut stores: Vec<(Id, Arc<dyn KvBackend>, Vec<WriteOp>)> = Vec::new();
    let failed = session.failed.clone();
    // Read before the dyn-props session is drained below.
    let split_rows = match &targets.account_asset {
        Some(_) => asset_split_rows(&session.dyn_props, &session.account_asset),
        None => None,
    };
    let mut accounts_as_executed: Option<Vec<WriteOp>> = None;
    let mut account_assets: Option<(Vec<WriteOp>, Vec<(Vec<u8>, Option<Vec<u8>>)>)> = None;
    let mut take = |id: Id,
                    session: Arc<tron_chainbase::SessionBackend>,
                    base: Arc<dyn KvBackend>|
     -> Result<(), tron_chainbase::KvError> {
        let (mut ops, mut undo) = session.drain_pending_with_undo()?;
        if ops.is_empty() {
            return Ok(());
        }
        if id == Id::Accounts {
            if let Some(committed) = committed_accounts {
                for (key, before) in undo.iter_mut() {
                    if let Some(stored) = committed.pending_get(key) {
                        *before = stored;
                    }
                }
            }
            if let Some(rows) = &split_rows {
                let as_executed = ops.clone();
                account_assets = Some(split_drained_accounts(&mut ops, &undo, rows.as_ref())?);
                accounts_as_executed = Some(as_executed);
            }
        }
        // Capture before `undo` is consumed for the record — ops and
        // undo are parallel (same drain loop, same key order).
        if let Some(deltas) = deltas.as_mut() {
            for (op, (_, before)) in ops.iter().zip(undo.iter()) {
                let (key, after) = match op {
                    WriteOp::Put(k, v) => (k.clone(), Some(v.clone())),
                    WriteOp::Delete(k) => (k.clone(), None),
                };
                deltas.push(CapturedDelta { store: id, key, before: before.clone(), after });
            }
        }
        for (key, before) in undo {
            record.push(tron_chainbase::UndoEntry { store: id, key, before });
        }
        stores.push((id, base, ops));
        Ok(())
    };
    take(Id::Accounts, session.accounts, targets.accounts.clone())?;
    take(Id::Witnesses, session.witnesses, targets.witnesses.clone())?;
    take(Id::Votes, session.votes, targets.votes.clone())?;
    take(Id::Delegation, session.delegation, targets.delegation.clone())?;
    take(Id::DelegatedResources, session.delegated_resources, targets.delegated_resources.clone())?;
    take(Id::DynProps, session.dyn_props, targets.dyn_props.clone())?;
    take(Id::Proposals, session.proposals, targets.proposals.clone())?;
    take(Id::NameIndex, session.name_index, targets.name_index.clone())?;
    take(Id::IdIndex, session.id_index, targets.id_index.clone())?;
    take(Id::AssetV1, session.asset_v1, targets.asset_v1.clone())?;
    take(Id::AssetV2, session.asset_v2, targets.asset_v2.clone())?;
    take(Id::Contracts, session.contracts, targets.contracts.clone())?;
    take(Id::Abi, session.abi, targets.abi.clone())?;
    take(Id::ExchangeV1, session.exchange_v1, targets.exchange_v1.clone())?;
    take(Id::ExchangeV2, session.exchange_v2, targets.exchange_v2.clone())?;
    take(Id::MarketOrders, session.market_orders, targets.market_orders.clone())?;
    take(Id::MarketAccount, session.market_account, targets.market_account.clone())?;
    take(Id::Nullifiers, session.nullifiers, targets.nullifiers.clone())?;
    if let (Some(s), Some(b)) = (
        session.delegated_resource_account_index,
        targets.delegated_resource_account_index.clone(),
    ) {
        take(Id::DelegatedResourceAccountIndex, s, b)?;
    }
    if let (Some(s), Some(b)) = (session.merkle_trees, targets.merkle_trees.clone()) {
        take(Id::MerkleTrees, s, b)?;
    }
    if let (Some(s), Some(b)) = (session.code, targets.code.clone()) {
        take(Id::Code, s, b)?;
    }
    if let (Some(s), Some(b)) = (session.storage_row, targets.storage_row.clone()) {
        take(Id::StorageRow, s, b)?;
    }
    if let (Some(s), Some(b)) = (session.contract_state, targets.contract_state.clone()) {
        take(Id::ContractState, s, b)?;
    }
    if let (Some(s), Some(b)) = (session.block_index, targets.block_index.clone()) {
        take(Id::BlockIndex, s, b)?;
    }
    if let (Some(s), Some(b)) = (session.witness_schedule, targets.witness_schedule.clone()) {
        take(Id::WitnessSchedule, s, b)?;
    }
    drop(take);
    if let (Some((ops, undo)), Some(base)) = (account_assets, targets.account_asset.clone()) {
        if !ops.is_empty() {
            if let Some(deltas) = deltas.as_mut() {
                for (op, (_, before)) in ops.iter().zip(undo.iter()) {
                    let (key, after) = match op {
                        WriteOp::Put(k, v) => (k.clone(), Some(v.clone())),
                        WriteOp::Delete(k) => (k.clone(), None),
                    };
                    deltas.push(CapturedDelta {
                        store: Id::AccountAsset,
                        key,
                        before: before.clone(),
                        after,
                    });
                }
            }
            for (key, before) in undo {
                record.push(tron_chainbase::UndoEntry { store: Id::AccountAsset, key, before });
            }
            stores.push((Id::AccountAsset, base, ops));
        }
    }
    if let Some(d) = deltas.as_mut() {
        d.sort_by(|a, b| (a.store as u8, &a.key).cmp(&(b.store as u8, &b.key)));
    }
    all_was_read(&failed)?;
    Ok(DrainedBlock { stores, record, deltas, accounts_as_executed })
}

/// How long the two writes of [`commit_with_record`] took.
pub(crate) struct Took {
    pub(crate) undo_us: u64,
    pub(crate) commit_us: u64,
}

/// Commit a block together with its undo record, whichever way it is applied.
///
/// The record goes first: refused, it leaves the state as it was, and a commit that only
/// the next start completes has it. The record of a block that did not come after all is
/// above the last block, and the next block there writes over it.
pub(crate) fn commit_with_record(
    block_num: i64,
    stores: &[(
        tron_chainbase::UndoStoreId,
        Arc<dyn tron_chainbase::KvBackend>,
        Vec<tron_chainbase::WriteOp>,
    )],
    record: &tron_chainbase::BlockUndoRecord,
    undo_store: &tron_chainbase::BlockUndoStore,
    checkpoint: &tron_chainbase::CheckPointV2,
    state: &StateBackends,
    defer_store_fsync: bool,
) -> Result<Took, BlockExecError> {
    let began = std::time::Instant::now();
    undo_store.put(block_num, record)?;
    let undo_us = began.elapsed().as_micros() as u64;
    commit_drained(stores, checkpoint, state, defer_store_fsync).map_err(BlockExecError::Checkpoint)?;
    Ok(Took { undo_us, commit_us: began.elapsed().as_micros() as u64 - undo_us })
}

/// Flush a drained block's per-store batches under one cross-store
/// atomicity boundary: the [`CheckPointV2`] manifest.
///
/// Mirrors java-tron's `SnapshotManager.flush`:
///   2. Build a flat manifest of every `(db_name, key, value)`.
///   3. Atomically write the manifest (tmp + rename + fsync).
///   4. Apply each per-store `write_batch` against the base
///      backend (skipping the session overlay — already drained).
///   5. Delete the checkpoint.
///
/// If the process crashes between (3) and (4) — or between (4)
/// and (5) — the next startup runs `replay_checkpoints` which
/// re-applies the manifest entries and deletes the checkpoint.
/// (3)→(4) is the critical window: the manifest gives us a
/// durable, atomic record of *all* the writes the block intended,
/// so re-applying it restores the cross-store invariant. The
/// (4)→(5) replay is harmless — re-applying writes that already
/// landed produces the same state.
///
/// An error is [`Unfinished`](tron_chainbase::CheckpointError::Unfinished) from (3) on.
pub(crate) fn commit_drained(
    stores: &[(
        tron_chainbase::UndoStoreId,
        Arc<dyn tron_chainbase::KvBackend>,
        Vec<tron_chainbase::WriteOp>,
    )],
    checkpoint: &tron_chainbase::CheckPointV2,
    state: &StateBackends,
    defer_store_fsync: bool,
) -> Result<(), tron_chainbase::CheckpointError> {
    use tron_chainbase::{CheckpointEntry, WriteOp};

    // (2) Build the manifest. Empty block? Skip the manifest
    //     write entirely — there's nothing to make atomic and no
    //     point creating a checkpoint dir we'll immediately delete.
    if stores.is_empty() {
        return Ok(());
    }
    let mut entries: Vec<CheckpointEntry> = Vec::new();
    for (id, _, ops) in stores {
        let db_name = id.db_name();
        for op in ops {
            let (key, value) = match op {
                WriteOp::Put(k, v) => (k.clone(), Some(v.clone())),
                WriteOp::Delete(k) => (k.clone(), None),
            };
            entries.push(CheckpointEntry {
                db_name: db_name.to_string(),
                key,
                value,
            });
        }
    }

    // (3) Atomic commit point — the manifest is now durable.
    //     If we crash anywhere from here on, recovery replays it.
    let checkpoint_id = checkpoint.write(&entries)?;
    flush_drained(stores, checkpoint, checkpoint_id, state, defer_store_fsync)
        .map_err(|e| tron_chainbase::CheckpointError::Unfinished(e.to_string()))
}

/// Steps (4) and (5) of [`commit_drained`].
fn flush_drained(
    stores: &[(
        tron_chainbase::UndoStoreId,
        Arc<dyn tron_chainbase::KvBackend>,
        Vec<tron_chainbase::WriteOp>,
    )],
    checkpoint: &tron_chainbase::CheckPointV2,
    checkpoint_id: tron_chainbase::CheckpointId,
    state: &StateBackends,
    defer_store_fsync: bool,
) -> Result<(), tron_chainbase::CheckpointError> {
    // (4) Per-store flush. Each call goes straight to the base
    //     backend (not the drained session).
    //
    //     Steady state (`defer_store_fsync == false`): use
    //     `write_batch_sync` — RocksDB native WriteBatch with
    //     `WriteOptions { sync: true }`. The fsync is required so
    //     step (5)'s manifest delete is safe: once we return from
    //     write_batch_sync the per-store WAL is on disk, so losing
    //     the manifest no longer means losing the writes.
    //
    //     Catch-up (`defer_store_fsync == true`): use the non-sync
    //     `write_batch`. The writes still go to each store's WAL
    //     (just without the fsync); the manifest written in step (3)
    //     IS fsync'd, so it remains a complete, durable record of
    //     this block's cross-store writes. We therefore RETAIN the
    //     manifest (skip step 5) — on a crash the startup replay
    //     re-applies it idempotently, so nothing is lost. The
    //     expensive per-store fsync is amortized by the barrier below.
    for (_, base, ops) in stores {
        if defer_store_fsync {
            base.write_batch(ops)
                .map_err(|e| tron_chainbase::CheckpointError::Decode(e.to_string()))?;
        } else {
            base.write_batch_sync(ops)
                .map_err(|e| tron_chainbase::CheckpointError::Decode(e.to_string()))?;
        }
    }

    if defer_store_fsync {
        // (5-defer) Retain THIS block's manifest (writes aren't fsync'd
        //     yet). Every DEFER_FSYNC_BARRIER_BLOCKS accumulated
        //     manifests, run the durability barrier: fsync every base
        //     store's WAL FIRST, THEN drop all retained manifests.
        //     Order is critical — fsync before delete — so a crash
        //     mid-barrier (stores durable, manifests still present)
        //     only causes a harmless idempotent replay, never loss.
        if checkpoint.list()?.len() >= DEFER_FSYNC_BARRIER_BLOCKS {
            flush_state_wals_and_clear_checkpoints(state, checkpoint)?;
        }
    } else {
        // (5) Steady state: this block's writes are durable.
        // If we just transitioned out of catch-up, deferred manifests
        // from earlier blocks may still be retained. This block's
        // per-store write_batch_sync only fsync'd the stores IT wrote,
        // so explicitly barrier (fsync ALL stores, then clear) to make
        // those earlier deferred writes durable before dropping their
        // manifests. This block's own goes last, with them: replayed
        // without it, they would put older values over its writes.
        if checkpoint.list()?.len() > 1 {
            flush_state_wals_and_clear_checkpoints(state, checkpoint)?;
        } else {
            checkpoint.delete(checkpoint_id)?;
        }
    }
    Ok(())
}

/// Commit state writes that were not produced by executing a block here —
/// a block's changes received from a trusted partner, or their reversal —
/// through the SAME manifest boundary as an executed block.
///
/// There must be one writer of chain state. Manifests retained by the
/// deferred-fsync path are replayed unconditionally at the next start; a
/// second path writing the base stores directly leaves those older
/// manifests behind, and the replay then puts older values over newer ones
/// (head pointer and accounts of the retained blocks revert, everything
/// else stays new). Going through `commit_drained` in its steady mode
/// writes this change as the newest manifest, makes it durable, and clears
/// every retained manifest after a full barrier — so nothing older can be
/// replayed over it, and a crash at any point replays in order.
pub fn commit_received_state(
    stores: &[(
        tron_chainbase::UndoStoreId,
        Arc<dyn tron_chainbase::KvBackend>,
        Vec<tron_chainbase::WriteOp>,
    )],
    checkpoint: &tron_chainbase::CheckPointV2,
    state: &StateBackends,
) -> Result<(), tron_chainbase::CheckpointError> {
    commit_drained(stores, checkpoint, state, false)?;
    // `commit_drained` returns early for an empty change; retained
    // manifests must not outlive this point either way.
    settle_checkpoints(state, checkpoint)
}

/// [`flush_state_wals_and_clear_checkpoints`], if there are any. The manifest of a block
/// that was taken back would write its rows again at the next recovery.
///
/// Only for manifests of commits that succeeded. The rows of one that failed may be
/// nowhere else.
pub fn settle_checkpoints(
    state: &StateBackends,
    checkpoint: &tron_chainbase::CheckPointV2,
) -> Result<(), tron_chainbase::CheckpointError> {
    if !checkpoint.list()?.is_empty() {
        flush_state_wals_and_clear_checkpoints(state, checkpoint)?;
    }
    Ok(())
}

/// Durability barrier for the deferred-fsync catch-up path: fsync every
/// base store's WAL, THEN delete all retained cross-store manifests.
///
/// The manifests go from the oldest to the newest, so what a failure leaves
/// always ends with the last block's.
///
/// The ordering (fsync-all before delete-any) is the safety invariant: a
/// crash after the fsyncs but before/within the deletes just leaves
/// manifests to be replayed idempotently on restart; we never delete a
/// manifest whose writes aren't yet durable.
pub fn flush_state_wals_and_clear_checkpoints(
    state: &StateBackends,
    checkpoint: &tron_chainbase::CheckPointV2,
) -> Result<(), tron_chainbase::CheckpointError> {
    sync_all_state_wals(state).map_err(|e| tron_chainbase::CheckpointError::Decode(e.to_string()))?;
    for id in checkpoint.list()? {
        // A concurrent reader/pruner could have removed it already; treat
        // NotFound as success.
        match checkpoint.delete(id) {
            Ok(()) | Err(tron_chainbase::CheckpointError::NotFound(_)) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// fsync the WAL of every base backend referenced by `state`. No-op for
/// in-memory backends. Covers every store [`drain_block_session`]
/// can write, so after this returns all deferred (non-sync) writes are
/// durable.
fn sync_all_state_wals(state: &StateBackends) -> Result<(), tron_chainbase::KvError> {
    use tron_chainbase::KvBackend;
    let sync = |b: &Arc<dyn KvBackend>| b.sync_wal();
    sync(&state.accounts)?;
    sync(&state.witnesses)?;
    sync(&state.votes)?;
    sync(&state.delegation)?;
    sync(&state.delegated_resources)?;
    sync(&state.dyn_props)?;
    sync(&state.proposals)?;
    sync(&state.name_index)?;
    sync(&state.id_index)?;
    sync(&state.asset_v1)?;
    sync(&state.asset_v2)?;
    sync(&state.contracts)?;
    sync(&state.abi)?;
    sync(&state.exchange_v1)?;
    sync(&state.exchange_v2)?;
    sync(&state.market_orders)?;
    sync(&state.market_account)?;
    sync(&state.nullifiers)?;
    if let Some(b) = &state.delegated_resource_account_index {
        sync(b)?;
    }
    if let Some(b) = &state.merkle_trees {
        sync(b)?;
    }
    if let Some(b) = &state.code {
        sync(b)?;
    }
    if let Some(b) = &state.storage_row {
        sync(b)?;
    }
    if let Some(b) = &state.contract_state {
        sync(b)?;
    }
    if let Some(b) = &state.block_index {
        sync(b)?;
    }
    if let Some(b) = &state.witness_schedule {
        sync(b)?;
    }
    // Balance rows are written in the same manifests as their account rows.
    if let Some(b) = &state.account_asset {
        sync(b)?;
    }
    Ok(())
}

/// [`tron_chainbase::CheckPointV2::recover`] for one who has the state of a block
/// session alone. The node itself looks a store up among all it has opened.
pub fn replay_pending_checkpoints(
    state: &StateBackends,
    checkpoint: &tron_chainbase::CheckPointV2,
) -> Result<(usize, usize), tron_chainbase::CheckpointError> {
    use tron_chainbase::KvBackend;

    // Build a name → backend lookup. The full set covers every
    // store `drain_block_session` can write.
    let mut by_name: std::collections::HashMap<&'static str, Arc<dyn KvBackend>> =
        std::collections::HashMap::new();
    use tron_chainbase::UndoStoreId as Id;
    by_name.insert(Id::Accounts.db_name(), state.accounts.clone());
    by_name.insert(Id::Witnesses.db_name(), state.witnesses.clone());
    by_name.insert(Id::Votes.db_name(), state.votes.clone());
    by_name.insert(Id::Delegation.db_name(), state.delegation.clone());
    by_name.insert(Id::DelegatedResources.db_name(), state.delegated_resources.clone());
    by_name.insert(Id::DynProps.db_name(), state.dyn_props.clone());
    by_name.insert(Id::Proposals.db_name(), state.proposals.clone());
    by_name.insert(Id::NameIndex.db_name(), state.name_index.clone());
    by_name.insert(Id::IdIndex.db_name(), state.id_index.clone());
    by_name.insert(Id::AssetV1.db_name(), state.asset_v1.clone());
    by_name.insert(Id::AssetV2.db_name(), state.asset_v2.clone());
    by_name.insert(Id::Contracts.db_name(), state.contracts.clone());
    by_name.insert(Id::Abi.db_name(), state.abi.clone());
    by_name.insert(Id::ExchangeV1.db_name(), state.exchange_v1.clone());
    by_name.insert(Id::ExchangeV2.db_name(), state.exchange_v2.clone());
    by_name.insert(Id::MarketOrders.db_name(), state.market_orders.clone());
    by_name.insert(Id::MarketAccount.db_name(), state.market_account.clone());
    if let Some(b) = state.account_asset.clone() {
        by_name.insert(Id::AccountAsset.db_name(), b);
    }
    by_name.insert(Id::Nullifiers.db_name(), state.nullifiers.clone());
    if let Some(b) = state.delegated_resource_account_index.clone() {
        by_name.insert(Id::DelegatedResourceAccountIndex.db_name(), b);
    }
    if let Some(b) = state.merkle_trees.clone() {
        by_name.insert(Id::MerkleTrees.db_name(), b);
    }
    if let Some(b) = state.code.clone() {
        by_name.insert(Id::Code.db_name(), b);
    }
    if let Some(b) = state.storage_row.clone() {
        by_name.insert(Id::StorageRow.db_name(), b);
    }
    if let Some(b) = state.contract_state.clone() {
        by_name.insert(Id::ContractState.db_name(), b);
    }
    if let Some(b) = state.block_index.clone() {
        by_name.insert(Id::BlockIndex.db_name(), b);
    }
    if let Some(b) = state.witness_schedule.clone() {
        by_name.insert(Id::WitnessSchedule.db_name(), b);
    }

    checkpoint.recover(|name| by_name.get(name).cloned())
}

/// The backend of `state` that is the store `store`.
fn store_of(
    state: &StateBackends,
    store: tron_chainbase::UndoStoreId,
) -> Result<&Arc<dyn tron_chainbase::KvBackend>, RollbackError> {
    use tron_chainbase::UndoStoreId as Id;
    Ok(match store {
        Id::Accounts => &state.accounts,
        Id::Witnesses => &state.witnesses,
        Id::Votes => &state.votes,
        Id::Delegation => &state.delegation,
        Id::DelegatedResources => &state.delegated_resources,
        Id::DynProps => &state.dyn_props,
        Id::Proposals => &state.proposals,
        Id::NameIndex => &state.name_index,
        Id::IdIndex => &state.id_index,
        Id::AssetV1 => &state.asset_v1,
        Id::AssetV2 => &state.asset_v2,
        Id::Contracts => &state.contracts,
        Id::Abi => &state.abi,
        Id::ExchangeV1 => &state.exchange_v1,
        Id::ExchangeV2 => &state.exchange_v2,
        Id::MarketOrders => &state.market_orders,
        Id::MarketAccount => &state.market_account,
        Id::AccountAsset => state
            .account_asset
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached("account_asset"))?,
        Id::Nullifiers => &state.nullifiers,
        Id::MerkleTrees => state
            .merkle_trees
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached("merkle_trees"))?,
        Id::Code => state.code.as_ref().ok_or(RollbackError::OptionalStoreNotAttached("code"))?,
        Id::StorageRow => state
            .storage_row
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached("storage_row"))?,
        Id::ContractState => state
            .contract_state
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached("contract_state"))?,
        Id::BlockIndex => state
            .block_index
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached("block_index"))?,
        Id::WitnessSchedule => state
            .witness_schedule
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached("witness_schedule"))?,
        Id::DelegatedResourceAccountIndex => state
            .delegated_resource_account_index
            .as_ref()
            .ok_or(RollbackError::OptionalStoreNotAttached(
                "delegated_resource_account_index",
            ))?,
    })
}

/// Take the last block back as one is applied, by one commit: with `Ok` it is whole and on
/// disk, and no manifest of any block is left. After an error either nothing was changed,
/// or the manifest is kept and the next start completes it.
pub fn rollback_block_with_checkpoint(
    state: &StateBackends,
    block_num: i64,
    undo_store: &tron_chainbase::BlockUndoStore,
    checkpoint: &tron_chainbase::CheckPointV2,
) -> Result<(), RollbackError> {
    use tron_chainbase::{KvBackend, UndoStoreId, WriteOp};
    let record = undo_store
        .get(block_num)
        .map_err(|e| RollbackError::Decode(format!("{e:?}")))?
        .ok_or(RollbackError::MissingUndoRecord(block_num))?;
    let mut stores: Vec<(UndoStoreId, Arc<dyn KvBackend>, Vec<WriteOp>)> = Vec::new();
    for entry in record.entries {
        let op = match entry.before {
            Some(value) => WriteOp::Put(entry.key, value),
            None => WriteOp::Delete(entry.key),
        };
        match stores.iter_mut().find(|(id, ..)| *id == entry.store) {
            Some((.., ops)) => ops.push(op),
            None => stores.push((entry.store, store_of(state, entry.store)?.clone(), vec![op])),
        }
    }
    undo_store.changing(|| commit_received_state(&stores, checkpoint, state))?;
    // One that stays is above the last block now, and the next block there writes over it.
    if undo_store.delete(block_num).is_err() {
        undo_store.not_broken();
    }
    Ok(())
}

/// Replay a previously-captured undo log to restore base-store state
/// to its pre-block contents. The log is read from `undo_store` keyed
/// by `block_num` and then deleted (records aren't useful after
/// successful rollback). Order doesn't matter — each entry is an
/// independent (store, key) point overwrite.
///
/// It knows nothing of checkpoints and is not whole if it is cut short: a node that has
/// checkpoints takes blocks back with [`rollback_block_with_checkpoint`].
///
/// Returns the number of entries replayed. Errors only on a malformed
/// undo record or an unknown store id.
pub fn rollback_block(
    state: &StateBackends,
    block_num: i64,
    undo_store: &tron_chainbase::BlockUndoStore,
) -> Result<usize, RollbackError> {
    let record = undo_store
        .get(block_num)
        .map_err(|e| RollbackError::Decode(format!("{e:?}")))?
        .ok_or(RollbackError::MissingUndoRecord(block_num))?;
    let n = record.entries.len();
    undo_store.changing(|| {
        for entry in &record.entries {
            let backend = store_of(state, entry.store)?;
            match &entry.before {
                Some(v) => backend.put(&entry.key, v)?,
                None => backend.delete(&entry.key)?,
            }
        }
        undo_store.delete(block_num)?;
        Ok(n)
    })
}

/// The block stored as `raw`, proven by these bytes to be the one named `id`, with the transactions its
/// header tells of.
pub fn stored_block(id: &tron_types::BlockId, raw: &[u8]) -> Result<tron_proto::Block, String> {
    let block = tron_types::wire::read_block(raw).map_err(|e| e.to_string())?;
    if tron_types::block_id_from_block(&block).ok().as_ref() != Some(id) {
        return Err("what is stored is another block".into());
    }
    tron_types::verify_tx_trie_root_raw(&block, raw).map_err(|e| format!("its transactions: {e:?}"))?;
    Ok(block)
}

/// Crash repair for "state ahead of the block store".
///
/// The state commit is durable per block, while block bytes written by an
/// older build were not fsynced, so a power loss could leave the head pointer
/// on a block (and a few predecessors) the block store or the canonical index
/// no longer holds. Nothing can sync from there: peers resend those heights
/// and each one fails the parent check against the head. Roll the state back,
/// through the undo records, to the highest height whose block and index entry
/// both survived; normal sync then re-executes the gap.
///
/// It may be cut short at any point, and the next start ends it: the names go first, from
/// the top down, so that the hole stays where it is and none is left above it; then each block
/// is taken back by one commit. The checkpoints that are left must have been written before.
///
/// A hole below a head that kept its own block is repaired the same way.
/// Refuses ([`RollbackError::RepairRefused`]) without touching anything when the block it would go back
/// to is not whole under its id, an undo record in the range is missing, or the lowest of them does not
/// lead to that block. Returns `Some((old_head, new_head))` when it rolled back.
///
/// `keep(new_head, blocks)` is asked before anything is changed, and refuses with an error. `blocks`
/// are those about to be taken back, as the state itself names them; one it does not name is absent.
/// It returns the blocks that are needed later: they lose their names as all others above the new
/// head, but stay stored. The caller has to see to it that they are applied before others are asked for.
pub fn repair_head_ahead_of_blocks(
    state: &StateBackends,
    blocks: &Arc<dyn tron_chainbase::KvBackend>,
    undo_store: &tron_chainbase::BlockUndoStore,
    checkpoint: &tron_chainbase::CheckPointV2,
    keep: impl FnOnce(i64, &std::collections::BTreeMap<i64, tron_types::BlockId>) -> Result<Vec<tron_types::BlockId>, String>,
) -> Result<Option<(i64, i64)>, RollbackError> {
    use tron_chainbase::{dynamic_properties_keys, BlockIndexStore, DynamicPropertiesStore, UndoStoreId};
    const MAX_DEPTH: i64 = 4096;
    let Some(index_backend) = &state.block_index else { return Ok(None) };
    let index = BlockIndexStore::new(index_backend.clone());
    let head_of = || -> Result<(i64, Option<[u8; 32]>), RollbackError> {
        let props = DynamicPropertiesStore::new(state.dyn_props.clone());
        let number = props.try_height(dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER, "the head's number")?;
        Ok((number.unwrap_or(0), props.latest_block_header_hash()?))
    };
    let stored = |num: i64| -> Result<Option<tron_types::BlockId>, RollbackError> {
        match index.get(num) {
            Ok(id) => Ok(blocks.get(id.as_bytes())?.map(|_| id)),
            Err(tron_chainbase::StoreError::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    };
    let (head, head_hash) = head_of()?;
    let Some(head_hash) = head_hash else { return Ok(None) };
    if head <= 0 {
        return Ok(None);
    }
    let undo_of = |num: i64| undo_store.get(num).map_err(|e| RollbackError::Decode(format!("{e:?}")));
    let has_undo = |num: i64| -> Result<bool, RollbackError> { Ok(undo_of(num)?.is_some()) };
    // Only heights this node executed itself (they have undo records) can
    // have lost their block; below that the block store may legitimately be
    // empty (pruned history, a lite snapshot).
    let mut lowest_hole = match stored(head)? {
        Some(id) if *id.as_bytes() == head_hash => None,
        _ => Some(head),
    };
    let mut num = head - 1;
    while num > 0 && head - num < MAX_DEPTH && has_undo(num)? {
        if stored(num)?.is_none() {
            lowest_hole = Some(num);
        }
        num -= 1;
    }
    let Some(lowest_hole) = lowest_hole else { return Ok(None) };
    let target = lowest_hole - 1;
    let Some(stored_target) = stored(target)? else {
        return Err(RollbackError::RepairRefused(format!(
            "block {target} below the lowest missing block {lowest_hole} is not stored either"
        )));
    };
    // Up to here it was enough that something is stored.
    let raw = blocks.get(stored_target.as_bytes())?.unwrap_or_default();
    stored_block(&stored_target, &raw)
        .map_err(|why| RollbackError::RepairRefused(format!("block {target}, to go back to: {why}")))?;
    let mut taken_back = std::collections::BTreeMap::from([(head, tron_types::BlockId::from_raw(head_hash))]);
    for num in target + 1..=head {
        let Some(undo) = undo_of(num)? else {
            return Err(RollbackError::RepairRefused(format!("no undo record for block {num}")));
        };
        // What the head's id was before block `num` is the id of the block below it.
        let mut before = undo.entries.iter().rev().filter(|entry| {
            entry.store == UndoStoreId::DynProps && entry.key == dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH
        });
        let id = before.next().and_then(|entry| <[u8; 32]>::try_from(entry.before.as_deref()?).ok());
        let id = id.map(tron_types::BlockId::from_raw);
        if num - 1 == target && id != Some(stored_target) {
            return Err(RollbackError::RepairRefused(format!(
                "block {num} was applied to {id:?}, and block {target} is stored as {stored_target:?}"
            )));
        }
        if let Some(id) = id.filter(|id| num - 1 > target && id.num() as i64 == num - 1) {
            taken_back.insert(num - 1, id);
        }
    }
    let needed = keep(target, &taken_back).map_err(RollbackError::RepairRefused)?;
    // Blocks that survived above the hole will be ahead of the head and must
    // be fetched and executed again; left in the index they would count as
    // already known and sync would stop right below them. So would those of
    // blocks that were still to come: nobody looks for names above a gap.
    let mut named = Vec::new();
    for num in target + 1.. {
        match index.get(num) {
            Ok(id) => named.push((num, id)),
            Err(tron_chainbase::StoreError::NotFound) if num > head => break,
            Err(tron_chainbase::StoreError::NotFound) => {}
            Err(e) => return Err(e.into()),
        }
    }
    for (num, id) in named.iter().rev() {
        if !needed.contains(id) {
            blocks.delete(id.as_bytes())?;
        }
        index.delete(*num)?;
    }
    blocks.sync_wal()?;
    index_backend.sync_wal()?;
    for num in (target + 1..=head).rev() {
        rollback_block_with_checkpoint(state, num, undo_store, checkpoint)?;
    }
    let (now, now_hash) = head_of()?;
    let expected = stored(target)?.map(|id| *id.as_bytes());
    if now != target || now_hash != expected {
        return Err(RollbackError::Repair(format!(
            "after rollback the head is {now}, expected stored block {target}"
        )));
    }
    Ok(Some((head, target)))
}

#[derive(Debug, thiserror::Error)]
pub enum RollbackError {
    #[error("crash repair failed: {0}")]
    Repair(String),
    #[error("crash repair not possible, state untouched: {0}")]
    RepairRefused(String),
    #[error("no undo record stored for block {0}")]
    MissingUndoRecord(i64),
    #[error("undo record decode failed: {0}")]
    Decode(String),
    #[error("rollback log references store '{0}' but it isn't attached on this node")]
    OptionalStoreNotAttached(&'static str),
    #[error("kv backend error during rollback: {0}")]
    Kv(#[from] tron_chainbase::KvError),
    #[error("not committed: {0}")]
    Checkpoint(#[from] tron_chainbase::CheckpointError),
    #[error("store error during rollback: {0}")]
    Store(#[from] tron_chainbase::StoreError),
}

/// The address whose key must have produced `block`'s signature, per
/// java-tron's `BlockCapsule.validateSignature`.
///
/// When `ALLOW_MULTI_SIGN == 1` (the mainnet default for years) a witness
/// may sign blocks with a delegated **witness-permission** key rather than
/// its account key — cold/hot key separation. In that mode the signature
/// must recover to `witness_permission.keys[0].address`, falling back to
/// the account address when the producer set no witness permission (or its
/// account row is somehow absent). When multi-sign is off, the witness
/// account address itself must have signed.
///
/// The producer is `block.witness_address`; its account is read from
/// current state — i.e. as of the parent block, before this block is
/// applied — exactly as java-tron reads `accountStore` at `pushBlock`.
///
/// Pass the result as the `expected_signer` override to
/// [`verify_witness_signature`]. Passing `None` there instead silently
/// demands the account key and so rejects every delegated-signer block —
/// roughly a quarter of mainnet's blocks.
pub fn expected_block_signer(
    block: &Block,
    state: &StateBackends,
) -> Result<tron_crypto::address::Address, BlockExecError> {
    use tron_crypto::address::Address;

    let raw = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref())
        .ok_or(BlockValidateError::MissingHeader)?;
    if raw.witness_address.len() != 21 {
        return Err(BlockValidateError::WitnessAddressLength(raw.witness_address.len()).into());
    }
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&raw.witness_address);
    let witness_address = Address::from_raw(buf);

    // Multi-sign disabled → the witness account key signs directly.
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    if dp.get_long(b"ALLOW_MULTI_SIGN") != Some(1) {
        return Ok(witness_address);
    }

    // Multi-sign enabled → the witness-permission key signs. Fall back to
    // the account address if no witness permission is set, the key list is
    // empty, the key is malformed, or the account row is absent.
    let accounts = AccountStore::new(state.accounts.clone());
    let signer = accounts
        .get(&witness_address)?
        .and_then(|acct| acct.witness_permission)
        .and_then(|perm| perm.keys.into_iter().next())
        .map(|key| key.address)
        .filter(|addr| addr.len() == 21)
        .map(|addr| {
            let mut b = [0u8; 21];
            b.copy_from_slice(&addr);
            Address::from_raw(b)
        })
        .unwrap_or(witness_address);
    Ok(signer)
}

/// java `BlockCapsule.validateSignature` against current state: the block is
/// signed by the key its producer's witness permission names — with ECDSA,
/// or, on a chain that runs the post-quantum release, with an activated
/// post-quantum scheme instead.
pub fn verify_block_signer(block: &Block, state: &StateBackends) -> Result<(), BlockExecError> {
    let expected = expected_block_signer(block, state)?;
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    let allowed = |scheme| dp.pq_scheme_allowed(scheme);
    let rules = if tron_chainbase::fork::chain_knows_pq() {
        tron_types::PqBlockRules::Known(&allowed)
    } else {
        tron_types::PqBlockRules::Unknown
    };
    tron_types::verify_block_signature(block, &expected, rules)?;
    Ok(())
}

/// Pure executor logic — operates on whatever [`StateBackends`] is
/// handed in. The top-level [`execute_block_inner`] dispatches here
/// either against base backends directly (no undo) or against a
/// [`BlockSession`] overlay (undo path).
/// `SignUtils.isValidLength`: `PER_SIGN_LENGTH..=MAX_PER_SIGN_LENGTH`.
const STRICT_SIGNATURE_LENGTHS: std::ops::RangeInclusive<usize> = 65..=68;

/// The first transaction signature of a length no block may carry, in block order.
fn signature_length_violation(block: &Block, strict: bool) -> Option<usize> {
    let refused = |len: &usize| {
        len < STRICT_SIGNATURE_LENGTHS.start() || (strict && !STRICT_SIGNATURE_LENGTHS.contains(len))
    };
    block.transactions.iter().flat_map(|tx| tx.signature.iter()).map(|sig| sig.len()).find(refused)
}

/// java `Manager.SHIELDED_TRANS_IN_BLOCK_COUNTS`: the shielded transfers one
/// block may carry.
pub const SHIELDED_TRANSFERS_IN_BLOCK: usize = 1;

/// java `Manager.PQ_TRANS_IN_BLOCK_COUNTS`: the transactions with post-quantum
/// signatures a producer puts into one block. No rule of the chain: a block with
/// more is taken.
pub const PQ_TRANSACTIONS_IN_BLOCK: usize = 1_000;

fn first_contract_type(tx: &Transaction) -> Option<i32> {
    Some(tx.raw_data.as_ref()?.contract.first()?.r#type)
}

/// java `Manager.isShieldedTransaction`.
pub fn is_shielded_transfer(tx: &Transaction) -> bool {
    first_contract_type(tx) == Some(ContractType::ShieldedTransferContract as i32)
}

/// java `Manager.isExchangeTransaction`: a swap on an exchange.
pub fn is_swap(tx: &Transaction) -> bool {
    first_contract_type(tx) == Some(ContractType::ExchangeTransactionContract as i32)
}

/// Why a transaction [`is_refused_swap`] names is refused, in java's words.
pub const SWAP_REFUSED: &str = "ExchangeTransactionContract is rejected";

/// A swap before proposal 98 hardened its calculation. The pool and the producer refuse it;
/// a block that carries one is refused only once fork 4.8.0.1 has passed.
pub fn is_refused_swap(dyn_props: &DynamicPropertiesStore, tx: &Transaction) -> bool {
    is_swap(tx) && !dyn_props.allow_harden_exchange_calculation()
}

/// java `Manager.validateCommon`: why a transaction may be in no block after the last one,
/// by its size and its time alone. `None` if it may. Asked of every transaction of a block
/// before the first runs, and by a producer of each it tries.
///
/// The size is that of the whole as java keeps it, its signatures with it. Under
/// `allowConsensusLogicOptimization` also what it takes without results but with room
/// for two of them.
///
/// It has expired by the time of the last block, the parent, or expires more than a day after
/// it, whatever the value: zero and below are past like any other. One that expires at the time
/// of its own block is still good. Under `allowConsensusLogicOptimization` it must also live
/// until the first slot after the parent (`checkExpiration`).
pub(crate) fn out_of_frame(tx: &Transaction, sizes: &TxSizes, frame: &BlockFrame) -> Option<TxOutcome> {
    const TRANSACTION_MAX_BYTE_SIZE: i64 = 500 * 1024;
    const MAXIMUM_TIME_UNTIL_EXPIRATION_MS: i64 = 24 * 60 * 60 * 1_000;
    let with_results = sizes.without_results + 2 * bandwidth::MAX_RESULT_SIZE_IN_TX;
    let size_bytes =
        if frame.next_slot_time.is_some() && with_results > TRANSACTION_MAX_BYTE_SIZE { with_results } else { sizes.whole };
    if size_bytes > TRANSACTION_MAX_BYTE_SIZE {
        return Some(TxOutcome::TooBig { size_bytes, max_size: TRANSACTION_MAX_BYTE_SIZE });
    }
    let expiration_ms = tx.raw_data.as_ref().map_or(0, |raw| raw.expiration);
    let head_time = frame.head_block_time_ms;
    let expired = frame.next_slot_time.is_some_and(|next| expiration_ms < next)
        || expiration_ms <= head_time
        || expiration_ms > head_time.saturating_add(MAXIMUM_TIME_UNTIL_EXPIRATION_MS);
    expired.then_some(TxOutcome::Expired { expiration_ms, block_timestamp_ms: head_time })
}

/// java `Manager.processBlock`'s own look at each transaction before it runs
/// it: one that fails refuses the whole block. What it asks changes only after
/// the last transaction, so all are asked before the first; only that one is in
/// the block twice java finds when it comes to the second.
fn check_block_transactions(
    block: &Block,
    state: &StateBackends,
    frame: &BlockFrame,
    original_wire: Option<&[TxWireInfo]>,
) -> Result<(), BlockExecError> {
    let dyn_props = &DynamicPropertiesStore::new(state.dyn_props.clone());
    let no_swaps = dyn_props.release_passed(tron_chainbase::fork::Release::V4_8_0_1);
    let count_results = dyn_props.allow_consensus_logic_optimization();
    // Of the signed bytes; all zero for a transaction that has none.
    let id = |i: usize, tx: &Transaction| {
        let wire_id = original_wire.and_then(|w| w.get(i)).and_then(|w| w.tx_id);
        wire_id.or_else(|| tron_types::tx_id(tx).ok()).unwrap_or_default()
    };
    let ids: Vec<[u8; 32]> = block.transactions.iter().enumerate().map(|(i, tx)| id(i, tx)).collect();
    for (i, tx) in block.transactions.iter().enumerate() {
        if no_swaps && is_refused_swap(dyn_props, tx) {
            return Err(BlockExecError::SwapRefused);
        }
        let contracts = tx.raw_data.as_ref().map_or(0, |raw| raw.contract.len());
        if count_results && contracts > 0 && tx.ret.len() > contracts {
            return Err(BlockExecError::TooManyResults { tx_id: hex::encode(ids[i]), results: tx.ret.len(), contracts });
        }
        let refused = |reason| Err(BlockExecError::NotIncludable { tx_id: hex::encode(ids[i]), reason });
        if contracts != 1 {
            return refused(format!("it has {contracts} contracts, not 1"));
        }
        let sizes = original_wire.and_then(|w| w.get(i)).map_or_else(|| TxSizes::of_message(tx), |w| w.sizes);
        if let Some(outcome) = out_of_frame(tx, &sizes, frame) {
            return refused(format!("{outcome:?}"));
        }
    }
    let mut own = std::collections::HashSet::new();
    let mut repeated = ids.iter().find(|id| **id != [0; 32] && !own.insert(**id)).copied();
    // Before block 1, and it alone, there is none that could have one. A replay into an empty database
    // has no last block then, and block 1 is named already: the question would be an error.
    let header = block.block_header.as_ref().and_then(|header| header.raw_data.as_ref());
    let first = header.is_some_and(|raw| raw.number == 1);
    if let (None, Some(chain), false) = (repeated, &state.chain, first) {
        repeated = chain.has(dyn_props, &ids)?;
    }
    match repeated {
        Some(tx_id) => Err(BlockExecError::Repeated { tx_id: hex::encode(tx_id) }),
        None => Ok(()),
    }
}

fn execute_block_logic(
    state: &StateBackends,
    block: &Block,
    expected_parent: Option<BlockId>,
    config: &ExecConfig,
    // Per-tx ORIGINAL wire facts (java's getSerializedSize + the wire tx id),
    // in block order, captured at ingest from the raw block bytes. `None` for
    // in-memory callers whose blocks are already prost-canonical.
    original_wire: Option<&[TxWireInfo]>,
) -> Result<BlockExecutionReport, BlockExecError> {
    // === 1. Structural validation (read-only; safe to use base directly) ===
    if let Some(parent) = expected_parent {
        verify_parent_link(block, parent)?;
    }
    if config.verify_tx_trie {
        verify_tx_trie_root(block)?;
    }
    // Witness-signature gate. `config.require_signature` defaults to
    // `true`; the block-production dry-run path (and a few tests that
    // build synthetic unsigned blocks) opt out via `ExecConfig::unsigned`.
    // The underlying `verify_witness_signature` returns
    // `BlockValidateError::MissingSignature` on an empty `witness_signature`
    // — so under strict mode an unsigned block is rejected here, not
    // silently applied.
    if config.require_signature {
        // Authorize against the producer's witness-permission key when
        // `ALLOW_MULTI_SIGN` is on (mainnet), else the account key. Passing
        // `None` would demand the account key unconditionally and reject
        // every delegated cold/hot-key SR. See [`expected_block_signer`].
        verify_block_signer(block, state)?;
    }

    // java 4.8.3: a transaction signature shorter than 65 bytes, and once strict
    // ECDSA validation (proposal 100) is active one longer than 68, refuses the whole
    // block before any signature is verified. The witness signature is deliberately not
    // bounded here: java truncates an over-long one to 65 bytes on network
    // receipt (`BlockCapsule.sanitize`) before its strict length check runs.
    let strict = DynamicPropertiesStore::new(state.dyn_props.clone()).get_long(b"ALLOW_STRICT_ECDSA_VALIDATION")
        == Some(1);
    if let Some(len) = signature_length_violation(block, strict) {
        return Err(BlockExecError::TransactionSignatureLength(len));
    }

    let block_id = block_id_from_block(block).map_err(|_| BlockExecError::NoHeader)?;
    let header = block.block_header.as_ref().ok_or(BlockExecError::NoHeader)?;
    let raw = header.raw_data.as_ref().ok_or(BlockExecError::NoHeader)?;
    let frame = block_frame(state, raw);
    check_block_transactions(block, state, &frame, original_wire)?;

    // === 2. Parallel signer-recovery pre-pass ===
    //
    // ECDSA signer recovery is the dominant per-tx CPU cost on the
    // non-VM path and is a *pure* function of `(raw_data, signature[])` —
    // independent across transactions, reads no chain state, mutates
    // nothing. Recover every tx's signers across cores here, then hand the
    // positionally-indexed results into the strictly-serial per-tx loop
    // below (which still applies state in order). This mirrors java-tron's
    // CountDownLatch signature-verify pool.
    //
    // Correctness: `collect()` preserves order, so `precomputed[i]`
    // corresponds to `block.transactions[i]`; errors are carried as
    // `String` and surfaced by `check_transaction_permission_with_signers`
    // at the exact same validation step (after the structural checks) they
    // would have been raised inline.
    // The recovery preimage is the tx id. Use the WIRE-derived id when the
    // caller captured it from the original block bytes — java verifies
    // against sha256(getRawData().toByteArray()), which keeps unknown
    // raw_data fields a prost re-encode drops; for canonical txs the two
    // ids are byte-identical, so this is a no-op for the common case.
    let precomputed_signers: Vec<Result<Vec<Address>, String>> = block
        .transactions
        .par_iter()
        .enumerate()
        .map(|(i, tx)| {
            let wire_id = original_wire.and_then(|w| w.get(i)).and_then(|w| w.tx_id);
            match wire_id {
                Some(id) => recover_all_signers_with_id(tx, &id),
                None => recover_all_signers(tx),
            }
            .map_err(|e| e.to_string())
        })
        .collect();

    begin_block(state, raw)?;
    let tx_results: Vec<TxResult> = if config.parallel_exec {
        crate::parallel::execute_block_parallel(
            state,
            &block.transactions,
            config,
            &frame,
            &precomputed_signers,
            original_wire,
        )
    } else {
        None
    }
    .unwrap_or_else(|| {
        block
            .transactions
            .iter()
            .enumerate()
            .map(|(i, tx)| {
                execute_one_tx(
                    state,
                    tx,
                    config,
                    &frame,
                    &precomputed_signers[i],
                    original_wire.and_then(|s| s.get(i).copied()),
                )
            })
            .collect()
    });

    block_epilogue(state, block, block_id, tx_results, config)
}

/// What every transaction of one block is executed with, fixed for the
/// whole block: its number and time, its producer as the VM's coinbase,
/// the bandwidth-recovery slot, the parent's time and the first slot after it
/// (the expiration frame), as [`block_frame`] reads them before the first
/// transaction.
#[derive(Clone, Copy, Debug)]
pub(crate) struct BlockFrame {
    pub(crate) number: i64,
    pub(crate) timestamp_ms: i64,
    pub(crate) beneficiary: [u8; 20],
    pub(crate) now_slot: i64,
    pub(crate) head_block_time_ms: i64,
    /// java `supportVM`. A proposal comes into force after the last transaction.
    pub(crate) supports_vm: bool,
    /// The time of the first slot after the parent, if
    /// `allowConsensusLogicOptimization`. The flag changes only in the maintenance
    /// step, the head's time and the maintenance mark with the head: all of them
    /// after the last transaction.
    pub(crate) next_slot_time: Option<i64>,
}

/// The block's own step before its first transaction (the parent's hash
/// into the TIP-2935 history), and the frame its transactions run in.
/// One body for applying a block and for trying candidates for one.
pub(crate) fn block_prologue(
    state: &StateBackends,
    raw: &tron_proto::block_header::Raw,
) -> Result<BlockFrame, BlockExecError> {
    begin_block(state, raw)?;
    Ok(block_frame(state, raw))
}

/// What a block writes before its first transaction.
fn begin_block(state: &StateBackends, raw: &tron_proto::block_header::Raw) -> Result<(), BlockExecError> {
    // TIP-2935: the parent hash lands in `BlockHashHistory` storage before any
    // transaction runs (java `HistoryBlockHashUtil.write` in `processBlock`).
    {
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        match &state.storage_row {
            Some(storage_be) => {
                tron_consensus::history_block_hash::write_parent_hash(
                    &tron_chainbase::StorageRowStore::new(storage_be.clone()),
                    &dp,
                    raw.number,
                    &raw.parent_hash,
                )?;
            }
            None if dp.is_block_hash_history_installed() => {
                return Err(BlockExecError::OptionalStoreNotAttached("storage_row"));
            }
            None => {}
        }
    }

    begin_note_tree(state)?;

    // The energy used in the parent stays readable until here, as in java. A row
    // that says 0 already is not written again.
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    if dp.get_long(b"BLOCK_ENERGY_USAGE") != Some(0) {
        dp.save_block_energy_usage(0);
    }
    Ok(())
}

/// Reads what the transactions of a block are executed with. Nothing of it is changed by
/// [`begin_block`].
fn block_frame(state: &StateBackends, raw: &tron_proto::block_header::Raw) -> BlockFrame {
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    // === 2b. Per-tx atomic loop (serial — state application is ordered) ===
    //
    // `now_slot` (the bandwidth-recovery reference slot) depends only on
    // the genesis timestamp and the parent block's header time — both
    // fixed for this whole block — so compute it once here instead of
    // per-tx inside the bandwidth charge.
    let now_slot = head_slot(&DynamicPropertiesStore::new(state.dyn_props.clone()));
    // Parent block (N-1) raw stored timestamp — java's `getHeadBlockTimeStamp()`,
    // the reference for the per-tx expiration window (`Manager.validateCommon`).
    // The head pointer is still N-1 here: `save_latest_block_header_timestamp(N)`
    // runs only AFTER this tx loop. Read it ONCE at the block level and thread
    // it into every tx exactly like `now_slot`, so the serial and Block-STM
    // paths see byte-identical input. Falls back to the lossy slot-derived value
    // (genesis ts = 0, 3 s slots) only if the key is somehow absent — which on a
    // real chain it never is past genesis.
    let head_block_time_ms = DynamicPropertiesStore::new(state.dyn_props.clone())
        .latest_block_header_timestamp()
        .unwrap_or_else(|| now_slot.saturating_mul(3_000));
    // Block-STM parallel execution when enabled, else the serial loop. The
    // parallel path commits writes to `state` in tx order itself and returns the
    // ordered results; it returns `None` only on the (should-never-happen)
    // non-convergence safety hatch, in which case we fall through to serial. The
    // serial path remains the byte-identical source of truth.
    //
    // The work gate (skip parallel for light blocks) lives in the sync driver
    // via [`block_worth_parallel`], which sets `config.parallel_exec`. Here we
    // simply honor it — so tests that force `parallel_exec = true` always
    // exercise the parallel path regardless of block size.
    // COINBASE (0x41): the block's producing witness in 20-byte EVM form,
    // threaded into every tx's VM block env. The TRON prefix byte is dropped
    // here and reattached by the opcode handler, which pushes the 21-byte form
    // java's `coinBaseAction` exposes; carrying the EVM form keeps the address
    // isomorphic with every other address the VM handles internally.
    let block_beneficiary: [u8; 20] = {
        let w = &raw.witness_address;
        let mut b = [0u8; 20];
        if w.len() >= 20 {
            b.copy_from_slice(&w[w.len() - 20..]);
        }
        b
    };
    BlockFrame {
        number: raw.number,
        timestamp_ms: raw.timestamp,
        beneficiary: block_beneficiary,
        now_slot,
        head_block_time_ms,
        supports_vm: dp.support_vm(),
        next_slot_time: dp.allow_consensus_logic_optimization().then(|| dp.next_block_slot_time()),
    }
}

/// java `MerkleContainer.resetCurrentMerkleTree`: a block's shielded transfers
/// append to the tree the last block left. A chain without one has the tree
/// without notes, a row of no bytes. The proofs of the block may be of that tree,
/// so its row by the root is there before the first transaction.
fn begin_note_tree(state: &StateBackends) -> Result<(), BlockExecError> {
    let Some(trees) = &state.merkle_trees else { return Ok(()) };
    let last = trees.get(LAST_TREE_KEY)?.unwrap_or_default();
    if trees.get(CURRENT_TREE_KEY)?.as_ref() != Some(&last) {
        trees.put(CURRENT_TREE_KEY, &last)?;
    }
    keep_by_root(trees, &last)
}

/// java `MerkleContainer.saveCurrentMerkleTreeAsBestMerkleTree`: the tree after
/// the block is the last one, and known by its root. java writes both rows after
/// every block; where nothing was appended they are there since the block began.
fn save_note_tree(state: &StateBackends) -> Result<(), BlockExecError> {
    let Some(trees) = &state.merkle_trees else { return Ok(()) };
    let current = trees.get(CURRENT_TREE_KEY)?.unwrap_or_default();
    if trees.get(LAST_TREE_KEY)?.as_ref() == Some(&current) {
        return Ok(());
    }
    trees.put(LAST_TREE_KEY, &current)?;
    keep_by_root(trees, &current)
}

/// Puts the row of a tree by its root unless it is there. What is written depends
/// on the state alone, never on what this process has seen before, so every node
/// writes the same in the same block and records the same to undo it.
fn keep_by_root(trees: &Arc<dyn tron_chainbase::KvBackend>, tree: &[u8]) -> Result<(), BlockExecError> {
    static ROOT: RootOfLastTree = RootOfLastTree(std::sync::Mutex::new(None));
    let root = ROOT.of(tree, |tree| {
        let tree = tron_proto::decode_lenient::<tron_proto::IncrementalMerkleTree>(tree)
            .map_err(tron_chainbase::StoreError::from)?;
        Ok(IncrementalMerkleTree::from_proto(&tree).root())
    })?;
    if trees.get(&root)?.as_deref() != Some(tree) {
        trees.put(&root, tree)?;
    }
    Ok(())
}

/// The tree whose root was computed last, and the root. It takes 32 hashes over a
/// curve, and most blocks leave the tree as it is.
struct RootOfLastTree(std::sync::Mutex<Option<(Vec<u8>, [u8; 32])>>);

impl RootOfLastTree {
    fn of(
        &self,
        tree: &[u8],
        compute: impl FnOnce(&[u8]) -> Result<[u8; 32], BlockExecError>,
    ) -> Result<[u8; 32], BlockExecError> {
        let last = || self.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((_, root)) = last().as_ref().filter(|(of, _)| of == tree) {
            return Ok(*root);
        }
        let root = compute(tree)?;
        *last() = Some((tree.to_vec(), root));
        Ok(root)
    }
}

#[cfg(test)]
mod root_of_last_tree_tests {
    use super::*;

    #[test]
    fn the_root_of_a_tree_is_computed_once_until_the_tree_changes() {
        let roots = RootOfLastTree(std::sync::Mutex::new(None));
        let known = |_: &[u8]| -> Result<[u8; 32], BlockExecError> { panic!("computed again") };
        assert!(roots.of(b"one", |_| Err(BlockExecError::NoHeader)).is_err());
        assert_eq!(roots.of(b"one", |_| Ok([1; 32])).unwrap(), [1; 32], "a failure is not kept");
        assert_eq!(roots.of(b"one", known).unwrap(), [1; 32]);
        assert_eq!(roots.of(b"two", |_| Ok([2; 32])).unwrap(), [2; 32]);
        assert_eq!(roots.of(b"two", known).unwrap(), [2; 32]);
        assert_eq!(roots.of(b"one", |_| Ok([1; 32])).unwrap(), [1; 32]);
    }
}

/// Why a block with a transaction that ended so cannot come in: it did not run and was charged
/// nothing. java throws for each of these in `Manager.processTransaction`. `None` if it went
/// through, or is a call that ran and was paid for: how that ended is compared with the block.
fn did_not_go_through(result: &TxResult, is_vm: bool) -> Option<BlockExecError> {
    let ran = is_vm && result.receipt.result != tron_proto::transaction::result::ContractResult::Default as i32;
    let tx_id = || hex::encode(result.tx_id);
    match &result.outcome {
        TxOutcome::Success => None,
        TxOutcome::Invalid(ActuatorError::Storage(e)) | TxOutcome::ExecutionFailed(ActuatorError::Storage(e)) => {
            Some(BlockExecError::Kv(tron_chainbase::KvError::Backend(e.clone())))
        }
        TxOutcome::ExecutionFailed(_) if ran => None,
        TxOutcome::NotOutOfTime { computed } => {
            Some(BlockExecError::NotOutOfTime { tx_id: tx_id(), computed: computed.as_str_name() })
        }
        TxOutcome::UnknownContractType(_) | TxOutcome::Invalid(ActuatorError::NotImplemented(_)) => {
            Some(BlockExecError::UnknownRule { tx_id: tx_id(), rule: format!("{:?}", result.outcome) })
        }
        outcome => Some(BlockExecError::NotIncludable { tx_id: tx_id(), reason: format!("{outcome:?}") }),
    }
}

/// The block's own steps after its last transaction: the contractRet
/// tripwire, the head pointer, adaptive energy, witness counters and
/// rewards, maintenance, the account state root, the fork statistics.
/// One body for applying a block and for trying candidates for one.
pub(crate) fn block_epilogue(
    state: &StateBackends,
    block: &Block,
    block_id: BlockId,
    tx_results: Vec<TxResult>,
    config: &ExecConfig,
) -> Result<BlockExecutionReport, BlockExecError> {
    let raw = block.block_header.as_ref().and_then(|h| h.raw_data.as_ref()).ok_or(BlockExecError::NoHeader)?;
    save_note_tree(state)?;
    // === 2c. contractRet tripwire (silent-divergence guard) ===
    //
    // Compare each VM tx's computed result against the block's stored
    // `ret[0].contractRet`, but only on the consensus-critical axis:
    // did we agree on success vs failure? A SUCCESS tx mutates state; a
    // failed one does not (beyond fees) — so a success/failure disagreement
    // is real divergence (java-tron `TransactionTrace.check`). Another failure
    // code and a call without a result leave the same state, but java refuses
    // the block for them too. A recorded `OUT_OF_TIME` that is left here agrees: such a
    // call was stopped as java stops it, or the block is refused. Always logged;
    // hard-rejects only when `verify_contract_ret` is set.
    {
        use tron_proto::transaction::result::ContractResult;
        const SUCCESS: i32 = ContractResult::Success as i32;
        let ret_name = |x: i32| {
            ContractResult::try_from(x)
                .map(|c| c.as_str_name())
                .unwrap_or("?")
        };
        // Env-gated diagnostic: per-tx fee/energy/net trace over a block window, so
        // SILENT charge divergences (fees/energy our node computes differently
        // from java — which the success/failure contractRet tripwire can't see)
        // can be diffed against java's `gettransactioninfobyblocknum`. Gated by
        // TRON_FEE_TRACE_FROM / TRON_FEE_TRACE_TO (block numbers); off by default.
        let fee_trace = std::env::var("TRON_FEE_TRACE_FROM")
            .ok()
            .and_then(|f| f.parse::<i64>().ok())
            .zip(
                std::env::var("TRON_FEE_TRACE_TO")
                    .ok()
                    .and_then(|t| t.parse::<i64>().ok()),
            )
            .map(|(from, to)| raw.number >= from && raw.number <= to)
            .unwrap_or(false);
        // Env-gated diagnostic: per-block balance/frozen snapshot for ONE target
        // account (TRON_BAL_TRACE_ADDR=<42-char 41-hex>). State is committed in
        // tx order before this point, so `state.accounts` holds the post-block
        // value. Lets a balance-drift root invisible to the fee/contractRet
        // tripwires be diffed per-block against java's oracle acct dump.
        if let Ok(hex) = std::env::var("TRON_BAL_TRACE_ADDR") {
            let bytes: Vec<u8> = (0..hex.len() / 2)
                .filter_map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok())
                .collect();
            if bytes.len() == 21 {
                let mut b = [0u8; 21];
                b.copy_from_slice(&bytes);
                let acct_store = AccountStore::new(state.accounts.clone());
                if let Ok(Some(a)) = acct_store.get(&Address::from_raw(b)) {
                    let fz_bw: i64 = a.frozen_v2.iter().filter(|f| f.r#type == 0).map(|f| f.amount).sum();
                    let fz_en: i64 = a.frozen_v2.iter().filter(|f| f.r#type == 1).map(|f| f.amount).sum();
                    let ar = a.account_resource.as_ref();
                    eprintln!(
                        "BAL_TRACE blk={} balance={} frozenV2_bw={} frozenV2_energy={} energy_usage={} net_usage={} deleg_energy={} acq_deleg_energy={} net_window_size={} latest_consume_time={} net_window_optimized={}",
                        raw.number,
                        a.balance,
                        fz_bw,
                        fz_en,
                        ar.map(|r| r.energy_usage).unwrap_or(0),
                        a.net_usage,
                        ar.map(|r| r.delegated_frozen_v2_balance_for_energy).unwrap_or(0),
                        ar.map(|r| r.acquired_delegated_frozen_v2_balance_for_energy).unwrap_or(0),
                        a.net_window_size,
                        a.latest_consume_time,
                        a.net_window_optimized,
                    );
                }
            }
        }
        // Env-gated diagnostic: per-block chain-wide resource-weight totals
        // (TRON_TNW_TRACE=1). Diffs the TOTAL_*_WEIGHT accumulators against
        // java's per-block totals to localize a weight-accounting drift.
        if std::env::var("TRON_TNW_TRACE").is_ok() {
            let dp = tron_chainbase::DynamicPropertiesStore::new(state.dyn_props.clone());
            eprintln!(
                "TNW blk={} tnw={} tew={} ttpw={}",
                raw.number,
                dp.total_net_weight(),
                dp.total_energy_weight(),
                dp.total_tron_power_weight(),
            );
        }
        // Env-gated diagnostic: per-block delegation reward-cycle snapshot for ONE
        // voter (TRON_REWARD_TRACE_ADDR=<42-char 41-hex>). Tracks begin_cycle /
        // end_cycle against the chain's current_cycle to catch a begin_cycle that
        // advances out of step with java — an early/skipped reward settlement that
        // empties later reward windows (invisible to the fee/contractRet tripwires).
        if let Ok(hex) = std::env::var("TRON_REWARD_TRACE_ADDR") {
            let bytes: Vec<u8> = (0..hex.len() / 2)
                .filter_map(|i| u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).ok())
                .collect();
            if bytes.len() == 21 {
                let mut b = [0u8; 21];
                b.copy_from_slice(&bytes);
                let addr = Address::from_raw(b);
                let deleg = DelegationStore::new(state.delegation.clone());
                let dynp = DynamicPropertiesStore::new(state.dyn_props.clone());
                let (votes_n, votes_sum, allowance) =
                    match AccountStore::new(state.accounts.clone()).get(&addr) {
                        Ok(Some(a)) => (
                            a.votes.len(),
                            a.votes.iter().map(|v| v.vote_count).sum::<i64>(),
                            a.allowance,
                        ),
                        _ => (0, 0, 0),
                    };
                eprintln!(
                    "REWARD_TRACE blk={} begin_cycle={} end_cycle={} current_cycle={} votes_n={} votes_sum={} allowance={}",
                    raw.number,
                    deleg.get_begin_cycle(&addr),
                    deleg.get_end_cycle(&addr),
                    dynp.get_long(b"CURRENT_CYCLE_NUMBER").unwrap_or(0),
                    votes_n,
                    votes_sum,
                    allowance,
                );
            }
        }
        for (tx, res) in block.transactions.iter().zip(tx_results.iter()) {
            if fee_trace {
                let id: String = res.tx_id.iter().map(|b| format!("{b:02x}")).collect();
                let total_fee = res.actuator_fee
                    + res.receipt.energy_fee
                    + res.receipt.net_fee
                    + res.receipt.multi_sign_fee
                    + res.receipt.memo_fee;
                // Event-log fingerprint: count + keccak4 of the canonical
                // serialization (per log: addr(20) ‖ ntopics(1) ‖ topics ‖
                // data_len(4 BE) ‖ data). Lets a per-tx diff vs java's receipt
                // logs catch SILENT storage divergences (a wrong stored value
                // changes the emitted event — e.g. a DEX pair's Sync reserves —
                // even when fee/energy/outcome all still match).
                let log_fp = {
                    let mut buf = Vec::new();
                    for lg in &res.vm_logs {
                        buf.extend_from_slice(&lg.address);
                        buf.push(lg.topics.len() as u8);
                        for t in &lg.topics {
                            buf.extend_from_slice(t);
                        }
                        buf.extend_from_slice(&(lg.data.len() as u32).to_be_bytes());
                        buf.extend_from_slice(&lg.data);
                    }
                    let h = sha256(&buf);
                    format!(
                        "{}:{:02x}{:02x}{:02x}{:02x}",
                        res.vm_logs.len(),
                        h[0],
                        h[1],
                        h[2],
                        h[3]
                    )
                };
                eprintln!(
                    "FEE_TRACE blk={} tx={} fee={} energy_total={} energy_fee={} net_usage={} net_fee={} penalty={} logs={}",
                    raw.number, id, total_fee, res.receipt.energy_usage_total,
                    res.receipt.energy_fee, res.receipt.net_usage, res.receipt.net_fee,
                    res.receipt.energy_penalty_total, log_fp,
                );
                if let Ok(target) = std::env::var("TRON_LOGDUMP") {
                    if id.starts_with(&target) {
                        for (i, lg) in res.vm_logs.iter().enumerate() {
                            let addr: String =
                                lg.address.iter().map(|b| format!("{b:02x}")).collect();
                            let topics: String = lg
                                .topics
                                .iter()
                                .map(|t| t.iter().map(|b| format!("{b:02x}")).collect::<String>())
                                .collect::<Vec<_>>()
                                .join(",");
                            let data: String =
                                lg.data.iter().map(|b| format!("{b:02x}")).collect();
                            eprintln!("LOGDUMP tx={id} log{i} addr={addr} topics=[{topics}] data={data}");
                        }
                    }
                }
            }
            let is_vm = matches!(
                res.contract_type,
                Some(ContractType::TriggerSmartContract | ContractType::CreateSmartContract)
            );
            if let Some(why) = did_not_go_through(res, is_vm) {
                return Err(why);
            }
            // Any other has gone through, and java never reads its `ret`.
            if !is_vm {
                continue;
            }
            // A call with no recorded ret has nothing to compare, and java looks for
            // it before it starts the machine (`getCpuLimitInUsRatio`: `getRet(0)`): the
            // block is refused whatever is computed. One made for a test may lack it.
            let Some(stored) = tx.ret.first() else {
                let tx_id = hex::encode(res.tx_id);
                if config.require_fee_limit {
                    let reason = "the block does not say how the call ended".to_string();
                    return Err(BlockExecError::NotIncludable { tx_id, reason });
                }
                let computed = ret_name(res.receipt.result).to_string();
                tracing::warn!(
                    "CONTRACTRET MISSING block {} tx {tx_id}: computed={computed} \
                     (the block does not say how the call ended)",
                    raw.number,
                );
                if config.verify_contract_ret {
                    return Err(BlockExecError::ContractRetMismatch {
                        block_num: raw.number,
                        tx_id,
                        expected: "nothing".to_string(),
                        computed,
                    });
                }
                continue;
            };
            // An OUT_OF_TIME computed for a call recorded otherwise java
            // computes once more before it compares (`checkNeedRetry`), for
            // its clock may have stopped the first run. No clock runs here:
            // it comes of the call and the state alone, and a second run
            // would end the same.
            if stored.contract_ret == res.receipt.result {
                continue;
            }
            let (expected_ok, computed_ok) = (stored.contract_ret == SUCCESS, res.receipt.result == SUCCESS);
            let (expected, computed) = (ret_name(stored.contract_ret).to_string(), ret_name(res.receipt.result).to_string());
            // A success/failure disagreement is a real STATE divergence. For VM
            // txs a same-outcome contractRet *code* mismatch (both failed, with
            // a different code — e.g. BAD_JUMP_DESTINATION vs UNKNOWN) is a
            // recorded-result fidelity gap with no state or fee effect.
            let state_diverged = expected_ok != computed_ok;
            {
                let tx_hex: String =
                    res.tx_id.iter().map(|b| format!("{b:02x}")).collect();
                // Decode the VM revert payload so the line carries *why* it
                // reverted (Error(string) / Panic(code)), plus the outcome
                // variant for DEFAULTs that never reached the VM.
                let reason = {
                    let d = &res.vm_return_data;
                    if d.len() >= 4 && d[..4] == [0x08, 0xc3, 0x79, 0xa0] && d.len() >= 68 {
                        let off = 4 + 64;
                        let len = u32::from_be_bytes(d[off - 4..off].try_into().unwrap()) as usize;
                        let s = d.get(off..off + len.min(d.len().saturating_sub(off))).unwrap_or(&[]);
                        format!("Error({:?})", String::from_utf8_lossy(s))
                    } else if d.len() >= 36 && d[..4] == [0x4e, 0x48, 0x7b, 0x71] {
                        format!("Panic(0x{:x})", u64::from_be_bytes(d[28..36].try_into().unwrap()))
                    } else if d.is_empty() {
                        format!("{:?}", res.outcome)
                    } else {
                        format!("raw:0x{}", d.iter().take(8).map(|b| format!("{b:02x}")).collect::<String>())
                    }
                };
                if state_diverged {
                    // A success/failure disagreement with the canonical block is
                    // a real consensus divergence — log at ERROR so it lands in
                    // the log file and stands out (the message text is preserved
                    // for existing `CONTRACTRET DIVERGENCE` grep workflows).
                    tracing::error!(
                        "CONTRACTRET DIVERGENCE block {} tx {}: block={} computed={} reason={} \
                         (success/failure disagreement — state may have diverged)",
                        raw.number, tx_hex, expected, computed, reason,
                    );
                    // Consensus watchdog: STATE divergence only, so
                    // the `tron_node_consensus_divergences_total` alarm stays
                    // clean (the code-only mismatch below is intentionally not
                    // recorded). Surfaced even when we don't hard-reject.
                    crate::watchdog::record(crate::watchdog::ConsensusDivergence {
                        block: raw.number,
                        tx_id: tx_hex.clone(),
                        block_result: expected.clone(),
                        computed_result: computed.clone(),
                        reason: reason.clone(),
                    });
                    if config.verify_contract_ret {
                        return Err(BlockExecError::ContractRetMismatch {
                            block_num: raw.number,
                            tx_id: tx_hex,
                            expected,
                            computed,
                        });
                    }
                } else {
                    // Same success/failure, different contractRet code: the
                    // state is the same, so the watchdog is not alarmed. Log at
                    // WARN (distinct `CONTRACTRET CODE MISMATCH` text) so a
                    // regression in the HaltReason -> contractResult mapping is
                    // caught. java refuses such a block, and so does the strict
                    // mode.
                    tracing::warn!(
                        "CONTRACTRET CODE MISMATCH block {} tx {}: block={} computed={} reason={} \
                         (same success/failure; recorded code differs)",
                        raw.number, tx_hex, expected, computed, reason,
                    );
                    if config.verify_contract_ret {
                        return Err(BlockExecError::ContractRetMismatch {
                            block_num: raw.number,
                            tx_id: tx_hex,
                            expected,
                            computed,
                        });
                    }
                }
            }
        }
    }

    // Divergence-hunt instrument (env-gated, inert in production): when
    // TRON_TRACE_ACCT names a `41…`-hex account, emit its balance / total
    // frozen / allowance whenever they change, with the block number — to
    // localize an upstream balance/stake divergence (e.g. the 2,586,234
    // TZBABURn frozen gap) to the exact block where it first appears.
    if let Some(hexaddr) = std::env::var_os("TRON_TRACE_ACCT") {
        if let Some(raw_addr) = hexaddr.to_str().and_then(|s| hex::decode(s).ok()) {
            if raw_addr.len() == 21 {
                let mut a = [0u8; 21];
                a.copy_from_slice(&raw_addr);
                if let Ok(Some(acct)) =
                    AccountStore::new(state.accounts.clone()).get(&Address::from_raw(a))
                {
                    let frozen: i64 = acct.frozen.iter().map(|f| f.frozen_balance).sum::<i64>()
                        + acct
                            .account_resource
                            .as_ref()
                            .and_then(|r| r.frozen_balance_for_energy.as_ref())
                            .map(|f| f.frozen_balance)
                            .unwrap_or(0);
                    let cur = (acct.balance, frozen, acct.allowance);
                    thread_local! {
                        static TRACE_LAST: std::cell::Cell<Option<(i64, i64, i64)>> =
                            const { std::cell::Cell::new(None) };
                    }
                    TRACE_LAST.with(|last| {
                        if last.get() != Some(cur) {
                            eprintln!(
                                "ACCTTRACE block={} balance={} frozen={} allowance={}",
                                raw.number, cur.0, cur.1, cur.2
                            );
                            last.set(Some(cur));
                        }
                    });
                }
            }
        }
    }

    // === 3. Adaptive energy: fold BLOCK_ENERGY_USAGE into the chain-wide
    //        rolling average and adjust the global cap. ===
    //
    // Before the head pointer moves: java counts time here in the slot of the
    // parent. No-op when ALLOW_ADAPTIVE_ENERGY != 1.
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    adaptive::run_per_block_adaptive_update(&dp, head_slot(&dp));

    // === 4. Head-pointer update (directly on base) ===
    // Snapshot the previous block's timestamp BEFORE overwriting —
    // step 5 needs it for slot-gap attribution (`total_missed`).
    let prev_block_ts = dp.latest_block_header_timestamp();
    dp.save_latest_block_header_number(raw.number);
    dp.save_latest_block_header_timestamp(raw.timestamp);
    dp.save_latest_block_header_hash(block_id.as_bytes());

    // === 5. Witness counter updates ===
    //
    // Bump `total_produced` on the witness that signed this block AND
    // attribute every missed slot since the previous block to the SR
    // that was scheduled for it. Mirrors java-tron's
    // `consensus.dpos.StatisticManager.applyBlock`.
    //
    // Slot attribution: number of slots elapsed since the parent block
    // = `(raw.timestamp - prev_block_ts) / BLOCK_PRODUCED_INTERVAL_MS`.
    // If that's > 1, the gap minus 1 blocks were missed. For each
    // missed slot index `i`, the SR scheduled to produce it is
    // `active_witnesses[(absolute_slot_i - 1) % 27]`. Walk those and
    // bump `total_missed`.
    //
    // Requirements: `state.witness_schedule` must be attached (the
    // shuffled active-witness list lives there) and the genesis
    // timestamp must be pinned via `save_genesis_block_timestamp`
    // (runtime does this once at init). If either is missing we only
    // bump `total_produced` and skip the miss attribution — better to
    // under-report than to attribute misses to the wrong SR.
    {
        use tron_chainbase::{WitnessScheduleStore, WitnessStore};
        use tron_crypto::address::Address;
        let ws = WitnessStore::new(state.witnesses.clone());

        // 5a — `total_produced` + `latest_block_num` + `latest_slot_num`
        // on the producer. `latest_slot_num` mirrors java-tron's
        // `wc.setLatestSlotNum(dposSlot.getAbSlot(blockTime))` —
        // absolute slot since genesis, used by SR-rotation tooling +
        // external explorers reading per-witness timing.
        if raw.witness_address.len() == 21 {
            let mut addr_bytes = [0u8; 21];
            addr_bytes.copy_from_slice(&raw.witness_address);
            let addr = Address::from_raw(addr_bytes);
            if let Ok(Some(mut w)) = ws.get(&addr) {
                w.total_produced = w.total_produced.saturating_add(1);
                w.latest_block_num = raw.number;
                let genesis_ts_for_slot = dp.genesis_block_timestamp().unwrap_or(0);
                const BLOCK_INTERVAL_MS: i64 = 3_000;
                // Negative genesis-ts is impossible on a real chain
                // (genesis writes timestamp); saturate at 0 if it ever is.
                w.latest_slot_num = (raw.timestamp - genesis_ts_for_slot)
                    .max(0)
                    / BLOCK_INTERVAL_MS;
                ws.put(&addr, &w)?;
            }
        }

        // 5b — `total_missed` on every SR who was scheduled but didn't
        // produce in the gap between the previous block and this one.
        let active_witnesses = state
            .witness_schedule
            .as_ref()
            .and_then(|be| {
                WitnessScheduleStore::new(be.clone())
                    .load_active()
                    .ok()
                    .flatten()
            })
            .unwrap_or_default();
        let genesis_ts = dp.genesis_block_timestamp().unwrap_or(0);
        // Slots that passed without a block before this one; they are
        // recorded as empty in the filled-slots ring below.
        let mut missed_slots = 0u64;
        // Block 1 is special: java-tron's StatisticManager hard-codes
        // `slot = 1` for it (no miss attribution because there is no
        // previous-producer baseline). Mirror that.
        if raw.number > 1
            && !active_witnesses.is_empty()
            && prev_block_ts.is_some()
        {
            const BLOCK_INTERVAL_MS: i64 = 3_000;
            // java `ChainConstant.MAINTENANCE_SKIP_SLOTS`.
            const MAINTENANCE_SKIP_SLOTS: i64 = 2;
            let prev_ts = prev_block_ts.unwrap();
            // java `DposSlot.getTime(1)`: the first expected production
            // slot after the head block — head timestamp aligned DOWN to
            // a slot boundary, plus one interval, plus
            // MAINTENANCE_SKIP_SLOTS intervals when the head block was a
            // maintenance block (`state_flag == 1`; production pauses
            // around maintenance and those slots must NOT count as
            // misses — skipping this skip over-counted every SR
            // scheduled right after a maintenance boundary). The flag
            // still holds the PREVIOUS block's value here: this step
            // runs before the maintenance pass below updates it.
            let skip = if dp.state_flag() == 1 {
                MAINTENANCE_SKIP_SLOTS
            } else {
                0
            };
            let head_aligned =
                prev_ts - (prev_ts - genesis_ts).rem_euclid(BLOCK_INTERVAL_MS);
            let first_slot_time = head_aligned + (1 + skip) * BLOCK_INTERVAL_MS;
            // java `DposSlot.getSlot(blockTime)`.
            let slot = if raw.timestamp < first_slot_time {
                0
            } else {
                (raw.timestamp - first_slot_time) / BLOCK_INTERVAL_MS + 1
            };
            // java `StatisticManager.applyBlock`: for i in 1..slot the
            // missed SR is `DposSlot.getScheduledWitness(i)` =
            // `active[(abSlot(head_ts) + i) % N]` (SINGLE_REPEAT == 1).
            // The index is relative to the HEAD block's absolute slot.
            let prev_abs = (prev_ts - genesis_ts) / BLOCK_INTERVAL_MS;
            let missed = (slot - 1).max(0);
            missed_slots = missed as u64;
            // Each SR's slots at once, for its turn comes every N slots: on a
            // chain in memory a gap can be weeks long.
            let turns = active_witnesses.len() as i64;
            for i in 1..=missed.min(turns) {
                let missed_addr = active_witnesses[(prev_abs + i).rem_euclid(turns) as usize];
                if let Ok(Some(mut w)) = ws.get(&missed_addr) {
                    w.total_missed = w.total_missed.saturating_add((missed - i) / turns + 1);
                    ws.put(&missed_addr, &w)?;
                }
            }
        }
        // java `StatisticManager.applyBlock`: `applyBlock(false)` per
        // missed slot, then `applyBlock(true)` for this block.
        dp.apply_block_filled_slots(missed_slots);
    }

    // === 5c. Per-block reward distribution ===
    //
    // Mirrors java-tron's per-block `MortgageService.payBlockReward`
    // + `payStandbyWitness` calls (driven by `DposService` after each
    // block apply). For each produced block:
    //
    //   * The producer is credited `WITNESS_PAY_PER_BLOCK` (default
    //     32 TRX). The witness's brokerage cut goes straight to their
    //     `Account.allowance`; the remainder is added to the current
    //     cycle's reward pool, to be distributed to voters via the
    //     Vi-accumulator math at the next maintenance boundary.
    //
    //   * Every active SR in the top 127 by vote_count shares
    //     `WITNESS_127_PAY_PER_BLOCK` (default 16 TRX) prorated by
    //     vote count. Same brokerage / cycle-pool split per witness.
    //
    // Gated on `state.witness_schedule` being attached and the
    // producer being a real witness with a backing account row — if
    // either is missing, we silently skip rather than misattribute
    // rewards.
    if raw.witness_address.len() == 21 {
        use tron_chainbase::{DelegationStore, WitnessStore};
        use tron_crypto::address::Address;
        let mut producer_bytes = [0u8; 21];
        producer_bytes.copy_from_slice(&raw.witness_address);
        let producer = Address::from_raw(producer_bytes);
        let accts = AccountStore::new(state.accounts.clone());
        let dlg = DelegationStore::new(state.delegation.clone());

        // java `Manager.payReward` branches on allowChangeDelegation: the
        // post-fork brokerage / cycle-pool / standby split (5c-i..iii) runs
        // only when it is on; the pre-fork path (5c-pre below) sends the block
        // + tx-fee reward straight to the producer's allowance. Mainnet has
        // CHANGE_DELEGATION on, so 5c-pre is dead for a snapshot node — it
        // matters only for a from-genesis replay of the pre-fork window.
        let change_delegation = dp.allow_change_delegation();
        // 5c-i. Block-production reward to the producer.
        let block_pay = dp.witness_pay_per_block();
        if change_delegation {
            let _ = tron_tvm::reward::pay_block_reward(
                &accts, &dlg, &dp, &producer, block_pay,
            );
        }

        // 5c-ii. Standby pool distribution to top-127 by vote_count.
        // We use the WitnessStore::all() scan because the standby set
        // is independent of the active witness rotation (which is
        // capped at 27).
        if change_delegation {
            let ws = WitnessStore::new(state.witnesses.clone());
            if let Ok(by_vote) = ws.all() {
                let ranked = top_standby_witnesses(
                    by_vote.into_iter().map(|(a, w)| (a, w.vote_count)).collect(),
                    dp.allow_consensus_logic_optimization(),
                );
                let _ =
                    tron_tvm::reward::pay_standby_witness(&accts, &dlg, &dp, &ranked);
            }
        }

        // 5c-iii. Transaction-fee reward to the producer.
        //
        // Mirrors java-tron's `Manager.payReward`: when the fee pool is
        // active, each block pays the producer `floorDiv(pool,
        // TRANSACTION_FEE_POOL_PERIOD)` then drains that amount from the
        // pool. `Constant.TRANSACTION_FEE_POOL_PERIOD == 1`, so the
        // producer receives the entire accumulated pool every block and
        // it resets to zero. The reward flows through the same brokerage
        // / cycle-pool split as the block reward. Without this, fees
        // charged into the pool (bandwidth/energy) accumulated forever
        // and witnesses never received their tx-fee share.
        if change_delegation && dp.support_transaction_fee_pool() {
            const TRANSACTION_FEE_POOL_PERIOD: i64 = 1;
            let pool = dp.transaction_fee_pool();
            let tx_fee_reward = pool / TRANSACTION_FEE_POOL_PERIOD;
            let _ = tron_tvm::reward::pay_transaction_fee_reward(
                &accts, &dlg, &dp, &producer, tx_fee_reward,
            );
            dp.save_transaction_fee_pool(pool - tx_fee_reward);
        }
        // 5c-pre. java payReward else-branch (pre-CHANGE_DELEGATION): the block
        // reward + tx-fee reward go straight to the producer's allowance (no
        // brokerage split, no cycle pool) and standby is NOT paid per-block
        // (legacy standby is paid at maintenance via IncentiveManager.reward).
        if !change_delegation {
            if let Ok(Some(mut acct)) = accts.get(&producer) {
                acct.allowance = acct.allowance.saturating_add(block_pay);
                if dp.support_transaction_fee_pool() {
                    let pool = dp.transaction_fee_pool();
                    acct.allowance = acct.allowance.saturating_add(pool);
                    dp.save_transaction_fee_pool(0);
                }
                let _ = accts.put(&producer, &acct);
            }
        }
    }

    // === 5d. Maintenance-period pass ===
    //
    // Mirrors `MaintenanceManager.applyBlock`: every block crossing
    // `next_maintenance_time` triggers a full cycle rollover —
    // Vi accumulation, vote tally + SR re-rank, isJobs flip, cycle
    // number increment, brokerage/vote snapshots for the next cycle.
    //
    // java-tron has a "block 1 special case" where the genesis block
    // skips doMaintenance but DOES advance next_maintenance_time; we
    // mirror that.
    let next_maintenance = dp.next_maintenance_time().unwrap_or(0);
    let mut maintenance_rotation: Option<MaintenanceRotation> = None;
    if tron_consensus::is_maintenance_boundary(raw.timestamp, next_maintenance) {
        // java `Manager.processBlock`: at every maintenance boundary, run the
        // proposal-activation pass BEFORE doMaintenance and before advancing
        // next_maintenance_time — an expiring proposal can change a parameter
        // (CHANGE_DELEGATION, MAINTENANCE_TIME_INTERVAL, fees, …) that this same
        // cycle's maintenance and the interval advance below then read. `now_ms`
        // is the PRE-bump `next_maintenance` (java tests
        // `hasExpired(getNextMaintenanceTime())` before updateNextMaintenanceTime).
        let same_token_name_before = dp.allow_same_token_name().unwrap_or(0);
        if let Some(sched_be) = state.witness_schedule.clone() {
            let schedule = tron_chainbase::WitnessScheduleStore::new(sched_be);
            if let Ok(Some(active)) = schedule.load_active() {
                let proposal_store = ProposalStore::new(state.proposals.clone());
                let activation = tron_consensus::activate_expired_proposals(
                    &proposal_store,
                    &dp,
                    next_maintenance,
                    &active,
                );
                // ALLOW_TVM_PRAGUE (95) installs the TIP-2935 BlockHashHistory
                // contract in the same pass (java `ProposalService.process`).
                // A store failure fails the block, as java's revoking session
                // would, rather than leaving the flag set without the contract.
                {
                    let report = activation?;
                    if report.parameter_updates.iter().any(|&(_, p, _)| p == 95) {
                        match (&state.code, &state.storage_row) {
                            (Some(code_be), Some(_)) => {
                                let installed = tron_consensus::history_block_hash::deploy(
                                    &tron_chainbase::CodeStore::new(code_be.clone()),
                                    &tron_chainbase::ContractStore::new(state.contracts.clone()),
                                    &AccountStore::new(state.accounts.clone()),
                                    &dp,
                                )?;
                                tracing::info!(
                                    installed,
                                    block = raw.number,
                                    "ALLOW_TVM_PRAGUE activated: TIP-2935 BlockHashHistory"
                                );
                            }
                            _ => {
                                return Err(BlockExecError::OptionalStoreNotAttached("code/storage_row"));
                            }
                        }
                    }
                }
            }
        }
        // If the ALLOW_SAME_TOKEN_NAME proposal just activated, reconstruct each
        // account's id-keyed `asset_v2` map from its name-keyed `asset` map
        // before any flag=1 balance read (next block). java keeps the two maps
        // in lock-step at flag=0 and carries no migration; rebuilding from the
        // consensus-correct V1 balances reproduces the exact `asset_v2` it holds
        // at the flip — making an existing sync that did not dual-write every
        // flag=0 op correct without a re-sync. One-time, same maintenance pass.
        if same_token_name_before == 0 && dp.allow_same_token_name().unwrap_or(0) == 1 {
            let accts = AccountStore::new(state.accounts.clone());
            let av1 = AssetIssueStore::new(state.asset_v1.clone());
            match tron_consensus::rebuild_asset_v2_from_v1(&accts, &av1) {
                Ok(n) => tracing::info!(
                    accounts_rewritten = n,
                    "ALLOW_SAME_TOKEN_NAME activated: rebuilt asset_v2 from asset"
                ),
                Err(e) => {
                    tracing::error!("asset_v2 rebuild at ALLOW_SAME_TOKEN_NAME failed: {e}")
                }
            }
        }
        // Run doMaintenance for every block EXCEPT genesis. Java-tron's
        // check is `blockNum != 1`.
        if raw.number != 1 {
            use tron_chainbase::{DelegationStore, WitnessScheduleStore};
            let ws = tron_chainbase::WitnessStore::new(state.witnesses.clone());
            let vs = tron_chainbase::VotesStore::new(state.votes.clone());
            let sched_be = state.witness_schedule.clone();
            let accts = AccountStore::new(state.accounts.clone());
            let dlg = DelegationStore::new(state.delegation.clone());
            if let Some(sched_be) = sched_be {
                let schedule = WitnessScheduleStore::new(sched_be);
                if let Ok(outcome) = tron_consensus::apply_maintenance(
                    &ws, &vs, &schedule, &accts, &dlg, &dp,
                ) {
                    // Capture the rotation so the caller can update the
                    // shared SrEpochSnapshot. `next_maintenance` is the
                    // pre-bump value — exactly java-tron's
                    // `beforeMaintenanceTime`. The post-bump value is
                    // saved a few lines down.
                    maintenance_rotation = Some(MaintenanceRotation {
                        prev_active: outcome.prev_active,
                        new_active: outcome.new_active,
                        before_maintenance_time_ms: next_maintenance,
                    });
                    // Divergence-hunt instrument (env-gated, inert in
                    // production): emit each TRON_VOTELOG_TARGET witness's
                    // post-maintenance countVote with its block number, for a
                    // direct timeline diff against java-tron's MaintenanceManager
                    // log when a witness-schedule divergence is being chased.
                    if std::env::var_os("TRON_MAINT_VOTELOG").is_some() {
                        if let Ok(tgts) = std::env::var("TRON_VOTELOG_TARGET") {
                            for h in tgts.split(',') {
                                let h = h.trim();
                                match hex::decode(h) {
                                    Ok(b) if b.len() == 21 => {
                                        let mut a = [0u8; 21];
                                        a.copy_from_slice(&b);
                                        if let Ok(Some(w)) = ws.get(&Address::from_raw(a)) {
                                            eprintln!(
                                                "MAINTVOTE block={} witness={} count={}",
                                                raw.number, h, w.vote_count
                                            );
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }
            }
        }
        // java `Manager.processBlock`: `forkController.reset()` follows
        // `consensus.applyBlock` on every maintenance-boundary block, sized to
        // the active witness set the rotation just installed.
        if let Some(sched_be) = state.witness_schedule.clone() {
            let schedule = tron_chainbase::WitnessScheduleStore::new(sched_be);
            if let Ok(Some(active)) = schedule.load_active() {
                tron_chainbase::reset_fork_stats(&dp, active.len());
            }
        }
        // Always advance next_maintenance_time past this block. java's
        // `updateNextMaintenanceTime` feeds `getNextMaintenanceTime()` (our
        // `next_maintenance`) verbatim, NOT max'd with the block time: the
        // result must stay on the interval grid anchored at the genesis seed.
        // Substituting the block time (e.g. when the boundary slot was skipped
        // and `raw.timestamp > next_maintenance`) shifts the anchor off-grid
        // permanently, so subsequent boundaries fire at the wrong heights.
        // Read the interval AFTER the proposal pass — a proposal applied above
        // may have changed MAINTENANCE_TIME_INTERVAL, which java reads here.
        let maintenance_interval = dp
            .maintenance_time_interval()
            .unwrap_or(tron_consensus::DEFAULT_MAINTENANCE_INTERVAL_MS);
        let new_next = tron_consensus::compute_next_maintenance_time(
            raw.timestamp,
            next_maintenance,
            maintenance_interval,
        );
        dp.save_next_maintenance_time(new_next);
        // java's `MaintenanceManager.applyBlock` records on EVERY block
        // whether it crossed the boundary (`saveStateFlag(flag ? 1 : 0)`).
        // The NEXT block's slot math reads this to skip
        // MAINTENANCE_SKIP_SLOTS when counting missed slots (step 5b).
        dp.save_state_flag(1);
    } else {
        dp.save_state_flag(0);
    }

    // === 6. AccountStateRoot verification (consensus-critical when
    //        ALLOW_ACCOUNT_STATE_ROOT == 1) ===
    //
    // Mainnet currently has this flag DISABLED (==0), so producers
    // leave `BlockHeader.raw_data.account_state_root` empty and this
    // arm is a no-op. We still wire it for the day mainnet enables
    // it, and for testnets that already have it on.
    //
    // Verification path: scan every account, RLP-encode the
    // Ethereum-style [nonce, balance, storageRoot, codeHash], drop
    // each into a Merkle-Patricia trie keyed by
    // `keccak256(addr[1..])`, compare the trie root to the block
    // header's `account_state_root`. Mismatch = consensus divergence
    // → reject the block.
    //
    // Cost: full-scan O(accounts + storage_rows). On mainnet (~tens of
    // millions of accounts) this is impractical per block — java-tron
    // uses an incremental trie keyed on touched-accounts only. We
    // defer that optimization until the flag actually activates.
    if !raw.account_state_root.is_empty()
        && dp.get_long(b"ALLOW_ACCOUNT_STATE_ROOT").unwrap_or(0) == 1
    {
        let computed = compute_state_root(state)?;
        if computed.as_slice() != raw.account_state_root.as_slice() {
            return Err(BlockExecError::StateRootMismatch {
                block_num: raw.number,
                expected: hex::encode(&raw.account_state_root),
                computed: hex::encode(computed),
            });
        }
    }

    // java `Manager.applyBlock` → `updateFork(block)`: fold the block's witness
    // and version into the fork statistics after the whole block applied.
    if let Some(sched_be) = state.witness_schedule.clone() {
        if raw.witness_address.len() == 21 {
            let schedule = tron_chainbase::WitnessScheduleStore::new(sched_be);
            if let Ok(Some(active)) = schedule.load_active() {
                let mut producer = [0u8; 21];
                producer.copy_from_slice(&raw.witness_address);
                let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
                tron_chainbase::update_fork_stats(
                    &dp,
                    &active,
                    &Address::from_raw(producer),
                    raw.version,
                );
            }
        }
    }

    Ok(BlockExecutionReport {
        block_id,
        tx_results,
        maintenance: maintenance_rotation,
        state_deltas: None,
    })
}

/// Compute the Ethereum-style state root over the current account set.
///
/// Full-scan implementation: enumerates every (address, account) pair
/// in `AccountStore`, looks up per-contract storage rows from
/// `StorageRowStore`, and folds them through
/// [`tron_types::compute_account_state_root_with_storage`].
///
/// Cost is O(accounts + storage_rows). Intended only for paths that
/// actually need the root — gated upstream on
/// `ALLOW_ACCOUNT_STATE_ROOT == 1` so the mainnet path (flag = 0)
/// pays nothing.
/// Apply `block` against `state`, compute the resulting
/// `account_state_root`, then **roll back** so `state` is left
/// untouched. Used by the SR runtime to fill in the
/// `BlockHeader.raw_data.account_state_root` field when
/// `ALLOW_ACCOUNT_STATE_ROOT == 1` is active. The dry-run uses a
/// fresh ephemeral `BlockUndoStore` so the real one (used by the
/// SyncDriver for reorg) isn't polluted.
///
/// Cost: one full block apply + one full state-root scan + one
/// rollback. For consensus-critical paths this happens at most once
/// per slot (3s on mainnet); the cost is amortized against the slot
/// budget.
pub fn dry_run_for_state_root(
    state: &StateBackends,
    block: &tron_proto::Block,
    expected_parent: Option<BlockId>,
) -> Result<[u8; 32], BlockExecError> {
    let ephemeral = tron_chainbase::BlockUndoStore::new(Arc::new(tron_chainbase::MemBackend::new()));
    // The block handed in here is UNSIGNED — the witness produces it,
    // dry-runs it through us to compute `account_state_root`, embeds the
    // root, then signs. Skip the signature gate accordingly; under the
    // default-strict `ExecConfig` we'd reject it for `MissingSignature`.
    execute_block_with_undo_and_config(
        state,
        block,
        expected_parent,
        &ephemeral,
        &ExecConfig::unsigned(),
        // Self-produced (unsigned dry-run) blocks are prost-canonical, so the
        // bandwidth charge needs no original-wire-size correction.
        None,
    )?;
    let root = compute_state_root(state)?;
    let raw = block
        .block_header
        .as_ref()
        .and_then(|h| h.raw_data.as_ref())
        .ok_or(BlockExecError::NoHeader)?;
    // Roll back so the dry-run leaves no trace. A failure here means
    // the state machine is internally inconsistent — propagate as a
    // StateRootMismatch since the contract of "dry-run leaves state
    // untouched" was violated.
    rollback_block(state, raw.number, &ephemeral).map_err(|e| {
        BlockExecError::StateRootMismatch {
            block_num: raw.number,
            expected: format!("dry-run rollback failure: {e}"),
            computed: hex::encode(root),
        }
    })?;
    Ok(root)
}

pub fn compute_state_root(state: &StateBackends) -> Result<[u8; 32], tron_chainbase::KvError> {
    use tron_crypto::address::Address;
    use tron_proto::Account;

    let storage_lookup = |addr: &Address| -> Option<[u8; 32]> {
        let rows_be = state.storage_row.as_ref()?;
        // Scan failures here are surfaced via the outer Result —
        // we treat any backend error during storage-root computation
        // as a panic-worthy condition for the per-contract path
        // since silently returning None would corrupt the root.
        let rows = tron_chainbase::StorageRowStore::new(rows_be.clone())
            .scan_for_contract(addr)
            .expect("storage_row.scan_for_contract failed in compute_state_root");
        if rows.is_empty() {
            None
        } else {
            Some(tron_types::compute_storage_root(&rows))
        }
    };

    let mut accounts: Vec<(Address, Account)> = Vec::new();
    for (key, value) in state.accounts.scan_all()? {
        if key.len() != 21 {
            continue;
        }
        let mut addr_bytes = [0u8; 21];
        addr_bytes.copy_from_slice(&key);
        let Ok(account) = tron_proto::decode_lenient::<Account>(value.as_slice()) else {
            continue;
        };
        accounts.push((Address::from_raw(addr_bytes), account));
    }
    Ok(tron_types::compute_account_state_root_with_storage(&accounts, storage_lookup))
}

/// Work gate for Block-STM: is this block heavy enough to amortize the fixed
/// parallel overhead (MvMemory init, per-tx versioned stores, rayon dispatch)?
/// A block with any contract call (large per-tx VM work) always is; a handful of
/// plain transfers is not. The sync driver AND-s this into `parallel_exec`, so it
/// only ever picks the faster of two byte-equivalent paths — never affects state.
///
/// The `>= MIN_PARALLEL_TXS` arm is a proxy for work, and it is a poor one on
/// the 2018-2019 chain: blocks there routinely carry tens of plain transfers
/// whose per-transaction work is far below the MVCC bookkeeping cost, so the
/// gate opens and parallel loses. Measured over blocks 3,334,001-3,342,527,
/// parallel averaged 17.7-18.8ms per block against serial's 7.3-8.0ms. The
/// VM-bound arm is the one that reliably pays, because contract execution
/// dominates the overhead.
///
/// A share-based predicate (VM transactions as a fraction of the block, or an
/// estimated work total) would separate those cases; transaction count alone
/// cannot. Note the choice is only visible in wall-clock when execution is the
/// binding constraint — apply is pipelined, so per-block cost is
/// `max(exec, commit-chain)`, and per-block fsync latency can exceed execution
/// time entirely on a slow or near-full disk.
pub fn block_worth_parallel(transactions: &[Transaction]) -> bool {
    const MIN_PARALLEL_TXS: usize = 16;
    transactions.len() >= MIN_PARALLEL_TXS || transactions.iter().any(tx_is_vm_bound)
}

/// True if a tx's first contract is VM-bound (TriggerSmartContract /
/// CreateSmartContract) — its per-tx work is large enough to always be worth
/// parallelizing. Cheap: reads the contract-type tag, decodes nothing.
fn tx_is_vm_bound(tx: &Transaction) -> bool {
    tx.raw_data
        .as_ref()
        .and_then(|r| r.contract.first())
        .and_then(|c| ContractType::try_from(c.r#type).ok())
        .is_some_and(|ty| {
            matches!(
                ty,
                ContractType::TriggerSmartContract | ContractType::CreateSmartContract
            )
        })
}

/// Run a transaction with the rows of `account-asset` of the state it runs on. What reads the
/// TRC-10 balances of an account finds them as java does, by a static (`AssetUtil`), and that
/// one would be the base store: past the watch for reads that fail, and past the block whose
/// commit is still under way. The rows change only when a block is committed, so
/// transactions that run in parallel share them.
fn over_asset_rows<T>(state: &StateBackends, run: impl FnOnce() -> T) -> T {
    match &state.account_asset {
        Some(rows) => tron_chainbase::with_account_asset_rows(rows.clone(), run),
        None => run(),
    }
}

/// Serial entry point: fork a per-tx [`TxSession`] (copy-on-write overlay) over
/// `state`, then run the shared core. Failed txs revert the session; the next tx
/// starts fresh.
pub(crate) fn execute_one_tx(
    state: &StateBackends,
    tx: &Transaction,
    config: &ExecConfig,
    frame: &BlockFrame,
    precomputed_signers: &Result<Vec<Address>, String>,
    original_wire: Option<TxWireInfo>,
) -> TxResult {
    let session = TxSession::fork(state);
    let view = session.view();
    let isolation = TxIsolation::Session(&session);
    over_asset_rows(state, || {
        execute_one_tx_isolated(&view, &isolation, tx, config, frame, precomputed_signers, original_wire)
    })
}

/// Block-STM entry point: run the shared core DIRECTLY over the versioned
/// backend `view` — no per-tx `TxSession` overlay. Per-tx isolation, read-your-
/// writes and revert are provided by the `VersionedBackend` capture itself
/// (`iso = Capture`): a failed tx clears its buffered writes/deltas. Removes a
/// whole copy-on-write overlay (and its ~24-backend fork) from every state op.
pub(crate) fn execute_one_tx_versioned(
    view: &StateBackends,
    capture: &tron_chainbase::blockstm::TxCaptureCell,
    tx: &Transaction,
    config: &ExecConfig,
    frame: &BlockFrame,
    precomputed_signers: &Result<Vec<Address>, String>,
    original_wire: Option<TxWireInfo>,
) -> TxResult {
    over_asset_rows(view, || {
        execute_one_tx_isolated(view, &TxIsolation::Capture(capture), tx, config, frame, precomputed_signers, original_wire)
    })
}

/// Shared per-tx execution core. Runs against an already-isolated `view`
/// (a serial session overlay OR the Block-STM versioned backend) and
/// commits/reverts via `iso`. Both callers go through this one body, so serial
/// and parallel are byte-identical by construction.
fn execute_one_tx_isolated(
    view: &StateBackends,
    iso: &TxIsolation,
    tx: &Transaction,
    config: &ExecConfig,
    frame: &BlockFrame,
    precomputed_signers: &Result<Vec<Address>, String>,
    original_wire: Option<TxWireInfo>,
) -> TxResult {
    let owners = SessionStoreOwners::from_state(view);
    let stores = owners.as_actuator_stores();

    let Some(raw) = &tx.raw_data else {
        // No state to revert — session is still empty.
        return TxResult {
            tx_id: [0u8; 32],
            contract_type: None,
            outcome: TxOutcome::MissingRawData,
                    ..TxResult::empty()
        };
    };
    // Transaction id: sha256 of the ORIGINAL raw_data wire bytes when the
    // caller captured them (java `TransactionCapsule.getRawHash` — retains
    // unknown fields), else the prost re-encode (identical for canonical
    // txs, the only kind in-memory callers produce).
    let tx_id = original_wire
        .and_then(|w| w.tx_id)
        .unwrap_or_else(|| sha256(&raw.encode_to_vec()));

    // Resource receipt, filled as charges land (net side here, energy
    // side inside `execute_vm_tx`). Reject/revert paths return zeros —
    // a tx whose charges were rolled back consumed nothing.
    let mut receipt = TxReceipt::default();

    // Its size and its time were asked before, see `out_of_frame`.
    let sizes = original_wire.map_or_else(|| TxSizes::of_message(tx), |wire| wire.sizes);

    // NOTE: ref_block / chain-id replay validation does NOT happen
    // here — per java-tron's `Manager.pushBlock` model, that gate
    // belongs at the sync layer (where the block enters) and the
    // mempool (where individual txs enter). The executor's contract
    // is to be a pure-execution engine that trusts its caller has
    // already gated on those policies — the sync layer and the mempool
    // run the ref_block / chain-id replay check before a tx reaches here.

    let Some(contract) = raw.contract.first() else {
        return TxResult {
            tx_id,
            contract_type: None,
            outcome: TxOutcome::NoContract,
                    ..TxResult::empty()
        };
    };

    let ty = match ContractType::try_from(contract.r#type) {
        Ok(t) => t,
        Err(_) => {
            return TxResult {
                tx_id,
                contract_type: None,
                outcome: TxOutcome::UnknownContractType(contract.r#type),
                            ..TxResult::empty()
            }
        }
    };

    let Some(parameter) = &contract.parameter else {
        return TxResult {
            tx_id,
            contract_type: Some(ty),
            outcome: TxOutcome::MissingParameter,
                    ..TxResult::empty()
        };
    };

    let sighash = matches!(ty, ContractType::ShieldedTransferContract).then(|| {
        let of_wire = original_wire.and_then(|wire| wire.shielded_hash);
        of_wire.or_else(|| tron_types::wire::shielded_hash(&raw.encode_to_vec()))
    });
    let tx_ctx = tron_actuator::ActuatorTxCtx { sighash: sighash.flatten() };

    // === Permission / multi-sig check. ===
    // Verify the transaction's signers cover the active permission's
    // threshold for this contract type.
    if let Err(e) = check_transaction_permission_with_signers(
        stores.accounts,
        stores.dyn_props,
        tx,
        contract,
        ty,
        precomputed_signers,
        &tx_id,
    ) {
        iso.revert();
        // The owner's account could not be read: the store's failure,
        // typed apart; every other refusal as before.
        let outcome = match e {
            tron_actuator::permission::PermissionError::Store(e) => {
                TxOutcome::Invalid(ActuatorError::Storage(e))
            }
            e => TxOutcome::Invalid(ActuatorError::PermissionDenied(e.to_string())),
        };
        return TxResult { tx_id, contract_type: Some(ty), outcome, ..TxResult::empty() };
    }

    // === Bandwidth charge. ===
    // The owner pays for this transaction's wire bytes via java-tron's
    // priority: useAssetAccountNet (TRC-10 only) → useAccountNet
    // (global-scaled frozen quota) → useFreeNet (daily 5kB free, with
    // chain-wide PUBLIC_NET tracking) → useTransactionFee (TRX
    // fallback). Shielded transactions skip this (their fee is handled
    // inside the actuator) except for java's limit of the stored result.
    // VM-bound contracts (TriggerSmartContract /
    // CreateSmartContract) DO get bandwidth-charged here for the wire
    // bytes; the per-opcode energy is then charged separately inside
    // `execute_vm_tx` after the VM finishes.
    if matches!(ty, ContractType::ShieldedTransferContract) {
        if let Err(e) = bandwidth::check_result_size(&sizes) {
            iso.revert();
            return TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::Invalid(ActuatorError::PermissionDenied(format!("bandwidth: {e}"))),
                ..TxResult::empty()
            };
        }
    } else if let Ok(owner) = extract_owner_for_bandwidth(contract, ty) {
        // `now_slot` is hoisted to once-per-block by the caller — it
        // derives only from the genesis timestamp and the parent
        // block's header time, both fixed for the whole block.
        let bw_stores = bandwidth::BandwidthStores {
            accounts: stores.accounts,
            dyn_props: stores.dyn_props,
            asset_v1: stores.asset_v1,
            asset_v2: stores.asset_v2,
        };
        match bandwidth::consume_bandwidth(bw_stores, tx, contract, &owner, frame.now_slot, &sizes, true) {
            Ok(bandwidth::BandwidthCharge::Free { bytes, .. }) => {
                // Free-net path: PUBLIC_NET_USAGE/TIME writes were dropped by
                // the versioned backend (parallel) to avoid serialising the
                // block; record this tx's `bytes` so the exact serial fold is
                // replayed at commit. No-op in the serial path.
                iso.record_public_net_bytes(bytes);
                receipt.net_usage = bytes;
            }
            Ok(bandwidth::BandwidthCharge::Frozen { bytes, .. })
            | Ok(bandwidth::BandwidthCharge::AssetIssuer { bytes, .. }) => {
                // Quota-covered bytes land in netUsage, mirroring
                // java-tron's BandwidthProcessor receipt writes.
                receipt.net_usage = bytes;
            }
            Ok(bandwidth::BandwidthCharge::Fee { fee_sun, .. }) => {
                receipt.net_fee = fee_sun;
            }
            Ok(bandwidth::BandwidthCharge::CreateNewAccountFrozen { net_cost, .. }) => {
                // setNetBillForCreateNewAccount(netCost, 0): the
                // special new-account cost IS the net bill.
                receipt.net_usage = net_cost;
            }
            Ok(bandwidth::BandwidthCharge::CreateNewAccountFee { fee_sun }) => {
                receipt.net_fee = fee_sun;
            }
            Err(e) => {
                iso.revert();
                return TxResult {
                    tx_id,
                    contract_type: Some(ty),
                    outcome: refused_before_contract(e.store_failure(), || {
                        ActuatorError::PermissionDenied(format!("bandwidth: {e}"))
                    }),
                    ..TxResult::empty()
                };
            }
        }
    }

    // === Multi-sign + memo flat fees. ===
    // java-tron `Manager.processTransaction` charges these right after
    // bandwidth (`consumeMultiSignFee` / `consumeMemoFee`): a tx
    // carrying more than one signature pays MULTI_SIGN_FEE, and a tx
    // with a non-empty memo (`raw_data.data`) pays MEMO_FEE (0 until
    // the SR proposal sets it). Both debit the contract owner's
    // balance and burn; an uncoverable fee rejects the tx. Without an
    // owner's account (a transfer from a shielded address) nobody pays,
    // and the receipt names the fee all the same.
    if tron_chainbase::fork::total_signature_count(tx) > 1 {
        let fee = stores.dyn_props.multi_sign_fee();
        match charge_flat_fee(stores.accounts, stores.dyn_props, contract, ty, fee) {
            Ok(charged) => receipt.multi_sign_fee = charged,
            Err(msg) => {
                iso.revert();
                return TxResult {
                    tx_id,
                    contract_type: Some(ty),
                    outcome: refused_before_contract(msg.store_failure(), || {
                        ActuatorError::PermissionDenied(format!("multi-sign fee: {msg}"))
                    }),
                    ..TxResult::empty()
                };
            }
        }
    }
    if !raw.data.is_empty() {
        let fee = stores.dyn_props.memo_fee();
        if fee != 0 {
            match charge_flat_fee(stores.accounts, stores.dyn_props, contract, ty, fee) {
                Ok(charged) => receipt.memo_fee = charged,
                Err(msg) => {
                    iso.revert();
                    return TxResult {
                        tx_id,
                        contract_type: Some(ty),
                        outcome: refused_before_contract(msg.store_failure(), || {
                            ActuatorError::PermissionDenied(format!("memo fee: {msg}"))
                        }),
                        ..TxResult::empty()
                    };
                }
            }
        }
    }

    // === Smart-contract path ===
    //
    // VM-bound contracts (`TriggerSmartContract`, `CreateSmartContract`)
    // bypass the actuator dispatch and route through `tron-tvm` directly.
    // Bandwidth has already been charged above; `execute_vm_tx` adds
    // the post-VM energy charge.
    if matches!(
        ty,
        ContractType::TriggerSmartContract | ContractType::CreateSmartContract
    ) {
        // java ends a call that takes too long on the producer's machine with an
        // `OutOfTimeException`: nothing of it is kept and the whole budget is charged
        // (`spendAllEnergy`). Nobody else can find that out, so a node that applies the
        // block follows it, as java does, but only where java's own run would come to
        // look at the clock. A block in the making has no results yet.
        let recorded_out_of_time = tx.ret.first().map(|r| r.contract_ret)
            == Some(tron_proto::transaction::result::ContractResult::OutOfTime as i32);
        return execute_vm_tx(
            view, iso, tx_id, ty, parameter, config, raw.fee_limit, frame.number,
            frame.timestamp_ms, frame.beneficiary, frame.now_slot, frame.supports_vm,
            recorded_out_of_time, receipt,
        );
    }

    // Validate. On reject: revert (drops any pending writes — though
    // validate shouldn't write, this is defence in depth) and report.
    if let Err(e) = dispatch_validate(&stores, &tx_ctx, ty, parameter) {
        iso.revert();
        return TxResult {
            tx_id,
            contract_type: Some(ty),
            outcome: TxOutcome::Invalid(e),
                    ..TxResult::empty()
        };
    }

    // Execute. On success: commit the session. On failure: revert, so that
    // partial state mutations from a failed execute are NOT applied.
    match dispatch_execute(&stores, &tx_ctx, ty, parameter) {
        Ok(result) => {
            // Containment for the .expect():
            // * Production (`execute_block_with_undo_*`) path: TxSession's
            //   parent is a BlockSession-wrapped SessionBackend whose
            //   `write_batch` is an in-memory `HashMap::insert` — the
            //   only way it fails is lock poisoning, which is
            //   unrecoverable anyway.
            // * No-undo path (tests + dry-run tooling): parent is the
            //   raw backend. A real IO error there is a tooling-level
            //   failure; panicking surfaces it to the operator rather
            //   than silently dropping the tx's writes.
            iso.commit()
                .expect("db error in execute_one_tx: commit flush failed");
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::Success,
                receipt,
                actuator_fee: result.fee,
                ret_extras: result.ret,
                ..TxResult::empty()
            }
        }
        Err(e) => {
            iso.revert();
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::ExecutionFailed(e),
                            ..TxResult::empty()
            }
        }
    }
}

/// Cap when the strict gate is off: keeps synthetic test fixtures
/// (which build VM txs via `..Default::default()`, so `fee_limit = 0`)
/// running with a generous energy budget. NEVER reached in production —
/// `runtime.rs` sets `require_fee_limit = true`.
const TEST_FALLBACK_ENERGY_LIMIT: u64 = 10_000_000;

/// Derive the per-tx VM energy budget from `fee_limit` and
/// `energy_fee` per java-tron's `Manager.processTransaction` formula:
/// `energyLimit = feeLimit / energyFee`.
///
/// Returns `Err(TxOutcome::InvalidFeeLimit { .. })` when strict mode is on and
/// `fee_limit < 0 || fee_limit > max_fee_limit` — byte-for-byte java-tron's
/// `VMActuator.validate` gate (`feeLimit < 0 || feeLimit > getMaxFeeLimit()`).
/// `fee_limit == 0` is VALID in java: a caller who pays energy
/// entirely from staked resources needs no TRX burn cap. Returns
/// [`TEST_FALLBACK_ENERGY_LIMIT`] when strict mode is off (the
/// `ExecConfig::unsigned()` escape hatch for tests / dry-run).
///
/// `energy_fee` defaults to `DEFAULT_ENERGY_FEE = 100` sun/energy on
/// mainnet; defensively, a misconfigured `<= 0` is clamped to 1 to
/// avoid division-by-zero (the production code paths read this from
/// `DynamicPropertiesStore::energy_fee()` which already saturates at
/// the documented default).
fn compute_vm_energy_limit(
    fee_limit: i64,
    energy_fee: i64,
    max_fee_limit: i64,
    require_fee_limit: bool,
) -> Result<u64, TxOutcome> {
    if !require_fee_limit {
        return Ok(TEST_FALLBACK_ENERGY_LIMIT);
    }
    if !vm_validate::fee_limit_in_range(fee_limit, max_fee_limit) {
        return Err(TxOutcome::InvalidFeeLimit { fee_limit });
    }
    let divisor = energy_fee.max(1) as u64;
    let derived = (fee_limit as u64) / divisor;
    Ok(derived)
}

/// Real `TriggerSmartContract` VM energy budget — java
/// `VMActuator.getTotalEnergyLimit(creator, caller, ...)` (fix-ratio path).
/// Reads the caller's account + the origin's account from the pre-execution `view`,
/// then delegates the arithmetic to [`energy::vm_energy_budget_trigger`].
/// Returns 0
/// when the caller account is unrecoverable (the VM will preflight-fail, just
/// as java would have rejected at validate). `contract` is the row of the contract.
fn vm_energy_budget_for_trigger(
    view: &StateBackends,
    dp: &tron_chainbase::DynamicPropertiesStore,
    caller: Option<&Address>,
    contract: Option<&tron_proto::SmartContract>,
    call_value: i64,
    fee_limit: i64,
    now_slot: i64,
) -> Result<u64, ActuatorError> {
    // SELF-RENT FIX: one budget per VM tx, before execution — clear prior tx's
    // captured quotas so only this tx's caller is stored.
    energy::clear_pre_tx_energy_quota();
    let Some(caller) = caller else {
        return Ok(0);
    };
    let accounts = tron_chainbase::AccountStore::new(view.accounts.clone() as _);
    let Some(caller_acct) = accounts.get(caller)? else {
        return Ok(0);
    };
    // Resolve the contract's origin / consume_user_resource_percent /
    // origin_energy_limit. An origin equal to the caller, or one without an
    // account, collapses to the caller-only budget (creator = None).
    let mut creator_acct = None;
    // Keep the origin ADDRESS alongside its account row — the budget persists the
    // origin's pre-consume and must write it back keyed by address.
    if let Some(origin) = contract.and_then(|c| address_from_proto(&c.origin_address)).filter(|o| o != caller) {
        creator_acct = accounts.get(&origin)?.map(|account| (origin, account));
    }
    let (percent, raw_origin_energy_limit) =
        contract.map_or((0, 0), |c| (c.consume_user_resource_percent, c.origin_energy_limit));
    if creator_acct.is_some() {
        vm_validate::creators_limit(dp, raw_origin_energy_limit)?;
    }
    let budget = energy::vm_energy_budget_trigger(
        &accounts,
        dp,
        caller,
        &caller_acct,
        creator_acct.as_ref().map(|(a, acc)| (a, acc)),
        percent,
        raw_origin_energy_limit,
        fee_limit,
        call_value,
        now_slot,
    );
    Ok(budget.max(0) as u64)
}

/// Real `CreateSmartContract` VM energy budget — java
/// `getAccountEnergyLimitWithFixRatio(caller, feeLimit, callValue)` (the
/// creator IS the caller, so no origin split).
fn vm_energy_budget_for_create(
    view: &StateBackends,
    dp: &tron_chainbase::DynamicPropertiesStore,
    caller: Option<&Address>,
    call_value: i64,
    fee_limit: i64,
    now_slot: i64,
) -> Result<u64, ActuatorError> {
    // SELF-RENT FIX: one budget per VM tx, before execution — clear prior tx's
    // captured quotas so only this tx's caller is stored.
    energy::clear_pre_tx_energy_quota();
    let Some(caller) = caller else {
        return Ok(0);
    };
    let accounts = tron_chainbase::AccountStore::new(view.accounts.clone() as _);
    let Some(caller_acct) = accounts.get(caller)? else {
        return Ok(0);
    };
    let budget =
        energy::vm_energy_budget_create(&accounts, dp, caller, &caller_acct, fee_limit, call_value, now_slot);
    Ok(budget.max(0) as u64)
}

#[allow(clippy::too_many_arguments)]
#[allow(clippy::too_many_arguments)]
fn execute_vm_tx(
    view: &StateBackends,
    iso: &TxIsolation,
    tx_id: [u8; 32],
    ty: ContractType,
    parameter: &prost_types::Any,
    config: &ExecConfig,
    fee_limit: i64,
    // The EXECUTING block's number + timestamp (block N), for the VM's
    // NUMBER/TIMESTAMP opcodes. NOT the committed head (N-1): java's
    // ProgramInvokeFactory reads them straight off the block being processed,
    // while the dyn-props head pointer only advances after the tx loop. The
    // resource model still reads the head (N-1) via the dyn-props store.
    block_number: i64,
    block_timestamp_ms: i64,
    // 20-byte EVM-form address of the block's producing witness, surfaced to
    // the VM as the COINBASE (0x41) opcode (java reads `block.getWitnessAddress`
    // into the coinbase DataWord).
    beneficiary: [u8; 20],
    // The slot of the head (N-1), which the Energy of an account recovers up to.
    now_slot: i64,
    // `ALLOW_CREATION_OF_CONTRACTS`.
    supports_vm: bool,
    // The block records the call as `OUT_OF_TIME`.
    recorded_out_of_time: bool,
    mut receipt: TxReceipt,
) -> TxResult {
    use tron_chainbase::{
        BlockIndexStore as BIS, CodeStore as CS, ContractStateStore as CtS,
        ContractStore as ConS, DelegatedResourceStore as DRS, DelegationStore as DelS,
        DynamicPropertiesStore as DPS, StorageRowStore as SRS, WitnessStore as WS,
    };

    // Require all four EVM-side stores; if any is missing we can't
    // safely run the VM.
    let (Some(code), Some(storage), Some(contract_state)) = (
        view.code.as_ref(),
        view.storage_row.as_ref(),
        view.contract_state.as_ref(),
    ) else {
        iso.revert();
        return TxResult {
            tx_id,
            contract_type: Some(ty),
            outcome: TxOutcome::Invalid(ActuatorError::NotImplemented(
                "VM-bound contract but executor was built without EVM stores attached",
            )),
                    ..TxResult::empty()
        };
    };

    // VM-frame isolation layer. Every backend the TVM (revm +
    // precompiles + TronHost staking + TRC-10 inspector) may write
    // to is wrapped in a second SessionBackend on top of the per-tx
    // session. After the VM returns we either commit this inner
    // layer (Success) or revert it (Revert/Halt/Timeout/etc.) —
    // mirrors java-tron's `Program.java` Deposit pattern, where
    // every nested VM frame runs against a child deposit that's
    // dropped on revert via stack unwind.
    //
    // The OUTER per-tx session keeps the bandwidth charge (applied
    // before this function) and the post-VM energy charge (applied
    // below via `pay_energy_bill`) intact regardless of VM outcome,
    // matching java-tron's consensus rule that energy is paid even
    // on revert.
    let vm_session = VmSession::wrap(
        view.accounts.clone(),
        code.clone(),
        storage.clone(),
        contract_state.clone(),
        view.votes.clone(),
        view.delegated_resources.clone(),
        view.delegated_resource_account_index.clone(),
        view.dyn_props.clone(),
        view.delegation.clone(),
        view.contracts.clone(),
        view.abi.clone(),
    );

    let vm_stores = tron_tvm::execute::VmStores {
        accounts: Arc::new(AccountStore::new(vm_session.accounts.clone() as _)),
        code: Arc::new(CS::new(vm_session.code.clone() as _)),
        storage: Arc::new(SRS::new(vm_session.storage_row.clone() as _)),
        witnesses: Arc::new(WS::new(view.witnesses.clone() as _)),
        contract_state: Arc::new(CtS::new(vm_session.contract_state.clone() as _)),
        dynamic_properties: Arc::new(DPS::new(vm_session.dyn_props.clone() as _)),
        delegated_resources: Arc::new(DRS::new(vm_session.delegated_resources.clone() as _)),
        // DelegatedResourceAccountIndex — RPC-only bidirectional index the
        // DELEGATERESOURCE / UNDELEGATERESOURCE opcode bridges keep in sync
        // with java-tron. Routed through the inner `vm_session` so a reverted
        // VM frame discards the index writes for free (no journal needed).
        delegated_resource_account_index: vm_session
            .delegated_resource_account_index
            .as_ref()
            .map(|b| {
                Arc::new(tron_chainbase::DelegatedResourceAccountIndexStore::new(
                    b.clone() as _,
                ))
            }),
        // Routed through the inner `vm_session` so a WHOLE-tx VM revert discards
        // the begin/end-cycle + account-vote rows the TVM reward-settle writes
        // (java's frame-scoped delegationCache — committed only on success). The
        // staking journal's `Delegation` reverser covers the inner-frame-revert
        // variant; the two together mirror how votes / delegated-resources roll
        // back. NOTE: the precompiles + host hold an `Arc<DelegationStore>` over
        // the SAME `vm_session.delegation` backend, so a reward-balance read and
        // a settle write see one consistent overlay.
        delegation: Arc::new(DelS::new(vm_session.delegation.clone() as _)),
        // Attach BlockIndexStore so BLOCKHASH(n) returns real hashes
        // for the last 256 blocks (when the backend is configured).
        // Read-only from the VM's perspective — no inner-session
        // wrapping needed.
        block_index: view
            .block_index
            .as_ref()
            .map(|b| Arc::new(BIS::new(b.clone() as _))),
        // ContractStore lets the v1/v2 storage-key layout selector read
        // SmartContract.version; a nested deploy writes its row through it.
        // Routed through the inner session so a failed transaction drops it.
        contracts: Some(Arc::new(ConS::new(vm_session.contracts.clone() as _))),
        // VotesStore feeds the VOTEWITNESS opcode bridge, which DOES
        // write (the corresponding `accounts` row plus the votes
        // row). Routed through the inner session so a reverted VM
        // frame doesn't leave votes persisted.
        votes: Some(Arc::new(VotesStore::new(vm_session.votes.clone() as _))),
        // reward-vi: read-only legacy-reward accumulator (no session
        // wrapping — never written by execution).
        reward_vi: view
            .reward_vi
            .as_ref()
            .map(|b| Arc::new(tron_chainbase::RewardViStore::new(b.clone()))),
        // abi: written empty for a nested deploy, deleted by SELFDESTRUCT —
        // through the inner session like `contracts`.
        abi: Some(Arc::new(tron_chainbase::AbiStore::new(vm_session.abi.clone() as _))),
    };

    // `block_number` / `block_timestamp_ms` are the EXECUTING block's (passed
    // in) — used for the VM block env. The dyn-props head (N-1) is read
    // separately by the resource model inside the VM.
    let dp = DPS::new(view.dyn_props.clone() as _);

    let refused = |why: ActuatorError| {
        iso.revert();
        TxResult { tx_id, contract_type: Some(ty), outcome: TxOutcome::Invalid(why), ..TxResult::empty() }
    };
    // A state made for a test need not have the proposal, nor the rows of its contracts.
    if config.require_fee_limit && !supports_vm {
        return refused(vm_validate::vm_is_off(ty));
    }

    let energy_limit = match compute_vm_energy_limit(
        fee_limit,
        dp.energy_fee(),
        dp.max_fee_limit(),
        config.require_fee_limit,
    ) {
        Ok(limit) => limit,
        Err(reason) => {
            iso.revert();
            return TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: reason,
                ..TxResult::empty()
            };
        }
    };

    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number,
        block_timestamp_ms,
        beneficiary,
        without_row_hashes: !config.record_internal_txs(),
        out_of_time: recorded_out_of_time.then_some(if config.own_block {
            tron_tvm::execute::OutOfTime::OwnBlock
        } else {
            tron_tvm::execute::OutOfTime::AnothersBlock
        }),
    };
    // Extract the caller (owner) and the contract's energy_limit budget.
    //
    // For energy charging we need: (a) the caller's address (so we can
    // debit their account); (b) the energy actually consumed by the VM
    // (taken from the `VmOutcome`); (c) the now_slot for windowed-decay.
    //
    // The fee_limit (TRX-denominated cap) gates how much energy the VM
    // is allowed to spend; this caps `energy_limit_for_vm = fee_limit /
    // energy_fee`. Until that flow lands we keep the 10M cap.

    let (caller_addr, trigger_contract_addr, outcome, vm_traces, energy_penalty) = match ty {
        ContractType::TriggerSmartContract => {
            // Decode the way java's generated parser does — skipping any field
            // whose tag matches no known field (e.g. call-data mis-encoded
            // under field 3 / `call_value`). A strict prost decode would
            // reject such a tx pre-VM (DEFAULT, no energy) whereas java skips
            // the stray field and runs an empty-data call to REVERT.
            let trigger: tron_proto::TriggerSmartContract =
                match tron_proto::decode_lenient(parameter.value.as_slice()) {
                    Ok(t) => t,
                    Err(e) => {
                        iso.revert();
                        return TxResult {
                            tx_id,
                            contract_type: Some(ty),
                            outcome: TxOutcome::Invalid(ActuatorError::Store(format!(
                                "decode TriggerSmartContract: {e}"
                            ))),
                                                    ..TxResult::empty()
                        };
                    }
                };
            let caller = address_from_proto(&trigger.owner_address);
            let contract_addr = address_from_proto(&trigger.contract_address);
            // Real VM energy budget (java `getTotalEnergyLimit`): the bare
            // `energy_limit` from the fee-limit gate is only the
            // `feeLimit/energyFee` term. In strict (consensus) mode replace it
            // with the full budget = caller's staked + balance-buyable energy
            // (capped by feeLimit) PLUS the contract creator's subsidy. Lenient
            // mode (unsigned/test) keeps the historical fallback.
            let contract = match vm_validate::check_call(view, &dp, &trigger, config.require_fee_limit) {
                Ok(contract) => contract,
                Err(why) => return refused(why),
            };
            let energy_limit = if config.require_fee_limit {
                let budget = vm_energy_budget_for_trigger(
                    view,
                    &dp,
                    caller.as_ref(),
                    contract.as_ref(),
                    trigger.call_value,
                    fee_limit,
                    now_slot,
                );
                match budget {
                    Ok(limit) => limit,
                    Err(why) => return refused(why),
                }
            } else {
                energy_limit
            };
            #[cfg(feature = "bench-profile")]
            let vm_timer = bench_profile::start(tx_id);
            let (outcome, traces, energy_penalty) =
                tron_tvm::execute::execute_trigger_with_trace_tx_id(
                    &vm_stores,
                    block_env,
                    &trigger,
                    energy_limit,
                    tx_id,
                );
            #[cfg(feature = "bench-profile")]
            bench_profile::finish(vm_timer);
            if vm_validate::may_have_no_code(&outcome, recorded_out_of_time) {
                let callee = contract_addr.as_ref().ok_or(ActuatorError::ContractMissing);
                if let Err(why) = callee.and_then(|callee| vm_validate::callee_has_code(view, callee, contract.as_ref())) {
                    vm_session.revert();
                    return refused(why);
                }
            }
            (caller, contract_addr, outcome, traces, energy_penalty)
        }
        ContractType::CreateSmartContract => {
            // Lenient decode (java's generated-parser skip-unknown semantics),
            // matching the TriggerSmartContract arm above.
            let create: tron_proto::CreateSmartContract =
                match tron_proto::decode_lenient(parameter.value.as_slice()) {
                    Ok(c) => c,
                    Err(e) => {
                        iso.revert();
                        return TxResult {
                            tx_id,
                            contract_type: Some(ty),
                            outcome: TxOutcome::Invalid(ActuatorError::Store(format!(
                                "decode CreateSmartContract: {e}"
                            ))),
                                                    ..TxResult::empty()
                        };
                    }
                };
            // Caller for CreateSmartContract lives on the inner
            // `new_contract.origin_address`.
            let caller = create
                .new_contract
                .as_ref()
                .and_then(|c| address_from_proto(&c.origin_address));
            if let Err(why) = vm_validate::check_deployment(view, &dp, &create, &tx_id) {
                return refused(why);
            }
            // Real VM energy budget — caller-only (creator == caller for a
            // deploy), java `getAccountEnergyLimitWithFixRatio`. Strict mode
            // only; lenient keeps the fallback.
            let energy_limit = if config.require_fee_limit {
                let call_value = create
                    .new_contract
                    .as_ref()
                    .map(|c| c.call_value)
                    .unwrap_or(0);
                match vm_energy_budget_for_create(view, &dp, caller.as_ref(), call_value, fee_limit, now_slot) {
                    Ok(limit) => limit,
                    Err(why) => return refused(why),
                }
            } else {
                energy_limit
            };
            #[cfg(feature = "bench-profile")]
            let vm_timer = bench_profile::start(tx_id);
            let (outcome, traces, energy_penalty) = tron_tvm::execute::execute_create_with_trace(
                &vm_stores,
                block_env,
                &create,
                &tx_id,
                energy_limit,
            );
            #[cfg(feature = "bench-profile")]
            bench_profile::finish(vm_timer);
            // CreateSmartContract: caller IS the origin, so no origin
            // split applies. Pass `None` for the contract address so
            // the energy-charge path takes the caller-pays-all branch.
            (caller, None, outcome, traces, energy_penalty)
        }
        _ => unreachable!("execute_vm_tx invoked for non-VM contract type"),
    };

    // The clock had no part in it, so no node of java agrees with the block.
    if recorded_out_of_time {
        if let Some(computed) = ended_in_time(&outcome) {
            vm_session.revert();
            iso.revert();
            return TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::NotOutOfTime { computed },
                ..TxResult::empty()
            };
        }
    }

    // === VM-frame state isolation. ===
    //
    // Commit or revert the inner `vm_session` based on the VM's
    // outcome BEFORE applying the energy charge:
    //
    //   * `Success` → commit: VM writes flow into the per-tx session.
    //   * `Revert` / `Halt` / `Timeout` → revert: VM writes dropped
    //     (matches java-tron's "every revert unwinds the deposit").
    //   * `CallTokenIgnored` / `PreflightError` → revert: tx is
    //     consensus-invalid; nothing the VM may have touched (top-level
    //     CALLTOKEN debit, CREATE pre-installs, etc.) should persist.
    //
    // The per-tx outer session is untouched here — its bandwidth +
    // about-to-apply energy charge survive whichever branch fires.
    match &outcome {
        tron_tvm::execute::VmOutcome::Success { .. } => vm_session
            .commit()
            .expect("db error in execute_vm_tx: VmSession::commit flush failed"),
        _ => vm_session.revert(),
    }

    // The budget pre-consumed the caller's (and origin's) frozen energy and
    // PERSISTED it before the VM so an in-VM UNDELEGATE/DELEGATE read the
    // un-decayed base. Now reconcile it like java `TransactionTrace.pay`:
    //   * SUCCESS → `resetAccountUsage(V2)`: give back the unused pre-consume so
    //     the charge bills off the post-decay base. java resets the in-memory
    //     capsules regardless of the energy used, but only
    //     `ReceiptCapsule.payEnergyBill` stores them and it returns early when
    //     `energyUsageTotal <= 0`. So for a zero-energy success the reset is
    //     persisted only under ALLOW_TVM_RESOURCE_OPTIMIZATION (#104, which
    //     adds the missing `accountStore.put`); before it the reservation the
    //     budget committed stays on the accounts.
    //   * REVERT/HALT/etc. → UNDO the pre-consume: java never committed it (it
    //     lived in the discarded rootRepository cache), so the charge must decay
    //     from the ORIGINAL row. Our budget persisted to the outer session
    //     (survives the VM revert), so we restore the original fields here.
    // Gated on `require_fee_limit` — only strict (consensus) mode ran the budget
    // pre-consume; lenient/constant-call never captured, so skip (and avoid
    // reading a stale thread-local capture from a prior strict tx).
    if config.require_fee_limit {
        if let Some(caller) = caller_addr {
            let accounts = AccountStore::new(view.accounts.clone() as _);
            let dp_store = DynamicPropertiesStore::new(view.dyn_props.clone() as _);
            // Re-derive the distinct origin exactly as the pay block below.
            let origin = match &trigger_contract_addr {
                Some(contract_addr) => {
                    let contracts = ConS::new(view.contracts.clone() as _);
                    match contracts.get(contract_addr) {
                        Ok(Some(sc)) => {
                            address_from_proto(&sc.origin_address).filter(|o| *o != caller)
                        }
                        _ => None,
                    }
                }
                None => None,
            };
            if let tron_tvm::execute::VmOutcome::Success { energy_used, .. } = &outcome {
                if *energy_used > 0 {
                    let _ = energy::reset_energy_pre_consume(
                        &accounts,
                        &dp_store,
                        &caller,
                        origin.as_ref(),
                    );
                } else if dp_store
                    .get_long(b"ALLOW_TVM_RESOURCE_OPTIMIZATION")
                    .unwrap_or(0)
                    == 1
                {
                    let _ = energy::store_zero_usage_energy_reset(
                        &accounts,
                        &dp_store,
                        &caller,
                        origin.as_ref(),
                    );
                }
            } else {
                let _ = energy::revert_energy_pre_consume(
                    &accounts,
                    &dp_store,
                    &caller,
                    origin.as_ref(),
                );
            }
        }
    }

    // Charge energy for the caller. java-tron does this in
    // `TransactionTrace.pay()` after the VM finishes. Even on revert
    // the energy that ran is still charged — that's the consensus rule.
    //
    // If the caller isn't recoverable from the proto (malformed
    // address) we skip the charge — the tx would have hit a preflight
    // error inside the VM and the outcome arm below will reject it.
    let (energy_used, vm_succeeded) = match &outcome {
        tron_tvm::execute::VmOutcome::Success { energy_used, .. } => (*energy_used, true),
        tron_tvm::execute::VmOutcome::Revert { energy_used, .. } => (*energy_used, false),
        // A `TransferException` is `spendAllEnergy`-exempt (`VM.java` /
        // `VMActuator`): it charges only the energy consumed up to the throw,
        // exactly like a revert — NOT the full limit. So the energy comes
        // straight from the outcome, no spend-all override.
        tron_tvm::execute::VmOutcome::TransferFailed { energy_used, .. } => (*energy_used, false),
        tron_tvm::execute::VmOutcome::Halt { energy_used, .. } => (*energy_used, false),
        _ => (0, false),
    };
    receipt.energy_usage_total = energy_used as i64;
    // java-tron: `TransactionTrace.setPenalty(programResult
    // .getEnergyPenaltyTotal())` → `receipt.energy_penalty_total`,
    // recorded for every executed VM tx (success, revert, and halt).
    receipt.energy_penalty_total = energy_penalty as i64;
    if let Some(caller) = caller_addr {
        if energy_used > 0 {
            let accounts = AccountStore::new(view.accounts.clone() as _);
            let dp_store = DynamicPropertiesStore::new(view.dyn_props.clone() as _);
            // For `TriggerSmartContract`, look up the contract row to
            // get the origin / `consume_user_resource_percent` /
            // `origin_energy_limit` triple that drives java-tron's
            // origin/caller energy split (`ReceiptCapsule.payEnergyBill`).
            // For `CreateSmartContract` (origin is the caller) or any
            // contract missing from `ContractStore`, the split
            // degenerates and `pay_energy_bill` charges the caller for
            // the whole bill.
            let (origin_opt, percent, origin_limit) = match trigger_contract_addr {
                Some(contract_addr) => {
                    let contracts = ConS::new(view.contracts.clone() as _);
                    match contracts.get(&contract_addr) {
                        Ok(Some(sc)) => {
                            let origin = address_from_proto(&sc.origin_address);
                            // java `ContractCapsule.getOriginEnergyLimit` remaps
                            // a stored 0 (old contracts) to the creator default
                            // (10M) — without it the origin can't subsidize and
                            // the caller is over-charged. Same remap the energy
                            // budget uses, so budget and charge stay consistent.
                            (
                                origin,
                                sc.consume_user_resource_percent,
                                energy::effective_origin_energy_limit(sc.origin_energy_limit),
                            )
                        }
                        _ => (None, 0, 0),
                    }
                }
                None => (None, 0, 0),
            };
            // Mirror java's OUT_OF_TIME fee-pool exclusion: record the tx's
            // result so `pay_energy_fee` routes an OUT_OF_TIME energy fee to the
            // blackhole instead of the transaction-fee pool.
            // A deterministic `OutOfTimeException` computed by the VM (e.g.
            // `MUtil.checkCPUTime` in ValidateMultiSign) routes the same way.
            let out_of_time = matches!(
                &outcome,
                tron_tvm::execute::VmOutcome::Halt {
                    result: tron_proto::transaction::result::ContractResult::OutOfTime,
                    ..
                }
            );
            energy::set_tx_out_of_time(out_of_time);
            match energy::pay_energy_bill(
                &accounts,
                &dp_store,
                &caller,
                origin_opt.as_ref(),
                origin_limit,
                percent,
                energy_used,
                now_slot,
            ) {
                Ok(bill) => {
                    // State updated in-place; mirror the split into the
                    // receipt (java-tron's ReceiptCapsule fields).
                    if let Some(o) = &bill.origin_charge {
                        receipt.origin_energy_usage = match o {
                            energy::EnergyCharge::Frozen { energy_used, .. }
                            | energy::EnergyCharge::Fee { energy_used, .. }
                            | energy::EnergyCharge::Mixed { energy_used, .. } => *energy_used,
                        };
                    }
                    match &bill.caller_charge {
                        energy::EnergyCharge::Frozen { energy_used, .. } => {
                            receipt.energy_usage = *energy_used;
                        }
                        energy::EnergyCharge::Fee { fee_sun, .. } => {
                            receipt.energy_fee = *fee_sun;
                        }
                        energy::EnergyCharge::Mixed {
                            energy_from_frozen, fee_sun, ..
                        } => {
                            receipt.energy_usage = *energy_from_frozen;
                            receipt.energy_fee = *fee_sun;
                        }
                    }
                }
                Err(e) => {
                    // Insufficient balance for fee, or account missing.
                    // Whole session reverts (which also undoes any VM
                    // state changes AND any origin-side debit
                    // `pay_energy_bill` may have applied before
                    // hitting the caller-side shortfall); tx marked
                    // as failed.
                    iso.revert();
                    return TxResult {
                        tx_id,
                        contract_type: Some(ty),
                        outcome: TxOutcome::ExecutionFailed(ActuatorError::Store(format!(
                            "energy: {e}"
                        ))),
                                            ..TxResult::empty()
                    };
                }
            }
        }
    }

    // Materialize VM-side internal-transaction traces into the proto
    // wire form once, so every outcome arm below can attach a clone (or
    // an empty vec if the arm wants to drop them). Gated by the
    // `vm.saveInternalTx` / `vm.vmTrace` config knobs — when both are
    // off (java-tron default), traces are dropped to match the persist-
    // nothing behavior of an unconfigured node.
    let proto_internal_txs: Vec<tron_proto::InternalTransaction> = if config.record_internal_txs() {
        vm_traces.iter().map(|t| t.to_proto()).collect()
    } else {
        Vec::new()
    };

    match outcome {
        tron_tvm::execute::VmOutcome::Success { logs, return_data, .. } => {
            let _ = vm_succeeded;
            iso.commit()
                .expect("db error in execute_vm_tx: commit flush failed on VM Success");
            receipt.result =
                tron_proto::transaction::result::ContractResult::Success as i32;
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::Success,
                internal_transactions: proto_internal_txs,
                vm_logs: logs,
                receipt,
                vm_return_data: return_data,
                runtime_error: String::new(),
                actuator_fee: 0,
                ret_extras: tron_actuator::TransactionRetExtras::default(),
            }
        }
        tron_tvm::execute::VmOutcome::Revert { return_data, .. } => {
            // VM-side writes were already discarded by `vm_session.revert()`
            // above (the inner nested-session layer). All that remains
            // in the per-tx session is bandwidth (charged before the
            // VM) and the energy charge that `pay_energy_bill` applied
            // afterwards — both of which java-tron's consensus rule
            // says must survive a revert. `session.commit()` flushes
            // exactly those into the per-tx parent.
            iso.commit()
                .expect("db error in execute_vm_tx: commit flush failed on VM Revert");
            receipt.result =
                tron_proto::transaction::result::ContractResult::Revert as i32;
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::ExecutionFailed(ActuatorError::Store(
                    "VM revert".to_string(),
                )),
                internal_transactions: proto_internal_txs,
                vm_logs: Vec::new(),
                receipt,
                vm_return_data: return_data,
                runtime_error: "REVERT opcode executed".to_string(),
                actuator_fee: 0,
                ret_extras: tron_actuator::TransactionRetExtras::default(),
            }
        }
        tron_tvm::execute::VmOutcome::TransferFailed { reason, .. } => {
            // java-tron `Program.TransferException` (a `BytecodeExecution
            // Exception` mapped to `contractResult TRANSFER_FAILED` at
            // `RuntimeImpl.setResultCode`): a value-transfer validation failure
            // (endowment-out-of-long-range / transfer trx|trc10 failed /
            // self-transfer). Settled exactly like a revert — the VM frame was
            // already discarded by `vm_session.revert()`, bandwidth + the
            // consumed-only energy charge (NOT spend-all; a `TransferException`
            // is exempt) survive in the per-tx session, so `iso.commit()`
            // flushes those — only the recorded `contractResult` differs.
            iso.commit().expect(
                "db error in execute_vm_tx: commit flush failed on VM TransferFailed",
            );
            receipt.result =
                tron_proto::transaction::result::ContractResult::TransferFailed as i32;
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::ExecutionFailed(ActuatorError::Store(
                    "VM transfer failed".to_string(),
                )),
                internal_transactions: proto_internal_txs,
                vm_logs: Vec::new(),
                receipt,
                vm_return_data: Vec::new(),
                runtime_error: reason.to_string(),
                actuator_fee: 0,
                ret_extras: tron_actuator::TransactionRetExtras::default(),
            }
        }
        tron_tvm::execute::VmOutcome::Halt { reason, result, return_data, .. } => {
            iso.commit()
                .expect("db error in execute_vm_tx: commit flush failed on VM Halt");
            // `result` is the structured java-tron `contractResult` the TVM
            // mapped from revm's `HaltReason` at the halt site
            // (`RuntimeImpl.setResultCode` parity) — OUT_OF_ENERGY /
            // ILLEGAL_OPERATION / BAD_JUMP_DESTINATION / STACK_TOO_SMALL /
            // STACK_TOO_LARGE / PRECOMPILED_CONTRACT / INVALID_CODE, or
            // UNKNOWN for halts java has no dedicated code for.
            receipt.result = result as i32;
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::ExecutionFailed(ActuatorError::Store(format!(
                    "VM halt: {reason}"
                ))),
                internal_transactions: proto_internal_txs,
                vm_logs: Vec::new(),
                receipt,
                vm_return_data: return_data,
                runtime_error: reason.to_string(),
                actuator_fee: 0,
                ret_extras: tron_actuator::TransactionRetExtras::default(),
            }
        }
        tron_tvm::execute::VmOutcome::CallTokenIgnored { .. } => {
            iso.revert();
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::Invalid(ActuatorError::NotImplemented(
                    "CALLTOKEN opcode (TRC-10 transfer) — requires revm fork",
                )),
                ..TxResult::empty()
            }
        }
        tron_tvm::execute::VmOutcome::StoreFailed(e) => {
            iso.revert();
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::Invalid(ActuatorError::Storage(e)),
                ..TxResult::empty()
            }
        }
        tron_tvm::execute::VmOutcome::PreflightError(msg) => {
            iso.revert();
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::Invalid(ActuatorError::Store(msg)),
                internal_transactions: proto_internal_txs,
                ..TxResult::empty()
            }
        }
        // Timeout is only produced by read-only RPC paths
        // (`execute_trigger_with_deadline`) that don't go through the
        // block executor. If somehow surfaced here it indicates a
        // wiring mistake — treat it as an execution failure so the tx
        // is rejected rather than silently committed.
        tron_tvm::execute::VmOutcome::Timeout { deadline_ms, .. } => {
            iso.revert();
            TxResult {
                tx_id,
                contract_type: Some(ty),
                outcome: TxOutcome::ExecutionFailed(ActuatorError::Store(format!(
                    "VM timeout ({deadline_ms}ms) — not expected on block-apply path"
                ))),
                internal_transactions: proto_internal_txs,
                ..TxResult::empty()
            }
        }
    }
}

/// What a run came to that was to end `OUT_OF_TIME`, if it came to an end of its own.
/// `None` also for a transaction that was not run, which is told otherwise.
fn ended_in_time(
    outcome: &tron_tvm::execute::VmOutcome,
) -> Option<tron_proto::transaction::result::ContractResult> {
    use tron_proto::transaction::result::ContractResult;
    use tron_tvm::execute::VmOutcome;
    match outcome {
        VmOutcome::Success { .. } => Some(ContractResult::Success),
        VmOutcome::Revert { .. } => Some(ContractResult::Revert),
        VmOutcome::TransferFailed { .. } => Some(ContractResult::TransferFailed),
        VmOutcome::Halt { result, .. } => (*result != ContractResult::OutOfTime).then_some(*result),
        VmOutcome::CallTokenIgnored { .. }
        | VmOutcome::PreflightError(_)
        | VmOutcome::StoreFailed(_)
        | VmOutcome::Timeout { .. } => None,
    }
}

/// Decode a 21-byte address slice into an [`Address`]. Returns `None`
/// for malformed lengths.
fn address_from_proto(bytes: &[u8]) -> Option<tron_crypto::address::Address> {
    if bytes.len() != 21 {
        return None;
    }
    let mut buf = [0u8; 21];
    buf.copy_from_slice(bytes);
    Some(tron_crypto::address::Address::from_raw(buf))
}

// =============================================================================
// Genesis allocations replay
// =============================================================================

/// Apply the mainnet genesis allocations + initial witnesses to live
/// state. Mirrors java-tron's `Manager::initAccount` + `initWitness`:
///
/// * For each `GenesisAsset`: write an Account row at its address
///   with `balance = asset.balance`, `type = Normal`. (java-tron
///   also writes the account name; our `GenesisAsset` doesn't carry
///   one — we leave the name empty.)
/// * For each `GenesisWitness`: upsert the Account at its address
///   with `is_witness = true` (creating a fresh `AssetIssue`-typed
///   one if missing), then write a Witness row with `vote_count`,
///   `url`, and `is_jobs = true`.
///
/// Idempotent — re-running against an already-bootstrapped chain
/// overwrites the same rows with identical values.
pub fn apply_genesis_allocations(
    state: &StateBackends,
    assets: &[tron_types::GenesisAsset],
    witnesses: &[tron_types::GenesisWitness],
) -> Result<(), tron_chainbase::StoreError> {
    use tron_crypto::address::Address;
    use tron_proto::{Account, AccountType, Witness};

    let accounts = AccountStore::new(state.accounts.clone());
    let name_index = AccountIndexStore::new(state.name_index.clone());
    let witnesses_store = WitnessStore::new(state.witnesses.clone());

    for asset in assets {
        let addr = Address::from_raw(asset.address);
        let existing = accounts.get(&addr)?;
        let acct = Account {
            address: asset.address.to_vec(),
            account_name: asset.name.as_bytes().to_vec(),
            balance: asset.balance,
            r#type: AccountType::Normal as i32,
            create_time: 0,
            // Preserve any pre-existing votes / asset balances etc.
            // from a re-run.
            ..existing.unwrap_or_default()
        };
        accounts.put(&addr, &acct)?;
        // Mirror java-tron's `Manager.initAccount`: also populate the
        // `account-index` store (name → address) so `getAccountByName`
        // works on genesis accounts. java-tron's
        // `AccountIndexStore.put(AccountCapsule)` writes
        // unconditionally; we skip when name is empty to avoid an
        // empty-key entry. AccountIdIndexStore (id → address) is not
        // populated at genesis — assets don't carry an accountId in
        // mainnet config.conf; the id only gets set via `setAccountId`.
        if !asset.name.is_empty() {
            name_index.put(asset.name.as_bytes(), &addr)?;
        }
    }

    for w in witnesses {
        let addr = Address::from_raw(w.address);
        let mut acct = accounts.get(&addr)?.unwrap_or(Account {
            address: w.address.to_vec(),
            balance: 0,
            // java-tron uses `AccountType::AssetIssue` for an
            // auto-created witness; mirrors that.
            r#type: AccountType::AssetIssue as i32,
            ..Default::default()
        });
        acct.is_witness = true;
        accounts.put(&addr, &acct)?;

        let witness = Witness {
            address: w.address.to_vec(),
            vote_count: w.vote_count,
            url: w.url.to_string(),
            total_produced: 0,
            total_missed: 0,
            latest_block_num: 0,
            latest_slot_num: 0,
            is_jobs: true,
            pub_key: Vec::new(),
        };
        witnesses_store.put(&addr, &witness)?;
    }

    // java `DposService.start` seeds the active-witness list at fresh genesis
    // (latestBlockHeaderNumber == 0): sort the genesis witnesses by vote_count
    // DESC, take the top 27, and `saveActiveWitnesses`. Without this our active
    // list stays empty until the first maintenance (~block 7200), so during that
    // window `total_missed` is never attributed (its bump is gated on a
    // non-empty active list) and the producer-validation gate short-circuits —
    // drifting witness-store counters vs java. The block schedule itself is
    // computed from the witness rows (not this list), so seeding does not change
    // block production; the first maintenance recomputes + overwrites the list.
    // Tie-break is immaterial: genesis has 27 witnesses, so the top-27 set is
    // all of them regardless of order, and that set is what the counters key on.
    if let Some(sched) = &state.witness_schedule {
        let schedule = tron_chainbase::WitnessScheduleStore::new(sched.clone());
        let mut ranked: Vec<(Address, i64)> = witnesses
            .iter()
            .map(|w| (Address::from_raw(w.address), w.vote_count))
            .collect();
        ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.as_bytes().cmp(a.0.as_bytes())));
        let active: Vec<Address> = ranked.into_iter().take(27).map(|(a, _)| a).collect();
        schedule.save_active(&active)?;
    }

    Ok(())
}

// =============================================================================
// Bandwidth helpers
// =============================================================================

/// Pull the owner address from a contract for bandwidth charging.
/// Returns `Err(())` for contract types that have no obvious owner
/// (in which case the caller skips the charge).
/// Debit a flat fee (multi-sign / memo) from the contract owner's
/// balance, mirroring the body of java-tron's
/// `Manager.consumeMultiSignFee`: a missing owner account skips the
/// charge (`if (accountCapsule != null)` — the shielded case), an
/// insufficient balance is an error, and the fee burns via the
/// blackhole-optimization path. Notably java does NOT touch
/// `latest_operation_time` here, unlike its other fee debits. Returns
/// the amount actually charged.
///
/// Public so the mempool admission validator can replay java's
/// pre-actuator flat-fee debits (`consumeMultiSignFee` / `consumeMemoFee`)
/// on an isolated state overlay — rejecting at admission exactly what a
/// java peer rejects (`AccountResourceInsufficientException`) instead of
/// relaying a tx that never lands. Admission must run this against a
/// throwaway [`tron_chainbase::SessionBackend`] overlay so the debit (and
/// the blackhole/burn write) never touch committed state.
pub fn charge_flat_fee(
    accounts: &AccountStore,
    dyn_props: &tron_chainbase::DynamicPropertiesStore,
    contract: &tron_proto::transaction::Contract,
    ty: ContractType,
    fee: i64,
) -> Result<i64, FlatFeeError> {
    let Ok(owner) = extract_owner_for_bandwidth(contract, ty) else {
        return Ok(fee);
    };
    let Some(mut account) = accounts.get(&owner)? else {
        return Ok(fee);
    };
    if account.balance < fee {
        return Err(FlatFeeError::Insufficient { balance: account.balance, fee });
    }
    account.balance -= fee;
    accounts.put(&owner, &account)?;
    bandwidth::dispose_fee(&accounts, dyn_props, fee)?;
    Ok(fee)
}

/// Why a flat fee could not be charged: the owner cannot pay, or a store
/// read or write failed. The texts are the ones told before it was typed.
#[derive(Debug, thiserror::Error)]
pub enum FlatFeeError {
    #[error("account balance {balance} cannot cover the {fee} sun fee")]
    Insufficient { balance: i64, fee: i64 },
    #[error(transparent)]
    Store(#[from] tron_chainbase::StoreError),
}

impl FlatFeeError {
    /// A failure of the store, not of the transaction.
    pub fn store_failure(&self) -> Option<&tron_chainbase::StoreError> {
        match self {
            Self::Store(e) if e.is_store_failure() => Some(e),
            _ => None,
        }
    }
}

/// The outcome of a transaction the executor refuses before its contract
/// runs: [`ActuatorError::Storage`] when a store failed, so a caller that
/// must not take that for the transaction's fault (the producer's trial)
/// can tell; else the refusal `otherwise` gives, as before.
fn refused_before_contract(
    store: Option<&tron_chainbase::StoreError>,
    otherwise: impl FnOnce() -> ActuatorError,
) -> TxOutcome {
    match store {
        Some(e) => TxOutcome::Invalid(ActuatorError::Storage(e.to_string())),
        None => TxOutcome::Invalid(otherwise()),
    }
}

pub fn extract_owner_for_bandwidth(
    contract: &tron_proto::transaction::Contract,
    ty: ContractType,
) -> Result<tron_crypto::address::Address, ()> {
    let parameter = contract.parameter.as_ref().ok_or(())?;
    // java decodes the contract message with the standard generated parser,
    // which skips fields whose tag matches no known field (including a known
    // field number with a mismatched wire type). Use the same lenient decode
    // so the owner — and the bandwidth charge — match java even on a
    // malformed-but-skippable parameter (see `tron_proto::decode_lenient`).
    macro_rules! unpack {
        ($T:ty) => {{
            let c = tron_proto::decode_lenient::<$T>(parameter.value.as_slice()).map_err(|_| ())?;
            c.owner_address
        }};
    }
    let bytes = match ty {
        ContractType::TransferContract => unpack!(tron_proto::TransferContract),
        ContractType::TransferAssetContract => unpack!(tron_proto::TransferAssetContract),
        ContractType::VoteWitnessContract => unpack!(tron_proto::VoteWitnessContract),
        ContractType::WitnessCreateContract => unpack!(tron_proto::WitnessCreateContract),
        ContractType::WitnessUpdateContract => unpack!(tron_proto::WitnessUpdateContract),
        ContractType::WithdrawBalanceContract => unpack!(tron_proto::WithdrawBalanceContract),
        ContractType::AccountCreateContract => unpack!(tron_proto::AccountCreateContract),
        ContractType::AccountUpdateContract => unpack!(tron_proto::AccountUpdateContract),
        ContractType::FreezeBalanceContract => unpack!(tron_proto::FreezeBalanceContract),
        ContractType::UnfreezeBalanceContract => unpack!(tron_proto::UnfreezeBalanceContract),
        ContractType::FreezeBalanceV2Contract => unpack!(tron_proto::FreezeBalanceV2Contract),
        ContractType::UnfreezeBalanceV2Contract => unpack!(tron_proto::UnfreezeBalanceV2Contract),
        ContractType::DelegateResourceContract => unpack!(tron_proto::DelegateResourceContract),
        ContractType::UnDelegateResourceContract => unpack!(tron_proto::UnDelegateResourceContract),
        ContractType::AccountPermissionUpdateContract => {
            unpack!(tron_proto::AccountPermissionUpdateContract)
        }
        ContractType::ProposalCreateContract => unpack!(tron_proto::ProposalCreateContract),
        ContractType::ProposalApproveContract => unpack!(tron_proto::ProposalApproveContract),
        ContractType::ProposalDeleteContract => unpack!(tron_proto::ProposalDeleteContract),
        // VM-bound contracts pay for their wire bytes like everything
        // else (java's TransactionCapsule.getOwner covers every type).
        ContractType::TriggerSmartContract => unpack!(tron_proto::TriggerSmartContract),
        ContractType::CreateSmartContract => {
            let c = tron_proto::decode_lenient::<tron_proto::CreateSmartContract>(
                parameter.value.as_slice(),
            )
            .map_err(|_| ())?;
            c.owner_address
        }
        ContractType::ParticipateAssetIssueContract => {
            unpack!(tron_proto::ParticipateAssetIssueContract)
        }
        ContractType::AssetIssueContract => unpack!(tron_proto::AssetIssueContract),
        ContractType::UpdateAssetContract => unpack!(tron_proto::UpdateAssetContract),
        ContractType::UnfreezeAssetContract => unpack!(tron_proto::UnfreezeAssetContract),
        ContractType::SetAccountIdContract => unpack!(tron_proto::SetAccountIdContract),
        ContractType::UpdateSettingContract => unpack!(tron_proto::UpdateSettingContract),
        ContractType::UpdateEnergyLimitContract => {
            unpack!(tron_proto::UpdateEnergyLimitContract)
        }
        ContractType::ClearAbiContract => unpack!(tron_proto::ClearAbiContract),
        ContractType::UpdateBrokerageContract => unpack!(tron_proto::UpdateBrokerageContract),
        ContractType::ExchangeCreateContract => unpack!(tron_proto::ExchangeCreateContract),
        ContractType::ExchangeInjectContract => unpack!(tron_proto::ExchangeInjectContract),
        ContractType::ExchangeWithdrawContract => {
            unpack!(tron_proto::ExchangeWithdrawContract)
        }
        ContractType::ExchangeTransactionContract => {
            unpack!(tron_proto::ExchangeTransactionContract)
        }
        ContractType::MarketSellAssetContract => unpack!(tron_proto::MarketSellAssetContract),
        ContractType::MarketCancelOrderContract => {
            unpack!(tron_proto::MarketCancelOrderContract)
        }
        ContractType::WithdrawExpireUnfreezeContract => {
            unpack!(tron_proto::WithdrawExpireUnfreezeContract)
        }
        ContractType::CancelAllUnfreezeV2Contract => {
            unpack!(tron_proto::CancelAllUnfreezeV2Contract)
        }
        ContractType::VoteAssetContract => unpack!(tron_proto::VoteAssetContract),
        ContractType::ShieldedTransferContract => {
            tron_proto::decode_lenient::<tron_proto::ShieldedTransferContract>(parameter.value.as_slice())
                .map_err(|_| ())?
                .transparent_from_address
        }
        // Custom/Get have no owner shape.
        _ => return Err(()),
    };
    if bytes.len() != 21 {
        return Err(());
    }
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&bytes);
    Ok(tron_crypto::address::Address::from_raw(buf))
}

/// Current head slot, used as `now_slot` for the windowed-average math.
/// Java-tron's `getHeadSlot()` =
/// `(latestBlockHeaderTimestamp - genesisBlockTimestamp) / BLOCK_PRODUCED_INTERVAL`.
///
/// This is **not** the block number: mainnet's genesis timestamp is 0, so a
/// head at ~1.75e12 ms yields a slot of ~5.8e8 — far above the ~8.3e7 block
/// height (the gap is every slot ever skipped). The per-account
/// `latest_consume_time(_for_energy)` values written by java-tron are in
/// these slot units, so the windowed-average decay must use the same formula
/// or it mixes unit systems and decays usage incorrectly.
fn head_slot(dyn_props_be: &tron_chainbase::DynamicPropertiesStore) -> i64 {
    dyn_props_be.head_slot()
}

/// Number of top witnesses (by vote) that share the per-block standby
/// reward pool — java-tron's standby-SR set size.
const STANDBY_WITNESS_COUNT: usize = 127;

/// Pick the top [`STANDBY_WITNESS_COUNT`] witnesses by `(vote_count desc,
/// address asc)`, returned in that order.
///
/// The comparator is a strict total order (witness addresses are unique
/// store keys → no ties), so this partial selection produces exactly the
/// same set and order as a full sort + truncate would — but it avoids
/// sorting the entire registered-witness candidate set (which can be
/// thousands of entries) on every single block. Pinned equal to the naive
/// sort in `standby_ranking_tests::top_standby_matches_full_sort`.
fn top_standby_witnesses(mut ranked: Vec<(Address, i64)>, sort_opt: bool) -> Vec<(Address, i64)> {
    // vote_count desc, then a tie-break gated on java
    // `allowWitnessSortOptimization()` (== `allowConsensusLogicOptimization()`,
    // proposal #88), exactly as `WitnessStore.sortWitnesses(list, isSortOpt)`:
    //   * flag ON  (post-#88) — `createReadableString` (hex) reversed, identical
    //     to address-bytes DESC;
    //   * flag OFF (pre-#88)  — `ByteString.hashCode()` DESC.
    // This per-block standby reward runs once `allowChangeDelegation` (#30) is
    // on, so a from-genesis sync exercises the OFF arm across the #30..#88
    // window, while a post-#88 snapshot only ever hits the ON arm. Mirrors the
    // gated active-SR sort in tron-consensus `update_active_witnesses` (shared
    // `bytestring_hash_code`).
    let cmp = |a: &(Address, i64), b: &(Address, i64)| {
        b.1.cmp(&a.1).then_with(|| {
            if sort_opt {
                b.0.as_bytes().cmp(a.0.as_bytes())
            } else {
                tron_consensus::bytestring_hash_code(b.0.as_bytes())
                    .cmp(&tron_consensus::bytestring_hash_code(a.0.as_bytes()))
            }
        })
    };
    // STABLE sort over the address-ascending input, then take the top 127 —
    // matching java's `Collections.sort` (TimSort) on the address-ordered
    // `getAllWitnesses()` list followed by `subList(0, 127)`. On a full tie
    // (vote_count AND the tie-break key both equal — possible only in the
    // flag-off `bytestring_hash_code` arm, which is not injective) a stable sort
    // keeps the lower-address witness ahead exactly as java does;
    // `select_nth_unstable` could reorder such a tie group across the 127
    // boundary and select a different subset.
    ranked.sort_by(cmp);
    ranked.truncate(STANDBY_WITNESS_COUNT);
    // java `getWitnessStandby` trims `voteCount < 1` AFTER taking the top
    // WITNESS_STANDBY_LENGTH — a zero/negative-vote witness that made the
    // top-127 earns no standby reward and must not dilute the per-vote split.
    // Benign on mainnet (vote counts are non-negative) but exact parity.
    ranked.retain(|(_, vote_count)| *vote_count >= 1);
    ranked
}

#[cfg(test)]
mod standby_ranking_tests {
    use super::{top_standby_witnesses, STANDBY_WITNESS_COUNT};
    use tron_crypto::address::Address;

    /// The pre-optimization ranking: full sort, truncate, then trim
    /// vote_count < 1 (java `getWitnessStandby`). Tie-break is address bytes
    /// DESCENDING (java's active `allowWitnessSortOptimization` hex-DESC
    /// tie-break), matching `top_standby_witnesses`.
    fn naive(mut v: Vec<(Address, i64)>) -> Vec<(Address, i64)> {
        v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.as_bytes().cmp(a.0.as_bytes())));
        v.truncate(STANDBY_WITNESS_COUNT);
        v.retain(|(_, vc)| *vc >= 1);
        v
    }

    fn addr(i: u32) -> Address {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1..5].copy_from_slice(&i.to_be_bytes());
        Address::from_raw(a)
    }

    #[test]
    fn top_standby_matches_full_sort() {
        // Cover counts below / at / above the 127 cutoff, with many ties on
        // vote_count (broken by the address tiebreak) to exercise the
        // boundary the partial selection has to reproduce exactly.
        for n in [0u32, 1, 50, 126, 127, 128, 200, 500] {
            let v: Vec<(Address, i64)> = (0..n)
                .map(|i| (addr(i), (i.wrapping_mul(2_654_435_761) % 37) as i64))
                .collect();
            assert_eq!(
                top_standby_witnesses(v.clone(), true),
                naive(v),
                "partial selection diverged from the full sort at n={n}"
            );
        }
    }

    #[test]
    fn tie_break_is_address_bytes_descending() {
        // On an exact vote_count tie, java's active witness-sort tie-break is
        // hex-string DESCENDING == address bytes DESCENDING, so the
        // higher-bytes address ranks first.
        let ranked = vec![(addr(1), 100i64), (addr(2), 100i64)];
        let out = top_standby_witnesses(ranked, true);
        assert_eq!(out[0].0, addr(2), "higher address bytes must rank first on a tie");
        assert_eq!(out[1].0, addr(1));
    }

    #[test]
    fn tie_break_pre_88_is_bytestring_hashcode_descending() {
        // With the #88 sort flag OFF (the from-genesis #30..#88 window), the
        // tie-break is java `ByteString.hashCode()` DESC, shared with
        // tron-consensus `update_active_witnesses`. The standby set must order a
        // vote_count tie the same way the active SR sort does.
        let a1 = addr(1);
        let a2 = addr(2);
        let out = top_standby_witnesses(vec![(a1, 100i64), (a2, 100i64)], false);
        let expected_first = if tron_consensus::bytestring_hash_code(a2.as_bytes())
            >= tron_consensus::bytestring_hash_code(a1.as_bytes())
        {
            a2
        } else {
            a1
        };
        assert_eq!(out[0].0, expected_first, "flag-off tie-break must be hashCode DESC");
    }
}

#[cfg(test)]
mod signature_length_tests {
    use super::*;

    fn block_with_signature_lengths(lengths: &[usize]) -> Block {
        Block {
            transactions: lengths
                .iter()
                .map(|len| tron_proto::Transaction {
                    signature: vec![vec![1u8; *len]],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn a_short_signature_is_refused_always_and_a_long_one_by_strict_validation() {
        let refused = |lengths: &[usize], strict| signature_length_violation(&block_with_signature_lengths(lengths), strict);
        for strict in [false, true] {
            assert_eq!(refused(&[65, 66, 67, 68], strict), None);
            assert_eq!(refused(&[65, 64], strict), Some(64));
            assert_eq!(refused(&[0], strict), Some(0));
            assert_eq!(refused(&[], strict), None);
        }
        assert_eq!(refused(&[65, 69, 70], true), Some(69));
        assert_eq!(refused(&[65, 69, 70], false), None);
    }
}
