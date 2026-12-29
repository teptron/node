//! Storage layer for the TRON node.
//!
//! Each "store" in java-tron's `chainbase` module is a separate
//! RocksDB/LevelDB instance keyed by some convention (address, hash,
//! block-number-as-big-endian-long, etc.) with values that are usually
//! protobuf-serialised "capsule" messages. This crate holds the per-store
//! key/value codecs over a pluggable [`KvBackend`] trait, so the same
//! store implementations work against memory (for tests), RocksDB or
//! TidesDB.

pub mod backend;
pub mod blockstm;
pub mod checkpoint_v2;
mod comparable;
pub mod convert;
pub mod fee;
pub mod fork;
pub mod data_dir;
pub mod java_checkpoint;
mod market_price_backend;
pub mod provider;
pub mod tidesdb_backend;
pub mod pending_overlay;
pub mod permissions;
pub mod rocksdb_backend;
pub mod session;
pub mod snapshot;
pub mod stores;
pub use stores::incremental_merkle_tree_store;

pub use backend::{Frozen, KvBackend, KvError, MemBackend, ShardedMemBackend, WriteOp};
pub use checkpoint_v2::{
    decode_manifest, encode_manifest, CheckPointV2, CheckpointEntry, CheckpointError,
    CheckpointId, CHECKPOINT_DIR_NAME,
};
pub use comparable::{
    account_without_assets, balances_inside, comparable, comparable_accounts, comparable_rows, is_compared, is_state,
    rows_changed_by,
    OtherRow, StateRows, StoredRows,
};
pub use data_dir::DataDirLock;
pub use java_checkpoint::{
    has_pending_java_checkpoint, java_checkpoint_stores, merge_java_checkpoint, replay_java_checkpoint,
    JavaBatches, JavaCheckpointError,
    JAVA_CHECKPOINT_V1_DIR, JAVA_CHECKPOINT_V2_DIR,
};
pub use convert::{
    cut_replacement, expect_archive_end, GzipFile, HISTORY_STORE_NAMES, REPLACED_DIR,
    open_dest_store, stream_source_into_dest, verify_dest_store, ConvertError, KvSource,
    RocksDbSource, StreamStats, VisitError, CONVERT_BATCH, NODE_STORE_NAMES, UNUSED_STORE_NAMES,
};
pub use fee::dispose_fee_to_blackhole;
pub use fork::{
    backfill_fork_stats, reset_fork_stats, update_fork_stats, ForkVersion, BLOCK_VERSION,
    FORK_VERSIONS,
};
pub use pending_overlay::PendingOverlay;
pub use permissions::{
    active_default_operations, apply_default_account_permissions, default_account_permissions,
    set_default_witness_permission,
};
pub use rocksdb_backend::{
    rocksdb_tuning, set_block_cache_bytes, set_rocksdb_limits, RocksDbBackend, RocksDbError, RocksdbTuning,
};
pub use session::SessionBackend;
pub use snapshot::SnapshotKvBackend;
pub use stores::{
    account_asset_rows_for_trace, deleted_account_asset_ops, dynamic_properties_keys, import_all_asset, import_asset,
    split_account_assets, AccountAssetSplit,
    set_account_asset_backend, with_account_asset_rows, witness_schedule_keys,
    AbiStore, AccountAssetStore,
    AccountIdIndexStore, AccountIndexStore, AccountStore, AccountTraceStore, AssetIssueStore,
    AssetIssueV2Store, BalanceTraceStore, BeforeBlocksError, BlockBefore, BlockIndexStore, BlockRow, BlockStore, BlockUndoDecodeError,
    BlockUndoRecord, BlockUndoStore, last_block, AsOf, ChainTransactions, CheckPointV2Store, StateChanges, Waiting,
    CheckTmpStore, CodeStore, CommonDataBaseStore, CommonStore, ContractStateStore, ContractStore,
    DelegatedResourceAccountIndexStore, DelegatedResourceStore, DelegationStore,
    comparator_for_store, market_order_price_comparator, DynamicPropertiesStore, SchemaVersionError, ExchangeStore, ExchangeV2Store,
    IncrementalMerkleTreeStore, MarketAccountStore, MarketOrderStore, MarketPairPriceToOrderStore,
    MarketPairToPriceStore, MARKET_ORDER_PRICE_COMPARATOR_NAME, MARKET_PAIR_PRICE_TO_ORDER_DB_NAME,
    NullifierStore, ProposalStore, proposal_parameter_order, RecentBlockStore, RecentTransactionStore,
    RewardViStore, RowName, RowNames, SectionBloomStore, SlotKeys, StorageRowStore, StoreError, StoredTransaction,
    is_result_of, results_of_block, TransactionCacheStore, TransactionHistoryStore, TransactionRetStore, TransactionStore, TreeBlockIndexStore,
    UndoEntry, UndoStoreId, VotesStore, WitnessScheduleStore, WitnessStore, ZkProofStore, DEFAULT_BROKERAGE, REMARK,
    V1_FROM_PREFIX, V1_TO_PREFIX, V2_FROM_PREFIX, V2_PREFIX_LOCKED, V2_PREFIX_UNLOCKED,
    V2_TO_PREFIX,
};

/// Block height at which java-tron's `ENERGY_LIMIT_HARD_FORK` activates on
/// mainnet (java `CommonParameter.blockNumForEnergyLimit`, default `4727890`).
pub const ENERGY_LIMIT_HARD_FORK_BLOCK: i64 = 4_727_890;

/// Whether `ENERGY_LIMIT_HARD_FORK` is active for the transaction currently
/// being executed.
///
/// java resolves this through `ReceiptCapsule.checkForEnergyLimit`, which
/// compares the *persisted* head (`getLatestBlockHeaderNumber`) against
/// [`ENERGY_LIMIT_HARD_FORK_BLOCK`]. The head pointer is advanced only after
/// every transaction in a block has been applied, so while block `N` executes
/// the store still reads `N - 1`. Callers must therefore use this helper rather
/// than the number of the block being applied, which would activate the fork
/// one block early.
pub fn energy_limit_hard_fork_active(dyn_props: &DynamicPropertiesStore) -> bool {
    // An explicitly isolated private ledger starts at today's protocol without
    // fabricating historical block height. Ordinary builds ignore this marker.
    #[cfg(feature = "private-network")]
    if dyn_props.get_long(b"PRIVATE_PROTOCOL_VERSION") == Some(BLOCK_VERSION as i64) {
        return true;
    }
    dyn_props.latest_block_header_number().unwrap_or(0) >= ENERGY_LIMIT_HARD_FORK_BLOCK
}

/// [`energy_limit_hard_fork_active`], a failed read returned.
pub fn try_energy_limit_hard_fork_active(dyn_props: &DynamicPropertiesStore) -> Result<bool, StoreError> {
    #[cfg(feature = "private-network")]
    if dyn_props.try_get_long(b"PRIVATE_PROTOCOL_VERSION")? == Some(BLOCK_VERSION as i64) {
        return Ok(true);
    }
    Ok(dyn_props.try_latest_block_header_number()?.unwrap_or(0) >= ENERGY_LIMIT_HARD_FORK_BLOCK)
}

pub use tidesdb_backend::{TidesCompression, TidesDbBackend, TidesDbOptions, TidesWalSync};

pub use provider::{KvEngine, KvProvider};
