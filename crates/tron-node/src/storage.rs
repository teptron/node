//! Configured per-store KV provider opener.
//!
//! Each chainbase store lives in its own subdirectory under
//! `data_dir/database/<store_name>/`. This module opens every one we
//! need and returns the bundle so the rest of the node can wire
//! it into executor + RPC handles.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tron_chainbase::{
    dynamic_properties_keys as keys, BlockIndexStore, BlockUndoStore, DynamicPropertiesStore, KvBackend,
    RocksDbError, StoreError, UndoStoreId,
};
use tron_types::BlockId;

/// Every on-disk backend the node needs. `Arc<dyn KvBackend>` so
/// each store can be shared between the executor and the RPC server
/// without re-opening.
#[derive(Clone)]
pub struct OpenedStores {
    lock: Option<Arc<tron_chainbase::DataDirLock>>,
    pub accounts: Arc<dyn KvBackend>,
    pub witnesses: Arc<dyn KvBackend>,
    pub votes: Arc<dyn KvBackend>,
    pub delegation: Arc<dyn KvBackend>,
    pub delegated_resources: Arc<dyn KvBackend>,
    pub dyn_props: Arc<dyn KvBackend>,
    pub proposals: Arc<dyn KvBackend>,
    pub name_index: Arc<dyn KvBackend>,
    pub id_index: Arc<dyn KvBackend>,
    pub asset_v1: Arc<dyn KvBackend>,
    pub asset_v2: Arc<dyn KvBackend>,
    pub account_asset: Arc<dyn KvBackend>,
    pub contracts: Arc<dyn KvBackend>,
    pub abi: Arc<dyn KvBackend>,
    pub exchange_v1: Arc<dyn KvBackend>,
    pub exchange_v2: Arc<dyn KvBackend>,
    pub market_orders: Arc<dyn KvBackend>,
    pub nullifiers: Arc<dyn KvBackend>,
    pub merkle_trees: Arc<dyn KvBackend>,
    pub code: Arc<dyn KvBackend>,
    pub storage_row: Arc<dyn KvBackend>,
    pub contract_state: Arc<dyn KvBackend>,
    pub block_index: Arc<dyn KvBackend>,
    pub blocks: Arc<dyn KvBackend>,
    pub transactions: Arc<dyn KvBackend>,
    pub tx_history: Arc<dyn KvBackend>,
    /// `transactionRetStore` — per-block `TransactionRet` (the list of
    /// `TransactionInfo` receipts, block-num keyed, java-tron layout).
    /// Read by the address-history indexer's backfill (a snapshot that
    /// includes it makes TRC20/internal history derivable without
    /// re-execution); written at block commit when `[index]` is
    /// enabled. Append-only, KhaosDb owns reorg semantics (the reorg
    /// reapply path overwrites the block-num key with the new chain's
    /// receipts).
    pub transaction_ret: Arc<dyn KvBackend>,
    pub delegated_resource_account_index: Arc<dyn KvBackend>,
    pub market_account: Arc<dyn KvBackend>,
    pub market_pair_to_price: Arc<dyn KvBackend>,
    pub market_pair_price_to_order: Arc<dyn KvBackend>,
    pub balance_trace: Arc<dyn KvBackend>,
    pub witness_schedule: Arc<dyn KvBackend>,
    /// `reward-vi` — java-tron's background-computed legacy-reward
    /// accumulator (`RewardViCalService`, merkle-pinned). READ-ONLY for
    /// us: consulted by reward settlement/queries for voters whose
    /// window predates the new reward algorithm (`ALLOW_OLD_REWARD_OPT`).
    pub reward_vi: Arc<dyn KvBackend>,
    /// Per-block undo log, from which a reorg rolls the state back.
    /// On a fresh node this starts empty; every block applied via the
    /// SyncDriver writes a record here. Pruned beyond the reorg horizon.
    pub block_undo: BlockUndoStore,
    /// `common-database` — java-tron's misc store, holds
    /// `LATEST_PBFT_BLOCK_NUM` written by `PbftMessageAction.action()`
    /// on every commit-threshold crossing. Read by block explorers
    /// and oracles for finality proof.
    pub common_database: Arc<dyn KvBackend>,
    /// `common` — distinct from `common-database`. Generic byte-keyed
    /// kv store used for one-off node-local state. The discovery
    /// `NodePersistService` writes the persisted peer set here under
    /// the `peers` key (wire-compatible with java-tron's `DBNodes`).
    pub common: Arc<dyn KvBackend>,
    /// Mempool restart persistence — `tx_id → raw_bytes` of every
    /// accepted pending tx. Not in java-tron (its pending
    /// queue is volatile). The mempool reloads from this store at
    /// startup so reboots don't drop work waiting to be included.
    pub mempool: Arc<dyn KvBackend>,
}

/// java-tron's RocksDB stores directory name (`storage.db.directory`, default
/// `database`). We match it exactly, so a java-tron mainnet snapshot extracted
/// straight into the node's data dir is used in place with no rename/import
/// step, and fresh nodes lay out identically.
pub(crate) const DB_DIR: &str = "database";

/// The directory holding the RocksDB stores under `data_dir` — always
/// `<data_dir>/database`, matching java-tron.
pub(crate) fn resolve_db_root(data_dir: &Path) -> PathBuf {
    data_dir.join(DB_DIR)
}

/// The lock of `data_dir`, for a run that does more in it than open its stores.
pub(crate) fn lock_data_dir(data_dir: &Path) -> Result<tron_chainbase::DataDirLock, StorageError> {
    tron_chainbase::DataDirLock::take(data_dir)
        .map_err(|source| StorageError::Lock { path: data_dir.to_path_buf(), source })
}

/// A data directory whose database lies aside, because an import was cut while
/// it replaced it, is no empty one to begin a chain in.
pub(crate) fn refuse_a_cut_replacement(data_dir: &Path) -> Result<(), StorageError> {
    match tron_chainbase::cut_replacement(data_dir) {
        Some(what) if !resolve_db_root(data_dir).exists() => Err(StorageError::Incomplete(what)),
        _ => Ok(()),
    }
}

/// A data directory in which assisted sync has not finished a change, or a change of branch
/// was cut, for one who will not finish it.
pub(crate) fn refuse_an_unfinished_change(data_dir: &Path) -> Result<(), StorageError> {
    crate::assisted_sync::journal::refuse_unfinished(&data_dir.join("assisted-sync"), None)
        .and_then(|()| crate::cut_change::refuse(data_dir))
        .map_err(StorageError::Unfinished)
}

impl OpenedStores {
    /// Open every store under `data_dir/database/` (java-tron's layout).
    /// Creates the subtree if
    /// missing. Each store is independent — they don't share a single
    /// RocksDB column family because java-tron uses separate
    /// directories and we mirror that layout 1:1.
    ///
    /// Uses RocksDB defaults. For tuned settings (write buffer,
    /// max-open-files), use [`open_tuned`].
    pub fn open(data_dir: &Path) -> Result<Self, StorageError> {
        Self::open_inner(data_dir, None)
    }

    /// Open every store with operator-tuned RocksDB knobs. Plumbed
    /// from `StorageConfig` in the daemon config.
    pub fn open_tuned(
        data_dir: &Path,
        write_buffer_mb: usize,
        max_open_files: i32,
    ) -> Result<Self, StorageError> {
        Self::open_inner(data_dir, Some((write_buffer_mb, max_open_files)))
    }

    fn open_inner(data_dir: &Path, tuning: Option<(usize, i32)>) -> Result<Self, StorageError> {
        let provider = tron_chainbase::KvProvider {
            rocks_tuning: tuning,
            ..Default::default()
        };
        Self::open_with_provider(data_dir, &provider)
    }

    pub fn open_configured(
        data_dir: &Path,
        config: &crate::config::StorageConfig,
    ) -> Result<Self, StorageError> {
        Self::open_with_provider(data_dir, &config.provider()?)
    }

    /// Nobody else works in `data_dir` for as long as the stores are open. For the
    /// commands: a running node opens them by itself.
    pub fn open_with_provider(
        data_dir: &Path,
        provider: &tron_chainbase::KvProvider,
    ) -> Result<Self, StorageError> {
        let lock = lock_data_dir(data_dir)?;
        refuse_a_cut_replacement(data_dir)?;
        refuse_an_unfinished_change(data_dir)?;
        let mut stores = Self::open_locked(data_dir, provider)?;
        stores.lock = Some(Arc::new(lock));
        Ok(stores)
    }

    /// [`open_with_provider`](Self::open_with_provider) for one who has the lock
    /// of `data_dir`.
    pub(crate) fn open_locked(
        data_dir: &Path,
        provider: &tron_chainbase::KvProvider,
    ) -> Result<Self, StorageError> {
        // Tests open many store sets side by side in one process: together about
        // a thousand descriptors, the usual soft limit. The daemon raises the
        // limit at startup; a test process does it with its first store set.
        #[cfg(test)]
        {
            static RAISED: std::sync::Once = std::sync::Once::new();
            RAISED.call_once(crate::runtime::raise_fd_limit);
        }
        provider.validate()?;
        refuse_a_cut_replacement(data_dir)?;
        let db_root = resolve_db_root(data_dir);
        std::fs::create_dir_all(&db_root).map_err(|e| StorageError::Io {
            path: db_root.clone(),
            source: e,
        })?;

        // Preflight all existing store directories before any schema stamp.
        for entry in std::fs::read_dir(&db_root).map_err(|e| StorageError::Io {
            path: db_root.clone(),
            source: e,
        })? {
            let entry = entry.map_err(|e| StorageError::Io {
                path: db_root.clone(),
                source: e,
            })?;
            if entry.path().is_dir() {
                provider.check_path(&entry.path())?;
            }
        }
        // A converted execution-only dataset is useful for benchmarks, but
        // cannot serve as a full node. Refuse it before creating absent stores
        // or stamping schema metadata. Fresh data dirs have no persisted head.
        let properties_path = db_root.join("properties");
        if properties_path.join("CURRENT").exists() || properties_path.join("MANIFEST").exists() {
            let properties = provider.open(&properties_path, "properties")?;
            let dp = tron_chainbase::DynamicPropertiesStore::new(properties);
            if dp.latest_block_header_number().unwrap_or(0) > 0 {
                for name in ["block", "block-index"] {
                    let path = db_root.join(name);
                    let marker = match provider.engine {
                        tron_chainbase::KvEngine::Rocksdb => "CURRENT",
                        tron_chainbase::KvEngine::Tidesdb => "MANIFEST",
                    };
                    if !path.join(marker).is_file() {
                        return Err(StorageError::Incomplete(format!(
                            "persisted execution state is missing {name}; an execution-only conversion is not a complete node database"
                        )));
                    }
                }
            }
        }
        let open = |name: &str| {
            provider
                .open(&db_root.join(name), name)
                .map_err(StorageError::Kv)
        };

        let accounts = open("account")?;
        let witnesses = open("witness")?;
        let votes = open("votes")?;
        let delegation = open("delegation")?;
        let delegated_resources = open("DelegatedResource")?;
        let dyn_props = open("properties")?;
        // Schema-version gate: stamp a fresh / pre-versioning DB,
        // or refuse to open one written by an incompatible future schema
        // rather than silently mis-decoding it.
        {
            let dp = tron_chainbase::DynamicPropertiesStore::new(dyn_props.clone());
            dp.check_or_stamp_schema_version().map_err(|e| match e {
                tron_chainbase::SchemaVersionError::Other(found) => StorageError::SchemaVersion {
                    found,
                    expected: tron_chainbase::DynamicPropertiesStore::CURRENT_SCHEMA_VERSION,
                },
                tron_chainbase::SchemaVersionError::Store(e) => StorageError::Store(e),
            })?;
        }
        let proposals = open("proposal")?;
        // java-tron: AccountIndexStore (names) is "account-index",
        // AccountIdIndexStore (ids) is "accountid-index".
        let name_index = open("account-index")?;
        let id_index = open("accountid-index")?;
        let asset_v1 = open("asset-issue")?;
        let asset_v2 = open("asset-issue-v2")?;
        let contracts = open("contract")?;
        let abi = open("abi")?;
        let exchange_v1 = open("exchange")?;
        let exchange_v2 = open("exchange-v2")?;
        let market_orders = open("market_order")?;
        let nullifiers = open("nullifier")?;
        let merkle_trees = open("IncrementalMerkleTree")?;
        let code = open("code")?;
        let storage_row = open("storage-row")?;
        let contract_state = open("contract-state")?;
        let delegated_resource_account_index = open("DelegatedResourceAccountIndex")?;
        let market_account = open("market_account")?;
        let market_pair_to_price = open("market_pair_to_price")?;
        let market_pair_price_to_order = open("market_pair_price_to_order")?;
        let balance_trace = open("balance-trace")?;
        let witness_schedule = open("witness_schedule")?;
        let reward_vi = open("reward-vi")?;

        Ok(Self {
            accounts,
            witnesses,
            votes,
            delegation,
            delegated_resources,
            dyn_props,
            proposals,
            name_index,
            id_index,
            asset_v1,
            asset_v2,
            // TRC10 balances of asset-optimized accounts, as in java-tron:
            // execution keeps them inline in `Account.asset_v2` and the block
            // commit splits them out to rows here (undo-logged, in the same
            // checkpoint manifest as the account row). Readers merge them
            // back (`import_all_asset`, RPC getAccount). Written only by the
            // undo/checkpoint commit.
            account_asset: open("account-asset")?,
            contracts,
            abi,
            exchange_v1,
            exchange_v2,
            market_orders,
            nullifiers,
            merkle_trees,
            code,
            storage_row,
            contract_state,
            block_index: open("block-index")?,
            blocks: open("block")?,
            transactions: open("trans")?,
            tx_history: open("transactionHistoryStore")?,
            // camelCase trap: java-tron names this one (and the history
            // store above) in camelCase, unlike every kebab-case store.
            transaction_ret: open(tron_chainbase::TransactionRetStore::DB_NAME)?,
            delegated_resource_account_index,
            market_account,
            market_pair_to_price,
            market_pair_price_to_order,
            balance_trace,
            witness_schedule,
            reward_vi,
            block_undo: BlockUndoStore::new(open("block-undo")?),
            common_database: open("common-database")?,
            common: open("common")?,
            mempool: open("mempool")?,
            lock: None,
        })
    }

    /// Empty stores in memory.
    #[cfg(test)]
    pub(crate) fn in_memory() -> Self {
        fn mem() -> Arc<dyn KvBackend> {
            Arc::new(tron_chainbase::MemBackend::new())
        }
        OpenedStores {
            accounts: mem(),
            witnesses: mem(),
            votes: mem(),
            delegation: mem(),
            delegated_resources: mem(),
            dyn_props: mem(),
            proposals: mem(),
            name_index: mem(),
            id_index: mem(),
            asset_v1: mem(),
            asset_v2: mem(),
            account_asset: mem(),
            contracts: mem(),
            abi: mem(),
            exchange_v1: mem(),
            exchange_v2: mem(),
            market_orders: mem(),
            nullifiers: mem(),
            merkle_trees: mem(),
            code: mem(),
            storage_row: mem(),
            contract_state: mem(),
            block_index: mem(),
            blocks: mem(),
            transactions: mem(),
            tx_history: mem(),
            transaction_ret: mem(),
            delegated_resource_account_index: mem(),
            market_account: mem(),
            market_pair_to_price: mem(),
            market_pair_price_to_order: mem(),
            balance_trace: mem(),
            witness_schedule: mem(),
            reward_vi: mem(),
            block_undo: tron_chainbase::BlockUndoStore::new(mem()),
            common_database: mem(),
            common: mem(),
            mempool: mem(),
            lock: None,
        }
    }

    /// Map a java-tron store directory name to the open backend, using
    /// the exact `@Value("…")` dbName each store carries in java's
    /// `ChainBaseManager`. Returns `None` for a name this node does not
    /// open ([`tron_chainbase::UNUSED_STORE_NAMES`]).
    ///
    /// The resolver is the single bridge from a java-format checkpoint
    /// (`tmp` / `checkpoint/<ts>`) row's `db_name` to the destination
    /// backend during [`crate::snapshot_import`] replay; it must stay in
    /// lockstep with the dbNames passed to `open` in
    /// [`Self::open_inner`].
    pub fn backend_for_store_name(&self, name: &str) -> Option<Arc<dyn KvBackend>> {
        let be = match name {
            "account" => &self.accounts,
            "account-asset" => &self.account_asset,
            "witness" => &self.witnesses,
            "votes" => &self.votes,
            "delegation" => &self.delegation,
            "DelegatedResource" => &self.delegated_resources,
            "DelegatedResourceAccountIndex" => &self.delegated_resource_account_index,
            "properties" => &self.dyn_props,
            "proposal" => &self.proposals,
            "account-index" => &self.name_index,
            "accountid-index" => &self.id_index,
            "asset-issue" => &self.asset_v1,
            "asset-issue-v2" => &self.asset_v2,
            "contract" => &self.contracts,
            "abi" => &self.abi,
            "exchange" => &self.exchange_v1,
            "exchange-v2" => &self.exchange_v2,
            "market_order" => &self.market_orders,
            "market_account" => &self.market_account,
            "market_pair_to_price" => &self.market_pair_to_price,
            "market_pair_price_to_order" => &self.market_pair_price_to_order,
            "nullifier" => &self.nullifiers,
            "IncrementalMerkleTree" => &self.merkle_trees,
            "code" => &self.code,
            "storage-row" => &self.storage_row,
            "contract-state" => &self.contract_state,
            "block-index" => &self.block_index,
            "block" => &self.blocks,
            "trans" => &self.transactions,
            "transactionHistoryStore" => &self.tx_history,
            "transactionRetStore" => &self.transaction_ret,
            "balance-trace" => &self.balance_trace,
            "witness_schedule" => &self.witness_schedule,
            "reward-vi" => &self.reward_vi,
            "common-database" => &self.common_database,
            "common" => &self.common,
            "block-undo" => self.block_undo.backend(),
            "mempool" => &self.mempool,
            _ => return None,
        };
        Some(be.clone())
    }

    /// java `ChainBaseManager`: the node runs a LITE dataset when the
    /// lowest block in `block-index` is above 1 — the history below it
    /// was pruned (`admin db lite` / java's LiteFullNodeTool split).
    /// Export all open ledger stores; peer/mempool state belongs to this process.
    pub fn export_checkpoints(&self, destination: &Path) -> Result<(), String> {
        std::fs::create_dir_all(destination).map_err(|e| e.to_string())?;
        for name in [
            "account",
            "account-asset",
            "witness",
            "votes",
            "delegation",
            "DelegatedResource",
            "DelegatedResourceAccountIndex",
            "properties",
            "proposal",
            "accountid-index",
            "account-index",
            "asset-issue",
            "asset-issue-v2",
            "contract",
            "abi",
            "exchange",
            "exchange-v2",
            "market_order",
            "market_account",
            "market_pair_to_price",
            "market_pair_price_to_order",
            "nullifier",
            "IncrementalMerkleTree",
            "code",
            "storage-row",
            "contract-state",
            "block-index",
            "block",
            "trans",
            "transactionHistoryStore",
            "transactionRetStore",
            "balance-trace",
            "witness_schedule",
            "reward-vi",
            "common-database",
            "block-undo",
        ] {
            let backend = self
                .backend_for_store_name(name)
                .ok_or("checkpoint store missing")?;
            backend
                .checkpoint_to(&destination.join(name))
                .map_err(|e| format!("{name}: {e}"))?;
        }
        Ok(())
    }

    pub fn is_lite_node(&self) -> bool {
        match self.block_index.scan_from(&[], 1) {
            Ok(rows) => match rows.first() {
                Some((key, _)) if key.len() == 8 => {
                    i64::from_be_bytes(key.as_slice().try_into().unwrap_or([0; 8])) > 1
                }
                _ => false,
            },
            Err(_) => false,
        }
    }

    /// Every store a block can change, under the id its undo record has.
    pub fn state_stores(&self) -> Vec<(UndoStoreId, Arc<dyn KvBackend>)> {
        use UndoStoreId as Id;
        vec![
            (Id::Accounts, self.accounts.clone()),
            (Id::Witnesses, self.witnesses.clone()),
            (Id::Votes, self.votes.clone()),
            (Id::Delegation, self.delegation.clone()),
            (Id::DelegatedResources, self.delegated_resources.clone()),
            (Id::DynProps, self.dyn_props.clone()),
            (Id::Proposals, self.proposals.clone()),
            (Id::NameIndex, self.name_index.clone()),
            (Id::IdIndex, self.id_index.clone()),
            (Id::AssetV1, self.asset_v1.clone()),
            (Id::AssetV2, self.asset_v2.clone()),
            (Id::Contracts, self.contracts.clone()),
            (Id::Abi, self.abi.clone()),
            (Id::ExchangeV1, self.exchange_v1.clone()),
            (Id::ExchangeV2, self.exchange_v2.clone()),
            (Id::MarketOrders, self.market_orders.clone()),
            (Id::MarketAccount, self.market_account.clone()),
            (Id::AccountAsset, self.account_asset.clone()),
            (Id::Nullifiers, self.nullifiers.clone()),
            (Id::MerkleTrees, self.merkle_trees.clone()),
            (Id::Code, self.code.clone()),
            (Id::StorageRow, self.storage_row.clone()),
            (Id::ContractState, self.contract_state.clone()),
            (Id::BlockIndex, self.block_index.clone()),
            (Id::WitnessSchedule, self.witness_schedule.clone()),
            (
                Id::DelegatedResourceAccountIndex,
                self.delegated_resource_account_index.clone(),
            ),
        ]
    }

    /// Which transactions the chain has.
    pub fn chain_transactions(&self) -> tron_chainbase::ChainTransactions {
        tron_chainbase::ChainTransactions::new(
            self.transactions.clone(),
            self.blocks.clone(),
            self.block_index.clone(),
        )
    }

    /// Build the `StateBackends` handle for the executor.
    pub fn to_state_backends(&self) -> tron_executor::StateBackends {
        // Install the process-wide account-asset backend (java-tron's static
        // `AssetUtil.accountAssetStore`, set at ChainBaseManager init) so the
        // asset actuators can merge an optimized account's TRC10 balances on
        // read. Set-once / idempotent; harmless in tests (they hold no
        // asset-optimized accounts, so the merge is a no-op).
        tron_chainbase::set_account_asset_backend(self.account_asset.clone());
        tron_executor::StateBackends {
            accounts: self.accounts.clone(),
            witnesses: self.witnesses.clone(),
            votes: self.votes.clone(),
            delegation: self.delegation.clone(),
            delegated_resources: self.delegated_resources.clone(),
            delegated_resource_account_index: Some(self.delegated_resource_account_index.clone()),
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
            merkle_trees: Some(self.merkle_trees.clone()),
            code: Some(self.code.clone()),
            storage_row: Some(self.storage_row.clone()),
            contract_state: Some(self.contract_state.clone()),
            chain: Some(self.chain_transactions()),
            block_index: Some(self.block_index.clone()),
            witness_schedule: Some(self.witness_schedule.clone()),
            reward_vi: Some(self.reward_vi.clone()),
            account_asset: Some(self.account_asset.clone()),
        }
    }

    /// Build a fully-stocked `RpcState`. Plumbs every store the RPC
    /// methods know how to consult, so `eth_*`, `getAccount`, and
    /// friends all work without further wiring. `leadership` tells every server whether the
    /// stores have failed.
    pub fn to_rpc_state(&self, chain_id: u64, leadership: &crate::sync::SyncLeadership) -> tron_rpc::RpcState {
        let may_read = leadership.may_read();
        tron_rpc::RpcState::new(
            self.accounts.clone(),
            self.blocks.clone(),
            self.block_index.clone(),
            self.transactions.clone(),
            self.dyn_props.clone(),
            chain_id,
        )
        .with_evm_stores(self.code.clone(), self.storage_row.clone())
        .with_governance_stores(
            self.witnesses.clone(),
            self.delegation.clone(),
            self.delegated_resources.clone(),
            self.proposals.clone(),
            self.asset_v2.clone(),
            self.exchange_v2.clone(),
        )
        .with_reward_vi(self.reward_vi.clone())
        .with_tx_history(self.tx_history.clone())
        .with_transaction_ret(self.transaction_ret.clone())
        .with_account_id_index(self.id_index.clone())
        .with_contract_stores(self.contracts.clone(), self.abi.clone())
        .with_delegated_resource_account_index(self.delegated_resource_account_index.clone())
        .with_market_stores(
            self.market_orders.clone(),
            self.market_account.clone(),
            self.market_pair_to_price.clone(),
            self.market_pair_price_to_order.clone(),
        )
        .with_balance_trace(self.balance_trace.clone())
        .with_assets_v1(self.asset_v1.clone())
        .with_account_assets(self.account_asset.clone())
        .with_nullifiers(self.nullifiers.clone())
        .with_eth_call_backends(tron_rpc::EthCallBackends {
            accounts: self.accounts.clone(),
            code: self.code.clone(),
            storage: self.storage_row.clone(),
            witnesses: self.witnesses.clone(),
            votes: self.votes.clone(),
            contract_state: self.contract_state.clone(),
            dyn_props: self.dyn_props.clone(),
            delegated_resources: self.delegated_resources.clone(),
            delegation: self.delegation.clone(),
            contracts: self.contracts.clone(),
            block_index: Some(self.block_index.clone()),
        })
        .with_final_state(self.block_undo.clone(), self.state_stores())
        .with_may_read(may_read)
        .with_contract_check(crate::mempool_validator::contract_check(&self.to_state_backends()))
        // The mempool is attached by `runtime::run`, which shares a `TxMempool`
        // with the sync driver.
    }
}

/// [`tron_chainbase::last_block`], the one rule of what the last block is.
pub(crate) fn last_block(
    settings: &DynamicPropertiesStore,
    index: Option<&Arc<dyn KvBackend>>,
) -> Result<Option<BlockId>, StorageError> {
    tron_chainbase::last_block(settings, index).map_err(|e| match e {
        StoreError::Incomplete(what) => StorageError::Incomplete(what),
        e => e.into(),
    })
}

/// [`tron_chainbase::ChainTransactions::oldest_needed`] for whoever deletes blocks: it follows
/// from the final height, and one that is lost or is no height is an error.
pub(crate) fn oldest_needed(
    chain: &tron_chainbase::ChainTransactions,
    settings: &DynamicPropertiesStore,
) -> Result<Option<i64>, StorageError> {
    if last_block(settings, None)?.is_some() {
        heights(settings)?;
    }
    Ok(chain.oldest_needed(settings)?)
}

/// A chain without a last block has no other than its genesis block. The keys of the blocks, and
/// of their index, begin with the height, so the first from 1 on is one above the genesis block.
fn nothing_above_genesis(blocks: &Arc<dyn KvBackend>) -> Result<(), StorageError> {
    if !blocks.scan_from(&1i64.to_be_bytes(), 1)?.is_empty() {
        return Err(StorageError::Incomplete("there are blocks above the genesis block, but no head".into()));
    }
    Ok(())
}

/// [`last_block`], asked at a start, before anything is written: either store of the blocks may
/// have lost what the other has, so without a last block both are looked at. While the node runs
/// the blocks themselves say nothing: one is stored before it is judged.
pub(crate) fn last_block_at_start(stores: &OpenedStores) -> Result<Option<BlockId>, StorageError> {
    let last = last_block(&DynamicPropertiesStore::new(stores.dyn_props.clone()), Some(&stores.block_index))?;
    if last.is_none() {
        nothing_above_genesis(&stores.blocks)?;
    }
    Ok(last)
}

/// What a chain that has begun must have, or the slot of its next block and its next maintenance are not
/// known. Asked before the start gives the settings that are not there their defaults: the time 0 and
/// the flag 0 would then pass for the state of the chain. A head that is only pretended has no name
/// in the index, and nothing is built on it.
pub(crate) fn refuse_a_chain_without_its_slot(stores: &OpenedStores) -> Result<(), StorageError> {
    use tron_chainbase::dynamic_properties_keys as keys;
    let Some(last) = last_block_at_start(stores)?.filter(|last| last.num() > 0) else { return Ok(()) };
    match BlockIndexStore::new(stores.block_index.clone()).get(last.num() as i64) {
        Ok(named) if named == last => {}
        Ok(_) | Err(StoreError::NotFound) => return Ok(()),
        Err(e) => return Err(e.into()),
    }
    let lost = |what: &str| Err(StorageError::Incomplete(format!("the last block is {}, but {what} is not there", last.num())));
    let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
    for key in [keys::LATEST_BLOCK_HEADER_TIMESTAMP, keys::STATE_FLAG, keys::NEXT_MAINTENANCE_TIME] {
        if settings.try_get_bytes(key)?.is_none() {
            return lost(&format!("the setting {}", String::from_utf8_lossy(key)));
        }
    }
    let schedule = tron_chainbase::WitnessScheduleStore::new(stores.witness_schedule.clone()).load_active()?;
    if schedule.unwrap_or_default().is_empty() { lost("the schedule of witnesses") } else { Ok(()) }
}

/// [`last_block`], and the index of blocks names that very block at its height. Asked before a
/// block is taken or made: one that goes on from another block would tear the chain. A name is
/// written before its block is executed, so also a last block whose commit is under way has it.
/// Above the last block the index may name the next one already, which says nothing here.
pub(crate) fn named_last_block(
    settings: &DynamicPropertiesStore,
    index: Option<&Arc<dyn KvBackend>>,
) -> Result<Option<BlockId>, StorageError> {
    let last = last_block(settings, index)?;
    if let (Some(id), Some(index)) = (last, index) {
        let named = match BlockIndexStore::new(index.clone()).get(id.num() as i64) {
            Ok(named) => Some(named),
            Err(StoreError::NotFound) => None,
            Err(e) => return Err(e.into()),
        };
        if named != Some(id) {
            let named = named.map_or_else(|| "no block".into(), |named| hex::encode(named.as_bytes()));
            let id = hex::encode(id.as_bytes());
            return Err(StorageError::Incomplete(format!("the head is {id}, but the index has {named} at its height")));
        }
    }
    Ok(last)
}

/// A height among the settings. Which blocks are taken back, removed or given away as final
/// follows from it.
fn height(settings: &DynamicPropertiesStore, key: &[u8], what: &str) -> Result<Option<i64>, StorageError> {
    settings.try_height(key, what).map_err(|e| match e {
        StoreError::Incomplete(why) => StorageError::Incomplete(why),
        e => e.into(),
    })
}

/// The height of the last block as it is stored.
pub(crate) fn head_height(settings: &DynamicPropertiesStore) -> Result<Option<i64>, StorageError> {
    height(settings, keys::LATEST_BLOCK_HEADER_NUMBER, "the head's number")
}

/// The height of the final block as it is stored, 0 while no block is final. It is for the
/// caller to see that it is not above the last block ([`heights`]).
pub(crate) fn final_height(settings: &DynamicPropertiesStore) -> Result<i64, StorageError> {
    height(settings, keys::LATEST_SOLIDIFIED_BLOCK_NUM, "the final height")?
        .ok_or_else(|| StorageError::Incomplete("the final height is lost".into()))
}

/// The heights of the last block and of the final one, which is not above it. The final one is
/// read first: both only rise while blocks are taken, so one taken in between is no contradiction.
pub(crate) fn heights(settings: &DynamicPropertiesStore) -> Result<(i64, i64), StorageError> {
    let final_num = final_height(settings)?;
    let last = head_height(settings)?.ok_or_else(|| StorageError::Incomplete("the head's number is lost".into()))?;
    if final_num > last {
        return Err(StorageError::Incomplete(format!("the final height is {final_num}, and the last block {last}")));
    }
    Ok((last, final_num))
}

/// The final height as others are told it. They act for good on what is final, so while it cannot
/// be told it is 0: nothing is said to be. The log has that once, until it is known again.
#[derive(Debug, Default)]
pub(crate) struct FinalToTell(std::sync::atomic::AtomicBool);

impl FinalToTell {
    pub fn read(&self, settings: &DynamicPropertiesStore) -> i64 {
        use std::sync::atomic::Ordering::Relaxed;
        match heights(settings) {
            Ok((_, final_num)) => {
                self.0.store(false, Relaxed);
                final_num
            }
            Err(error) => {
                if !self.0.swap(true, Relaxed) {
                    tracing::error!(%error, "others are told of no final block until its height is known");
                }
                0
            }
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("create dir {path:?}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("lock {path:?}: {source}")]
    Lock { path: PathBuf, source: std::io::Error },
    #[error("open RocksDB {path:?}: {source:?}")]
    Open { path: PathBuf, source: RocksDbError },
    #[error("incomplete node database: {0}")]
    Incomplete(String),
    #[error("{0}")]
    Unfinished(String),
    #[error("store error: {0}")]
    Store(#[from] tron_chainbase::StoreError),
    #[error("kv backend error: {0}")]
    Kv(#[from] tron_chainbase::KvError),
    #[error(
        "incompatible chainbase schema version: on-disk {found}, this binary expects {expected}"
    )]
    SchemaVersion { found: i64, expected: i64 },
}

#[cfg(test)]
mod db_root_tests {
    use super::*;

    #[test]
    fn resolve_db_root_is_java_tron_database_dir() {
        let base = Path::new("/some/data/dir");
        assert_eq!(resolve_db_root(base), base.join("database"));
    }
}

#[cfg(test)]
mod final_state_tests {
    use super::*;

    #[test]
    fn a_read_of_the_final_state_knows_every_store_and_every_write_of_a_block() {
        let dir = tempfile::tempdir().unwrap();
        let stores = OpenedStores::open_tuned(dir.path(), 2, 32).unwrap();
        let known: Vec<_> = stores.state_stores().iter().map(|(id, _)| *id).collect();
        for id in (0..=u8::MAX).map_while(UndoStoreId::from_u8) {
            assert!(known.contains(&id), "{id:?}");
        }
        let state = stores.to_rpc_state(1, &crate::sync::SyncLeadership::new());
        state.dyn_props.save_latest_block_header_number(0);
        state.dyn_props.save_latest_solidified_block_num(0);
        // Whoever applies blocks has a clone of the stores.
        let writer = stores.clone().block_undo;
        let mut reads = 0;
        let answer = tron_rpc::methods::at_final_state(&state, |_| {
            reads += 1;
            if reads < 3 {
                writer.put(1, &Default::default()).unwrap();
            }
            Ok(reads)
        });
        assert_eq!(answer.unwrap(), 3, "read again after each write");
    }

    /// Every server begins with this state. gRPC and a node with a witness add no gate to it.
    #[test]
    fn without_a_gate_a_stopped_node_gives_no_final_state_either() {
        let (stores, leadership) = (OpenedStores::in_memory(), crate::sync::SyncLeadership::new());
        let state = stores.to_rpc_state(1, &leadership);
        state.dyn_props.save_latest_block_header_number(0);
        state.dyn_props.save_latest_solidified_block_num(0);
        let ask = || tron_rpc::methods::at_final_state(&state, |_| Ok(())).map_err(|e| e.message);
        assert_eq!(ask(), Ok(()));
        leadership.halt.set("a test of a failed store");
        assert_eq!(ask(), Err("the stores have failed; the node must be started again".into()));
    }
}

/// A store in memory that does something of its own when it is to be put on disk.
#[cfg(test)]
pub(crate) struct Watched {
    rows: tron_chainbase::MemBackend,
    on_sync: Box<dyn Fn() -> Result<(), tron_chainbase::KvError> + Send + Sync>,
}

#[cfg(test)]
impl Watched {
    pub(crate) fn new(
        on_sync: impl Fn() -> Result<(), tron_chainbase::KvError> + Send + Sync + 'static,
    ) -> Arc<dyn KvBackend> {
        Arc::new(Self { rows: tron_chainbase::MemBackend::new(), on_sync: Box::new(on_sync) })
    }
}

#[cfg(test)]
impl KvBackend for Watched {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.rows.get(key)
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
    fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
        (self.on_sync)()
    }
}

/// Puts something in the way of the rename a deletion begins with: the checkpoint
/// stays whole, and deleting it fails.
#[cfg(test)]
pub(crate) fn make_undeletable(checkpoints: &tron_chainbase::CheckPointV2, id: tron_chainbase::CheckpointId) {
    std::fs::create_dir_all(checkpoints.root_path().join(format!("{id}.tmp")).join("x")).unwrap();
}

