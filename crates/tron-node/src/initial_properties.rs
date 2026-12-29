//! The settings java-tron writes into every database it opens.
//!
//! The constructor of java's `DynamicPropertiesStore` goes through these rows at
//! every start and writes each one that is absent, with its default;
//! `Manager.init` then adds the marks of the work it does once. So a database of
//! java's has all of them, and this module gives them to one that lacks some: a
//! chain that begins here, or one begun here by a build that wrote fewer.
//!
//! The settings java only reads (`orElse` in its getter: Shanghai, Cancun, the
//! post-quantum schemes, `WITNESS_127_PAY_PER_BLOCK`, …) stay absent, as in its
//! databases, until a proposal writes them.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use tracing::info;
use tron_chainbase::{
    dynamic_properties_keys as keys, fork, AccountStore, DynamicPropertiesStore, KvBackend,
    KvError, WriteOp,
};
use tron_crypto::address::Address;

use crate::config::CommitteeConfig;
use crate::storage::{OpenedStores, StorageError};

const TOTAL_ENERGY_LIMIT: i64 = 50_000_000_000;
const TARGET_RATIO: i64 = 14_400;
const NEW_REWARD_CYCLE: &[u8] = b"NEW_REWARD_ALGORITHM_EFFECTIVE_CYCLE";
const MEMO_FEE_HISTORY: &[u8] = keys::MEMO_FEE_HISTORY;
const AVAILABLE_CONTRACT_TYPE: &[u8] = b"AVAILABLE_CONTRACT_TYPE";
const ACTIVE_DEFAULT_OPERATIONS: &[u8] = b"ACTIVE_DEFAULT_OPERATIONS";
const ALLOW_TVM_CONSTANTINOPLE: &[u8] = b"ALLOW_TVM_CONSTANTINOPLE";
const BLACKHOLE_LOCKED: &[u8] = b"SET_BLACKHOLE_ACCOUNT_PERMISSION";

/// Work java does once over an old database and then marks as done. On a chain
/// begun here there is nothing to do: assets have their ids, contracts their
/// separate ABI and the price histories every change since block 0.
const DONE_MARKS: [&[u8]; 6] = [
    b"TOKEN_UPDATE_DONE",
    b"ABI_MOVE_DONE",
    b"ENERGY_PRICE_HISTORY_DONE",
    b"BANDWIDTH_PRICE_HISTORY_DONE",
    BLACKHOLE_LOCKED,
    b"TURKISH_KEY_MIGRATION_DONE",
];

/// java `ByteArray.fromLong` and `fromInt`.
fn long(v: i64) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}
fn int(v: i32) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}
/// The 32 bytes of a set of contract types.
fn contract_types(first: [u8; 6]) -> Vec<u8> {
    let mut all = vec![0; 32];
    all[..6].copy_from_slice(&first);
    all
}

/// Each row of the constructor with its default, in java's order. Those whose
/// value hangs on other rows are settled in [`missing_rows`].
fn defaults(c: &CommitteeConfig, genesis_time: i64) -> Vec<(&'static [u8], Vec<u8>)> {
    vec![
        (b"TOTAL_SIGN_NUM", int(5)),
        (b"ALLOW_MULTI_SIGN", long(c.allow_multi_sign)),
        (b"latest_block_header_timestamp", long(0)),
        (b"latest_block_header_number", long(0)),
        // One byte, until the genesis block puts its id here.
        (b"latest_block_header_hash", vec![0]),
        (b"state_flag", int(0)),
        (b"LATEST_SOLIDIFIED_BLOCK_NUM", long(0)),
        (b"LATEST_PROPOSAL_NUM", long(0)),
        (b"LATEST_EXCHANGE_NUM", long(0)),
        (b"BLOCK_FILLED_SLOTS_INDEX", int(0)),
        (b"TOKEN_ID_NUM", long(1_000_000)),
        (b"TOKEN_UPDATE_DONE", long(0)),
        (b"ABI_MOVE_DONE", long(0)),
        (b"MAX_FROZEN_TIME", int(3)),
        (b"MIN_FROZEN_TIME", int(3)),
        (b"MAX_FROZEN_SUPPLY_NUMBER", int(10)),
        (b"MAX_FROZEN_SUPPLY_TIME", int(3_652)),
        (b"MIN_FROZEN_SUPPLY_TIME", int(1)),
        (b"WITNESS_ALLOWANCE_FROZEN_TIME", int(1)),
        (b"WITNESS_PAY_PER_BLOCK", long(32_000_000)),
        (b"WITNESS_STANDBY_ALLOWANCE", long(115_200_000_000)),
        (b"MAINTENANCE_TIME_INTERVAL", long(21_600_000)),
        (b"ACCOUNT_UPGRADE_COST", long(9_999_000_000)),
        (b"PUBLIC_NET_USAGE", long(0)),
        (b"ONE_DAY_NET_LIMIT", long(57_600_000_000)),
        (b"PUBLIC_NET_LIMIT", long(14_400_000_000)),
        (b"PUBLIC_NET_TIME", long(0)),
        (b"FREE_NET_LIMIT", long(5_000)),
        (b"TOTAL_NET_WEIGHT", long(0)),
        (b"TOTAL_NET_LIMIT", long(43_200_000_000)),
        (b"TOTAL_ENERGY_WEIGHT", long(0)),
        (b"TOTAL_TRON_POWER_WEIGHT", long(0)),
        (b"ALLOW_ADAPTIVE_ENERGY", long(c.allow_adaptive_energy)),
        (b"ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO", long(TARGET_RATIO)),
        (b"TOTAL_ENERGY_LIMIT", long(TOTAL_ENERGY_LIMIT)),
        (b"ENERGY_FEE", long(100)),
        (b"MAX_CPU_TIME_OF_ONE_TX", long(50)),
        (b"CREATE_ACCOUNT_FEE", long(100_000)),
        (b"SHIELDED_TRANSACTION_FEE", long(100_000)),
        (b"SHIELDED_TRANSACTION_CREATE_ACCOUNT_FEE", long(1_000_000)),
        (b"TOTAL_SHIELDED_POOL_VALUE", long(0)),
        (b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT", long(0)),
        (b"CREATE_NEW_ACCOUNT_BANDWIDTH_RATE", long(1)),
        (b"TRANSACTION_FEE", long(10)),
        (b"ASSET_ISSUE_FEE", long(1_024_000_000)),
        (b"UPDATE_ACCOUNT_PERMISSION_FEE", long(100_000_000)),
        (b"MULTI_SIGN_FEE", long(1_000_000)),
        (b"EXCHANGE_CREATE_FEE", long(1_024_000_000)),
        (b"EXCHANGE_BALANCE_LIMIT", long(1_000_000_000_000_000)),
        (b"ALLOW_MARKET_TRANSACTION", long(c.allow_market_transaction)),
        (b"MARKET_SELL_FEE", long(0)),
        (b"MARKET_CANCEL_FEE", long(0)),
        (b"MARKET_QUANTITY_LIMIT", long(1_000_000_000_000_000)),
        (b"ALLOW_TRANSACTION_FEE_POOL", long(c.allow_transaction_fee_pool)),
        (b"TRANSACTION_FEE_POOL", long(0)),
        (b"TOTAL_TRANSACTION_COST", long(0)),
        (b"TOTAL_CREATE_WITNESS_FEE", long(0)),
        (b"TOTAL_CREATE_ACCOUNT_COST", long(0)),
        (b"TOTAL_STORAGE_POOL", long(100_000_000_000_000)),
        (b"TOTAL_STORAGE_TAX", long(0)),
        (b"TOTAL_STORAGE_RESERVED", long(128 * 1024 * 1024 * 1024)),
        (b"STORAGE_EXCHANGE_TAX_RATE", long(10)),
        (b"REMOVE_THE_POWER_OF_THE_GR", long(0)),
        (b"ALLOW_DELEGATE_RESOURCE", long(c.allow_delegate_resource)),
        (b"ALLOW_TVM_TRANSFER_TRC10", long(c.allow_tvm_transfer_trc10)),
        (ALLOW_TVM_CONSTANTINOPLE, long(c.allow_tvm_constantinople)),
        (b"ALLOW_TVM_SOLIDITY_059", long(c.allow_tvm_solidity_059)),
        (b"FORBID_TRANSFER_TO_CONTRACT", long(c.forbid_transfer_to_contract)),
        (AVAILABLE_CONTRACT_TYPE, contract_types([0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x7e])),
        (ACTIVE_DEFAULT_OPERATIONS, contract_types([0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x3e])),
        // The space belongs to the key.
        (b" ALLOW_SAME_TOKEN_NAME", long(c.allow_same_token_name)),
        (b"ALLOW_UPDATE_ACCOUNT_NAME", long(0)),
        (b"ALLOW_CREATION_OF_CONTRACTS", long(c.allow_creation_of_contracts)),
        (b"ALLOW_SHIELDED_TRANSACTION", long(0)),
        (b"ALLOW_SHIELDED_TRC20_TRANSACTION", long(c.allow_shielded_trc20_transaction)),
        (b"ALLOW_TVM_ISTANBUL", long(c.allow_tvm_istanbul)),
        (b"BLOCK_FILLED_SLOTS", vec![b'1'; 128]),
        (b"NEXT_MAINTENANCE_TIME", long(genesis_time)),
        (b"TOTAL_ENERGY_CURRENT_LIMIT", long(TOTAL_ENERGY_LIMIT)),
        (b"TOTAL_ENERGY_TARGET_LIMIT", long(TOTAL_ENERGY_LIMIT / TARGET_RATIO)),
        (b"TOTAL_ENERGY_AVERAGE_USAGE", long(0)),
        (b"ADAPTIVE_RESOURCE_LIMIT_MULTIPLIER", long(1_000)),
        (b"TOTAL_ENERGY_AVERAGE_TIME", long(0)),
        (b"BLOCK_ENERGY_USAGE", long(0)),
        (b"ALLOW_ACCOUNT_STATE_ROOT", long(c.allow_account_state_root)),
        (b"ALLOW_PROTO_FILTER_NUM", long(c.allow_proto_filter_num)),
        (b"CHANGE_DELEGATION", long(c.changed_delegation)),
        (b"ALLOW_PBFT", long(c.allow_pbft)),
        (b"MAX_FEE_LIMIT", long(1_000_000_000)),
        (b"BURN_TRX_AMOUNT", long(0)),
        (b"ALLOW_BLACKHOLE_OPTIMIZATION", long(c.allow_black_hole_optimization)),
        (b"ALLOW_NEW_RESOURCE_MODEL", long(c.allow_new_resource_model)),
        (b"ALLOW_TVM_FREEZE", long(c.allow_tvm_freeze)),
        (b"ALLOW_TVM_VOTE", long(c.allow_tvm_vote)),
        (b"ALLOW_TVM_LONDON", long(c.allow_tvm_london)),
        (b"ALLOW_TVM_COMPATIBLE_EVM", long(c.allow_tvm_compatible_evm)),
        (b"ALLOW_ASSET_OPTIMIZATION", long(c.allow_asset_optimization)),
        (b"ALLOW_ACCOUNT_ASSET_OPTIMIZATION", long(c.allow_account_asset_optimization)),
        (b"ENERGY_PRICE_HISTORY_DONE", long(0)),
        (b"ENERGY_PRICE_HISTORY", b"0:100".to_vec()),
        (b"BANDWIDTH_PRICE_HISTORY_DONE", long(0)),
        (b"BANDWIDTH_PRICE_HISTORY", b"0:10".to_vec()),
        (BLACKHOLE_LOCKED, long(0)),
        (
            b"ALLOW_HIGHER_LIMIT_FOR_MAX_CPU_TIME_OF_ONE_TX",
            long(c.allow_higher_limit_for_max_cpu_time_of_one_tx),
        ),
        // `Long.MAX_VALUE`: the algorithm is not in force.
        (NEW_REWARD_CYCLE, long(i64::MAX)),
        (b"ALLOW_NEW_REWARD", long(c.allow_new_reward)),
        (b"MEMO_FEE", long(c.memo_fee)),
        (MEMO_FEE_HISTORY, format!("0:{}", c.memo_fee).into_bytes()),
        (b"ALLOW_DELEGATE_OPTIMIZATION", long(c.allow_delegate_optimization)),
        (b"UNFREEZE_DELAY_DAYS", long(c.unfreeze_delay_days)),
        (
            b"ALLOW_OPTIMIZED_RETURN_VALUE_OF_CHAIN_ID",
            long(c.allow_optimized_return_value_of_chain_id),
        ),
        (b"ALLOW_DYNAMIC_ENERGY", long(c.allow_dynamic_energy)),
        (b"DYNAMIC_ENERGY_THRESHOLD", long(c.dynamic_energy_threshold)),
        (b"DYNAMIC_ENERGY_INCREASE_FACTOR", long(c.dynamic_energy_increase_factor)),
        (b"DYNAMIC_ENERGY_MAX_FACTOR", long(c.dynamic_energy_max_factor)),
    ]
}

/// Settings java leaves out of the database and takes from its configuration for
/// as long as they are absent. This node reads the database alone, so a chain
/// that begins with one of them in force has its row.
fn configured_from_genesis(c: &CommitteeConfig) -> [(&'static [u8], i64); 7] {
    [
        (b"ALLOW_TVM_SHANGHAI", c.allow_tvm_shanghai),
        (b"ALLOW_OLD_REWARD_OPT", c.allow_old_reward_opt),
        (b"ALLOW_ENERGY_ADJUSTMENT", c.allow_energy_adjustment),
        (b"ALLOW_STRICT_MATH", c.allow_strict_math),
        (b"CONSENSUS_LOGIC_OPTIMIZATION", c.consensus_logic_optimization),
        (b"ALLOW_TVM_CANCUN", c.allow_tvm_cancun),
        (b"ALLOW_TVM_BLOB", c.allow_tvm_blob),
    ]
}

/// What a start has to write into `stored`, the store of settings: nothing if it
/// has every row. `fresh` says that the chain is only about to begin.
fn missing_rows(
    stored: &Arc<dyn KvBackend>,
    c: &CommitteeConfig,
    genesis_time: i64,
    fresh: bool,
) -> Result<BTreeMap<Vec<u8>, Vec<u8>>, KvError> {
    let dp = DynamicPropertiesStore::new(stored.clone());
    let mut rows = BTreeMap::new();
    for (key, value) in defaults(c, genesis_time) {
        if stored.get(key)?.is_none() {
            rows.insert(key.to_vec(), value);
        }
    }
    let absent = |rows: &BTreeMap<Vec<u8>, Vec<u8>>, key: &[u8]| rows.contains_key(key);

    // `saveTotalEnergyLimit` sets the target with the limit, whatever it was; a
    // limit that is there gives the two others.
    if absent(&rows, keys::TOTAL_ENERGY_LIMIT) {
        let target = TOTAL_ENERGY_LIMIT / dp.adaptive_resource_limit_target_ratio().max(1);
        rows.insert(keys::TOTAL_ENERGY_TARGET_LIMIT.to_vec(), long(target));
    } else {
        let limit = dp.total_energy_limit();
        for (key, value) in [
            (keys::TOTAL_ENERGY_CURRENT_LIMIT, limit),
            (keys::TOTAL_ENERGY_TARGET_LIMIT, limit / TARGET_RATIO),
        ] {
            if absent(&rows, key) {
                rows.insert(key.to_vec(), long(value));
            }
        }
    }

    // The first cycle of the new reward algorithm: the current one, if the
    // configuration is what puts it in force.
    if (absent(&rows, b"ALLOW_TVM_VOTE") && c.allow_tvm_vote == 1)
        || (absent(&rows, NEW_REWARD_CYCLE) && c.allow_new_reward_algorithm == 1)
        || (absent(&rows, keys::ALLOW_NEW_REWARD) && c.allow_new_reward == 1)
    {
        rows.insert(NEW_REWARD_CYCLE.to_vec(), long(dp.current_cycle_number()));
    }

    if fresh {
        for (key, value) in configured_from_genesis(c) {
            if value != 0 && stored.get(key)?.is_none() {
                rows.insert(key.to_vec(), long(value));
            }
        }
    }

    // From here on what java's `Manager.init` does after the constructor.
    // `ForkController.init`: the highest version in force, 0 while there is none.
    if dp.latest_fork_version() == 0 {
        let passed = fork::fork_versions().iter().map(|f| f.version).filter(|v| dp.fork_passed(*v));
        rows.insert(keys::VERSION_NUMBER.to_vec(), int(passed.max().unwrap_or(0)));
    }
    // Only a chain begun here has its genesis time in the database. Another's
    // marks stay as they are: this node does not do the work they stand for.
    if fresh || dp.genesis_block_timestamp().is_some() {
        for mark in DONE_MARKS {
            rows.insert(mark.to_vec(), long(1));
        }
    }
    // `updateDynamicStoreByConfig`: this one setting is taken from the
    // configuration at every start, with the contract type it allows.
    if c.allow_tvm_constantinople != 0 {
        rows.insert(ALLOW_TVM_CONSTANTINOPLE.to_vec(), long(c.allow_tvm_constantinople));
        for key in [AVAILABLE_CONTRACT_TYPE, ACTIVE_DEFAULT_OPERATIONS] {
            let mut types = match rows.remove(key) {
                Some(default) => default,
                None => stored.get(key)?.unwrap_or_default(),
            };
            if let Some(byte) = types.get_mut(48 / 8) {
                *byte |= 1 << (48 % 8);
            }
            rows.insert(key.to_vec(), types);
        }
    }

    // What is there already is not written again.
    let mut write = BTreeMap::new();
    for (key, value) in rows {
        if stored.get(&key)?.as_ref() != Some(&value) {
            write.insert(key, value);
        }
    }
    Ok(write)
}

/// Give the database the rows it lacks, all in one synced batch, and say how
/// many. Before the genesis block of a `fresh` chain, or before anything reads
/// the settings of one that is there.
pub(crate) fn complete(
    stores: &OpenedStores,
    data_dir: &Path,
    committee: &CommitteeConfig,
    genesis_time: i64,
    fresh: bool,
) -> Result<usize, StorageError> {
    refuse_a_lost_final_height(&DynamicPropertiesStore::new(stores.dyn_props.clone()))?;
    let rows = missing_rows(&stores.dyn_props, committee, genesis_time, fresh)?;
    if rows.is_empty() {
        return Ok(0);
    }
    if !fresh && rows.contains_key(BLACKHOLE_LOCKED) {
        lock_blackhole(&AccountStore::new(stores.accounts.clone()))?;
        stores.accounts.sync_wal()?;
        // The hash of the state is carried from block to block. It sees every
        // setting, but not that an account changed beside the blocks: made anew.
        match std::fs::remove_dir_all(data_dir.join("commitment")) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                return Err(KvError::Backend(format!("remove the old hash of the state: {e}")).into());
            }
            _ => {}
        }
    }
    let written = rows.len();
    let batch: Vec<_> = rows.into_iter().map(|(key, value)| WriteOp::Put(key, value)).collect();
    stores.dyn_props.write_batch_sync(&batch)?;
    info!(rows = written, "wrote the settings the database did not have");
    Ok(written)
}

/// A chain with blocks has had the height of the final one since its beginning, java's too. If the row is not there it
/// is lost. 0 in its place would say that nothing is final, and the witnesses may say less than it was.
fn refuse_a_lost_final_height(settings: &DynamicPropertiesStore) -> Result<(), StorageError> {
    let last = crate::storage::head_height(settings)?.unwrap_or(0);
    if last > 0 && settings.try_latest_solidified_block_num()?.is_none() {
        let go_on = crate::final_blocks::GO_ON;
        return Err(StorageError::Incomplete(format!("the final height is lost, and the last block is {last}; {go_on}")));
    }
    Ok(())
}

/// The height of the final block, 0 if a chain that has only its genesis block lacks it: the one setting without which
/// no change of branch is judged. For a start that cannot [`complete`] the others.
pub(crate) fn complete_final_height(stores: &OpenedStores) -> Result<(), StorageError> {
    let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
    refuse_a_lost_final_height(&settings)?;
    if settings.try_latest_solidified_block_num()?.is_none() {
        settings.try_save_latest_solidified_block_num(0)?;
    }
    Ok(())
}

/// java `Manager.resetBlackholeAccountPermission`: the owner of the account that
/// takes burned TRX is the zero address, for which nobody has a key.
pub(crate) fn lock_blackhole(accounts: &AccountStore) -> Result<(), tron_chainbase::StoreError> {
    let address = Address::from_raw(tron_types::blackhole_address());
    let Some(mut account) = accounts.get(&address)? else {
        return Ok(());
    };
    let mut nobody = vec![0; 21];
    nobody[0] = 0x41;
    account.owner_permission = Some(tron_proto::Permission {
        r#type: tron_proto::permission::PermissionType::Owner as i32,
        permission_name: "owner".into(),
        threshold: 1,
        keys: vec![tron_proto::Key { address: nobody, weight: 1 }],
        ..Default::default()
    });
    account.active_permission.clear();
    accounts.put(&address, &account)
}

#[cfg(test)]
mod tests;
