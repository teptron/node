//! Proposal actuators: ProposalCreate, ProposalApprove, ProposalDelete.

use tron_chainbase::{
    dynamic_properties_keys, AccountStore, DynamicPropertiesStore, ProposalStore, WitnessStore,
};
use tron_proto::{
    proposal::State as ProposalState, Proposal, ProposalApproveContract, ProposalCreateContract,
    ProposalDeleteContract,
};

use crate::helpers::{address_or, no_account, readable, require_owner};
use crate::transfer::ExecutionResult;
use crate::ActuatorError;

/// 3 days in **milliseconds** — the default proposal voting window
/// (`Constant.DEFAULT_PROPOSAL_EXPIRE_TIME`). The live value is read through
/// [`DynamicPropertiesStore::proposal_expire_time`], which honors proposal #92.
pub const PROPOSAL_EXPIRE_TIME_MS: i64 = 3 * 24 * 60 * 60 * 1000;

// =============================================================================
// ProposalCreateActuator
// =============================================================================

pub fn validate_proposal_create(
    accounts: &AccountStore,
    witnesses: &WitnessStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ProposalCreateContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    if accounts.get(&owner)?.is_none() {
        return Err(no_account(&owner));
    }
    if !witnesses.contains(&owner)? {
        return Err(ActuatorError::Refused(format!(
            "Witness[{}] not exists",
            readable(owner.as_bytes()),
        )));
    }
    if contract.parameters.is_empty() {
        return Err(ActuatorError::Validate("This proposal has no parameter."));
    }
    // java ProposalCreateActuator.validate iterates the parameters map and runs
    // `ProposalUtil.validator` on every (code, value) entry. The map is keyed by
    // chain-parameter code; BTreeMap iteration is ascending-by-key, matching the
    // deterministic order java relies on (any out-of-range entry rejects the
    // whole tx, so order only affects which message fires first).
    for (&code, &value) in contract.parameters.iter() {
        validate_proposal_value(dyn_props, code, value)?;
    }
    Ok(())
}

/// java `ProposalUtil.validator`: may `value` be proposed for the parameter
/// `code`? First whether the release that brought the parameter has passed on
/// this chain ([`is_proposable`]), then the value and the parameters it needs.
fn validate_proposal_value(
    dyn_props: &DynamicPropertiesStore,
    code: i64,
    value: i64,
) -> Result<(), ActuatorError> {
    // java `ProposalUtil` numeric bounds.
    const LONG_VALUE: i64 = 100_000_000_000_000_000;
    const MAX_SUPPLY: i64 = 100_000_000_000;
    const DYNAMIC_ENERGY_INCREASE_FACTOR_RANGE: i64 = 10_000;
    const DYNAMIC_ENERGY_MAX_FACTOR_RANGE: i64 = 100_000;
    const CREATE_ACCOUNT_TRANSACTION_MIN_BYTE_SIZE: i64 = 500;
    const CREATE_ACCOUNT_TRANSACTION_MAX_BYTE_SIZE: i64 = 10_000;
    const ONE_YEAR_BLOCK_NUMBERS: i64 = 10_512_000;
    // java `Constant.MIN/MAX_PROPOSAL_EXPIRE_TIME`.
    const MIN_PROPOSAL_EXPIRE_TIME: i64 = 0;
    const MAX_PROPOSAL_EXPIRE_TIME: i64 = 31_536_003_000;
    // `getMaxDelegateLockPeriod()` default = `DELEGATE_PERIOD / BLOCK_PRODUCED`
    // = 3*86_400_000 / 3000.
    const DEFAULT_MAX_DELEGATE_LOCK_PERIOD: i64 = (3 * 86_400_000) / 3000;

    let out_of_long_range = || ActuatorError::ProposalParameterOutOfRange;
    let only_one = |_name: &str| ActuatorError::ProposalParameterOutOfRange;
    let bad = || ActuatorError::ProposalParameterOutOfRange;
    // java reads each dependency flag through a typed getter; the underlying
    // store key is identical, so a raw `get_long` over the same key bytes
    // reproduces it. Defaults of 0 match java's pre-activation state.
    let flag = |key: &[u8]| dyn_props.get_long(key).unwrap_or(0);

    let proposal_type = match ProposalType::from_code(code) {
        Some(t) => t,
        // java `ProposalType.getEnum` throws "Does not support code" for any
        // code not in the enum, rejecting the proposal.
        None => return Err(ActuatorError::ProposalParameterOutOfRange),
    };

    if !is_proposable(dyn_props, proposal_type, value) {
        return Err(ActuatorError::ProposalParameterOutOfRange);
    }

    use ProposalType::*;
    match proposal_type {
        MaintenanceTimeInterval => {
            if value < 3 * 27 * 1000 || value > 24 * 3600 * 1000 {
                return Err(bad());
            }
        }
        AccountUpgradeCost
        | CreateAccountFee
        | TransactionFee
        | AssetIssueFee
        | WitnessPayPerBlock
        | WitnessStandbyAllowance
        | CreateNewAccountFeeInSystemContract
        | CreateNewAccountBandwidthRate => {
            if value < 0 || value > LONG_VALUE {
                return Err(out_of_long_range());
            }
        }
        AllowCreationOfContracts => {
            if value != 1 {
                return Err(only_one("ALLOW_CREATION_OF_CONTRACTS"));
            }
        }
        RemoveThePowerOfTheGr => {
            // java: REMOVE_THE_POWER_OF_THE_GR can only ever execute once
            // (sentinel -1 once spent).
            if flag(b"REMOVE_THE_POWER_OF_THE_GR") == -1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("REMOVE_THE_POWER_OF_THE_GR"));
            }
        }
        EnergyFee => {
            // java: no value check (break immediately).
        }
        ExchangeCreateFee => {
            // java 4.8.3 (TIP-937): locked once exchange creation is closed.
            if flag(b"CLOSE_EXCHANGE") >= 1 {
                return Err(bad());
            }
        }
        MaxCpuTimeOfOneTx => {
            if flag(b"ALLOW_HIGHER_LIMIT_FOR_MAX_CPU_TIME_OF_ONE_TX") == 1 {
                if value < 10 || value > 400 {
                    return Err(bad());
                }
            } else if value < 10 || value > 100 {
                return Err(bad());
            }
        }
        AllowUpdateAccountName => {
            if value != 1 {
                return Err(only_one("ALLOW_UPDATE_ACCOUNT_NAME"));
            }
        }
        AllowSameTokenName => {
            if value != 1 {
                return Err(only_one("ALLOW_SAME_TOKEN_NAME"));
            }
        }
        AllowDelegateResource => {
            if value != 1 {
                return Err(only_one("ALLOW_DELEGATE_RESOURCE"));
            }
        }
        TotalEnergyLimit => {
            if value < 0 || value > LONG_VALUE {
                return Err(out_of_long_range());
            }
        }
        AllowTvmTransferTrc10 => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_TRANSFER_TRC10"));
            }
            if flag(b" ALLOW_SAME_TOKEN_NAME") == 0 {
                return Err(bad());
            }
        }
        TotalCurrentEnergyLimit => {
            if value < 0 || value > LONG_VALUE {
                return Err(out_of_long_range());
            }
        }
        AllowMultiSign => {
            if value != 1 {
                return Err(only_one("ALLOW_MULTI_SIGN"));
            }
        }
        AllowAdaptiveEnergy => {
            if value != 1 {
                return Err(only_one("ALLOW_ADAPTIVE_ENERGY"));
            }
        }
        UpdateAccountPermissionFee | MultiSignFee => {
            if value < 0 || value > MAX_SUPPLY {
                return Err(bad());
            }
        }
        AllowProtoFilterNum | AllowAccountStateRoot => {
            if value != 1 && value != 0 {
                return Err(bad());
            }
        }
        AllowTvmConstantinople => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_CONSTANTINOPLE"));
            }
            if flag(b"ALLOW_TVM_TRANSFER_TRC10") == 0 {
                return Err(bad());
            }
        }
        AllowTvmSolidity059 => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_SOLIDITY_059"));
            }
            if flag(b"ALLOW_CREATION_OF_CONTRACTS") == 0 {
                return Err(bad());
            }
        }
        AdaptiveResourceLimitTargetRatio => {
            if value < 1 || value > 1_000 {
                return Err(bad());
            }
        }
        AdaptiveResourceLimitMultiplier => {
            if value < 1 || value > 10_000 {
                return Err(bad());
            }
        }
        AllowChangeDelegation => {
            if value != 1 && value != 0 {
                return Err(bad());
            }
        }
        Witness127PayPerBlock => {
            if value < 0 || value > LONG_VALUE {
                return Err(out_of_long_range());
            }
        }
        ForbidTransferToContract => {
            if value != 1 {
                return Err(only_one("FORBID_TRANSFER_TO_CONTRACT"));
            }
            if flag(b"ALLOW_CREATION_OF_CONTRACTS") == 0 {
                return Err(bad());
            }
        }
        AllowShieldedTrc20Transaction => {
            if value != 1 && value != 0 {
                return Err(bad());
            }
        }
        AllowPbft => {
            if value != 1 {
                return Err(only_one("ALLOW_PBFT"));
            }
        }
        AllowTvmIstanbul => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_ISTANBUL"));
            }
        }
        AllowMarketTransaction => {
            // Whether 0 is good is asked with the releases.
            if value != 0 && value != 1 {
                return Err(only_one("ALLOW_MARKET_TRANSACTION"));
            }
        }
        MarketSellFee | MarketCancelFee => {
            // The market's fees are not to be set while it is closed.
            if flag(b"ALLOW_MARKET_TRANSACTION") != 1 {
                return Err(bad());
            }
            if value < 0 || value > 10_000_000_000 {
                return Err(bad());
            }
        }
        MaxFeeLimit => {
            if value < 0 {
                return Err(bad());
            } else if value > 10_000_000_000 {
                if flag(b"ALLOW_TVM_LONDON") == 0 {
                    return Err(bad());
                }
                if value > LONG_VALUE {
                    return Err(out_of_long_range());
                }
            }
        }
        AllowTransactionFeePool => {
            if value != 1 && value != 0 {
                return Err(bad());
            }
        }
        AllowBlackholeOptimization => {
            if value != 1 && value != 0 {
                return Err(bad());
            }
        }
        AllowNewResourceModel => {
            if value != 1 {
                return Err(only_one("ALLOW_NEW_RESOURCE_MODEL"));
            }
        }
        AllowTvmFreeze => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_FREEZE"));
            }
            if flag(b"ALLOW_DELEGATE_RESOURCE") == 0
                || flag(b"ALLOW_MULTI_SIGN") == 0
                || flag(b"ALLOW_TVM_CONSTANTINOPLE") == 0
                || flag(b"ALLOW_TVM_SOLIDITY_059") == 0
            {
                return Err(bad());
            }
        }
        AllowTvmVote => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_VOTE"));
            }
            if flag(b"CHANGE_DELEGATION") == 0 {
                return Err(bad());
            }
        }
        FreeNetLimit => {
            if value < 0 || value > 100_000 {
                return Err(bad());
            }
        }
        TotalNetLimit => {
            if value < 0 || value > 1_000_000_000_000 {
                return Err(bad());
            }
        }
        AllowAccountAssetOptimization => {
            if value != 1 {
                return Err(only_one("ALLOW_ACCOUNT_ASSET_OPTIMIZATION"));
            }
        }
        AllowTvmLondon => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_LONDON"));
            }
        }
        AllowTvmCompatibleEvm => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_COMPATIBLE_EVM"));
            }
        }
        AllowHigherLimitForMaxCpuTimeOfOneTx => {
            if value != 1 {
                return Err(only_one("ALLOW_HIGHER_LIMIT_FOR_MAX_CPU_TIME_OF_ONE_TX"));
            }
        }
        AllowAssetOptimization => {
            if value != 1 {
                return Err(only_one("ALLOW_ASSET_OPTIMIZATION"));
            }
        }
        AllowNewReward => {
            // java: rejects if new reward already valid.
            if flag(b"ALLOW_NEW_REWARD") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_NEW_REWARD"));
            }
        }
        MemoFee => {
            if value < 0 || value > 1_000_000_000 {
                return Err(bad());
            }
        }
        AllowDelegateOptimization => {
            if value != 1 {
                return Err(only_one("ALLOW_DELEGATE_OPTIMIZATION"));
            }
        }
        UnfreezeDelayDays => {
            if value < 1 || value > 365 {
                return Err(bad());
            }
        }
        AllowOptimizedReturnValueOfChainId => {
            if value != 1 {
                return Err(only_one("ALLOW_OPTIMIZED_RETURN_VALUE_OF_CHAIN_ID"));
            }
        }
        AllowDynamicEnergy => {
            if value < 0 || value > 1 {
                return Err(bad());
            }
            if value == 1 && flag(b"CHANGE_DELEGATION") == 0 {
                return Err(bad());
            }
        }
        DynamicEnergyThreshold => {
            if value < 0 || value > LONG_VALUE {
                return Err(out_of_long_range());
            }
        }
        DynamicEnergyIncreaseFactor => {
            if value < 0 || value > DYNAMIC_ENERGY_INCREASE_FACTOR_RANGE {
                return Err(bad());
            }
        }
        DynamicEnergyMaxFactor => {
            if value < 0 || value > DYNAMIC_ENERGY_MAX_FACTOR_RANGE {
                return Err(bad());
            }
        }
        AllowTvmShanghai => {
            if value != 1 {
                return Err(only_one("ALLOW_TVM_SHANGHAI"));
            }
        }
        AllowCancelAllUnfreezeV2 => {
            if value != 1 {
                return Err(only_one("ALLOW_CANCEL_ALL_UNFREEZE_V2"));
            }
            if dyn_props.unfreeze_delay_days() == 0 {
                return Err(bad());
            }
        }
        MaxDelegateLockPeriod => {
            let current = dyn_props
                .get_long(b"MAX_DELEGATE_LOCK_PERIOD")
                .unwrap_or(DEFAULT_MAX_DELEGATE_LOCK_PERIOD);
            if value <= current || value > ONE_YEAR_BLOCK_NUMBERS {
                return Err(bad());
            }
            if dyn_props.unfreeze_delay_days() == 0 {
                return Err(bad());
            }
        }
        AllowOldRewardOpt => {
            if flag(b"ALLOW_OLD_REWARD_OPT") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_OLD_REWARD_OPT"));
            }
            // java `useNewRewardAlgorithm()` = NEW_REWARD_ALGORITHM_EFFECTIVE_CYCLE
            // != Long.MAX_VALUE. When the key is absent (never activated) java's
            // getter throws — but once VERSION_4_7_4 has passed the
            // marker is present, so an unset key here means "new algorithm not
            // yet effective" → reject.
            let new_reward_cycle = dyn_props
                .get_long(b"NEW_REWARD_ALGORITHM_EFFECTIVE_CYCLE")
                .unwrap_or(i64::MAX);
            if new_reward_cycle == i64::MAX {
                return Err(bad());
            }
        }
        AllowEnergyAdjustment => {
            if flag(b"ALLOW_ENERGY_ADJUSTMENT") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_ENERGY_ADJUSTMENT"));
            }
        }
        MaxCreateAccountTxSize => {
            if value < CREATE_ACCOUNT_TRANSACTION_MIN_BYTE_SIZE
                || value > CREATE_ACCOUNT_TRANSACTION_MAX_BYTE_SIZE
            {
                return Err(bad());
            }
        }
        AllowStrictMath => {
            if flag(b"ALLOW_STRICT_MATH") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_STRICT_MATH"));
            }
        }
        ConsensusLogicOptimization => {
            if flag(b"CONSENSUS_LOGIC_OPTIMIZATION") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("CONSENSUS_LOGIC_OPTIMIZATION"));
            }
        }
        AllowTvmCancun => {
            if flag(b"ALLOW_TVM_CANCUN") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_CANCUN"));
            }
        }
        AllowTvmBlob => {
            if flag(b"ALLOW_TVM_BLOB") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_BLOB"));
            }
        }
        AllowTvmSelfdestructRestriction => {
            if flag(b"ALLOW_TVM_SELFDESTRUCT_RESTRICTION") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_SELFDESTRUCT_RESTRICTION"));
            }
        }
        AllowTvmOsaka => {
            if flag(b"ALLOW_TVM_OSAKA") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_OSAKA"));
            }
        }
        AllowTvmPrague => {
            // The BlockHashHistory bytecode uses PUSH0, so Shanghai must be
            // live first.
            if flag(b"ALLOW_TVM_SHANGHAI") != 1 {
                return Err(bad());
            }
            if flag(b"ALLOW_TVM_PRAGUE") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_PRAGUE"));
            }
        }
        AllowHardenResourceCalculation => {
            if flag(b"ALLOW_HARDEN_RESOURCE_CALCULATION") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_HARDEN_RESOURCE_CALCULATION"));
            }
        }
        AllowHardenExchangeCalculation => {
            // java 4.8.3 (TIP-937): locked once the close level reaches 1.
            if flag(b"CLOSE_EXCHANGE") >= 1 {
                return Err(bad());
            }
            if value != 0 && value != 1 {
                return Err(bad());
            }
            if flag(b"ALLOW_HARDEN_EXCHANGE_CALCULATION") == value {
                return Err(bad());
            }
        }
        ProposalExpireTime => {
            if value <= MIN_PROPOSAL_EXPIRE_TIME || value >= MAX_PROPOSAL_EXPIRE_TIME {
                return Err(bad());
            }
        }
        // Storage-key protection is proposable whatever parameter 99 is.
        AllowOptimizeTvmStorageKey => {
            if flag(b"ALLOW_OPTIMIZE_TVM_STORAGE_KEY") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_OPTIMIZE_TVM_STORAGE_KEY"));
            }
        }
        AllowStrictEcdsaValidation => {
            if flag(b"ALLOW_STRICT_ECDSA_VALIDATION") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_STRICT_ECDSA_VALIDATION"));
            }
        }
        // TIP-937: irreversible, one level at a time (0 -> 1 -> 2).
        CloseExchange => {
            // java narrows the stored long to int before comparing.
            let current = flag(b"CLOSE_EXCHANGE") as i32 as i64;
            if value == current {
                return Err(bad());
            }
            if value != current + 1 || value < 1 || value > 2 {
                return Err(bad());
            }
        }
        AllowTvmVotePowerOptimization => {
            if flag(b"ALLOW_TVM_VOTE_POWER_OPTIMIZATION") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_VOTE_POWER_OPTIMIZATION"));
            }
        }
        AllowTvmResourceOptimization => {
            if flag(b"ALLOW_TVM_RESOURCE_OPTIMIZATION") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_TVM_RESOURCE_OPTIMIZATION"));
            }
        }
        // Storage optimization without legacy-read protection.
        AllowOptimizeTvmStorage => {
            if flag(b"ALLOW_OPTIMIZE_TVM_STORAGE") == 1 {
                return Err(bad());
            }
            if value != 1 {
                return Err(only_one("ALLOW_OPTIMIZE_TVM_STORAGE"));
            }
        }
        // Post-quantum signature schemes (TIP-899, the Nile branch). Unlike
        // most switches these can be turned off again.
        AllowFnDsa512 | AllowMlDsa44 => {
            if value != 0 && value != 1 {
                return Err(bad());
            }
            let key: &[u8] = if matches!(proposal_type, AllowFnDsa512) {
                b"ALLOW_FN_DSA_512"
            } else {
                b"ALLOW_ML_DSA_44"
            };
            if flag(key) == value {
                return Err(bad());
            }
        }
    }
    Ok(())
}

/// java `ProposalUtil.validator`'s questions to `ForkController.pass`: has the
/// release passed that brought the parameter, and none that took it away?
fn is_proposable(dyn_props: &DynamicPropertiesStore, parameter: ProposalType, value: i64) -> bool {
    use tron_chainbase::fork::*;
    use ProposalType::*;
    let passed = |version| dyn_props.fork_passed(version);
    // The releases the chains number differently.
    let released = |release| dyn_props.release_passed(release);
    match parameter {
        MaintenanceTimeInterval
        | AccountUpgradeCost
        | CreateAccountFee
        | TransactionFee
        | AssetIssueFee
        | WitnessPayPerBlock
        | WitnessStandbyAllowance
        | CreateNewAccountFeeInSystemContract
        | CreateNewAccountBandwidthRate
        | AllowCreationOfContracts
        | RemoveThePowerOfTheGr
        | EnergyFee
        | ExchangeCreateFee
        | MaxCpuTimeOfOneTx
        | AllowUpdateAccountName
        | AllowSameTokenName
        | AllowDelegateResource
        | AllowTvmTransferTrc10 => true,
        // TOTAL_CURRENT_ENERGY_LIMIT took its place.
        TotalEnergyLimit => passed(ENERGY_LIMIT) && !passed(VERSION_3_2_2),
        TotalCurrentEnergyLimit => passed(VERSION_3_2_2),
        AllowMultiSign | AllowAdaptiveEnergy | UpdateAccountPermissionFee | MultiSignFee => {
            passed(VERSION_3_5)
        }
        AllowProtoFilterNum | AllowAccountStateRoot | AllowTvmConstantinople => passed(VERSION_3_6),
        AllowTvmSolidity059
        | AdaptiveResourceLimitTargetRatio
        | AdaptiveResourceLimitMultiplier
        | AllowChangeDelegation
        | Witness127PayPerBlock => passed(VERSION_3_6_5),
        ForbidTransferToContract => passed(VERSION_3_6_6),
        AllowShieldedTrc20Transaction => passed(VERSION_4_0_1),
        AllowPbft | AllowTvmIstanbul | MarketSellFee | MarketCancelFee => passed(VERSION_4_1),
        // From 4.8.1 on the market can be closed on Nile and still be proposed
        // to be opened; on mainnet neither can be proposed any more.
        AllowMarketTransaction => match (chain(), released(Release::V4_8_1)) {
            (Chain::Nile, true) => value == 0 || passed(VERSION_4_1),
            (Chain::Mainnet, true) => false,
            (_, false) => value == 1 && passed(VERSION_4_1),
        },
        MaxFeeLimit | AllowTransactionFeePool | AllowBlackholeOptimization => passed(VERSION_4_1_2),
        AllowNewResourceModel | AllowTvmFreeze => passed(VERSION_4_2),
        AllowTvmVote | FreeNetLimit | TotalNetLimit | AllowAccountAssetOptimization => {
            passed(VERSION_4_3)
        }
        AllowTvmLondon | AllowTvmCompatibleEvm => passed(VERSION_4_4),
        AllowHigherLimitForMaxCpuTimeOfOneTx | AllowAssetOptimization => passed(VERSION_4_5),
        AllowNewReward | MemoFee | AllowDelegateOptimization => passed(VERSION_4_6),
        UnfreezeDelayDays
        | AllowOptimizedReturnValueOfChainId
        | AllowDynamicEnergy
        | DynamicEnergyThreshold
        | DynamicEnergyIncreaseFactor
        | DynamicEnergyMaxFactor => passed(VERSION_4_7),
        AllowTvmShanghai | AllowCancelAllUnfreezeV2 | MaxDelegateLockPeriod => passed(VERSION_4_7_2),
        AllowOldRewardOpt => passed(VERSION_4_7_4),
        AllowEnergyAdjustment | MaxCreateAccountTxSize => passed(VERSION_4_7_5),
        AllowStrictMath => passed(VERSION_4_7_7),
        ConsensusLogicOptimization | AllowTvmCancun | AllowTvmBlob => passed(VERSION_4_8_0),
        AllowTvmSelfdestructRestriction | ProposalExpireTime => released(Release::V4_8_1),
        AllowTvmOsaka
        | AllowTvmPrague
        | AllowHardenResourceCalculation
        | AllowHardenExchangeCalculation => passed(VERSION_4_8_2),
        AllowOptimizeTvmStorage => released(Release::V4_8_2_3),
        AllowOptimizeTvmStorageKey => released(Release::V4_8_2_4),
        AllowStrictEcdsaValidation
        | CloseExchange
        | AllowTvmVotePowerOptimization
        | AllowTvmResourceOptimization => released(Release::V4_8_3),
        // Never on a chain without the post-quantum release.
        AllowFnDsa512 | AllowMlDsa44 => released(Release::Pq1),
    }
}

/// Mirrors java `ProposalUtil.ProposalType` — the set of valid chain-parameter
/// codes and their numeric ids. A code not present here is rejected by
/// [`validate_proposal_value`] exactly as java's `ProposalType.getEnum` throws
/// "Does not support code". The commented-out java entries (shielded-tx codes
/// 27/28/34) are intentionally omitted, matching java.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProposalType {
    MaintenanceTimeInterval,
    AccountUpgradeCost,
    CreateAccountFee,
    TransactionFee,
    AssetIssueFee,
    WitnessPayPerBlock,
    WitnessStandbyAllowance,
    CreateNewAccountFeeInSystemContract,
    CreateNewAccountBandwidthRate,
    AllowCreationOfContracts,
    RemoveThePowerOfTheGr,
    EnergyFee,
    ExchangeCreateFee,
    MaxCpuTimeOfOneTx,
    AllowUpdateAccountName,
    AllowSameTokenName,
    AllowDelegateResource,
    TotalEnergyLimit,
    AllowTvmTransferTrc10,
    TotalCurrentEnergyLimit,
    AllowMultiSign,
    AllowAdaptiveEnergy,
    UpdateAccountPermissionFee,
    MultiSignFee,
    AllowProtoFilterNum,
    AllowAccountStateRoot,
    AllowTvmConstantinople,
    AdaptiveResourceLimitMultiplier,
    AllowChangeDelegation,
    Witness127PayPerBlock,
    AllowTvmSolidity059,
    AdaptiveResourceLimitTargetRatio,
    ForbidTransferToContract,
    AllowShieldedTrc20Transaction,
    AllowPbft,
    AllowTvmIstanbul,
    AllowMarketTransaction,
    MarketSellFee,
    MarketCancelFee,
    MaxFeeLimit,
    AllowTransactionFeePool,
    AllowBlackholeOptimization,
    AllowNewResourceModel,
    AllowTvmFreeze,
    AllowAccountAssetOptimization,
    AllowTvmVote,
    AllowTvmCompatibleEvm,
    FreeNetLimit,
    TotalNetLimit,
    AllowTvmLondon,
    AllowHigherLimitForMaxCpuTimeOfOneTx,
    AllowAssetOptimization,
    AllowNewReward,
    MemoFee,
    AllowDelegateOptimization,
    UnfreezeDelayDays,
    AllowOptimizedReturnValueOfChainId,
    AllowDynamicEnergy,
    DynamicEnergyThreshold,
    DynamicEnergyIncreaseFactor,
    DynamicEnergyMaxFactor,
    AllowTvmShanghai,
    AllowCancelAllUnfreezeV2,
    MaxDelegateLockPeriod,
    AllowOldRewardOpt,
    AllowEnergyAdjustment,
    MaxCreateAccountTxSize,
    AllowTvmCancun,
    AllowStrictMath,
    ConsensusLogicOptimization,
    AllowTvmBlob,
    ProposalExpireTime,
    AllowTvmSelfdestructRestriction,
    AllowTvmPrague,
    AllowTvmOsaka,
    AllowHardenResourceCalculation,
    AllowHardenExchangeCalculation,
    AllowOptimizeTvmStorage,
    AllowOptimizeTvmStorageKey,
    AllowStrictEcdsaValidation,
    CloseExchange,
    AllowTvmVotePowerOptimization,
    AllowTvmResourceOptimization,
    AllowFnDsa512,
    AllowMlDsa44,
}

impl ProposalType {
    /// Mirrors java `ProposalType(code)` id mapping verbatim.
    fn from_code(code: i64) -> Option<ProposalType> {
        use ProposalType::*;
        Some(match code {
            0 => MaintenanceTimeInterval,
            1 => AccountUpgradeCost,
            2 => CreateAccountFee,
            3 => TransactionFee,
            4 => AssetIssueFee,
            5 => WitnessPayPerBlock,
            6 => WitnessStandbyAllowance,
            7 => CreateNewAccountFeeInSystemContract,
            8 => CreateNewAccountBandwidthRate,
            9 => AllowCreationOfContracts,
            10 => RemoveThePowerOfTheGr,
            11 => EnergyFee,
            12 => ExchangeCreateFee,
            13 => MaxCpuTimeOfOneTx,
            14 => AllowUpdateAccountName,
            15 => AllowSameTokenName,
            16 => AllowDelegateResource,
            17 => TotalEnergyLimit,
            18 => AllowTvmTransferTrc10,
            19 => TotalCurrentEnergyLimit,
            20 => AllowMultiSign,
            21 => AllowAdaptiveEnergy,
            22 => UpdateAccountPermissionFee,
            23 => MultiSignFee,
            24 => AllowProtoFilterNum,
            25 => AllowAccountStateRoot,
            26 => AllowTvmConstantinople,
            // 27/28 (shielded-tx) commented out in java.
            29 => AdaptiveResourceLimitMultiplier,
            30 => AllowChangeDelegation,
            31 => Witness127PayPerBlock,
            32 => AllowTvmSolidity059,
            33 => AdaptiveResourceLimitTargetRatio,
            // 34 (shielded-tx create-account fee) commented out in java.
            35 => ForbidTransferToContract,
            39 => AllowShieldedTrc20Transaction,
            40 => AllowPbft,
            41 => AllowTvmIstanbul,
            // 42/43 (tvm asset-issue/stake) commented out in java.
            44 => AllowMarketTransaction,
            45 => MarketSellFee,
            46 => MarketCancelFee,
            47 => MaxFeeLimit,
            48 => AllowTransactionFeePool,
            49 => AllowBlackholeOptimization,
            51 => AllowNewResourceModel,
            52 => AllowTvmFreeze,
            53 => AllowAccountAssetOptimization,
            // 58 (new-reward-algorithm) commented out in java.
            59 => AllowTvmVote,
            60 => AllowTvmCompatibleEvm,
            61 => FreeNetLimit,
            62 => TotalNetLimit,
            63 => AllowTvmLondon,
            65 => AllowHigherLimitForMaxCpuTimeOfOneTx,
            66 => AllowAssetOptimization,
            67 => AllowNewReward,
            68 => MemoFee,
            69 => AllowDelegateOptimization,
            70 => UnfreezeDelayDays,
            71 => AllowOptimizedReturnValueOfChainId,
            72 => AllowDynamicEnergy,
            73 => DynamicEnergyThreshold,
            74 => DynamicEnergyIncreaseFactor,
            75 => DynamicEnergyMaxFactor,
            76 => AllowTvmShanghai,
            77 => AllowCancelAllUnfreezeV2,
            78 => MaxDelegateLockPeriod,
            79 => AllowOldRewardOpt,
            81 => AllowEnergyAdjustment,
            82 => MaxCreateAccountTxSize,
            83 => AllowTvmCancun,
            87 => AllowStrictMath,
            88 => ConsensusLogicOptimization,
            89 => AllowTvmBlob,
            92 => ProposalExpireTime,
            94 => AllowTvmSelfdestructRestriction,
            95 => AllowTvmPrague,
            96 => AllowTvmOsaka,
            97 => AllowHardenResourceCalculation,
            98 => AllowHardenExchangeCalculation,
            99 => AllowOptimizeTvmStorage,
            100 => AllowStrictEcdsaValidation,
            101 => CloseExchange,
            102 => AllowOptimizeTvmStorageKey,
            103 => AllowTvmVotePowerOptimization,
            104 => AllowTvmResourceOptimization,
            1000 => AllowFnDsa512,
            1001 => AllowMlDsa44,
            _ => return None,
        })
    }
}

/// For a contract made in memory, whose parameters are in the order of their ids.
pub fn execute_proposal_create(
    proposals: &ProposalStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ProposalCreateContract,
) -> Result<ExecutionResult, ActuatorError> {
    let order: Vec<i64> = contract.parameters.keys().copied().collect();
    execute_proposal_create_in_order(proposals, dyn_props, contract, &order)
}

/// [`execute_proposal_create`] for a contract read from a transaction:
/// `order` is the order in which the transaction's bytes list the parameters
/// (`tron_chainbase::proposal_parameter_order(bytes, 2)`), which java keeps in
/// the stored proposal.
pub fn execute_proposal_create_in_order(
    proposals: &ProposalStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ProposalCreateContract,
    order: &[i64],
) -> Result<ExecutionResult, ActuatorError> {
    let owner = require_owner(&contract.owner_address)?;
    let next_id = dyn_props
        .get_long(dynamic_properties_keys::LATEST_PROPOSAL_NUM)
        .unwrap_or(0)
        + 1;

    let now = dyn_props.latest_block_header_timestamp().unwrap_or(0);
    let maintenance_interval = dyn_props
        .maintenance_time_interval()
        .unwrap_or(6 * 60 * 60 * 1000); // default 6h
    let current_maintenance_time = dyn_props.next_maintenance_time().unwrap_or(now);

    // java ProposalCreateActuator.execute (verbatim):
    //   long now3 = now + getProposalExpireTime();   // 259_200_000 default
    //   long round = (now3 - currentMaintenanceTime) / maintenanceTimeInterval;
    //   long expirationTime = currentMaintenanceTime + (round + 1) * interval;
    // `round` is a plain `long` division — it truncates toward zero, NOT a
    // floor/ceil. When `now3 < currentMaintenanceTime` (the proposal would
    // expire before the next maintenance) `round` is 0 or negative and the
    // formula still lands on a maintenance boundary, exactly as java does.
    let now3 = now + dyn_props.proposal_expire_time();
    let round = (now3 - current_maintenance_time) / maintenance_interval;
    let expiration_time = current_maintenance_time + (round + 1) * maintenance_interval;

    let proposal = Proposal {
        proposal_id: next_id,
        proposer_address: owner.as_bytes().to_vec(),
        parameters: contract.parameters.clone(),
        expiration_time,
        create_time: now,
        approvals: Vec::new(),
        state: ProposalState::Pending as i32,
    };
    proposals.put_new(next_id, &proposal, order)?;
    dyn_props.put_long(dynamic_properties_keys::LATEST_PROPOSAL_NUM, next_id);

    Ok(ExecutionResult::default())
}

fn refused_proposal(id: i64, why: &str) -> ActuatorError {
    ActuatorError::Refused(format!("Proposal[{id}] {why}"))
}

// =============================================================================
// ProposalApproveActuator
// =============================================================================

pub fn validate_proposal_approve(
    accounts: &AccountStore,
    witnesses: &WitnessStore,
    proposals: &ProposalStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ProposalApproveContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    if accounts.get(&owner)?.is_none() {
        return Err(no_account(&owner));
    }
    if !witnesses.contains(&owner)? {
        return Err(ActuatorError::Refused(format!(
            "Witness[{}] not exists",
            readable(owner.as_bytes()),
        )));
    }
    let latest = dyn_props
        .get_long(dynamic_properties_keys::LATEST_PROPOSAL_NUM)
        .unwrap_or(0);
    if contract.proposal_id > latest {
        return Err(refused_proposal(contract.proposal_id, "not exists"));
    }
    let proposal = proposals
        .get(contract.proposal_id)?
        .ok_or_else(|| refused_proposal(contract.proposal_id, "not exists"))?;
    let now = dyn_props.latest_block_header_timestamp().unwrap_or(0);
    if now >= proposal.expiration_time {
        return Err(refused_proposal(contract.proposal_id, "expired"));
    }
    if proposal.state == ProposalState::Canceled as i32 {
        return Err(refused_proposal(contract.proposal_id, "canceled"));
    }
    let already_approved = proposal
        .approvals
        .iter()
        .any(|a| a == owner.as_bytes().as_slice());
    if contract.is_add_approval == already_approved {
        // Trying to add when already approved, or remove when not approved.
        return Err(ActuatorError::Refused(format!(
            "Witness[{}]has {}approved proposal[{}] before",
            readable(owner.as_bytes()),
            if already_approved { "" } else { "not " },
            contract.proposal_id,
        )));
    }
    Ok(())
}

pub fn execute_proposal_approve(
    proposals: &ProposalStore,
    contract: &ProposalApproveContract,
) -> Result<ExecutionResult, ActuatorError> {
    let owner = require_owner(&contract.owner_address)?;
    let mut proposal = proposals
        .get(contract.proposal_id)?
        .ok_or(ActuatorError::ProposalMissing)?;
    let owner_bytes = owner.as_bytes().to_vec();
    if contract.is_add_approval {
        proposal.approvals.push(owner_bytes);
    } else {
        proposal.approvals.retain(|a| a != owner.as_bytes().as_slice());
    }
    proposals.put(contract.proposal_id, &proposal)?;
    Ok(ExecutionResult::default())
}

// =============================================================================
// ProposalDeleteActuator
// =============================================================================

pub fn validate_proposal_delete(
    accounts: &AccountStore,
    proposals: &ProposalStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ProposalDeleteContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    if accounts.get(&owner)?.is_none() {
        return Err(no_account(&owner));
    }
    let latest = dyn_props
        .get_long(dynamic_properties_keys::LATEST_PROPOSAL_NUM)
        .unwrap_or(0);
    if contract.proposal_id > latest {
        return Err(refused_proposal(contract.proposal_id, "not exists"));
    }
    let proposal = proposals
        .get(contract.proposal_id)?
        .ok_or_else(|| refused_proposal(contract.proposal_id, "not exists"))?;
    let now = dyn_props.latest_block_header_timestamp().unwrap_or(0);
    // java ProposalDeleteActuator.validate rejects a non-proposer *before* it
    // looks at expiry or cancellation, so a stranger deleting an already
    // expired proposal is turned away as the wrong owner.
    if proposal.proposer_address != owner.as_bytes() {
        return Err(ActuatorError::Refused(format!(
            "Proposal[{}] is not proposed by {}",
            contract.proposal_id,
            readable(owner.as_bytes()),
        )));
    }
    if now >= proposal.expiration_time {
        return Err(refused_proposal(contract.proposal_id, "expired"));
    }
    if proposal.state == ProposalState::Canceled as i32 {
        return Err(refused_proposal(contract.proposal_id, "canceled"));
    }
    Ok(())
}

pub fn execute_proposal_delete(
    proposals: &ProposalStore,
    contract: &ProposalDeleteContract,
) -> Result<ExecutionResult, ActuatorError> {
    let mut proposal = proposals
        .get(contract.proposal_id)?
        .ok_or(ActuatorError::ProposalMissing)?;
    proposal.state = ProposalState::Canceled as i32;
    proposals.put(contract.proposal_id, &proposal)?;
    Ok(ExecutionResult::default())
}
