//! Smart-contract admin actuators: ClearABIContract,
//! UpdateEnergyLimitContract, UpdateSettingContract.
//!
//! These don't run the VM — they're metadata edits on existing contracts.
//! `CreateSmartContract` and `TriggerSmartContract` are checked and executed in
//! `tron-executor`.

use tron_chainbase::{AbiStore, AccountStore, ContractStore, DynamicPropertiesStore};
use tron_crypto::address::Address;
use tron_proto::{ClearAbiContract, UpdateEnergyLimitContract, UpdateSettingContract};

use crate::helpers::{account_missing, address_or, decode_address, no_account, readable};
use crate::transfer::ExecutionResult;
use crate::ActuatorError;

/// The contract at `address`, when `owner` made it. An address that is none has no
/// contract: java looks it up as it stands.
fn require_contract_owner(
    contracts: &ContractStore,
    owner: &Address,
    address: &[u8],
    missing: &'static str,
) -> Result<(), ActuatorError> {
    let contract = decode_address(address)
        .map(|address| contracts.get(&address))
        .transpose()?
        .flatten()
        .ok_or(ActuatorError::Validate(missing))?;
    if contract.origin_address != owner.as_bytes() {
        return Err(ActuatorError::Refused(format!(
            "Account[{}] is not the owner of the contract",
            readable(owner.as_bytes())
        )));
    }
    Ok(())
}

// =============================================================================
// ClearABIContractActuator
// =============================================================================

pub fn validate_clear_abi(
    accounts: &AccountStore,
    contracts: &ContractStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ClearAbiContract,
) -> Result<(), ActuatorError> {
    if dyn_props.get_long(b"ALLOW_TVM_CONSTANTINOPLE").unwrap_or(0) != 1 {
        return Err(ActuatorError::Validate(
            "contract type error,unexpected type [ClearABIContract]",
        ));
    }
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    if accounts.get(&owner)?.is_none() {
        return Err(no_account(&owner));
    }
    require_contract_owner(contracts, &owner, &contract.contract_address, "Contract not exists")
}

pub fn execute_clear_abi(
    abi: &AbiStore,
    contract: &ClearAbiContract,
) -> Result<ExecutionResult, ActuatorError> {
    let target =
        decode_address(&contract.contract_address).ok_or(ActuatorError::InvalidAddress)?;
    // Clear by writing an empty ABI proto.
    abi.put(&target, &Default::default())?;
    Ok(ExecutionResult::default())
}

// =============================================================================
// UpdateEnergyLimitContractActuator
// =============================================================================

pub fn validate_update_energy_limit(
    accounts: &AccountStore,
    contracts: &ContractStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &UpdateEnergyLimitContract,
) -> Result<(), ActuatorError> {
    // java UpdateEnergyLimitContractActuator.validate opens with
    // `ReceiptCapsule.checkForEnergyLimit(ds)` = `latestBlockHeaderNumber >=
    // blockNumForEnergyLimit`; failing it throws ("unexpected type
    // [UpdateEnergyLimitContract]") → the tx FAILs. Before that height the
    // per-contract `origin_energy_limit` field does not exist and the contract
    // type is unrecognized.
    if !tron_chainbase::energy_limit_hard_fork_active(dyn_props) {
        return Err(ActuatorError::Validate(
            "contract type error, unexpected type [UpdateEnergyLimitContract]",
        ));
    }
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    // java resolves the owner account before bounding the new limit.
    if accounts.get(&owner)?.is_none() {
        return Err(account_missing(&owner));
    }
    if contract.origin_energy_limit <= 0 {
        return Err(ActuatorError::Validate("origin energy limit must be > 0"));
    }
    require_contract_owner(contracts, &owner, &contract.contract_address, "Contract does not exist")
}

pub fn execute_update_energy_limit(
    contracts: &ContractStore,
    contract: &UpdateEnergyLimitContract,
) -> Result<ExecutionResult, ActuatorError> {
    let target =
        decode_address(&contract.contract_address).ok_or(ActuatorError::InvalidAddress)?;
    let mut sc = contracts
        .get(&target)?
        .ok_or(ActuatorError::ContractMissing)?;
    sc.origin_energy_limit = contract.origin_energy_limit;
    contracts.put(&target, &sc)?;
    Ok(ExecutionResult::default())
}

// =============================================================================
// UpdateSettingContractActuator
// =============================================================================

pub fn validate_update_setting(
    accounts: &AccountStore,
    contracts: &ContractStore,
    contract: &UpdateSettingContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    // java resolves the owner account before bounding the new percent.
    if accounts.get(&owner)?.is_none() {
        return Err(account_missing(&owner));
    }
    if contract.consume_user_resource_percent < 0 || contract.consume_user_resource_percent > 100 {
        return Err(ActuatorError::Validate("percent not in [0, 100]"));
    }
    require_contract_owner(contracts, &owner, &contract.contract_address, "Contract does not exist")
}

pub fn execute_update_setting(
    contracts: &ContractStore,
    contract: &UpdateSettingContract,
) -> Result<ExecutionResult, ActuatorError> {
    let target =
        decode_address(&contract.contract_address).ok_or(ActuatorError::InvalidAddress)?;
    let mut sc = contracts
        .get(&target)?
        .ok_or(ActuatorError::ContractMissing)?;
    sc.consume_user_resource_percent = contract.consume_user_resource_percent;
    contracts.put(&target, &sc)?;
    Ok(ExecutionResult::default())
}
