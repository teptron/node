//! What java `VMActuator.validate` throws before the machine starts. A transaction it
//! throws for is in no block and not in the pool: nothing is charged for it.
//!
//! The pool ([`validate_vm_contract`]), the selection for a block and a block of another
//! node ask the same functions. What only a run can tell, as the balance a call sends, is
//! not looked at here.

use prost_types::Any;
use tron_actuator::ActuatorError;
use tron_chainbase::{AccountStore, CodeStore, ContractStore, DynamicPropertiesStore};
use tron_crypto::address::Address;
use tron_proto::transaction::contract::ContractType;
use tron_proto::{decode_lenient, CreateSmartContract, SmartContract, TriggerSmartContract};
use tron_tvm::execute::VmOutcome;

use crate::{address_from_proto, StateBackends};

/// `VMConstant.CONTRACT_NAME_LENGTH`.
const NAME_LENGTH: usize = 32;
/// `VMConstant.MIN_TOKEN_ID`.
const MIN_TOKEN_ID: i64 = 1_000_000;

const NO_CONTRACT: ActuatorError = ActuatorError::Validate("No contract or not a smart contract");
/// The refusal of a call of a contract without code.
pub const NO_CODE: &str = "the contract has no code";

/// All of this for a transaction at the door of the pool. Nothing is run, and the owner's
/// account has been found by the charge for the bytes. An [`ActuatorError::Storage`] says
/// nothing of the transaction.
pub fn validate_vm_contract(
    state: &StateBackends,
    dp: &DynamicPropertiesStore,
    ty: ContractType,
    parameter: &Any,
    fee_limit: i64,
    tx_id: &[u8; 32],
) -> Result<(), ActuatorError> {
    let undecodable = |e: prost::DecodeError| ActuatorError::Store(format!("decode {}: {e}", ty.as_str_name()));
    let owner = |address: &[u8]| tron_actuator::decode_address(address).ok_or(ActuatorError::InvalidOwnerAddress);
    if dp.try_get_long(b"ALLOW_CREATION_OF_CONTRACTS")? != Some(1) {
        return Err(vm_is_off(ty));
    }
    let max = dp.try_get_long(b"MAX_FEE_LIMIT")?.unwrap_or(DynamicPropertiesStore::DEFAULT_MAX_FEE_LIMIT);
    let fee_limit_fits = || match fee_limit_in_range(fee_limit, max) {
        true => Ok(()),
        false => Err(ActuatorError::Refused(format!("feeLimit must be >= 0 and <= {max}"))),
    };
    if ty == ContractType::CreateSmartContract {
        let create: CreateSmartContract = decode_lenient(&parameter.value).map_err(undecodable)?;
        owner(&create.owner_address)?;
        check_deployment(state, dp, &create, tx_id)?;
        return fee_limit_fits();
    }
    let call: TriggerSmartContract = decode_lenient(&parameter.value).map_err(undecodable)?;
    let caller = owner(&call.owner_address)?;
    let callee = address_from_proto(&call.contract_address).ok_or(NO_CONTRACT)?;
    let row = check_call(state, dp, &call, true)?.ok_or(NO_CONTRACT)?;
    callee_has_code(state, &callee, Some(&row))?;
    fee_limit_fits()?;
    // No contract has such a limit since the energy limit's hard fork, so this reads an
    // account for next to none.
    if row.origin_energy_limit < 0 {
        let creator = address_from_proto(&row.origin_address).filter(|creator| *creator != caller);
        if let Some(creator) = creator {
            if AccountStore::new(state.accounts.clone()).get(&creator)?.is_some() {
                creators_limit(dp, row.origin_energy_limit)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn vm_is_off(ty: ContractType) -> ActuatorError {
    ActuatorError::Validate(match ty {
        ContractType::CreateSmartContract => "vm work is off, need to be opened by the committee",
        _ => "VM work is off, need to be opened by the committee",
    })
}

pub(crate) fn fee_limit_in_range(fee_limit: i64, max: i64) -> bool {
    (0..=max).contains(&fee_limit)
}

/// `getTotalEnergyLimitWithFixRatio`, for a creator who has an account and is not the caller.
pub(crate) fn creators_limit(dp: &DynamicPropertiesStore, limit: i64) -> Result<(), ActuatorError> {
    if limit < 0 && energy_fork(dp)? {
        return Err(ActuatorError::Validate("originEnergyLimit can't be < 0"));
    }
    Ok(())
}

/// `VMActuator.call`, but for the code and the fee limit. The contract's row, if it is asked
/// for.
pub(crate) fn check_call(
    state: &StateBackends,
    dp: &DynamicPropertiesStore,
    call: &TriggerSmartContract,
    with_row: bool,
) -> Result<Option<SmartContract>, ActuatorError> {
    let callee = address_from_proto(&call.contract_address).ok_or(NO_CONTRACT)?;
    let row = if with_row {
        Some(ContractStore::new(state.contracts.clone()).get(&callee)?.ok_or(NO_CONTRACT)?)
    } else {
        None
    };
    check_values(dp, call.call_value, call.call_token_value, call.token_id, None)?;
    Ok(row)
}

/// `VMActuator.create`, but for the fee limit.
pub(crate) fn check_deployment(
    state: &StateBackends,
    dp: &DynamicPropertiesStore,
    create: &CreateSmartContract,
    tx_id: &[u8; 32],
) -> Result<(), ActuatorError> {
    let contract = create.new_contract.as_ref();
    let name = contract.map_or(&[][..], |contract| &contract.name);
    // The name is a `string` of proto3: java's parser refuses a message where it is not
    // UTF-8, so java has no deployment to look at.
    if std::str::from_utf8(name).is_err() {
        return Err(ActuatorError::Validate("Cannot get CreateSmartContract from transaction"));
    }
    let contract = contract
        .filter(|contract| contract.origin_address == create.owner_address)
        .ok_or(ActuatorError::Validate("OwnerAddress is not equals OriginAddress"))?;
    // `checkContractNameLength`: the bytes as they came since VERSION_4_8_2_2. Before,
    // `getName().getBytes()` counted them in the character set of java's host. The network's
    // is taken to be UTF-8, which gives the same number.
    if name.len() > NAME_LENGTH {
        return Err(ActuatorError::Validate("contractName's length cannot be greater than 32"));
    }
    if !(0..=100).contains(&contract.consume_user_resource_percent) {
        return Err(ActuatorError::Validate("percent must be >= 0 and <= 100"));
    }
    // Anybody may have sent something to the address before the contract comes to it.
    let made = Address::from_raw(tron_tvm::execute::derive_top_level_contract_address(tx_id, &create.owner_address));
    if AccountStore::new(state.accounts.clone()).get(&made)?.is_some() {
        let made = tron_crypto::encode_address(&made);
        return Err(ActuatorError::Refused(format!(
            "Trying to create a contract with existing contract address: {made}"
        )));
    }
    check_values(dp, contract.call_value, create.call_token_value, create.token_id, Some(contract.origin_energy_limit))
}

/// The signs of what is sent and of a new contract's own limit, and `checkTokenValueAndId`.
/// The properties are asked only where the answer depends on them.
fn check_values(
    dp: &DynamicPropertiesStore,
    call_value: i64,
    token_value: i64,
    token_id: i64,
    own_limit: Option<i64>,
) -> Result<(), ActuatorError> {
    let is_on = |name: &[u8]| Ok::<_, ActuatorError>(dp.try_get_long(name)? == Some(1));
    let tokens = (token_value, token_id) != (0, 0) && is_on(b"ALLOW_TVM_TRANSFER_TRC10")?;
    let wrong = if call_value < 0 {
        Some("callValue must be >= 0")
    } else if tokens && token_value < 0 {
        Some("tokenValue must be >= 0")
    } else if own_limit.is_some_and(|limit| limit <= 0) {
        Some("The originEnergyLimit must be > 0")
    } else {
        None
    };
    if let Some(wrong) = wrong {
        if energy_fork(dp)? {
            return Err(ActuatorError::Validate(wrong));
        }
    }
    if tokens && is_on(b"ALLOW_MULTI_SIGN")? {
        if token_id != 0 && token_id <= MIN_TOKEN_ID {
            return Err(ActuatorError::Validate("tokenId must be > 1000000"));
        }
        if token_value > 0 && token_id == 0 {
            return Err(ActuatorError::Refused(format!(
                "invalid arguments with tokenValue = {token_value}, tokenId = {token_id}"
            )));
        }
    }
    Ok(())
}

/// `StorageUtils.getEnergyLimitHardFork`.
fn energy_fork(dp: &DynamicPropertiesStore) -> Result<bool, ActuatorError> {
    Ok(tron_chainbase::try_energy_limit_hard_fork_active(dp)?)
}

/// Whether the call may have found no code. One that did takes no energy, unless the block
/// says it ran out of time and it is run so. A look into the store before each call would read
/// the account and the code twice; so the call is run first, and where this says so
/// [`callee_has_code`] is asked and what the call did is dropped.
pub(crate) fn may_have_no_code(outcome: &VmOutcome, recorded_out_of_time: bool) -> bool {
    let (VmOutcome::Success { energy_used, .. }
    | VmOutcome::Revert { energy_used, .. }
    | VmOutcome::TransferFailed { energy_used, .. }
    | VmOutcome::Halt { energy_used, .. }) = outcome
    else {
        return true;
    };
    *energy_used == 0 || recorded_out_of_time
}

/// Whether `callee` can be called by a transaction. java `VMActuator.call` makes a
/// `Program` only for a contract with code, and asks it for its result in any case: for a
/// contract without code that throws before anything is moved or charged, so neither the
/// pool nor a block takes such a transaction, whatever result is written beside it. An
/// inner CALL of such a contract succeeds as ever.
///
/// `row` is the contract's row if the caller has it; it is needed only where there is no
/// code. No contract is java's own refusal, and rows that name a code which is not there are
/// a fault of this database and say nothing of the transaction.
pub(crate) fn callee_has_code(
    state: &StateBackends,
    callee: &Address,
    row: Option<&SmartContract>,
) -> Result<(), ActuatorError> {
    let Some(code) = &state.code else { return Ok(()) };
    let account = AccountStore::new(state.accounts.clone()).get(callee)?;
    if let Some(account) = &account {
        if CodeStore::new(code.clone()).of_account(callee, account)?.is_some() {
            return Ok(());
        }
    }
    let read = match row {
        Some(_) => None,
        None => ContractStore::new(state.contracts.clone()).get(callee)?,
    };
    let contract = row.or(read.as_ref()).ok_or(NO_CONTRACT)?;
    let of_nothing = tron_crypto::hash::keccak256(&[]);
    let names_a_code = |hash: &[u8]| hash.iter().any(|byte| *byte != 0) && hash != of_nothing.as_slice();
    match account {
        Some(account) if !names_a_code(&account.code_hash) && !names_a_code(&contract.code_hash) => {
            Err(ActuatorError::Validate(NO_CODE))
        }
        _ => Err(ActuatorError::Storage(format!("the account or the code of the contract {callee} is not there"))),
    }
}
