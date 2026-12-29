//! The refusal to validate or execute a smart contract from the actuator layer.
//!
//! `CreateSmartContract` and `TriggerSmartContract` are executed by
//! `tron_executor::execute_vm_tx`: the EVM needs the `code`, `storage_row`,
//! `contract_state` and `block_index` stores, which `ActuatorStores` doesn't
//! carry, and `tron_executor::validate_vm_contract` is what the pool asks. Whoever
//! dispatches them here gets the errors below.

use crate::transfer::ExecutionResult;
use crate::ActuatorError;

pub fn validate_vm() -> Result<(), ActuatorError> {
    Err(ActuatorError::NotImplemented("a call or a deployment is validated by tron_executor::validate_vm_contract"))
}

pub fn execute_vm() -> Result<ExecutionResult, ActuatorError> {
    Err(ActuatorError::NotImplemented(
        "VMActuator routed via tron-executor::execute_vm_tx; call sites \
         must use that path, not dispatch_execute",
    ))
}
