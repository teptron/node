//! `TransferContract` actuator — move TRX from `owner_address` to `to_address`.
//!
//! Source: `org.tron.core.actuator.TransferActuator`.
//!
//! * `TRANSFER_FEE` is `0` (java-tron's `ChainConstant.TRANSFER_FEE`).
//!   The only fee that can apply is `createNewAccountFee` when the
//!   recipient doesn't exist yet, read from `DynamicPropertiesStore`.
//!   Both default to 0 so a default-network transfer is fee-free.
//! * The recipient is auto-created (`AccountType::Normal`) if absent.
//! * `forbidTransferToContract` (proposal #35) is enforced: a transfer
//!   whose recipient is an `AccountType::Contract` account is rejected.
//! * `allowTvmCompatibleEvm` (proposal #60) additionally rejects transfers
//!   to a *version-1* contract.

use std::collections::BTreeMap;

use tron_chainbase::{AccountStore, ContractStore, DynamicPropertiesStore};
use tron_proto::{Account, MarketOrderDetail, TransferContract};

use crate::helpers::{address_or, decode_address};
use crate::ActuatorError;

/// `ChainConstant.TRANSFER_FEE = 0` in java-tron. Pinned by a test.
pub const TRANSFER_FEE: i64 = 0;

/// The non-fee fields a java-tron `TransactionResultCapsule` (`ret`)
/// carries beyond `fee`/`contractRet`, surfaced into the stored
/// `TransactionInfo` by `TransactionUtil.buildTransactionInfoInstance`
/// (`chainbase/.../capsule/utils/TransactionUtil.java:98-110`).
///
/// Each field maps 1:1 to a `programResult.getRet().getX()` read in that
/// method and is set by exactly the actuator(s) that produce the value
/// (see each `execute_*`). Non-VM actuators populate these; VM txs leave
/// them at their defaults (the VM path fills the proto fields elsewhere).
/// Defaults mean "unset" and serialise to the proto default (0 / empty),
/// matching java's behaviour when an actuator never touches the field.
///
/// `Eq` is intentionally not derived: `MarketOrderDetail` (a prost message)
/// implements only `PartialEq`, which is all the actuator tests need.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TransactionRetExtras {
    /// `ret.unfreezeAmount` — set by `UnfreezeBalanceActuator` (v1) to the
    /// unfrozen balance (`TransactionUtil:98`).
    pub unfreeze_amount: i64,
    /// `ret.assetIssueID` — `Long.toString(tokenIdNum)` of the asset
    /// created by `AssetIssueActuator` (`TransactionUtil:99`).
    pub asset_issue_id: String,
    /// `ret.exchangeId` — id of the exchange created by
    /// `ExchangeCreateActuator` (`TransactionUtil:100`).
    pub exchange_id: i64,
    /// `ret.withdrawAmount` — the reward allowance withdrawn by
    /// `WithdrawBalanceActuator` (`TransactionUtil:101`).
    pub withdraw_amount: i64,
    /// `ret.withdrawExpireAmount` — the expired-unfreeze balance swept to
    /// the owner's balance by `WithdrawExpireUnfreezeActuator`,
    /// `UnfreezeBalanceV2Actuator`, or `CancelAllUnfreezeV2Actuator`
    /// (`TransactionUtil:102`).
    pub withdraw_expire_amount: i64,
    /// `ret.cancelUnfreezeV2AmountMap` — per-resource (`BANDWIDTH` /
    /// `ENERGY` / `TRON_POWER`) amount restored to frozen-V2 by
    /// `CancelAllUnfreezeV2Actuator` (`TransactionUtil:103`).
    pub cancel_unfreeze_v2_amount: BTreeMap<String, i64>,
    /// `ret.exchangeReceivedAmount` — the other-token amount received by
    /// `ExchangeTransactionActuator` (`TransactionUtil:104`).
    pub exchange_received_amount: i64,
    /// `ret.exchangeInjectAnotherAmount` — the other-token amount injected
    /// alongside the named token by `ExchangeInjectActuator`
    /// (`TransactionUtil:105`).
    pub exchange_inject_another_amount: i64,
    /// `ret.exchangeWithdrawAnotherAmount` — the other-token amount
    /// withdrawn by `ExchangeWithdrawActuator` (`TransactionUtil:106`).
    pub exchange_withdraw_another_amount: i64,
    /// `ret.shieldedTransactionFee` — fee charged by
    /// `ShieldedTransferActuator` (`TransactionUtil:108`).
    pub shielded_transaction_fee: i64,
    /// `ret.orderId` — id of the market order created by
    /// `MarketSellAssetActuator` (`TransactionUtil:109`).
    pub order_id: Vec<u8>,
    /// `ret.orderDetailsList` — per-match fill details appended by the
    /// `MarketSellAssetActuator` matching engine (`TransactionUtil:110`).
    pub order_details: Vec<MarketOrderDetail>,
}

/// Result of a successful execute. Mirrors the energy/bandwidth/fee
/// fields a real `TransactionResultCapsule` would set, but only with
/// what the actuator can actually populate.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ExecutionResult {
    /// Total TRX burned (fee that left the system).
    pub fee: i64,
    /// True if the recipient account was auto-created.
    pub created_recipient: bool,
    /// The java `ret`-derived fields the stored `TransactionInfo` carries
    /// beyond `fee` — populated only by the actuators that produce them.
    pub ret: TransactionRetExtras,
}

/// Read-only validation. Returns `Ok(())` if `contract` would be accepted
/// against the current state of `accounts` + `dynamic_properties`. `contracts`
/// tells the version of a contract that is to receive (proposal #60).
///
/// Does **not** mutate any store.
pub fn validate_transfer(
    accounts: &AccountStore,
    contracts: Option<&ContractStore>,
    dynamic_properties: &DynamicPropertiesStore,
    contract: &TransferContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid ownerAddress!")?;
    let to = address_or(&contract.to_address, "Invalid toAddress!")?;

    if owner == to {
        return Err(ActuatorError::Validate("Cannot transfer TRX to yourself."));
    }

    // java TransferActuator.validate checks owner existence *before* the
    // amount bound: an amount-0 transfer from an unknown account is rejected
    // as "no OwnerAccount", not as a bad amount.
    let owner_account = accounts
        .get(&owner)?
        .ok_or(ActuatorError::Validate("Validate TransferContract error, no OwnerAccount."))?;

    if contract.amount <= 0 {
        return Err(ActuatorError::Validate("Amount must be greater than 0."));
    }

    let to_account = accounts.get(&to)?;
    let mut fee = TRANSFER_FEE;
    if to_account.is_none() {
        let create_fee = dynamic_properties
            .get_long(CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT)
            .unwrap_or(0);
        fee = fee
            .checked_add(create_fee)
            .ok_or(ActuatorError::Overflow)?;
    }

    // `FORBID_TRANSFER_TO_CONTRACT` (proposal #35): once active, a bare
    // TransferContract may not target a smart-contract account — value must
    // reach a contract through TriggerSmartContract so the callee's fallback
    // runs. java raises "Cannot transfer TRX to a smartContract." here, after
    // the create-account fee is folded in and before the balance check.
    let to_contract = to_account
        .as_ref()
        .is_some_and(|a| a.r#type == tron_proto::AccountType::Contract as i32);
    if to_contract && dynamic_properties.get_long(FORBID_TRANSFER_TO_CONTRACT) == Some(1) {
        return Err(ActuatorError::Validate("Cannot transfer TRX to a smartContract."));
    }
    // Proposal #60 alone still lets TRX go to a contract of the old version.
    if to_contract && dynamic_properties.get_long(b"ALLOW_TVM_COMPATIBLE_EVM") == Some(1) {
        let row = contracts.map(|store| store.get(&to)).transpose()?.flatten();
        match row {
            None => {
                return Err(ActuatorError::Validate(
                    "Account type is Contract, but it is not exist in contract store.",
                ))
            }
            Some(row) if row.version == 1 => {
                return Err(ActuatorError::Validate(
                    "Cannot transfer TRX to a smartContract which version is one. \
                     Instead please use TriggerSmartContract ",
                ))
            }
            Some(_) => {}
        }
    }

    let needed = contract
        .amount
        .checked_add(fee)
        .ok_or(ActuatorError::Overflow)?;
    if owner_account.balance < needed {
        return Err(ActuatorError::Validate(
            "Validate TransferContract error, balance is not sufficient.",
        ));
    }

    // Recipient overflow check (java-tron does `addExact(toBalance, amount)`).
    if let Some(to_account) = &to_account {
        to_account
            .balance
            .checked_add(contract.amount)
            .ok_or(ActuatorError::Overflow)?;
    }

    Ok(())
}

/// Apply the transfer. Caller must have already passed [`validate_transfer`]
/// against the same state.
pub fn execute_transfer(
    accounts: &AccountStore,
    dynamic_properties: &DynamicPropertiesStore,
    contract: &TransferContract,
) -> Result<ExecutionResult, ActuatorError> {
    let owner = decode_address(&contract.owner_address).ok_or(ActuatorError::InvalidOwnerAddress)?;
    let to = decode_address(&contract.to_address).ok_or(ActuatorError::InvalidToAddress)?;

    let mut owner_account = accounts
        .get(&owner)?
        .ok_or(ActuatorError::OwnerAccountMissing)?;

    let mut to_account = accounts.get(&to)?;
    let mut fee = TRANSFER_FEE;
    let mut created_recipient = false;
    if to_account.is_none() {
        let create_fee = dynamic_properties
            .get_long(CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT)
            .unwrap_or(0);
        fee = fee
            .checked_add(create_fee)
            .ok_or(ActuatorError::Overflow)?;
        let mut new_acct = Account {
            address: to.as_bytes().to_vec(),
            r#type: tron_proto::AccountType::Normal as i32,
            create_time: dynamic_properties
                .latest_block_header_timestamp()
                .unwrap_or(0),
            ..Default::default()
        };
        // java attaches the default owner+active[id=2] permission to every
        // account it creates when ALLOW_MULTI_SIGN is on (TransferActuator →
        // `new AccountCapsule(.., withDefaultPermission, ..)`).
        crate::permission::apply_default_account_permissions(&mut new_acct, dynamic_properties);
        to_account = Some(new_acct);
        created_recipient = true;
    }

    // Deduct (amount + fee) from owner.
    let total_out = contract
        .amount
        .checked_add(fee)
        .ok_or(ActuatorError::Overflow)?;
    owner_account.balance = owner_account
        .balance
        .checked_sub(total_out)
        .ok_or(ActuatorError::Overflow)?;
    accounts.put(&owner, &owner_account)?;

    // java TransferActuator.execute (TransferActuator.java:60-65): after
    // debiting the owner it sends `fee` to the blackhole — `burnTrx(fee)` on
    // the `supportBlackHoleOptimization()` path, else crediting the blackhole
    // *account* (the from-genesis arm); `dispose_fee_to_blackhole` does both.
    // The fee is the create-new-account fee, 0 on mainnet, so this is inert in
    // practice but stays exact if a proposal ever raises
    // CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT.
    tron_chainbase::dispose_fee_to_blackhole(accounts, dynamic_properties, fee)?;

    // Credit amount to recipient.
    let mut to_acct = to_account.expect("filled in above");
    to_acct.balance = to_acct
        .balance
        .checked_add(contract.amount)
        .ok_or(ActuatorError::Overflow)?;
    accounts.put(&to, &to_acct)?;

    Ok(ExecutionResult {
        fee,
        created_recipient,
        ..Default::default()
    })
}

/// The fee for an account made by a system contract. Shared with
/// `TransferAsset`, which charges the same fee when it creates a recipient.
pub(crate) const CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT: &[u8] =
    b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT";

/// Proposal #35 (`ForbidTransferToContract`). While set, `TransferContract`
/// and `TransferAssetContract` may not target an `AccountType::Contract`
/// recipient. Shared with `TransferAsset`, which enforces the same rule.
pub(crate) const FORBID_TRANSFER_TO_CONTRACT: &[u8] = b"FORBID_TRANSFER_TO_CONTRACT";
