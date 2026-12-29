//! v1 Freeze actuators (deprecated): FreezeBalance, UnfreezeBalance.
//!
//! Closed once Stake 2.0 is live (`supportUnfreezeDelay`): from then on
//! [`crate::freeze_v2`] takes the stakes, and what was staked here can only be
//! unfrozen.
//!
//! Sources: `FreezeBalanceActuator`, `UnfreezeBalanceActuator`.

use tron_chainbase::{
    AccountStore, DelegatedResourceAccountIndexStore, DelegatedResourceStore, DelegationStore,
    DynamicPropertiesStore, VotesStore,
};
use tron_crypto::address::Address;
use tron_proto::account::Frozen;
use tron_proto::{
    Account, AccountType, DelegatedResource, FreezeBalanceContract, UnfreezeBalanceContract,
};

use crate::helpers::{
    account_missing, address_or, check_add, check_sub, no_account, readable, require_owner,
};
use crate::transfer::ExecutionResult;
use crate::ActuatorError;

/// 1 TRX = 1,000,000 sun. Smallest freeze amount.
pub const TRX_PRECISION: i64 = 1_000_000;
/// 3 days in **milliseconds** — minimum freeze duration.
pub const FROZEN_PERIOD_MS: i64 = 3 * 24 * 60 * 60 * 1000;

// =============================================================================
// FreezeBalanceActuator (v1)
// =============================================================================

pub fn validate_freeze_balance(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &FreezeBalanceContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    let account = accounts.get(&owner)?.ok_or_else(|| no_account(&owner))?;
    check_frozen_amount(contract.frozen_balance)?;
    if account.frozen.len() > 1 {
        return Err(ActuatorError::Validate("frozenCount must be 0 or 1"));
    }
    check_covers_frozen(&account, contract.frozen_balance)?;
    let min = dyn_props.get_long(b"MIN_FROZEN_TIME").unwrap_or(3);
    let max = dyn_props.get_long(b"MAX_FROZEN_TIME").unwrap_or(3);
    if contract.frozen_duration < min || contract.frozen_duration > max {
        return Err(ActuatorError::Refused(format!(
            "frozenDuration must be less than {max} days and more than {min} days"
        )));
    }
    // Resource code 0=BANDWIDTH, 1=ENERGY, 2=TRON_POWER (per ResourceCode enum).
    // java `FreezeBalanceActuator.validate`: TRON_POWER is only valid under the
    // new resource model, and even then
    // cannot be delegated to a receiver. BANDWIDTH/ENERGY are always valid.
    check_frozen_resource(dyn_props, contract.resource)?;
    if contract.resource == 2 && !contract.receiver_address.is_empty() {
        return Err(ActuatorError::Validate(
            "TRON_POWER is not allowed to delegate to other accounts.",
        ));
    }

    // java `FreezeBalanceActuator.validate` receiver branch: when a receiver is
    // set and ALLOW_DELEGATE_RESOURCE is on, the freeze delegates the resource.
    // The receiver must be a valid, existing, non-self account; once
    // ALLOW_TVM_CONSTANTINOPLE is live a contract receiver is rejected.
    // java guards the receiver block on `!isEmpty(receiver) && supportDR()`
    // (FreezeBalanceActuator.java:245 / UnfreezeBalanceActuator.java:339), so
    // `DecodeUtil.addressValid` runs only once ALLOW_DELEGATE_RESOURCE is on.
    // Pre-activation a non-empty malformed receiver is ignored (pure self-op);
    // decoding it unconditionally would reject a tx java accepts.
    let support_dr = dyn_props.get_long(b"ALLOW_DELEGATE_RESOURCE").unwrap_or(0) == 1;
    let receiver = if support_dr {
        decode_receiver(&contract.receiver_address, &owner)?
    } else {
        None
    };
    if let (Some(receiver), true) = (receiver, support_dr) {
        let receiver_account = accounts
            .get(&receiver)?
            .ok_or_else(|| no_account(&receiver))?;
        if dyn_props.get_long(b"ALLOW_TVM_CONSTANTINOPLE").unwrap_or(0) == 1
            && receiver_account.r#type == AccountType::Contract as i32
        {
            return Err(ActuatorError::Validate(
                "Do not allow delegate resources to contract addresses",
            ));
        }
    }
    // java `FreezeBalanceActuator.validate` final gate (FreezeBalanceActuator.java
    // :271-274): once Stake 2.0 is live (`supportUnfreezeDelay()`, i.e.
    // UNFREEZE_DELAY_DAYS > 0) the legacy v1 FreezeBalanceContract is closed
    // entirely — every v1 freeze is rejected, after the resource/receiver checks
    // above. On the mainnet snapshot the delay is active, so no v1 freeze can be
    // produced or replayed; this gate keeps admission/production parity with java.
    if dyn_props.support_unfreeze_delay() {
        return Err(ActuatorError::Validate("freeze v2 is open, old freeze is closed"));
    }
    Ok(())
}

/// What both freezes ask of the amount.
pub(crate) fn check_frozen_amount(amount: i64) -> Result<(), ActuatorError> {
    if amount <= 0 {
        return Err(ActuatorError::Validate("frozenBalance must be positive"));
    }
    if amount < TRX_PRECISION {
        return Err(ActuatorError::Validate(
            "frozenBalance must be greater than or equal to 1 TRX",
        ));
    }
    Ok(())
}

pub(crate) fn check_covers_frozen(account: &Account, amount: i64) -> Result<(), ActuatorError> {
    if amount > account.balance {
        return Err(ActuatorError::Validate(
            "frozenBalance must be less than or equal to accountBalance",
        ));
    }
    Ok(())
}

/// BANDWIDTH and ENERGY can always be frozen for, TRON_POWER under the new
/// resource model.
pub(crate) fn check_frozen_resource(
    dyn_props: &DynamicPropertiesStore,
    resource: i32,
) -> Result<(), ActuatorError> {
    match (resource, tron_tvm::votes::new_resource_model(dyn_props)) {
        (0 | 1, _) | (2, true) => Ok(()),
        (_, true) => Err(ActuatorError::Validate(
            "ResourceCode error, valid ResourceCode[BANDWIDTH、ENERGY、TRON_POWER]",
        )),
        (_, false) => Err(ActuatorError::Validate(
            "ResourceCode error, valid ResourceCode[BANDWIDTH、ENERGY]",
        )),
    }
}

/// java's words of both unfreezes for a resource they do not know.
pub(crate) fn unknown_resource(dyn_props: &DynamicPropertiesStore) -> ActuatorError {
    ActuatorError::Validate(if tron_tvm::votes::new_resource_model(dyn_props) {
        "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy、TRON_POWER]"
    } else {
        "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy]"
    })
}

#[allow(clippy::too_many_arguments)]
pub fn execute_freeze_balance(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    delegated_resources: &DelegatedResourceStore,
    index: Option<&DelegatedResourceAccountIndexStore>,
    contract: &FreezeBalanceContract,
) -> Result<ExecutionResult, ActuatorError> {
    let owner = require_owner(&contract.owner_address)?;
    let mut account = accounts
        .get(&owner)?
        .ok_or(ActuatorError::OwnerAccountMissing)?;
    if tron_tvm::votes::new_resource_model(dyn_props) {
        tron_tvm::votes::initialize_old_tron_power(&mut account);
    }
    // java computes `newBalance` up front from the value read before any
    // delegate-side mutation, then assigns it last; the owner debit is
    // independent of the delegate bookkeeping, so the order matches.
    let new_balance = check_sub(account.balance, contract.frozen_balance)?;

    let now = dyn_props.latest_block_header_timestamp().unwrap_or(0);
    let expire = now + contract.frozen_duration * FROZEN_PERIOD_MS / 3; // duration is in days; we treat 1 = 3-day base

    // java guards the receiver block on `!isEmpty(receiver) && supportDR()`
    // (FreezeBalanceActuator.java:245 / UnfreezeBalanceActuator.java:339), so
    // `DecodeUtil.addressValid` runs only once ALLOW_DELEGATE_RESOURCE is on.
    // Pre-activation a non-empty malformed receiver is ignored (pure self-op);
    // decoding it unconditionally would reject a tx java accepts.
    let support_dr = dyn_props.get_long(b"ALLOW_DELEGATE_RESOURCE").unwrap_or(0) == 1;
    let receiver = if support_dr {
        decode_receiver(&contract.receiver_address, &owner)?
    } else {
        None
    };

    // Chain-wide weight delta. java-tron's `FreezeBalanceActuator.addTotalWeight`:
    //   weight = allowNewReward() ? increment : freezeBalance / TRX_PRECISION
    // For a SELF freeze `increment = floor(newFrozen / TRX_PRECISION) -
    // floor(oldFrozen / TRX_PRECISION)` over the resource's coalesced V1 frozen
    // balance (`getFrozenBalance()` for BANDWIDTH, `getEnergyFrozenBalance()`
    // for ENERGY); for a DELEGATE freeze `increment` is the receiver-side
    // acquired-balance floored difference returned by `delegateResource`.
    // The two forms differ by up to 1 per freeze whenever the existing
    // frozen/acquired balance holds a fractional TRX.
    let allow_new_reward = dyn_props.get_long(b"ALLOW_NEW_REWARD").unwrap_or(0) == 1;
    let weight_of = |increment: i64| -> i64 {
        if allow_new_reward {
            increment
        } else {
            contract.frozen_balance / TRX_PRECISION
        }
    };

    match contract.resource {
        // BANDWIDTH.
        0 => {
            let increment = if let (Some(receiver), true) = (receiver, support_dr) {
                // === Delegate (receiver) branch — java `delegateResource(...,
                // isBandwidth=true, ...)` + `addDelegatedFrozenBalanceForBandwidth`. ===
                let inc = delegate_resource_v1(
                    accounts,
                    dyn_props,
                    delegated_resources,
                    index,
                    &owner,
                    &receiver,
                    true,
                    contract.frozen_balance,
                    expire,
                )?;
                account.delegated_frozen_balance_for_bandwidth = check_add(
                    account.delegated_frozen_balance_for_bandwidth,
                    contract.frozen_balance,
                )?;
                inc
            } else {
                // === Self branch — coalesce into the single legacy `frozen`
                // entry (java keeps at most 1 there — `getFrozenBalance()`). ===
                let old_balance = account.frozen.first().map(|f| f.frozen_balance).unwrap_or(0);
                let new_frozen = check_add(old_balance, contract.frozen_balance)?;
                if let Some(existing) = account.frozen.first_mut() {
                    existing.frozen_balance = new_frozen;
                    existing.expire_time = expire;
                } else {
                    account.frozen.push(Frozen {
                        frozen_balance: new_frozen,
                        expire_time: expire,
                    });
                }
                new_frozen / TRX_PRECISION - old_balance / TRX_PRECISION
            };
            dyn_props.add_total_net_weight(weight_of(increment));
        }
        // ENERGY: coalesce into `AccountResource.frozen_balance_for_energy`
        // (java `getEnergyFrozenBalance()` / `setFrozenForEnergy`) on the self
        // path; on the delegate path bump `delegated_frozen_balance_for_energy`.
        1 => {
            let increment = if let (Some(receiver), true) = (receiver, support_dr) {
                // === Delegate (receiver) branch — java `delegateResource(...,
                // isBandwidth=false, ...)` + `addDelegatedFrozenBalanceForEnergy`. ===
                let inc = delegate_resource_v1(
                    accounts,
                    dyn_props,
                    delegated_resources,
                    index,
                    &owner,
                    &receiver,
                    false,
                    contract.frozen_balance,
                    expire,
                )?;
                let res = account.account_resource.get_or_insert_with(Default::default);
                res.delegated_frozen_balance_for_energy = check_add(
                    res.delegated_frozen_balance_for_energy,
                    contract.frozen_balance,
                )?;
                inc
            } else {
                // === Self branch: energy has a place of its own, not the
                // BANDWIDTH `frozen` list; the V1 unfreeze reads it there. ===
                let res = account.account_resource.get_or_insert_with(Default::default);
                let old_balance = res
                    .frozen_balance_for_energy
                    .as_ref()
                    .map(|f| f.frozen_balance)
                    .unwrap_or(0);
                let new_frozen = check_add(old_balance, contract.frozen_balance)?;
                res.frozen_balance_for_energy = Some(Frozen {
                    frozen_balance: new_frozen,
                    expire_time: expire,
                });
                new_frozen / TRX_PRECISION - old_balance / TRX_PRECISION
            };
            dyn_props.add_total_energy_weight(weight_of(increment));
        }
        // TRON_POWER, under the new resource model alone.
        _ => {
            let old_balance = account.tron_power.as_ref().map_or(0, |f| f.frozen_balance);
            let new_frozen = check_add(old_balance, contract.frozen_balance)?;
            account.tron_power = Some(Frozen { frozen_balance: new_frozen, expire_time: expire });
            let increment = new_frozen / TRX_PRECISION - old_balance / TRX_PRECISION;
            dyn_props.add_total_tron_power_weight(weight_of(increment));
        }
    }

    account.balance = new_balance;
    accounts.put(&owner, &account)?;
    Ok(ExecutionResult::default())
}

/// java-tron `FreezeBalanceActuator.delegateResource` — record a V1
/// `from → to` delegation of `balance` sun of BANDWIDTH (`is_bandwidth`)
/// or ENERGY, expiring at `expire`. Coalesces into the per-(from,to)
/// `DelegatedResource` V1 row, updates the bidirectional account index,
/// credits the receiver's `acquired_delegated_frozen_balance_for_*`, and
/// returns the receiver-side floored weight increment
/// (`floor(newAcquired/1e6) - floor(oldAcquired/1e6)`).
#[allow(clippy::too_many_arguments)]
fn delegate_resource_v1(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    delegated_resources: &DelegatedResourceStore,
    index: Option<&DelegatedResourceAccountIndexStore>,
    owner: &Address,
    receiver: &Address,
    is_bandwidth: bool,
    balance: i64,
    expire: i64,
) -> Result<i64, ActuatorError> {
    // 1. Coalesce into the per-(from,to) V1 row. java's `addFrozenBalanceFor*`
    //    (existing row) adds the balance and overwrites the expiry;
    //    `setFrozenBalanceFor*` (new row) sets both — identical end state.
    let key = DelegatedResourceStore::v1_key(owner, receiver);
    let mut row = delegated_resources
        .get_raw(&key)?
        .unwrap_or_else(|| DelegatedResource {
            from: owner.as_bytes().to_vec(),
            to: receiver.as_bytes().to_vec(),
            ..Default::default()
        });
    if is_bandwidth {
        row.frozen_balance_for_bandwidth =
            check_add(row.frozen_balance_for_bandwidth, balance)?;
        row.expire_time_for_bandwidth = expire;
    } else {
        row.frozen_balance_for_energy = check_add(row.frozen_balance_for_energy, balance)?;
        row.expire_time_for_energy = expire;
    }
    delegated_resources.put_raw(&key, &row)?;

    // 2. Bidirectional account index. java writes the per-pair rows directly
    //    once ALLOW_DELEGATE_OPTIMIZATION is on (lazily converting any legacy
    //    aggregate row first); the pre-optimization branch appends the
    //    counterparty to each side's aggregate list (dead on mainnet, kept for
    //    parity).
    if let Some(index) = index {
        if dyn_props.get_long(b"ALLOW_DELEGATE_OPTIMIZATION").unwrap_or(0) == 1 {
            index.convert(owner)?;
            index.convert(receiver)?;
            index.delegate_v1(owner, receiver, now_ts(dyn_props))?;
        } else {
            let okey = DelegatedResourceAccountIndexStore::legacy_key(owner);
            let mut o = index.get_raw(&okey)?.unwrap_or_default();
            if !o.to_accounts.iter().any(|a| a == receiver.as_bytes()) {
                o.to_accounts.push(receiver.as_bytes().to_vec());
            }
            index.put_raw(&okey, &o)?;

            let rkey = DelegatedResourceAccountIndexStore::legacy_key(receiver);
            let mut r = index.get_raw(&rkey)?.unwrap_or_default();
            if !r.from_accounts.iter().any(|a| a == owner.as_bytes()) {
                r.from_accounts.push(owner.as_bytes().to_vec());
            }
            index.put_raw(&rkey, &r)?;
        }
    }

    // 3. Credit the receiver's acquired balance and return its floored weight
    //    increment. java uses the plain `addAcquiredDelegatedFrozenBalanceFor*`
    //    (no max(0) clamp on the delegate path).
    let mut receiver_account = accounts
        .get(receiver)?
        .ok_or(ActuatorError::TargetAccountMissing)?;
    let increment = if is_bandwidth {
        let old_w = receiver_account.acquired_delegated_frozen_balance_for_bandwidth / TRX_PRECISION;
        receiver_account.acquired_delegated_frozen_balance_for_bandwidth = check_add(
            receiver_account.acquired_delegated_frozen_balance_for_bandwidth,
            balance,
        )?;
        receiver_account.acquired_delegated_frozen_balance_for_bandwidth / TRX_PRECISION - old_w
    } else {
        let res = receiver_account
            .account_resource
            .get_or_insert_with(Default::default);
        let old_w = res.acquired_delegated_frozen_balance_for_energy / TRX_PRECISION;
        res.acquired_delegated_frozen_balance_for_energy = check_add(
            res.acquired_delegated_frozen_balance_for_energy,
            balance,
        )?;
        res.acquired_delegated_frozen_balance_for_energy / TRX_PRECISION - old_w
    };
    accounts.put(receiver, &receiver_account)?;
    Ok(increment)
}

/// `DynamicPropertiesStore.getLatestBlockHeaderTimestamp` — the index
/// `delegate_v1` timestamp source on the optimized path.
fn now_ts(dyn_props: &DynamicPropertiesStore) -> i64 {
    dyn_props.latest_block_header_timestamp().unwrap_or(0)
}

// =============================================================================
// UnfreezeBalanceActuator (v1)
// =============================================================================

/// Decode the optional `receiver_address`. `None` when empty; error when it is
/// the owner's or malformed, in java's order.
fn decode_receiver(raw: &[u8], owner: &Address) -> Result<Option<Address>, ActuatorError> {
    if raw.is_empty() {
        return Ok(None);
    }
    if raw == owner.as_bytes() {
        return Err(ActuatorError::Validate(
            "receiverAddress must not be the same as ownerAddress",
        ));
    }
    address_or(raw, "Invalid receiverAddress").map(Some)
}

pub fn validate_unfreeze_balance(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    delegated_resources: &DelegatedResourceStore,
    contract: &UnfreezeBalanceContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;
    let account = accounts
        .get(&owner)?
        .ok_or_else(|| account_missing(&owner))?;
    let now = dyn_props.latest_block_header_timestamp().unwrap_or(0);
    // java guards the receiver block on `!isEmpty(receiver) && supportDR()`
    // (FreezeBalanceActuator.java:245 / UnfreezeBalanceActuator.java:339), so
    // `DecodeUtil.addressValid` runs only once ALLOW_DELEGATE_RESOURCE is on.
    // Pre-activation a non-empty malformed receiver is ignored (pure self-op);
    // decoding it unconditionally would reject a tx java accepts.
    let support_dr = dyn_props.get_long(b"ALLOW_DELEGATE_RESOURCE").unwrap_or(0) == 1;
    let receiver = if support_dr {
        decode_receiver(&contract.receiver_address, &owner)?
    } else {
        None
    };

    if let (Some(receiver), true) = (receiver, support_dr) {
        // === Delegated (receiver) branch — java validate ===
        let allow_constantinople =
            dyn_props.get_long(b"ALLOW_TVM_CONSTANTINOPLE").unwrap_or(0);
        let receiver_account = accounts.get(&receiver)?;
        if allow_constantinople == 0 && receiver_account.is_none() {
            return Err(ActuatorError::Refused(format!(
            "Receiver Account[{}] does not exist",
            readable(receiver.as_bytes()),
        )));
        }
        let key = DelegatedResourceStore::v1_key(&owner, &receiver);
        let row = delegated_resources
            .get_raw(&key)?
            .ok_or(ActuatorError::Validate("delegated Resource does not exist"))?;
        let allow_solidity_059 =
            dyn_props.get_long(b"ALLOW_TVM_SOLIDITY_059").unwrap_or(0);
        // The acquired-balance consistency check only applies to a real,
        // non-contract receiver in the pre-Solidity059 era (java's nested
        // gates) — on mainnet (both flags = 1) it never fires.
        let acquired_check = |acquired: i64, delegated: i64, names: [&str; 2]| {
            let applies = if allow_constantinople == 0 {
                true
            } else {
                allow_solidity_059 != 1
                    && matches!(&receiver_account, Some(r)
                        if r.r#type != AccountType::Contract as i32)
            };
            if applies && acquired < delegated {
                return Err(ActuatorError::Refused(format!(
                    "AcquiredDelegatedFrozenBalanceFor{}[{acquired}] < {}[{delegated}]",
                    names[0], names[1],
                )));
            }
            Ok::<(), ActuatorError>(())
        };
        match contract.resource {
            0 => {
                if row.frozen_balance_for_bandwidth <= 0 {
                    return Err(ActuatorError::Validate("no delegatedFrozenBalance(BANDWIDTH)"));
                }
                acquired_check(
                    receiver_account
                        .as_ref()
                        .map(|r| r.acquired_delegated_frozen_balance_for_bandwidth)
                        .unwrap_or(0),
                    row.frozen_balance_for_bandwidth,
                    ["Bandwidth", "delegatedBandwidth"],
                )?;
                if row.expire_time_for_bandwidth > now {
                    return Err(ActuatorError::Validate("It's not time to unfreeze."));
                }
            }
            1 => {
                if row.frozen_balance_for_energy <= 0 {
                    return Err(ActuatorError::Validate("no delegateFrozenBalance(Energy)"));
                }
                acquired_check(
                    receiver_account
                        .as_ref()
                        .and_then(|r| r.account_resource.as_ref())
                        .map(|r| r.acquired_delegated_frozen_balance_for_energy)
                        .unwrap_or(0),
                    row.frozen_balance_for_energy,
                    ["Energy", "delegatedEnergy"],
                )?;
                // java `getExpireTimeForEnergy(store)`: pre-multisign-fork
                // databases stored the energy expiry in the bandwidth slot;
                // mainnet (ALLOW_MULTI_SIGN = 1) reads the energy field.
                let expire = if dyn_props.get_long(b"ALLOW_MULTI_SIGN").unwrap_or(0) == 0 {
                    row.expire_time_for_bandwidth
                } else {
                    row.expire_time_for_energy
                };
                if expire > now {
                    return Err(ActuatorError::Validate("It's not time to unfreeze."));
                }
            }
            // A stake for votes cannot be delegated, whatever the model.
            _ => {
                return Err(ActuatorError::Validate(
                    "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy]",
                ))
            }
        }
        return Ok(());
    }

    // === Owner branch — java validate ===
    match contract.resource {
        0 => {
            if account.frozen.is_empty() {
                return Err(ActuatorError::Validate("no frozenBalance(BANDWIDTH)"));
            }
            if !account.frozen.iter().any(|f| f.expire_time <= now) {
                return Err(ActuatorError::Validate("It's not time to unfreeze(BANDWIDTH)."));
            }
        }
        1 => {
            let frozen_energy = account
                .account_resource
                .as_ref()
                .and_then(|r| r.frozen_balance_for_energy.as_ref());
            match frozen_energy {
                Some(f) if f.frozen_balance > 0 => {
                    if f.expire_time > now {
                        return Err(ActuatorError::Validate("It's not time to unfreeze(Energy)."));
                    }
                }
                _ => return Err(ActuatorError::Validate("no frozenBalance(Energy)")),
            }
        }
        2 if tron_tvm::votes::new_resource_model(dyn_props) => {
            let frozen = account.tron_power.clone().unwrap_or_default();
            if frozen.frozen_balance <= 0 {
                return Err(ActuatorError::Validate("no frozenBalance(TronPower)"));
            }
            if frozen.expire_time > now {
                return Err(ActuatorError::Validate("It's not time to unfreeze(TronPower)."));
            }
        }
        _ => return Err(unknown_resource(dyn_props)),
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn execute_unfreeze_balance(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    votes_store: &VotesStore,
    delegation: &DelegationStore,
    delegated_resources: &DelegatedResourceStore,
    index: Option<&DelegatedResourceAccountIndexStore>,
    reward_vi: Option<&tron_chainbase::RewardViStore>,
    contract: &UnfreezeBalanceContract,
) -> Result<ExecutionResult, ActuatorError> {
    let owner = require_owner(&contract.owner_address)?;

    // java-tron settles pending voter rewards BEFORE touching the stake
    // (`mortgageService.withdrawReward(ownerAddress)` at the top of
    // `UnfreezeBalanceActuator.execute`) — the reward window must close
    // against the votes/cycle markers as they stood.
    tron_tvm::reward::withdraw_reward_actuator(&owner, accounts, delegation, dyn_props, reward_vi)?;

    let mut account = accounts
        .get(&owner)?
        .ok_or(ActuatorError::OwnerAccountMissing)?;
    let new_model = tron_tvm::votes::new_resource_model(dyn_props);
    if new_model {
        tron_tvm::votes::initialize_old_tron_power(&mut account);
    }
    let now = dyn_props.latest_block_header_timestamp().unwrap_or(0);
    // java guards the receiver block on `!isEmpty(receiver) && supportDR()`
    // (FreezeBalanceActuator.java:245 / UnfreezeBalanceActuator.java:339), so
    // `DecodeUtil.addressValid` runs only once ALLOW_DELEGATE_RESOURCE is on.
    // Pre-activation a non-empty malformed receiver is ignored (pure self-op);
    // decoding it unconditionally would reject a tx java accepts.
    let support_dr = dyn_props.get_long(b"ALLOW_DELEGATE_RESOURCE").unwrap_or(0) == 1;
    let receiver = if support_dr {
        decode_receiver(&contract.receiver_address, &owner)?
    } else {
        None
    };

    // `unfreeze_balance` (sun) and `decrease` (TRX-unit weight delta as a
    // floor-DIFFERENCE — java computes `new/1e6 − old/1e6` per branch,
    // which differs from `−unfrozen/1e6` whenever fractional TRX remains;
    // using the naive form drifted TOTAL_NET/ENERGY_WEIGHT).
    let mut unfreeze_balance: i64 = 0;
    let mut decrease: i64 = 0;

    if let (Some(receiver), true) = (receiver, support_dr) {
        // === Delegated (receiver) branch — java execute ===
        let key = DelegatedResourceStore::v1_key(&owner, &receiver);
        let mut row = delegated_resources
            .get_raw(&key)?
            .ok_or(ActuatorError::DelegatedResourceMissing)?;
        match contract.resource {
            0 => {
                unfreeze_balance = row.frozen_balance_for_bandwidth;
                row.frozen_balance_for_bandwidth = 0;
                row.expire_time_for_bandwidth = 0;
                account.delegated_frozen_balance_for_bandwidth = account
                    .delegated_frozen_balance_for_bandwidth
                    .saturating_sub(unfreeze_balance);
            }
            1 => {
                unfreeze_balance = row.frozen_balance_for_energy;
                row.frozen_balance_for_energy = 0;
                row.expire_time_for_energy = 0;
                let res = account.account_resource.get_or_insert_with(Default::default);
                res.delegated_frozen_balance_for_energy = res
                    .delegated_frozen_balance_for_energy
                    .saturating_sub(unfreeze_balance);
            }
            _ => return Err(ActuatorError::InvalidResourceCode),
        }

        // Receiver-side acquired-balance return. java skips it when
        // Constantinople is active AND the receiver is missing or a
        // contract (a contract can't hold acquired balance post-fork);
        // the weight then shrinks by the full delegation.
        let allow_constantinople =
            dyn_props.get_long(b"ALLOW_TVM_CONSTANTINOPLE").unwrap_or(0);
        let allow_solidity_059 =
            dyn_props.get_long(b"ALLOW_TVM_SOLIDITY_059").unwrap_or(0);
        let receiver_account = accounts.get(&receiver)?;
        let take_receiver_path = allow_constantinople == 0
            || matches!(&receiver_account, Some(r)
                if r.r#type != AccountType::Contract as i32);
        if take_receiver_path {
            let mut r = receiver_account.ok_or(ActuatorError::TargetAccountMissing)?;
            match contract.resource {
                0 => {
                    let mut old_w =
                        r.acquired_delegated_frozen_balance_for_bandwidth / TRX_PRECISION;
                    if allow_solidity_059 == 1
                        && r.acquired_delegated_frozen_balance_for_bandwidth
                            < unfreeze_balance
                    {
                        old_w = unfreeze_balance / TRX_PRECISION;
                        r.acquired_delegated_frozen_balance_for_bandwidth = 0;
                    } else {
                        r.acquired_delegated_frozen_balance_for_bandwidth = r
                            .acquired_delegated_frozen_balance_for_bandwidth
                            .saturating_sub(unfreeze_balance);
                    }
                    let new_w =
                        r.acquired_delegated_frozen_balance_for_bandwidth / TRX_PRECISION;
                    decrease = new_w - old_w;
                }
                1 => {
                    let res = r.account_resource.get_or_insert_with(Default::default);
                    let mut old_w =
                        res.acquired_delegated_frozen_balance_for_energy / TRX_PRECISION;
                    if allow_solidity_059 == 1
                        && res.acquired_delegated_frozen_balance_for_energy
                            < unfreeze_balance
                    {
                        old_w = unfreeze_balance / TRX_PRECISION;
                        res.acquired_delegated_frozen_balance_for_energy = 0;
                    } else {
                        res.acquired_delegated_frozen_balance_for_energy = res
                            .acquired_delegated_frozen_balance_for_energy
                            .saturating_sub(unfreeze_balance);
                    }
                    let new_w =
                        res.acquired_delegated_frozen_balance_for_energy / TRX_PRECISION;
                    decrease = new_w - old_w;
                }
                _ => {}
            }
            accounts.put(&receiver, &r)?;
        } else {
            decrease = -(unfreeze_balance / TRX_PRECISION);
        }

        account.balance = check_add(account.balance, unfreeze_balance)?;

        if row.frozen_balance_for_bandwidth == 0 && row.frozen_balance_for_energy == 0 {
            delegated_resources.delete_raw(&key)?;
            if let Some(idx) = index {
                if dyn_props.get_long(b"ALLOW_DELEGATE_OPTIMIZATION").unwrap_or(0) == 1 {
                    // New index model: lazily convert any legacy aggregate
                    // rows, then drop the per-pair rows.
                    idx.convert(&owner)?;
                    idx.convert(&receiver)?;
                    idx.undelegate_v1(&owner, &receiver)?;
                } else {
                    // Legacy aggregate model: remove the counterparty from
                    // each side's list (java's pre-optimization branch;
                    // dead on mainnet, kept for parity).
                    let okey = DelegatedResourceAccountIndexStore::legacy_key(&owner);
                    if let Some(mut o) = idx.get_raw(&okey)? {
                        o.to_accounts.retain(|a| a != receiver.as_bytes());
                        idx.put_raw(&okey, &o)?;
                    }
                    let rkey = DelegatedResourceAccountIndexStore::legacy_key(&receiver);
                    if let Some(mut rrow) = idx.get_raw(&rkey)? {
                        rrow.from_accounts.retain(|a| a != owner.as_bytes());
                        idx.put_raw(&rkey, &rrow)?;
                    }
                }
            }
        } else {
            delegated_resources.put_raw(&key, &row)?;
        }
    } else {
        // === Owner branch — java execute ===
        match contract.resource {
            0 => {
                let old_w: i64 =
                    account.frozen.iter().map(|f| f.frozen_balance).sum::<i64>()
                        / TRX_PRECISION;
                account.frozen.retain(|f| {
                    if f.expire_time <= now {
                        unfreeze_balance = unfreeze_balance.saturating_add(f.frozen_balance);
                        false
                    } else {
                        true
                    }
                });
                let new_w: i64 =
                    account.frozen.iter().map(|f| f.frozen_balance).sum::<i64>()
                        / TRX_PRECISION;
                decrease = new_w - old_w;
                account.balance = check_add(account.balance, unfreeze_balance)?;
            }
            1 => {
                // java unfreezes the ENTIRE frozenBalanceForEnergy (expiry
                // was checked in validate) and clears the field. The old
                // code swept the BANDWIDTH list for resource=1 — wrong
                // bucket AND wrong weight accumulator basis.
                let res = account.account_resource.get_or_insert_with(Default::default);
                let old_w = res
                    .frozen_balance_for_energy
                    .as_ref()
                    .map(|f| f.frozen_balance)
                    .unwrap_or(0)
                    / TRX_PRECISION;
                unfreeze_balance = res
                    .frozen_balance_for_energy
                    .take()
                    .map(|f| f.frozen_balance)
                    .unwrap_or(0);
                decrease = -old_w;
                account.balance = check_add(account.balance, unfreeze_balance)?;
            }
            2 => {
                unfreeze_balance = account.tron_power.take().map_or(0, |f| f.frozen_balance);
                decrease = -(unfreeze_balance / TRX_PRECISION);
                account.balance = check_add(account.balance, unfreeze_balance)?;
            }
            _ => return Err(ActuatorError::InvalidResourceCode),
        }
    }

    // Chain-wide weight. java: `allowNewReward() ? decrease :
    // -unfreezeBalance / TRX_PRECISION` — mainnet has ALLOW_NEW_REWARD = 1,
    // i.e. the floor-difference form.
    let weight = if dyn_props.get_long(b"ALLOW_NEW_REWARD").unwrap_or(0) == 1 {
        decrease
    } else {
        -(unfreeze_balance / TRX_PRECISION)
    };
    match contract.resource {
        0 => dyn_props.add_total_net_weight(weight),
        1 => dyn_props.add_total_energy_weight(weight),
        2 => dyn_props.add_total_tron_power_weight(weight),
        _ => {}
    }

    // Every v1 unfreeze takes the owner's votes back, and the record is written
    // also when there are none: its `old_votes` are what the next maintenance
    // takes off the witnesses. Under the new resource model an account that has
    // no power of the old one left keeps its votes unless it is the stake for
    // them that goes.
    let votes_stay = new_model
        && account.old_tron_power == tron_tvm::votes::NO_OLD_TRON_POWER
        && contract.resource != 2;
    if !votes_stay {
        tron_tvm::votes::clear_votes(votes_store, &owner, &mut account)?;
    }
    if new_model {
        account.old_tron_power = tron_tvm::votes::NO_OLD_TRON_POWER;
    }

    accounts.put(&owner, &account)?;
    // java `UnfreezeBalanceActuator.execute` sets `ret.setUnfreezeAmount(
    // unfreezeBalance)` (UnfreezeBalanceActuator.java:295) — the unfrozen
    // balance returned to the owner. Surfaced as TransactionInfo.unfreeze_amount.
    Ok(ExecutionResult {
        ret: crate::TransactionRetExtras {
            unfreeze_amount: unfreeze_balance,
            ..Default::default()
        },
        ..Default::default()
    })
}
