//! `ShieldedTransferContract` actuator — the Sapling-based shielded
//! transfer of the "Zen" TRC-10 token, whose id the chain fixes
//! ([`tron_types::Chain::zen_token_id`]).
//!
//! Source: `org.tron.core.actuator.ShieldedTransferActuator`. The checks are
//! made in its order and refused in its words.
//!
//! `validate` looks up each spend's anchor among the known roots, `execute`
//! appends each receive's note commitment to the tree of the block under way;
//! the block itself begins and ends that tree (`tron-executor`, java's
//! `MerkleContainer`). The transparent halves move the token between the
//! accounts, and the fee, paid in the token too, goes to the blackhole.

use std::collections::HashSet;

use tron_chainbase::stores::incremental_merkle_tree_store::CURRENT_TREE_KEY;
use tron_chainbase::{
    import_asset, AccountStore, DynamicPropertiesStore, IncrementalMerkleTreeStore, NullifierStore,
};
use tron_crypto::address::Address;
use tron_crypto::base58check::encode_address;
use tron_proto::{Account, AccountType, ShieldedTransferContract};
use tron_tvm::shielded::{
    check_binding_sig, check_output, check_spend, IncrementalMerkleTree, SaplingCommitmentSum,
};

use crate::helpers::{account_missing, address_or};
use crate::transfer::ExecutionResult;
use crate::ActuatorError;

/// Maximum number of spend descriptions per transaction (java-tron).
pub const MAX_SPEND_COUNT: usize = 1;
/// Maximum number of receive descriptions per transaction (java-tron).
pub const MAX_RECEIVE_COUNT: usize = 2;

/// Zcash Sapling encrypted-ciphertext sizes — see `ZenChainParams`.
pub const ZC_ENCCIPHERTEXT_SIZE: usize = 580;
pub const ZC_OUTCIPHERTEXT_SIZE: usize = 80;

/// What the proofs and signatures inside the contract are over
/// ([`tron_types::wire::shielded_hash`]).
pub type Sighash = [u8; 32];

const BAD_FROM: &str = "Invalid transparent_from_address";
const BAD_TO: &str = "Invalid transparent_to_address";

/// java `calcFee(contract)`: more when the transparent recipient has no account
/// yet. In the token, not in TRX.
fn shielded_fee(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &ShieldedTransferContract,
) -> Result<i64, ActuatorError> {
    let to = &contract.transparent_to_address;
    let creates = match crate::helpers::decode_address(to) {
        Some(to) => accounts.get(&to)?.is_none(),
        None => !to.is_empty(),
    };
    let key: &[u8] =
        if creates { b"SHIELDED_TRANSACTION_CREATE_ACCOUNT_FEE" } else { b"SHIELDED_TRANSACTION_FEE" };
    Ok(dyn_props.get_long(key).unwrap_or(0))
}

/// Validate a `ShieldedTransferContract` for inclusion in a block. `sighash` is
/// `None` when the parameter is not named as this contract: java does not
/// unpack it.
pub fn validate_shielded_transfer(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    nullifiers: &NullifierStore,
    merkle_trees: Option<&IncrementalMerkleTreeStore>,
    contract: &ShieldedTransferContract,
    sighash: Option<&Sighash>,
) -> Result<(), ActuatorError> {
    let Some(sighash) = sighash else {
        return Err(ActuatorError::Validate("Type of the Any message does not match the given class."));
    };
    // The leading space is java's own name of the key.
    if dyn_props.get_long(b" ALLOW_SAME_TOKEN_NAME").unwrap_or(0) != 1 {
        return Err(ActuatorError::Validate(
            "shielded transaction is not allowed before ALLOW_SAME_TOKEN_NAME is opened by the committee",
        ));
    }
    if dyn_props.get_long(b"ALLOW_SHIELDED_TRANSACTION").unwrap_or(0) != 1 {
        return Err(ActuatorError::Validate(
            "Not support Shielded Transaction, need to be opened by the committee",
        ));
    }

    let fee = shielded_fee(accounts, dyn_props, contract)?;
    check_sender(contract)?;
    check_receiver(contract)?;
    validate_transparent(accounts, contract, fee)?;

    let mut nf_set: HashSet<&[u8]> = HashSet::new();
    for sd in &contract.spend_description {
        if !nf_set.insert(&sd.nullifier) {
            return Err(ActuatorError::Validate(
                "duplicate sapling nullifiers in this transaction",
            ));
        }
        if let Some(mt) = merkle_trees {
            if !mt.contains(&sd.anchor)? {
                return Err(ActuatorError::Validate("Rt is invalid."));
            }
        }
        if nullifiers.contains(&sd.nullifier)? {
            return Err(ActuatorError::Validate("note has been spend in this transaction"));
        }
    }
    let mut cm_set: HashSet<&[u8]> = HashSet::new();
    for rd in &contract.receive_description {
        if !cm_set.insert(&rd.note_commitment) {
            return Err(ActuatorError::Validate(
                "duplicate cm in receive_description",
            ));
        }
    }

    check_proofs(contract, sighash, fee, dyn_props)
}

/// Execute the shielded transfer. The caller has called
/// [`validate_shielded_transfer`] first; this function does not re-validate.
pub fn execute_shielded_transfer(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    nullifiers: &NullifierStore,
    merkle_trees: Option<&IncrementalMerkleTreeStore>,
    contract: &ShieldedTransferContract,
) -> Result<ExecutionResult, ActuatorError> {
    let fee = shielded_fee(accounts, dyn_props, contract)?;

    if !contract.transparent_from_address.is_empty() {
        let from = address_or(&contract.transparent_from_address, BAD_FROM)?;
        adjust_zen_balance(accounts, &from, -contract.from_amount)?;
    }
    let blackhole = Address::from_raw(tron_types::blackhole_address());
    adjust_zen_balance(accounts, &blackhole, fee)?;

    for sd in &contract.spend_description {
        if nullifiers.contains(&sd.nullifier)? {
            return Err(ActuatorError::Execute("double spend"));
        }
        nullifiers.put(&sd.nullifier)?;
    }

    if let Some(mt) = merkle_trees {
        let mut tree = mt
            .get(CURRENT_TREE_KEY)?
            .map(|proto| IncrementalMerkleTree::from_proto(&proto))
            .unwrap_or_default();
        for rd in &contract.receive_description {
            tree.append(param(&rd.note_commitment)?)
                .map_err(|_| ActuatorError::Execute("merkle tree append failed"))?;
        }
        mt.put(CURRENT_TREE_KEY, &tree.to_proto())?;
    }

    let mut created_recipient = false;
    if !contract.transparent_to_address.is_empty() {
        let to = address_or(&contract.transparent_to_address, BAD_TO)?;
        if accounts.get(&to)?.is_none() {
            let mut account = Account {
                address: to.as_bytes().to_vec(),
                r#type: AccountType::Normal as i32,
                create_time: dyn_props.latest_block_header_timestamp().unwrap_or(0),
                ..Default::default()
            };
            crate::permission::apply_default_account_permissions(&mut account, dyn_props);
            accounts.put(&to, &account)?;
            created_recipient = true;
        }
        adjust_zen_balance(accounts, &to, contract.to_amount)?;
    }

    let pool = pool_after(dyn_props, value_balance(contract, fee)?)?;
    if pool < 0 {
        return Err(ActuatorError::Refused(format!(
            "total shielded pool value can not below 0, actual: {pool}"
        )));
    }
    dyn_props.put_long(b"TOTAL_SHIELDED_POOL_VALUE", pool);

    // The receipt has the fee in a field of its own: `fee` is of TRX.
    Ok(ExecutionResult {
        fee: 0,
        created_recipient,
        ret: crate::TransactionRetExtras {
            shielded_transaction_fee: fee,
            ..Default::default()
        },
    })
}

/// java `Commons.adjustAssetBalanceV2` for the token; the account is written
/// also when nothing moves.
fn adjust_zen_balance(accounts: &AccountStore, address: &Address, amount: i64) -> Result<(), ActuatorError> {
    let zen = tron_types::chain().zen_token_id();
    let mut account = accounts.get(address)?.ok_or_else(|| account_missing(address))?;
    if amount != 0 {
        import_asset(&mut account, zen)?;
        let balance = account.asset_v2.entry(zen.to_string()).or_insert(0);
        if amount < 0 && *balance < -amount {
            return Err(ActuatorError::Refused(format!(
                "reduceAssetAmount failed! account: {}",
                encode_address(address)
            )));
        }
        *balance = balance.checked_add(amount).ok_or(ActuatorError::Overflow)?;
    }
    accounts.put(address, &account)?;
    Ok(())
}

/// What leaves the pool: `toAmount - fromAmount + fee`.
fn value_balance(contract: &ShieldedTransferContract, fee: i64) -> Result<i64, ActuatorError> {
    contract
        .to_amount
        .checked_sub(contract.from_amount)
        .and_then(|value| value.checked_add(fee))
        .ok_or(ActuatorError::Overflow)
}

fn pool_after(dyn_props: &DynamicPropertiesStore, value_balance: i64) -> Result<i64, ActuatorError> {
    let pool = dyn_props.get_long(b"TOTAL_SHIELDED_POOL_VALUE").unwrap_or(0);
    pool.checked_sub(value_balance).ok_or(ActuatorError::Overflow)
}

// =================================================================
// Sub-checks
// =================================================================

fn check_sender(c: &ShieldedTransferContract) -> Result<(), ActuatorError> {
    let has_transparent_from = !c.transparent_from_address.is_empty();
    let spend_count = c.spend_description.len();
    if has_transparent_from && spend_count > 0 {
        return Err(ActuatorError::Validate(
            "ShieldedTransferContract error, more than 1 senders",
        ));
    }
    if !has_transparent_from && spend_count == 0 {
        return Err(ActuatorError::Validate(
            "ShieldedTransferContract error, no sender",
        ));
    }
    if spend_count > MAX_SPEND_COUNT {
        return Err(ActuatorError::Validate(
            "ShieldedTransferContract error, number of spend notes should not be more than 1",
        ));
    }
    Ok(())
}

fn check_receiver(c: &ShieldedTransferContract) -> Result<(), ActuatorError> {
    let recv_count = c.receive_description.len();
    if recv_count == 0 {
        return Err(ActuatorError::Validate(
            "ShieldedTransferContract error, no output cm",
        ));
    }
    if recv_count > MAX_RECEIVE_COUNT {
        return Err(ActuatorError::Validate(
            "ShieldedTransferContract error, number of receivers should not be more than 2",
        ));
    }
    Ok(())
}

fn validate_transparent(
    accounts: &AccountStore,
    c: &ShieldedTransferContract,
    fee: i64,
) -> Result<(), ActuatorError> {
    let (from, to) = (&c.transparent_from_address, &c.transparent_to_address);
    if c.from_amount < 0 {
        return Err(ActuatorError::Validate(
            "from_amount should not be less than 0",
        ));
    }
    if c.to_amount < 0 {
        return Err(ActuatorError::Validate(
            "to_amount should not be less than 0",
        ));
    }
    let owner = (!from.is_empty()).then(|| address_or(from, BAD_FROM)).transpose()?;
    if owner.is_none() && c.from_amount != 0 {
        return Err(ActuatorError::Validate(
            "no transparent_from_address, from_amount should be 0",
        ));
    }
    let recipient = (!to.is_empty()).then(|| address_or(to, BAD_TO)).transpose()?;
    if recipient.is_none() && c.to_amount != 0 {
        return Err(ActuatorError::Validate(
            "no transparent_to_address, to_amount should be 0",
        ));
    }
    if owner.is_some() && owner == recipient {
        return Err(ActuatorError::Validate("Can't transfer zen to yourself"));
    }

    if let Some(owner) = owner {
        let balance = zen_balance(accounts, &owner)?
            .ok_or(ActuatorError::Validate(
                "Validate ShieldedTransferContract error, no OwnerAccount",
            ))?;
        if c.from_amount <= 0 {
            return Err(ActuatorError::Validate("from_amount must be greater than 0"));
        }
        if balance < c.from_amount {
            return Err(ActuatorError::Validate(
                "Validate ShieldedTransferContract error, balance is not sufficient",
            ));
        }
        if c.from_amount <= fee {
            return Err(ActuatorError::Validate(
                "Validate ShieldedTransferContract error, fromAmount should be great than fee",
            ));
        }
    }

    if let Some(recipient) = recipient {
        if c.to_amount <= 0 {
            return Err(ActuatorError::Validate("to_amount must be greater than 0"));
        }
        if let Some(balance) = zen_balance(accounts, &recipient)? {
            if balance.checked_add(c.to_amount).is_none() {
                return Err(ActuatorError::Overflow);
            }
        }
    }
    Ok(())
}

/// What the account has of the token; `None` without an account.
fn zen_balance(accounts: &AccountStore, address: &Address) -> Result<Option<i64>, ActuatorError> {
    let zen = tron_types::chain().zen_token_id();
    let Some(mut account) = accounts.get(address)? else {
        return Ok(None);
    };
    import_asset(&mut account, zen)?;
    Ok(Some(account.asset_v2.get(zen).copied().unwrap_or(0)))
}

fn check_proofs(
    c: &ShieldedTransferContract,
    sighash: &Sighash,
    fee: i64,
    dyn_props: &DynamicPropertiesStore,
) -> Result<(), ActuatorError> {
    let mut cv_sum = SaplingCommitmentSum::zero();

    for sd in &c.spend_description {
        let spend_cv = check_spend(
            &param(&sd.value_commitment)?,
            &param(&sd.anchor)?,
            &param(&sd.nullifier)?,
            &param(&sd.rk)?,
            &param(&sd.zkproof)?,
            &param(&sd.spend_authority_signature)?,
            sighash,
        );
        cv_sum += &spend_cv.ok_or(ActuatorError::Validate("librustzcashSaplingCheckSpend error"))?;
    }
    for rd in &c.receive_description {
        if rd.c_enc.len() != ZC_ENCCIPHERTEXT_SIZE || rd.c_out.len() != ZC_OUTCIPHERTEXT_SIZE {
            return Err(ActuatorError::Validate("Cout or CEnc size error"));
        }
        let out_cv = check_output(
            &param(&rd.value_commitment)?,
            &param(&rd.note_commitment)?,
            &param(&rd.epk)?,
            &param(&rd.zkproof)?,
        );
        cv_sum -= &out_cv.ok_or(ActuatorError::Validate("librustzcashSaplingCheckOutput error"))?;
    }

    let value_balance = value_balance(c, fee)?;
    if pool_after(dyn_props, value_balance)? < 0 {
        return Err(ActuatorError::Validate("shieldedPoolValue error"));
    }
    if !check_binding_sig(&cv_sum, value_balance, sighash, &param(&c.binding_signature)?) {
        return Err(ActuatorError::Validate(
            "librustzcashSaplingFinalCheck error",
        ));
    }
    Ok(())
}

/// A parameter of java's `librustzcash`, which has one length.
fn param<const N: usize>(bytes: &[u8]) -> Result<[u8; N], ActuatorError> {
    bytes.try_into().map_err(|_| ActuatorError::Refused(format!("param length must be {N}")))
}
