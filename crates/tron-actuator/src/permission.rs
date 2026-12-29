//! Transaction-level permission / multi-sig enforcement.
//!
//! Mirrors java-tron's `TransactionCapsule::validateSignature` +
//! `checkWeight` flow:
//!
//! 1. Pull the owner address out of the contract proto (varies by
//!    contract type — `TransferContract.owner_address`,
//!    `WitnessCreateContract.owner_address`, etc.).
//! 2. Look up the account; pick the active `Permission` by the
//!    `Contract.permission_id` field (0 = owner, 1 = witness, ≥ 2 =
//!    match by `Permission.id` against the account's `active_permission`
//!    vector). java-tron's `AccountCapsule.getPermissionById` does
//!    the same — iterate, match, don't index. When the account has
//!    none configured, fall back to a synthetic default permission
//!    (single key = the owner address, weight = 1, threshold = 1).
//! 3. For each signature on the transaction:
//!    * Recover the signer address.
//!    * Reject if it's not a key in the permission.
//!    * Reject if the same signer signed twice.
//!    * Add the key's weight to the running total.
//! 4. Reject if the running total `< threshold`.
//! 5. For non-owner active permissions, also verify the contract type
//!    bit in `permission.operations` is set.
//!
//! Other rules enforced:
//! * `signature_count > 0` and ≤ `TOTAL_SIGN_NUM`.
//! * `signature_count <= permission.keys.len()`.

use tron_chainbase::{fork::VERSION_4_7_1, AccountStore, DynamicPropertiesStore};
use tron_crypto::address::Address;
use tron_proto::transaction::contract::ContractType;
use tron_proto::transaction::Contract;
use tron_proto::{permission::PermissionType, Account, Permission, Transaction};
use tron_types::recover_all_signers;

/// All the ways a permission check can fail.
#[derive(Debug, thiserror::Error, PartialEq, Eq, Clone)]
pub enum PermissionError {
    #[error("transaction has no signature")]
    MissingSignature,
    #[error("too many signatures: {got} > TOTAL_SIGN_NUM ({cap})")]
    TooManySigs { got: usize, cap: i64 },
    #[error("more signatures ({got}) than keys in permission ({keys})")]
    MoreSigsThanKeys { got: usize, keys: usize },
    #[error("owner account not found")]
    OwnerAccountMissing,
    #[error("permission_id {0} not found on account")]
    PermissionIdNotFound(i32),
    #[error("permission type is wrong for this contract")]
    PermissionTypeMismatch,
    #[error("operations bitmap does not allow this contract type")]
    OperationsDisallowedContract,
    #[error("signer recovery failed: {0}")]
    Recover(String),
    #[error("signer {0:?} is not in permission")]
    SignerNotInPermission(Address),
    #[error("signer {0:?} signed twice")]
    DuplicateSigner(Address),
    #[error("sum of signer weights ({weight}) < threshold ({threshold})")]
    BelowThreshold { weight: i64, threshold: i64 },
    #[error("{0}")]
    PostQuantum(&'static str),
    #[error("there should be no signatures signed by transparent address when transfer from shielded address")]
    SignedFromShielded,
    #[error("couldn't decode owner from contract: {0}")]
    DecodeOwner(&'static str),
    /// The owner's account could not be read (the store failed or its row
    /// does not decode): a failure of the store, not of the transaction.
    #[error("store error: {0}")]
    Store(String),
}

/// Run the full permission/multi-sig check against a transaction. The
/// caller has already decoded `Contract` + `ContractType`; this
/// function pulls the owner address out of the typed contract and
/// runs the rest of the check.
pub fn check_transaction_permission(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    tx: &Transaction,
    contract: &Contract,
    contract_type: ContractType,
) -> Result<(), PermissionError> {
    check_transaction_permission_inner(accounts, dyn_props, tx, contract, contract_type, None, None)
}

/// Like [`check_transaction_permission`] but consumes signer addresses
/// recovered ahead of time instead of running ECDSA recovery inline.
///
/// The block executor recovers every transaction's signers in parallel
/// (a pure, per-tx-independent operation) before the serial
/// state-application loop, then feeds the result here. `precomputed` MUST
/// equal what [`tron_types::recover_all_signers`] would return for `tx`
/// (mapped to `String` on error) — the recovery step is the only thing it
/// replaces; all structural checks still run first and in the same order,
/// so a recovery error surfaces at exactly the same point (step 4) it
/// would have inline. This keeps the validation outcome byte-identical to
/// the serial path. `tx_id` is the id those signers were recovered against
/// (the wire id where the caller has it); post-quantum signatures are
/// verified over the same bytes.
pub fn check_transaction_permission_with_signers(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    tx: &Transaction,
    contract: &Contract,
    contract_type: ContractType,
    precomputed: &Result<Vec<Address>, String>,
    tx_id: &[u8; 32],
) -> Result<(), PermissionError> {
    check_transaction_permission_inner(
        accounts,
        dyn_props,
        tx,
        contract,
        contract_type,
        Some(precomputed),
        Some(tx_id),
    )
}

fn check_transaction_permission_inner(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    tx: &Transaction,
    contract: &Contract,
    contract_type: ContractType,
    precomputed: Option<&Result<Vec<Address>, String>>,
    tx_id: Option<&[u8; 32]>,
) -> Result<(), PermissionError> {
    if tron_types::is_from_shielded_address(contract) {
        return match tron_chainbase::fork::total_signature_count(tx) {
            0 => Ok(()),
            _ => Err(PermissionError::SignedFromShielded),
        };
    }
    // === 0. Quick structural checks. ===
    let sigs = &tx.signature;
    // Post-quantum signatures exist only where the chain's software knows
    // them; elsewhere the field is an unknown one and is not looked at.
    let pq_sigs = tron_chainbase::fork::pq_signatures(tx);
    if !pq_sigs.is_empty() && !dyn_props.any_pq_scheme_allowed() {
        return Err(PermissionError::PostQuantum(
            "pq_auth_sig not allowed: no post-quantum scheme is activated",
        ));
    }
    // java `getTotalSignatureCount`: both kinds count toward the limits.
    let signature_count = sigs.len() + pq_sigs.len();
    if signature_count == 0 {
        return Err(PermissionError::MissingSignature);
    }
    let total_sign_num = dyn_props.get_long(b"TOTAL_SIGN_NUM").unwrap_or(5);
    if signature_count as i64 > total_sign_num {
        return Err(PermissionError::TooManySigs {
            got: signature_count,
            cap: total_sign_num,
        });
    }

    // === 1. Pull the owner address out of the contract proto. ===
    let owner = extract_owner_address(contract, contract_type)?;

    // === 2. Pick the active permission. ===
    let permission = match accounts
        .get(&owner)
        .map_err(|e| PermissionError::Store(e.to_string()))?
    {
        Some(account) => resolve_permission(&account, contract.permission_id, &owner)?,
        // java `TransactionCapsule.validateSignature`
        // (TransactionCapsule.java:471-480): when the owner ACCOUNT does not
        // exist, a default permission is synthesized — the owner permission
        // for permission_id 0 (`AccountCapsule.getDefaultPermission`) and a
        // default active permission for permission_id 2
        // (`createDefaultActivePermission`, operations =
        // ACTIVE_DEFAULT_OPERATIONS). Any other id fails with java's
        // "permission isn't exit".
        None => match contract.permission_id {
            0 => default_permission(PermissionType::Owner, owner.as_bytes(), "owner"),
            2 => default_active_permission(owner.as_bytes(), dyn_props),
            n => return Err(PermissionError::PermissionIdNotFound(n)),
        },
    };

    if sigs.len() > permission.keys.len() {
        return Err(PermissionError::MoreSigsThanKeys {
            got: sigs.len(),
            keys: permission.keys.len(),
        });
    }

    // === 3. Active-permission gate: contract type must be allowed. ===
    if contract.permission_id != 0 {
        if permission.r#type != PermissionType::Active as i32 {
            return Err(PermissionError::PermissionTypeMismatch);
        }
        check_operation_allowed(&permission, contract_type)?;
    }

    // === 4. Recover signers + sum weights. ===
    //
    // Use the executor's parallel pre-pass result when supplied; otherwise
    // recover inline. Either way the recovery error surfaces here (after
    // steps 0-3), so the rejection outcome is identical to the serial path.
    let signers_owned;
    let signers: &[Address] = match precomputed {
        Some(Ok(s)) => s.as_slice(),
        Some(Err(e)) => return Err(PermissionError::Recover(e.clone())),
        None => {
            signers_owned =
                recover_all_signers(tx).map_err(|e| PermissionError::Recover(e.to_string()))?;
            signers_owned.as_slice()
        }
    };
    let by_address = signers.len() > 1 && dyn_props.fork_passed(VERSION_4_7_1);
    let mut total_weight: i64 = 0;
    for (i, signer) in signers.iter().enumerate() {
        let Some(key) = permission
            .keys
            .iter()
            .find(|k| k.address == signer.as_bytes())
        else {
            return Err(PermissionError::SignerNotInPermission(signer.clone()));
        };
        if signed_before(signers, sigs, i, by_address) {
            return Err(PermissionError::DuplicateSigner(signer.clone()));
        }
        total_weight = total_weight.saturating_add(key.weight);
    }

    // === 5. Post-quantum signers (java `validatePQSignatureGetWeight`). ===
    // They add to the same weight: a key of the permission is named by the
    // address its public key derives to, and may sign once, by either kind.
    if !pq_sigs.is_empty() {
        if pq_sigs.len() > permission.keys.len() {
            return Err(PermissionError::MoreSigsThanKeys {
                got: pq_sigs.len(),
                keys: permission.keys.len(),
            });
        }
        let digest = match tx_id {
            Some(id) => *id,
            None => tron_types::tx_id(tx).map_err(|e| PermissionError::Recover(e.to_string()))?,
        };
        // java seeds its set with every ECDSA signer, whatever the era.
        let mut signed: Vec<Address> = signers.to_vec();
        for pq_sig in pq_sigs {
            let scheme = tron_crypto::pq::PqScheme::from_wire(pq_sig.scheme)
                .filter(|s| dyn_props.pq_scheme_allowed(*s))
                .ok_or(PermissionError::PostQuantum("post-quantum scheme is not allowed"))?;
            if pq_sig.public_key.len() != scheme.public_key_len()
                || !scheme.signature_len_valid(pq_sig.signature.len())
            {
                return Err(PermissionError::PostQuantum("public key or signature length mismatch"));
            }
            let signer = tron_crypto::pq::pq_address(&pq_sig.public_key);
            if signed.contains(&signer) {
                return Err(PermissionError::DuplicateSigner(signer));
            }
            let Some(key) = permission.keys.iter().find(|k| k.address == signer.as_bytes()) else {
                return Err(PermissionError::SignerNotInPermission(signer));
            };
            if !tron_crypto::pq::pq_verify(scheme, &pq_sig.public_key, &digest, &pq_sig.signature) {
                return Err(PermissionError::PostQuantum("pq sig invalid"));
            }
            total_weight = total_weight
                .checked_add(key.weight)
                .ok_or(PermissionError::PostQuantum("weight overflow"))?;
            signed.push(signer);
        }
    }

    if total_weight < permission.threshold {
        return Err(PermissionError::BelowThreshold {
            weight: total_weight,
            threshold: permission.threshold,
        });
    }
    Ok(())
}

/// Aggregate signer-weight info for a transaction. Computed by
/// [`compute_sign_weight`] without raising on under-threshold or
/// missing-signer conditions — the caller (typically the JSON-RPC
/// `getSignWeight` handler) inspects `code` to decide the response.
#[derive(Debug, Clone)]
pub struct SignWeight {
    /// The permission the transaction names, where it may be used for it.
    pub permission: Option<Permission>,
    /// The signers in order, none where one of the signatures is refused.
    pub approved_list: Vec<Address>,
    pub current_weight: i64,
    pub code: SignWeightCode,
    pub message: String,
}

/// Mirrors java-tron's `TransactionSignWeight.Result.response_code`
/// enum so the JSON-RPC layer can surface the same names wire-clients
/// already know.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SignWeightCode {
    EnoughPermission,
    NotEnoughPermission,
    SignatureFormatError,
    ComputeAddressError,
    /// The permission may not be used for this, or a signature is of someone who is
    /// not in it, or the second of the same signer.
    PermissionError,
    OtherError,
}

impl SignWeightCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::EnoughPermission => "ENOUGH_PERMISSION",
            Self::NotEnoughPermission => "NOT_ENOUGH_PERMISSION",
            Self::SignatureFormatError => "SIGNATURE_FORMAT_ERROR",
            Self::ComputeAddressError => "COMPUTE_ADDRESS_ERROR",
            Self::PermissionError => "PERMISSION_ERROR",
            Self::OtherError => "OTHER_ERROR",
        }
    }
}

/// Compute the sign-weight summary for `tx`. Mirrors
/// `Wallet.getTransactionSignWeight`. Unlike
/// [`check_transaction_permission`], this function does NOT raise on
/// insufficient weight or unknown signers — it records them in the
/// returned struct so the RPC layer can return a structured
/// `{code, message}` response.
///
/// Returns `Err` only for hard structural problems (missing
/// `raw_data`/`contract`, malformed owner field, account lookup IO
/// error) — same error class as `check_transaction_permission`'s early
/// returns. The "soft" failures (sig format, recovery, permission)
/// surface as `SignWeightCode` variants.
pub fn compute_sign_weight(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    tx: &Transaction,
) -> Result<SignWeight, PermissionError> {
    compute_sign_weight_inner(accounts, dyn_props, tx, None)
}

/// Read-only RPC variant for a transaction's original submitted wire hash.
/// Existing canonical-struct permission/admission callers keep their own path.
pub fn compute_sign_weight_with_id(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    tx: &Transaction,
    tx_id: &[u8; 32],
) -> Result<SignWeight, PermissionError> {
    compute_sign_weight_inner(accounts, dyn_props, tx, Some(tx_id))
}

fn compute_sign_weight_inner(
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    tx: &Transaction,
    submitted_id: Option<&[u8; 32]>,
) -> Result<SignWeight, PermissionError> {
    let raw = tx
        .raw_data
        .as_ref()
        .ok_or(PermissionError::DecodeOwner("missing raw_data"))?;
    let contract = raw
        .contract
        .first()
        .ok_or(PermissionError::DecodeOwner("missing contract"))?;
    let contract_type = ContractType::try_from(contract.r#type)
        .map_err(|_| PermissionError::DecodeOwner("unknown contract type"))?;

    // java's words and its order: `Wallet.getTransactionSignWeight` and
    // `TransactionCapsule.checkWeight`.
    let refused = |code, message: String, permission| {
        Ok(SignWeight { permission, approved_list: Vec::new(), current_weight: 0, code, message })
    };
    let owner = extract_owner_address(contract, contract_type)?;
    let account = accounts
        .get(&owner)
        .map_err(|e| PermissionError::Store(e.to_string()))?
        .ok_or(PermissionError::OwnerAccountMissing)?;
    let permission = resolve_permission(&account, contract.permission_id, &owner)?;
    if contract.permission_id != 0 {
        if permission.r#type != PermissionType::Active as i32 {
            return refused(SignWeightCode::PermissionError, "Permission type is wrong!".into(), None);
        }
        if check_operation_allowed(&permission, contract_type).is_err() {
            return refused(SignWeightCode::PermissionError, "Permission denied!".into(), None);
        }
    }

    let id = match submitted_id {
        Some(id) => Ok(*id),
        None => tron_types::tx_id(tx),
    };
    let by_address = tx.signature.len() > 1 && dyn_props.fork_passed(VERSION_4_7_1);
    let (approved_list, current_weight) = match sum_weights(&permission, &tx.signature, id.ok(), by_address) {
        Ok(summed) => summed,
        Err((code, message)) => return refused(code, message, Some(permission)),
    };
    let (code, message) = if current_weight >= permission.threshold {
        (SignWeightCode::EnoughPermission, String::new())
    } else {
        let threshold = permission.threshold;
        (SignWeightCode::NotEnoughPermission, format!("current_weight {current_weight} < threshold {threshold}"))
    };
    Ok(SignWeight { permission: Some(permission), approved_list, current_weight, code, message })
}

/// Whether signature `at` repeats one before it, as java's `checkWeight` tells
/// them apart: by who signed since VERSION_4_7_1 has passed; until then by the
/// signature itself, so two different ones of one key counted its weight twice.
fn signed_before(signers: &[Address], signatures: &[Vec<u8>], at: usize, by_address: bool) -> bool {
    if by_address {
        return signers[..at].contains(&signers[at]);
    }
    // `r`, `s` and the recovery id, which has two spellings (`Rsv.fromSignature`).
    let key = |signature: &[u8]| -> Option<([u8; 64], u8)> {
        let id = *signature.get(64)?;
        Some((*signature.first_chunk()?, if (id as i8) < 27 { id.wrapping_add(27) } else { id }))
    };
    let signature = signatures.get(at).map(|signature| key(signature));
    signatures.iter().take(at).any(|other| Some(key(other)) == signature)
}

/// java's `TransactionCapsule.checkWeight`: who signed and the sum of their weights,
/// or the first thing for which the chain refuses the signatures.
fn sum_weights(
    permission: &Permission,
    signatures: &[Vec<u8>],
    id: Option<[u8; 32]>,
    by_address: bool,
) -> Result<(Vec<Address>, i64), (SignWeightCode, String)> {
    use tron_crypto::base58check::encode_address;
    let (count, keys) = (signatures.len(), permission.keys.len());
    if count > keys {
        let message = format!("Signature count {count} exceeds permission key count {keys}");
        return Err((SignWeightCode::PermissionError, message));
    }
    let mut signers: Vec<Address> = Vec::with_capacity(count);
    let mut weight: i64 = 0;
    for (at, bytes) in signatures.iter().enumerate() {
        let signature = tron_crypto::signature::RecoverableSignature::from_bytes(bytes)
            .map_err(|_| (SignWeightCode::SignatureFormatError, format!("Signature size is {}", bytes.len())))?;
        let (id, signer) = id
            .and_then(|id| {
                let public = signature.recover_uncompressed_pubkey(&id).ok()?;
                Some((id, Address::from_uncompressed_pubkey(&public).ok()?))
            })
            .ok_or((SignWeightCode::ComputeAddressError, "signer recovery failed".to_owned()))?;
        let own = permission.keys.iter().find(|key| key.address == signer.as_bytes()).map_or(0, |key| key.weight);
        if own == 0 {
            let id: String = id.iter().map(|byte| format!("{byte:02x}")).collect();
            let signer = encode_address(&signer);
            let message = format!("{id} is signed by {signer} but it is not contained of permission.");
            return Err((SignWeightCode::PermissionError, message));
        }
        signers.push(signer);
        if signed_before(&signers, signatures, at, by_address) {
            let message = format!("{} has signed twice!", encode_address(&signers[at]));
            return Err((SignWeightCode::PermissionError, message));
        }
        weight = weight.saturating_add(own);
    }
    Ok((signers, weight))
}

/// Recover the signer list from `tx.signature[]`, returning the
/// addresses or surfacing a recovery error. Convenience wrapper used
/// by the JSON-RPC `getApprovedList` handler. The full `SignWeight`
/// flow is in [`compute_sign_weight`].
pub fn approved_list(tx: &Transaction) -> Result<Vec<Address>, PermissionError> {
    tron_types::recover_all_signers(tx).map_err(|e| PermissionError::Recover(e.to_string()))
}

/// Resolve the active permission for the given `permission_id`.
/// Falls back to a synthetic single-signer permission keyed on the
/// owner address when the account has none configured (the common
/// case before any user runs `AccountPermissionUpdate`).
fn resolve_permission(
    account: &Account,
    permission_id: i32,
    owner: &Address,
) -> Result<Permission, PermissionError> {
    match permission_id {
        0 => {
            if let Some(p) = &account.owner_permission {
                return Ok(p.clone());
            }
            // Synthetic default for accounts that never set a custom
            // owner permission: a single key (the owner) with weight 1
            // and threshold 1.
            Ok(default_permission(
                PermissionType::Owner,
                owner.as_bytes(),
                "owner",
            ))
        }
        1 => {
            if let Some(p) = &account.witness_permission {
                Ok(p.clone())
            } else {
                Ok(default_permission(
                    PermissionType::Witness,
                    owner.as_bytes(),
                    "witness",
                ))
            }
        }
        n if n >= 2 => {
            // Match on the stored `Permission.id` field — NOT the
            // array index. `AccountPermissionUpdateActuator.validate`
            // enforces `actives[i].id == 2 + i` so in practice the
            // index lookup would also work, but the array-index
            // assumption is fragile against (a) state imported from a
            // java-tron snapshot that predates the validator's strict
            // gate, or (b) any future writer that lands actives with
            // non-contiguous IDs. Mirrors java-tron's
            // `AccountCapsule.getPermissionById`.
            account
                .active_permission
                .iter()
                .find(|p| p.id == n)
                .cloned()
                .ok_or(PermissionError::PermissionIdNotFound(n))
        }
        n => Err(PermissionError::PermissionIdNotFound(n)),
    }
}

// The default-permission-on-create logic (java's `withDefaultPermission`
// branch) lives in `tron-chainbase` so the VM commit path can share it; the
// actuators reach it through this re-export.
pub(crate) use tron_chainbase::apply_default_account_permissions;

fn default_permission(ty: PermissionType, owner: &[u8; 21], name: &str) -> Permission {
    Permission {
        r#type: ty as i32,
        id: ty as i32, // 0 for Owner, 1 for Witness — matches the legacy default.
        permission_name: name.to_string(),
        threshold: 1,
        parent_id: 0,
        operations: Vec::new(),
        keys: vec![tron_proto::Key {
            address: owner.to_vec(),
            weight: 1,
        }],
    }
}

/// java `AccountCapsule.createDefaultActivePermission`: single owner key,
/// weight 1, threshold 1, id 2, operations = the proposal-mutable
/// `ACTIVE_DEFAULT_OPERATIONS` bitmap.
fn default_active_permission(owner: &[u8; 21], dyn_props: &DynamicPropertiesStore) -> Permission {
    Permission {
        r#type: PermissionType::Active as i32,
        id: 2,
        permission_name: "active".to_string(),
        threshold: 1,
        parent_id: 0,
        operations: tron_chainbase::active_default_operations(dyn_props),
        keys: vec![tron_proto::Key {
            address: owner.to_vec(),
            weight: 1,
        }],
    }
}

/// Check that `contract_type`'s bit is set in `permission.operations`
/// (the 32-byte bitmap on Active permissions).
fn check_operation_allowed(
    permission: &Permission,
    contract_type: ContractType,
) -> Result<(), PermissionError> {
    let bit_index = contract_type as usize;
    let byte_idx = bit_index / 8;
    let bit = 1u8 << (bit_index % 8);
    // java's `WalletUtil.checkPermissionOperations` throws (failing the tx)
    // unless the bitmap is exactly 32 bytes, before testing the bit.
    if permission.operations.len() != 32 {
        return Err(PermissionError::OperationsDisallowedContract);
    }
    if permission.operations[byte_idx] & bit == 0 {
        return Err(PermissionError::OperationsDisallowedContract);
    }
    Ok(())
}

/// Pull the owner address bytes out of the contract proto, by the type of the
/// contract. A type without an owner is a [`PermissionError::DecodeOwner`].
fn extract_owner_address(
    contract: &Contract,
    ty: ContractType,
) -> Result<Address, PermissionError> {
    let parameter = contract
        .parameter
        .as_ref()
        .ok_or(PermissionError::DecodeOwner("missing parameter"))?;
    // java extracts the owner from the contract message decoded by the
    // standard generated parser, which skips any field whose tag matches no
    // known field (a known field number with a mismatched wire type included).
    // Use the same lenient decode so the permission gate admits exactly the
    // txs java admits — a strict prost decode would reject a
    // malformed-but-skippable parameter that java commits (see
    // `tron_proto::decode_lenient`).
    macro_rules! unpack {
        ($T:ty) => {{
            let c = tron_proto::decode_lenient::<$T>(parameter.value.as_slice())
                .map_err(|_| PermissionError::DecodeOwner(concat!("decode ", stringify!($T))))?;
            c.owner_address
        }};
    }
    let owner_bytes = match ty {
        ContractType::TransferContract => unpack!(tron_proto::TransferContract),
        ContractType::TransferAssetContract => unpack!(tron_proto::TransferAssetContract),
        ContractType::VoteWitnessContract => unpack!(tron_proto::VoteWitnessContract),
        // java extracts owner_address reflectively for ANY contract type with an
        // owner_address field (TransactionCapsule.getOwner).
        ContractType::VoteAssetContract => unpack!(tron_proto::VoteAssetContract),
        ContractType::ClearAbiContract => unpack!(tron_proto::ClearAbiContract),
        ContractType::WitnessCreateContract => unpack!(tron_proto::WitnessCreateContract),
        ContractType::WitnessUpdateContract => unpack!(tron_proto::WitnessUpdateContract),
        ContractType::UpdateBrokerageContract => unpack!(tron_proto::UpdateBrokerageContract),
        ContractType::WithdrawBalanceContract => unpack!(tron_proto::WithdrawBalanceContract),
        ContractType::AccountCreateContract => unpack!(tron_proto::AccountCreateContract),
        ContractType::AccountUpdateContract => unpack!(tron_proto::AccountUpdateContract),
        ContractType::SetAccountIdContract => unpack!(tron_proto::SetAccountIdContract),
        ContractType::AccountPermissionUpdateContract => {
            unpack!(tron_proto::AccountPermissionUpdateContract)
        }
        ContractType::AssetIssueContract => unpack!(tron_proto::AssetIssueContract),
        ContractType::UpdateAssetContract => unpack!(tron_proto::UpdateAssetContract),
        ContractType::ParticipateAssetIssueContract => {
            unpack!(tron_proto::ParticipateAssetIssueContract)
        }
        ContractType::UnfreezeAssetContract => unpack!(tron_proto::UnfreezeAssetContract),
        ContractType::FreezeBalanceContract => unpack!(tron_proto::FreezeBalanceContract),
        ContractType::UnfreezeBalanceContract => unpack!(tron_proto::UnfreezeBalanceContract),
        ContractType::FreezeBalanceV2Contract => unpack!(tron_proto::FreezeBalanceV2Contract),
        ContractType::UnfreezeBalanceV2Contract => unpack!(tron_proto::UnfreezeBalanceV2Contract),
        ContractType::WithdrawExpireUnfreezeContract => {
            unpack!(tron_proto::WithdrawExpireUnfreezeContract)
        }
        ContractType::DelegateResourceContract => unpack!(tron_proto::DelegateResourceContract),
        ContractType::UnDelegateResourceContract => unpack!(tron_proto::UnDelegateResourceContract),
        ContractType::CancelAllUnfreezeV2Contract => {
            unpack!(tron_proto::CancelAllUnfreezeV2Contract)
        }
        ContractType::CreateSmartContract => {
            let c = tron_proto::decode_lenient::<tron_proto::CreateSmartContract>(
                parameter.value.as_slice(),
            )
            .map_err(|_| PermissionError::DecodeOwner("decode CreateSmartContract"))?;
            c.owner_address
        }
        ContractType::TriggerSmartContract => unpack!(tron_proto::TriggerSmartContract),
        ContractType::UpdateSettingContract => unpack!(tron_proto::UpdateSettingContract),
        ContractType::UpdateEnergyLimitContract => unpack!(tron_proto::UpdateEnergyLimitContract),
        ContractType::ProposalCreateContract => unpack!(tron_proto::ProposalCreateContract),
        ContractType::ProposalApproveContract => unpack!(tron_proto::ProposalApproveContract),
        ContractType::ProposalDeleteContract => unpack!(tron_proto::ProposalDeleteContract),
        ContractType::ExchangeCreateContract => unpack!(tron_proto::ExchangeCreateContract),
        ContractType::ExchangeInjectContract => unpack!(tron_proto::ExchangeInjectContract),
        ContractType::ExchangeWithdrawContract => unpack!(tron_proto::ExchangeWithdrawContract),
        ContractType::ExchangeTransactionContract => {
            unpack!(tron_proto::ExchangeTransactionContract)
        }
        ContractType::MarketSellAssetContract => unpack!(tron_proto::MarketSellAssetContract),
        ContractType::MarketCancelOrderContract => unpack!(tron_proto::MarketCancelOrderContract),
        ContractType::ShieldedTransferContract => {
            let c = tron_proto::decode_lenient::<tron_proto::ShieldedTransferContract>(
                parameter.value.as_slice(),
            )
            .map_err(|_| PermissionError::DecodeOwner("decode ShieldedTransferContract"))?;
            c.transparent_from_address
        }
        _ => return Err(PermissionError::DecodeOwner("unsupported contract type")),
    };
    if owner_bytes.len() != 21 {
        return Err(PermissionError::DecodeOwner("owner not 21 bytes"));
    }
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&owner_bytes);
    Ok(Address::from_raw(buf))
}
