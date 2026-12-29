//! Mempool state-aware validator hook.
//!
//! Builds a [`tron_mempool::TxValidatorFn`] from a [`StateBackends`]
//! handle. The returned closure runs `tron_actuator::dispatch_validate`, or for a call or
//! a deployment `tron_executor::validate_vm_contract`,
//! against the current state for each contract in the transaction,
//! catching the same precondition failures a peer would catch on
//! receive — fee insufficiency, missing permission, contract-specific
//! state mismatches.
//!
//! Without this, the mempool only does stateless checks (decode / sig
//! recovery / expiration / dedup) and a peer can silently reject our
//! broadcast.

use std::sync::Arc;

use tron_actuator::{dispatch_validate, ActuatorError, ActuatorStores, ActuatorTxCtx};
use tron_chainbase::{
    AbiStore, AccountIdIndexStore, AccountIndexStore, AccountStore, AssetIssueStore,
    AssetIssueV2Store, ContractStore, DelegatedResourceStore, DelegationStore,
    DynamicPropertiesStore, ExchangeStore, ExchangeV2Store, IncrementalMerkleTreeStore,
    KvBackend, MarketAccountStore, MarketOrderStore, NullifierStore, ProposalStore, SessionBackend,
    VotesStore, WitnessStore,
};
use tron_crypto::address::Address;
use tron_executor::bandwidth::{consume_bandwidth, BandwidthError, BandwidthStores};
use tron_executor::{charge_flat_fee, StateBackends};
use tron_mempool::{
    Admission, Refusal, RefusalCode, TxRefusalFn, TxValidatorFn, MAXIMUM_TIME_UNTIL_EXPIRATION_MS,
};
use tron_proto::transaction::{contract::ContractType, Contract};
use tron_proto::Transaction;

use crate::ref_block::validate_ref_block;

/// A flat fee the owner cannot pay is a lack of resources, as in java; a store
/// that failed while charging it says nothing of the transaction.
fn flat_fee_refusal(what: &str, e: &tron_executor::FlatFeeError) -> Refusal {
    let reason = format!("{what}: {e}");
    match e.store_failure() {
        Some(_) => Refusal::not_judged(reason),
        None => Refusal::new(RefusalCode::Resources, reason),
    }
}

/// The same of the bytes, by the exceptions of java `BandwidthProcessor.consume`.
fn bandwidth_refusal(owner: &Address, e: &BandwidthError) -> Refusal {
    let code = match e {
        BandwidthError::AccountMissing => {
            let owner = tron_crypto::encode_address(owner);
            return Refusal::new(RefusalCode::ContractValidate, format!("account [{owner}] does not exist"));
        }
        BandwidthError::Insufficient { .. } | BandwidthError::InsufficientForNewAccount { .. } => {
            RefusalCode::Resources
        }
        BandwidthError::TooBigCreateAccountTx { .. } => RefusalCode::TooBig,
        e if e.store_failure().is_some() => return Refusal::not_judged(format!("bandwidth: {e}")),
        BandwidthError::TooBigTransactionResult { .. } | BandwidthError::Store(_) => RefusalCode::Other,
        BandwidthError::AssetIssuerMissing(_) | BandwidthError::UnknownAsset(_) | BandwidthError::Contract(_) => {
            RefusalCode::ContractValidate
        }
    };
    Refusal::new(code, format!("bandwidth: {e}"))
}

/// The time of the head, by which java judges every expiry.
fn head_time(properties: &DynamicPropertiesStore) -> Result<i64, Refusal> {
    let known = properties
        .try_latest_block_header_timestamp()
        .map_err(|e| Refusal::not_judged(format!("the time of the head cannot be read: {e}")))?;
    known.ok_or_else(|| Refusal::not_judged("the time of the head is unknown"))
}

/// What java `Manager.pushTransaction` refuses before it looks at a signature,
/// in its order.
pub fn refusals(state: &StateBackends) -> TxRefusalFn {
    let dyn_props = DynamicPropertiesStore::new(state.dyn_props.clone());
    Box::new(move |tx: &Transaction| {
        if tx.raw_data.as_ref().is_some_and(|raw| !raw.auths.is_empty()) {
            return Err("Transaction auths are not supported.".into());
        }
        if creates_account_not_normal(tx) {
            return Err("AccountCreateContract only supports the Normal account type.".into());
        }
        if tron_executor::is_shielded_transfer(tx) && dyn_props.get_long(b"ALLOW_SHIELDED_TRANSACTION") != Some(1) {
            return Err("ShieldedTransferContract is not supported.".into());
        }
        if tron_executor::is_refused_swap(&dyn_props, tx) {
            return Err(tron_executor::SWAP_REFUSED.into());
        }
        Ok(())
    })
}

/// java `TransactionCapsule.isAccountCreateNonNormalType`: a parameter that
/// does not decode is left to the contract's own checks.
fn creates_account_not_normal(tx: &Transaction) -> bool {
    let contract = tx.raw_data.as_ref().and_then(|raw| raw.contract.first());
    contract.is_some_and(|contract| {
        contract.r#type == ContractType::AccountCreateContract as i32
            && contract.parameter.as_ref().is_some_and(|parameter| {
                tron_proto::decode_lenient::<tron_proto::AccountCreateContract>(&parameter.value)
                    .is_ok_and(|create| create.r#type != tron_proto::AccountType::Normal as i32)
            })
    })
}

/// Construct a state-aware mempool validator from the live backends.
/// The closure clones the necessary `Arc<dyn KvBackend>` handles once;
/// every call reconstructs the per-store wrappers (cheap — they're
/// just typed views over the backends).
pub fn build(state: &StateBackends) -> TxValidatorFn {
    let state = state.clone();
    let accounts_be = state.accounts.clone();
    let dyn_props_be = state.dyn_props.clone();
    // The ref_block / chain-id replay gate also runs at mempool
    // admission so wallets get a fast, clear rejection instead of
    // their tx silently lingering until expiration. Optional so
    // tests with no block_index (the gate has no chain history to
    // compare against) skip the check.
    let block_index_be: Option<Arc<dyn KvBackend>> = state.block_index.clone();
    let dyn_props_for_ref_block = state.dyn_props.clone();

    Box::new(move |admission: &Admission<'_>| -> Result<(), Refusal> {
        let tx = admission.tx;
        let raw = tx.raw_data.as_ref().ok_or("transaction has no raw_data")?;
        // java-tron `Manager.processTransaction` (Manager.java:1522) rejects any
        // tx whose contract list size is not exactly 1
        // (`ContractSizeNotEqualToOneException`). Enforcing it here keeps us from
        // admitting and relaying a multi- or zero-contract tx that every peer
        // rejects on receive.
        if raw.contract.len() != 1 {
            return Err(format!(
                "contract size should be exactly 1, actual: {}",
                raw.contract.len()
            )
            .into());
        }

        // Per-tx replay gate. Anchored at the current chain head
        // (`latest_block_header_number`) — at mempool admission
        // there's no "block being applied" so head is the right
        // reference frame. Skipped if no `block_index` is attached.
        if let Some(bi) = &block_index_be {
            let dp = DynamicPropertiesStore::new(dyn_props_for_ref_block.clone());
            let head_num = dp
                .try_latest_block_header_number()
                .map_err(|e| Refusal::not_judged(format!("the number of the head cannot be read: {e}")))?
                .ok_or_else(|| Refusal::not_judged("the number of the head is unknown"))?;
            match validate_ref_block(raw, head_num, bi) {
                Ok(()) => {}
                // The index could not be read: no word on the reference.
                Err(e @ crate::ref_block::RefBlockError::Store(_)) => {
                    return Err(Refusal::not_judged(format!("ref_block: {e}")));
                }
                Err(e) => return Err(Refusal::new(RefusalCode::Tapos, format!("ref_block: {e}"))),
            }
        }

        // The expiry against the head's time, java `Manager.validateCommon`.
        {
            let expiration = raw.expiration;
            let head_time = head_time(&DynamicPropertiesStore::new(dyn_props_for_ref_block.clone()))?;
            if expiration <= head_time || expiration > head_time + MAXIMUM_TIME_UNTIL_EXPIRATION_MS {
                return Err(Refusal::new(
                    RefusalCode::Expiration,
                    format!("Transaction expiration, transaction expiration time is {expiration}, but headBlockTime is {head_time}"),
                ));
            }
        }

        // In the chain already, java `Manager.validateDup`.
        if let Some(chain) = &state.chain {
            let head = DynamicPropertiesStore::new(state.dyn_props.clone());
            match chain.has(&head, &[*admission.tx_id]) {
                Ok(None) => {}
                Ok(Some(_)) => return Err(Refusal::new(RefusalCode::Duplicate, "Dup transaction.")),
                Err(e) => return Err(Refusal::not_judged(format!("the transactions of the chain: {e}"))),
            }
        }

        // The signers the owner's permission lets act, by the executor's own
        // rules for a transaction it applies (tron-executor, the permission /
        // multi-sig check before the bandwidth charge): the same accounts and
        // properties, the same contract and type, the same signers recovered
        // against the wire id. java checks this at the door too
        // (`validateSignature`: SIGERROR).
        {
            let contract0 = &raw.contract[0];
            let ty0 = ContractType::try_from(contract0.r#type)
                .map_err(|_| format!("unknown contract type {}", contract0.r#type))?;
            let accounts = AccountStore::new(accounts_be.clone());
            let dyn_props = DynamicPropertiesStore::new(dyn_props_be.clone());
            tron_actuator::permission::check_transaction_permission_with_signers(
                &accounts,
                &dyn_props,
                tx,
                contract0,
                ty0,
                &Ok(admission.signers.to_vec()),
                admission.tx_id,
            )
            .map_err(|e| match e {
                // The owner's account could not be read: no word on the
                // signature.
                tron_actuator::permission::PermissionError::Store(_) => {
                    Refusal::not_judged(format!("permission: {e}"))
                }
                e => Refusal::new(RefusalCode::Signature, format!("permission: {e}")),
            })?;
        }

        // Replay java's charges before the actuator on an isolated overlay.
        // `Manager.processTransaction` takes `consumeBandwidth`,
        // `consumeMultiSignFee` and `consumeMemoFee` from the contract's owner
        // BEFORE the actuator validates, so the actuator's balance check sees
        // the reduced balance. Admission must do the same, or it admits + relays
        // a tx every peer rejects with `AccountResourceInsufficientException` —
        // e.g. a memo'd transfer whose owner covers `amount` but not
        // `amount + memo_fee`. The charge runs on
        // throwaway `SessionBackend` overlays of the accounts + dyn_props
        // backends, so the debit (and the blackhole/burn write) never touch
        // committed state. Admission-only: the executor already charges these on
        // the block-execution path, so there is no consensus impact.
        let accounts_overlay: Arc<dyn KvBackend> =
            Arc::new(SessionBackend::new(accounts_be.clone()));
        let dyn_props_overlay: Arc<dyn KvBackend> =
            Arc::new(SessionBackend::new(dyn_props_be.clone()));
        let accounts = AccountStore::new(accounts_overlay);
        let dyn_props = DynamicPropertiesStore::new(dyn_props_overlay);
        {
            // Exactly one contract (enforced above), matching java charging the
            // flat fees per-contract before `trace.exec()`.
            let contract0 = &raw.contract[0];
            let ty0 = ContractType::try_from(contract0.r#type)
                .map_err(|_| format!("unknown contract type {}", contract0.r#type))?;
            // `consumeBandwidth` — nothing for a shielded transfer.
            if ty0 != ContractType::ShieldedTransferContract {
                if let Ok(owner) = tron_executor::extract_owner_for_bandwidth(contract0, ty0) {
                    let overlay = |of: &Arc<dyn KvBackend>| Arc::new(SessionBackend::new(of.clone()));
                    let stores = BandwidthStores {
                        accounts: &accounts,
                        dyn_props: &dyn_props,
                        asset_v1: &AssetIssueStore::new(overlay(&state.asset_v1)),
                        asset_v2: &AssetIssueV2Store::new(overlay(&state.asset_v2)),
                    };
                    let slot = dyn_props.head_slot();
                    consume_bandwidth(stores, tx, contract0, &owner, slot, &admission.sizes, false)
                        .map_err(|e| bandwidth_refusal(&owner, &e))?;
                }
            }
            // `consumeMultiSignFee` — a tx with more than one signature pays it.
            if tron_chainbase::fork::total_signature_count(tx) > 1 {
                let fee = dyn_props.multi_sign_fee();
                if fee > 0 {
                    charge_flat_fee(&accounts, &dyn_props, contract0, ty0, fee)
                        .map_err(|e| flat_fee_refusal("multi-sign fee", &e))?;
                }
            }
            // `consumeMemoFee` — a tx carrying a memo (`raw.data`) pays it when
            // the committee memo fee is set.
            if !raw.data.is_empty() {
                let fee = dyn_props.memo_fee();
                if fee > 0 {
                    charge_flat_fee(&accounts, &dyn_props, contract0, ty0, fee)
                        .map_err(|e| flat_fee_refusal("memo fee", &e))?;
                }
            }
        }

        let ctx = ActuatorTxCtx { sighash: tron_types::wire::shielded_hash(admission.raw_data) };
        let contract = &raw.contract[0];
        match ContractType::try_from(contract.r#type) {
            Ok(ty @ (ContractType::TriggerSmartContract | ContractType::CreateSmartContract)) => {
                validate_vm(&state, &dyn_props, ty, contract, raw.fee_limit, admission.tx_id)
            }
            _ => validate_contract(&state, &accounts, &dyn_props, &ctx, contract),
        }
    })
}

/// A call or a deployment by the checks a block is judged by. java runs a transaction before
/// it takes it: what `VMActuator.validate` throws is CONTRACT_VALIDATE_ERROR, and what it
/// throws for a contract without code, later, OTHER_ERROR (`Wallet.broadcastTransaction`).
fn validate_vm(
    state: &StateBackends,
    dyn_props: &DynamicPropertiesStore,
    ty: ContractType,
    contract: &Contract,
    fee_limit: i64,
    tx_id: &[u8; 32],
) -> Result<(), Refusal> {
    let parameter = contract.parameter.as_ref().ok_or("contract has no parameter")?;
    let judged = tron_executor::validate_vm_contract(state, dyn_props, ty, parameter, fee_limit, tx_id);
    judged.map_err(|e| match e {
        ActuatorError::Storage(_) => Refusal::not_judged(e.to_string()),
        ActuatorError::Validate(tron_executor::NO_CODE) => Refusal::new(RefusalCode::Other, format!("Error: {e}")),
        e => Refusal::from(e.to_string()),
    })
}

/// The checks of [`build`] that are the contract's own, for whoever makes a
/// transaction: it has no signers and no fees yet.
pub fn contract_check(state: &StateBackends) -> tron_rpc::builder::ContractCheck {
    let state = state.clone();
    Arc::new(move |contract| {
        let accounts = AccountStore::new(state.accounts.clone());
        let dyn_props = DynamicPropertiesStore::new(state.dyn_props.clone());
        validate_contract(&state, &accounts, &dyn_props, &ActuatorTxCtx::default(), contract)
            .map_err(|refused| refused.reason)
    })
}

/// What the contract's actuator refuses, over `accounts` and `dyn_props` as the
/// caller has them and the rest of `state`.
fn validate_contract(
    state: &StateBackends,
    accounts: &AccountStore,
    dyn_props: &DynamicPropertiesStore,
    ctx: &ActuatorTxCtx,
    contract: &Contract,
) -> Result<(), Refusal> {
    // Build the remaining actuator store handles once per call. Cheap —
    // every `*Store::new` is a single `Arc::clone`.
    let witnesses = WitnessStore::new(state.witnesses.clone());
    let votes = VotesStore::new(state.votes.clone());
    let delegation = DelegationStore::new(state.delegation.clone());
    let delegated_resources = DelegatedResourceStore::new(state.delegated_resources.clone());
    let proposals = ProposalStore::new(state.proposals.clone());
    let name_index = AccountIndexStore::new(state.name_index.clone());
    let id_index = AccountIdIndexStore::new(state.id_index.clone());
    let asset_v1 = AssetIssueStore::new(state.asset_v1.clone());
    let asset_v2 = AssetIssueV2Store::new(state.asset_v2.clone());
    let contracts = ContractStore::new(state.contracts.clone());
    let abi = AbiStore::new(state.abi.clone());
    let exchange_v1 = ExchangeStore::new(state.exchange_v1.clone());
    let exchange_v2 = ExchangeV2Store::new(state.exchange_v2.clone());
    let market_orders = MarketOrderStore::new(state.market_orders.clone());
    let market_account = MarketAccountStore::new(state.market_account.clone());
    let nullifiers = NullifierStore::new(state.nullifiers.clone());
    let merkle_trees =
        state.merkle_trees.as_ref().map(|be| IncrementalMerkleTreeStore::new(be.clone()));

    let stores = ActuatorStores {
        accounts,
        witnesses: &witnesses,
        votes: &votes,
        delegation: &delegation,
        delegated_resources: &delegated_resources,
        // Mempool admission only runs `validate_*`, which doesn't touch
        // the delegation index — the executor wires the real index on
        // the block-execution path.
        delegated_resource_account_index: None,
        dyn_props,
        proposals: &proposals,
        name_index: &name_index,
        id_index: &id_index,
        asset_v1: &asset_v1,
        asset_v2: &asset_v2,
        contracts: &contracts,
        abi: &abi,
        exchange_v1: &exchange_v1,
        exchange_v2: &exchange_v2,
        market_orders: &market_orders,
        market_account: &market_account,
        nullifiers: &nullifiers,
        merkle_trees: merkle_trees.as_ref(),
        // Admission checks never reach legacy-reward settlement depth.
        reward_vi: None,
    };
    let ty = ContractType::try_from(contract.r#type)
        .map_err(|_| format!("unknown contract type {}", contract.r#type))?;
    let parameter = contract.parameter.as_ref().ok_or("contract has no parameter")?;
    dispatch_validate(&stores, ctx, ty, parameter).map_err(|e| match e {
        ActuatorError::Storage(_) => Refusal::not_judged(e.to_string()),
        e => Refusal::from(e.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use super::{build, refusals};
    use tron_types::wire::TxSizes;
    use prost::Message as _;
    use std::sync::Arc;
    use tron_chainbase::{AccountStore, DynamicPropertiesStore, KvBackend, MemBackend};
    use tron_crypto::address::Address;
    use tron_executor::StateBackends;
    use tron_mempool::RefusalCode;
    use tron_proto::transaction::{contract::ContractType, Contract, Raw};
    use tron_proto::{permission::PermissionType, Account, Key, Permission, Transaction, TransferContract};

    fn mem() -> Arc<dyn KvBackend> {
        Arc::new(MemBackend::new())
    }

    /// All-in-memory backends. `block_index` is `None` so the admission
    /// ref_block (tapos) gate is skipped — this test exercises the flat-fee +
    /// actuator path, not tapos. The time of the head is 0.
    fn fresh_state() -> StateBackends {
        let dyn_props = mem();
        DynamicPropertiesStore::new(dyn_props.clone()).save_latest_block_header_timestamp(0);
        StateBackends {
            accounts: mem(),
            witnesses: mem(),
            votes: mem(),
            delegation: mem(),
            delegated_resources: mem(),
            delegated_resource_account_index: None,
            dyn_props,
            proposals: mem(),
            name_index: mem(),
            id_index: mem(),
            asset_v1: mem(),
            asset_v2: mem(),
            contracts: mem(),
            abi: mem(),
            exchange_v1: mem(),
            exchange_v2: mem(),
            market_orders: mem(),
            market_account: mem(),
            nullifiers: mem(),
            merkle_trees: None,
            code: None,
            storage_row: None,
            contract_state: None,
            chain: None,
            block_index: None,
            witness_schedule: None,
            reward_vi: None,
            account_asset: None,
        }
    }

    /// The validator asked as the pool asks it: the transaction, with the
    /// signer the pool recovered from its signature.
    fn check(
        validate: &tron_mempool::TxValidatorFn,
        tx: &Transaction,
        signer: [u8; 21],
    ) -> Result<(), tron_mempool::Refusal> {
        check_signed(validate, tx, &[signer])
    }
    /// The same with one signature for each signer, in their order.
    fn check_signed(
        validate: &tron_mempool::TxValidatorFn,
        tx: &Transaction,
        signers: &[[u8; 21]],
    ) -> Result<(), tron_mempool::Refusal> {
        let mut tx = tx.clone();
        // Distinct bytes, as distinct signatures are: before VERSION_4_7_1
        // (a head time of 0 here) signers are told apart by their bytes.
        tx.signature = (0..signers.len()).map(|i| vec![i as u8 + 1; 65]).collect();
        let signers: Vec<Address> = signers.iter().map(|s| Address::from_raw(*s)).collect();
        let sizes = TxSizes::of_message(&tx);
        validate(&tron_mempool::Admission { tx: &tx, raw_data: &[], sizes, tx_id: &[0u8; 32], signers: &signers })
    }
    /// `owner` with `balance`, and `to` existing.
    fn funded(state: &StateBackends, owner: [u8; 21], to: [u8; 21], balance: i64, permission: Option<Permission>) {
        let accounts = AccountStore::new(state.accounts.clone());
        accounts
            .put(
                &Address::from_raw(owner),
                &Account { address: owner.to_vec(), balance, owner_permission: permission, ..Default::default() },
            )
            .unwrap();
        accounts.put(&Address::from_raw(to), &Account { address: to.to_vec(), ..Default::default() }).unwrap();
    }

    /// A transfer signed by someone the owner never let act is refused at
    /// the door by its signature (java `validateSignature`), and the owner's
    /// own signature is admitted.
    #[test]
    fn a_signer_the_owner_did_not_let_act_is_refused_by_signature() {
        let state = fresh_state();
        let (owner, to, stranger) = (addr(0x11), addr(0x22), addr(0x33));
        funded(&state, owner, to, 10_000_000, None);
        let validate = build(&state);
        let tx = transfer_tx(owner, to, 1_000_000, b"");
        let refused = check(&validate, &tx, stranger).unwrap_err();
        assert_eq!(refused.code, RefusalCode::Signature, "{refused}");
        assert!(refused.reason.contains("permission"), "{refused}");
        check(&validate, &tx, owner).expect("the owner's own signature");
    }

    /// Multi-signature: exactly the threshold's weight is admitted, less is
    /// refused by signature, a signer outside the permission is refused.
    #[test]
    fn a_multi_signature_is_admitted_at_its_threshold_and_refused_below_it() {
        let state = fresh_state();
        let (owner, to, a, b, c, stranger) = (addr(0x11), addr(0x22), addr(0xa1), addr(0xb2), addr(0xc3), addr(0x33));
        let permission = Permission {
            r#type: PermissionType::Owner as i32,
            id: 0,
            permission_name: "owner".into(),
            threshold: 2,
            parent_id: 0,
            operations: Vec::new(),
            keys: [a, b, c].iter().map(|k| Key { address: k.to_vec(), weight: 1 }).collect(),
        };
        funded(&state, owner, to, 10_000_000, Some(permission));
        let validate = build(&state);
        let tx = transfer_tx(owner, to, 1_000_000, b"");
        check_signed(&validate, &tx, &[a, b]).expect("two of three: the threshold");
        check_signed(&validate, &tx, &[c, a]).expect("any two of three");
        for signers in [vec![a], vec![owner], vec![a, stranger]] {
            let refused = check_signed(&validate, &tx, &signers).unwrap_err();
            assert_eq!(refused.code, RefusalCode::Signature, "{signers:?}: {refused}");
        }
    }

    /// Each refusal of the validator is told by its code: expired by the
    /// head's time, the contract's own checks.
    #[test]
    fn the_validator_s_refusals_are_told_by_their_codes() {
        let state = fresh_state();
        let (owner, to) = (addr(0x11), addr(0x22));
        funded(&state, owner, to, 1_000_000, None);
        DynamicPropertiesStore::new(state.dyn_props.clone()).save_latest_block_header_timestamp(10_000);
        let validate = build(&state);
        let mut expired = transfer_tx(owner, to, 1, b"");
        expired.raw_data.as_mut().unwrap().expiration = 10_000;
        assert_eq!(check(&validate, &expired, owner).unwrap_err().code, RefusalCode::Expiration);
        let mut far = transfer_tx(owner, to, 1, b"");
        far.raw_data.as_mut().unwrap().expiration = 10_000 + tron_mempool::MAXIMUM_TIME_UNTIL_EXPIRATION_MS + 1;
        assert_eq!(check(&validate, &far, owner).unwrap_err().code, RefusalCode::Expiration);
        let over = transfer_tx(owner, to, 2_000_000, b"");
        assert_eq!(check(&validate, &over, owner).unwrap_err().code, RefusalCode::ContractValidate);
        let mut fine = transfer_tx(owner, to, 1, b"");
        fine.raw_data.as_mut().unwrap().expiration = 13_000;
        check(&validate, &fine, owner).expect("expiring in the next slot");
    }

    /// What java `Manager.pushTransaction` refuses before it looks at a
    /// signature, in its order and its words: `auths`, the creation of an
    /// account that is not a normal one, a shielded transfer and a swap on an
    /// exchange while the chain does not allow them.
    #[test]
    fn what_java_refuses_before_the_signature_is_refused_in_its_words() {
        use tron_rpc::Mempool as _;
        let state = fresh_state();
        let (owner, to) = (addr(0x11), addr(0x22));
        funded(&state, owner, to, 10_000_000, None);
        let pool = pool_over(&state);
        let of = |kind: ContractType, name: &str, value: Vec<u8>| {
            let mut tx = transfer_tx(owner, to, 1, b"");
            tx.raw_data.as_mut().unwrap().contract = vec![Contract {
                r#type: kind as i32,
                parameter: Some(prost_types::Any { type_url: format!("type.googleapis.com/protocol.{name}"), value }),
                ..Default::default()
            }];
            tx
        };
        let create = |kind: i32| {
            let create = tron_proto::AccountCreateContract {
                owner_address: owner.to_vec(),
                account_address: addr(0x33).to_vec(),
                r#type: kind,
            };
            of(ContractType::AccountCreateContract, "AccountCreateContract", create.encode_to_vec())
        };
        let shielded = of(ContractType::ShieldedTransferContract, "ShieldedTransferContract", Vec::new());
        let swap = tron_proto::ExchangeTransactionContract { owner_address: owner.to_vec(), exchange_id: 1, ..Default::default() };
        let swap = of(ContractType::ExchangeTransactionContract, "ExchangeTransactionContract", swap.encode_to_vec());
        let with_auths = |mut tx: Transaction| {
            tx.raw_data.as_mut().unwrap().auths = vec![Default::default()];
            tx
        };

        let refused = |tx: &Transaction| {
            // The same whether nobody signed it or the signature is none.
            let told = [vec![], vec![vec![0xffu8; 65]]].map(|signature| {
                let tx = Transaction { signature, ..tx.clone() };
                match pool.submit_tron(&tx.encode_to_vec()) {
                    tron_rpc::SubmitOutcome::Rejected { code, reason } => (code, reason),
                    other => panic!("{other:?}"),
                }
            });
            assert!(told[0] == told[1] || told[0].0 == RefusalCode::Signature, "{told:?}");
            told[0].clone()
        };
        let contract = |why: &str| (RefusalCode::ContractValidate, why.to_string());
        let auths = contract("Transaction auths are not supported.");
        let only_normal = contract("AccountCreateContract only supports the Normal account type.");
        let no_shielded = contract("ShieldedTransferContract is not supported.");
        let no_swap = contract("ExchangeTransactionContract is rejected");
        for (tx, why) in [
            (with_auths(transfer_tx(owner, to, 1, b"")), &auths),
            (with_auths(create(1)), &auths),
            (create(1), &only_normal),
            (create(2), &only_normal),
            (create(77), &only_normal),
            (with_auths(shielded.clone()), &auths),
            (shielded.clone(), &no_shielded),
            (swap.clone(), &no_swap),
        ] {
            assert_eq!(&refused(&tx), why);
        }
        // What the chain allows is asked for its signature.
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        dp.put_long(b"ALLOW_SHIELDED_TRANSACTION", 1);
        dp.put_long(b"ALLOW_HARDEN_EXCHANGE_CALCULATION", 1);
        for tx in [create(0), swap] {
            assert_eq!(refused(&tx).0, RefusalCode::Signature);
        }
        // From a shielded address nobody signs, and the contract is looked at.
        let submitted = |signature: Vec<Vec<u8>>| {
            match pool.submit_tron(&Transaction { signature, ..shielded.clone() }.encode_to_vec()) {
                tron_rpc::SubmitOutcome::Rejected { code, reason } => (code, reason),
                other => panic!("{other:?}"),
            }
        };
        let before = "shielded transaction is not allowed before ALLOW_SAME_TOKEN_NAME is opened by the committee";
        assert_eq!(submitted(Vec::new()), contract(before));
    }

    /// java counts the signatures and measures them before anything else, and says
    /// so in these words (`Wallet.broadcastTransaction`).
    #[test]
    fn the_number_of_signatures_and_their_length_are_refused_in_java_s_words() {
        use tron_rpc::Mempool as _;
        let state = fresh_state();
        let (owner, to) = (addr(0x11), addr(0x22));
        funded(&state, owner, to, 10_000_000, None);
        DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"TOTAL_SIGN_NUM", 3);
        let pool = pool_over(&state);
        let refused = |signature: Vec<Vec<u8>>| {
            let tx = Transaction { signature, ..transfer_tx(owner, to, 1, b"") };
            match pool.submit_tron(&tx.encode_to_vec()) {
                tron_rpc::SubmitOutcome::Rejected { code, reason } => (code, reason),
                other => panic!("{other:?}"),
            }
        };
        let told = |why: &str| (RefusalCode::Signature, format!("Validate signature error: {why}"));
        assert_eq!(refused(vec![vec![0; 65]; 4]), told("total signature count 4 exceeds 3"));
        assert_eq!(refused(vec![vec![0; 64]; 4]), told("total signature count 4 exceeds 3"));
        assert_eq!(refused(vec![vec![0; 65], vec![0; 64]]), told("Signature size is 64"));
        assert_eq!(refused(vec![vec![0; 69]]), told("Signature size is 69"));
        assert_ne!(refused(vec![vec![0; 65]; 3]).1, "Validate signature error: total signature count 3 exceeds 3");
    }

    /// A call of a contract without code, for which java throws whatever is sent with it. A
    /// single STOP is code. A code this database has lost, or cannot read, says nothing of
    /// the call.
    #[test]
    fn a_call_of_a_contract_without_code_is_refused_at_the_door() {
        use tron_chainbase::{CodeStore, ContractStore};
        let (owner, callee) = (addr(0x11), addr(0x22));
        let state = StateBackends { code: Some(mem()), ..fresh_state() };
        funded(&state, owner, callee, 10_000_000, None);
        let of = |call_value: i64| {
            let call = tron_proto::TriggerSmartContract {
                owner_address: owner.to_vec(),
                contract_address: callee.to_vec(),
                call_value,
                ..Default::default()
            };
            let mut tx = transfer_tx(owner, callee, 1, b"");
            let contract = &mut tx.raw_data.as_mut().unwrap().contract[0];
            contract.r#type = ContractType::TriggerSmartContract as i32;
            contract.parameter = Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.TriggerSmartContract".into(),
                value: call.encode_to_vec(),
            });
            tx
        };
        DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
        let validate = build(&state);
        let told = |value: i64| check(&validate, &of(value), owner).map_err(|e| (e.code, e.not_judged));
        let code = CodeStore::new(state.code.clone().unwrap());
        let contracts = ContractStore::new(state.contracts.clone());
        let named = |code_hash: Vec<u8>| {
            contracts.put(&Address::from_raw(callee), &tron_proto::SmartContract { code_hash, ..Default::default() }).unwrap();
        };
        for value in [0, 5] {
            contracts.delete(&Address::from_raw(callee)).unwrap();
            assert_eq!(told(value), Err((RefusalCode::ContractValidate, false)), "no contract");
            for hash in [vec![], vec![0; 32], tron_crypto::hash::keccak256(&[]).to_vec()] {
                named(hash);
                code.delete(&callee).unwrap();
                assert_eq!(told(value), Err((RefusalCode::Other, false)), "no row");
                code.put(&callee, &[]).unwrap();
                assert_eq!(told(value), Err((RefusalCode::Other, false)), "an empty row");
                code.put(&callee, &[0]).unwrap();
                assert_eq!(told(value), Ok(()), "a STOP");
            }
            code.delete(&callee).unwrap();
            named(tron_crypto::hash::keccak256(&[0]).to_vec());
            assert_eq!(told(value), Err((RefusalCode::Other, true)), "the code is lost");
        }
    }

    /// A row that cannot be read says nothing of a call or a deployment; it is judged when
    /// the row is whole again.
    #[test]
    fn a_row_that_cannot_be_read_refuses_no_call_without_code_and_no_deployment() {
        let (owner, callee) = (addr(0x11), addr(0x22));
        // `check` asks for a transaction with this id.
        let made = tron_tvm::execute::derive_top_level_contract_address(&[0; 32], &owner);
        for (deployment, account) in [(false, callee), (true, made)] {
            let state = StateBackends { code: Some(mem()), ..fresh_state() };
            funded(&state, owner, callee, 10_000_000, None);
            DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
            let row = tron_proto::SmartContract { origin_address: owner.to_vec(), ..Default::default() }.encode_to_vec();
            state.code.as_ref().unwrap().put(&callee, &[0]).unwrap();
            let mut tx = transfer_tx(owner, callee, 1, b"");
            let contract = &mut tx.raw_data.as_mut().unwrap().contract[0];
            let (kind, value) = if deployment {
                let new = tron_proto::SmartContract { origin_address: owner.to_vec(), ..Default::default() };
                let create = tron_proto::CreateSmartContract {
                    owner_address: owner.to_vec(),
                    new_contract: Some(new),
                    ..Default::default()
                };
                (ContractType::CreateSmartContract, create.encode_to_vec())
            } else {
                let call = tron_proto::TriggerSmartContract {
                    owner_address: owner.to_vec(),
                    contract_address: callee.to_vec(),
                    ..Default::default()
                };
                (ContractType::TriggerSmartContract, call.encode_to_vec())
            };
            contract.r#type = kind as i32;
            contract.parameter = Some(prost_types::Any {
                type_url: format!("type.googleapis.com/protocol.{}", kind.as_str_name()),
                value,
            });
            let validate = build(&state);
            let mut rows = vec![("the account", &state.accounts, account)];
            if !deployment {
                rows.push(("the contract", &state.contracts, callee));
            }
            state.contracts.put(&callee, &row).unwrap();
            for (what, store, key) in rows {
                let whole = store.get(&key).unwrap();
                store.put(&key, &[0xff]).unwrap();
                let refused = check(&validate, &tx, owner).unwrap_err();
                assert!(refused.not_judged, "{what}, deployment {deployment}: {refused}");
                match whole {
                    Some(whole) => store.put(&key, &whole).unwrap(),
                    None => store.delete(&key).unwrap(),
                }
                check(&validate, &tx, owner).unwrap_or_else(|e| panic!("{what}, deployment {deployment}: {e}"));
            }
        }
    }

    /// The pool as the node builds it over `state`.
    fn pool_over(state: &StateBackends) -> tron_mempool::TxMempool {
        tron_mempool::TxMempool::new(Default::default())
            .with_properties(DynamicPropertiesStore::new(state.dyn_props.clone()))
            .with_refusals(refusals(state))
            .with_validator(build(state))
    }

    /// The owner's account row that does not decode says nothing of the
    /// signature: refused as OTHER_ERROR, not SIGERROR; once restored the
    /// same transaction is admitted.
    #[test]
    fn an_unreadable_owner_account_is_not_a_signature_error() {
        let state = fresh_state();
        let (owner, to) = (addr(0x11), addr(0x22));
        funded(&state, owner, to, 10_000_000, None);
        let good = state.accounts.get(&owner).unwrap().unwrap();
        state.accounts.put(&owner, &[0xff]).unwrap();
        let validate = build(&state);
        let tx = transfer_tx(owner, to, 1_000_000, b"");
        let refused = check(&validate, &tx, owner).unwrap_err();
        assert_eq!(refused.code, RefusalCode::Other, "{refused}");
        state.accounts.put(&owner, &good).unwrap();
        check(&validate, &tx, owner).expect("admitted once the row is whole");
    }

    /// A store that fails says nothing of a transaction the pool has on disk: it is
    /// kept and judged when the store answers. One that has no money is dropped.
    #[test]
    fn a_store_that_fails_at_a_start_costs_no_transaction() {
        use tron_chainbase::BlockIndexStore;
        const HEAD: i64 = 1_700_000_001_000;
        let key = [7u8; 32];
        let public = tron_crypto::signature::public_key_from_private(&key).unwrap();
        let owner = *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes();
        let to = addr(0x22);
        let first = tron_types::BlockId::from_raw([[0u8; 8].as_slice(), &[5; 24]].concat().try_into().unwrap());
        let mut state = fresh_state();
        let index = mem();
        BlockIndexStore::new(index.clone()).put(&first).unwrap();
        state.block_index = Some(index.clone());
        let properties = DynamicPropertiesStore::new(state.dyn_props.clone());
        properties.save_latest_block_header_timestamp(HEAD);
        properties.save_latest_block_header_number(0);
        funded(&state, owner, to, 10_000_000, None);
        let mut tx = transfer_tx(owner, to, 1, b"");
        tx.signature.clear();
        let raw = tx.raw_data.as_mut().unwrap();
        raw.expiration = HEAD + 60_000;
        (raw.ref_block_bytes, raw.ref_block_hash) = (vec![0; 2], first.as_bytes()[8..16].to_vec());
        // The owner's change of a contract of his: the contract is read by its own check
        // alone.
        let made = tron_proto::SmartContract { origin_address: owner.to_vec(), ..Default::default() };
        tron_chainbase::ContractStore::new(state.contracts.clone()).put(&Address::from_raw(to), &made).unwrap();
        let mut change = tx.clone();
        let setting = tron_proto::UpdateSettingContract {
            owner_address: owner.to_vec(),
            contract_address: to.to_vec(),
            consume_user_resource_percent: 10,
        };
        let contract = &mut change.raw_data.as_mut().unwrap().contract[0];
        contract.r#type = ContractType::UpdateSettingContract as i32;
        contract.parameter.as_mut().unwrap().type_url = "type.googleapis.com/protocol.UpdateSettingContract".into();
        contract.parameter.as_mut().unwrap().value = setting.encode_to_vec();
        for tx in [&mut tx, &mut change] {
            tron_types::sign_transaction(tx, &key).unwrap();
        }
        let id = tron_types::tx_id(&tx).unwrap();

        let mut wrong = Vec::new();
        let zero = 0i64.to_be_bytes();
        let cases: [(&str, &Arc<dyn KvBackend>, &[u8]); 6] = [
            ("the head's time", &state.dyn_props, b"latest_block_header_timestamp"),
            ("the head's number", &state.dyn_props, b"latest_block_header_number"),
            ("the index of the blocks", &index, &zero),
            ("the owner", &state.accounts, &owner),
            ("who is paid", &state.accounts, &to),
            ("the contract", &state.contracts, &to),
        ];
        for (what, store, row) in cases {
            let tx = if what == "the contract" { &change } else { &tx };
            let id = tron_types::tx_id(tx).unwrap();
            let disk = mem();
            disk.put(&id, &tx.encode_to_vec()).unwrap();
            let good = store.get(row).unwrap().unwrap();
            match what.starts_with("the head's") {
                true => store.delete(row).unwrap(),
                false => store.put(row, &[0xff]).unwrap(),
            }
            let pool = pool_over(&state).with_persistence(disk.clone());
            let first = pool.reload_from_disk();
            store.put(row, &good).unwrap();
            let then = pool.judge_waiting();
            if (first.waiting, first.dropped, then.restored) != (1, 0, 1) || !disk.contains(&id).unwrap() {
                wrong.push((what, first, then));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");

        funded(&state, owner, to, 0, None);
        let disk = mem();
        disk.put(&id, &tx.encode_to_vec()).unwrap();
        assert_eq!(pool_over(&state).with_persistence(disk.clone()).reload_from_disk().dropped, 1);
        assert!(!disk.contains(&id).unwrap());
    }

    fn addr(b: u8) -> [u8; 21] {
        let mut a = [0u8; 21];
        a[0] = 0x41;
        a[1..].fill(b);
        a
    }

    /// A single-signature `TransferContract` tx; attaches `memo` to `raw.data`
    /// when non-empty. Good for a minute from the time 0.
    fn transfer_tx(owner: [u8; 21], to: [u8; 21], amount: i64, memo: &[u8]) -> Transaction {
        let tc = TransferContract {
            owner_address: owner.to_vec(),
            to_address: to.to_vec(),
            amount,
        };
        let contract = Contract {
            r#type: ContractType::TransferContract as i32,
            parameter: Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.TransferContract".into(),
                value: tc.encode_to_vec(),
            }),
            ..Default::default()
        };
        Transaction {
            raw_data: Some(Raw {
                contract: vec![contract],
                data: memo.to_vec(),
                expiration: 60_000,
                ..Default::default()
            }),
            signature: vec![vec![0u8; 65]], // single (dummy) signature
            ret: vec![],
            unparsed_field10: None,
            pq_auth_sig: Vec::new(),
        }
    }

    /// java charges `consumeMemoFee` (1 TRX on mainnet) to the owner BEFORE the
    /// actuator validates, so an owner that covers `amount` but not
    /// `amount + memo_fee` is rejected. Admission must match — otherwise we
    /// relay a tx every peer rejects with `AccountResourceInsufficientException`.
    #[test]
    fn memo_fee_pushing_owner_below_amount_is_rejected_at_admission() {
        let state = fresh_state();
        let owner = addr(0x11);
        let to = addr(0x22);
        let amount = 4_567_888i64;
        let memo_fee = 1_000_000i64;
        // Covers `amount` (the transfer fee is 0), but `balance - memo_fee`
        // (= 4_000_000) is below `amount`.
        let balance = 5_000_000i64;

        let accounts = AccountStore::new(state.accounts.clone());
        accounts
            .put(
                &Address::from_raw(owner),
                &Account { address: owner.to_vec(), balance, ..Default::default() },
            )
            .unwrap();
        // `to` exists, so the actuator adds no create-account fee.
        accounts
            .put(
                &Address::from_raw(to),
                &Account { address: to.to_vec(), ..Default::default() },
            )
            .unwrap();
        DynamicPropertiesStore::new(state.dyn_props.clone()).put_long(b"MEMO_FEE", memo_fee);

        let validate = build(&state);

        // With a memo: the 1 TRX fee is debited first, so the actuator's
        // balance check fails → reject.
        let err = check(&validate, &transfer_tx(owner, to, amount, b"memo note"), owner).unwrap_err().reason;
        assert!(
            err.contains("balance is not sufficient"),
            "memo'd transfer over the post-fee balance must be rejected, got: {err}"
        );

        // Without a memo: no flat fee, balance covers `amount` → admitted.
        check(&validate, &transfer_tx(owner, to, amount, b""), owner)
            .expect("the same transfer without a memo is admitted");

        // With a memo AND enough to cover `amount + memo_fee` → admitted.
        accounts
            .put(
                &Address::from_raw(owner),
                &Account {
                    address: owner.to_vec(),
                    balance: amount + memo_fee + 1,
                    ..Default::default()
                },
            )
            .unwrap();
        check(&validate, &transfer_tx(owner, to, amount, b"memo note"), owner)
            .expect("a memo'd transfer with balance >= amount + memo_fee is admitted");
    }

    /// java `BandwidthProcessor.consume` at the door: whoever can pay neither with
    /// bandwidth nor with TRX is refused, and a transaction that makes an account may
    /// be only so long, whatever proposal 88 says of blocks.
    #[test]
    fn the_bandwidth_of_a_transaction_is_asked_for_at_the_door() {
        const HEAD: i64 = 1_700_000_001_000;
        let (owner, to, nobody) = (addr(0x11), addr(0x22), addr(0x33));
        for optimized in [0, 1] {
            let state = fresh_state();
            let properties = DynamicPropertiesStore::new(state.dyn_props.clone());
            properties.save_latest_block_header_timestamp(HEAD);
            properties.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
            properties.put_long(b"ALLOW_CREATION_OF_CONTRACTS", 1);
            let validate = build(&state);
            let asked = |to: [u8; 21], memo: usize| {
                let mut tx = transfer_tx(owner, to, 1, &vec![b'm'; memo]);
                tx.raw_data.as_mut().unwrap().expiration = HEAD + 60_000;
                let size = tx.encoded_len() as i64;
                (size, check(&validate, &tx, owner).map_err(|refused| refused.reason))
            };
            // More than the 5000 bytes a day that are free, at 10 sun a byte and with
            // room for the result.
            funded(&state, owner, to, 100_000_000, None);
            let (size, told) = asked(to, 6_000);
            assert_eq!(told, Ok(()));
            let fee = (size + 64) * 10;
            funded(&state, owner, to, fee, None);
            assert!(asked(to, 6_000).1.unwrap_err().contains("balance is not sufficient"), "nothing is left to send");
            funded(&state, owner, to, fee + 1, None);
            assert_eq!(asked(to, 6_000).1, Ok(()));
            funded(&state, owner, to, fee - 1, None);
            let why = asked(to, 6_000).1.unwrap_err();
            assert!(why.contains("insufficient bandwidth"), "{why}");

            // 1000 bytes without the signature.
            funded(&state, owner, to, 100_000_000, None);
            let fits = 1_000 + 65 - asked(nobody, 800).0 + 800;
            let (size, told) = asked(nobody, fits as usize);
            assert_eq!((size, told), (1_065, Ok(())), "88: {optimized}");
            let why = asked(nobody, fits as usize + 1).1.unwrap_err();
            assert!(why.contains("the size is 1001 bytes, maxTxSize 1000"), "88: {optimized}: {why}");
        }
    }

    /// java `checkExpiration` before `pushTransaction`: what does not live until the
    /// next slot is refused whatever proposal 88 says, zero and below with the rest.
    /// After a maintenance the next slot is the third. The host's clock, years ahead
    /// of this head, has no say, and `auths` are looked at later.
    #[test]
    fn what_expires_before_the_next_slot_is_refused_at_the_door() {
        use tron_rpc::Mempool as _;
        const HEAD: i64 = 1_700_000_001_000;
        let (owner, to) = (addr(0x11), addr(0x22));
        for (optimized, after_maintenance) in [(0, 0), (1, 0), (0, 1), (1, 1)] {
            let next = HEAD + if after_maintenance == 1 { 9_000 } else { 3_000 };
            let state = fresh_state();
            funded(&state, owner, to, 10_000_000, None);
            let properties = DynamicPropertiesStore::new(state.dyn_props.clone());
            properties.save_latest_block_header_timestamp(HEAD);
            properties.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", optimized);
            properties.save_state_flag(after_maintenance);
            let pool = pool_over(&state);
            // Without a signature, and with `auths`: whoever lives is refused for those.
            let expiring = |expiration: i64| {
                [vec![], vec![Default::default()]].map(|auths| {
                    let mut tx = transfer_tx(owner, to, 1, b"");
                    tx.signature.clear();
                    let raw = tx.raw_data.as_mut().unwrap();
                    (raw.expiration, raw.auths) = (expiration, auths);
                    match pool.submit_tron(&tx.encode_to_vec()) {
                        tron_rpc::SubmitOutcome::Rejected { code, .. } => code,
                        other => panic!("{other:?}"),
                    }
                })
            };
            for expiration in [i64::MIN, -1, 0, 1, HEAD, HEAD + 1, next - 1] {
                assert_eq!(expiring(expiration), [RefusalCode::Expiration; 2], "{expiration}, 88: {optimized}");
            }
            for expiration in [next, next + 1] {
                let later = [RefusalCode::Signature, RefusalCode::ContractValidate];
                assert_eq!(expiring(expiration), later, "{expiration}, 88: {optimized}");
            }
        }
    }
}
