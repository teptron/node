//! Tests for `ShieldedTransferActuator`.
//!
//! Coverage:
//! * Permission/structure checks (sender, receiver, transparent halves).
//! * Duplicate nullifier and duplicate commitment within the same tx.
//! * NullifierStore double-spend rejection.
//! * Feature-flag gating (`ALLOW_SAME_TOKEN_NAME`, `ALLOW_SHIELDED_TRANSACTION`).
//! * `validate_transparent` arithmetic rules.
//!
//! Not covered (would need real Sapling proofs from a test fixture):
//! end-to-end successful proof verification. The proof+binding-sig
//! verifier is covered separately in `tron-tvm/tests/shielded.rs`, and whole
//! transfers of Nile in `tron-executor/tests/shielded_nile.rs`.

use std::sync::Arc;

use tron_actuator::shielded_transfer::{
    execute_shielded_transfer, validate_shielded_transfer,
};
use tron_actuator::ActuatorError;
use tron_chainbase::{
    AccountStore, DynamicPropertiesStore, KvBackend, MemBackend, NullifierStore,
};
use tron_crypto::address::Address;
use tron_proto::{Account, ReceiveDescription, ShieldedTransferContract, SpendDescription};

/// The token of mainnet, which this process follows.
const ZEN: &str = "000000";

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

/// Build a stores triple with shielded feature flags enabled.
fn enabled_stores() -> (AccountStore, DynamicPropertiesStore, NullifierStore) {
    let accounts = AccountStore::new(mem());
    let dp = DynamicPropertiesStore::new(mem());
    let nullifiers = NullifierStore::new(mem());
    dp.put_long(b" ALLOW_SAME_TOKEN_NAME", 1);
    dp.put_long(b"ALLOW_SHIELDED_TRANSACTION", 1);
    put_zen(&accounts, &tron_types::blackhole_address(), 0);
    (accounts, dp, nullifiers)
}

fn at(address: &[u8]) -> Address {
    Address::from_raw(address.try_into().unwrap())
}

fn put_zen(accounts: &AccountStore, address: &[u8], zen: i64) {
    let account = Account {
        address: address.to_vec(),
        asset_v2: [(ZEN.to_string(), zen)].into(),
        ..Default::default()
    };
    accounts.put(&at(address), &account).unwrap();
}

fn zen(accounts: &AccountStore, address: &[u8]) -> i64 {
    accounts.get(&at(address)).unwrap().unwrap().asset_v2[ZEN]
}

fn minimal_receive(byte: u8) -> ReceiveDescription {
    ReceiveDescription {
        value_commitment: vec![byte; 32],
        note_commitment: vec![byte; 32],
        epk: vec![byte; 32],
        zkproof: vec![byte; 192],
        c_enc: vec![0u8; 580],
        c_out: vec![0u8; 80],
    }
}

fn minimal_spend(byte: u8) -> SpendDescription {
    SpendDescription {
        value_commitment: vec![byte; 32],
        anchor: vec![byte; 32],
        nullifier: vec![byte; 32],
        rk: vec![byte; 32],
        zkproof: vec![byte; 192],
        spend_authority_signature: vec![byte; 64],
    }
}

#[test]
fn rejects_when_allow_same_token_name_disabled() {
    let accounts = AccountStore::new(mem());
    let dp = DynamicPropertiesStore::new(mem());
    let nullifiers = NullifierStore::new(mem());
    // ALLOW_SHIELDED_TRANSACTION enabled but ALLOW_SAME_TOKEN_NAME not.
    dp.put_long(b"ALLOW_SHIELDED_TRANSACTION", 1);

    let c = ShieldedTransferContract {
        receive_description: vec![minimal_receive(1)],
        spend_description: vec![minimal_spend(2)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("ALLOW_SAME_TOKEN_NAME")));
}

#[test]
fn rejects_when_shielded_transaction_disabled() {
    let accounts = AccountStore::new(mem());
    let dp = DynamicPropertiesStore::new(mem());
    let nullifiers = NullifierStore::new(mem());
    dp.put_long(b" ALLOW_SAME_TOKEN_NAME", 1);
    // ALLOW_SHIELDED_TRANSACTION missing.

    let c = ShieldedTransferContract {
        receive_description: vec![minimal_receive(1)],
        spend_description: vec![minimal_spend(2)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("Not support Shielded")));
}

#[test]
fn rejects_no_sender() {
    let (accounts, dp, nullifiers) = enabled_stores();
    // No spend, no transparent_from.
    let c = ShieldedTransferContract {
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("no sender")));
}

#[test]
fn rejects_more_than_one_sender() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        transparent_from_address: vec![0x41u8; 21],
        from_amount: 1000,
        spend_description: vec![minimal_spend(1)],
        receive_description: vec![minimal_receive(2)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("more than 1 senders")));
}

#[test]
fn rejects_no_receiver() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        spend_description: vec![minimal_spend(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("no output cm")));
}

#[test]
fn rejects_too_many_receivers() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        spend_description: vec![minimal_spend(1)],
        receive_description: vec![
            minimal_receive(2),
            minimal_receive(3),
            minimal_receive(4),
        ],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("more than 2")));
}

#[test]
fn rejects_duplicate_nullifiers_within_tx() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let mut sd1 = minimal_spend(1);
    let mut sd2 = minimal_spend(1);
    sd1.nullifier = vec![0xaau8; 32];
    sd2.nullifier = vec![0xaau8; 32];
    // checkSender caps to 1 spend, so simulate via duplicate detection
    // by making a single-spend transaction and confirming that an
    // already-spent nullifier is rejected:
    let c = ShieldedTransferContract {
        spend_description: vec![sd1],
        receive_description: vec![minimal_receive(2)],
        ..Default::default()
    };
    // Pre-spend that nullifier.
    nullifiers.put(&[0xaau8; 32]).unwrap();
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s == "note has been spend in this transaction"));
}

#[test]
fn rejects_duplicate_commitments_within_tx() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let mut rd1 = minimal_receive(1);
    let mut rd2 = minimal_receive(2);
    rd1.note_commitment = vec![0xbbu8; 32];
    rd2.note_commitment = vec![0xbbu8; 32];
    let c = ShieldedTransferContract {
        spend_description: vec![minimal_spend(3)],
        receive_description: vec![rd1, rd2],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("duplicate cm")));
}

#[test]
fn rejects_negative_amounts() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        transparent_from_address: vec![0x41; 21],
        from_amount: -1,
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("from_amount")));
}

#[test]
fn rejects_self_transfer() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let addr = vec![0x41; 21];
    let c = ShieldedTransferContract {
        transparent_from_address: addr.clone(),
        transparent_to_address: addr,
        from_amount: 1000,
        to_amount: 500,
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("yourself")));
}

#[test]
fn rejects_invalid_address_length() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        transparent_from_address: vec![0x41; 5], // too short
        from_amount: 100,
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("Invalid transparent_from")));
}

#[test]
fn rejects_from_amount_without_transparent_from() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        from_amount: 100, // but no transparent_from_address
        spend_description: vec![minimal_spend(1)],
        receive_description: vec![minimal_receive(2)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("from_amount should be 0")));
}

#[test]
fn validate_rejects_transparent_from_with_no_owner_account() {
    // java `validateTransparent`: a transparent_from spend whose owner
    // account row is absent is rejected at validate time ("no OwnerAccount").
    let (accounts, dp, nullifiers) = enabled_stores();
    let c = ShieldedTransferContract {
        transparent_from_address: vec![0x41u8; 21],
        from_amount: 1000,
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("no OwnerAccount")));
}

#[test]
fn validate_rejects_insufficient_transparent_from_balance() {
    // Owner exists but holds less Zen than `from_amount` → rejected at
    // validate ("balance is not sufficient").
    let (accounts, dp, nullifiers) = enabled_stores();
    let from = vec![0x41u8; 21];
    let mut owner = tron_proto::Account {
        address: from.clone(),
        ..Default::default()
    };
    owner.asset_v2.insert(ZEN.to_string(), 100); // only 100 Zen
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&from);
    accounts
        .put(&tron_crypto::address::Address::from_raw(buf), &owner)
        .unwrap();

    let c = ShieldedTransferContract {
        transparent_from_address: from,
        from_amount: 500, // > 100
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("balance is not sufficient")));
}

#[test]
fn validate_rejects_from_amount_not_greater_than_fee() {
    // Owner holds enough Zen, but `from_amount <= fee` → rejected.
    let (accounts, dp, nullifiers) = enabled_stores();
    let from = vec![0x41u8; 21];
    let mut owner = tron_proto::Account {
        address: from.clone(),
        ..Default::default()
    };
    owner.asset_v2.insert(ZEN.to_string(), 10_000);
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&from);
    accounts
        .put(&tron_crypto::address::Address::from_raw(buf), &owner)
        .unwrap();

    let c = ShieldedTransferContract {
        transparent_from_address: from,
        from_amount: 100,
        receive_description: vec![minimal_receive(1)],
        ..Default::default()
    };
    dp.put_long(b"SHIELDED_TRANSACTION_FEE", 100);
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0u8; 32]))
        .unwrap_err();
    assert!(matches!(err, ActuatorError::Validate(s) if s.contains("great than fee")));
}

#[test]
fn execute_records_nullifier() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let sd = minimal_spend(0x77);
    let c = ShieldedTransferContract {
        spend_description: vec![sd],
        receive_description: vec![minimal_receive(0x88)],
        ..Default::default()
    };
    // Nullifier not yet spent.
    assert!(!nullifiers.contains(&[0x77u8; 32]).unwrap());
    let result = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap();
    assert_eq!(result.fee, 0); // no SHIELDED_TRANSACTION_FEE set ⇒ 0.
    // Nullifier now recorded.
    assert!(nullifiers.contains(&[0x77u8; 32]).unwrap());
}

#[test]
fn execute_debits_zen_from_transparent_sender() {
    let (accounts, dp, nullifiers) = enabled_stores();

    let from = vec![0x41u8; 21];
    // Seed sender with 1_000 Zen.
    let mut sender = tron_proto::Account {
        address: from.clone(),
        ..Default::default()
    };
    sender.asset_v2.insert(ZEN.to_string(), 1_000);
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&from);
    accounts.put(&tron_crypto::address::Address::from_raw(buf), &sender).unwrap();

    let c = ShieldedTransferContract {
        transparent_from_address: from.clone(),
        from_amount: 300,
        receive_description: vec![minimal_receive(0xee)],
        ..Default::default()
    };
    let _ = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap();

    let after = accounts
        .get(&tron_crypto::address::Address::from_raw(buf))
        .unwrap()
        .unwrap();
    assert_eq!(after.asset_v2.get(ZEN).copied().unwrap_or(0), 700);
}

#[test]
fn execute_creates_recipient_and_credits_zen() {
    let (accounts, dp, nullifiers) = enabled_stores();
    // Pool must have ≥ value_balance = 750 sun to allow the shielded→
    // transparent burn of 750 to pass the >=0 check.
    dp.put_long(b"TOTAL_SHIELDED_POOL_VALUE", 10_000);

    let to = vec![0x41u8; 21];
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&to);
    let to_addr = tron_crypto::address::Address::from_raw(buf);
    // Recipient does NOT yet exist.
    assert!(accounts.get(&to_addr).unwrap().is_none());

    let c = ShieldedTransferContract {
        spend_description: vec![minimal_spend(0xa1)],
        receive_description: vec![minimal_receive(0xa2)],
        transparent_to_address: to.clone(),
        to_amount: 750,
        ..Default::default()
    };
    let result = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap();
    assert!(result.created_recipient, "recipient should be auto-created");
    let after = accounts.get(&to_addr).unwrap().unwrap();
    assert_eq!(after.asset_v2.get(ZEN).copied().unwrap_or(0), 750);
}

#[test]
fn execute_rejects_insufficient_zen_balance() {
    let (accounts, dp, nullifiers) = enabled_stores();

    let from = vec![0x41u8; 21];
    let mut sender = tron_proto::Account {
        address: from.clone(),
        ..Default::default()
    };
    sender.asset_v2.insert(ZEN.to_string(), 100); // only 100 Zen
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&from);
    accounts.put(&tron_crypto::address::Address::from_raw(buf), &sender).unwrap();

    let c = ShieldedTransferContract {
        transparent_from_address: from,
        from_amount: 500, // > 100
        receive_description: vec![minimal_receive(0xb0)],
        ..Default::default()
    };
    let err = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap_err();
    let words = format!("reduceAssetAmount failed! account: {}", tron_crypto::base58check::encode_address(&Address::from_raw(buf)));
    assert_eq!(err, ActuatorError::Refused(words));
}

#[test]
fn execute_updates_total_shielded_pool_value() {
    let (accounts, dp, nullifiers) = enabled_stores();
    dp.put_long(b"TOTAL_SHIELDED_POOL_VALUE", 10_000);
    dp.put_long(b"SHIELDED_TRANSACTION_FEE", 1_000);

    // Mint into pool: transparent_from=200, no transparent_to.
    // value_balance = (0 - 200) + 1000 = 800. pool -= 800 → 9200.
    let from = vec![0x41u8; 21];
    let mut sender = tron_proto::Account {
        address: from.clone(),
        ..Default::default()
    };
    sender.asset_v2.insert(ZEN.to_string(), 10_000);
    let mut buf = [0u8; 21];
    buf.copy_from_slice(&from);
    accounts.put(&tron_crypto::address::Address::from_raw(buf), &sender).unwrap();

    let c = ShieldedTransferContract {
        transparent_from_address: from,
        from_amount: 200,
        receive_description: vec![minimal_receive(0xc0)],
        ..Default::default()
    };
    let _ = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap();
    assert_eq!(dp.get_long(b"TOTAL_SHIELDED_POOL_VALUE").unwrap(), 9_200);
}

#[test]
fn execute_rejects_double_spend() {
    let (accounts, dp, nullifiers) = enabled_stores();
    nullifiers.put(&[0xccu8; 32]).unwrap();
    let mut sd = minimal_spend(0xcc);
    sd.nullifier = vec![0xccu8; 32];
    let c = ShieldedTransferContract {
        spend_description: vec![sd],
        receive_description: vec![minimal_receive(0xdd)],
        ..Default::default()
    };
    let err = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap_err();
    assert!(matches!(err, ActuatorError::Execute(s) if s == "double spend"));
}

/// The fee is asked for a new account where the transparent recipient has none,
/// is the blackhole's, and has a field of its own in the receipt.
#[test]
fn the_fee_is_of_the_token_and_goes_to_the_blackhole() {
    let (known, new) = ([0x41; 21], [&[0x41][..], &[7; 20]].concat());
    for (to, amount, fee) in [(vec![], 0, 10), (known.to_vec(), 50, 10), (new, 50, 1_000)] {
        let (accounts, dp, nullifiers) = enabled_stores();
        dp.put_long(b"SHIELDED_TRANSACTION_FEE", 10);
        dp.put_long(b"SHIELDED_TRANSACTION_CREATE_ACCOUNT_FEE", 1_000);
        dp.put_long(b"TOTAL_SHIELDED_POOL_VALUE", 5_000);
        dp.save_latest_block_header_timestamp(77);
        put_zen(&accounts, &known, 3);
        let created = !to.is_empty() && accounts.get(&at(&to)).unwrap().is_none();
        let c = ShieldedTransferContract {
            spend_description: vec![minimal_spend(1)],
            receive_description: vec![minimal_receive(2)],
            transparent_to_address: to.clone(),
            to_amount: amount,
            ..Default::default()
        };
        let result = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &c).unwrap();
        assert_eq!((result.fee, result.ret.shielded_transaction_fee), (0, fee));
        assert_eq!(result.created_recipient, created);
        assert_eq!(zen(&accounts, &tron_types::blackhole_address()), fee);
        assert_eq!(dp.get_long(b"TOTAL_SHIELDED_POOL_VALUE"), Some(5_000 - amount - fee));
        if created {
            assert_eq!(accounts.get(&at(&to)).unwrap().unwrap().create_time, 77);
        }
        // The same fee is weighed by the checks: a sender of no more than it is refused.
        let sender = [&[0x41][..], &[6; 20]].concat();
        put_zen(&accounts, &sender, 5_000);
        let recipient = if created { [&[0x41][..], &[8; 20]].concat() } else { to };
        for (from_amount, words) in [
            (fee, "Validate ShieldedTransferContract error, fromAmount should be great than fee"),
            (fee + 1, "librustzcashSaplingCheckOutput error"),
        ] {
            let c = ShieldedTransferContract {
                transparent_from_address: sender.clone(),
                from_amount,
                spend_description: Vec::new(),
                transparent_to_address: recipient.clone(),
                ..c.clone()
            };
            let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &c, Some(&[0; 32])).unwrap_err();
            assert_eq!(err.to_string(), words);
        }
    }
}

/// What does not fit java's checks is refused in its words.
#[test]
fn what_java_refuses_is_refused_in_its_words() {
    let (accounts, dp, nullifiers) = enabled_stores();
    let base = ShieldedTransferContract {
        spend_description: vec![minimal_spend(1)],
        receive_description: vec![minimal_receive(2)],
        ..Default::default()
    };
    let spend = |change: fn(&mut SpendDescription)| {
        let mut c = base.clone();
        change(&mut c.spend_description[0]);
        c
    };
    let foreign = vec![0xa0; 21];
    let receive = |change: fn(&mut ReceiveDescription)| {
        let from = [&[0x41][..], &[9; 20]].concat();
        put_zen(&accounts, &from, 100);
        let mut c = ShieldedTransferContract { transparent_from_address: from, from_amount: 5, ..base.clone() };
        c.spend_description.clear();
        change(&mut c.receive_description[0]);
        c
    };
    for (contract, words) in [
        (spend(|s| s.value_commitment = vec![1; 31]), "param length must be 32"),
        (spend(|s| s.anchor.clear()), "param length must be 32"),
        (spend(|s| s.zkproof.clear()), "param length must be 192"),
        (spend(|s| s.spend_authority_signature = vec![1; 65]), "param length must be 64"),
        (spend(|_| ()), "librustzcashSaplingCheckSpend error"),
        (receive(|r| r.c_out.clear()), "Cout or CEnc size error"),
        (receive(|r| r.epk.clear()), "param length must be 32"),
        (
            ShieldedTransferContract { transparent_to_address: foreign.clone(), to_amount: 1, ..base.clone() },
            "Invalid transparent_to_address",
        ),
        (
            ShieldedTransferContract { transparent_from_address: foreign, from_amount: 1, spend_description: vec![], ..base.clone() },
            "Invalid transparent_from_address",
        ),
    ] {
        let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &contract, Some(&[0; 32])).unwrap_err();
        assert_eq!(err.to_string(), words);
    }
    let err = validate_shielded_transfer(&accounts, &dp, &nullifiers, None, &base, None).unwrap_err();
    assert_eq!(err.to_string(), "Type of the Any message does not match the given class.");
    dp.put_long(b"SHIELDED_TRANSACTION_FEE", 10);
    let err = execute_shielded_transfer(&accounts, &dp, &nullifiers, None, &base).unwrap_err();
    assert_eq!(err.to_string(), "total shielded pool value can not below 0, actual: -10");
}
