//! What a refused transaction is told, case by case: java-tron's words, letter
//! by letter, which wallets and scripts read.

use std::sync::Arc;

use tron_actuator::{account, transfer, vote_witness, witness, ActuatorError};
use tron_chainbase::{
    AccountIdIndexStore, AccountIndexStore, AccountStore, DelegationStore, DynamicPropertiesStore,
    KvBackend, MemBackend, WitnessStore,
};
use tron_crypto::address::Address;
use tron_proto::permission::PermissionType;
use tron_proto::{
    vote_witness_contract, Account, AccountCreateContract, AccountPermissionUpdateContract,
    AccountType, AccountUpdateContract, Key, Permission, SetAccountIdContract, TransferContract,
    UpdateBrokerageContract, VoteWitnessContract, Witness, WithdrawBalanceContract,
    WitnessCreateContract, WitnessUpdateContract,
};

const NOW: i64 = 1_700_000_000_000;
/// Has an account with one TRX, and is no witness.
const ALICE: [u8; 21] = [0x41; 21];
/// A witness with an account.
const WITNESS: [u8; 21] = with_last(0x01);
/// A contract.
const CONTRACT: [u8; 21] = with_last(0x02);
/// Has no account.
const NOBODY: [u8; 21] = with_last(0x03);

const fn with_last(byte: u8) -> [u8; 21] {
    let mut address = [0x41; 21];
    address[20] = byte;
    address
}

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn accounts() -> AccountStore {
    let accounts = AccountStore::new(mem());
    for (address, kind) in [
        (ALICE, AccountType::Normal),
        (WITNESS, AccountType::Normal),
        (CONTRACT, AccountType::Contract),
    ] {
        let account = Account {
            address: address.to_vec(),
            balance: 1_000_000,
            r#type: kind as i32,
            is_witness: address == WITNESS,
            ..Default::default()
        };
        accounts.put(&Address::from_raw(address), &account).unwrap();
    }
    accounts
}

fn change(accounts: &AccountStore, address: [u8; 21], f: impl FnOnce(&mut Account)) {
    let address = Address::from_raw(address);
    let mut account = accounts.get(&address).unwrap().unwrap();
    f(&mut account);
    accounts.put(&address, &account).unwrap();
}

type Case<'a> = (Result<(), ActuatorError>, &'a str);

/// `{A}`, `{N}` and the like in a text stand for the addresses above.
fn told(contract: &str, cases: Vec<Case<'_>>) {
    for (result, text) in cases {
        let mut text = text.to_string();
        for (name, address) in [("{A}", ALICE), ("{W}", WITNESS), ("{C}", CONTRACT), ("{N}", NOBODY)] {
            text = text.replace(name, &hex::encode(address));
        }
        assert_eq!(result.map_err(|e| e.to_string()), Err(text), "{contract}");
    }
}

#[test]
fn accounts_transfers_witnesses_and_votes() {
    let store = accounts();
    let dp = DynamicPropertiesStore::new(mem());
    dp.save_latest_block_header_timestamp(NOW);
    let names = AccountIndexStore::new(mem());
    let ids = AccountIdIndexStore::new(mem());
    let witnesses = WitnessStore::new(mem());
    let row = Witness { address: WITNESS.to_vec(), ..Default::default() };
    witnesses.put(&Address::from_raw(WITNESS), &row).unwrap();

    let create = |owner: &[u8], address: &[u8], fee: i64| {
        dp.put_long(b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT", fee);
        let c = AccountCreateContract {
            owner_address: owner.to_vec(),
            account_address: address.to_vec(),
            ..Default::default()
        };
        let result = account::validate_create_account(&store, &dp, &c);
        dp.put_long(b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT", 0);
        result
    };
    told("AccountCreateContract", vec![
        (create(b"", &NOBODY, 0), "Invalid ownerAddress"),
        (create(&NOBODY, &NOBODY, 0), "Account[{N}] not exists"),
        (create(&ALICE, &NOBODY, 1_000_001), "Validate CreateAccountActuator error, insufficient fee."),
        (create(&ALICE, b"", 0), "Invalid account address"),
        (create(&ALICE, &WITNESS, 0), "Account has existed"),
    ]);

    let rename = |owner: &[u8], name: &[u8]| {
        let c = AccountUpdateContract { owner_address: owner.to_vec(), account_name: name.to_vec() };
        account::validate_update_account(&store, &names, &dp, &c)
    };
    names.put(b"taken", &Address::from_raw(CONTRACT)).unwrap();
    change(&store, WITNESS, |a| a.account_name = b"mine".to_vec());
    told("AccountUpdateContract", vec![
        (rename(&ALICE, &[b'a'; 201]), "Invalid accountName"),
        (rename(b"", b"a"), "Invalid ownerAddress"),
        (rename(&NOBODY, b"a"), "Account does not exist"),
        (rename(&WITNESS, b"a"), "This account name is already existed"),
        (rename(&ALICE, b"taken"), "This name is existed"),
    ]);

    let set_id = |owner: &[u8], id: &[u8]| {
        let c = SetAccountIdContract { owner_address: owner.to_vec(), account_id: id.to_vec() };
        account::validate_set_account_id(&store, &ids, &c)
    };
    ids.put(b"takentaken", &Address::from_raw(CONTRACT)).unwrap();
    change(&store, WITNESS, |a| a.account_id = b"mineminemine".to_vec());
    told("SetAccountIdContract", vec![
        (set_id(&ALICE, b"short"), "Invalid accountId"),
        (set_id(b"", b"longenough"), "Invalid ownerAddress"),
        (set_id(&NOBODY, b"longenough"), "Account has not existed"),
        (set_id(&WITNESS, b"longenough"), "This account id already set"),
        (set_id(&ALICE, b"takentaken"), "This id has existed"),
    ]);

    let send = |owner: &[u8], to: &[u8], amount: i64| {
        let c = TransferContract { owner_address: owner.to_vec(), to_address: to.to_vec(), amount };
        transfer::validate_transfer(&store, None, &dp, &c)
    };
    dp.put_long(b"FORBID_TRANSFER_TO_CONTRACT", 1);
    told("TransferContract", vec![
        (send(b"", &WITNESS, 1), "Invalid ownerAddress!"),
        (send(&ALICE, b"", 1), "Invalid toAddress!"),
        (send(&ALICE, &ALICE, 1), "Cannot transfer TRX to yourself."),
        (send(&NOBODY, &ALICE, 1), "Validate TransferContract error, no OwnerAccount."),
        (send(&ALICE, &WITNESS, 0), "Amount must be greater than 0."),
        (send(&ALICE, &CONTRACT, 1), "Cannot transfer TRX to a smartContract."),
        (send(&ALICE, &WITNESS, 1_000_001), "Validate TransferContract error, balance is not sufficient."),
    ]);
    change(&store, WITNESS, |a| a.balance = i64::MAX);
    told("TransferContract", vec![(send(&ALICE, &WITNESS, 1), "long overflow")]);

    let apply = |owner: &[u8], url: &[u8]| {
        let c = WitnessCreateContract { owner_address: owner.to_vec(), url: url.to_vec() };
        witness::validate_witness_create(&store, &witnesses, &dp, &c)
    };
    told("WitnessCreateContract", vec![
        (apply(b"", b"u"), "Invalid address"),
        (apply(&ALICE, b""), "Invalid url"),
        (apply(&NOBODY, b"u"), "account[{N}] not exists"),
        (apply(&WITNESS, b"u"), "Witness[{W}] has existed"),
        (apply(&ALICE, b"u"), "balance < AccountUpgradeCost"),
    ]);

    let update = |owner: &[u8], url: &[u8]| {
        let c = WitnessUpdateContract { owner_address: owner.to_vec(), update_url: url.to_vec() };
        witness::validate_witness_update(&store, &witnesses, &c)
    };
    told("WitnessUpdateContract", vec![
        (update(b"", b"u"), "Invalid address"),
        (update(&NOBODY, b"u"), "account does not exist"),
        (update(&ALICE, b""), "Invalid url"),
        (update(&ALICE, b"u"), "Witness does not exist"),
    ]);

    let brokerage = |owner: &[u8], brokerage: i32, allowed: i64| {
        dp.save_allow_change_delegation(allowed);
        let c = UpdateBrokerageContract { owner_address: owner.to_vec(), brokerage };
        let result = witness::validate_update_brokerage(&store, &witnesses, &dp, &c);
        dp.save_allow_change_delegation(0);
        result
    };
    witnesses.put(&Address::from_raw(NOBODY), &row).unwrap();
    told("UpdateBrokerageContract", vec![
        (brokerage(&WITNESS, 1, 0), "contract type error, unexpected type [UpdateBrokerageContract]"),
        (brokerage(b"", 1, 1), "Invalid ownerAddress"),
        (brokerage(&WITNESS, 101, 1), "Invalid brokerage"),
        (brokerage(&ALICE, 1, 1), "Not existed witness:{A}"),
        (brokerage(&NOBODY, 1, 1), "Account does not exist"),
    ]);

    let delegation = DelegationStore::new(mem());
    let withdraw = |owner: &[u8]| {
        let c = WithdrawBalanceContract { owner_address: owner.to_vec() };
        witness::validate_withdraw_balance(&store, &dp, &delegation, None, &c)
    };
    let guard = tron_types::genesis_witnesses()[0].address;
    let account = Account { address: guard.to_vec(), ..Default::default() };
    store.put(&Address::from_raw(guard), &account).unwrap();
    let guard_text = format!(
        "Account[{}] is a guard representative and is not allowed to withdraw Balance",
        hex::encode(guard)
    );
    change(&store, WITNESS, |a| a.latest_withdraw_time = NOW - 1);
    told("WithdrawBalanceContract", vec![
        (withdraw(b""), "Invalid address"),
        (withdraw(&NOBODY), "Account[{N}] not exists"),
        (withdraw(&guard), &guard_text),
        (withdraw(&WITNESS), "The last withdraw time is 1699999999999, less than 24 hours"),
        (withdraw(&ALICE), "witnessAccount does not have any reward"),
    ]);

    let vote = |owner: &[u8], votes: &[([u8; 21], i64)]| {
        let c = VoteWitnessContract {
            owner_address: owner.to_vec(),
            votes: votes
                .iter()
                .map(|(address, count)| vote_witness_contract::Vote {
                    vote_address: address.to_vec(),
                    vote_count: *count,
                })
                .collect(),
            support: true,
        };
        vote_witness::validate_vote_witness(&store, &witnesses, &dp, &c)
    };
    told("VoteWitnessContract", vec![
        (vote(b"", &[]), "Invalid address"),
        (vote(&ALICE, &[]), "VoteNumber must more than 0"),
        (vote(&ALICE, &[(WITNESS, 1); 31]), "VoteNumber more than maxVoteNumber 30"),
        (vote(&ALICE, &[([0; 21], 1)]), "Invalid vote address!"),
        (vote(&ALICE, &[(WITNESS, 0)]), "vote count must be greater than 0"),
        (vote(&ALICE, &[(NOBODY, 1)]), "Account[{N}] not exists"),
        (vote(&ALICE, &[(CONTRACT, 1)]), "Witness[{C}] not exists"),
        (vote(&ALICE, &[(WITNESS, i64::MAX); 2]), "long overflow"),
        (vote(&NOBODY, &[(WITNESS, 1)]), "Account[{N}] not exists"),
        (
            vote(&ALICE, &[(WITNESS, 1)]),
            "The total number of votes[1000000] is greater than the tronPower[0]",
        ),
    ]);

    permissions(&store, &dp);
}

fn permissions(store: &AccountStore, dp: &DynamicPropertiesStore) {
    let key = |byte: u8, weight: i64| Key { address: with_last(byte).to_vec(), weight };
    let permission = |kind: PermissionType, id: i32| Permission {
        r#type: kind as i32,
        id,
        threshold: 1,
        keys: vec![key(1, 1)],
        operations: if kind == PermissionType::Active { vec![0; 32] } else { Vec::new() },
        ..Default::default()
    };
    let valid = AccountPermissionUpdateContract {
        owner_address: ALICE.to_vec(),
        owner: Some(permission(PermissionType::Owner, 0)),
        witness: None,
        actives: vec![permission(PermissionType::Active, 2)],
    };
    let update = |f: &dyn Fn(&mut AccountPermissionUpdateContract)| {
        let mut c = valid.clone();
        f(&mut c);
        account::validate_account_permission_update(store, dp, &c)
    };
    let owner = |f: &dyn Fn(&mut Permission)| update(&|c| f(c.owner.as_mut().unwrap()));
    let active = |f: &dyn Fn(&mut Permission)| update(&|c| f(&mut c.actives[0]));
    let witness = || Some(permission(PermissionType::Witness, 1));
    told("AccountPermissionUpdateContract", vec![(
        update(&|_| ()),
        "multi sign is not allowed, need to be opened by the committee",
    )]);
    dp.put_long(b"ALLOW_MULTI_SIGN", 1);
    dp.put_long(b"TOTAL_SIGN_NUM", 5);
    dp.put_bytes(b"AVAILABLE_CONTRACT_TYPE", &[1; 32]);
    assert_eq!(update(&|_| ()), Ok(()));
    told("AccountPermissionUpdateContract", vec![
        (update(&|c| c.owner_address = vec![]), "invalidate ownerAddress"),
        (update(&|c| c.owner_address = NOBODY.to_vec()), "ownerAddress account does not exist"),
        (update(&|c| c.owner = None), "owner permission is missed"),
        (update(&|c| c.owner_address = WITNESS.to_vec()), "witness permission is missed"),
        (update(&|c| c.witness = witness()), "account isn't witness can't set witness permission"),
        (update(&|c| c.actives.clear()), "active permission is missed"),
        (update(&|c| c.actives = vec![c.actives[0].clone(); 9]), "active permission is too many"),
        (owner(&|p| p.r#type = 2), "owner permission type is error"),
        (
            update(&|c| {
                c.owner_address = WITNESS.to_vec();
                c.witness = c.owner.clone();
            }),
            "witness permission type is error",
        ),
        (active(&|p| p.r#type = 0), "active permission type is error"),
        (
            owner(&|p| p.keys = (1..=6).map(|i| key(i, 1)).collect()),
            "number of keys in permission should not be greater than 5",
        ),
        (owner(&|p| p.keys.clear()), "key's count should be greater than 0"),
        (
            update(&|c| {
                c.owner_address = WITNESS.to_vec();
                c.witness = witness();
                c.witness.as_mut().unwrap().keys.push(key(2, 1));
            }),
            "Witness permission's key count should be 1",
        ),
        (owner(&|p| p.threshold = 0), "permission's threshold should be greater than 0"),
        (owner(&|p| p.permission_name = "n".repeat(33)), "permission's name is too long"),
        (owner(&|p| p.parent_id = 1), "permission's parent should be owner"),
        (
            active(&|p| p.keys = vec![key(1, 0), key(1, 1)]),
            "address should be distinct in permission Active",
        ),
        (owner(&|p| p.keys[0].address = vec![1]), "key is not a validate address"),
        (owner(&|p| p.keys[0].weight = 0), "key's weight should be greater than 0"),
        (owner(&|p| p.keys = vec![key(1, i64::MAX), key(2, 1)]), "long overflow"),
        (
            owner(&|p| p.threshold = 2),
            "sum of all key's weight should not be less than threshold in permission Owner",
        ),
        (owner(&|p| p.operations = vec![0; 32]), "Owner permission needn't operations"),
        (active(&|p| p.operations = vec![0; 31]), "operations size must 32"),
        (active(&|p| p.operations[1] = 0b1100), "10 isn't a validate ContractType"),
    ]);
    dp.put_long(b"UPDATE_ACCOUNT_PERMISSION_FEE", 1_000_001);
    told("AccountPermissionUpdateContract", vec![(
        update(&|_| ()),
        "{A} insufficient balance, balance: 1000000, amount: 1000001",
    )]);
}

#[test]
fn freezes_and_delegations() {
    use tron_actuator::{delegate, freeze, freeze_v2};
    use tron_chainbase::DelegatedResourceStore;
    use tron_proto::account::{AccountResource, FreezeV2, Frozen, UnFreezeV2};
    use tron_proto::{
        CancelAllUnfreezeV2Contract, DelegateResourceContract, DelegatedResource,
        FreezeBalanceContract, FreezeBalanceV2Contract, UnDelegateResourceContract,
        UnfreezeBalanceContract, UnfreezeBalanceV2Contract, WithdrawExpireUnfreezeContract,
    };
    const TRX: i64 = 1_000_000;

    let store = accounts();
    let dp = DynamicPropertiesStore::new(mem());
    dp.save_latest_block_header_timestamp(NOW);
    let resources = DelegatedResourceStore::new(mem());

    // The first kind.
    let freeze_for = |days: i64, owner: &[u8], amount: i64, resource: i32, receiver: &[u8]| {
        let c = FreezeBalanceContract {
            owner_address: owner.to_vec(),
            frozen_balance: amount,
            frozen_duration: days,
            resource,
            receiver_address: receiver.to_vec(),
        };
        freeze::validate_freeze_balance(&store, &dp, &c)
    };
    let freeze = |owner: &[u8], amount: i64, resource: i32, receiver: &[u8]| {
        freeze_for(3, owner, amount, resource, receiver)
    };
    // Frozen twice: accounts of the first months have it.
    let twice = with_last(0x04);
    let account = Account { address: twice.to_vec(), frozen: vec![Frozen::default(); 2], ..Default::default() };
    store.put(&Address::from_raw(twice), &account).unwrap();
    let wrong_days = "frozenDuration must be less than 3 days and more than 3 days";
    let unfreeze = |owner: &[u8], resource: i32, receiver: &[u8]| {
        let c = UnfreezeBalanceContract {
            owner_address: owner.to_vec(),
            resource,
            receiver_address: receiver.to_vec(),
        };
        freeze::validate_unfreeze_balance(&store, &dp, &resources, &c)
    };
    dp.put_long(b"ALLOW_DELEGATE_RESOURCE", 1);
    dp.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    told("FreezeBalanceContract", vec![
        (freeze(b"", TRX, 0, b""), "Invalid address"),
        (freeze(&NOBODY, 0, 0, b""), "Account[{N}] not exists"),
        (freeze(&ALICE, 0, 0, b""), "frozenBalance must be positive"),
        (freeze(&ALICE, TRX - 1, 0, b""), "frozenBalance must be greater than or equal to 1 TRX"),
        (freeze(&ALICE, TRX + 1, 0, b""), "frozenBalance must be less than or equal to accountBalance"),
        (freeze(&twice, TRX - 1, 0, b""), "frozenBalance must be greater than or equal to 1 TRX"),
        (freeze(&twice, TRX, 0, b""), "frozenCount must be 0 or 1"),
        (freeze_for(2, &ALICE, TRX + 1, 0, b""), "frozenBalance must be less than or equal to accountBalance"),
        (freeze_for(2, &ALICE, TRX, 2, b""), wrong_days),
        (freeze_for(4, &ALICE, TRX, 0, b""), wrong_days),
        (freeze(&ALICE, TRX, 2, b""), "ResourceCode error, valid ResourceCode[BANDWIDTH、ENERGY]"),
        (freeze(&ALICE, TRX, 0, &ALICE), "receiverAddress must not be the same as ownerAddress"),
        (freeze(&ALICE, TRX, 0, b"x"), "Invalid receiverAddress"),
        (freeze(&ALICE, TRX, 0, &NOBODY), "Account[{N}] not exists"),
        (freeze(&ALICE, TRX, 0, &CONTRACT), "Do not allow delegate resources to contract addresses"),
    ]);
    assert_eq!(freeze(&ALICE, TRX, 0, &WITNESS), Ok(()));
    told("UnfreezeBalanceContract", vec![
        (unfreeze(b"", 0, b""), "Invalid address"),
        (unfreeze(&NOBODY, 0, b""), "Account[{N}] does not exist"),
        (unfreeze(&ALICE, 0, &ALICE), "receiverAddress must not be the same as ownerAddress"),
        (unfreeze(&ALICE, 0, b"x"), "Invalid receiverAddress"),
        (unfreeze(&ALICE, 0, &WITNESS), "delegated Resource does not exist"),
        (unfreeze(&ALICE, 0, b""), "no frozenBalance(BANDWIDTH)"),
        (unfreeze(&ALICE, 1, b""), "no frozenBalance(Energy)"),
        (unfreeze(&ALICE, 2, b""), "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy]"),
    ]);
    let key = DelegatedResourceStore::v1_key(&Address::from_raw(ALICE), &Address::from_raw(WITNESS));
    let lent = |row: DelegatedResource| resources.put_raw(&key, &row).unwrap();
    lent(DelegatedResource::default());
    told("UnfreezeBalanceContract", vec![
        (unfreeze(&ALICE, 0, &WITNESS), "no delegatedFrozenBalance(BANDWIDTH)"),
        (unfreeze(&ALICE, 1, &WITNESS), "no delegateFrozenBalance(Energy)"),
        (unfreeze(&ALICE, 2, &WITNESS), "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy]"),
    ]);
    let later = NOW + 1;
    lent(DelegatedResource {
        frozen_balance_for_bandwidth: 5,
        frozen_balance_for_energy: 6,
        expire_time_for_bandwidth: later,
        expire_time_for_energy: later,
        ..Default::default()
    });
    let frozen = Frozen { frozen_balance: TRX, expire_time: later };
    change(&store, ALICE, |a| {
        a.frozen = vec![frozen.clone()];
        a.tron_power = Some(frozen.clone());
        a.account_resource = Some(AccountResource {
            frozen_balance_for_energy: Some(frozen.clone()),
            ..Default::default()
        });
    });
    told("UnfreezeBalanceContract", vec![
        (
            unfreeze(&ALICE, 0, &WITNESS),
            "AcquiredDelegatedFrozenBalanceForBandwidth[0] < delegatedBandwidth[5]",
        ),
        (
            unfreeze(&ALICE, 1, &WITNESS),
            "AcquiredDelegatedFrozenBalanceForEnergy[0] < delegatedEnergy[6]",
        ),
        (unfreeze(&ALICE, 0, b""), "It's not time to unfreeze(BANDWIDTH)."),
        (unfreeze(&ALICE, 1, b""), "It's not time to unfreeze(Energy)."),
    ]);
    dp.put_long(b"ALLOW_TVM_SOLIDITY_059", 1);
    dp.put_long(b"ALLOW_NEW_RESOURCE_MODEL", 1);
    told("UnfreezeBalanceContract", vec![
        (unfreeze(&ALICE, 0, &WITNESS), "It's not time to unfreeze."),
        (unfreeze(&ALICE, 1, &WITNESS), "It's not time to unfreeze."),
        (unfreeze(&ALICE, 2, b""), "It's not time to unfreeze(TronPower)."),
        (unfreeze(&WITNESS, 2, b""), "no frozenBalance(TronPower)"),
        (unfreeze(&ALICE, 3, b""), "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy、TRON_POWER]"),
    ]);
    told("FreezeBalanceContract", vec![
        (freeze(&ALICE, TRX, 2, &WITNESS), "TRON_POWER is not allowed to delegate to other accounts."),
        (
            freeze(&ALICE, TRX, 3, b""),
            "ResourceCode error, valid ResourceCode[BANDWIDTH、ENERGY、TRON_POWER]",
        ),
    ]);

    // The second kind.
    let freeze_v2 = |owner: &[u8], amount: i64, resource: i32| {
        let c = FreezeBalanceV2Contract {
            owner_address: owner.to_vec(),
            frozen_balance: amount,
            resource,
        };
        freeze_v2::validate_freeze_balance_v2(&store, &dp, &c)
    };
    let unfreeze_v2 = |owner: &[u8], amount: i64, resource: i32| {
        let c = UnfreezeBalanceV2Contract {
            owner_address: owner.to_vec(),
            unfreeze_balance: amount,
            resource,
        };
        freeze_v2::validate_unfreeze_balance_v2(&store, &dp, &c)
    };
    let withdraw = |owner: &[u8]| {
        let c = WithdrawExpireUnfreezeContract { owner_address: owner.to_vec() };
        freeze_v2::validate_withdraw_expire_unfreeze(&store, &dp, &c)
    };
    let cancel = |owner: &[u8]| {
        let c = CancelAllUnfreezeV2Contract { owner_address: owner.to_vec() };
        freeze_v2::validate_cancel_all_unfreeze_v2(&store, &dp, &c)
    };
    let delegate = |owner: &[u8], amount: i64, resource: i32, receiver: &[u8], lock_period: i64| {
        let c = DelegateResourceContract {
            owner_address: owner.to_vec(),
            resource,
            balance: amount,
            receiver_address: receiver.to_vec(),
            lock: true,
            lock_period,
        };
        delegate::validate_delegate_resource(&store, &resources, &dp, &c)
    };
    let undelegate = |owner: &[u8], amount: i64, resource: i32, receiver: &[u8]| {
        let c = UnDelegateResourceContract {
            owner_address: owner.to_vec(),
            resource,
            balance: amount,
            receiver_address: receiver.to_vec(),
        };
        delegate::validate_undelegate_resource(&store, &resources, &dp, &c)
    };
    told("before Stake 2.0", vec![
        (freeze_v2(&ALICE, TRX, 0), "Not support FreezeV2 transaction, need to be opened by the committee"),
        (unfreeze_v2(&ALICE, TRX, 0), "Not support UnfreezeV2 transaction, need to be opened by the committee"),
        (withdraw(&ALICE), "Not support WithdrawExpireUnfreeze transaction, need to be opened by the committee"),
        (cancel(&ALICE), "Not support CancelAllUnfreezeV2 transaction, need to be opened by the committee"),
        (
            delegate(&ALICE, TRX, 0, &WITNESS, 0),
            "Not support Delegate resource transaction, need to be opened by the committee",
        ),
        (
            undelegate(&ALICE, TRX, 0, &WITNESS),
            "Not support unDelegate resource transaction, need to be opened by the committee",
        ),
    ]);
    dp.put_long(b"ALLOW_DELEGATE_RESOURCE", 0);
    told("without delegation", vec![
        (delegate(&ALICE, TRX, 0, &WITNESS, 0), "No support for resource delegate"),
        (undelegate(&ALICE, TRX, 0, &WITNESS), "No support for resource delegate"),
    ]);
    dp.put_long(b"ALLOW_DELEGATE_RESOURCE", 1);
    dp.put_long(b"ALLOW_NEW_RESOURCE_MODEL", 0);
    dp.put_long(b"ALLOW_CANCEL_ALL_UNFREEZE_V2", 1);
    dp.put_long(b"UNFREEZE_DELAY_DAYS", 14);
    dp.put_long(b"MAX_DELEGATE_LOCK_PERIOD", 100_000);
    change(&store, WITNESS, |a| {
        a.frozen_v2 = vec![FreezeV2 { r#type: 0, amount: 5 * TRX }];
        a.unfrozen_v2 = vec![
            UnFreezeV2 { r#type: 0, unfreeze_amount: 1, unfreeze_expire_time: later };
            32
        ];
    });
    told("FreezeBalanceContract", vec![
        (freeze(&ALICE, TRX, 0, b""), "freeze v2 is open, old freeze is closed"),
    ]);
    told("FreezeBalanceV2Contract", vec![
        (freeze_v2(b"", TRX, 0), "Invalid address"),
        (freeze_v2(&NOBODY, 0, 0), "Account[{N}] not exists"),
        (freeze_v2(&ALICE, 0, 0), "frozenBalance must be positive"),
        (freeze_v2(&ALICE, 1, 0), "frozenBalance must be greater than or equal to 1 TRX"),
        (freeze_v2(&ALICE, TRX + 1, 3), "frozenBalance must be less than or equal to accountBalance"),
        (freeze_v2(&ALICE, TRX, 2), "ResourceCode error, valid ResourceCode[BANDWIDTH、ENERGY]"),
    ]);
    told("UnfreezeBalanceV2Contract", vec![
        (unfreeze_v2(b"", TRX, 0), "Invalid address"),
        (unfreeze_v2(&NOBODY, TRX, 3), "Account[{N}] does not exist"),
        (unfreeze_v2(&ALICE, TRX, 0), "no frozenBalance(BANDWIDTH)"),
        (unfreeze_v2(&ALICE, TRX, 1), "no frozenBalance(Energy)"),
        (unfreeze_v2(&ALICE, TRX, 2), "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy]"),
        (unfreeze_v2(&WITNESS, 0, 0), "Invalid unfreeze_balance, [0] is error"),
        (unfreeze_v2(&WITNESS, 1, 0), "Invalid unfreeze operation, unfreezing times is over limit"),
    ]);
    told("WithdrawExpireUnfreezeContract", vec![
        (withdraw(b""), "Invalid address"),
        (withdraw(&NOBODY), "Account[{N}] not exists"),
        (withdraw(&WITNESS), "no unFreeze balance to withdraw "),
    ]);
    told("CancelAllUnfreezeV2Contract", vec![
        (cancel(b""), "Invalid address"),
        (cancel(&NOBODY), "Account[{N}] not exists"),
        (cancel(&ALICE), "No unfreezeV2 list to cancel"),
    ]);

    let locked = DelegatedResource {
        frozen_balance_for_bandwidth: 7,
        expire_time_for_bandwidth: NOW + 9_000,
        ..Default::default()
    };
    let pair = (Address::from_raw(WITNESS), Address::from_raw(ALICE));
    resources.put_raw(&DelegatedResourceStore::v2_locked_key(&pair.0, &pair.1), &locked).unwrap();
    told("DelegateResourceContract", vec![
        (delegate(b"", TRX, 0, &ALICE, 0), "Invalid address"),
        (delegate(&NOBODY, 0, 0, &ALICE, 0), "Account[{N}] not exists"),
        (delegate(&WITNESS, 1, 2, &ALICE, 0), "delegateBalance must be greater than or equal to 1 TRX"),
        (
            delegate(&WITNESS, 6 * TRX, 0, b"", 0),
            "delegateBalance must be less than or equal to available FreezeBandwidthV2 balance",
        ),
        (
            delegate(&WITNESS, TRX, 1, b"", 0),
            "delegateBalance must be less than or equal to available FreezeEnergyV2 balance",
        ),
        (delegate(&WITNESS, TRX, 2, b"", 0), "ResourceCode error, valid ResourceCode[BANDWIDTH、ENERGY]"),
        (delegate(&WITNESS, TRX, 0, b"", 0), "Invalid receiverAddress"),
        (delegate(&WITNESS, TRX, 0, &WITNESS, 0), "receiverAddress must not be the same as ownerAddress"),
        (delegate(&WITNESS, TRX, 0, &NOBODY, 0), "Account[{N}] not exists"),
        (
            delegate(&WITNESS, TRX, 0, &CONTRACT, 100_001),
            "The lock period of delegate resource cannot be less than 0 and cannot exceed 100000!",
        ),
        (
            delegate(&WITNESS, TRX, 0, &ALICE, 2),
            "The lock period for BANDWIDTH this time cannot be less than the remaining time[9000ms] \
             of the last lock period for BANDWIDTH!",
        ),
        (delegate(&WITNESS, TRX, 0, &CONTRACT, 1), "Do not allow delegate resources to contract addresses"),
    ]);
    told("UnDelegateResourceContract", vec![
        (undelegate(b"", 1, 0, &ALICE), "Invalid address"),
        (undelegate(&NOBODY, 1, 0, b""), "Account[{N}] does not exist"),
        (undelegate(&WITNESS, 1, 0, b""), "Invalid receiverAddress"),
        (undelegate(&WITNESS, 1, 0, &WITNESS), "receiverAddress must not be the same as ownerAddress"),
        (undelegate(&WITNESS, 0, 0, &CONTRACT), "delegated Resource does not exist"),
        (undelegate(&WITNESS, 0, 2, &ALICE), "unDelegateBalance must be more than 0 TRX"),
        (undelegate(&WITNESS, 1, 2, &ALICE), "ResourceCode error.valid ResourceCode[BANDWIDTH、Energy]"),
        (
            undelegate(&WITNESS, 7, 0, &ALICE),
            "insufficient delegatedFrozenBalance(BANDWIDTH), request=7, unlock_balance=0",
        ),
        (
            undelegate(&WITNESS, 7, 1, &ALICE),
            "insufficient delegateFrozenBalance(Energy), request=7, unlock_balance=0",
        ),
    ]);
}

#[test]
fn tokens() {
    use tron_actuator::asset;
    use tron_chainbase::fork::VERSION_4_8_1;
    use tron_chainbase::{AssetIssueStore, AssetIssueV2Store};
    use tron_proto::account::Frozen;
    use tron_proto::asset_issue_contract::FrozenSupply;
    use tron_proto::{
        AssetIssueContract, ParticipateAssetIssueContract, TransferAssetContract,
        UnfreezeAssetContract, UpdateAssetContract,
    };

    let store = accounts();
    let dp = DynamicPropertiesStore::new(mem());
    dp.save_latest_block_header_timestamp(NOW);
    dp.save_allow_same_token_name(1);
    dp.put_long(b"FORBID_TRANSFER_TO_CONTRACT", 1);
    let by_name = AssetIssueStore::new(mem());
    let by_id = AssetIssueV2Store::new(mem());

    // WITNESS made the token 1000001 and has 10 of it, ALICE has 3.
    let token = AssetIssueContract {
        id: "1000001".into(),
        owner_address: WITNESS.to_vec(),
        name: b"Token".to_vec(),
        total_supply: 100,
        trx_num: 10,
        num: 1,
        start_time: NOW - 1,
        end_time: NOW + 1,
        url: b"u".to_vec(),
        ..Default::default()
    };
    by_id.put(1_000_001, &token).unwrap();
    change(&store, WITNESS, |a| {
        a.asset_issued_name = b"Token".to_vec();
        a.asset_issued_id = b"1000001".to_vec();
        a.asset_v2.insert("1000001".into(), 10);
        a.frozen_supply = vec![Frozen { frozen_balance: 1, expire_time: NOW + 1 }];
    });
    change(&store, ALICE, |a| {
        a.asset_v2.insert("1000001".into(), 3);
    });

    let send = |owner: &[u8], to: &[u8], name: &[u8], amount: i64| {
        let c = TransferAssetContract {
            asset_name: name.to_vec(),
            owner_address: owner.to_vec(),
            to_address: to.to_vec(),
            amount,
        };
        asset::validate_transfer_asset(&store, &dp, &c)
    };
    let id = b"1000001";
    told("TransferAssetContract", vec![
        (send(b"", &WITNESS, id, 1), "Invalid ownerAddress"),
        (send(&ALICE, b"", id, 1), "Invalid toAddress"),
        (send(&ALICE, &ALICE, id, 0), "Amount must be greater than 0."),
        (send(&ALICE, &ALICE, id, 1), "Cannot transfer asset to yourself."),
        (send(&NOBODY, &ALICE, b"", 1), "No owner account!"),
        (send(&ALICE, &WITNESS, b"", 1), "No asset!"),
        (send(&CONTRACT, &WITNESS, id, 1), "assetBalance must be greater than 0."),
        (send(&ALICE, &WITNESS, id, 4), "assetBalance is not sufficient."),
        (send(&ALICE, &CONTRACT, id, 1), "Cannot transfer asset to smartContract."),
    ]);
    dp.put_long(b"CREATE_NEW_ACCOUNT_FEE_IN_SYSTEM_CONTRACT", 1_000_001);
    told("TransferAssetContract", vec![(
        send(&ALICE, &NOBODY, id, 1),
        "Validate TransferAssetActuator error, insufficient fee.",
    )]);

    let valid = AssetIssueContract {
        owner_address: ALICE.to_vec(),
        name: b"Other".to_vec(),
        start_time: NOW + 1,
        end_time: NOW + 2,
        ..token.clone()
    };
    let issue = |f: &dyn Fn(&mut AssetIssueContract)| {
        let mut c = valid.clone();
        f(&mut c);
        asset::validate_asset_issue(&store, &by_name, &dp, &c)
    };
    let supply = |frozen_amount: i64, frozen_days: i64| vec![FrozenSupply { frozen_amount, frozen_days }];
    dp.put_long(b"ONE_DAY_NET_LIMIT", 1_000);
    dp.put_long(b"ASSET_ISSUE_FEE", 1_000_000);
    dp.put_long(b"MIN_FROZEN_SUPPLY_TIME", 1);
    dp.put_long(b"MAX_FROZEN_SUPPLY_TIME", 3_652);
    dp.put_long(b"MAX_FROZEN_SUPPLY_NUMBER", 10);
    assert_eq!(issue(&|_| ()), Ok(()));
    told("AssetIssueContract", vec![
        (issue(&|c| c.owner_address.clear()), "Invalid ownerAddress"),
        (issue(&|c| c.name = b"a b".to_vec()), "Invalid assetName"),
        (issue(&|c| c.name = b"TRX".to_vec()), "assetName can't be trx"),
        (issue(&|c| c.precision = 7), "precision cannot exceed 6"),
        (issue(&|c| c.abbr = b"a b".to_vec()), "Invalid abbreviation for token"),
        (issue(&|c| c.url.clear()), "Invalid url"),
        (issue(&|c| c.description = vec![b'd'; 201]), "Invalid description"),
        (issue(&|c| c.start_time = 0), "Start time should be not empty"),
        (issue(&|c| c.end_time = 0), "End time should be not empty"),
        (issue(&|c| c.end_time = c.start_time), "End time should be greater than start time"),
        (issue(&|c| c.start_time = NOW), "Start time should be greater than HeadBlockTime"),
        (issue(&|c| c.total_supply = 0), "TotalSupply must greater than 0!"),
        (issue(&|c| c.trx_num = 0), "TrxNum must greater than 0!"),
        (issue(&|c| c.num = 0), "Num must greater than 0!"),
        (issue(&|c| c.public_free_asset_net_usage = 1), "PublicFreeAssetNetUsage must be 0!"),
        (issue(&|c| c.frozen_supply = vec![Default::default(); 11]), "Frozen supply list length is too long"),
        (issue(&|c| c.free_asset_net_limit = 1_000), "Invalid FreeAssetNetLimit"),
        (issue(&|c| c.public_free_asset_net_limit = -1), "Invalid PublicFreeAssetNetLimit"),
        (issue(&|c| c.frozen_supply = supply(0, 1)), "Frozen supply must be greater than 0!"),
        (issue(&|c| c.frozen_supply = supply(101, 1)), "Frozen supply cannot exceed total supply"),
        (
            issue(&|c| c.frozen_supply = supply(1, 0)),
            "frozenDuration must be less than 3652 days and more than 1 days",
        ),
        (issue(&|c| c.owner_address = NOBODY.to_vec()), "Account not exists"),
        (issue(&|c| c.owner_address = WITNESS.to_vec()), "An account can only issue one asset"),
    ]);
    dp.put_long(b"ASSET_ISSUE_FEE", 1_000_001);
    dp.save_fork_stats(VERSION_4_8_1, &[1; 27]);
    dp.save_latest_block_header_timestamp(1_790_000_000_000);
    let far = |c: &mut AssetIssueContract| {
        c.start_time = i64::MAX - 1;
        c.end_time = i64::MAX;
    };
    told("AssetIssueContract", vec![
        (issue(&|c| far(c)), "No enough balance for fee!"),
        (
            issue(&|c| {
                far(c);
                c.frozen_supply = supply(1, 1);
            }),
            "Start time and frozen days would cause expire time overflow",
        ),
    ]);
    dp.save_latest_block_header_timestamp(NOW);
    dp.save_allow_same_token_name(0);
    by_name.put(b"Other", &token).unwrap();
    told("AssetIssueContract", vec![(issue(&|_| ()), "Token exists")]);

    let update = |f: &dyn Fn(&mut UpdateAssetContract)| {
        let mut c = UpdateAssetContract {
            owner_address: WITNESS.to_vec(),
            url: b"u".to_vec(),
            ..Default::default()
        };
        f(&mut c);
        asset::validate_update_asset(&store, &by_name, &by_id, &dp, &c)
    };
    told("UpdateAssetContract", vec![
        (update(&|c| c.owner_address = ALICE.to_vec()), "Account has not issued any asset"),
        (update(&|_| ()), "Asset is not existed in AssetIssueStore"),
    ]);
    dp.save_allow_same_token_name(1);
    told("UpdateAssetContract", vec![
        (update(&|c| c.owner_address.clear()), "Invalid ownerAddress"),
        (update(&|c| c.owner_address = NOBODY.to_vec()), "Account does not exist"),
        (update(&|c| c.owner_address = ALICE.to_vec()), "Account has not issued any asset"),
        (update(&|c| c.url.clear()), "Invalid url"),
        (update(&|c| c.description = vec![b'd'; 201]), "Invalid description"),
        (update(&|c| c.new_limit = 1_000), "Invalid FreeAssetNetLimit"),
        (update(&|c| c.new_public_limit = 1_000), "Invalid PublicFreeAssetNetLimit"),
    ]);
    change(&store, ALICE, |a| a.asset_issued_id = b"1000002".to_vec());
    told("UpdateAssetContract", vec![(
        update(&|c| c.owner_address = ALICE.to_vec()),
        "Asset is not existed in AssetIssueV2Store",
    )]);

    let buy = |owner: &[u8], to: &[u8], name: &[u8], amount: i64| {
        let c = ParticipateAssetIssueContract {
            owner_address: owner.to_vec(),
            to_address: to.to_vec(),
            asset_name: name.to_vec(),
            amount,
        };
        asset::validate_participate_asset_issue(&store, &by_name, &by_id, &dp, &c)
    };
    told("ParticipateAssetIssueContract", vec![
        (buy(b"", &WITNESS, id, 10), "Invalid ownerAddress"),
        (buy(&ALICE, b"", id, 10), "Invalid toAddress"),
        (buy(&ALICE, &ALICE, id, 0), "Amount must greater than 0!"),
        (buy(&ALICE, &ALICE, id, 10), "Cannot participate asset Issue yourself !"),
        (buy(&NOBODY, &WITNESS, id, 10), "Account does not exist!"),
        (buy(&ALICE, &WITNESS, id, 1_000_001), "No enough balance !"),
        (buy(&ALICE, &WITNESS, b"1000009", 10), "No asset named 1000009"),
        (buy(&ALICE, &CONTRACT, id, 10), "The asset is not issued by {C}"),
        (buy(&ALICE, &WITNESS, id, 9), "Can not process the exchange!"),
        (buy(&ALICE, &WITNESS, id, 110), "Asset balance is not enough !"),
    ]);
    by_id.put(1_000_001, &AssetIssueContract { num: i32::MAX, ..token.clone() }).unwrap();
    change(&store, ALICE, |a| a.balance = i64::MAX);
    told("ParticipateAssetIssueContract", vec![(buy(&ALICE, &WITNESS, id, i64::MAX), "long overflow")]);
    by_id.put(1_000_001, &AssetIssueContract { owner_address: NOBODY.to_vec(), ..token.clone() }).unwrap();
    told("ParticipateAssetIssueContract", vec![(buy(&ALICE, &NOBODY, id, 10), "To account does not exist!")]);
    for (start_time, end_time) in [(NOW - 1, NOW), (NOW + 1, NOW + 2)] {
        by_id.put(1_000_001, &AssetIssueContract { start_time, end_time, ..token.clone() }).unwrap();
        told("ParticipateAssetIssueContract", vec![(buy(&ALICE, &WITNESS, id, 10), "No longer valid period!")]);
    }

    let unfreeze = |owner: &[u8]| {
        let c = UnfreezeAssetContract { owner_address: owner.to_vec() };
        asset::validate_unfreeze_asset(&store, &dp, &c)
    };
    change(&store, CONTRACT, |a| a.frozen_supply = vec![Frozen { frozen_balance: 1, expire_time: 0 }]);
    told("UnfreezeAssetContract", vec![
        (unfreeze(b""), "Invalid address"),
        (unfreeze(&NOBODY), "Account[{N}] does not exist"),
        (unfreeze(&ALICE), "no frozen supply balance"),
        (unfreeze(&CONTRACT), "this account has not issued any asset"),
        (unfreeze(&WITNESS), "It's not time to unfreeze asset supply"),
    ]);
}

#[test]
fn contract_settings_and_proposals() {
    use tron_actuator::{contract_admin, proposal};
    use tron_chainbase::{ContractStore, ProposalStore};
    use tron_proto::{
        proposal::State, ClearAbiContract, Proposal, ProposalApproveContract,
        ProposalCreateContract, ProposalDeleteContract, SmartContract, UpdateEnergyLimitContract,
        UpdateSettingContract,
    };

    let store = accounts();
    let dp = DynamicPropertiesStore::new(mem());
    dp.save_latest_block_header_timestamp(NOW);
    let contracts = ContractStore::new(mem());
    let made = SmartContract { origin_address: WITNESS.to_vec(), ..Default::default() };
    contracts.put(&Address::from_raw(CONTRACT), &made).unwrap();

    let setting = |owner: &[u8], contract: &[u8], percent: i64| {
        let c = UpdateSettingContract {
            owner_address: owner.to_vec(),
            contract_address: contract.to_vec(),
            consume_user_resource_percent: percent,
        };
        contract_admin::validate_update_setting(&store, &contracts, &c)
    };
    told("UpdateSettingContract", vec![
        (setting(b"", &CONTRACT, 1), "Invalid address"),
        (setting(&NOBODY, &CONTRACT, 101), "Account[{N}] does not exist"),
        (setting(&ALICE, b"", 101), "percent not in [0, 100]"),
        (setting(&ALICE, b"", 1), "Contract does not exist"),
        (setting(&ALICE, &NOBODY, 1), "Contract does not exist"),
        (setting(&ALICE, &CONTRACT, 1), "Account[{A}] is not the owner of the contract"),
    ]);

    let limit = |owner: &[u8], contract: &[u8], origin_energy_limit: i64| {
        let c = UpdateEnergyLimitContract {
            owner_address: owner.to_vec(),
            contract_address: contract.to_vec(),
            origin_energy_limit,
        };
        contract_admin::validate_update_energy_limit(&store, &contracts, &dp, &c)
    };
    told("UpdateEnergyLimitContract", vec![(
        limit(&ALICE, &CONTRACT, 1),
        "contract type error, unexpected type [UpdateEnergyLimitContract]",
    )]);
    dp.save_latest_block_header_number(10_000_000);
    told("UpdateEnergyLimitContract", vec![
        (limit(b"", &CONTRACT, 1), "Invalid address"),
        (limit(&NOBODY, &CONTRACT, 0), "Account[{N}] does not exist"),
        (limit(&ALICE, b"", 0), "origin energy limit must be > 0"),
        (limit(&ALICE, b"", 1), "Contract does not exist"),
        (limit(&ALICE, &CONTRACT, 1), "Account[{A}] is not the owner of the contract"),
    ]);

    let clear = |owner: &[u8], contract: &[u8]| {
        let c = ClearAbiContract {
            owner_address: owner.to_vec(),
            contract_address: contract.to_vec(),
        };
        contract_admin::validate_clear_abi(&store, &contracts, &dp, &c)
    };
    told("ClearABIContract", vec![(
        clear(&ALICE, &CONTRACT),
        "contract type error,unexpected type [ClearABIContract]",
    )]);
    dp.put_long(b"ALLOW_TVM_CONSTANTINOPLE", 1);
    told("ClearABIContract", vec![
        (clear(b"", &CONTRACT), "Invalid address"),
        (clear(&NOBODY, b""), "Account[{N}] not exists"),
        (clear(&ALICE, b""), "Contract not exists"),
        (clear(&ALICE, &CONTRACT), "Account[{A}] is not the owner of the contract"),
    ]);

    let witnesses = WitnessStore::new(mem());
    for address in [WITNESS, CONTRACT] {
        let row = Witness { address: address.to_vec(), ..Default::default() };
        witnesses.put(&Address::from_raw(address), &row).unwrap();
    }
    let proposals = ProposalStore::new(mem());
    dp.put_long(b"LATEST_PROPOSAL_NUM", 3);
    for (id, expiration_time, state) in
        [(1, NOW, State::Pending), (2, NOW + 1, State::Canceled), (3, NOW + 1, State::Pending)]
    {
        let row = Proposal {
            proposal_id: id,
            proposer_address: WITNESS.to_vec(),
            approvals: vec![WITNESS.to_vec()],
            expiration_time,
            state: state as i32,
            ..Default::default()
        };
        proposals.put(id, &row).unwrap();
    }
    let propose = |owner: &[u8]| {
        let c = ProposalCreateContract { owner_address: owner.to_vec(), ..Default::default() };
        proposal::validate_proposal_create(&store, &witnesses, &dp, &c)
    };
    told("ProposalCreateContract", vec![
        (propose(b""), "Invalid address"),
        (propose(&NOBODY), "Account[{N}] not exists"),
        (propose(&ALICE), "Witness[{A}] not exists"),
        (propose(&WITNESS), "This proposal has no parameter."),
    ]);
    let approve = |owner: &[u8], proposal_id: i64, is_add_approval: bool| {
        let c = ProposalApproveContract {
            owner_address: owner.to_vec(),
            proposal_id,
            is_add_approval,
        };
        proposal::validate_proposal_approve(&store, &witnesses, &proposals, &dp, &c)
    };
    told("ProposalApproveContract", vec![
        (approve(b"", 3, true), "Invalid address"),
        (approve(&NOBODY, 3, true), "Account[{N}] not exists"),
        (approve(&ALICE, 3, true), "Witness[{A}] not exists"),
        (approve(&WITNESS, 4, true), "Proposal[4] not exists"),
        (approve(&WITNESS, 0, true), "Proposal[0] not exists"),
        (approve(&WITNESS, 1, true), "Proposal[1] expired"),
        (approve(&WITNESS, 2, true), "Proposal[2] canceled"),
        (approve(&WITNESS, 3, true), "Witness[{W}]has approved proposal[3] before"),
        (approve(&CONTRACT, 3, false), "Witness[{C}]has not approved proposal[3] before"),
    ]);
    let delete = |owner: &[u8], proposal_id: i64| {
        let c = ProposalDeleteContract { owner_address: owner.to_vec(), proposal_id };
        proposal::validate_proposal_delete(&store, &proposals, &dp, &c)
    };
    told("ProposalDeleteContract", vec![
        (delete(b"", 3), "Invalid address"),
        (delete(&NOBODY, 3), "Account[{N}] not exists"),
        (delete(&WITNESS, 4), "Proposal[4] not exists"),
        (delete(&ALICE, 1), "Proposal[1] is not proposed by {A}"),
        (delete(&WITNESS, 1), "Proposal[1] expired"),
        (delete(&WITNESS, 2), "Proposal[2] canceled"),
    ]);
}

#[test]
fn exchanges() {
    use tron_actuator::exchange;
    use tron_chainbase::{ExchangeStore, ExchangeV2Store};
    use tron_proto::{
        Exchange, ExchangeCreateContract, ExchangeInjectContract, ExchangeTransactionContract,
        ExchangeWithdrawContract,
    };
    const TRX: &[u8] = b"_";
    const TOKEN: &[u8] = b"1000001";

    let store = accounts();
    change(&store, ALICE, |a| {
        a.asset_v2.insert("1000001".into(), 100);
    });
    let dp = DynamicPropertiesStore::new(mem());
    dp.save_allow_same_token_name(1);
    dp.put_long(b"EXCHANGE_BALANCE_LIMIT", 2_000_000);
    dp.put_long(b"EXCHANGE_CREATE_FEE", 1);
    // ALICE's: the first is open, the second is closed.
    let (v1, v2) = (ExchangeStore::new(mem()), ExchangeV2Store::new(mem()));
    for (exchange_id, second_token_balance) in [(1, 500), (2, 0)] {
        let row = Exchange {
            exchange_id,
            creator_address: ALICE.to_vec(),
            first_token_id: TRX.to_vec(),
            first_token_balance: 1_000,
            second_token_id: TOKEN.to_vec(),
            second_token_balance,
            ..Default::default()
        };
        v2.put(exchange_id, &row).unwrap();
    }

    let create = |owner: &[u8], first: (&[u8], i64), second: (&[u8], i64)| {
        let c = ExchangeCreateContract {
            owner_address: owner.to_vec(),
            first_token_id: first.0.to_vec(),
            first_token_balance: first.1,
            second_token_id: second.0.to_vec(),
            second_token_balance: second.1,
        };
        exchange::validate_exchange_create(&store, &dp, &c)
    };
    let inject = |owner: &[u8], exchange_id: i64, token: &[u8], quant: i64| {
        let c = ExchangeInjectContract {
            owner_address: owner.to_vec(),
            exchange_id,
            token_id: token.to_vec(),
            quant,
        };
        exchange::validate_exchange_inject(&store, &dp, &v1, &v2, &c)
    };
    let withdraw = |owner: &[u8], exchange_id: i64, token: &[u8], quant: i64| {
        let c = ExchangeWithdrawContract {
            owner_address: owner.to_vec(),
            exchange_id,
            token_id: token.to_vec(),
            quant,
        };
        exchange::validate_exchange_withdraw(&store, &dp, &v1, &v2, &c)
    };
    let swap = |owner: &[u8], exchange_id: i64, token: &[u8], quant: i64, expected: i64| {
        let c = ExchangeTransactionContract {
            owner_address: owner.to_vec(),
            exchange_id,
            token_id: token.to_vec(),
            quant,
            expected,
        };
        exchange::validate_exchange_transaction(&store, &v1, &v2, &dp, &c)
    };
    let closed = "Token balance in exchange is equal with 0,the exchange has been closed";

    told("ExchangeCreateContract", vec![
        (create(b"", (TRX, 1), (TOKEN, 1)), "Invalid address"),
        (create(&NOBODY, (TRX, 1), (TOKEN, 1)), "account[{N}] not exists"),
        (create(&ALICE, (b"x", 1), (TOKEN, 1)), "first token id is not a valid number"),
        (create(&ALICE, (TRX, 1), (b"x", 1)), "second token id is not a valid number"),
        (create(&ALICE, (TRX, 0), (TRX, 1)), "cannot exchange same tokens"),
        (create(&ALICE, (TRX, 0), (TOKEN, 1)), "token balance must greater than zero"),
        (create(&ALICE, (TRX, 2_000_001), (TOKEN, 1)), "token balance must less than 2000000"),
        (create(&ALICE, (TRX, 1_000_000), (TOKEN, 1)), "balance is not enough"),
        (create(&ALICE, (TOKEN, 101), (TRX, 1)), "first token balance is not enough"),
        (create(&ALICE, (TRX, 1), (TOKEN, 101)), "second token balance is not enough"),
    ]);
    dp.put_long(b"EXCHANGE_CREATE_FEE", 1_000_001);
    told("ExchangeCreateContract", vec![(
        create(&ALICE, (TRX, 1), (TOKEN, 1)),
        "No enough balance for exchange create fee!",
    )]);
    told("ExchangeInjectContract", vec![
        (inject(b"", 1, TRX, 10), "Invalid address"),
        (inject(&NOBODY, 1, TRX, 10), "account[{N}] not exists"),
        (inject(&ALICE, 3, TRX, 10), "Exchange[3] not exists"),
        (inject(&WITNESS, 1, TRX, 10), "account[{W}] is not creator"),
        (inject(&ALICE, 1, b"x", 10), "token id is not a valid number"),
        (inject(&ALICE, 1, b"7", 10), "token id is not in exchange"),
        (inject(&ALICE, 2, TRX, 0), closed),
        (inject(&ALICE, 1, TRX, 0), "injected token quant must greater than zero"),
        (inject(&ALICE, 1, TRX, 1), "the calculated token quant  must be greater than 0"),
        (inject(&ALICE, 1, TRX, 2_000_000), "token balance must less than 2000000"),
        (inject(&ALICE, 1, TRX, 1_000_001), "balance is not enough"),
        (inject(&ALICE, 1, TOKEN, 101), "token balance is not enough"),
        (inject(&ALICE, 1, TRX, 202), "another token balance is not enough"),
    ]);
    told("ExchangeWithdrawContract", vec![
        (withdraw(b"", 1, TRX, 10), "Invalid address"),
        (withdraw(&NOBODY, 1, TRX, 10), "account[{N}] not exists"),
        (withdraw(&ALICE, 3, TRX, 10), "Exchange[3] not exists"),
        (withdraw(&WITNESS, 1, TRX, 10), "account[{W}] is not creator"),
        (withdraw(&ALICE, 1, b"x", 10), "token id is not a valid number"),
        (withdraw(&ALICE, 1, b"7", 10), "token is not in exchange"),
        (withdraw(&ALICE, 2, TRX, 0), "withdraw token quant must greater than zero"),
        (withdraw(&ALICE, 2, TRX, 10), closed),
        (withdraw(&ALICE, 1, TRX, 1_001), "exchange balance is not enough"),
        (withdraw(&ALICE, 1, TRX, 1), "withdraw another token quant must greater than zero"),
        (withdraw(&ALICE, 1, TRX, 3), "Not precise enough"),
    ]);
    told("ExchangeTransactionContract", vec![
        (swap(b"", 1, TRX, 10, 1), "Invalid address"),
        (swap(&NOBODY, 1, TRX, 10, 1), "account[{N}] not exists"),
        (swap(&ALICE, 3, TRX, 10, 1), "Exchange[3] not exists"),
        (swap(&ALICE, 1, b"x", 10, 1), "token id is not a valid number"),
        (swap(&ALICE, 1, b"7", 10, 1), "token is not in exchange"),
        (swap(&ALICE, 2, TRX, 0, 1), "token quant must greater than zero"),
        (swap(&ALICE, 2, TRX, 10, 0), "token expected must greater than zero"),
        (swap(&ALICE, 2, TRX, 10, 1), closed),
        (swap(&ALICE, 1, TRX, 2_000_000, 1), "token balance must less than 2000000"),
        (swap(&ALICE, 1, TRX, 1_000_001, 1), "balance is not enough"),
        (swap(&ALICE, 1, TOKEN, 101, 1), "token balance is not enough"),
        (swap(&ALICE, 1, TRX, 10, 500), "token required must greater than expected"),
    ]);
    dp.put_long(b"CLOSE_EXCHANGE", 2);
    told("closed exchanges", vec![
        (
            create(&ALICE, (TRX, 1), (TOKEN, 1)),
            "ExchangeCreateContract is rejected by exchange close level 2",
        ),
        (inject(&ALICE, 1, TRX, 10), "ExchangeInjectContract is rejected by exchange close level 2"),
        (withdraw(&ALICE, 1, TRX, 10), "ExchangeWithdrawContract is rejected by exchange close level 2"),
        (swap(&ALICE, 1, TRX, 10, 1), "ExchangeTransactionContract is rejected by exchange close level 2"),
    ]);
}
