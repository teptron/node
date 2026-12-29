//! Votes and stakes under the new resource model (proposal 51): a stake for
//! Bandwidth or Energy gives no voting power, a stake for `TRON_POWER` does. What
//! an account had before stays its power (`old_tron_power`) until it unstakes.

use std::sync::Arc;

use tron_actuator::freeze::{
    execute_freeze_balance, execute_unfreeze_balance, validate_unfreeze_balance,
};
use tron_actuator::freeze_v2::execute_unfreeze_balance_v2;
use tron_actuator::{execute_vote_witness, validate_vote_witness, ActuatorError};
use tron_chainbase::{
    AccountStore, DelegatedResourceStore, DelegationStore, DynamicPropertiesStore, KvBackend,
    MemBackend, VotesStore, WitnessStore,
};
use tron_crypto::address::Address;
use tron_proto::account::{AccountResource, FreezeV2, Frozen};
use tron_proto::{
    vote_witness_contract, Account, FreezeBalanceContract, UnfreezeBalanceContract,
    UnfreezeBalanceV2Contract, Vote, VoteWitnessContract, Witness,
};

const TRX: i64 = 1_000_000;
const NOW: i64 = 1_700_000_000_000;
const OWNER: [u8; 21] = [0x41; 21];
const WITNESS: [u8; 21] = {
    let mut a = [0x41; 21];
    a[20] = 1;
    a
};

struct State {
    accounts: AccountStore,
    witnesses: WitnessStore,
    votes: VotesStore,
    delegation: DelegationStore,
    delegated: DelegatedResourceStore,
    dp: DynamicPropertiesStore,
}

fn state(owner: Account) -> State {
    let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
    let s = State {
        accounts: AccountStore::new(mem()),
        witnesses: WitnessStore::new(mem()),
        votes: VotesStore::new(mem()),
        delegation: DelegationStore::new(mem()),
        delegated: DelegatedResourceStore::new(mem()),
        dp: DynamicPropertiesStore::new(mem()),
    };
    s.dp.put_long(b"ALLOW_NEW_RESOURCE_MODEL", 1);
    s.dp.put_long(b"UNFREEZE_DELAY_DAYS", 14);
    s.dp.save_latest_block_header_timestamp(NOW);
    s.accounts.put(&owner_address(), &Account { address: OWNER.to_vec(), ..owner }).unwrap();
    let account = Account { address: WITNESS.to_vec(), ..Default::default() };
    s.accounts.put(&Address::from_raw(WITNESS), &account).unwrap();
    let witness = Witness { address: WITNESS.to_vec(), ..Default::default() };
    s.witnesses.put(&Address::from_raw(WITNESS), &witness).unwrap();
    s
}

fn owner_address() -> Address {
    Address::from_raw(OWNER)
}

impl State {
    fn owner(&self) -> Account {
        self.accounts.get(&owner_address()).unwrap().unwrap()
    }

    fn vote(&self, count: i64) -> Result<(), ActuatorError> {
        let contract = VoteWitnessContract {
            owner_address: OWNER.to_vec(),
            votes: vec![vote_witness_contract::Vote {
                vote_address: WITNESS.to_vec(),
                vote_count: count,
            }],
            support: true,
        };
        validate_vote_witness(&self.accounts, &self.witnesses, &self.dp, &contract)?;
        execute_vote_witness(
            &self.accounts,
            &self.votes,
            &self.delegation,
            &self.dp,
            None,
            &contract,
        )
    }

    fn unfreeze_v2(&self, resource: i32, trx: i64) {
        let contract = UnfreezeBalanceV2Contract {
            owner_address: OWNER.to_vec(),
            unfreeze_balance: trx * TRX,
            resource,
        };
        execute_unfreeze_balance_v2(
            &self.accounts,
            &self.dp,
            &self.votes,
            &self.delegation,
            None,
            &contract,
        )
        .unwrap();
    }

    fn unfreeze_v1(&self, resource: i32) -> Result<(), ActuatorError> {
        let contract = UnfreezeBalanceContract {
            owner_address: OWNER.to_vec(),
            resource,
            ..Default::default()
        };
        validate_unfreeze_balance(&self.accounts, &self.dp, &self.delegated, &contract)?;
        execute_unfreeze_balance(
            &self.accounts,
            &self.dp,
            &self.votes,
            &self.delegation,
            &self.delegated,
            None,
            None,
            &contract,
        )
        .map(|_| ())
    }
}

fn given(count: i64) -> Vec<Vote> {
    vec![Vote { vote_address: WITNESS.to_vec(), vote_count: count }]
}

/// 100 TRX for Energy and 30 for voting power.
fn staked(old_tron_power: i64) -> Account {
    Account {
        old_tron_power,
        frozen_v2: vec![
            FreezeV2 { r#type: 1, amount: 100 * TRX },
            FreezeV2 { r#type: 2, amount: 30 * TRX },
        ],
        ..Default::default()
    }
}

#[test]
fn a_vote_counts_the_old_power_and_the_stake_for_votes() {
    // Before the first act under the model the whole old stake still votes, and
    // the vote takes it down as the old power.
    let s = state(staked(0));
    assert!(s.vote(131).is_err());
    s.vote(130).unwrap();
    assert_eq!((s.owner().votes, s.owner().old_tron_power), (given(130), 100 * TRX));

    // Nothing of the old power is left: the stake for votes alone.
    let s = state(staked(-1));
    assert!(s.vote(31).is_err());
    s.vote(30).unwrap();
    assert_eq!((s.owner().votes, s.owner().old_tron_power), (given(30), -1));
}

#[test]
fn the_first_unstake_takes_the_votes_and_the_old_power() {
    let s = state(staked(0));
    s.vote(130).unwrap();
    s.unfreeze_v2(1, 1);
    assert_eq!((s.owner().votes, s.owner().old_tron_power), (vec![], -1));

    // From then on Energy has no say in the votes, and the stake for them has.
    s.vote(30).unwrap();
    s.unfreeze_v2(1, 1);
    assert_eq!(s.owner().votes, given(30));
    s.unfreeze_v2(2, 10);
    assert_eq!((s.owner().votes, s.owner().old_tron_power), (given(20), -1));
}

#[test]
fn an_unstake_without_votes_ends_the_old_power_too() {
    let s = state(staked(0));
    s.unfreeze_v2(1, 1);
    assert_eq!(s.owner().old_tron_power, -1);
    assert!(s.vote(31).is_err());
}

#[test]
fn a_stake_of_the_first_kind_for_votes() {
    let s = state(Account { balance: 50 * TRX, ..Default::default() });
    s.dp.put_long(b"ALLOW_NEW_REWARD", 1);
    let freeze = FreezeBalanceContract {
        owner_address: OWNER.to_vec(),
        frozen_balance: 40 * TRX,
        frozen_duration: 3,
        resource: 2,
        ..Default::default()
    };
    execute_freeze_balance(&s.accounts, &s.dp, &s.delegated, None, &freeze).unwrap();
    let owner = s.owner();
    let expire_time = NOW + 3 * 86_400_000;
    assert_eq!(owner.tron_power, Some(Frozen { frozen_balance: 40 * TRX, expire_time }));
    assert_eq!((owner.balance, owner.old_tron_power), (10 * TRX, -1));
    assert_eq!(s.dp.total_tron_power_weight(), 40);
    s.vote(40).unwrap();

    assert_eq!(s.unfreeze_v1(2), Err(ActuatorError::Validate("It's not time to unfreeze(TronPower).")));
    s.dp.save_latest_block_header_timestamp(expire_time);
    s.unfreeze_v1(2).unwrap();
    let owner = s.owner();
    assert_eq!((owner.balance, owner.tron_power, owner.votes), (50 * TRX, None, vec![]));
    assert_eq!(s.dp.total_tron_power_weight(), 0);
}

#[test]
fn an_unstake_of_the_first_kind_leaves_votes_it_gave_no_power_to() {
    let energy = |old_tron_power| Account {
        old_tron_power,
        account_resource: Some(AccountResource {
            frozen_balance_for_energy: Some(Frozen { frozen_balance: 100 * TRX, expire_time: 1 }),
            ..Default::default()
        }),
        ..staked(0)
    };
    for (old_tron_power, votes) in [(-1, given(30)), (0, vec![])] {
        let s = state(energy(old_tron_power));
        s.vote(30).unwrap();
        s.unfreeze_v1(1).unwrap();
        assert_eq!((s.owner().votes, s.owner().old_tron_power), (votes, -1));
    }
}
