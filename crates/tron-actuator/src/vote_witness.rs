//! `VoteWitnessContract` actuator — cast votes for SR candidates.
//!
//! Source: `org.tron.core.actuator.VoteWitnessActuator`.

use tron_chainbase::{
    AccountStore, DelegationStore, DynamicPropertiesStore, VotesStore, WitnessStore,
};
use tron_proto::{Vote as AccountVote, Votes, VoteWitnessContract};

use crate::helpers::{address_or, decode_address, no_account, readable};
use crate::ActuatorError;

/// `ChainConstant.MAX_VOTE_NUMBER` — maximum SR candidates a single
/// `VoteWitnessContract` may name.
pub const MAX_VOTE_NUMBER: i32 = 30;

/// `ChainConstant.TRX_PRECISION` — 1 TRX = 1,000,000 sun. The contract
/// expresses `vote_count` in TRX units; multiply by this to compare
/// against an account's sun-denominated `tron_power`.
pub const TRX_PRECISION: i64 = 1_000_000;

/// Validate a [`VoteWitnessContract`] against current state.
///
/// Rules (in the order java-tron applies them):
///
/// 1. Owner address is a valid 21-byte mainnet address.
/// 2. `votes.len()` is in `1..=30`.
/// 3. For every entry:
///    - vote_address is a valid 21-byte mainnet address,
///    - vote_count > 0,
///    - an `Account` exists at vote_address,
///    - a `Witness` exists at vote_address.
/// 4. The owner's `Account` exists.
/// 5. `sum(vote_count) * TRX_PRECISION` ≤ the owner's power to vote.
///
/// Does not mutate any store.
pub fn validate_vote_witness(
    accounts: &AccountStore,
    witnesses: &WitnessStore,
    dyn_props: &DynamicPropertiesStore,
    contract: &VoteWitnessContract,
) -> Result<(), ActuatorError> {
    let owner = address_or(&contract.owner_address, "Invalid address")?;

    let n = contract.votes.len();
    if n == 0 {
        return Err(ActuatorError::Validate("VoteNumber must more than 0"));
    }
    if n > MAX_VOTE_NUMBER as usize {
        return Err(ActuatorError::Refused(format!(
            "VoteNumber more than maxVoteNumber {MAX_VOTE_NUMBER}"
        )));
    }

    let mut sum: i64 = 0;
    for v in &contract.votes {
        let candidate = address_or(&v.vote_address, "Invalid vote address!")?;
        if v.vote_count <= 0 {
            return Err(ActuatorError::Validate("vote count must be greater than 0"));
        }
        // Account must exist at the candidate address. (Witness account
        // creation isn't free — every SR has a regular Account too.)
        if accounts.get(&candidate)?.is_none() {
            return Err(no_account(&candidate));
        }
        if !witnesses.contains(&candidate)? {
            return Err(ActuatorError::Refused(format!(
                "Witness[{}] not exists",
                readable(candidate.as_bytes())
            )));
        }
        sum = sum
            .checked_add(v.vote_count)
            .ok_or(ActuatorError::Overflow)?;
    }

    let owner_account = accounts
        .get(&owner)?
        .ok_or_else(|| no_account(&owner))?;

    let required = sum
        .checked_mul(TRX_PRECISION)
        .ok_or(ActuatorError::Overflow)?;
    let tron_power = tron_tvm::votes::voting_power(dyn_props, &owner_account);
    if required > tron_power {
        return Err(ActuatorError::Refused(format!(
            "The total number of votes[{required}] is greater than the tronPower[{tron_power}]"
        )));
    }

    Ok(())
}

/// Apply the vote. Caller must have passed [`validate_vote_witness`] first.
///
/// Effects:
/// * Pending voter rewards are settled FIRST (java-tron's
///   `mortgageService.withdrawReward(ownerAddress)` at the top of
///   `VoteWitnessActuator.execute`). Reward windows are computed against
///   the votes that were live while the cycles ran, so the settle must
///   happen before the vote list changes — and it also advances the
///   voter's `begin/end_cycle` markers + `account_vote` snapshot in
///   `DelegationStore`, state java mutates on every re-vote.
/// * `owner_account.votes` is replaced with the new vote list.
/// * `VotesStore[owner]` records both the previous (`old_votes`) and new
///   (`new_votes`) vote lists. If the owner had no previous entry, the
///   account's current votes are taken as `old_votes` (matching java-tron's
///   "create with current account votes" branch).
pub fn execute_vote_witness(
    accounts: &AccountStore,
    votes_store: &VotesStore,
    delegation: &DelegationStore,
    dyn_props: &DynamicPropertiesStore,
    reward_vi: Option<&tron_chainbase::RewardViStore>,
    contract: &VoteWitnessContract,
) -> Result<(), ActuatorError> {
    let owner =
        decode_address(&contract.owner_address).ok_or(ActuatorError::InvalidOwnerAddress)?;

    tron_tvm::reward::withdraw_reward_actuator(&owner, accounts, delegation, dyn_props, reward_vi)?;

    let mut owner_account = accounts
        .get(&owner)?
        .ok_or(ActuatorError::OwnerAccountMissing)?;
    if tron_tvm::votes::new_resource_model(dyn_props) {
        tron_tvm::votes::initialize_old_tron_power(&mut owner_account);
    }

    let mut votes_capsule = match votes_store.get(&owner)? {
        Some(v) => v,
        None => Votes {
            address: owner.as_bytes().to_vec(),
            old_votes: owner_account.votes.clone(),
            new_votes: Vec::new(),
        },
    };

    // Java behavior: clear both the account's votes and the votes-store
    // new_votes, then re-add each entry.
    owner_account.votes.clear();
    votes_capsule.new_votes.clear();

    for v in &contract.votes {
        let entry = AccountVote {
            vote_address: v.vote_address.clone(),
            vote_count: v.vote_count,
        };
        owner_account.votes.push(entry.clone());
        votes_capsule.new_votes.push(entry);
    }

    accounts.put(&owner, &owner_account)?;
    votes_store.put(&owner, &votes_capsule)?;

    Ok(())
}
