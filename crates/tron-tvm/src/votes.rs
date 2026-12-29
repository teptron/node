//! Vote/TRON-Power helpers shared by the actuator layer and the TVM
//! stake-opcode host (`tron-actuator` depends on this crate, so logic
//! both sides must execute byte-identically lives here).

use tron_chainbase::{DynamicPropertiesStore, StoreError, VotesStore};
use tron_crypto::address::Address;
use tron_proto::{Account, Vote, Votes};

/// `ChainConstant.TRX_PRECISION` — 1 TRX = 1,000,000 sun.
pub const TRX_PRECISION: i64 = 1_000_000;

/// `ResourceCode::TRON_POWER` — the v2 stake type that belongs to the
/// NEW resource model and is excluded from old-model TRON Power.
const TRON_POWER_TYPE: i32 = 2;

/// The account's TRON Power — a verbatim port of java-tron's
/// `AccountCapsule.getTronPower()`:
///
/// ```java
/// long tp = 0;
/// for (frozen : account.frozen)            tp += frozen.frozenBalance;   // legacy v1 bandwidth
/// tp += accountResource.frozenBalanceForEnergy.frozenBalance;            // legacy v1 energy
/// tp += account.delegatedFrozenBalanceForBandwidth;                      // v1 delegated out
/// tp += accountResource.delegatedFrozenBalanceForEnergy;
/// tp += Σ frozenV2[type != TRON_POWER].amount;                           // Stake 2.0 stakes
/// tp += account.delegatedFrozenV2BalanceForBandwidth;                    // v2 delegated out
/// tp += accountResource.delegatedFrozenV2BalanceForEnergy;
/// ```
///
/// Delegating resources OUT keeps the voting power with the delegator,
/// which is why the `delegated_*` (not `acquired_*`) fields count. The
/// `TRON_POWER`-typed frozenV2 entries belong to the NEW resource model
/// (`getAllTronPower`) and are deliberately excluded, exactly as in java.
pub fn tron_power(account: &Account) -> i64 {
    let mut tp: i64 = account
        .frozen
        .iter()
        .map(|f| f.frozen_balance)
        .sum::<i64>();
    if let Some(res) = &account.account_resource {
        tp = tp.saturating_add(
            res.frozen_balance_for_energy
                .as_ref()
                .map(|f| f.frozen_balance)
                .unwrap_or(0),
        );
        tp = tp.saturating_add(res.delegated_frozen_balance_for_energy);
        tp = tp.saturating_add(res.delegated_frozen_v2_balance_for_energy);
    }
    tp = tp.saturating_add(account.delegated_frozen_balance_for_bandwidth);
    tp = tp.saturating_add(
        account
            .frozen_v2
            .iter()
            .filter(|f| f.r#type != TRON_POWER_TYPE)
            .map(|f| f.amount)
            .sum::<i64>(),
    );
    tp = tp.saturating_add(account.delegated_frozen_v2_balance_for_bandwidth);
    tp
}

/// java `supportAllowNewResourceModel`: is a stake for Bandwidth or Energy
/// without voting power, which has a stake of its own (proposal 51)?
pub fn new_resource_model(dyn_props: &DynamicPropertiesStore) -> bool {
    dyn_props.get_long(b"ALLOW_NEW_RESOURCE_MODEL") == Some(1)
}

/// The power an account may vote with, by the model in force.
pub fn voting_power(dyn_props: &DynamicPropertiesStore, account: &Account) -> i64 {
    if new_resource_model(dyn_props) {
        all_tron_power(account)
    } else {
        tron_power(account)
    }
}

/// `old_tron_power` of an account that has no power of the old model left.
pub const NO_OLD_TRON_POWER: i64 = -1;

/// Snapshot legacy voting power at the first stake, unstake or vote under the
/// new model, before it changes the stake. 0 means that none was taken yet.
pub fn initialize_old_tron_power(account: &mut Account) {
    if account.old_tron_power == 0 {
        let legacy = tron_power(account);
        account.old_tron_power = if legacy == 0 { NO_OLD_TRON_POWER } else { legacy };
    }
}

/// java-tron's `AccountCapsule.getAllTronPower` (in sun) — the
/// NEW-resource-model power source. The `old_tron_power` field selects how
/// legacy power folds in:
///
/// * `-1` → no retained legacy power: V1 + V2 TRON_POWER-typed frozen only;
/// * `0`  → legacy `getTronPower()` (every other frozen source) plus the
///          two TRON_POWER components;
/// * `>0` → stored old power plus the two TRON_POWER components.
///
/// Only for the new resource model ([`voting_power`]).
pub fn all_tron_power(account: &Account) -> i64 {
    let tron_power_v1 = account
        .tron_power
        .as_ref()
        .map(|f| f.frozen_balance)
        .unwrap_or(0);
    let tron_power_v2: i64 = account
        .frozen_v2
        .iter()
        .filter(|f| f.r#type == TRON_POWER_TYPE)
        .map(|f| f.amount)
        .sum();
    let folded = tron_power_v1.saturating_add(tron_power_v2);
    match account.old_tron_power {
        -1 => folded,
        0 => tron_power(account).saturating_add(folded),
        old => old.saturating_add(folded),
    }
}

/// java's `updateVote` (the same in `UnfreezeBalanceV2Actuator` and in the
/// virtual machine's `UnfreezeBalanceV2Processor`), for an unstake of
/// `resource` that `account` already shows.
///
/// Under the new resource model the first unstake of an account that still has
/// power of the old model takes all its votes back; after it an unstake of
/// Bandwidth or Energy leaves the votes alone, for they have no power in it.
///
/// After an unstake the account may hold more votes than its remaining
/// TRON Power backs. java reduces every vote PROPORTIONALLY:
///
/// ```java
/// newVoteCount = (long) ((double) vote.getVoteCount()
///                        / totalVote * ownedTronPower / TRX_PRECISION);
/// ```
///
/// double-precision left-to-right, truncated toward zero — replicated
/// exactly (Rust f64 is the same IEEE-754 binary64). Votes that reduce
/// to zero are dropped. The trimmed list replaces both the account's
/// votes and the VotesStore record's `new_votes` (with `old_votes`
/// captured from the account's pre-trim list when no record exists
/// yet), so the next maintenance debits the difference from each
/// witness's `vote_count`.
///
/// The caller persists `account` afterwards; this only writes the
/// VotesStore record.
pub fn update_vote_after_unstake(
    votes_store: &VotesStore,
    owner: &Address,
    account: &mut Account,
    resource: i32,
    dyn_props: &DynamicPropertiesStore,
) -> Result<(), StoreError> {
    if account.votes.is_empty() {
        return Ok(());
    }
    if new_resource_model(dyn_props) {
        if account.old_tron_power != NO_OLD_TRON_POWER {
            return clear_votes(votes_store, owner, account);
        }
        if resource != TRON_POWER_TYPE {
            return Ok(());
        }
    }
    let total_vote: i64 = account.votes.iter().map(|v| v.vote_count).sum();
    if total_vote == 0 {
        return Ok(());
    }
    let owned_tron_power = voting_power(dyn_props, account);
    // java compares in sun: `ownedTronPower >= totalVote * TRX_PRECISION`
    // (i128 here only to be overflow-safe; values can't reach it).
    if (owned_tron_power as i128) >= (total_vote as i128) * (TRX_PRECISION as i128) {
        return Ok(());
    }

    let mut votes_record = match votes_store.get(owner)? {
        Some(v) => v,
        None => Votes {
            address: owner.as_bytes().to_vec(),
            old_votes: account.votes.clone(),
            new_votes: Vec::new(),
        },
    };

    let mut trimmed: Vec<Vote> = Vec::with_capacity(account.votes.len());
    for vote in &account.votes {
        let new_count = ((vote.vote_count as f64) / (total_vote as f64)
            * (owned_tron_power as f64)
            / (TRX_PRECISION as f64)) as i64;
        if new_count > 0 {
            trimmed.push(Vote {
                vote_address: vote.vote_address.clone(),
                vote_count: new_count,
            });
        }
    }
    votes_record.new_votes = trimmed.clone();
    votes_store.put(owner, &votes_record)?;
    account.votes = trimmed;
    Ok(())
}

/// Take back all votes of `account`. The record in the store is written also
/// for an account without votes, as java writes it; the caller persists the
/// account.
pub fn clear_votes(
    votes_store: &VotesStore,
    owner: &Address,
    account: &mut Account,
) -> Result<(), StoreError> {
    let old_votes = std::mem::take(&mut account.votes);
    let mut record = votes_store.get(owner)?.unwrap_or_else(|| Votes {
        address: owner.as_bytes().to_vec(),
        old_votes,
        new_votes: Vec::new(),
    });
    record.new_votes.clear();
    votes_store.put(owner, &record)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(on: i64) -> DynamicPropertiesStore {
        let dp = DynamicPropertiesStore::new(Arc::new(MemBackend::new()));
        dp.put_long(b"ALLOW_NEW_RESOURCE_MODEL", on);
        dp
    }

    /// 100 TRX for Energy and 30 for voting power are left, 100 votes given.
    fn voter(old_tron_power: i64) -> Account {
        Account {
            old_tron_power,
            frozen_v2: vec![
                FreezeV2 { r#type: 1, amount: 100 * TRX_PRECISION },
                FreezeV2 { r#type: 2, amount: 30 * TRX_PRECISION },
            ],
            votes: vec![vote(1, 80), vote(2, 20)],
            ..Default::default()
        }
    }

    #[test]
    fn an_unstake_under_the_new_model_changes_votes_by_what_was_staked() {
        let after = |old_tron_power, resource| {
            let store = VotesStore::new(Arc::new(MemBackend::new()));
            let mut account = voter(old_tron_power);
            update_vote_after_unstake(&store, &addr(99), &mut account, resource, &model(1)).unwrap();
            (account.votes, store.get(&addr(99)).unwrap())
        };
        // Old power left: all votes go, whatever is unstaked.
        for resource in [0, 1, 2] {
            let (votes, record) = after(500 * TRX_PRECISION, resource);
            assert!(votes.is_empty());
            let record = record.unwrap();
            assert_eq!(record.old_votes, vec![vote(1, 80), vote(2, 20)]);
            assert!(record.new_votes.is_empty());
        }
        // None left: the votes stand on the stake for voting power alone.
        for resource in [0, 1] {
            assert_eq!(after(NO_OLD_TRON_POWER, resource), (vec![vote(1, 80), vote(2, 20)], None));
        }
        let (votes, record) = after(NO_OLD_TRON_POWER, 2);
        assert_eq!(votes, vec![vote(1, 24), vote(2, 6)]);
        assert_eq!(record.unwrap().new_votes, votes);
    }

    #[test]
    fn first_new_model_stake_snapshots_legacy_power_once() {
        let mut fresh = Account::default();
        initialize_old_tron_power(&mut fresh);
        assert_eq!(fresh.old_tron_power, -1);
        fresh.frozen_v2.push(FreezeV2 { r#type: 1, amount: 100_000_000 });
        initialize_old_tron_power(&mut fresh);
        assert_eq!(fresh.old_tron_power, -1);
        assert_eq!(all_tron_power(&fresh), 0);
        fresh.frozen_v2.push(FreezeV2 { r#type: 2, amount: 500_000_000_000 });
        assert_eq!(all_tron_power(&fresh), 500_000_000_000);
        let mut migrated = Account {
            frozen_v2: vec![FreezeV2 { r#type: 1, amount: 7_000_000 }],
            ..Default::default()
        };
        initialize_old_tron_power(&mut migrated);
        assert_eq!(migrated.old_tron_power, 7_000_000);
        migrated.frozen_v2[0].amount += 2_000_000;
        initialize_old_tron_power(&mut migrated);
        assert_eq!(all_tron_power(&migrated), 7_000_000);
    }

    use std::sync::Arc;
    use tron_chainbase::{KvBackend, MemBackend};
    use tron_proto::account::{FreezeV2, Frozen};

    fn addr(n: u8) -> Address {
        let mut raw = [0u8; 21];
        raw[0] = 0x41;
        raw[20] = n;
        Address::from_raw(raw)
    }

    fn vote(w: u8, count: i64) -> Vote {
        Vote {
            vote_address: addr(w).as_bytes().to_vec(),
            vote_count: count,
        }
    }

    #[test]
    fn tron_power_sums_every_java_component() {
        let account = Account {
            frozen: vec![Frozen {
                frozen_balance: 1_000_000,
                expire_time: 0,
            }],
            delegated_frozen_balance_for_bandwidth: 2_000_000,
            delegated_frozen_v2_balance_for_bandwidth: 3_000_000,
            frozen_v2: vec![
                FreezeV2 {
                    r#type: 0,
                    amount: 4_000_000,
                },
                FreezeV2 {
                    r#type: 1,
                    amount: 5_000_000,
                },
                // TRON_POWER-typed stake: excluded (new-model only).
                FreezeV2 {
                    r#type: 2,
                    amount: 100_000_000,
                },
            ],
            account_resource: Some(tron_proto::account::AccountResource {
                frozen_balance_for_energy: Some(Frozen {
                    frozen_balance: 6_000_000,
                    expire_time: 0,
                }),
                delegated_frozen_balance_for_energy: 7_000_000,
                delegated_frozen_v2_balance_for_energy: 8_000_000,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(tron_power(&account), 36_000_000);
    }

    #[test]
    fn unstake_trims_votes_proportionally_with_java_float_math() {
        let votes_store = VotesStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
        let owner = addr(99);
        // 100 TRX staked, but votes total 300 → trim each to 1/3 (floor).
        let mut account = Account {
            address: owner.as_bytes().to_vec(),
            frozen_v2: vec![FreezeV2 {
                r#type: 1,
                amount: 100 * TRX_PRECISION,
            }],
            votes: vec![vote(1, 200), vote(2, 99), vote(3, 1)],
            ..Default::default()
        };
        update_vote_after_unstake(&votes_store, &owner, &mut account, 1, &model(0)).unwrap();
        // java: (double) v / 300 * 100_000_000 / 1_000_000, truncated:
        //   200 → 66.66.. → 66 ; 99 → 33.0 → 33 ; 1 → 0.33 → 0 (dropped)
        assert_eq!(
            account.votes,
            vec![vote(1, 66), vote(2, 33)],
            "proportional trim must match java's double math"
        );
        let rec = votes_store.get(&owner).unwrap().unwrap();
        assert_eq!(rec.old_votes, vec![vote(1, 200), vote(2, 99), vote(3, 1)]);
        assert_eq!(rec.new_votes, account.votes);
    }

    #[test]
    fn unstake_with_sufficient_power_leaves_votes_alone() {
        let votes_store = VotesStore::new(Arc::new(MemBackend::new()) as Arc<dyn KvBackend>);
        let owner = addr(98);
        let mut account = Account {
            address: owner.as_bytes().to_vec(),
            frozen_v2: vec![FreezeV2 {
                r#type: 0,
                amount: 500 * TRX_PRECISION,
            }],
            votes: vec![vote(1, 500)],
            ..Default::default()
        };
        update_vote_after_unstake(&votes_store, &owner, &mut account, 1, &model(0)).unwrap();
        assert_eq!(account.votes, vec![vote(1, 500)]);
        assert!(votes_store.get(&owner).unwrap().is_none(), "no record written");
    }
}
