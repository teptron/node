//! What may be proposed, as `ProposalUtil.validator` of java-tron has it: a row
//! for every parameter, to be read beside java's text. The chain is chosen once
//! for a process, so each chain has a test file of its own that runs this table.

use std::collections::BTreeMap;
use std::sync::Arc;

use tron_actuator::proposal::validate_proposal_create;
use tron_chainbase::{
    fork::{chain, Chain},
    AccountStore, DynamicPropertiesStore, KvBackend, MemBackend, WitnessStore,
};
use tron_crypto::address::Address;
use tron_proto::{Account, ProposalCreateContract, Witness};

const WITNESS: [u8; 21] = [0x41; 21];
/// java's `LONG_VALUE`.
const LONG: i64 = 100_000_000_000_000_000;
/// java's `MAX_SUPPLY`.
const SUPPLY: i64 = 100_000_000_000;

/// The block version of each release a parameter waits for: on mainnet, on Nile.
const RELEASES: [(&str, Option<i32>, Option<i32>); 25] = [
    ("3.2.2", Some(6), Some(6)),
    ("3.5", Some(7), Some(7)),
    ("3.6", Some(8), Some(8)),
    ("3.6.5", Some(9), Some(9)),
    ("3.6.6", Some(10), Some(10)),
    ("4.0.1", Some(17), Some(17)),
    ("4.1", Some(19), Some(19)),
    ("4.1.2", Some(20), Some(20)),
    ("4.2", Some(21), Some(21)),
    ("4.3", Some(22), Some(22)),
    ("4.4", Some(23), Some(23)),
    ("4.5", Some(24), Some(24)),
    ("4.6", Some(25), Some(25)),
    ("4.7", Some(26), Some(26)),
    ("4.7.2", Some(28), Some(28)),
    ("4.7.4", Some(29), Some(29)),
    ("4.7.5", Some(30), Some(30)),
    ("4.7.7", Some(31), Some(31)),
    ("4.8.0", Some(32), Some(32)),
    ("4.8.1", Some(34), Some(33)),
    ("4.8.2", Some(36), Some(36)),
    ("PQ1", None, Some(37)),
    ("4.8.2.3", Some(38), Some(39)),
    ("4.8.2.4", Some(39), Some(40)),
    ("4.8.3", Some(40), Some(41)),
];

type Setting = (&'static str, i64);

struct Rule {
    code: i64,
    /// The release it waits for; "" is none.
    since: &'static str,
    good: &'static [i64],
    bad: &'static [i64],
    /// What has to be set before it may be proposed, every one of them.
    needs: &'static [Setting],
    /// Any of these refuses it.
    refused_by: &'static [Setting],
}

const fn rule(code: i64, since: &'static str, good: &'static [i64], bad: &'static [i64]) -> Rule {
    Rule { code, since, good, bad, needs: &[], refused_by: &[] }
}

impl Rule {
    const fn needs(mut self, needs: &'static [Setting]) -> Self {
        self.needs = needs;
        self
    }
    const fn refused_by(mut self, by: &'static [Setting]) -> Self {
        self.refused_by = by;
        self
    }
}

const ONLY_1: &[i64] = &[1];
const NOT_1: &[i64] = &[i64::MIN, -1, 0, 2, i64::MAX];
const SWITCH: &[i64] = &[0, 1];
const NOT_SWITCH: &[i64] = &[i64::MIN, -1, 2, i64::MAX];
const TO_LONG: &[i64] = &[0, 1, LONG];
const NOT_TO_LONG: &[i64] = &[i64::MIN, -1, LONG + 1, i64::MAX];
const TO_SUPPLY: &[i64] = &[0, SUPPLY];
const NOT_TO_SUPPLY: &[i64] = &[-1, SUPPLY + 1];
const MARKET_FEE: &[i64] = &[0, 10_000_000_000];
const NOT_MARKET_FEE: &[i64] = &[-1, 10_000_000_001];

/// All of java's `ProposalType` but 17, 44 and 101, whose rules are not of this
/// form and have tests of their own below.
const RULES: &[Rule] = &[
    rule(0, "", &[81_000, 86_400_000], &[80_999, 86_400_001]),
    rule(1, "", TO_LONG, NOT_TO_LONG),
    rule(2, "", TO_LONG, NOT_TO_LONG),
    rule(3, "", TO_LONG, NOT_TO_LONG),
    rule(4, "", TO_LONG, NOT_TO_LONG),
    rule(5, "", TO_LONG, NOT_TO_LONG),
    rule(6, "", TO_LONG, NOT_TO_LONG),
    rule(7, "", TO_LONG, NOT_TO_LONG),
    rule(8, "", TO_LONG, NOT_TO_LONG),
    rule(9, "", ONLY_1, NOT_1),
    rule(10, "", ONLY_1, NOT_1).refused_by(&[("REMOVE_THE_POWER_OF_THE_GR", -1)]),
    rule(11, "", &[i64::MIN, -1, 0, 420, i64::MAX], &[]),
    rule(12, "", &[i64::MIN, -1, 0, 420, i64::MAX], &[])
        .refused_by(&[("CLOSE_EXCHANGE", 1), ("CLOSE_EXCHANGE", 2)]),
    rule(13, "", &[10, 100], &[9, 101, 400]),
    rule(13, "", &[101, 400], &[9, 401])
        .needs(&[("ALLOW_HIGHER_LIMIT_FOR_MAX_CPU_TIME_OF_ONE_TX", 1)]),
    rule(14, "", ONLY_1, NOT_1),
    rule(15, "", ONLY_1, NOT_1),
    rule(16, "", ONLY_1, NOT_1),
    rule(18, "", ONLY_1, NOT_1).needs(&[(" ALLOW_SAME_TOKEN_NAME", 1)]),
    rule(19, "3.2.2", TO_LONG, NOT_TO_LONG),
    rule(20, "3.5", ONLY_1, NOT_1),
    rule(21, "3.5", ONLY_1, NOT_1),
    rule(22, "3.5", TO_SUPPLY, NOT_TO_SUPPLY),
    rule(23, "3.5", TO_SUPPLY, NOT_TO_SUPPLY),
    rule(24, "3.6", SWITCH, NOT_SWITCH),
    rule(25, "3.6", SWITCH, NOT_SWITCH),
    rule(26, "3.6", ONLY_1, NOT_1).needs(&[("ALLOW_TVM_TRANSFER_TRC10", 1)]),
    rule(29, "3.6.5", &[1, 10_000], &[0, 10_001]),
    rule(30, "3.6.5", SWITCH, NOT_SWITCH),
    rule(31, "3.6.5", TO_LONG, NOT_TO_LONG),
    rule(32, "3.6.5", ONLY_1, NOT_1).needs(&[("ALLOW_CREATION_OF_CONTRACTS", 1)]),
    rule(33, "3.6.5", &[1, 1_000], &[0, 1_001]),
    rule(35, "3.6.6", ONLY_1, NOT_1).needs(&[("ALLOW_CREATION_OF_CONTRACTS", 1)]),
    rule(39, "4.0.1", SWITCH, NOT_SWITCH),
    rule(40, "4.1", ONLY_1, NOT_1),
    rule(41, "4.1", ONLY_1, NOT_1),
    rule(45, "4.1", MARKET_FEE, NOT_MARKET_FEE).needs(&[("ALLOW_MARKET_TRANSACTION", 1)]),
    rule(46, "4.1", MARKET_FEE, NOT_MARKET_FEE).needs(&[("ALLOW_MARKET_TRANSACTION", 1)]),
    rule(47, "4.1.2", &[0, 10_000_000_000], &[-1, 10_000_000_001, LONG]),
    rule(47, "4.1.2", &[10_000_000_001, LONG], &[-1, LONG + 1]).needs(&[("ALLOW_TVM_LONDON", 1)]),
    rule(48, "4.1.2", SWITCH, NOT_SWITCH),
    rule(49, "4.1.2", SWITCH, NOT_SWITCH),
    rule(51, "4.2", ONLY_1, NOT_1),
    rule(52, "4.2", ONLY_1, NOT_1).needs(&[
        ("ALLOW_DELEGATE_RESOURCE", 1),
        ("ALLOW_MULTI_SIGN", 1),
        ("ALLOW_TVM_CONSTANTINOPLE", 1),
        ("ALLOW_TVM_SOLIDITY_059", 1),
    ]),
    rule(53, "4.3", ONLY_1, NOT_1),
    rule(59, "4.3", ONLY_1, NOT_1).needs(&[("CHANGE_DELEGATION", 1)]),
    rule(60, "4.4", ONLY_1, NOT_1),
    rule(61, "4.3", &[0, 100_000], &[-1, 100_001]),
    rule(62, "4.3", &[0, 1_000_000_000_000], &[-1, 1_000_000_000_001]),
    rule(63, "4.4", ONLY_1, NOT_1),
    rule(65, "4.5", ONLY_1, NOT_1),
    rule(66, "4.5", ONLY_1, NOT_1),
    rule(67, "4.6", ONLY_1, NOT_1).refused_by(&[("ALLOW_NEW_REWARD", 1)]),
    rule(68, "4.6", &[0, 1_000_000_000], &[-1, 1_000_000_001]),
    rule(69, "4.6", ONLY_1, NOT_1),
    rule(70, "4.7", &[1, 365], &[0, 366]),
    rule(71, "4.7", ONLY_1, NOT_1),
    // To switch it off nothing is needed.
    rule(72, "4.7", &[0], &[-1, 1, 2]),
    rule(72, "4.7", &[1], &[-1, 2]).needs(&[("CHANGE_DELEGATION", 1)]),
    rule(73, "4.7", TO_LONG, NOT_TO_LONG),
    rule(74, "4.7", &[0, 10_000], &[-1, 10_001]),
    rule(75, "4.7", &[0, 100_000], &[-1, 100_001]),
    rule(76, "4.7.2", ONLY_1, NOT_1),
    rule(77, "4.7.2", ONLY_1, NOT_1).needs(&[("UNFREEZE_DELAY_DAYS", 14)]),
    rule(78, "4.7.2", &[86_401, 10_512_000], &[0, 86_400, 10_512_001])
        .needs(&[("UNFREEZE_DELAY_DAYS", 14)]),
    // Only ever longer than it is.
    rule(78, "4.7.2", &[200_001, 10_512_000], &[86_401, 200_000])
        .needs(&[("UNFREEZE_DELAY_DAYS", 14)])
        .refused_by(&[("MAX_DELEGATE_LOCK_PERIOD", 10_512_000)]),
    rule(79, "4.7.4", ONLY_1, NOT_1)
        .needs(&[("NEW_REWARD_ALGORITHM_EFFECTIVE_CYCLE", 7)])
        .refused_by(&[
            ("ALLOW_OLD_REWARD_OPT", 1),
            ("NEW_REWARD_ALGORITHM_EFFECTIVE_CYCLE", i64::MAX),
        ]),
    rule(81, "4.7.5", ONLY_1, NOT_1).refused_by(&[("ALLOW_ENERGY_ADJUSTMENT", 1)]),
    rule(82, "4.7.5", &[500, 10_000], &[499, 10_001]),
    rule(83, "4.8.0", ONLY_1, NOT_1).refused_by(&[("ALLOW_TVM_CANCUN", 1)]),
    rule(87, "4.7.7", ONLY_1, NOT_1).refused_by(&[("ALLOW_STRICT_MATH", 1)]),
    rule(88, "4.8.0", ONLY_1, NOT_1).refused_by(&[("CONSENSUS_LOGIC_OPTIMIZATION", 1)]),
    rule(89, "4.8.0", ONLY_1, NOT_1).refused_by(&[("ALLOW_TVM_BLOB", 1)]),
    rule(92, "4.8.1", &[1, 31_536_002_999], &[-1, 0, 31_536_003_000]),
    rule(94, "4.8.1", ONLY_1, NOT_1).refused_by(&[("ALLOW_TVM_SELFDESTRUCT_RESTRICTION", 1)]),
    rule(95, "4.8.2", ONLY_1, NOT_1)
        .needs(&[("ALLOW_TVM_SHANGHAI", 1)])
        .refused_by(&[("ALLOW_TVM_PRAGUE", 1)]),
    rule(96, "4.8.2", ONLY_1, NOT_1).refused_by(&[("ALLOW_TVM_OSAKA", 1)]),
    rule(97, "4.8.2", ONLY_1, NOT_1).refused_by(&[("ALLOW_HARDEN_RESOURCE_CALCULATION", 1)]),
    rule(98, "4.8.2", &[1], &[-1, 0, 2])
        .refused_by(&[("ALLOW_HARDEN_EXCHANGE_CALCULATION", 1), ("CLOSE_EXCHANGE", 1)]),
    rule(98, "4.8.2", &[0], &[-1, 1, 2])
        .needs(&[("ALLOW_HARDEN_EXCHANGE_CALCULATION", 1)])
        .refused_by(&[("CLOSE_EXCHANGE", 1), ("CLOSE_EXCHANGE", 2)]),
    rule(99, "4.8.2.3", ONLY_1, NOT_1).refused_by(&[("ALLOW_OPTIMIZE_TVM_STORAGE", 1)]),
    rule(100, "4.8.3", ONLY_1, NOT_1).refused_by(&[("ALLOW_STRICT_ECDSA_VALIDATION", 1)]),
    rule(102, "4.8.2.4", ONLY_1, NOT_1).refused_by(&[("ALLOW_OPTIMIZE_TVM_STORAGE_KEY", 1)]),
    rule(103, "4.8.3", ONLY_1, NOT_1).refused_by(&[("ALLOW_TVM_VOTE_POWER_OPTIMIZATION", 1)]),
    rule(104, "4.8.3", ONLY_1, NOT_1).refused_by(&[("ALLOW_TVM_RESOURCE_OPTIMIZATION", 1)]),
    rule(1000, "PQ1", &[1], &[-1, 0, 2]).refused_by(&[("ALLOW_FN_DSA_512", 1)]),
    rule(1000, "PQ1", &[0], &[-1, 1, 2]).needs(&[("ALLOW_FN_DSA_512", 1)]),
    rule(1001, "PQ1", &[1], &[-1, 0, 2]).refused_by(&[("ALLOW_ML_DSA_44", 1)]),
    rule(1001, "PQ1", &[0], &[-1, 1, 2]).needs(&[("ALLOW_ML_DSA_44", 1)]),
];

/// A network with one witness, on which nothing has passed and nothing is set.
struct Network {
    accounts: AccountStore,
    witnesses: WitnessStore,
    settings: DynamicPropertiesStore,
}

impl Network {
    fn new() -> Self {
        let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
        let network = Self {
            accounts: AccountStore::new(mem()),
            witnesses: WitnessStore::new(mem()),
            settings: DynamicPropertiesStore::new(mem()),
        };
        let at = Address::from_raw(WITNESS);
        let account = Account { address: WITNESS.to_vec(), ..Default::default() };
        let witness = Witness { address: WITNESS.to_vec(), ..Default::default() };
        network.accounts.put(&at, &account).unwrap();
        network.witnesses.put(&at, &witness).unwrap();
        network.settings.save_latest_block_header_timestamp(1_790_000_000_000);
        network.settings.put_long(b"MAINTENANCE_TIME_INTERVAL", 21_600_000);
        // Past ENERGY_LIMIT, which goes by the number of the block.
        network.settings.save_latest_block_header_number(60_000_000);
        network
    }

    fn with(releases: impl Iterator<Item = &'static str>, set: &[Setting]) -> Self {
        let network = Self::new();
        for name in releases {
            if let Some(version) = version(name) {
                network.settings.save_fork_stats(version, &[1; 27]);
            }
        }
        for (key, value) in set {
            network.settings.put_long(key.as_bytes(), *value);
        }
        network
    }

    fn takes(&self, code: i64, value: i64) -> bool {
        let contract = ProposalCreateContract {
            owner_address: WITNESS.to_vec(),
            parameters: BTreeMap::from([(code, value)]),
        };
        validate_proposal_create(&self.accounts, &self.witnesses, &self.settings, &contract).is_ok()
    }
}

/// `None` for a release this chain does not have.
fn version(release: &str) -> Option<i32> {
    let (_, mainnet, nile) = RELEASES.iter().find(|(name, ..)| *name == release).unwrap();
    match chain() {
        Chain::Mainnet => *mainnet,
        Chain::Nile => *nile,
    }
}

fn all_releases() -> impl Iterator<Item = &'static str> {
    RELEASES.iter().map(|(name, ..)| *name)
}

/// Each parameter by its row: taken with its release and what it needs, refused
/// without any one of them.
pub fn every_parameter_by_its_row() {
    for r in RULES {
        let exists = r.since.is_empty() || version(r.since).is_some();
        let own = || Some(r.since).filter(|s| !s.is_empty()).into_iter();
        let network = Network::with(own(), r.needs);
        if r.code == 78 && !r.refused_by.is_empty() {
            network.settings.put_long(b"MAX_DELEGATE_LOCK_PERIOD", 200_000);
        }
        for &value in r.good {
            assert_eq!(network.takes(r.code, value), exists, "{} = {value}", r.code);
        }
        for &value in r.bad {
            assert!(!network.takes(r.code, value), "{} = {value}", r.code);
        }
        if !r.since.is_empty() {
            let others = Network::with(all_releases().filter(|name| *name != r.since), r.needs);
            for &value in r.good {
                assert!(!others.takes(r.code, value), "{} = {value} before {}", r.code, r.since);
            }
        }
        for missing in r.needs {
            let rest: Vec<Setting> = r.needs.iter().copied().filter(|n| n != missing).collect();
            let network = Network::with(own(), &rest);
            for &value in r.good {
                assert!(!network.takes(r.code, value), "{} = {value} without {missing:?}", r.code);
            }
        }
        for refusing in r.refused_by {
            let network = Network::with(own(), r.needs);
            network.settings.put_long(refusing.0.as_bytes(), refusing.1);
            for &value in r.good {
                assert!(!network.takes(r.code, value), "{} = {value} with {refusing:?}", r.code);
            }
        }
    }
}

/// The codes java has no parameter for: those it left out on the way and
/// whatever is above.
pub fn other_codes_are_refused() {
    let with_own_test = [17, 44, 101];
    let network = Network::with(all_releases(), &[]);
    for code in (-1..=1_100).chain([i64::MIN, i64::MAX]) {
        if !with_own_test.contains(&code) && !RULES.iter().any(|r| r.code == code) {
            assert!(!network.takes(code, 0) && !network.takes(code, 1), "{code}");
        }
    }
}

/// TOTAL_ENERGY_LIMIT: from block 4,727,890 until 3.2.2, and never after.
pub fn total_energy_limit_is_of_the_past() {
    let network = Network::with([].into_iter(), &[]);
    for value in TO_LONG {
        assert!(network.takes(17, *value), "{value}");
    }
    for value in NOT_TO_LONG {
        assert!(!network.takes(17, *value), "{value}");
    }
    network.settings.save_latest_block_header_number(4_727_889);
    assert!(!network.takes(17, 1), "before the block");
    let network = Network::with(all_releases(), &[]);
    for value in TO_LONG {
        assert!(!network.takes(17, *value), "{value} after 3.2.2");
    }
}

/// CLOSE_EXCHANGE: one level at a time, never back.
pub fn the_exchange_closes_level_by_level() {
    let others = Network::with(all_releases().filter(|name| *name != "4.8.3"), &[]);
    assert!(!others.takes(101, 1), "before 4.8.3");
    for level in 0..=2 {
        let network = Network::with(["4.8.3"].into_iter(), &[("CLOSE_EXCHANGE", level)]);
        for value in [i64::MIN, -1, 0, 1, 2, 3, (1 << 32) + level + 1, i64::MAX] {
            let next = value == level + 1 && value <= 2;
            assert_eq!(network.takes(101, value), next, "{value} at {level}");
        }
    }
}

/// ALLOW_MARKET_TRANSACTION: `opened` and `closed` say whether 1 and 0 are good
/// once 4.8.1 has passed, where the chains part. Whether the market is open and
/// what else is set does not matter.
pub fn the_market(opened: bool, closed: bool) {
    for set in [&[][..], &[("ALLOW_MARKET_TRANSACTION", 1)], &[("UNFREEZE_DELAY_DAYS", 14)]] {
        let none = Network::with([].into_iter(), set);
        assert!(!none.takes(44, 1) && !none.takes(44, 0), "before 4.1");
        let before = Network::with(all_releases().filter(|name| *name != "4.8.1"), set);
        assert!(before.takes(44, 1), "from 4.1 on");
        assert!(!before.takes(44, 0), "before 4.8.1");
        let after = Network::with(all_releases(), set);
        assert_eq!(after.takes(44, 1), opened, "1 after 4.8.1");
        assert_eq!(after.takes(44, 0), closed, "0 after 4.8.1");
        for value in NOT_SWITCH {
            assert!(!before.takes(44, *value) && !after.takes(44, *value), "{value}");
        }
    }
}
