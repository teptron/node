use super::*;
use tron_chainbase::MemBackend;

/// Read out of java's constructor: the key, then the default as java writes it,
/// `long` and `int` by their width; `@name` is that setting of `committee`.
const JAVA: &str = include_str!("java-constructor.txt");
/// A database of Nile that java-tron made: the key and the row in hex.
const NILE: &str = include_str!("nile-properties.txt");

type Rows = BTreeMap<Vec<u8>, Vec<u8>>;
const GENESIS: i64 = 1_800_000_000_000;

fn lines(text: &'static str) -> impl Iterator<Item = (&'static str, &'static str)> {
    text.lines().map(|line| line.split_once('\t').expect("a key and a value"))
}
/// java's rows, each committee setting taken from `setting`.
fn java_rows(setting: impl Fn(&str) -> i64) -> Rows {
    lines(JAVA)
        .map(|(key, value)| {
            let (kind, value) = value.split_once(' ').unwrap();
            let number = || value.strip_prefix('@').map_or_else(|| value.parse().unwrap(), &setting);
            let value = match kind {
                "long" => number().to_be_bytes().to_vec(),
                "int" => (number() as i32).to_be_bytes().to_vec(),
                "text" => value.as_bytes().to_vec(),
                "hex" => hex::decode(value).unwrap(),
                other => panic!("{other}"),
            };
            (key.as_bytes().to_vec(), value)
        })
        .collect()
}
fn unset(name: &str) -> i64 {
    if name == "genesisTime" { GENESIS } else { 0 }
}
fn store(rows: &Rows) -> Arc<dyn KvBackend> {
    let store = MemBackend::new();
    for (key, value) in rows {
        store.put(key, value).unwrap();
    }
    Arc::new(store)
}
fn all(store: &Arc<dyn KvBackend>) -> Rows {
    store.scan_all().unwrap().into_iter().collect()
}
fn missing(stored: &Arc<dyn KvBackend>, c: &CommitteeConfig, fresh: bool) -> Rows {
    missing_rows(stored, c, GENESIS, fresh).unwrap()
}
/// The rows of a database after its first start.
fn begun(c: &CommitteeConfig) -> Rows {
    missing(&store(&Rows::new()), c, true)
}

#[test]
fn every_row_of_javas_constructor_has_its_key_and_bytes() {
    let ours: Rows = defaults(&CommitteeConfig::default(), GENESIS)
        .into_iter()
        .map(|(key, value)| (key.to_vec(), value))
        .collect();
    let java = java_rows(unset);
    assert_eq!(java.len(), 115);
    for (key, value) in &java {
        assert_eq!(ours.get(key), Some(value), "{}", String::from_utf8_lossy(key));
    }
    assert_eq!(ours.len(), java.len());
}

#[test]
fn each_committee_setting_goes_into_its_own_row() {
    let names: Vec<_> = lines(JAVA).filter_map(|(_, v)| v.strip_prefix("long @")).collect();
    let setting = |name: &str| match name {
        "genesisTime" => GENESIS,
        _ => 1_000 + names.iter().position(|n| *n == name).unwrap() as i64,
    };
    let told: serde_json::Map<_, _> = names
        .iter()
        .filter(|name| **name != "genesisTime")
        .map(|name| (name.to_string(), setting(name).into()))
        .collect();
    let committee: CommitteeConfig = serde_json::from_value(told.into()).unwrap();
    let mut java = java_rows(setting);
    java.insert(MEMO_FEE_HISTORY.to_vec(), format!("0:{}", setting("memoFee")).into_bytes());
    for (key, value) in defaults(&committee, GENESIS) {
        assert_eq!(java.get(key), Some(&value), "{}", String::from_utf8_lossy(key));
    }
}

#[test]
fn a_new_chain_has_javas_rows_the_marks_of_its_start_and_no_other() {
    let mut java = java_rows(unset);
    for mark in DONE_MARKS {
        java.insert(mark.to_vec(), long(1));
    }
    java.insert(b"VERSION_NUMBER".to_vec(), int(0));
    assert_eq!(begun(&CommitteeConfig::default()), java);
}

#[test]
fn a_second_start_writes_nothing() {
    for committee in [
        CommitteeConfig::default(),
        CommitteeConfig {
            allow_tvm_constantinople: 1,
            allow_new_reward: 1,
            allow_tvm_cancun: 1,
            memo_fee: 7,
            ..Default::default()
        },
    ] {
        let stored = store(&begun(&committee));
        assert_eq!(missing(&stored, &committee, true), Rows::new());
        assert_eq!(missing(&stored, &committee, false), Rows::new());
    }
}

#[test]
fn a_database_gets_only_the_rows_it_lacks() {
    let committee = CommitteeConfig::default();
    let full = begun(&committee);
    let mut some = full.clone();
    // Its own values stay, also where they are not java's defaults.
    some.insert(b"ENERGY_FEE".to_vec(), long(420));
    let gone = [&b"FREE_NET_LIMIT"[..], b"BLOCK_FILLED_SLOTS", b"state_flag"];
    for key in gone {
        some.remove(key);
    }
    let written = missing(&store(&some), &committee, false);
    let expected: Rows = gone.iter().map(|key| (key.to_vec(), full[*key].clone())).collect();
    assert_eq!(written, expected);
}

#[test]
fn a_database_of_javas_is_left_as_it_is() {
    let nile: Rows = lines(NILE).map(|(k, v)| (k.as_bytes().to_vec(), hex::decode(v).unwrap())).collect();
    // Every row of ours is there, in java's width.
    for (key, value) in defaults(&CommitteeConfig::default(), GENESIS) {
        let real = &nile[key];
        if key != keys::LATEST_BLOCK_HEADER_HASH && !key.ends_with(b"_HISTORY") {
            assert_eq!(real.len(), value.len(), "{}", String::from_utf8_lossy(key));
        }
    }
    let stored = store(&nile);
    assert_eq!(missing(&stored, &CommitteeConfig::default(), false), Rows::new());
    // java writes this setting at every start; here it is in force already.
    let committee = CommitteeConfig { allow_tvm_constantinople: 1, ..Default::default() };
    assert_eq!(missing(&stored, &committee, false), Rows::new());
}

#[test]
fn the_marks_of_a_foreign_database_do_not_claim_work_nobody_did() {
    let mut old = begun(&CommitteeConfig::default());
    for mark in DONE_MARKS {
        old.remove(mark);
    }
    let written = missing(&store(&old), &CommitteeConfig::default(), false);
    assert_eq!(written.len(), 5);
    assert!(written.values().all(|v| *v == long(0)));
    assert!(!written.contains_key(&b"TURKISH_KEY_MIGRATION_DONE"[..]));

    // One begun here by a build that wrote no marks has nothing to catch up on.
    old.insert(keys::GENESIS_BLOCK_TIMESTAMP.to_vec(), long(GENESIS));
    let written = missing(&store(&old), &CommitteeConfig::default(), false);
    assert_eq!(written, DONE_MARKS.iter().map(|mark| (mark.to_vec(), long(1))).collect());
}

#[test]
fn limits_of_energy_follow_the_limit_that_is_there() {
    let mut rows = begun(&CommitteeConfig::default());
    rows.insert(keys::TOTAL_ENERGY_LIMIT.to_vec(), long(180_000_000_000));
    rows.remove(keys::TOTAL_ENERGY_CURRENT_LIMIT);
    rows.remove(keys::TOTAL_ENERGY_TARGET_LIMIT);
    let written = missing(&store(&rows), &CommitteeConfig::default(), false);
    assert_eq!(written[keys::TOTAL_ENERGY_CURRENT_LIMIT], long(180_000_000_000));
    assert_eq!(written[keys::TOTAL_ENERGY_TARGET_LIMIT], long(12_500_000));

    // A limit written now sets the target as well, by the ratio that is there.
    rows.remove(keys::TOTAL_ENERGY_LIMIT);
    rows.insert(keys::TOTAL_ENERGY_CURRENT_LIMIT.to_vec(), long(1));
    rows.insert(keys::TOTAL_ENERGY_TARGET_LIMIT.to_vec(), long(2));
    rows.insert(keys::ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO.to_vec(), long(2_880));
    let written = missing(&store(&rows), &CommitteeConfig::default(), false);
    assert_eq!(written.len(), 2);
    assert_eq!(written[keys::TOTAL_ENERGY_LIMIT], long(50_000_000_000));
    assert_eq!(written[keys::TOTAL_ENERGY_TARGET_LIMIT], long(50_000_000_000 / 2_880));
}

#[test]
fn the_new_rewards_begin_with_the_current_cycle_only_if_the_configuration_starts_them() {
    let none = CommitteeConfig::default();
    assert_eq!(begun(&none)[NEW_REWARD_CYCLE], long(i64::MAX));
    for committee in [
        CommitteeConfig { allow_tvm_vote: 1, ..none.clone() },
        CommitteeConfig { allow_new_reward: 1, ..none.clone() },
        CommitteeConfig { allow_new_reward_algorithm: 1, ..none.clone() },
    ] {
        assert_eq!(begun(&committee)[NEW_REWARD_CYCLE], long(0));
        // Not in a chain that has the settings already.
        assert_eq!(missing(&store(&begun(&none)), &committee, false), Rows::new());
    }
}

#[test]
fn constantinople_of_the_configuration_allows_its_contract_type_at_every_start() {
    let none = CommitteeConfig::default();
    let committee = CommitteeConfig { allow_tvm_constantinople: 1, ..none.clone() };
    let later = missing(&store(&begun(&none)), &committee, false);
    assert_eq!(later.len(), 3);
    let first = begun(&committee);
    for (key, types) in [
        (AVAILABLE_CONTRACT_TYPE, [0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x7e, 0x01, 0x00]),
        (ACTIVE_DEFAULT_OPERATIONS, [0x7f, 0xff, 0x1f, 0xc0, 0x03, 0x3e, 0x01, 0x00]),
    ] {
        assert_eq!(first[key][..8], types);
        assert_eq!(first[key].len(), 32);
        assert_eq!(later[key], first[key]);
    }
    assert_eq!(later[ALLOW_TVM_CONSTANTINOPLE], long(1));
}

#[test]
fn a_setting_java_only_reads_has_a_row_only_where_a_chain_begins_with_it() {
    let committee = CommitteeConfig { allow_tvm_cancun: 1, ..Default::default() };
    let rows = begun(&committee);
    assert_eq!(rows[&b"ALLOW_TVM_CANCUN"[..]], long(1));
    assert_eq!(rows.len(), begun(&CommitteeConfig::default()).len() + 1);
    let stored = store(&begun(&CommitteeConfig::default()));
    assert_eq!(missing(&stored, &committee, false), Rows::new());
}

/// A chain begun here by a build that wrote fewer rows, opened by this one.
#[test]
fn a_chain_begun_with_fewer_rows_is_completed_once_and_its_state_hashed_anew() {
    let dir = tempfile::tempdir().unwrap();
    let stores = OpenedStores::open_tuned(dir.path(), 2, 32).unwrap();
    let accounts = AccountStore::new(stores.accounts.clone());
    let blackhole = Address::from_raw(tron_types::blackhole_address());
    let account = tron_proto::Account {
        address: blackhole.as_bytes().to_vec(),
        balance: i64::MIN,
        ..Default::default()
    };
    accounts.put(&blackhole, &account).unwrap();
    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    dp.save_genesis_block_timestamp(0);
    dp.save_latest_block_header_number(5);
    dp.save_latest_block_header_hash(&[7; 32]);
    dp.save_latest_solidified_block_num(3);
    let before = all(&stores.dyn_props);
    let hash = dir.path().join("commitment/db");
    std::fs::create_dir_all(&hash).unwrap();

    let start = || complete(&stores, dir.path(), &CommitteeConfig::default(), 0, false).unwrap();
    assert!(start() > 100);
    assert!(!hash.exists());
    let after = all(&stores.dyn_props);
    for (key, value) in &before {
        assert_eq!(after.get(key), Some(value), "{}", String::from_utf8_lossy(key));
    }
    let locked = accounts.get(&blackhole).unwrap().unwrap();
    assert_eq!(locked.balance, i64::MIN);
    let owner = locked.owner_permission.unwrap();
    assert_eq!((owner.permission_name.as_str(), owner.threshold, owner.id), ("owner", 1, 0));
    assert_eq!(owner.keys[0].address, [&[0x41][..], &[0; 20]].concat());

    std::fs::create_dir_all(&hash).unwrap();
    assert_eq!(start(), 0);
    assert!(hash.exists());
    assert_eq!(all(&stores.dyn_props), after);
}

/// A chain with blocks that lacks its final height has lost it: no start writes 0 in its place, nor anything else.
#[test]
fn a_lost_final_height_of_a_chain_with_blocks_is_no_zero() {
    let dir = tempfile::tempdir().unwrap();
    let stores = OpenedStores::open_tuned(dir.path(), 2, 32).unwrap();
    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    dp.save_latest_block_header_number(5);
    let before = all(&stores.dyn_props);
    for _ in 0..2 {
        let whole = complete(&stores, dir.path(), &CommitteeConfig::default(), 0, false).map(drop);
        for told in [whole, complete_final_height(&stores)] {
            assert!(matches!(&told, Err(StorageError::Incomplete(why)) if why.contains("the final height is lost")), "{told:?}");
        }
        assert_eq!(all(&stores.dyn_props), before);
    }
    // Before its first block a chain has none.
    dp.save_latest_block_header_number(0);
    complete_final_height(&stores).unwrap();
    assert_eq!(dp.latest_solidified_block_num(), Some(0));
}

#[test]
fn a_final_height_is_there_also_when_the_other_settings_cannot_be_completed() {
    let dir = tempfile::tempdir().unwrap();
    let stores = OpenedStores::open_tuned(dir.path(), 2, 32).unwrap();
    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let mut rows = all(&stores.dyn_props);
    complete_final_height(&stores).unwrap();
    rows.insert(keys::LATEST_SOLIDIFIED_BLOCK_NUM.to_vec(), vec![0; 8]);
    assert_eq!(all(&stores.dyn_props), rows);
    dp.save_latest_solidified_block_num(3);
    complete_final_height(&stores).unwrap();
    assert_eq!(dp.latest_solidified_block_num(), Some(3));
}
