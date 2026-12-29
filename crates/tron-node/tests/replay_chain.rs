//! `replay-blocks` on the database of another chain than the configured one. The chain
//! is the process's, so the program itself is run.
// The private-network build has its own genesis and no public chain.
#![cfg(not(any(feature = "private-network", feature = "devnet-fast")))]

use std::path::Path;
use std::sync::Arc;

use prost::Message as _;
use tron_chainbase::{
    dynamic_properties_keys as keys, BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, WitnessScheduleStore,
};
use tron_crypto::address::Address;
use tron_node::OpenedStores;
use tron_types::{block_id_from_block, genesis_block_id, Chain};

#[path = "support/replay.rs"]
mod support;
use support::{block, frame, replay, WITNESS};

/// A chain's genesis block and one block over it. The statistics of the forks are
/// missing, so that a start would seed them.
fn seed(data: &Path, chain: Chain) {
    let stores = OpenedStores::open(data).unwrap();
    let inputs = chain.genesis_inputs();
    let genesis = genesis_block_id(&inputs);
    let first = block(1, &genesis);
    let id = block_id_from_block(&first).unwrap();
    let blocks = BlockStore::new(stores.blocks.clone());
    let index = BlockIndexStore::new(stores.block_index.clone());
    for (id, block) in [(genesis, tron_types::build_genesis_block(&inputs)), (id, first)] {
        blocks.put(&id, &block).unwrap();
        index.put(&id).unwrap();
    }
    WitnessScheduleStore::new(stores.witness_schedule.clone()).save_active(&[Address::from_raw(WITNESS)]).unwrap();
    let properties = DynamicPropertiesStore::new(stores.dyn_props.clone());
    properties.save_latest_block_header_number(1);
    properties.save_latest_block_header_hash(id.as_bytes());
    properties.save_latest_block_header_timestamp(1_700_000_003_000);
    properties.save_latest_solidified_block_num(0);
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

fn rows(data: &Path) -> [Rows; 4] {
    let stores = OpenedStores::open(data).unwrap();
    [&stores.dyn_props, &stores.block_index, &stores.blocks, &stores.witness_schedule]
        .map(|store| store.scan_all().unwrap())
}

#[test]
fn a_database_is_replayed_by_the_rules_of_its_own_chain_only() {
    for stored in [Chain::Mainnet, Chain::Nile] {
        for configured in [Chain::Nile, Chain::Mainnet] {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("data");
            seed(&data, stored);
            let before = rows(&data);
            let config = format!("chain = \"{}\"", configured.name());
            let what = format!("{stored:?} replayed as {configured:?}");
            for arguments in [&["--verify"][..], &[]] {
                let (done, told) = replay(dir.path(), &config, &[], arguments);
                assert_eq!(done, stored == configured, "{what}: {told}");
                if done {
                    assert!(told.contains("replay-blocks: applied=0 head=1"), "{what}: {told}");
                } else {
                    let why = format!("but `chain` is `{}`", configured.name());
                    assert!(told.contains(&why), "{what}: {told}");
                    assert!(rows(&data) == before, "{what}: the database was written to");
                }
            }
            if stored == configured {
                assert!(rows(&data) != before, "{what}: nothing would have been written: no test of anything");
            }
        }
    }
}

/// Whose chain it is only the genesis block tells. Where it is not in the index there
/// may be nothing else: no head, no blocks, no index.
#[test]
fn a_chain_without_its_genesis_block_is_of_no_known_chain() {
    let no_head = |stores: &OpenedStores| {
        stores.dyn_props.delete(keys::LATEST_BLOCK_HEADER_HASH).unwrap();
        stores.dyn_props.delete(keys::LATEST_BLOCK_HEADER_NUMBER).unwrap();
    };
    let no_rows = |store: &Arc<dyn KvBackend>| {
        for (key, _) in store.scan_all().unwrap() {
            store.delete(&key).unwrap();
        }
    };
    let genesis = genesis_block_id(&Chain::Nile.genesis_inputs());
    let of_genesis = |key: &[u8]| key == genesis.as_bytes();
    // What is left of a database of Nile, and whether Nile may begin in it.
    type Cut<'a> = &'a dyn Fn(&OpenedStores);
    let cases: [(&str, Cut, bool); 5] = [
        ("a head and its blocks", &|_| {}, false),
        ("a head alone", &|stores| no_rows(&stores.blocks), false),
        ("blocks alone", &|stores| {
            no_head(stores);
            no_rows(&stores.block_index);
        }, false),
        ("an index alone", &|stores| {
            no_head(stores);
            no_rows(&stores.blocks);
        }, false),
        // As a first start leaves it that was cut before the index.
        ("the genesis block alone", &|stores| {
            no_head(stores);
            no_rows(&stores.block_index);
            for (key, _) in stores.blocks.scan_all().unwrap() {
                if !of_genesis(&key) {
                    stores.blocks.delete(&key).unwrap();
                }
            }
        }, true),
    ];
    let mut wrong = Vec::new();
    for (left, cut, may_begin) in cases {
        for configured in [Chain::Mainnet, Chain::Nile] {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("data");
            seed(&data, Chain::Nile);
            {
                let stores = OpenedStores::open(&data).unwrap();
                stores.block_index.delete(&0i64.to_be_bytes()).unwrap();
                cut(&stores);
            }
            let before = rows(&data);
            let expected = may_begin && configured == Chain::Nile;
            let (done, told) = replay(dir.path(), &format!("chain = \"{}\"", configured.name()), &[], &["--verify"]);
            let same = rows(&data) == before;
            if done != expected || !(done || same) {
                wrong.push(format!("{left}, {configured:?}: success {done}, unchanged {same}: {told}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A replay into an empty database begins its chain: from then on it is known whose it is.
#[test]
fn an_empty_database_becomes_one_of_the_chain_replayed_into_it() {
    for (chain, other) in [(Chain::Mainnet, Chain::Nile), (Chain::Nile, Chain::Mainnet)] {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let of = |chain: Chain| format!("chain = \"{}\"", chain.name());
        let inputs = chain.genesis_inputs();
        let genesis = genesis_block_id(&inputs);
        let first = frame(&block(1, &genesis).encode_to_vec());

        let (done, told) = replay(dir.path(), &of(other), &first, &["--verify"]);
        assert!(!done && told.contains("is not on the genesis block"), "{chain:?}: {told}");
        let [_, index, blocks, _] = rows(&data);
        assert!(index.is_empty() && blocks.is_empty(), "{chain:?}: a block of another chain begins nothing");

        let (done, told) = replay(dir.path(), &of(chain), &first, &["--verify"]);
        assert!(done && told.contains("applied=1 head=1"), "{chain:?}: {told}");
        let left = tron_chainbase::CheckPointV2::new(&data).list().unwrap();
        assert!(left.is_empty(), "{chain:?}: a replay leaves the stores whole: {left:?}");
        let [_, index, blocks, _] = rows(&data);
        assert_eq!(index[0], (0i64.to_be_bytes().to_vec(), genesis.as_bytes().to_vec()), "{chain:?}");
        let row = tron_types::wire::encode_block(&tron_types::build_genesis_block(&inputs));
        assert!(blocks[0] == (genesis.as_bytes().to_vec(), row), "{chain:?}");

        let (done, told) = replay(dir.path(), &of(chain), &first, &["--verify"]);
        assert!(done && told.contains("applied=0 head=1 (skipped=1)"), "{chain:?}: {told}");
        let (done, told) = replay(dir.path(), &of(other), &[], &["--verify"]);
        assert!(!done && told.contains("holds a chain with genesis"), "{chain:?}: {told}");
    }
}

/// A database with nothing in it is of no chain yet.
#[test]
fn an_empty_database_is_taken_for_either_chain() {
    for chain in [Chain::Mainnet, Chain::Nile] {
        let dir = tempfile::tempdir().unwrap();
        let (done, told) = replay(dir.path(), &format!("chain = \"{}\"", chain.name()), &[], &["--verify"]);
        assert!(done && told.contains("replay-blocks: applied=0 head=0"), "{chain:?}: {told}");
    }
}
