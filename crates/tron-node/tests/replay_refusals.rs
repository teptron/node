//! What `replay-blocks` refuses, by its exit code: a database whose own checkpoint was
//! not recovered, and with `--verify` a file it could not apply to its end.
// The private-network build has its own genesis and refuses to start without a profile.
#![cfg(not(any(feature = "private-network", feature = "devnet-fast")))]

use prost::Message as _;
use tron_chainbase::{CheckPointV2, CheckpointEntry, DynamicPropertiesStore};
use tron_node::OpenedStores;
use tron_proto::{Block, BlockHeader};
use tron_types::{block_id_from_block, genesis_block_id, BlockId, Chain};

#[path = "support/replay.rs"]
mod support;
use support::{block, frame, replay, with_the_witness};

fn genesis(chain: Chain) -> BlockId {
    genesis_block_id(&chain.genesis_inputs())
}

/// What a crash left half written is finished first, or nothing is begun.
#[test]
fn a_checkpoint_that_is_not_recovered_ends_the_replay() {
    let entry = |store: &str| CheckpointEntry { db_name: store.into(), key: vec![1], value: Some(vec![2]) };
    for (what, store, cut) in [("a store not known", "unknown-store", false), ("a manifest cut short", "properties", true)] {
        for arguments in [&["--verify"][..], &[]] {
            let dir = tempfile::tempdir().unwrap();
            let checkpoints = CheckPointV2::new(&dir.path().join("data"));
            let id = checkpoints.write(&[entry(store)]).unwrap();
            if cut {
                let manifest = checkpoints.root_path().join(id.to_string());
                let bytes = std::fs::read(&manifest).unwrap();
                std::fs::write(&manifest, &bytes[..bytes.len() - 1]).unwrap();
            }
            let what = format!("{what}, {arguments:?}");
            let (done, told) = replay(dir.path(), "", &frame(&block(1, &genesis(Chain::Mainnet)).encode_to_vec()), arguments);
            assert!(!done && told.contains("checkpoint recovery failed"), "{what}: {told}");
            assert!(!told.contains("applied="), "{what}: {told}");
            assert_eq!(checkpoints.list().unwrap(), [id], "{what}: the manifest is kept");
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    // The third was written by an earlier build alone, which had another way of committing.
    let written = ["properties", "account-asset", "market_pair_to_price"];
    CheckPointV2::new(&data).write(&written.map(entry)).unwrap();
    let (done, told) = replay(dir.path(), "", &[], &["--verify"]);
    assert!(done, "{told}");
    let stores = OpenedStores::open(&data).unwrap();
    for store in [&stores.dyn_props, &stores.account_asset, &stores.market_pair_to_price] {
        assert_eq!(store.get(&[1]).unwrap(), Some(vec![2]));
    }
}

/// The checkpoint stays for a start without the setting.
#[test]
fn a_setting_that_is_gone_ends_the_replay_before_the_stores_are_opened() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let checkpoints = CheckPointV2::new(&data);
    let row = CheckpointEntry { db_name: "properties".into(), key: vec![1], value: Some(vec![2]) };
    let id = checkpoints.write(&[row]).unwrap();
    let (done, told) = replay(dir.path(), "[storage]\nsnapshotReorg = true", &[], &["--verify"]);
    assert!(!done && told.contains("storage.snapshot_reorg = true is not supported any more"), "{told}");
    assert_eq!(checkpoints.list().unwrap(), [id]);
    assert!(!data.join("database").exists());
}

/// One bit of the count makes three rows one. The two that were passed over would be lost
/// with the manifest.
#[test]
fn a_checkpoint_with_rows_that_are_not_counted_ends_the_replay() {
    let row = |key: u8| CheckpointEntry { db_name: "properties".into(), key: vec![key], value: Some(vec![9]) };
    let mut wrong = Vec::new();
    for whole_before in [0, 1] {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let checkpoints = CheckPointV2::new(&data);
        let mut ids: Vec<_> = (0..whole_before).map(|_| checkpoints.write(&[row(4)]).unwrap()).collect();
        ids.push(checkpoints.write(&[row(1), row(2), row(3)]).unwrap());
        let manifest = checkpoints.root_path().join(ids[whole_before].to_string());
        let mut bytes = std::fs::read(&manifest).unwrap();
        bytes[4] = 1;
        std::fs::write(&manifest, bytes).unwrap();
        let (done, told) = replay(dir.path(), "", &[], &["--verify"]);
        let stores = OpenedStores::open(&data).unwrap();
        let written: Vec<u8> = (1..=4).filter(|key| stores.dyn_props.get(&[*key]).unwrap().is_some()).collect();
        let left = checkpoints.list().unwrap();
        if done || !told.contains("checkpoint recovery failed") || !written.is_empty() || left != ids {
            wrong.push(format!("{whole_before} whole before: success {done}, written {written:?}, left {left:?}: {told}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A disk that is not mounted does not mean that there are no checkpoints.
#[test]
fn checkpoints_behind_a_link_are_recovered_or_end_the_replay() {
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let row = CheckpointEntry { db_name: "properties".into(), key: vec![1], value: Some(vec![2]) };
    CheckPointV2::new(&data).write(&[row]).unwrap();
    std::fs::rename(data.join("checkpoint"), dir.path().join("away")).unwrap();
    std::os::unix::fs::symlink(dir.path().join("target"), data.join("checkpoint")).unwrap();
    let (done, told) = replay(dir.path(), "", &[], &["--verify"]);
    assert!(!done && told.contains("checkpoint recovery failed"), "{told}");

    std::fs::rename(dir.path().join("away"), dir.path().join("target")).unwrap();
    let (done, told) = replay(dir.path(), "", &[], &["--verify"]);
    assert!(done, "{told}");
    assert_eq!(OpenedStores::open(&data).unwrap().dyn_props.get(&[1]).unwrap(), Some(vec![2]));
    assert!(CheckPointV2::new(&data).list().unwrap().is_empty());
}

/// Blocks up to the head the replay begins at are skipped, and only at the beginning of
/// the file.
#[test]
fn a_file_may_begin_below_the_head_and_then_goes_on_by_one() {
    let first = block(1, &genesis(Chain::Mainnet));
    let second = block(2, &block_id_from_block(&first).unwrap());
    let third = block(3, &block_id_from_block(&second).unwrap());
    let [one, two, three] = [first, second, third].map(|block| frame(&block.encode_to_vec()));
    let dir = tempfile::tempdir().unwrap();
    with_the_witness(dir.path());
    for (file, arguments, expected, words) in [
        ([&one[..], &two].concat(), &["--verify"][..], true, "replay-blocks: applied=2 head=2 (skipped=0)"),
        ([&one[..], &two].concat(), &["--verify"], true, "replay-blocks: applied=0 head=2 (skipped=2)"),
        // The head is at the limit already.
        (one.clone(), &["--verify", "--to", "2"], true, "replay-blocks: applied=0 head=2 (skipped=1)"),
        ([&one[..], &two].concat(), &["--verify", "--to", "3"], false, "the blocks end at 2, before block 3"),
        ([&two[..], &three, &two].concat(), &["--verify"], false, "stopped after 1 blocks, at head 3: block 2 comes after block 3"),
    ] {
        let (done, told) = replay(dir.path(), "", &file, arguments);
        assert!(done == expected && told.contains(words), "{words:?}, {arguments:?}: success {done}: {told}");
    }
}

/// With `--verify` success means that every block up to the limit or to the end of the
/// file was applied, each the next one, and that a limit given was reached. Without it
/// the replay stops where it cannot go on and says how far it came; a file that breaks
/// off is an error in both.
#[test]
fn a_verified_replay_succeeds_only_when_all_was_applied() {
    let first = block(1, &genesis(Chain::Mainnet));
    let second = block(2, &block_id_from_block(&first).unwrap());
    let mut forged = second.clone();
    forged.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += 3_000;
    // A header without its signed part has no number.
    let unsigned = BlockHeader { witness_signature: vec![1; 65], ..Default::default() };
    let numberless = Block { block_header: Some(unsigned), ..Default::default() };
    let rival = block(1, &BlockId::from_raw([4; 32]));
    let [one, two, forged, gap, numberless, rival] =
        [&first, &second, &forged, &block(9, &genesis(Chain::Mainnet)), &numberless, &rival].map(|block| frame(&block.encode_to_vec()));
    let foreign = frame(&block(1, &genesis(Chain::Nile)).encode_to_vec());
    let whole = [&one[..], &two].concat();
    let after_one = |more: &[u8]| [&one[..], more].concat();
    let too_large = (64 * 1024 * 1024 + 1i32).to_be_bytes();

    let summary = |applied: i64| format!("replay-blocks: applied={applied} head={applied} ");
    let stopped = |applied: i64, why: &str| format!("stopped after {applied} blocks, at head {applied}: {why}");
    let unreadable = after_one(&frame(&[0xff]));
    let cut = after_one(&two[..two.len() - 1]);

    // What the file is, its bytes, the arguments, whether it succeeds, and what it says.
    let cases: Vec<(&str, Vec<u8>, &[&str], bool, String)> = vec![
        ("no blocks", vec![], &["--verify"], true, summary(0)),
        ("whole", whole.clone(), &["--verify"], true, summary(2)),
        ("up to its last block", whole.clone(), &["--verify", "--to", "2"], true, summary(2)),
        ("up to a block inside it", whole.clone(), &["--verify", "--to", "1"], true, summary(1)),
        ("up to a block below it", whole.clone(), &["--verify", "--to", "0"], true, summary(0)),
        ("ended by an empty frame", [&whole[..], &[0; 4]].concat(), &["--verify"], true, summary(2)),
        (
            "an empty frame inside it",
            [&one[..], &[0; 4], &two].concat(),
            &["--verify"],
            false,
            stopped(1, "an empty frame"),
        ),
        ("not a block", frame(&[0xff]), &["--verify", "--to", "1"], false, stopped(0, "a block that cannot be read")),
        ("not a block after a good one", unreadable.clone(), &["--verify"], false, stopped(1, "a block that cannot be read")),
        ("a frame too large", after_one(&too_large), &["--verify"], false, stopped(1, "a frame of")),
        ("a negative length", after_one(&(-1i32).to_be_bytes()), &["--verify"], false, stopped(1, "a frame of")),
        ("a block that is not signed so", after_one(&forged), &["--verify"], false, stopped(1, "block 2 not applied")),
        ("a block without a number", after_one(&numberless), &["--verify"], false, stopped(1, "a block without a number")),
        ("a gap", after_one(&gap), &["--verify"], false, stopped(1, "block 9 comes after block 1")),
        ("a gap before the first block", gap.clone(), &["--verify"], false, stopped(0, "block 9 comes after block 0")),
        ("the first block of another chain", foreign, &["--verify"], false, stopped(0, "block 1 is not on the genesis block of `mainnet`")),
        ("a gap over the limit", after_one(&gap), &["--verify", "--to", "5"], false, stopped(1, "block 9 comes after block 1")),
        ("a block twice", after_one(&one), &["--verify"], false, stopped(1, "block 1 comes after block 1")),
        ("back to another block", [&whole[..], &rival].concat(), &["--verify"], false, stopped(2, "block 1 comes after block 2")),
        ("no blocks up to a limit", vec![], &["--verify", "--to", "1"], false, stopped(0, "the blocks end at 0")),
        ("ended before the limit", one.clone(), &["--verify", "--to", "2"], false, stopped(1, "the blocks end at 1")),
        (
            "ended before the limit by an empty frame",
            after_one(&[0; 4]),
            &["--verify", "--to", "2"],
            false,
            stopped(1, "the blocks end at 1"),
        ),
        ("ended before the limit, not verified", one.clone(), &["--to", "2"], true, summary(1)),
        ("cut in a length", after_one(&two[..2]), &["--verify"], false, "truncated frame length".into()),
        ("cut in a block", cut.clone(), &["--verify"], false, "block file: ".into()),
        ("not a block, not verified", unreadable, &[], true, summary(1)),
        ("not applied, not verified", after_one(&forged), &[], true, summary(1)),
        ("cut in a block, not verified", cut, &[], false, "block file: ".into()),
    ];
    let mut wrong = Vec::new();
    for (what, file, arguments, expected, words) in cases {
        let dir = tempfile::tempdir().unwrap();
        with_the_witness(dir.path());
        let (done, told) = replay(dir.path(), "", &file, arguments);
        if done != expected || !told.contains(&words) {
            wrong.push(format!("{what}, {arguments:?}: success {done}, not {words:?}: {told}"));
        }
        // What was applied before a fault stays.
        if what == "a block that is not signed so" {
            let stores = OpenedStores::open(&dir.path().join("data")).unwrap();
            let head = DynamicPropertiesStore::new(stores.dyn_props.clone()).latest_block_header_number();
            assert_eq!(head, Some(1), "{what}");
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
