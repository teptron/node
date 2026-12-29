//! `dump-blocks` writes the blocks of the chain as they are stored, all that were asked
//! for, or fails.
// The private-network build does not run without a profile.
#![cfg(not(any(feature = "private-network", feature = "devnet-fast")))]

use std::path::Path;

use prost::Message as _;
use tron_chainbase::{CheckPointV2, CheckpointEntry};
use tron_node::OpenedStores;
use tron_types::{block_id_from_block, BlockId};

#[path = "support/replay.rs"]
mod support;
use support::{block, dump, frame};

/// Rows as they lie in the store of blocks and in the index.
fn store(data: &Path, blocks: &[(&BlockId, &[u8])], index: &[(i64, &[u8])]) {
    let stores = OpenedStores::open(data).unwrap();
    for (id, bytes) in blocks {
        stores.blocks.put(id.as_bytes(), bytes).unwrap();
    }
    for (number, id) in index {
        stores.block_index.put(&number.to_be_bytes(), id).unwrap();
    }
}

/// Block 1, and two blocks 2 on it in the order of their ids, each with a field that
/// decoding it loses.
fn chain() -> [(BlockId, Vec<u8>); 3] {
    let first = block(1, &BlockId::from_raw([0; 32]));
    let id = block_id_from_block(&first).unwrap();
    let mut second = [block(2, &id), block(2, &id)];
    second[1].block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += 3_000;
    second.sort_by_key(|block| *block_id_from_block(block).unwrap().as_bytes());
    let [low, high] = second;
    [first, low, high].map(|block| {
        let bytes = [&block.encode_to_vec()[..], &[0xa0, 0x01, 0x03]].concat();
        (block_id_from_block(&block).unwrap(), bytes)
    })
}

#[test]
fn the_blocks_of_the_index_are_written_as_they_are_stored() {
    let [one, low, high] = chain();
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let blocks = [&one, &low, &high].map(|(id, bytes)| (id, &bytes[..]));
    store(&data, &blocks, &[(1, one.0.as_bytes()), (2, low.0.as_bytes())]);
    let both = |second: &(BlockId, Vec<u8>)| [frame(&one.1), frame(&second.1)].concat();

    let (done, told, file) = dump(dir.path(), "1", "2");
    assert!(done && told.contains("dump-blocks: written=2 first=1 last=2"), "{told}");
    assert!(file == both(&low));

    // The change of branch a crash cut is finished first, or the index names the old one.
    let entry = CheckpointEntry {
        db_name: "block-index".into(),
        key: 2i64.to_be_bytes().to_vec(),
        value: Some(high.0.as_bytes().to_vec()),
    };
    CheckPointV2::new(&data).write(&[entry]).unwrap();
    let (done, told, file) = dump(dir.path(), "1", "2");
    assert!(done, "{told}");
    assert!(file == both(&high), "not the block of the index");

    // Nor is it known what the index lacks where the checkpoints cannot be looked at.
    std::fs::remove_dir(data.join("checkpoint")).unwrap();
    std::os::unix::fs::symlink(dir.path().join("nothing"), data.join("checkpoint")).unwrap();
    let (done, told, _) = dump(dir.path(), "1", "2");
    assert!(!done && told.contains("checkpoint recovery failed"), "{told}");
}

#[test]
fn a_range_that_cannot_be_written_whole_is_an_error() {
    let [one, low, high] = chain();
    let first = (&one.0, &one.1[..]);
    let ids = [one.0.as_bytes(), low.0.as_bytes()];
    // What is wrong with block 2, the blocks, its row in the index, and the word for it.
    let cases: [(&str, Vec<(&BlockId, &[u8])>, Option<&[u8]>, &str); 6] = [
        ("not there", vec![first], None, "not in the index"),
        ("without a body", vec![first], Some(ids[1]), "not stored"),
        ("a body that is no block", vec![first, (&low.0, &[0xff])], Some(ids[1]), "cannot be read"),
        ("the body of its rival", vec![first, (&low.0, &high.1)], Some(ids[1]), "is another block"),
        ("the index names block 1", vec![first, (&low.0, &low.1)], Some(ids[0]), "is of block 1"),
        ("half an id in the index", vec![first, (&low.0, &low.1)], Some(&ids[1][..16]), "block 2"),
    ];
    let mut wrong = Vec::new();
    for (what, blocks, second, word) in cases {
        let dir = tempfile::tempdir().unwrap();
        let index: Vec<(i64, &[u8])> = [Some((1, &ids[0][..])), second.map(|id| (2, id))].into_iter().flatten().collect();
        store(&dir.path().join("data"), &blocks, &index);
        let (done, told, _) = dump(dir.path(), "1", "2");
        if done || !told.contains("block 2") || !told.contains(word) {
            wrong.push(format!("{what}: success {done}: {told}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
