//! The commands on a stopped node take `database/` alone. While `checkpoint/` holds
//! writes the stores may lack, or cannot be looked at, they refuse.
// The private-network build has its own genesis and refuses to start without a profile.
#![cfg(not(any(feature = "private-network", feature = "devnet-fast")))]

use std::process::Command;
use tron_chainbase::{BlockIndexStore, BlockStore, CheckPointV2, DynamicPropertiesStore};
use tron_node::OpenedStores;
use tron_types::{block_id_from_block, genesis_block_id, Chain};

#[path = "support/replay.rs"]
#[allow(dead_code)]
mod support;

#[test]
fn a_database_with_checkpoints_left_is_not_pruned_or_copied() {
    let commands = [
        "export-snapshot --data-dir data --to out",
        "admin prune-before --data-dir data --before 3",
        "admin db lite --src data --dst out --recent-blocks 1",
    ];
    let mut wrong = Vec::new();
    let cases =
        ["nothing", "a link to a directory", "a manifest", "a file in place of the directory", "a link to nothing"];
    for left in cases {
        for command in commands {
            let dir = tempfile::tempdir().unwrap();
            let data = dir.path().join("data");
            let blocks = || {
                let stores = OpenedStores::open(&data).unwrap();
                (BlockStore::new(stores.blocks.clone()), BlockIndexStore::new(stores.block_index.clone()))
            };
            {
                let stores = OpenedStores::open(&data).unwrap();
                let (blocks, index) =
                    (BlockStore::new(stores.blocks.clone()), BlockIndexStore::new(stores.block_index.clone()));
                let mut parent = genesis_block_id(&Chain::Mainnet.genesis_inputs());
                index.put(&parent).unwrap();
                // A day apart: the next start needs none below the one before the last.
                for number in 1..=4 {
                    let mut block = support::block(number, &parent);
                    block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += number * 86_400_000;
                    parent = block_id_from_block(&block).unwrap();
                    blocks.put(&parent, &block).unwrap();
                    index.put(&parent).unwrap();
                }
                let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
                settings.save_latest_block_header_number(4);
                settings.save_latest_block_header_hash(parent.as_bytes());
                settings.save_latest_solidified_block_num(4);
            }
            match left {
                "a manifest" => drop(CheckPointV2::new(&data).write(&[]).unwrap()),
                "a file in place of the directory" => std::fs::write(data.join("checkpoint"), []).unwrap(),
                "a link to a directory" | "a link to nothing" => {
                    let target = dir.path().join("target");
                    std::os::unix::fs::symlink(&target, data.join("checkpoint")).unwrap();
                    if left == "a link to a directory" {
                        std::fs::create_dir(target).unwrap();
                    }
                }
                _ => {}
            }
            let done = Command::new(env!("CARGO_BIN_EXE_tron-node"))
                .args(command.split(' '))
                .current_dir(dir.path())
                .env("TRON_LOG_FILE", "off")
                .output()
                .unwrap();
            let told = String::from_utf8_lossy(&done.stderr).into_owned();
            let changed = dir.path().join("out").exists() || blocks().1.get(1).is_err();
            let as_expected = match left {
                "nothing" | "a link to a directory" => done.status.success() && changed,
                _ => !done.status.success() && !changed && told.contains("checkpoint"),
            };
            if !as_expected {
                wrong.push(format!("{command}, left {left}: {}, changed {changed}, {told}", done.status));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
