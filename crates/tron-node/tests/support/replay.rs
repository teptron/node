//! `replay-blocks` and `dump-blocks` run as the program they are, and blocks for them.
// Not every test needs all of it.
#![allow(dead_code)]

use std::path::Path;
use std::process::Command;

use hex_literal::hex;
use tron_proto::{block_header, Block, BlockHeader};
use tron_types::{sign_block, BlockId};

pub const WITNESS: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const WITNESS_KEY: [u8; 32] = hex!("1234567890123456789012345678901234567890123456789012345678901234");

/// Runs the replay of `file` on `dir`: did it succeed, and what did it say.
pub fn replay(dir: &Path, config: &str, file: &[u8], arguments: &[&str]) -> (bool, String) {
    std::fs::write(dir.join("node.toml"), config).unwrap();
    std::fs::write(dir.join("blocks"), file).unwrap();
    run(dir, &[&["replay-blocks", "--config", "node.toml", "--blocks", "blocks"], arguments].concat())
}

/// What a chain has from its genesis on, and a replay into an empty directory lacks: the witness of
/// [`block`] is on the schedule. No maintenance comes.
pub fn with_the_witness(dir: &Path) {
    let stores = tron_node::OpenedStores::open(&dir.join("data")).unwrap();
    let schedule = tron_chainbase::WitnessScheduleStore::new(stores.witness_schedule.clone());
    schedule.save_active(&[tron_crypto::address::Address::from_raw(WITNESS)]).unwrap();
    tron_chainbase::DynamicPropertiesStore::new(stores.dyn_props.clone()).save_next_maintenance_time(i64::MAX);
}

/// Runs the dump of `dir`'s blocks: did it succeed, what did it say, and the file.
pub fn dump(dir: &Path, from: &str, to: &str) -> (bool, String, Vec<u8>) {
    let (done, told) = run(dir, &["dump-blocks", "--out", "dump", "--from", from, "--to", to]);
    (done, told, std::fs::read(dir.join("dump")).unwrap_or_default())
}

fn run(dir: &Path, arguments: &[&str]) -> (bool, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_tron-node"));
    for name in ["CRITICAL_NOTIFY_URL", "CRITICAL_NOTIFY_SOCKET", "CRITICAL_NOTIFY_TOKEN"] {
        command.env_remove(name);
    }
    let done = command
        .args(arguments)
        .args(["--data-dir", "data"])
        .current_dir(dir)
        .env("TRON_LOG_FILE", "off")
        .output()
        .unwrap();
    let told = [done.stdout, done.stderr].concat();
    (done.status.success(), String::from_utf8_lossy(&told).into_owned())
}

/// A block as it lies in a file of blocks.
pub fn frame(bytes: &[u8]) -> Vec<u8> {
    [&(bytes.len() as i32).to_be_bytes()[..], bytes].concat()
}

/// Block `number` on `parent`, signed by the witness.
pub fn block(number: i64, parent: &BlockId) -> Block {
    let raw = block_header::Raw {
        number,
        parent_hash: parent.as_bytes().to_vec(),
        timestamp: 1_700_000_000_000 + number * 3_000,
        tx_trie_root: vec![0; 32],
        witness_address: WITNESS.to_vec(),
        version: 28,
        ..Default::default()
    };
    let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
    let mut block = Block { transactions: Vec::new(), block_header: Some(header) };
    sign_block(&mut block, &WITNESS_KEY).unwrap();
    block
}
