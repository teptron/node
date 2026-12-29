//! Which transactions the chain has is known after a start whatever is left on disk, and
//! without the index of transactions as well.

// The private-network build refuses to start without a private profile, and the
// devnet build with anything but the settings of its devnet.
#![cfg(not(any(feature = "private-network", feature = "devnet-fast")))]

use std::path::Path;
use std::sync::Arc;

use hex_literal::hex;
use prost::Message as _;
use tron_chainbase::{
    AccountStore, BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, MemBackend, RocksDbBackend,
};
use tron_crypto::address::Address;
use tron_node::{NodeConfig, OpenedStores};
use tron_proto::transaction::{contract::ContractType, Contract, Raw};
use tron_proto::{block_header, Account, Block, BlockHeader, Transaction, TransferContract};
use tron_types::BlockId;

const ALICE: [u8; 21] = hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");
const ALICE_PRIV: [u8; 32] = hex!("1234567890123456789012345678901234567890123456789012345678901234");
const HOUR: i64 = 3_600_000;

fn now_ms() -> i64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
}

fn block(parent: [u8; 32], number: i64, time: i64, transactions: Vec<Transaction>) -> (Block, BlockId) {
    let raw = block_header::Raw {
        number,
        timestamp: time,
        parent_hash: parent.to_vec(),
        tx_trie_root: tron_types::calc_tx_trie_root(&transactions).map(|root| root.to_vec()).unwrap_or_default(),
        witness_address: ALICE.to_vec(),
        version: 28,
        ..Default::default()
    };
    let mut block = Block { transactions, block_header: Some(BlockHeader { raw_data: Some(raw), ..Default::default() }) };
    tron_types::sign_block(&mut block, &ALICE_PRIV).unwrap();
    let id = tron_types::block_id_from_block(&block).unwrap();
    (block, id)
}

/// ALICE pays somebody `amount` with a reference to block `first`.
fn payment(first: &BlockId, amount: i64, expiration: i64) -> Transaction {
    let value = TransferContract { owner_address: ALICE.to_vec(), to_address: [0x41; 21].to_vec(), amount }.encode_to_vec();
    let contract = Contract {
        r#type: ContractType::TransferContract as i32,
        parameter: Some(prost_types::Any { type_url: "type.googleapis.com/protocol.TransferContract".into(), value }),
        ..Default::default()
    };
    let raw = Raw {
        ref_block_bytes: (first.num() as u16).to_be_bytes().to_vec(),
        ref_block_hash: first.as_bytes()[8..16].to_vec(),
        contract: vec![contract],
        timestamp: expiration - HOUR,
        expiration,
        ..Default::default()
    };
    let mut tx = Transaction { raw_data: Some(raw), ..Default::default() };
    tron_types::sign_transaction(&mut tx, &ALICE_PRIV).unwrap();
    tx
}

/// The block every chain of these tests stands on: that of the network the node is for by itself.
fn genesis() -> BlockId {
    tron_types::genesis_block_id(&NodeConfig::default().chain.chain().genesis_inputs())
}

fn id_of(tx: &Transaction) -> [u8; 32] {
    tron_types::tx_id(tx).unwrap()
}

/// What a chain has before its first block, and a replay into an empty directory lacks: ALICE can pay and
/// is on the schedule, and there is a time that is not a day before that of the transactions.
fn with_a_state(data: &Path, time: i64) {
    let stores = open(data);
    let account = Account { address: ALICE.to_vec(), balance: 1_000_000_000, ..Default::default() };
    AccountStore::new(stores.accounts.clone()).put(&Address::from_raw(ALICE), &account).unwrap();
    tron_chainbase::WitnessScheduleStore::new(stores.witness_schedule.clone()).save_active(&[Address::from_raw(ALICE)]).unwrap();
    let settings = DynamicPropertiesStore::new(stores.dyn_props.clone());
    settings.save_next_maintenance_time(i64::MAX);
    settings.save_latest_block_header_timestamp(time);
}

/// The stores keep themselves open in this process otherwise.
fn no_store_for_good() {
    tron_chainbase::set_account_asset_backend(Arc::new(MemBackend::default()));
}

fn open(data: &Path) -> OpenedStores {
    OpenedStores::open_tuned(data, 1, 32).unwrap()
}

/// The chain stands on `blocks`, and nobody has entered their transactions.
fn stand_on(stores: &OpenedStores, blocks: &[(Block, BlockId)], last_final: i64) {
    for (block, id) in blocks {
        BlockStore::new(stores.blocks.clone()).put(id, block).unwrap();
        BlockIndexStore::new(stores.block_index.clone()).put(id).unwrap();
    }
    let (block, id) = blocks.last().unwrap();
    let state = DynamicPropertiesStore::new(stores.dyn_props.clone());
    state.save_latest_block_header_number(id.num() as i64);
    state.save_latest_block_header_hash(id.as_bytes());
    state.save_latest_block_header_timestamp(tron_types::wire::block_time(block));
    state.save_latest_solidified_block_num(last_final);
    let account = Account { address: ALICE.to_vec(), balance: 1_000_000_000, ..Default::default() };
    AccountStore::new(stores.accounts.clone()).put(&Address::from_raw(ALICE), &account).unwrap();
}

async fn answers(address: std::net::SocketAddr) -> bool {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let Ok(mut stream) = tokio::net::TcpStream::connect(address).await else { return false };
    let asked = b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 47\r\nConnection: close\r\n\r\n\
        {\"jsonrpc\":\"2.0\",\"method\":\"eth_chainId\",\"id\":1}";
    let mut answer = Vec::new();
    stream.write_all(asked).await.is_ok() && stream.read_to_end(&mut answer).await.is_ok() && !answer.is_empty()
}

/// A node stopped as soon as it answers, without an index of transactions. Told to stop before,
/// it would end before it looks at its chain.
fn run(data: &Path) -> Result<(), String> {
    let mut config = NodeConfig { data_dir: data.to_path_buf(), ..Default::default() };
    config.storage.write_buffer_size_mb = 1;
    config.storage.max_open_files = 32;
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    config.rpc.host = "127.0.0.1".into();
    config.rpc.port = free.port();
    config.p2p.disabled = true;
    config.metrics.disabled = true;
    config.grpc.disabled = true;
    config.http.disabled = true;
    assert!(!config.index.enable);
    let shutdown = tron_node::ShutdownSignal::new();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let ended = runtime.block_on(async {
        let node = tokio::spawn(tron_node::run(config, shutdown.clone()));
        while !node.is_finished() && !answers(free).await {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        shutdown.shutdown();
        node.await.unwrap()
    });
    drop(runtime);
    ended.map_err(|e| e.to_string())
}

/// Rows lost in a crash, or never written, or of a branch that was left: the start writes
/// them, and before the pool is restored. What is in the chain leaves the disk; another
/// that is good stays. With a block of the day missing the node does not start.
#[test]
fn a_start_knows_the_transactions_before_the_pool_is_restored() {
    no_store_for_good();
    let base = now_ms() / 3_000 * 3_000 - 60_000;
    for stale in [None, Some(1i64), Some(9)] {
        let dir = tempfile::tempdir().unwrap();
        run(dir.path()).expect("a new chain");
        let (first, first_id) = block(*genesis().as_bytes(), 1, base, vec![]);
        let (paid, waiting) = (payment(&first_id, 5, base + HOUR), payment(&first_id, 6, base + HOUR));
        let (second, second_id) = block(*first_id.as_bytes(), 2, base + 3_000, vec![paid.clone()]);
        let (third, third_id) = block(*second_id.as_bytes(), 3, base + 6_000, vec![]);
        {
            let stores = open(dir.path());
            stand_on(&stores, &[(first, first_id), (second, second_id), (third, third_id)], 1);
            for tx in [&paid, &waiting] {
                stores.mempool.put(&id_of(tx), &tx.encode_to_vec()).unwrap();
            }
            if let Some(height) = stale {
                stores.transactions.put(&id_of(&paid), &height.to_be_bytes()).unwrap();
            }
        }
        run(dir.path()).expect("the next start");
        {
            let stores = open(dir.path());
            let left = [&paid, &waiting].map(|tx| stores.mempool.contains(&id_of(tx)).unwrap());
            assert_eq!(left, [false, true], "on disk: the one in block 2, the other; its row was {stale:?}");
            // What the answer by id is found with.
            assert_eq!(stores.transactions.get(&id_of(&paid)).unwrap(), Some(2i64.to_be_bytes().to_vec()));
            let state = DynamicPropertiesStore::new(stores.dyn_props.clone());
            let chain = stores.chain_transactions();
            assert_eq!(chain.has(&state, &[id_of(&waiting), id_of(&paid)]), Ok(Some(id_of(&paid))));
            BlockIndexStore::new(stores.block_index.clone()).delete(2).unwrap();
        }
        let why = run(dir.path()).expect_err("block 2 is missing");
        assert!(why.contains("block 2 ") && why.contains("snapshot"), "{why}");
    }
}

/// Everything is entered and the index is whole, but a block of the day has no body: the
/// start says so, and not the first question about one of its transactions.
#[test]
fn a_start_misses_a_body_with_nothing_to_enter() {
    no_store_for_good();
    let dir = tempfile::tempdir().unwrap();
    run(dir.path()).expect("a new chain");
    let base = now_ms() / 3_000 * 3_000 - 60_000;
    let mut blocks: Vec<(Block, BlockId)> = Vec::new();
    for number in 1..=4 {
        let parent = *blocks.last().map_or(genesis(), |(_, id)| *id).as_bytes();
        blocks.push(block(parent, number, base + number * 3_000, vec![]));
    }
    let second = blocks[1].clone();
    stand_on(&open(dir.path()), &blocks, 1);
    run(dir.path()).expect("a start that enters them");
    BlockStore::new(open(dir.path()).blocks.clone()).delete(&second.1).unwrap();
    let why = run(dir.path()).expect_err("block 2 has no body");
    assert!(why.contains("block 2 ") && why.contains("snapshot"), "{why}");
    BlockStore::new(open(dir.path()).blocks.clone()).put(&second.1, &second.0).unwrap();
    run(dir.path()).expect("the body is back");
}

/// The body of block 2 has lost its payment and kept its header: nobody is told that the
/// payment is not there, and the next start names the block.
#[test]
fn a_start_finds_a_body_that_lost_its_payment() {
    no_store_for_good();
    let dir = tempfile::tempdir().unwrap();
    run(dir.path()).expect("a new chain");
    let base = now_ms() / 3_000 * 3_000 - 60_000;
    let first = block(*genesis().as_bytes(), 1, base, vec![]);
    let paid = payment(&first.1, 5, base + HOUR);
    let second = block(*first.1.as_bytes(), 2, base + 3_000, vec![paid.clone()]);
    let third = block(*second.1.as_bytes(), 3, base + 6_000, vec![]);
    stand_on(&open(dir.path()), &[first, second.clone(), third], 1);
    run(dir.path()).expect("a start that enters them");
    {
        let stores = open(dir.path());
        let state = DynamicPropertiesStore::new(stores.dyn_props.clone());
        let chain = stores.chain_transactions();
        assert_eq!(chain.has(&state, &[id_of(&paid)]), Ok(Some(id_of(&paid))));
        let mut lost = second.0.clone();
        lost.transactions.clear();
        BlockStore::new(stores.blocks.clone()).put(&second.1, &lost).unwrap();
        let answer = chain.has(&state, &[id_of(&paid)]);
        assert!(answer.as_ref().is_err_and(|e| e.is_store_failure()), "{answer:?}");
    }
    let why = run(dir.path()).expect_err("block 2 has no payment");
    assert!(why.contains("block 2 "), "{why}");
}

/// 66,536 empty blocks, one in three seconds; the final one is 29,000.
fn long_chain(stores: &OpenedStores) -> DynamicPropertiesStore {
    let head = 66_536;
    let mut last = BlockId::from_raw([0; 32]);
    for number in 1..=head {
        last = bare(stores, last, number, 0);
        BlockIndexStore::new(stores.block_index.clone()).put(&last).unwrap();
    }
    let state = DynamicPropertiesStore::new(stores.dyn_props.clone());
    state.save_latest_block_header_number(head);
    state.save_latest_block_header_timestamp(1_700_000_000_000 + head * 3_000);
    state.save_latest_block_header_hash(last.as_bytes());
    state.save_latest_solidified_block_num(29_000);
    state
}

/// An empty block, stored and not named, made `late` ms after its time.
fn bare(stores: &OpenedStores, parent: BlockId, number: i64, late: i64) -> BlockId {
    let raw = block_header::Raw {
        number,
        timestamp: 1_700_000_000_000 + number * 3_000 + late,
        parent_hash: parent.as_bytes().to_vec(),
        ..Default::default()
    };
    let block = Block { block_header: Some(BlockHeader { raw_data: Some(raw), ..Default::default() }), ..Default::default() };
    let id = tron_types::block_id_from_block(&block).unwrap();
    BlockStore::new(stores.blocks.clone()).put(&id, &block).unwrap();
    id
}

/// Keeps 65,536 blocks and deletes them by the hundred.
fn pruner(data: &Path, name: &str, stores: &OpenedStores) -> tron_node::history_pruning::HistoryPruner {
    let log = tron_node::firehose::FirehoseWriter::open(
        data.join(format!("{name}-firehose")),
        u64::MAX,
        stores.blocks.clone(),
        stores.block_index.clone(),
        stores.transaction_ret.clone(),
        stores.dyn_props.clone(),
    )
    .unwrap();
    let config = tron_node::config::HistoryPruningConfig {
        enable: true,
        retain_blocks: 65_536,
        batch_blocks: 100,
        ..Default::default()
    };
    tron_node::history_pruning::HistoryPruner::open(&data.join(name), config, stores, Arc::new(log)).unwrap()
}

/// How far is deleted hangs on the times of a few blocks. Another block is named in the
/// place of one of them, good in itself: nothing is deleted until the name is right again.
#[test]
fn deletion_asks_blocks_of_the_chain_alone() {
    no_store_for_good();
    let dir = tempfile::tempdir().unwrap();
    let stores = open(dir.path());
    let state = long_chain(&stores);
    let chain = stores.chain_transactions();
    let index = BlockIndexStore::new(stores.block_index.clone());
    let mut wrong = Vec::new();
    // The final one, the first one, the middle where the search begins, the one it finds and
    // the one above that.
    for height in [29_000, 1, 14_500, 200, 201] {
        for late in [-1, 1, 3_000_000] {
            let name = index.get(height).unwrap();
            let parent = if height == 1 { BlockId::from_raw([0; 32]) } else { index.get(height - 1).unwrap() };
            index.put(&bare(&stores, parent, height, late)).unwrap();
            let pruner = pruner(dir.path(), &format!("pruning-{height}-{late}"), &stores);
            let answer = pruner.begin_pass();
            if answer.is_ok() || pruner.control.floor() != 1 {
                wrong.push((height, late, answer, chain.oldest_needed(&state)));
            }
            index.put(&name).unwrap();
        }
    }
    assert!(wrong.is_empty(), "(height, how late the other block is, the boundary, the oldest needed): {wrong:#?}");
    // The number of the last block is right and its id is not. The next block has its name
    // already, and follows the one at that height.
    let last = index.get(66_536).unwrap();
    index.put(&bare(&stores, last, 66_537, 0)).unwrap();
    for id in [index.get(66_535).unwrap().as_bytes().to_vec(), index.get(66_537).unwrap().as_bytes().to_vec(), vec![0]] {
        stores.dyn_props.put(tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH, &id).unwrap();
        let pruner = pruner(dir.path(), &format!("pruning-{}-{}", id.len(), id[id.len() - 1]), &stores);
        let answer = pruner.begin_pass();
        assert!(answer.is_err(), "{}: {answer:?}", hex::encode(&id));
        assert_eq!((pruner.control.floor(), pruner.prune_batch(1)), (1, Ok(0)));
    }
    state.save_latest_block_header_hash(last.as_bytes());
    let pruner = pruner(dir.path(), "pruning", &stores);
    assert_eq!(pruner.begin_pass(), Ok(101));
    while pruner.prune_batch(101).unwrap() > 0 {}
    chain.complete(&state).expect("the next start");
}

/// Blocks go on and none becomes final: what the next start needs is not deleted, however
/// many blocks came since. Once blocks are final again the deletion goes on.
#[test]
fn deletion_waits_for_the_final_block() {
    no_store_for_good();
    let dir = tempfile::tempdir().unwrap();
    let stores = open(dir.path());
    let state = long_chain(&stores);
    let chain = stores.chain_transactions();
    assert_eq!(chain.oldest_needed(&state), Ok(Some(200)), "28,800 blocks before the final one");
    let pruner = pruner(dir.path(), "pruning", &stores);
    let lowest = || BlockIndexStore::new(stores.block_index.clone()).lowest().unwrap();
    // By the number of blocks alone everything below 1001 could go.
    for (last_final, kept_from) in [(29_000, 101), (29_350, 501), (29_350, 501), (66_000, 1_001)] {
        state.save_latest_solidified_block_num(last_final);
        let floor = pruner.begin_pass().unwrap();
        while pruner.prune_batch(floor).unwrap() > 0 {}
        assert_eq!((floor, lowest()), (kept_from, Some(kept_from)), "final: {last_final}");
        chain.complete(&state).expect("the next start");
    }
}

/// A replay has no index and no pool. It refuses a block that repeats a transaction, of
/// the block just before it as well, whose commit may still be under way.
#[test]
fn a_replay_enters_and_asks_for_the_transactions() {
    no_store_for_good();
    let base = 1_700_000_000_000;
    for pipelined in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let mut config = NodeConfig { data_dir: data.clone(), ..Default::default() };
        config.storage.write_buffer_size_mb = 1;
        config.storage.max_open_files = 32;
        config.vm.pipelined_apply = pipelined;
        with_a_state(&data, base - 3_000);
        let (first, first_id) = block(*genesis().as_bytes(), 1, base, vec![]);
        let paid = payment(&first_id, 5, base + HOUR);
        let (second, second_id) = block(*first_id.as_bytes(), 2, base + 3_000, vec![paid.clone()]);
        let (repeat, _) = block(*second_id.as_bytes(), 3, base + 6_000, vec![paid.clone()]);
        let (third, third_id) = block(*second_id.as_bytes(), 3, base + 9_000, vec![]);
        let another = payment(&first_id, 6, base + HOUR);
        let (fourth, fourth_id) = block(*third_id.as_bytes(), 4, base + 12_000, vec![another]);
        let (repeat_later, _) = block(*fourth_id.as_bytes(), 5, base + 15_000, vec![paid.clone()]);
        let replayed = |blocks: &[&Block]| {
            let file = dir.path().join("blocks");
            let frames: Vec<u8> = blocks
                .iter()
                .flat_map(|block| {
                    let bytes = block.encode_to_vec();
                    [(bytes.len() as i32).to_be_bytes().to_vec(), bytes].concat()
                })
                .collect();
            std::fs::write(&file, frames).unwrap();
            let report = tron_node::run_replay(&config, &file, None, false).unwrap();
            (report.applied, report.head)
        };
        assert_eq!(replayed(&[&first, &second, &repeat]), (2, 2), "pipelined {pipelined}");
        // What was entered is lost. The next run enters it again, or it could take no block
        // with a transaction.
        {
            let rows = RocksDbBackend::open(&data.join("database/trans")).unwrap();
            for (key, _) in rows.scan_all().unwrap() {
                rows.delete(&key).unwrap();
            }
        }
        assert_eq!(replayed(&[&third, &fourth, &repeat_later]), (2, 4), "pipelined {pipelined}");
    }
}

/// A stop came before the height of the final block was written. A replay writes it before it judges its first block,
/// also one that it refuses.
#[test]
fn a_replay_writes_the_final_height_that_a_stop_has_lost() {
    no_store_for_good();
    let base = 1_700_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let mut config = NodeConfig { data_dir: data.clone(), ..Default::default() };
    config.storage.write_buffer_size_mb = 1;
    config.storage.max_open_files = 32;
    with_a_state(&data, base - 3_000);
    {
        let row = tron_proto::Witness { address: ALICE.to_vec(), ..Default::default() };
        tron_chainbase::WitnessStore::new(open(&data).witnesses.clone()).put(&Address::from_raw(ALICE), &row).unwrap();
    }
    let paid = payment(&genesis(), 5, base + HOUR);
    let (first, first_id) = block(*genesis().as_bytes(), 1, base, vec![paid.clone()]);
    let (second, second_id) = block(*first_id.as_bytes(), 2, base + 3_000, vec![]);
    let (repeat, _) = block(*second_id.as_bytes(), 3, base + 6_000, vec![paid]);
    let replayed = |blocks: &[&Block]| {
        let file = dir.path().join("blocks");
        let frames = blocks.iter().flat_map(|block| {
            let bytes = block.encode_to_vec();
            [(bytes.len() as i32).to_be_bytes().to_vec(), bytes].concat()
        });
        std::fs::write(&file, frames.collect::<Vec<u8>>()).unwrap();
        let report = tron_node::run_replay(&config, &file, None, false).unwrap();
        (report.applied, report.head)
    };
    let final_height = |set: Option<i64>| {
        let settings = DynamicPropertiesStore::new(open(&data).dyn_props.clone());
        set.into_iter().for_each(|height| settings.save_latest_solidified_block_num(height));
        settings.latest_solidified_block_num()
    };
    assert_eq!(replayed(&[&first, &second]), (2, 2));
    assert_eq!(final_height(None), Some(2));
    assert_eq!(final_height(Some(1)), Some(1));
    assert_eq!(replayed(&[&repeat]), (0, 2));
    assert_eq!(final_height(None), Some(2));
}

/// The first block of all has a transaction, and there is nothing yet but the state before it:
/// no last block, and no genesis block either. It is taken, and what it has is known: a
/// second block with the same transaction is not, at once and in a later run.
#[test]
fn a_replay_that_begins_a_chain_takes_a_first_block_with_a_transaction() {
    no_store_for_good();
    let base = 1_700_000_000_000;
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let mut config = NodeConfig { data_dir: data.clone(), ..Default::default() };
    config.storage.write_buffer_size_mb = 1;
    config.storage.max_open_files = 32;
    with_a_state(&data, base - 3_000);
    let paid = payment(&genesis(), 5, base + HOUR);
    let (first, first_id) = block(*genesis().as_bytes(), 1, base, vec![paid.clone()]);
    let (repeat, _) = block(*first_id.as_bytes(), 2, base + 3_000, vec![paid.clone()]);
    let (second, _) = block(*first_id.as_bytes(), 2, base + 6_000, vec![]);
    let replayed = |blocks: &[&Block]| {
        let file = dir.path().join("blocks");
        let frames = blocks.iter().flat_map(|block| {
            let bytes = block.encode_to_vec();
            [(bytes.len() as i32).to_be_bytes().to_vec(), bytes].concat()
        });
        std::fs::write(&file, frames.collect::<Vec<u8>>()).unwrap();
        let report = tron_node::run_replay(&config, &file, None, false).unwrap();
        (report.applied, report.head)
    };
    assert_eq!(replayed(&[&first, &repeat]), (1, 1));
    {
        let stores = open(&data);
        assert_eq!(BlockIndexStore::new(stores.block_index.clone()).get(0).unwrap(), genesis());
        let state = DynamicPropertiesStore::new(stores.dyn_props.clone());
        assert_eq!(stores.chain_transactions().has(&state, &[id_of(&paid)]), Ok(Some(id_of(&paid))));
    }
    assert_eq!(replayed(&[&repeat]), (0, 1));
    assert_eq!(replayed(&[&second]), (1, 2));
}

/// The settings have lost the number or the id of the last block. That is no chain that has
/// not begun: nothing is cut off, by hand or for a copy, and no start enters anything.
#[test]
fn a_database_without_its_last_block_is_not_cut() {
    use tron_chainbase::dynamic_properties_keys as keys;
    no_store_for_good();
    let base = 1_700_000_000_000;
    let first = block(*genesis().as_bytes(), 1, base, vec![]);
    let second = block(*first.1.as_bytes(), 2, base + 3_000, vec![]);
    let mut wrong = Vec::new();
    for lost in [vec![keys::LATEST_BLOCK_HEADER_NUMBER], vec![keys::LATEST_BLOCK_HEADER_HASH], vec![keys::LATEST_BLOCK_HEADER_NUMBER, keys::LATEST_BLOCK_HEADER_HASH]] {
        let dir = tempfile::tempdir().unwrap();
        let (from, to) = (dir.path().join("from"), dir.path().join("to"));
        let cut = {
            let stores = open(&from);
            stand_on(&stores, &[first.clone(), second.clone()], 2);
            assert!(tron_node::prune_before(&stores, Path::new("no record"), 2).is_err(), "needed by the next start");
            lost.iter().for_each(|key| stores.dyn_props.delete(key).unwrap());
            let cut = tron_node::prune_before(&stores, Path::new("no record"), 2).map_err(|e| e.to_string());
            let state = DynamicPropertiesStore::new(stores.dyn_props.clone());
            let started = stores.chain_transactions().complete(&state).is_ok();
            let whole = BlockIndexStore::new(stores.block_index.clone()).get(1).is_ok()
                && BlockStore::new(stores.blocks.clone()).get(&first.1).is_ok()
                && stores.transactions.scan_all().unwrap().is_empty();
            (cut, started, whole)
        };
        let copied = tron_node::db_lite(&from, &to, 1).is_ok();
        if cut.0.is_ok() || cut.1 || !cut.2 || copied {
            wrong.push((lost.iter().map(|key| String::from_utf8_lossy(key).into_owned()).collect::<Vec<_>>(), cut, copied));
        }
    }
    assert!(wrong.is_empty(), "(lost, (cut by hand, started, all there), copied): {wrong:#?}");

    // Nothing to lose yet.
    let dir = tempfile::tempdir().unwrap();
    assert_eq!(tron_node::prune_before(&open(&dir.path().join("empty")), Path::new("no record"), 2).unwrap(), 0);
    let begun = dir.path().join("genesis");
    run(&begun).expect("a new chain");
    let stores = open(&begun);
    assert_eq!(tron_node::prune_before(&stores, Path::new("no record"), 2).unwrap(), 0);
    assert_eq!(BlockIndexStore::new(stores.block_index.clone()).lowest().unwrap(), Some(0));
}

/// However few blocks are asked for, a copy keeps those its first start needs, and cutting
/// off by hand is refused where it would take one.
#[test]
fn what_is_cut_off_is_never_needed_by_a_start() {
    no_store_for_good();
    let dir = tempfile::tempdir().unwrap();
    let (from, to) = (dir.path().join("from"), dir.path().join("to"));
    let base = 1_700_000_000_000;
    let mut blocks: Vec<(Block, BlockId)> = Vec::new();
    for (number, hour) in [(1, 0), (2, 1), (3, 6), (4, 7), (5, 20), (6, 30), (7, 31)] {
        let parent = *blocks.last().map_or(genesis(), |(_, id)| *id).as_bytes();
        blocks.push(block(parent, number, base + hour * HOUR, vec![]));
    }
    {
        let stores = open(&from);
        stand_on(&stores, &blocks, 6);
        let refused = tron_node::prune_before(&stores, Path::new("no record"), 4).unwrap_err().to_string();
        assert!(refused.contains("from 3 on"), "{refused}");
        assert_eq!(BlockIndexStore::new(stores.block_index.clone()).lowest().unwrap(), Some(1));
        assert_eq!(tron_node::prune_before(&stores, Path::new("no record"), 2).unwrap(), 1);
    }
    // Block 3 was made a day before the final one: it proves that nothing newer is missing.
    let report = tron_node::db_lite(&from, &to, 1).unwrap();
    assert_eq!((report.prune_below, report.blocks_pruned), (3, 1));
    let stores = open(&to);
    stores.chain_transactions().complete(&DynamicPropertiesStore::new(stores.dyn_props.clone())).unwrap();
}
