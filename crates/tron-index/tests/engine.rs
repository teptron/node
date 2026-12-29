//! End-to-end engine tests over in-memory stores: backfill, resume,
//! idempotence, head-first ordering, reorg unwind, scope rebuild.
//!
//! The fixture builds a synthetic canonical chain directly in the
//! consensus stores (BlockStore / BlockIndexStore /
//! TransactionRetStore / DynamicPropertiesStore) — exactly the
//! committed state the engine reads in production; no executor needed.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use prost::Message as _;
use tron_chainbase::{
    BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, KvError, MemBackend,
    TransactionRetStore,
};
use tron_index::{
    extract_block, CaptureSet, EngineOptions, IndexDb, IndexEngine, IndexReader, PageQuery, Tick,
    TRANSFER_TOPIC,
};
use tron_proto::transaction::contract::ContractType;
use tron_types::{block_id_from_block, BlockId};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn addr(b: u8) -> [u8; 21] {
    let mut a = [0u8; 21];
    a[0] = 0x41;
    a[1..].fill(b);
    a
}

const ALICE: u8 = 0xaa;
const BOB: u8 = 0xbb;
const CAROL: u8 = 0xcc;
const DAVE: u8 = 0xdd;
const TOKEN: u8 = 0xee;

fn transfer_tx(from: u8, to: u8, amount: i64, salt: u8) -> tron_proto::Transaction {
    let c = tron_proto::TransferContract {
        owner_address: addr(from).to_vec(),
        to_address: addr(to).to_vec(),
        amount,
    };
    tron_proto::Transaction {
        raw_data: Some(tron_proto::transaction::Raw {
            contract: vec![tron_proto::transaction::Contract {
                r#type: ContractType::TransferContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.TransferContract".into(),
                    value: c.encode_to_vec(),
                }),
                ..Default::default()
            }],
            // Salt keeps tx ids distinct across blocks.
            data: vec![salt],
            ..Default::default()
        }),
        ret: vec![tron_proto::transaction::Result {
            contract_ret: tron_proto::transaction::result::ContractResult::Success as i32,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn trigger_tx(caller: u8, contract: u8, salt: u8) -> tron_proto::Transaction {
    let c = tron_proto::TriggerSmartContract {
        owner_address: addr(caller).to_vec(),
        contract_address: addr(contract).to_vec(),
        ..Default::default()
    };
    tron_proto::Transaction {
        raw_data: Some(tron_proto::transaction::Raw {
            contract: vec![tron_proto::transaction::Contract {
                r#type: ContractType::TriggerSmartContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.TriggerSmartContract".into(),
                    value: c.encode_to_vec(),
                }),
                ..Default::default()
            }],
            data: vec![salt, 1],
            ..Default::default()
        }),
        ret: vec![tron_proto::transaction::Result {
            contract_ret: tron_proto::transaction::result::ContractResult::Success as i32,
            ..Default::default()
        }],
        ..Default::default()
    }
}

fn tx_id(tx: &tron_proto::Transaction) -> [u8; 32] {
    tron_crypto::hash::sha256(&tx.raw_data.as_ref().unwrap().encode_to_vec())
}

fn topic_addr(a: &[u8; 21]) -> Vec<u8> {
    let mut t = vec![0u8; 12];
    t.extend_from_slice(&a[1..]);
    t
}

/// A `Transfer(from, to, amount)` log in stored transaction-info form.
fn transfer_log(from: u8, to: u8, amount: u64) -> tron_proto::transaction_info::Log {
    let mut data = vec![0u8; 32];
    data[24..].copy_from_slice(&amount.to_be_bytes());
    tron_proto::transaction_info::Log {
        address: addr(TOKEN)[1..].to_vec(), // 20-byte VM form
        topics: vec![TRANSFER_TOPIC.to_vec(), topic_addr(&addr(from)), topic_addr(&addr(to))],
        data,
    }
}

/// A TRC721 `Transfer(from, to, tokenId)` log (4 topics; `tokenId` in
/// `topics[3]`, no data word) in stored transaction-info form.
fn nft_transfer_log(from: u8, to: u8, token_id: u64) -> tron_proto::transaction_info::Log {
    let mut id = vec![0u8; 32];
    id[24..].copy_from_slice(&token_id.to_be_bytes());
    tron_proto::transaction_info::Log {
        address: addr(TOKEN)[1..].to_vec(),
        topics: vec![
            TRANSFER_TOPIC.to_vec(),
            topic_addr(&addr(from)),
            topic_addr(&addr(to)),
            id,
        ],
        data: vec![],
    }
}

/// A non-`Transfer` event log — surfaces only in the logs namespace,
/// never as a TRC20/TRC721 transfer.
fn generic_event_log(topic0: u8) -> tron_proto::transaction_info::Log {
    tron_proto::transaction_info::Log {
        address: addr(TOKEN)[1..].to_vec(),
        topics: vec![vec![topic0; 32], vec![0x07; 32]],
        data: vec![0x09],
    }
}

/// Test-harness view of the consensus stores the engine reads.
#[derive(Clone)]
struct Chain {
    blocks: Arc<dyn KvBackend>,
    block_index: Arc<dyn KvBackend>,
    txret: Arc<dyn KvBackend>,
    dyn_props: Arc<dyn KvBackend>,
    /// How often a height has changed its block.
    branch: Arc<AtomicU64>,
}

impl Chain {
    fn new() -> Self {
        Self { blocks: mem(), block_index: mem(), txret: mem(), dyn_props: mem(), branch: Default::default() }
    }

    /// Take the blocks above `to` back, in the order of the node: what can be seen ends there, that
    /// is counted, and only then something is changed.
    fn take_back(&self, to: i64) {
        let props = DynamicPropertiesStore::new(self.dyn_props.clone());
        let last = props.latest_block_header_number().unwrap();
        props.save_latest_block_header_number(to);
        self.branch.fetch_add(1, Ordering::SeqCst);
        for num in to + 1..=last {
            self.txret.delete(&TransactionRetStore::key_for(num)).unwrap();
            self.block_index.delete(&BlockIndexStore::key_for(num)).unwrap();
        }
    }

    /// Append a canonical block at `num` with the given txs +
    /// per-block transaction-info, and advance the head pointers.
    /// `parent` distinguishes forks (mixed into the header so ids
    /// differ across branches).
    fn put_block(
        &self,
        num: i64,
        fork_tag: u8,
        txs: Vec<tron_proto::Transaction>,
        infos: Option<Vec<tron_proto::TransactionInfo>>,
    ) -> BlockId {
        let block = tron_proto::Block {
            transactions: txs,
            block_header: Some(tron_proto::BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw {
                    number: num,
                    timestamp: 1_700_000_000_000 + num * 3_000,
                    witness_address: vec![fork_tag; 21],
                    ..Default::default()
                }),
                ..Default::default()
            }),
        };
        let id = block_id_from_block(&block).unwrap();
        BlockStore::new(self.blocks.clone()).put(&id, &block).unwrap();
        BlockIndexStore::new(self.block_index.clone()).put(&id).unwrap();
        if let Some(infos) = infos {
            // id-stamp each info like java-tron does.
            let mut infos = infos;
            for (i, tx) in block.transactions.iter().enumerate() {
                if let Some(info) = infos.get_mut(i) {
                    if info.id.is_empty() {
                        info.id = tx_id(tx).to_vec();
                    }
                    info.block_number = num;
                    info.block_time_stamp = 1_700_000_000_000 + num * 3_000;
                }
            }
            TransactionRetStore::new(self.txret.clone())
                .put(
                    num,
                    &tron_proto::TransactionRet {
                        block_number: num,
                        block_time_stamp: 1_700_000_000_000 + num * 3_000,
                        transactioninfo: infos,
                    },
                )
                .unwrap();
        }
        let dp = DynamicPropertiesStore::new(self.dyn_props.clone());
        if dp.latest_block_header_number().unwrap_or(-1) < num {
            dp.save_latest_block_header_number(num);
            dp.save_latest_block_header_hash(id.as_bytes());
        }
        id
    }

    fn engine(&self, caps: CaptureSet, opts: EngineOptions) -> (IndexEngine, IndexDb) {
        let backend = mem();
        let db = IndexDb::new(backend.clone());
        db.check_or_init(caps.fingerprint(opts.start_height)).unwrap();
        let engine = IndexEngine::new(
            db.clone(),
            self.blocks.clone(),
            self.block_index.clone(),
            self.txret.clone(),
            self.dyn_props.clone(),
            caps,
            opts,
        );
        let branch = self.branch.clone();
        (engine.with_branch_count(move || branch.load(Ordering::SeqCst)), db)
    }

    fn reader(&self, db: &IndexDb) -> IndexReader {
        IndexReader::new(
            db.clone(),
            self.blocks.clone(),
            self.block_index.clone(),
            self.dyn_props.clone(),
        )
    }
}

fn caps_default() -> CaptureSet {
    CaptureSet { native: true, trc20: true, trc721: true, internal: true, logs: false, callee_contract: false }
}

fn opts_floor_first() -> EngineOptions {
    EngineOptions { head_first: false, window_blocks: 4, sync_every_windows: 2, ..Default::default() }
}

/// Drive the engine until it parks; panics if it never settles.
fn run_to_park(engine: &IndexEngine) {
    for _ in 0..10_000 {
        match engine.tick().unwrap() {
            Tick::Parked | Tick::NotReady => return,
            _ => {}
        }
    }
    panic!("engine never parked");
}

/// Build the standard 1..=20 chain: TRX transfers Alice→Bob, plus a
/// USDT Transfer log Alice→Bob in every 5th block.
fn standard_chain() -> Chain {
    let chain = Chain::new();
    for n in 1..=20i64 {
        let mut txs = vec![transfer_tx(ALICE, BOB, n * 10, n as u8)];
        let mut infos = vec![tron_proto::TransactionInfo::default()];
        if n % 5 == 0 {
            txs.push(trigger_tx(CAROL, TOKEN, n as u8));
            infos.push(tron_proto::TransactionInfo {
                log: vec![transfer_log(ALICE, BOB, 1_000_000)],
                internal_transactions: vec![tron_proto::InternalTransaction {
                    hash: vec![0; 32],
                    caller_address: addr(TOKEN).to_vec(),
                    transfer_to_address: addr(BOB).to_vec(),
                    call_value_info: vec![tron_proto::internal_transaction::CallValueInfo {
                        call_value: 77,
                        token_id: String::new(),
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            });
        }
        chain.put_block(n, 0, txs, Some(infos));
    }
    chain
}

/// Append a canonical block that emits the full VM row set from stored
/// transaction-info: a native transfer, plus a trigger whose info
/// carries a TRC20 Transfer, a TRC721 Transfer, an internal transfer,
/// and a generic (non-Transfer) event log.
fn put_vm_block(
    chain: &Chain,
    num: i64,
    fork_tag: u8,
    native_from: u8,
    native_to: u8,
    vm_from: u8,
    vm_to: u8,
) {
    let txs = vec![
        transfer_tx(native_from, native_to, num * 10, num as u8),
        trigger_tx(vm_from, TOKEN, num as u8),
    ];
    let infos = vec![
        tron_proto::TransactionInfo::default(),
        tron_proto::TransactionInfo {
            log: vec![
                transfer_log(vm_from, vm_to, 1_000_000),
                nft_transfer_log(vm_from, vm_to, 500 + num as u64),
                generic_event_log(0x42),
            ],
            internal_transactions: vec![tron_proto::InternalTransaction {
                hash: vec![0; 32],
                caller_address: addr(TOKEN).to_vec(),
                transfer_to_address: addr(vm_to).to_vec(),
                call_value_info: vec![tron_proto::internal_transaction::CallValueInfo {
                    call_value: 77,
                    token_id: String::new(),
                }],
                ..Default::default()
            }],
            ..Default::default()
        },
    ];
    chain.put_block(num, fork_tag, txs, Some(infos));
}

fn dump_index(db: &IndexDb) -> Vec<(Vec<u8>, Vec<u8>)> {
    db.backend().scan_all().unwrap()
}

#[test]
fn floor_first_backfill_indexes_everything_then_parks() {
    let chain = standard_chain();
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);

    let status = engine.status();
    assert_eq!(status.cursor, Some(20));
    assert_eq!(status.back_edge, Some(1));
    assert!(status.backfill_complete && status.at_tip);

    let reader = chain.reader(&db);
    // Alice: 20 native transfers (newest first) + 4 trc20.
    let page = reader.native_page(&addr(ALICE), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(page.rows.len(), 20);
    assert!(page.fingerprint.is_none());
    let heights: Vec<i64> = page.rows.iter().map(|r| r.parts.height).collect();
    let mut sorted = heights.clone();
    sorted.sort_by(|a, b| b.cmp(a));
    assert_eq!(heights, sorted, "newest-first by construction");

    let trc20 = reader.trc20_page(&addr(BOB), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(trc20.rows.len(), 4);
    assert_eq!(trc20.rows[0].row.token, addr(TOKEN).to_vec());

    // Carol called the token contract: caller-side native rows exist…
    let carol = reader.native_page(&addr(CAROL), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(carol.rows.len(), 4);
    // …but the CALLED contract has no native history (callee capture off).
    let token_native = reader.native_page(&addr(TOKEN), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert!(token_native.rows.is_empty());
    // The token contract DOES appear as an internal-tx caller.
    let token_internal = reader.internal_page(&addr(TOKEN), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(token_internal.rows.len(), 4);
}

#[test]
fn head_first_serves_recent_history_before_backfill_completes() {
    let chain = standard_chain();
    let opts = EngineOptions { head_first: true, window_blocks: 4, ..Default::default() };
    let (engine, db) = chain.engine(caps_default(), opts);

    // First tick initializes edges at head; next ticks walk backward.
    let t = engine.tick().unwrap();
    // With cursor == head there is no forward gap; first work is backward.
    assert!(matches!(t, Tick::Backward { .. }), "got {t:?}");
    let status = engine.status();
    assert_eq!(status.cursor, Some(20));
    assert!(!status.backfill_complete);

    // Recent rows are already queryable mid-backfill.
    let reader = chain.reader(&db);
    let page = reader.native_page(&addr(ALICE), &PageQuery { limit: 5, ..Default::default() }).unwrap();
    assert!(!page.rows.is_empty());
    assert_eq!(page.rows[0].parts.height, 20, "newest block first");

    run_to_park(&engine);
    assert!(engine.status().backfill_complete);
    // Final contents must be identical to a floor-first build.
    let (engine2, db2) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine2);
    assert_eq!(dump_index(&db), dump_index(&db2), "ordering must not change the result");
}

#[test]
fn indexing_is_idempotent_and_resumable() {
    let chain = standard_chain();

    // Reference: uninterrupted run.
    let (engine_ref, db_ref) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine_ref);

    // Interrupted run: tick a few windows, "crash" (drop engine), then
    // resume with a fresh engine over the same DB.
    let backend = {
        let (engine, db) = chain.engine(caps_default(), opts_floor_first());
        engine.tick().unwrap();
        engine.tick().unwrap();
        db.backend().clone()
    };
    let db = IndexDb::new(backend);
    let resumed = IndexEngine::new(
        db.clone(),
        chain.blocks.clone(),
        chain.block_index.clone(),
        chain.txret.clone(),
        chain.dyn_props.clone(),
        caps_default(),
        opts_floor_first(),
    );
    run_to_park(&resumed);
    assert_eq!(dump_index(&db), dump_index(&db_ref), "resume == uninterrupted, byte-compared");
}

#[test]
fn live_blocks_extend_the_index_after_park() {
    let chain = standard_chain();
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);

    // A new block lands (the apply hook would notify; here we just
    // tick again).
    chain.put_block(21, 0, vec![transfer_tx(BOB, CAROL, 5, 21)], Some(vec![Default::default()]));
    let t = engine.tick().unwrap();
    assert!(matches!(t, Tick::Forward { upto: 21, .. }), "got {t:?}");

    let reader = chain.reader(&db);
    let page = reader.native_page(&addr(CAROL), &PageQuery { limit: 1, ..Default::default() }).unwrap();
    assert_eq!(page.rows[0].parts.height, 21);
    assert_eq!(page.rows[0].row.direction, tron_index::DIR_TO);
}

#[test]
fn reorg_unwinds_to_common_ancestor_and_converges_byte_identically() {
    // Chain A: 1..=12. Reorg replaces 11..12 with 11'..13'.
    let chain = standard_chain();
    // Trim to height 12 by rebuilding head pointers (fixture chain is 20
    // long; build a dedicated shorter chain instead).
    let chain = {
        let c = Chain::new();
        for n in 1..=12i64 {
            c.put_block(n, 0, vec![transfer_tx(ALICE, BOB, n, n as u8)], Some(vec![Default::default()]));
        }
        drop(chain);
        c
    };
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    assert_eq!(engine.status().cursor, Some(12));

    // The reorg: heights 11-12 get DIFFERENT canonical blocks (fork
    // tag 1, different txs), plus a new height 13. BlockIndexStore is
    // repointed — exactly what `reindex_canonical_branch` does — and
    // the new chain's txinfo overwrites the old at the same heights.
    for n in 11..=13i64 {
        chain.put_block(n, 1, vec![transfer_tx(CAROL, BOB, n * 100, n as u8)], Some(vec![Default::default()]));
    }
    let t = engine.tick().unwrap();
    assert!(matches!(t, Tick::Unwound { ancestor: 10, .. }), "got {t:?}");
    run_to_park(&engine);

    // Alice's rows from orphaned 11-12 are gone; Carol's new rows are in.
    let reader = chain.reader(&db);
    let alice = reader.native_page(&addr(ALICE), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(alice.rows.len(), 10, "old-chain rows above the ancestor were un-indexed");
    let carol = reader.native_page(&addr(CAROL), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(carol.rows.iter().map(|r| r.parts.height).collect::<Vec<_>>(), vec![13, 12, 11]);

    // Byte-identical to an index built fresh on the post-reorg chain.
    let (engine2, db2) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine2);
    assert_eq!(dump_index(&db), dump_index(&db2), "post-reorg index == fresh build on chain B");
}

#[test]
fn reorg_detected_after_restart_without_witnessing_it() {
    // Same as above but the reorg happens while the engine is "off" —
    // a fresh engine instance over the same DB must reconcile by hash
    // at startup.
    let chain = Chain::new();
    for n in 1..=12i64 {
        chain.put_block(n, 0, vec![transfer_tx(ALICE, BOB, n, n as u8)], Some(vec![Default::default()]));
    }
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    drop(engine); // index "off"

    for n in 11..=13i64 {
        chain.put_block(n, 1, vec![transfer_tx(CAROL, BOB, n * 100, n as u8)], Some(vec![Default::default()]));
    }

    let restarted = IndexEngine::new(
        db.clone(),
        chain.blocks.clone(),
        chain.block_index.clone(),
        chain.txret.clone(),
        chain.dyn_props.clone(),
        caps_default(),
        opts_floor_first(),
    );
    let t = restarted.tick().unwrap();
    assert!(matches!(t, Tick::Unwound { ancestor: 10, .. }), "got {t:?}");
    run_to_park(&restarted);
    let reader = chain.reader(&db);
    let carol = reader.native_page(&addr(CAROL), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(carol.rows.len(), 3);
}

#[test]
fn missing_txinfo_blocks_index_native_only_and_are_counted() {
    let chain = Chain::new();
    for n in 1..=6i64 {
        // Blocks 3-4 carry a Transfer log but NO stored txinfo.
        let txs = vec![trigger_tx(CAROL, TOKEN, n as u8)];
        let infos = if (3..=4).contains(&n) {
            None
        } else {
            Some(vec![tron_proto::TransactionInfo {
                log: vec![transfer_log(ALICE, BOB, 9)],
                ..Default::default()
            }])
        };
        chain.put_block(n, 0, txs, infos);
    }
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);

    let reader = chain.reader(&db);
    // Native rows exist for all 6 blocks; trc20 only for the 4 with txinfo.
    let carol = reader.native_page(&addr(CAROL), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(carol.rows.len(), 6);
    let bob = reader.trc20_page(&addr(BOB), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(bob.rows.len(), 4);
    assert_eq!(
        engine.counters().missing_txinfo_blocks.load(std::sync::atomic::Ordering::Relaxed),
        2
    );
}

#[test]
fn start_height_clamps_the_floor() {
    let chain = standard_chain();
    let opts = EngineOptions { start_height: 15, ..opts_floor_first() };
    let (engine, db) = chain.engine(
        CaptureSet { ..caps_default() },
        opts,
    );
    run_to_park(&engine);
    let status = engine.status();
    assert_eq!(status.floor, Some(15));
    assert_eq!(status.back_edge, Some(15));
    let reader = chain.reader(&db);
    let page = reader.native_page(&addr(ALICE), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(page.rows.len(), 6, "only heights 15..=20 indexed");
}

#[test]
fn pagination_fingerprint_resumes_without_dup_or_skip() {
    let chain = standard_chain();
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    let reader = chain.reader(&db);

    // Walk Alice's 20 native rows in pages of 3 (desc), then asc.
    for ascending in [false, true] {
        let mut seen: Vec<i64> = Vec::new();
        let mut fp: Option<Vec<u8>> = None;
        loop {
            let page = reader
                .native_page(
                    &addr(ALICE),
                    &PageQuery { limit: 3, fingerprint: fp.clone(), ascending, ..Default::default() },
                )
                .unwrap();
            seen.extend(page.rows.iter().map(|r| r.parts.height));
            match page.fingerprint {
                Some(next) => fp = Some(next),
                None => break,
            }
        }
        let expected: Vec<i64> =
            if ascending { (1..=20).collect() } else { (1..=20).rev().collect() };
        assert_eq!(seen, expected, "ascending={ascending}");
    }
}

#[test]
fn filters_match_brute_force() {
    let chain = standard_chain();
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    // Mark blocks ≤ 18 solidified.
    DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_solidified_block_num(18);
    let reader = chain.reader(&db);
    let a = addr(ALICE);

    let all = reader.native_page(&a, &PageQuery { limit: 1000, ..Default::default() }).unwrap();
    assert_eq!(all.rows.len(), 20);

    // only_confirmed → heights ≤ 18, and the confirmed flag agrees.
    let conf = reader
        .native_page(&a, &PageQuery { limit: 1000, only_confirmed: true, ..Default::default() })
        .unwrap();
    assert_eq!(conf.rows.len(), 18);
    assert!(conf.rows.iter().all(|r| r.confirmed && r.parts.height <= 18));

    let unconf = reader
        .native_page(&a, &PageQuery { limit: 1000, only_unconfirmed: true, ..Default::default() })
        .unwrap();
    assert_eq!(unconf.rows.iter().map(|r| r.parts.height).collect::<Vec<_>>(), vec![20, 19]);

    // Direction: Alice is always FROM in the fixture.
    let from_only = reader
        .native_page(&a, &PageQuery { limit: 1000, only_from: true, ..Default::default() })
        .unwrap();
    assert_eq!(from_only.rows.len(), 20);
    let to_only = reader
        .native_page(&a, &PageQuery { limit: 1000, only_to: true, ..Default::default() })
        .unwrap();
    assert!(to_only.rows.is_empty());

    // Timestamp window: blocks 5..=10 inclusive (fixture: ts = base + n*3000).
    let base = 1_700_000_000_000i64;
    let page = reader
        .native_page(
            &a,
            &PageQuery {
                limit: 1000,
                min_timestamp_ms: Some(base + 5 * 3000),
                max_timestamp_ms: Some(base + 10 * 3000),
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(
        page.rows.iter().map(|r| r.parts.height).collect::<Vec<_>>(),
        vec![10, 9, 8, 7, 6, 5]
    );

    // Token filter on Bob's trc20 page.
    let bob = addr(BOB);
    let tok = reader
        .trc20_page(&bob, &PageQuery { limit: 1000, token: Some(addr(TOKEN)), ..Default::default() })
        .unwrap();
    assert_eq!(tok.rows.len(), 4);
    let none = reader
        .trc20_page(&bob, &PageQuery { limit: 1000, token: Some(addr(0x01)), ..Default::default() })
        .unwrap();
    assert!(none.rows.is_empty());
}

#[test]
fn scope_change_is_detected_and_wipe_rebuild_converges() {
    let chain = standard_chain();
    let caps_a = caps_default();
    let (engine, db) = chain.engine(caps_a, opts_floor_first());
    run_to_park(&engine);

    // Re-open with a different capture set → NeedsRebuild → wipe →
    // stamp → fresh cold start, exactly the follower's ordinary path.
    let caps_b = CaptureSet { callee_contract: true, ..caps_a };
    match db.check_or_init(caps_b.fingerprint(0)).unwrap() {
        tron_index::InitOutcome::NeedsRebuild { .. } => {
            db.wipe().unwrap();
            db.stamp(caps_b.fingerprint(0)).unwrap();
        }
        other => panic!("expected NeedsRebuild, got {other:?}"),
    }
    let rebuilt = IndexEngine::new(
        db.clone(),
        chain.blocks.clone(),
        chain.block_index.clone(),
        chain.txret.clone(),
        chain.dyn_props.clone(),
        caps_b,
        opts_floor_first(),
    );
    run_to_park(&rebuilt);
    // Callee rows now exist for the called token contract.
    let reader = chain.reader(&db);
    let token_native =
        reader.native_page(&addr(TOKEN), &PageQuery { limit: 100, ..Default::default() }).unwrap();
    assert_eq!(token_native.rows.len(), 4);
}

#[test]
fn extraction_matches_engine_output_for_a_block() {
    // Sanity link between the unit-level extractor and what the engine
    // persists: same puts.
    let chain = standard_chain();
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);

    let bi = BlockIndexStore::new(chain.block_index.clone());
    let id = bi.get(5).unwrap();
    let block = BlockStore::new(chain.blocks.clone()).get(&id).unwrap();
    let info = TransactionRetStore::new(chain.txret.clone()).get(5).unwrap();
    let tx_ids = tron_types::tx_ids(&block, None);
    let info = info.unwrap();
    let results: Vec<_> = info.transactioninfo.iter().map(Some).collect();
    let entries = extract_block(5, &block, &tx_ids, &results, &caps_default());
    assert!(!entries.puts.is_empty());
    for (k, v) in entries.puts {
        assert_eq!(db.backend().get(&k).unwrap().as_deref(), Some(v.as_slice()));
    }
}

#[test]
fn trc721_transfers_index_and_page_under_both_parties() {
    let chain = Chain::new();
    let nft_log = |from: u8, to: u8, token_id: u64| {
        let mut id = vec![0u8; 32];
        id[24..].copy_from_slice(&token_id.to_be_bytes());
        tron_proto::transaction_info::Log {
            address: addr(TOKEN)[1..].to_vec(),
            topics: vec![
                TRANSFER_TOPIC.to_vec(),
                topic_addr(&addr(from)),
                topic_addr(&addr(to)),
                id,
            ],
            data: vec![],
        }
    };
    for n in 1..=3i64 {
        let txs = vec![trigger_tx(ALICE, TOKEN, n as u8)];
        let infos = vec![tron_proto::TransactionInfo {
            log: vec![nft_log(ALICE, BOB, 100 + n as u64)],
            ..Default::default()
        }];
        chain.put_block(n, 0, txs, Some(infos));
    }
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    let reader = chain.reader(&db);

    let bob = reader
        .trc721_page(&addr(BOB), &PageQuery { limit: 100, ..Default::default() })
        .unwrap();
    assert_eq!(bob.rows.len(), 3);
    assert_eq!(bob.rows[0].row.token, addr(TOKEN).to_vec());
    assert_eq!(bob.rows[0].row.direction, tron_index::DIR_TO);
    // Newest first: tokenIds 103, 102, 101.
    let ids: Vec<u64> = bob
        .rows
        .iter()
        .map(|r| u64::from_be_bytes(r.row.token_id[24..].try_into().unwrap()))
        .collect();
    assert_eq!(ids, vec![103, 102, 101]);

    // Token filter: the NFT contract matches, another address doesn't.
    let q = PageQuery { limit: 100, token: Some(addr(TOKEN)), ..Default::default() };
    assert_eq!(reader.trc721_page(&addr(BOB), &q).unwrap().rows.len(), 3);
    let q = PageQuery { limit: 100, token: Some(addr(0x77)), ..Default::default() };
    assert!(reader.trc721_page(&addr(BOB), &q).unwrap().rows.is_empty());

    // The 4-topic NFT logs never leak into the TRC20 namespace.
    let trc20 = reader
        .trc20_page(&addr(BOB), &PageQuery { limit: 100, ..Default::default() })
        .unwrap();
    assert!(trc20.rows.is_empty());
}

#[test]
fn logs_page_merges_event_groups_newest_first() {
    let chain = Chain::new();
    let ev = |topic0: u8, n: i64| tron_proto::transaction_info::Log {
        address: addr(TOKEN)[1..].to_vec(),
        topics: vec![vec![topic0; 32], vec![n as u8; 32]],
        data: vec![n as u8],
    };
    // Heights 1..=6 alternate between two event signatures, so the two
    // `contract ‖ topic0` groups interleave by height and only a real
    // merge produces global newest-first.
    for n in 1..=6i64 {
        let txs = vec![trigger_tx(ALICE, TOKEN, n as u8)];
        let t0 = if n % 2 == 0 { 0x22 } else { 0x11 };
        let infos =
            vec![tron_proto::TransactionInfo { log: vec![ev(t0, n)], ..Default::default() }];
        chain.put_block(n, 0, txs, Some(infos));
    }
    let caps = CaptureSet { logs: true, ..caps_default() };
    let (engine, db) = chain.engine(caps, opts_floor_first());
    run_to_park(&engine);
    let reader = chain.reader(&db);

    // No signature filter: globally newest-first across both groups.
    let page = reader
        .logs_page(&addr(TOKEN), None, &PageQuery { limit: 100, ..Default::default() })
        .unwrap();
    let heights: Vec<i64> = page.rows.iter().map(|r| r.height).collect();
    assert_eq!(heights, vec![6, 5, 4, 3, 2, 1]);
    assert!(page.fingerprint.is_none(), "exhausted page carries no fingerprint");

    // One signature: a single group's range.
    let page = reader
        .logs_page(&addr(TOKEN), Some([0x11; 32]), &PageQuery { limit: 100, ..Default::default() })
        .unwrap();
    assert_eq!(page.rows.iter().map(|r| r.height).collect::<Vec<_>>(), vec![5, 3, 1]);
    assert!(page.rows.iter().all(|r| r.topic0 == [0x11; 32]));

    // Fingerprint pagination resumes across the group merge exactly.
    let p1 = reader
        .logs_page(&addr(TOKEN), None, &PageQuery { limit: 2, ..Default::default() })
        .unwrap();
    assert_eq!(p1.rows.iter().map(|r| r.height).collect::<Vec<_>>(), vec![6, 5]);
    let fp = p1.fingerprint.clone().expect("more pages exist");
    let p2 = reader
        .logs_page(
            &addr(TOKEN),
            None,
            &PageQuery { limit: 2, fingerprint: Some(fp), ..Default::default() },
        )
        .unwrap();
    assert_eq!(p2.rows.iter().map(|r| r.height).collect::<Vec<_>>(), vec![4, 3]);

    // Ascending: oldest first, same merge.
    let page = reader
        .logs_page(
            &addr(TOKEN),
            None,
            &PageQuery { limit: 100, ascending: true, ..Default::default() },
        )
        .unwrap();
    assert_eq!(page.rows.iter().map(|r| r.height).collect::<Vec<_>>(), vec![1, 2, 3, 4, 5, 6]);

    // Exact-block bound (the events API's block_number param).
    let q = PageQuery { limit: 100, min_block: Some(4), max_block: Some(4), ..Default::default() };
    let page = reader.logs_page(&addr(TOKEN), None, &q).unwrap();
    assert_eq!(page.rows.iter().map(|r| r.height).collect::<Vec<_>>(), vec![4]);

    // A contract that never emitted: empty.
    let page = reader
        .logs_page(&addr(0x55), None, &PageQuery { limit: 10, ..Default::default() })
        .unwrap();
    assert!(page.rows.is_empty());
}

#[test]
fn reorg_unwind_removes_vm_rows_and_converges_byte_identically() {
    // Heights 1-10 are plain native transfers; 11-12 carry the full VM
    // row set (TRC20 + TRC721 + internal + logs) from stored
    // transaction-info. The reorg replaces 11-12 and appends 13 with a
    // different branch whose VM rows point at different parties.
    let caps = CaptureSet { logs: true, ..caps_default() };
    let chain = Chain::new();
    for n in 1..=10i64 {
        chain.put_block(n, 0, vec![transfer_tx(ALICE, BOB, n, n as u8)], Some(vec![Default::default()]));
    }
    for n in 11..=12i64 {
        put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
    }
    let (engine, db) = chain.engine(caps, opts_floor_first());
    run_to_park(&engine);
    assert_eq!(engine.status().cursor, Some(12));

    // The orphaned branch's VM rows across every namespace are present
    // before the reorg.
    let pq = PageQuery { limit: 100, ..Default::default() };
    {
        let reader = chain.reader(&db);
        assert_eq!(reader.trc20_page(&addr(CAROL), &pq).unwrap().rows.len(), 2);
        assert_eq!(reader.trc721_page(&addr(CAROL), &pq).unwrap().rows.len(), 2);
        assert_eq!(reader.internal_page(&addr(CAROL), &pq).unwrap().rows.len(), 2);
        assert_eq!(reader.logs_page(&addr(TOKEN), None, &pq).unwrap().rows.len(), 6);
    }

    // Reorg: 11-13 on a different branch (fork tag 1), VM rows to DAVE.
    for n in 11..=13i64 {
        put_vm_block(&chain, n, 1, CAROL, BOB, BOB, DAVE);
    }
    let t = engine.tick().unwrap();
    assert!(matches!(t, Tick::Unwound { ancestor: 10, .. }), "got {t:?}");
    run_to_park(&engine);

    // Every VM namespace unwound: the orphaned branch's CAROL rows are
    // gone across trc20/trc721/internal; the new branch's DAVE rows are in.
    {
        let reader = chain.reader(&db);
        assert!(reader.trc20_page(&addr(CAROL), &pq).unwrap().rows.is_empty());
        assert!(reader.trc721_page(&addr(CAROL), &pq).unwrap().rows.is_empty());
        assert!(reader.internal_page(&addr(CAROL), &pq).unwrap().rows.is_empty());
        let dave = reader.trc721_page(&addr(DAVE), &pq).unwrap();
        assert_eq!(
            dave.rows.iter().map(|r| r.parts.height).collect::<Vec<_>>(),
            vec![13, 12, 11]
        );
    }

    // Byte-identical to a fresh index of the post-reorg chain — proving
    // the per-height key ring un-indexed every VM namespace exactly, not
    // just the native rows.
    let (engine2, db2) = chain.engine(caps, opts_floor_first());
    run_to_park(&engine2);
    assert_eq!(dump_index(&db), dump_index(&db2), "post-reorg index == fresh build on the new branch");
}

#[test]
fn trc721_only_capture_indexes_nft_rows_at_the_tip() {
    // A capture set that wants TRC721 but not TRC20/internal/logs must
    // still treat the head block's transaction-info as required, or the
    // tip's NFT rows are dropped.
    let chain = Chain::new();
    for n in 1..=3i64 {
        let txs = vec![trigger_tx(ALICE, TOKEN, n as u8)];
        let infos = vec![tron_proto::TransactionInfo {
            log: vec![nft_transfer_log(ALICE, BOB, 900 + n as u64)],
            ..Default::default()
        }];
        chain.put_block(n, 0, txs, Some(infos));
    }
    let caps = CaptureSet {
        native: true,
        trc20: false,
        trc721: true,
        internal: false,
        logs: false,
        callee_contract: false,
    };
    let (engine, db) = chain.engine(caps, opts_floor_first());
    run_to_park(&engine);

    let reader = chain.reader(&db);
    let pq = PageQuery { limit: 100, ..Default::default() };
    let bob = reader.trc721_page(&addr(BOB), &pq).unwrap();
    assert_eq!(bob.rows.len(), 3, "the head block's NFT row is not dropped");
    assert_eq!(bob.rows[0].parts.height, 3, "newest (tip) block first");
    // A TRC721-only capture never fabricates TRC20 rows from the same log.
    assert!(reader.trc20_page(&addr(BOB), &pq).unwrap().rows.is_empty());
}

#[test]
fn head_block_waits_for_txinfo_then_indexes_vm_rows() {
    for head_first in [false, true] {
        let chain = Chain::new();
        for n in 1..=2i64 {
            chain.put_block(
                n,
                0,
                vec![transfer_tx(ALICE, BOB, n * 10, n as u8)],
                Some(vec![Default::default()]),
            );
        }
        let head_txs = || vec![transfer_tx(ALICE, BOB, 30, 3), trigger_tx(CAROL, TOKEN, 3)];
        let head_infos = || {
            vec![
                tron_proto::TransactionInfo::default(),
                tron_proto::TransactionInfo {
                    log: vec![transfer_log(ALICE, BOB, 1_000_000)],
                    ..Default::default()
                },
            ]
        };
        // The head block lands, but its transaction-info hook has not written
        // yet — only the head (within the wait margin) is held back.
        chain.put_block(3, 0, head_txs(), None);

        let (engine, db) = chain.engine(caps_default(), EngineOptions { head_first, ..opts_floor_first() });
        run_to_park(&engine);
        // Downward the range is empty as long as its first block waits.
        let edges = |engine: &IndexEngine| (engine.status().back_edge, engine.status().cursor);
        let held = if head_first { (Some(4), Some(3)) } else { (Some(1), Some(2)) };
        assert_eq!(edges(&engine), held, "head withheld until its txinfo lands");
        let pq = PageQuery { limit: 100, ..Default::default() };
        assert!(
            chain.reader(&db).trc20_page(&addr(BOB), &pq).unwrap().rows.is_empty(),
            "no VM rows before the head's txinfo arrives"
        );

        // The hook's write arrives; the head now indexes with its VM rows.
        chain.put_block(3, 0, head_txs(), Some(head_infos()));
        run_to_park(&engine);
        assert_eq!(edges(&engine), (Some(1), Some(3)));
        let bob = chain.reader(&db).trc20_page(&addr(BOB), &pq).unwrap();
        assert_eq!(bob.rows.len(), 1, "head's TRC20 transfer indexed once txinfo landed");
        assert_eq!(bob.rows[0].parts.height, 3);
        assert_eq!(missing(&engine), 0);
    }
}

#[test]
fn safety_valve_force_indexes_a_persistently_txinfo_less_head() {
    let chain = Chain::new();
    for n in 1..=2i64 {
        chain.put_block(
            n,
            0,
            vec![transfer_tx(ALICE, BOB, n * 10, n as u8)],
            Some(vec![Default::default()]),
        );
    }
    // The head permanently lacks transaction-info (a wedged / dead hook).
    // The follower must not park on it forever.
    chain.put_block(3, 0, vec![transfer_tx(ALICE, BOB, 30, 3), trigger_tx(CAROL, TOKEN, 3)], None);

    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    let mut parks = 0u32;
    let mut fired = false;
    for _ in 0..1_000 {
        match engine.tick().unwrap() {
            Tick::Forward { upto: 3, .. } => {
                fired = true;
                break;
            }
            Tick::Parked => parks += 1,
            _ => {}
        }
    }
    assert!(fired, "safety valve never force-indexed the txinfo-less head");
    assert!(parks > 1, "the head was waited on across ticks before the valve fired");
    assert_eq!(engine.status().cursor, Some(3));

    // Force-indexed as genuinely missing: native rows present, no VM
    // rows, counted as a missing-txinfo block.
    let reader = chain.reader(&db);
    let pq = PageQuery { limit: 100, ..Default::default() };
    let bob = reader.native_page(&addr(BOB), &pq).unwrap();
    assert_eq!(bob.rows[0].parts.height, 3, "the head's native rows are indexed");
    assert!(
        reader.trc20_page(&addr(BOB), &pq).unwrap().rows.is_empty(),
        "no VM rows for the txinfo-less head"
    );
    assert!(
        engine
            .counters()
            .missing_txinfo_blocks
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1,
        "the head is counted as a missing-txinfo block"
    );
}

#[test]
fn window_is_clamped_to_the_transaction_budget() {
    // Ten canonical heights, two transactions each.
    let chain = Chain::new();
    for n in 1..=10i64 {
        chain.put_block(
            n,
            0,
            vec![transfer_tx(ALICE, BOB, n, n as u8), trigger_tx(CAROL, TOKEN, n as u8)],
            None,
        );
    }
    // Native-only: no transaction-info needed, so only the tx budget
    // bounds the window.
    let native_only = CaptureSet {
        native: true,
        trc20: false,
        trc721: false,
        internal: false,
        logs: false,
        callee_contract: false,
    };
    let opts = EngineOptions {
        head_first: false,
        window_blocks: 10,
        window_tx_budget: 3,
        sync_every_windows: 100,
        ..Default::default()
    };
    // The plan would span all ten heights, but 2 txs/block hits the 3-tx
    // budget after the second height.
    let (engine, _db) = chain.engine(native_only, opts.clone());
    let t = engine.tick().unwrap();
    assert!(
        matches!(t, Tick::Forward { upto: 2, blocks: 2 }),
        "budget clamped the window to 2 heights, got {t:?}"
    );

    // A budget below a single block's tx count still makes progress: the
    // clamp always keeps at least one height.
    let opts1 = EngineOptions { window_tx_budget: 1, ..opts };
    let (engine1, _db1) = chain.engine(native_only, opts1);
    let t = engine1.tick().unwrap();
    assert!(
        matches!(t, Tick::Forward { upto: 1, blocks: 1 }),
        "at least one height is always kept, got {t:?}"
    );
}

/// Rows that count how often one is read, and what happens just before the next read.
#[derive(Default)]
struct Watched {
    rows: MemBackend,
    reads: AtomicUsize,
    first: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// The same just after the row with this key was read.
    after: Mutex<Option<(Vec<u8>, Box<dyn FnOnce() + Send>)>>,
}

impl Watched {
    fn taken(&self) -> usize {
        self.reads.swap(0, Ordering::Relaxed)
    }
}

impl KvBackend for Watched {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        let first = self.first.lock().unwrap().take();
        if let Some(first) = first {
            first();
        }
        self.reads.fetch_add(1, Ordering::Relaxed);
        let row = self.rows.get(key);
        let after = self.after.lock().unwrap().take_if(|after| after.0 == key);
        if let Some((_, after)) = after {
            after();
        }
        row
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.rows.delete(key)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_all()
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_from(start, limit)
    }
    fn scan_prefix(&self, prefix: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_prefix(prefix)
    }
}

/// A transaction has the id of the bytes it came in, also of a field that is not known here, and
/// whether results are kept or not. The row of a block is read once, and so are its results.
#[test]
fn rows_have_the_ids_of_the_bytes_that_came() {
    use tron_proto::wire::{put_bytes, put_varint};
    for (kept, caps) in [(true, caps_default()), (false, CaptureSet { trc20: false, trc721: false, internal: false, ..caps_default() })] {
        let (blocks, txret) = (Arc::new(Watched::default()), Arc::new(Watched::default()));
        let chain = Chain { blocks: blocks.clone(), txret: txret.clone(), ..Chain::new() };
        let mut ids = Vec::new();
        for n in 1..=10i64 {
            let tx = transfer_tx(ALICE, BOB, n, n as u8);
            let id = chain.put_block(n, 0, vec![tx.clone()], None);
            let mut raw = tx.raw_data.as_ref().unwrap().encode_to_vec();
            put_varint(&mut raw, 20, 3);
            let (mut transaction, mut row) = (Vec::new(), Vec::new());
            put_bytes(&mut transaction, 1, &raw);
            put_bytes(&mut row, 1, &transaction);
            let header = BlockStore::new(chain.blocks.clone()).get(&id).unwrap().block_header.unwrap();
            put_bytes(&mut row, 2, &header.encode_to_vec());
            BlockStore::new(chain.blocks.clone()).put_raw(&id, &row).unwrap();
            ids.push(tron_crypto::hash::sha256(&raw).to_vec());
            if kept {
                let time = 1_700_000_000_000 + n * 3_000;
                let log = vec![transfer_log(ALICE, BOB, 5)];
                let id = ids.last().unwrap().clone();
                let info = tron_proto::TransactionInfo { id, block_number: n, block_time_stamp: time, log, ..Default::default() };
                let row = tron_proto::TransactionRet { block_number: n, block_time_stamp: time, transactioninfo: vec![info] };
                TransactionRetStore::new(chain.txret.clone()).put(n, &row).unwrap();
            }
        }
        blocks.taken();
        let (engine, db) = chain.engine(caps, EngineOptions { window_blocks: 8, ..opts_floor_first() });
        assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 8, blocks: 8 });
        assert_eq!((blocks.taken(), txret.taken()), (8, 8), "results are kept: {kept}");
        run_to_park(&engine);
        let page = PageQuery { limit: 100, ascending: true, ..Default::default() };
        let reader = chain.reader(&db);
        let native: Vec<_> = reader.native_page(&addr(BOB), &page).unwrap().rows.into_iter().map(|r| r.row.txid).collect();
        assert_eq!(native, ids, "results are kept: {kept}");
        let tokens: Vec<_> = reader.trc20_page(&addr(BOB), &page).unwrap().rows.into_iter().map(|r| r.row.txid).collect();
        assert_eq!(tokens, if kept { ids } else { Vec::new() });
    }
}

/// A height of other bytes than a chain writes is an error, not some number and not 0. Without
/// one the chain has not begun. Each height is read once for a tick.
#[test]
fn a_damaged_height_is_an_error_and_an_absent_one_is_not_ready() {
    use tron_chainbase::dynamic_properties_keys::{LATEST_BLOCK_HEADER_NUMBER as LAST, LATEST_SOLIDIFIED_BLOCK_NUM as FINAL};
    for (key, follow_solidified) in [(LAST, false), (LAST, true), (FINAL, true)] {
        let props = Arc::new(Watched::default());
        let chain = Chain { dyn_props: props.clone(), ..Chain::new() };
        for n in 0..=6 {
            put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
        }
        chain.dyn_props.put(FINAL, &6i64.to_be_bytes()).unwrap();
        let opts = EngineOptions { follow_solidified, ..opts_floor_first() };
        let what = |bytes: &[u8]| format!("{} {bytes:?}, final blocks: {follow_solidified}", String::from_utf8_lossy(key));
        let damaged = [&[0, 0, 0, 4][..], &[1, 0, 0, 0, 0, 0, 0, 0, 4], &[], &(-4i64).to_be_bytes()];

        let (engine, db) = chain.engine(caps_default(), opts.clone());
        for bytes in damaged {
            chain.dyn_props.put(key, bytes).unwrap();
            assert!(engine.tick().is_err(), "{}", what(bytes));
            assert_eq!((engine.status().cursor, engine.status().at_tip), (None, false), "{}", what(bytes));
        }
        chain.dyn_props.delete(key).unwrap();
        assert_eq!(engine.tick().unwrap(), Tick::NotReady, "{}", what(b"none"));
        chain.dyn_props.put(key, &6i64.to_be_bytes()).unwrap();
        props.taken();
        assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 3, blocks: 4 });
        assert_eq!(props.taken(), if follow_solidified { 2 } else { 1 });
        run_to_park(&engine);
        assert!(engine.status().at_tip);
        let rows = dump_index(&db);
        for bytes in damaged {
            chain.dyn_props.put(key, bytes).unwrap();
            assert!(engine.tick().is_err() && !engine.status().at_tip, "{}", what(bytes));
        }
        assert_eq!(dump_index(&db), rows);
    }
}

fn missing(engine: &IndexEngine) -> u64 {
    engine.counters().missing_txinfo_blocks.load(Ordering::Relaxed)
}

/// Results are kept by height alone, and those of another block give no row. Until the block is
/// final the height is not indexed: it is an error that names it, until the right ones are there.
/// Of a final one they are as good as missing: nothing will mend them.
#[test]
fn results_of_another_block_are_an_error_and_give_no_rows() {
    type Change = fn(&mut tron_proto::TransactionRet);
    let changes: [(&str, Change); 5] = [
        ("the same transactions in a block of another time", |ret| {
            ret.block_time_stamp += 3_000;
            ret.transactioninfo.iter_mut().for_each(|info| info.block_time_stamp += 3_000);
        }),
        ("of another height", |ret| {
            ret.block_number += 1;
            ret.transactioninfo.iter_mut().for_each(|info| info.block_number += 1);
        }),
        ("another transaction", |ret| ret.transactioninfo[1].id = vec![7; 32]),
        ("another order", |ret| ret.transactioninfo.swap(0, 1)),
        ("one too many", |ret| {
            let more = ret.transactioninfo[1].clone();
            ret.transactioninfo.push(more);
        }),
    ];
    let caps = CaptureSet { logs: true, ..caps_default() };
    for (what, change) in changes {
        for head_first in [false, true] {
            let what = format!("{what}, head first: {head_first}");
            let chain = Chain::new();
            for n in 1..=12 {
                put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
            }
            let results = TransactionRetStore::new(chain.txret.clone());
            let right = results.get(5).unwrap().unwrap();
            let mut wrong = right.clone();
            change(&mut wrong);
            results.put(5, &wrong).unwrap();

            let props = DynamicPropertiesStore::new(chain.dyn_props.clone());
            props.save_latest_solidified_block_num(5);
            let (engine, db) = chain.engine(caps, EngineOptions { head_first, ..Default::default() });
            run_to_park(&engine);
            assert_eq!((engine.status().backfill_complete, missing(&engine)), (true, 1), "{what}");
            let page = PageQuery { limit: 100, ascending: true, ..Default::default() };
            let native = chain.reader(&db).native_page(&addr(BOB), &page).unwrap().rows;
            assert_eq!(native.iter().map(|r| r.parts.height).collect::<Vec<_>>(), (1..=12).collect::<Vec<_>>(), "{what}");
            let tokens = chain.reader(&db).trc20_page(&addr(CAROL), &page).unwrap().rows;
            let others: Vec<i64> = (1..=12).filter(|n| *n != 5).collect();
            assert_eq!(tokens.iter().map(|r| r.parts.height).collect::<Vec<_>>(), others, "{what}");

            props.save_latest_solidified_block_num(4);
            let opts = EngineOptions { head_first, window_blocks: 12, ..Default::default() };
            let (engine, db) = chain.engine(caps, opts);
            let error = engine.tick().expect_err(&what).to_string();
            assert!(error.contains("block 5 "), "{what}: {error}");
            assert_eq!(engine.status().cursor, Some(if head_first { 12 } else { 0 }), "{what}");
            let rows = |db: &IndexDb| chain.reader(db).native_page(&addr(ALICE), &PageQuery { limit: 100, ..Default::default() }).unwrap().rows.len();
            assert_eq!(rows(&db), 0, "{what}");
            if head_first {
                // What is broken far below does not hold up the new blocks.
                put_vm_block(&chain, 13, 0, ALICE, BOB, ALICE, CAROL);
                assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 13, blocks: 1 });
                assert!(engine.tick().is_err(), "{what}");
            }
            results.put(5, &right).unwrap();
            run_to_park(&engine);
            let (fresh, fresh_db) = chain.engine(caps, opts_floor_first());
            run_to_park(&fresh);
            assert_eq!(dump_index(&db), dump_index(&fresh_db), "{what}");
            assert_eq!(missing(&engine), 0, "{what}");
        }
    }
}

/// Of a block without transactions nothing is asked: java leaves there what it had of another
/// block. A block of which some results are lost has its rows, and is counted.
#[test]
fn results_that_are_left_over_or_lost_are_told_apart() {
    let chain = Chain::new();
    for n in 1..=8 {
        put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
    }
    let results = TransactionRetStore::new(chain.txret.clone());
    let left = results.get(3).unwrap().unwrap();
    chain.put_block(3, 1, Vec::new(), None);
    assert_eq!(results.get(3).unwrap().unwrap(), left);
    let mut some = results.get(5).unwrap().unwrap();
    some.transactioninfo.pop();
    results.put(5, &some).unwrap();

    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    assert_eq!((engine.status().cursor, missing(&engine)), (Some(8), 1));
    let page = PageQuery { limit: 100, ascending: true, ..Default::default() };
    let native = chain.reader(&db).native_page(&addr(BOB), &page).unwrap().rows;
    assert_eq!(native.iter().map(|r| r.parts.height).collect::<Vec<_>>(), [1, 2, 4, 5, 6, 7, 8]);
    let tokens = chain.reader(&db).trc20_page(&addr(CAROL), &page).unwrap().rows;
    assert_eq!(tokens.iter().map(|r| r.parts.height).collect::<Vec<_>>(), [1, 2, 4, 6, 7, 8]);
}

/// The chain changes its branch between the read of a name and that of the results. It is no
/// error and no block without results: nothing is written, and the next tick finds the new branch.
#[test]
fn a_change_of_branch_while_a_window_is_read_is_tried_again() {
    for stored in [true, false] {
        let txret = Arc::new(Watched::default());
        let chain = Chain { txret: txret.clone(), ..Chain::new() };
        for n in 1..=8 {
            put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
        }
        let (engine, db) = chain.engine(caps_default(), opts_floor_first());
        run_to_park(&engine);
        for n in 9..=16 {
            put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
        }
        let turned = chain.clone();
        *txret.first.lock().unwrap() = Some(Box::new(move || {
            turned.take_back(8);
            for n in 9..=if stored { 16 } else { 8 } {
                put_vm_block(&turned, n, 1, CAROL, BOB, BOB, DAVE);
            }
        }));
        let before = dump_index(&db);
        assert_eq!(engine.tick().unwrap(), Tick::NotReady, "the other results are stored: {stored}");
        assert_eq!((dump_index(&db), missing(&engine)), (before, 0));
        for n in 9..=16 {
            put_vm_block(&chain, n, 1, CAROL, BOB, BOB, DAVE);
        }
        run_to_park(&engine);
        assert_eq!((engine.status().cursor, missing(&engine)), (Some(16), 0));
        let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
        run_to_park(&fresh);
        assert_eq!(dump_index(&db), dump_index(&fresh_db));
    }
}

/// What a tick has read when the chain changes its branch, and how far it goes back.
struct Turned {
    what: &'static str,
    head_first: bool,
    /// The blocks there at first, and the ticks before the one that is met: `None` for all.
    there: i64,
    ticks: Option<usize>,
    /// Another change of branch before it, down to this height.
    before: Option<i64>,
    /// The blocks up to here come before the tick, the first of them empty.
    more: i64,
    empty: bool,
    /// The tick has read the name of this height, and the blocks above `back` are taken back.
    read: i64,
    back: i64,
}

/// A change of branch while a tick reads leaves nothing of the old branch, no hole and no error,
/// whether the other blocks are there at once or after a while.
#[test]
fn a_tick_that_meets_a_change_of_branch_writes_nothing() {
    let usual = Turned { what: "", head_first: false, there: 4, ticks: None, before: None, more: 6, empty: false, read: 5, back: 4 };
    let cases = [
        Turned { what: "after the look at the cursor", there: 5, ..usual },
        Turned { what: "inside a window", ..usual },
        Turned { what: "inside a window after an empty block", empty: true, ..usual },
        Turned { what: "while the range is begun", head_first: true, there: 12, ticks: Some(0), more: 12, read: 12, back: 10, ..usual },
        Turned { what: "inside a window backward", head_first: true, there: 12, ticks: Some(1), more: 12, read: 8, back: 6, ..usual },
        Turned { what: "below a range that was begun", head_first: true, there: 12, ticks: Some(1), more: 12, read: 12, back: 7, ..usual },
        Turned { what: "while another one is taken back", there: 6, before: Some(4), read: 5, back: 3, ..usual },
    ];
    let dave = |chain: &Chain, from: i64, to: i64| (from..=to).for_each(|n| put_vm_block(chain, n, 1, ALICE, BOB, ALICE, DAVE));
    for Turned { what, head_first, there, ticks, before, more, empty, read, back } in cases {
        for at_once in [true, false] {
            let what = format!("{what}, the other blocks at once: {at_once}");
            let index = Arc::new(Watched::default());
            let chain = Chain { block_index: index.clone(), ..Chain::new() };
            (1..=there).for_each(|n| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL));
            let (engine, db) = chain.engine(caps_default(), EngineOptions { head_first, ..opts_floor_first() });
            match ticks {
                Some(ticks) => (0..ticks).for_each(|_| assert!(engine.tick().is_ok())),
                None => run_to_park(&engine),
            }
            if let Some(before) = before {
                chain.take_back(before);
                (before + 1..=there).for_each(|n| put_vm_block(&chain, n, 2, ALICE, BOB, ALICE, CAROL));
            }
            for n in there + 1..=more {
                if empty && n == there + 1 {
                    chain.put_block(n, 0, Vec::new(), None);
                } else {
                    put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
                }
            }
            let turned = chain.clone();
            let turn = move || {
                turned.take_back(back);
                dave(&turned, back + 1, if at_once { more } else { back });
            };
            *index.after.lock().unwrap() = Some((BlockIndexStore::key_for(read).to_vec(), Box::new(turn)));
            let indexed = || engine.counters().blocks_indexed.load(Ordering::Relaxed);
            let (rows, blocks) = (dump_index(&db), indexed());
            let tick = engine.tick();
            assert!(index.after.lock().unwrap().is_none(), "{what}: the name was not read");
            assert!(matches!(tick, Ok(Tick::NotReady)), "{what}: {tick:?}");
            assert!(dump_index(&db) == rows && indexed() == blocks, "{what}: something was written");
            for _ in 0..5 {
                engine.tick().unwrap();
            }
            dave(&chain, back + 1, more);
            run_to_park(&engine);
            let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
            run_to_park(&fresh);
            assert!(dump_index(&db) == dump_index(&fresh_db), "{what}: not as a fresh index");
            assert_eq!(missing(&engine), 0, "{what}");
        }
    }
}

/// A name that is missing only while the branch is changed is no hole, however often that happens.
#[test]
fn a_hole_during_a_change_of_branch_is_not_counted() {
    let index = Arc::new(Watched::default());
    let chain = Chain { block_index: index.clone(), ..Chain::new() };
    let put = |chain: &Chain, n: i64, tag: u8| put_vm_block(chain, n, tag, ALICE, BOB, ALICE, CAROL);
    (1..=4).for_each(|n| put(&chain, n, 0));
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&engine);
    for time in 0..150u8 {
        (5..=6).for_each(|n| put(&chain, n, time));
        let turned = chain.clone();
        *index.after.lock().unwrap() = Some((BlockIndexStore::key_for(4).to_vec(), Box::new(move || turned.take_back(4))));
        assert_eq!(engine.tick().unwrap(), Tick::NotReady, "time {time}");
    }
    (5..=6).for_each(|n| put(&chain, n, 0));
    run_to_park(&engine);
    let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&fresh);
    assert_eq!(dump_index(&db), dump_index(&fresh_db));
}

/// An ordinary new block while a window is read changes nothing: the window is written.
#[test]
fn a_new_block_while_a_window_is_read_does_not_disturb_it() {
    let index = Arc::new(Watched::default());
    let chain = Chain { block_index: index.clone(), ..Chain::new() };
    (1..=6).for_each(|n| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL));
    let (engine, db) = chain.engine(caps_default(), opts_floor_first());
    let more = chain.clone();
    let new = move || put_vm_block(&more, 7, 0, ALICE, BOB, ALICE, CAROL);
    *index.after.lock().unwrap() = Some((BlockIndexStore::key_for(2).to_vec(), Box::new(new)));
    assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 4, blocks: 4 });
    assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 7, blocks: 3 });
    run_to_park(&engine);
    let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
    run_to_park(&fresh);
    assert_eq!(dump_index(&db), dump_index(&fresh_db));
}

/// Whoever asks the index is told that a row is final only by a final height that can be read. A
/// damaged one is an error for every page and for events, and without one nothing is final. Without
/// the head it is measured against, the index is not at the end of the chain.
#[test]
fn a_reader_takes_no_damaged_height_for_a_number() {
    use tron_chainbase::dynamic_properties_keys::{LATEST_BLOCK_HEADER_NUMBER as LAST, LATEST_SOLIDIFIED_BLOCK_NUM as FINAL};
    let chain = Chain::new();
    (1..=6).for_each(|n| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL));
    let height = 6i64.to_be_bytes();
    chain.dyn_props.put(FINAL, &height).unwrap();
    let caps = CaptureSet { logs: true, ..caps_default() };
    let (engine, db) = chain.engine(caps, EngineOptions { follow_solidified: true, ..opts_floor_first() });
    run_to_park(&engine);
    let readers = [chain.reader(&db), chain.reader(&db).with_solidified_stream(true)];
    // For every kind whether its rows are confirmed.
    let told = |reader: &IndexReader, q: &PageQuery| {
        let native = reader.native_page(&addr(ALICE), q).map(|page| page.rows.iter().map(|r| r.confirmed).collect::<Vec<_>>());
        let trc20 = reader.trc20_page(&addr(CAROL), q).map(|page| page.rows.iter().map(|r| r.confirmed).collect());
        let trc721 = reader.trc721_page(&addr(CAROL), q).map(|page| page.rows.iter().map(|r| r.confirmed).collect());
        let internal = reader.internal_page(&addr(CAROL), q).map(|page| page.rows.iter().map(|r| r.confirmed).collect());
        let events = reader.logs_page(&addr(TOKEN), Some(TRANSFER_TOPIC), q).map(|page| page.rows.iter().map(|r| r.confirmed).collect());
        [native, trc20, trc721, internal, events]
    };
    let all = PageQuery { limit: 100, ..Default::default() };
    let confirmed = PageQuery { only_confirmed: true, ..all.clone() };
    for reader in &readers {
        assert!(reader.status().at_tip);
        for page in told(reader, &confirmed) {
            let page = page.unwrap();
            assert!(page.len() >= 6 && page.iter().all(|confirmed| *confirmed));
        }
    }
    let damaged = [&[6][..], &[1, 0, 0, 0, 0, 0, 0, 0, 6], &[], &(-6i64).to_be_bytes()];
    for bytes in damaged {
        chain.dyn_props.put(FINAL, bytes).unwrap();
        for reader in &readers {
            for q in [&all, &confirmed] {
                assert!(told(reader, q).iter().all(|page| page.is_err()), "{bytes:?}");
            }
        }
        assert_eq!([readers[0].status().at_tip, readers[1].status().at_tip], [true, false], "{bytes:?}");
    }
    chain.dyn_props.delete(FINAL).unwrap();
    for reader in &readers {
        assert!(told(reader, &confirmed).into_iter().all(|page| page.unwrap().is_empty()));
        for page in told(reader, &all) {
            let page = page.unwrap();
            assert!(page.len() >= 6 && page.iter().all(|confirmed| !*confirmed));
        }
    }
    assert_eq!([readers[0].status().at_tip, readers[1].status().at_tip], [true, false]);
    chain.dyn_props.put(FINAL, &height).unwrap();
    for bytes in damaged {
        chain.dyn_props.put(LAST, bytes).unwrap();
        assert!(readers.iter().all(|reader| !reader.status().at_tip), "{bytes:?}");
    }
    chain.dyn_props.delete(LAST).unwrap();
    assert!(readers.iter().all(|reader| !reader.status().at_tip));
}

/// The last block costs one read of its body and one of its results, and two of names: its own and
/// that at the cursor. Of an empty one no results are read, whatever is left there, and it does not
/// wait for any.
#[test]
fn the_last_block_is_read_once() {
    let vm = |chain: &Chain, n: i64| put_vm_block(chain, n, 0, ALICE, BOB, ALICE, CAROL);
    let empty = |chain: &Chain, n: i64| {
        chain.put_block(n, 0, Vec::new(), None);
    };
    let left = |chain: &Chain, n: i64| {
        chain.put_block(n, 0, Vec::new(), None);
        chain.txret.put(&TransactionRetStore::key_for(n), &[0xff]).unwrap();
    };
    let cases: [(&str, &dyn Fn(&Chain, i64), usize); 3] =
        [("full", &vm, 1), ("empty", &empty, 0), ("empty, and something unreadable is left there", &left, 0)];
    for (what, put, results) in cases {
        let [blocks, names, txret] = [(); 3].map(|_| Arc::new(Watched::default()));
        let chain = Chain { blocks: blocks.clone(), block_index: names.clone(), txret: txret.clone(), ..Chain::new() };
        (1..=3).for_each(|n| vm(&chain, n));
        let (engine, _) = chain.engine(caps_default(), opts_floor_first());
        run_to_park(&engine);
        put(&chain, 4);
        for store in [&blocks, &names, &txret] {
            store.taken();
        }
        assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 4, blocks: 1 }, "{what}");
        assert_eq!((blocks.taken(), names.taken(), txret.taken()), (1, 2, results), "{what}");
        assert_eq!(missing(&engine), 0, "{what}");
    }
}

/// A window ends before a block that waits for its results, and nothing after it is indexed out of
/// order. After a hundred ticks it goes on without them; a change of branch is none of these ticks.
#[test]
fn a_window_ends_before_a_block_without_results() {
    let put = |chain: &Chain| (1..=6).for_each(|n| put_vm_block(chain, n, 0, ALICE, BOB, ALICE, CAROL));
    for come in [true, false] {
        let txret = Arc::new(Watched::default());
        let chain = Chain { txret: txret.clone(), ..Chain::new() };
        put(&chain);
        let key = TransactionRetStore::key_for(5);
        let results = chain.txret.get(&key).unwrap().unwrap();
        chain.txret.delete(&key).unwrap();
        let opts = EngineOptions { window_blocks: 8, ..opts_floor_first() };
        let (engine, db) = chain.engine(caps_default(), opts);
        assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 4, blocks: 4 });
        assert_eq!((engine.status().cursor, db.id_at(6).unwrap()), (Some(4), None));
        if come {
            assert_eq!(engine.tick().unwrap(), Tick::Parked);
            chain.txret.put(&key, &results).unwrap();
            assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 6, blocks: 2 });
        } else {
            for _ in 0..150 {
                let branch = chain.branch.clone();
                let turn = move || {
                    branch.fetch_add(1, Ordering::SeqCst);
                };
                *txret.first.lock().unwrap() = Some(Box::new(turn));
                assert_eq!(engine.tick().unwrap(), Tick::NotReady);
            }
            // The first tick was one of the hundred.
            for time in 2..=100 {
                assert_eq!(engine.tick().unwrap(), Tick::Parked, "time {time}");
            }
            assert_eq!(engine.tick().unwrap(), Tick::Forward { upto: 6, blocks: 2 });
        }
        assert_eq!(missing(&engine), u64::from(!come));
        let page = PageQuery { limit: 100, ascending: true, ..Default::default() };
        let tokens = chain.reader(&db).trc20_page(&addr(CAROL), &page).unwrap().rows;
        let heights: Vec<i64> = tokens.iter().map(|r| r.parts.height).collect();
        assert_eq!(heights, if come { vec![1, 2, 3, 4, 5, 6] } else { vec![1, 2, 3, 4, 6] });
        run_to_park(&engine);
        let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
        (0..200).for_each(|_| assert!(fresh.tick().is_ok()));
        assert_eq!(dump_index(&db), dump_index(&fresh_db));
    }
}

/// Nobody stores results of block 0, so it does not wait for them, alone or below the first blocks,
/// whether the range grows upward or downward.
#[test]
fn block_0_does_not_wait_for_results() {
    for (last, head_first) in [(0, false), (1, false), (0, true), (1, true)] {
        let chain = Chain::new();
        chain.put_block(0, 0, vec![transfer_tx(ALICE, BOB, 1, 0)], None);
        (1..=last).for_each(|n| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL));
        let (engine, _) = chain.engine(caps_default(), EngineOptions { head_first, ..opts_floor_first() });
        let blocks = last as u64 + 1;
        let whole = if head_first { Tick::Backward { downto: 0, blocks } } else { Tick::Forward { upto: last, blocks } };
        assert_eq!(engine.tick().unwrap(), whole);
        assert_eq!(engine.tick().unwrap(), Tick::Parked);
        assert!(engine.status().at_tip && engine.status().backfill_complete);
        assert_eq!(missing(&engine), 1);
    }
}

/// The chain goes back below all that is indexed, or below the lower limit: nothing stays of the
/// range, and at every height from there on the index is as one that starts on that chain.
#[test]
fn going_back_below_the_range_is_a_first_start() {
    let put = |chain: &Chain, n: i64, tag: u8, to: u8| put_vm_block(chain, n, tag, ALICE, BOB, ALICE, to);
    // The lower limit, and the last block that stays. In the last case the range is not whole yet
    // downward, and ends above that block; upward it begins at the limit, and a part of it stays.
    for (start_height, back) in [(10, 7), (10, 9), (3, 6)] {
        for head_first in [false, true] {
            let what = format!("from {start_height}, back to {back}, head first: {head_first}");
            let chain = Chain::new();
            (1..=12).for_each(|n| put(&chain, n, 0, CAROL));
            DynamicPropertiesStore::new(chain.dyn_props.clone()).save_latest_solidified_block_num(5);
            let opts = EngineOptions { head_first, start_height, ..opts_floor_first() };
            let (engine, db) = chain.engine(caps_default(), opts.clone());
            if head_first && back > start_height {
                assert_eq!(engine.tick().unwrap(), Tick::Backward { downto: 9, blocks: 4 });
            } else {
                run_to_park(&engine);
            }
            let reader = chain.reader(&db);
            let all = PageQuery { limit: 100, ascending: true, ..Default::default() };
            let native = |q: &PageQuery| -> Vec<i64> {
                reader.native_page(&addr(BOB), q).unwrap().rows.iter().map(|r| r.parts.height).collect()
            };
            assert!(!native(&all).is_empty(), "{what}");

            chain.take_back(back);
            let tick = engine.tick().unwrap();
            assert!(matches!(tick, Tick::Unwound { ancestor, .. } if ancestor == back), "{what}: {tick:?}");
            if head_first || back < start_height {
                let (status, seen) = (engine.status(), reader.status());
                assert_eq!((status.cursor, status.back_edge, status.floor), (None, None, None), "{what}");
                assert_eq!((seen.cursor, seen.indexed_from, seen.floor), (None, None, None), "{what}");
                assert!(!status.at_tip && !status.backfill_complete && !seen.at_tip && !seen.backfill_complete, "{what}");
                let from = PageQuery { min_timestamp_ms: Some(1), ..all.clone() };
                let to = PageQuery { max_timestamp_ms: Some(i64::MAX), ..all.clone() };
                let confirmed = PageQuery { only_confirmed: true, ..all.clone() };
                for q in [&all, &from, &to, &confirmed] {
                    assert!(native(q).is_empty(), "{what}");
                }
                assert_eq!(reader.block_of(12, false).unwrap(), None, "{what}");
            }
            if back < start_height {
                assert_eq!(engine.tick().unwrap(), Tick::NotReady, "{what}");
            }
            for last in back..=12 {
                if last > back {
                    put(&chain, last, 1, DAVE);
                }
                (0..5).for_each(|_| assert!(engine.tick().is_ok()));
                let (fresh, fresh_db) = chain.engine(caps_default(), opts.clone());
                run_to_park(&fresh);
                assert!(dump_index(&db) == dump_index(&fresh_db), "{what}: at {last} not as a fresh index");
                assert_eq!(native(&all), (start_height..=last).collect::<Vec<_>>(), "{what}");
            }
            let tokens = reader.trc20_page(&addr(DAVE), &all).unwrap().rows;
            let heights: Vec<i64> = tokens.iter().map(|r| r.parts.height).collect();
            assert_eq!(heights, (start_height.max(back + 1)..=12).collect::<Vec<_>>(), "{what}");
        }
    }
}

/// The ticks spent on the results of a block are its own: another block at its height is waited for
/// from the first tick on, and has its rows once its results are there.
#[test]
fn another_block_at_the_height_waits_for_its_own_results() {
    for head_first in [false, true] {
        let chain = Chain::new();
        let put = |n: i64, tag: u8, to: u8| put_vm_block(&chain, n, tag, ALICE, BOB, ALICE, to);
        let key = TransactionRetStore::key_for(5);
        (1..=5).for_each(|n| put(n, 0, CAROL));
        chain.txret.delete(&key).unwrap();
        let (engine, db) = chain.engine(caps_default(), EngineOptions { head_first, ..opts_floor_first() });
        // A hundred ticks that wait, and before them those that bring the index there.
        let wait = |block: &str| {
            let mut waited = 0;
            while waited < 100 {
                match engine.tick().unwrap() {
                    Tick::Parked => waited += 1,
                    Tick::Forward { upto: 4, .. } | Tick::Unwound { .. } if waited == 0 => {}
                    other => panic!("{block}, head first: {head_first}, after {waited}: {other:?}"),
                }
            }
        };
        wait("the first block");
        chain.take_back(4);
        put(5, 1, DAVE);
        let results = chain.txret.get(&key).unwrap().unwrap();
        chain.txret.delete(&key).unwrap();
        wait("the other block");
        chain.txret.put(&key, &results).unwrap();
        run_to_park(&engine);
        assert_eq!((engine.status().cursor, missing(&engine)), (Some(5), 0));
        let page = PageQuery { limit: 100, ..Default::default() };
        let tokens = chain.reader(&db).trc20_page(&addr(DAVE), &page).unwrap().rows;
        assert_eq!(tokens.iter().map(|r| r.parts.height).collect::<Vec<_>>(), [5]);
        let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
        run_to_park(&fresh);
        assert_eq!(dump_index(&db), dump_index(&fresh_db));
    }
}

/// A first start from the head begins with the last blocks, and they wait as they do upward: the
/// window ends above the block that waits, and after a hundred ticks it goes on without its results.
/// While it waits it alone is read; once it does not, the whole window is, and every block once.
#[test]
fn a_first_start_from_the_head_waits_for_results() {
    // The block without results, and how far the first tick comes.
    for (without, first) in [(6, None), (5, Some(6)), (4, Some(1))] {
        for come in [false, true] {
            let what = format!("without {without}, the results come: {come}");
            let [blocks, names, txret] = [(); 3].map(|_| Arc::new(Watched::default()));
            let taken = || (blocks.taken(), names.taken(), txret.taken());
            let chain = Chain { blocks: blocks.clone(), block_index: names.clone(), txret: txret.clone(), ..Chain::new() };
            (1..=6).for_each(|n| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL));
            let key = TransactionRetStore::key_for(without);
            let results = chain.txret.get(&key).unwrap().unwrap();
            chain.txret.delete(&key).unwrap();
            let opts = EngineOptions { head_first: true, window_blocks: 8, ..opts_floor_first() };
            let (engine, db) = chain.engine(caps_default(), opts);
            // This tick meets the block, and is the first of the hundred.
            let begun = first.map_or(Tick::Parked, |downto| Tick::Backward { downto, blocks: 7 - downto as u64 });
            assert_eq!(engine.tick().unwrap(), begun, "{what}");
            if first != Some(1) {
                for time in 2..=if come { 3 } else { 100 } {
                    taken();
                    assert_eq!(engine.tick().unwrap(), Tick::Parked, "{what}, time {time}");
                    // Of the names also that at the cursor.
                    assert_eq!(taken(), (1, 2, 1), "{what}, time {time}");
                }
                if come {
                    chain.txret.put(&key, &results).unwrap();
                }
                taken();
                assert_eq!(engine.tick().unwrap(), Tick::Backward { downto: 1, blocks: without as u64 }, "{what}");
                let left = without as usize;
                assert_eq!(taken(), (left, left + 1, left), "{what}");
            }
            assert_eq!(engine.tick().unwrap(), Tick::Parked);
            assert_eq!(missing(&engine), u64::from(!come || first == Some(1)), "{what}");
            let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
            (0..200).for_each(|_| assert!(fresh.tick().is_ok()));
            assert_eq!(dump_index(&db), dump_index(&fresh_db), "{what}");
        }
    }

    let chain = Chain::new();
    (1..=5).for_each(|n| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL));
    chain.put_block(6, 0, Vec::new(), None);
    let opts = EngineOptions { head_first: true, window_blocks: 8, ..opts_floor_first() };
    let (engine, _) = chain.engine(caps_default(), opts);
    assert_eq!(engine.tick().unwrap(), Tick::Backward { downto: 1, blocks: 6 }, "an empty block waits for nothing");
    assert_eq!(missing(&engine), 0);
}

/// Upward too a block that is waited for again is read alone. The window that goes on after the wait
/// is as long as any other: by the number of blocks, and by that of transactions, two in each.
#[test]
fn a_window_after_a_wait_is_as_long_as_any_other() {
    for (head_first, window_tx_budget, blocks) in [(false, 100, 2), (true, 100, 4), (true, 2, 1), (true, 4, 2)] {
        let what = format!("head first: {head_first}, at most {window_tx_budget} transactions");
        let [bodies, names, txret] = [(); 3].map(|_| Arc::new(Watched::default()));
        let taken = || (bodies.taken(), names.taken(), txret.taken());
        let chain = Chain { blocks: bodies.clone(), block_index: names.clone(), txret: txret.clone(), ..Chain::new() };
        let put = |n: i64| put_vm_block(&chain, n, 0, ALICE, BOB, ALICE, CAROL);
        let (engine, db) = chain.engine(caps_default(), EngineOptions { head_first, window_tx_budget, ..opts_floor_first() });
        (1..=4).for_each(put);
        if !head_first {
            run_to_park(&engine);
        }
        (5..=6).for_each(put);
        let key = TransactionRetStore::key_for(if head_first { 6 } else { 5 });
        let results = chain.txret.get(&key).unwrap().unwrap();
        chain.txret.delete(&key).unwrap();
        assert_eq!(engine.tick().unwrap(), Tick::Parked, "{what}");
        taken();
        assert_eq!(engine.tick().unwrap(), Tick::Parked, "{what}");
        assert_eq!(taken(), (1, 2, 1), "{what}");
        chain.txret.put(&key, &results).unwrap();
        taken();
        let window = match head_first {
            true => Tick::Backward { downto: 7 - blocks, blocks: blocks as u64 },
            false => Tick::Forward { upto: 4 + blocks, blocks: blocks as u64 },
        };
        assert_eq!(engine.tick().unwrap(), window, "{what}");
        let (read, _, asked) = taken();
        assert_eq!((read as i64, asked as i64), (blocks, blocks), "{what}");
        run_to_park(&engine);
        let (fresh, fresh_db) = chain.engine(caps_default(), opts_floor_first());
        run_to_park(&fresh);
        assert_eq!(dump_index(&db), dump_index(&fresh_db), "{what}");
        assert_eq!(missing(&engine), 0, "{what}");
    }
}
