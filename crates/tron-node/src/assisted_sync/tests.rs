use super::*;
use crate::{
    firehose::FirehoseWriter,
    index_hook::IndexHook,
    storage::OpenedStores,
};
use std::path::Path;
use super::super::Compression;
use tron_chainbase::{BlockUndoRecord, MemBackend};
use tron_grpc::assist_proto::Delta;

fn stores() -> OpenedStores {
    OpenedStores::in_memory()
}
fn block(height: i64, parent: &[u8]) -> Block {
    Block {
        block_header: Some(tron_proto::BlockHeader {
            raw_data: Some(tron_proto::block_header::Raw {
                number: height,
                parent_hash: parent.to_vec(),
                timestamp: 1_700_000_000_000 + height * 3000,
                ..Default::default()
            }),
            ..Default::default()
        }),
        transactions: vec![],
    }
}
fn config() -> AssistConfig {
    AssistConfig {
        enable: true,
        node_id: "receiver".into(),
        certificate_file: "cert".into(),
        private_key_file: "key".into(),
        client_ca_file: "ca".into(),
        upstream_peer: Some("donor".into()),
        start_assisted: true,
        cooldown_seconds: 0,
        peers: vec![super::super::AssistPeer {
            id: "donor".into(),
            certificate_sha256: "11".repeat(32),
            allow_receive: true,
            ..Default::default()
        }],
        ..Default::default()
    }
}
fn rig(path: &Path, cfg: AssistConfig) -> Arc<AssistRuntime> {
    rig_over(path, cfg, stores())
}
fn rig_over(path: &Path, cfg: AssistConfig, s: OpenedStores) -> Arc<AssistRuntime> {
    let genesis = block(0, &[0; 32]);
    let id = block_id_from_block(&genesis).unwrap();
    BlockIndexStore::new(s.block_index.clone())
        .put(&id)
        .unwrap();
    s.blocks
        .put(id.as_bytes(), &genesis.encode_to_vec())
        .unwrap();
    let dp = DynamicPropertiesStore::new(s.dyn_props.clone());
    dp.save_latest_block_header_number(0);
    dp.save_latest_block_header_hash(id.as_bytes());
    dp.save_latest_solidified_block_num(0);
    let fire = Arc::new(
        FirehoseWriter::open(
            path.join("firehose"),
            1 << 24,
            s.blocks.clone(),
            s.block_index.clone(),
            s.transaction_ret.clone(),
            s.dyn_props.clone(),
        )
        .unwrap(),
    );
    let hook = Arc::new(IndexHook::new(s.transaction_ret.clone()).with_firehose(fire));
    Arc::new(
        AssistRuntime::open(
            cfg,
            path,
            s,
            hook,
            Arc::new(crate::sync::SyncLeadership::new()),
            Arc::new(tron_consensus::KhaosDb::new()),
        )
        .unwrap(),
    )
}
fn bundle(rt: &AssistRuntime) -> wire::BlockBundle {
    let (head, parent) = rt.head().unwrap();
    bundle_of(rt, &block(head + 1, &parent))
}
fn bundle_of(rt: &AssistRuntime, b: &Block) -> wire::BlockBundle {
    let (head, parent) = rt.head().unwrap();
    let height = head + 1;
    let id = block_id_from_block(b).unwrap().as_bytes().to_vec();
    let mut deltas = vec![
        Delta {
            store: UndoStoreId::DynProps as u32,
            key: b"latest_block_header_number".to_vec(),
            before: Some(head.to_be_bytes().to_vec()),
            after: Some(height.to_be_bytes().to_vec()),
        },
        Delta {
            store: UndoStoreId::DynProps as u32,
            key: b"latest_block_header_hash".to_vec(),
            before: Some(parent.clone()),
            after: Some(id.clone()),
        },
        Delta {
            store: UndoStoreId::StorageRow as u32,
            key: b"sample".to_vec(),
            before: rt.stores.storage_row.get(b"sample").unwrap(),
            after: Some(height.to_be_bytes().to_vec()),
        },
    ];
    deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
    let previous_digest = rt
        .journal
        .lock()
        .unwrap()
        .parent_digest(height, &parent)
        .unwrap();
    let mut out = wire::BlockBundle {
        format: journal::FORMAT,
        network: rt.network.clone(),
        profile: rt.profile.clone(),
        height,
        block_id: id.clone(),
        parent_id: parent.clone(),
        previous_digest,
        deltas,
        raw_block: b.encode_to_vec(),
        transaction_ret: tron_proto::TransactionRet {
            block_number: height,
            block_time_stamp: tron_types::wire::block_time(b),
            ..Default::default()
        }
        .encode_to_vec(),
        firehose_apply: fh::BlockApplied {
            height,
            block_id: id,
            parent_id: parent,
            trx_balances_complete: true,
            ..Default::default()
        }
        .encode_to_vec(),
        preimages: true,
        ..Default::default()
    };
    out.before_digest = journal::before_digest_of(&out);
    out.digest = journal::block_digest(&out);
    out
}
/// The next block, executed by the node itself, so that it is not final as an imported one is. Its
/// record is what a partner would give of it.
fn executed_here(r: &Arc<AssistRuntime>, path: &Path) -> wire::BlockBundle {
    r.switch_mode(false).unwrap();
    let (height, id) = execute_next(r, path);
    r.switch_mode(true).unwrap();
    let record = r.journal.lock().unwrap().read(height, &id).unwrap();
    record.unwrap()
}
fn execute_next(r: &Arc<AssistRuntime>, path: &Path) -> (i64, Vec<u8>) {
    let (head, parent) = r.head().unwrap();
    let (block, id) = signed(head + 1, &parent, 0);
    let outcome = driver_of(r, path).accept_block(&block, None);
    assert!(matches!(outcome, crate::sync::AcceptOutcome::Accepted(_)), "{outcome:?}");
    assert_eq!(r.head().unwrap(), (head + 1, id.clone()));
    (head + 1, id)
}
/// As [`executed_here`], of a block that has `transaction`.
fn executed_here_with(r: &Arc<AssistRuntime>, path: &Path, transaction: &tron_proto::Transaction) -> wire::BlockBundle {
    r.switch_mode(false).unwrap();
    let (head, parent) = r.head().unwrap();
    let (block, id) = signed_with(head + 1, &parent, 0, vec![transaction.clone()]);
    let outcome = driver_of(r, path).accept_block(&block, None);
    assert!(matches!(outcome, crate::sync::AcceptOutcome::Accepted(_)), "{outcome:?}");
    r.switch_mode(true).unwrap();
    let record = r.journal.lock().unwrap().read(head + 1, &id).unwrap();
    record.unwrap()
}
/// As [`executed_here`], of a block that writes a row of a contract too, as an imported one does.
fn executed_here_with_a_row(r: &Arc<AssistRuntime>, path: &Path) {
    let (rows, key) = (&r.stores.storage_row, b"sample".to_vec());
    let before = rows.get(&key).unwrap();
    let height = executed_here(r, path).height;
    let mut undo = r.stores.block_undo.get(height).unwrap().unwrap();
    undo.push(tron_chainbase::UndoEntry { store: UndoStoreId::StorageRow, key: key.clone(), before });
    r.stores.block_undo.put(height, &undo).unwrap();
    rows.put(&key, &height.to_be_bytes()).unwrap();
}
/// Wait for `done`, failing only when `progress` stops changing for
/// `STALL`. Every import is a chain of fsyncs, so a wall-clock limit on a
/// whole catch-up measures the disk; a limit on the gap between two steps
/// measures whether the nodes are still working.
const STALL: std::time::Duration = std::time::Duration::from_secs(30);
async fn settled(progress: impl Fn() -> i64, done: impl Fn() -> bool) -> bool {
    let mut seen = progress();
    let mut since = std::time::Instant::now();
    loop {
        if done() {
            return true;
        }
        let now = progress();
        if now != seen {
            seen = now;
            since = std::time::Instant::now();
        } else if since.elapsed() > STALL {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}
/// A member that is one block behind its partners does not ask them for it
/// (`enter_after_blocks`): at the head of the chain the network brings it. In
/// these tests nobody but the partners does, so it is handed over here.
fn last_block_from_the_network(node: &AssistRuntime, target: i64) {
    if node.head().unwrap().0 == target - 1 {
        node.switch_mode(true).unwrap();
        node.import(&bundle(node)).unwrap();
        node.switch_mode(false).unwrap();
    }
}
fn pending(block: &wire::BlockBundle) -> Vec<u8> {
    journal::pack(block, Compression::Low).unwrap()
}
fn fetch_after_head(rt: &AssistRuntime) -> wire::Fetch {
    let (after_height, after_id) = rt.head().unwrap();
    wire::Fetch {
        after_height,
        after_id,
        ..Default::default()
    }
}
#[test]
fn import_redo_duplicate_ack_and_independent_event_sequence() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    let ack = r.import(&first).unwrap();
    assert_eq!(ack.height, 1);
    assert_eq!(r.head().unwrap().0, 1);
    assert_eq!(
        r.stores.storage_row.get(b"sample").unwrap(),
        Some(1i64.to_be_bytes().to_vec())
    );
    assert_eq!(r.import(&first).unwrap(), ack);
    assert_eq!(r.cursor.lock().unwrap().imported_blocks, 1);
    let second = bundle(&r);
    journal::atomic_write(&r.root.join("incoming.pb"), &pending(&second)).unwrap();
    // Simulate death after the head store committed but BEFORE other stores.
    let dp = DynamicPropertiesStore::new(r.stores.dyn_props.clone());
    dp.save_latest_block_header_number(2);
    dp.save_latest_block_header_hash(&second.block_id.clone().try_into().unwrap());
    r.recover().unwrap();
    assert_eq!(
        r.stores.storage_row.get(b"sample").unwrap(),
        Some(2i64.to_be_bytes().to_vec())
    );
    assert_eq!(r.cursor.lock().unwrap().imported_blocks, 2);
    assert!(!r.has_pending_import());
    assert_eq!(r.import(&second).unwrap().height, 2);
    let corrupt = wire::BlockBundle {
        raw_block: vec![1, 2, 3],
        ..second
    };
    assert!(r.import(&corrupt).is_err());
}
/// A block of a neighbour takes its transactions out of the pool as one executed here
/// does, and off the disk those that only wait there.
#[test]
fn an_imported_block_takes_its_transactions_from_the_pool() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let disk = Arc::new(MemBackend::new());
    let pool = Arc::new(tron_mempool::TxMempool::new(Default::default()).with_persistence(disk.clone()));
    r.attach_pool(pool.clone());
    let transaction = tron_proto::Transaction {
        raw_data: Some(tron_proto::transaction::Raw { timestamp: 1, ..Default::default() }),
        ..Default::default()
    };
    let id = tron_types::tx_id(&transaction).unwrap();
    disk.put(&id, &transaction.encode_to_vec()).unwrap();
    disk.put(&[7; 32], b"of another").unwrap();

    r.import(&bundle_with(&r, &transaction)).unwrap();
    assert!(pool.is_recently_included(&id));
    assert_eq!([id, [7; 32]].map(|id| disk.contains(&id).unwrap()), [false, true]);
}
/// Transfers of one owner with money, good for ten minutes from the genesis on.
fn signed_transfers<const N: usize>(r: &AssistRuntime) -> [tron_proto::Transaction; N] {
    use tron_crypto::address::Address;
    let key = [7u8; 32];
    let public = tron_crypto::signature::public_key_from_private(&key).unwrap();
    let owner = Address::from_uncompressed_pubkey(&public).unwrap();
    let to = Address::from_raw([0x41; 21]);
    let accounts = tron_chainbase::AccountStore::new(r.stores.accounts.clone());
    for (address, balance) in [(owner, 100_000_000), (to, 0)] {
        let account = tron_proto::Account { address: address.as_bytes().to_vec(), balance, ..Default::default() };
        accounts.put(&address, &account).unwrap();
    }
    let time = 1_700_000_000_000;
    DynamicPropertiesStore::new(r.stores.dyn_props.clone()).save_latest_block_header_timestamp(time);
    let genesis = r.canonical_id(0).unwrap();
    std::array::from_fn(|n| {
        let transfer = tron_proto::TransferContract {
            owner_address: owner.as_bytes().to_vec(),
            to_address: to.as_bytes().to_vec(),
            amount: n as i64 + 1,
        };
        let contract = tron_proto::transaction::Contract {
            r#type: tron_proto::transaction::contract::ContractType::TransferContract as i32,
            parameter: Some(prost_types::Any {
                type_url: "type.googleapis.com/protocol.TransferContract".into(),
                value: transfer.encode_to_vec(),
            }),
            ..Default::default()
        };
        let mut tx = tron_proto::Transaction {
            raw_data: Some(tron_proto::transaction::Raw {
                ref_block_bytes: vec![0; 2],
                ref_block_hash: genesis[8..16].to_vec(),
                expiration: time + 600_000,
                contract: vec![contract],
                ..Default::default()
            }),
            ..Default::default()
        };
        tron_types::sign_transaction(&mut tx, &key).unwrap();
        tx
    })
}
/// The pool as the node builds it, over the stores of `r`.
fn pool_of(r: &AssistRuntime) -> tron_mempool::TxMempool {
    let state = r.stores.to_state_backends();
    tron_mempool::TxMempool::new(Default::default())
        .with_properties(DynamicPropertiesStore::new(state.dyn_props.clone()))
        .with_refusals(crate::mempool_validator::refusals(&state))
        .with_validator(crate::mempool_validator::build(&state))
}
/// The next block with `transaction` in it.
fn bundle_with(r: &AssistRuntime, transaction: &tron_proto::Transaction) -> wire::BlockBundle {
    let id = tron_types::tx_id(transaction).unwrap();
    let mut taken = bundle(r);
    let mut block = Block::decode(taken.raw_block.as_slice()).unwrap();
    block.transactions.push(transaction.clone());
    // A block with another transaction is another block.
    let root = tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
    block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root = root;
    taken.raw_block = block.encode_to_vec();
    let without = std::mem::replace(&mut taken.block_id, block_id_from_block(&block).unwrap().as_bytes().to_vec());
    for delta in taken.deltas.iter_mut().filter(|delta| delta.after.as_ref() == Some(&without)) {
        delta.after = Some(taken.block_id.clone());
    }
    let (block_number, block_time_stamp) = (taken.height, tron_types::wire::block_time(&block));
    let result = tron_proto::TransactionInfo { id: id.to_vec(), block_number, block_time_stamp, ..Default::default() };
    taken.transaction_ret =
        tron_proto::TransactionRet { block_number, block_time_stamp, transactioninfo: vec![result], ..Default::default() }.encode_to_vec();
    let mut event = fh::BlockApplied::decode(taken.firehose_apply.as_slice()).unwrap();
    event.block_id = taken.block_id.clone();
    event.txs.push(fh::Tx { txid: id.to_vec(), ..Default::default() });
    taken.firehose_apply = event.encode_to_vec();
    taken.before_digest = journal::before_digest_of(&taken);
    taken.digest = journal::block_digest(&taken);
    taken
}
/// The block the last run left half taken is finished before there is a pool. What it
/// has is not restored from disk, and its row goes; another good one is restored.
#[test]
fn the_block_finished_at_a_start_has_its_transactions_for_good() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let both = signed_transfers::<2>(&r);
    let ids = both.each_ref().map(|tx| tron_types::tx_id(tx).unwrap());
    let disk = r.stores.mempool.clone();
    both.iter().zip(&ids).for_each(|(tx, id)| disk.put(id, &tx.encode_to_vec()).unwrap());
    pool_of(&r).submit_local(&both[0].encode_to_vec()).expect("good before the block");

    journal::atomic_write(&r.root.join("incoming.pb"), &pending(&bundle_with(&r, &both[0]))).unwrap();
    r.recover().unwrap();
    assert_eq!(r.head().unwrap().0, 1);
    assert!(r.stores.transactions.contains(&ids[0]).unwrap());

    let pool = pool_of(&r).with_persistence(disk.clone());
    let restored = pool.reload_from_disk();
    let seen = ids.map(|id| (pool.get(&id).is_some(), disk.contains(&id).unwrap()));
    assert_eq!(seen, [(false, false), (true, true)], "(in the pool, on disk) of the one in the block and the other; {restored:?}");
}
/// What a rewind takes back is given back to the pool that saw the block, once, and may
/// come again to a new one; what the chain still has may not.
#[test]
fn what_a_rewind_takes_back_may_come_again() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let [kept, undone] = signed_transfers(&r);
    let pool = Arc::new(pool_of(&r));
    r.attach_pool(pool.clone());
    let first = bundle_with(&r, &kept);
    r.import(&first).unwrap();
    // The second is executed here and is not final.
    executed_here_with(&r, temp.path(), &undone);
    let mut heard = pool.subscribe();
    assert!(r.align_anchor(1, &first.block_id).unwrap());
    assert_eq!(pool.pending_ids(), [tron_types::tx_id(&undone).unwrap()], "given back");
    assert_eq!(heard.try_recv(), Ok(tron_types::tx_id(&undone).unwrap()));
    assert!(heard.try_recv().is_err(), "and told of once");
    let there = Some(tron_mempool::RefusalCode::Duplicate);
    let told = |pool: &tron_mempool::TxMempool| {
        [&kept, &undone].map(|tx| pool.submit_local(&tx.encode_to_vec()).err().map(|e| e.refusal_code()))
    };
    assert_eq!(told(&pool), [there, there], "in the chain, in the pool");
    assert_eq!(told(&pool_of(&r)), [there, None], "a new pool: the one still there, the one taken back");
}
/// Rows are written by the ids of the event: a bundle whose events or receipts are not of
/// the transactions of its block, each in its place, is refused and writes nothing.
#[test]
fn events_of_other_transactions_are_refused() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let [paid, other] = signed_transfers(&r);
    let good = bundle_with(&r, &paid);
    let wrong_id = tron_types::tx_id(&other).unwrap().to_vec();
    let mut event = fh::BlockApplied::decode(good.firehose_apply.as_slice()).unwrap();
    event.txs[0].txid = wrong_id.clone();
    let mut ret = tron_proto::TransactionRet::decode(good.transaction_ret.as_slice()).unwrap();
    ret.transactioninfo[0].id = wrong_id;
    for mut bad in [
        wire::BlockBundle { firehose_apply: event.encode_to_vec(), ..good.clone() },
        wire::BlockBundle { transaction_ret: ret.encode_to_vec(), ..good.clone() },
    ] {
        bad.digest = journal::block_digest(&bad);
        let why = r.import(&bad).err().expect("refused");
        assert!(why.contains("other transactions"), "{why}");
        assert_eq!(r.head().unwrap().0, 0);
        assert!(r.stores.transactions.scan_all().unwrap().is_empty());
    }
    let _ = std::fs::remove_file(r.root.join("incoming.pb"));
    r.import(&good).unwrap();
}
/// Body, events and receipts agree, and the header has another root: a transaction was lost
/// before they were made. Nothing is written, and the mark does not go past such a block.
#[test]
fn a_block_that_lost_a_transaction_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let [paid] = signed_transfers(&r);
    let good = bundle_with(&r, &paid);
    let mut bad = good.clone();
    let mut block = Block::decode(bad.raw_block.as_slice()).unwrap();
    block.transactions.clear();
    bad.raw_block = block.encode_to_vec();
    let mut event = fh::BlockApplied::decode(bad.firehose_apply.as_slice()).unwrap();
    event.txs.clear();
    bad.firehose_apply = event.encode_to_vec();
    let mut ret = tron_proto::TransactionRet::decode(bad.transaction_ret.as_slice()).unwrap();
    ret.transactioninfo.clear();
    bad.transaction_ret = ret.encode_to_vec();
    bad.digest = journal::block_digest(&bad);
    let why = r.import(&bad).err().expect("refused");
    assert!(why.contains("block 1 ") && why.contains("root"), "{why}");
    assert_eq!(r.head().unwrap().0, 0);
    assert!(r.stores.transactions.scan_all().unwrap().is_empty());
    let _ = std::fs::remove_file(r.root.join("incoming.pb"));
    r.import(&good).unwrap();
}
/// To another branch and back: the transaction was at one height, at another, and is at
/// the first again.
#[test]
fn a_rewind_and_the_way_back_know_where_a_transaction_is() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let [first, paid, other] = signed_transfers(&r);
    let common = bundle_with(&r, &first);
    r.import(&common).unwrap();
    // What is taken back was executed here and is not final.
    let back = || assert!(r.align_anchor(1, &common.block_id).unwrap());
    let told = || pool_of(&r).submit_local(&paid.encode_to_vec()).err().map(|e| e.refusal_code());
    let there = Some(tron_mempool::RefusalCode::Duplicate);
    let mut seen = Vec::new();
    let taken = executed_here_with(&r, temp.path(), &paid);
    seen.push(told());
    back();
    seen.push(told());
    executed_here_with(&r, temp.path(), &other);
    seen.push(told());
    executed_here_with(&r, temp.path(), &paid);
    seen.push(told());
    back();
    r.import(&taken).unwrap();
    seen.push(told());
    assert_eq!(seen, [there, None, None, there, there]);
}
#[test]
fn import_failure_never_advances_cursor_and_recovery_finishes_event() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let mut bad = bundle(&r);
    let mut event = fh::BlockApplied::decode(bad.firehose_apply.as_slice()).unwrap();
    event.trx_balances_complete = false;
    bad.firehose_apply = event.encode_to_vec();
    bad.digest = journal::block_digest(&bad);
    assert!(r.import(&bad).is_err());
    assert_eq!(r.head().unwrap().0, 0);
    assert_eq!(r.cursor.lock().unwrap().height, 0);
    assert!(!r.has_pending_import());
    let good = bundle(&r);
    journal::atomic_write(&r.root.join("incoming.pb"), &pending(&good)).unwrap();
    r.recover().unwrap();
    assert_eq!(r.cursor.lock().unwrap().height, 1);
    assert_eq!(r.local_ack(1).unwrap().unwrap().digest, good.digest);
}
#[test]
fn automatic_entry_and_handoff_use_solid_barrier() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    r.switch_mode(false).unwrap();
    let status = wire::Status {
        head: 10,
        solid: 6,
        solid_id: vec![1; 32],
        ..Default::default()
    };
    assert!(!r.observe_status(&status).unwrap());
    assert!(!r.observe_status(&status).unwrap());
    assert!(r.observe_status(&status).unwrap());
    let b = bundle(&r);
    r.import(&b).unwrap();
    let caught = wire::Status {
        head: 7,
        solid: 1,
        solid_id: b.block_id,
        ..Default::default()
    };
    assert!(!r.observe_status(&caught).unwrap());
}
#[test]
fn reversible_suffix_rewinds_events_and_finality_conflict_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let filters = tron_rpc::FilterRegistry::new();
    let r = rig(temp.path(), config());
    r.hook.attach_filters(filters.clone());
    let filter = filters.create(tron_rpc::FilterKind::BlockHeader).unwrap();
    let told = || {
        let (_, events) = filters.changes(filter).unwrap();
        events.iter().map(|e| (e.id.as_bytes().to_vec(), e.removed)).collect::<Vec<_>>()
    };
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = executed_here(&r, temp.path());
    let both = [(first.block_id.clone(), false), (second.block_id.clone(), false)];
    assert_eq!(told(), both);
    let last_shown = || filters.last_shown().unwrap().id.as_bytes().to_vec();
    assert_eq!(last_shown(), second.block_id);
    assert_eq!(r.status().unwrap().solid, 1);
    assert!(!r.align_anchor(2, &[9; 32]).unwrap());
    assert!(r.align_anchor(1, &first.block_id).unwrap());
    assert_eq!(r.head().unwrap().0, 1);
    assert_eq!(last_shown(), first.block_id);
    assert_eq!(
        r.stores.storage_row.get(b"sample").unwrap(),
        Some(1i64.to_be_bytes().to_vec())
    );
    assert!(r
        .align_anchor(1, &[9; 32])
        .unwrap_err()
        .contains("SOLID_CONFLICT"));
    // The replacement block has the same state changes and must reuse no
    // donor event sequence; this node's log emits UNWIND then APPLY.
    r.import(&second).unwrap();
    assert_eq!(r.head().unwrap().0, 2);
    assert_eq!(told(), [], "the same block again is no change of branch");
}
/// A store that takes no rows while it is full.
struct Full(MemBackend, std::sync::atomic::AtomicBool);
impl KvBackend for Full {
    fn get(&self, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        match self.1.load(Ordering::SeqCst) {
            true => Err(tron_chainbase::KvError::Backend("a full disk".into())),
            false => self.0.put(key, value),
        }
    }
    fn delete(&self, key: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
}
/// Every file below a directory, with what is in it.
fn files_of(root: &Path) -> Vec<(std::path::PathBuf, Vec<u8>)> {
    let mut found = Vec::new();
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        match path.is_dir() {
            true => found.extend(files_of(&path)),
            false => found.push((path.clone(), fs::read(&path).unwrap())),
        }
    }
    found.sort();
    found
}
/// Once the stores may not agree a rewind isn't begun, by whomever the node was stopped.
#[test]
fn a_node_that_was_stopped_takes_no_block_back() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = bundle(&r);
    r.import(&second).unwrap();
    DynamicPropertiesStore::new(r.stores.dyn_props.clone()).save_latest_solidified_block_num(1);
    r.leadership.halt.set("a commit failed");
    let left = files_of(&r.root);
    assert!(r.align_anchor(1, &first.block_id).is_err());
    let asked = wire::SnapshotOpen { request_id: "a".repeat(32), ..Default::default() };
    assert!(r.snapshot_open("donor", &asked).unwrap_err().contains("have failed"));
    assert_eq!(r.head().unwrap(), (2, second.block_id));
    assert!(!r.has_pending_import());
    assert!(files_of(&r.root) == left);
}
/// Which blocks may be taken back follows from the final height. One that no chain writes says
/// nothing of it, and nothing is taken back.
#[test]
fn no_block_is_taken_back_while_the_final_height_is_not_known() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = executed_here(&r, temp.path());
    let row = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
    r.stores.dyn_props.delete(row).unwrap();
    assert!(r.align_anchor(1, &first.block_id).is_err() && r.status().is_err());
    for height in [vec![], vec![0], vec![1; 9], (-1i64).to_be_bytes().to_vec()] {
        r.stores.dyn_props.put(row, &height).unwrap();
        assert!(r.align_anchor(1, &first.block_id).is_err(), "{height:?}");
        assert!(r.status().is_err(), "{height:?}");
    }
    r.stores.dyn_props.put(row, &3i64.to_be_bytes()).unwrap();
    assert!(r.align_anchor(1, &first.block_id).is_err());
    assert_eq!(r.head().unwrap(), (2, second.block_id));
    r.stores.dyn_props.put(row, &1i64.to_be_bytes()).unwrap();
    assert!(r.align_anchor(1, &first.block_id).unwrap());
    assert_eq!(r.head().unwrap(), (1, first.block_id));
}
/// The state and the index of blocks do not agree on which block is the last one. A partner is
/// told nothing, no block is taken or taken back and nothing is written down; once they agree
/// again the same calls succeed.
#[test]
fn partners_exchange_nothing_on_a_head_the_index_does_not_name() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = executed_here(&r, temp.path());
    let third = bundle(&r);
    let mut other = second.block_id.clone();
    other[31] ^= 1;
    let (index, height) = (&r.stores.block_index, 2i64.to_be_bytes());
    let left = files_of(&r.root);
    let ask = wire::Fetch { after_height: 0, after_id: r.network.clone(), ..Default::default() };
    let snapshot = wire::SnapshotOpen { request_id: "a".repeat(32), ..Default::default() };
    for named in [Some(&other), None] {
        match named {
            Some(id) => index.put(&height, id).unwrap(),
            None => index.delete(&height).unwrap(),
        }
        let answers = [
            ("status", r.status().is_err()),
            ("export", r.export_next(&ask).is_err()),
            ("ack", r.local_ack(2).is_err()),
            ("align to the last", r.align_anchor(2, &other).is_err()),
            ("align below", r.align_anchor(1, &first.block_id).is_err()),
            ("import", r.import(&third).is_err()),
            ("snapshot", r.snapshot_open("donor", &snapshot).is_err_and(|e| e.contains("the index has"))),
        ];
        assert_eq!(answers.map(|(what, refused)| (what, refused)), answers.map(|(what, _)| (what, true)), "{named:?}");
        assert_eq!(r.head().unwrap(), (2, second.block_id.clone()));
        assert!(files_of(&r.root) == left && !r.leadership.halt.is_set(), "{named:?}");
    }
    index.put(&height, &second.block_id).unwrap();
    assert_eq!(r.status().unwrap().head_id, second.block_id);
    assert!(r.align_anchor(1, &first.block_id).unwrap());
    r.import(&second).unwrap();
    assert_eq!(r.head().unwrap(), (2, second.block_id));
    r.import(&third).unwrap();
}
/// Consumers were told that imported blocks are final. If the node's own final height is lower, as
/// that of a base put back is, no such block is taken back all the same, and the log is asked before
/// the state changes. The chain does not wait for the log: no block of a partner is taken then, so
/// the node executes them itself, and for good if the log has ended.
#[test]
fn a_log_that_refuses_a_partner_does_not_hold_the_node_back() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    r.import(&bundle(&r)).unwrap();
    DynamicPropertiesStore::new(r.stores.dyn_props.clone()).save_latest_solidified_block_num(1);
    let goes_on_alone = |what: &str, rows: &Vec<Vec<(Vec<u8>, Vec<u8>)>>| {
        assert!(rows_of(&r.stores) == *rows, "{what}");
        assert!(!r.has_pending_import() && !r.leadership.halt.is_set(), "{what}");
        assert!(!r.is_assisted(), "{what}: it would ask its partner for ever");
        let far = wire::Status { head: 30, solid: 20, solid_id: vec![1; 32], ..Default::default() };
        assert!((0..4).all(|_| !r.observe_status(&far).unwrap()), "{what}");
        execute_next(&r, temp.path());
    };
    let rows = rows_of(&r.stores);
    assert!(r.align_anchor(1, &first.block_id).unwrap_err().contains("told to be final"));
    goes_on_alone("align", &rows);
    r.switch_mode(true).unwrap();
    let next = bundle(&r);
    assert!(r.hook.on_assisted_rewind(1).is_err());
    let rows = rows_of(&r.stores);
    assert!(r.import(&next).unwrap_err().contains("told to be final"));
    // A state that differed may be tried again after a while. The log does not come back.
    r.policy.lock().unwrap().state_refused_at = None;
    goes_on_alone("import", &rows);
}
/// That the log has ended is told once, when it does, and not with every block after it.
#[test]
fn the_operator_is_told_once_that_the_log_has_ended() {
    use crate::critical_notifications::sent;
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    r.import(&bundle(&r)).unwrap();
    r.import(&bundle(&r)).unwrap();
    r.switch_mode(false).unwrap();
    sent::take();
    for _ in 0..2 {
        assert!(r.hook.on_assisted_rewind(1).is_err());
    }
    for _ in 0..3 {
        execute_next(&r, temp.path());
    }
    assert_eq!(sent::take(), ["node_firehose_log_ended"]);
}
/// A block goes to a partner as final. With a final height above the head none does.
#[test]
fn no_block_is_given_away_while_the_final_height_is_above_the_head() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = bundle(&r);
    r.import(&second).unwrap();
    let dp = DynamicPropertiesStore::new(r.stores.dyn_props.clone());
    let ask = wire::Fetch { after_height: 1, after_id: first.block_id.clone(), ..Default::default() };
    for (height, given) in [(1, Some(false)), (3, None), (2, Some(true))] {
        dp.save_latest_solidified_block_num(height);
        assert_eq!(r.status().ok().map(|status| (status.head, status.solid)), given.map(|_| (2, height)));
        assert_eq!(r.export_next(&ask).ok().map(|block| block.is_some()), given, "{height}");
    }
}
/// The heights and the name of the last block are read one after another while a block is taken
/// or put back. What does not agree for that moment is read again between two blocks, and is
/// neither told to the partner nor an error to him.
#[test]
fn what_disagrees_while_a_block_is_taken_is_read_again_after_it() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    let dp = DynamicPropertiesStore::new(r.stores.dyn_props.clone());
    let index = &r.stores.block_index;
    let height = 1i64.to_be_bytes();
    let puts: [(&str, &dyn Fn(bool)); 2] = [
        ("the final height above", &|half| dp.save_latest_solidified_block_num(if half { 2 } else { 1 })),
        ("no name yet", &|half| match half {
            true => index.delete(&height).unwrap(),
            false => index.put(&height, &first.block_id).unwrap(),
        }),
    ];
    for (what, put) in puts {
        let taking = r.leadership.lock_apply();
        put(true);
        std::thread::scope(|threads| {
            let asked = threads.spawn(|| r.status());
            while !asked.is_finished() && !r.leadership.readers_waiting() {
                std::thread::yield_now();
            }
            put(false);
            drop(taking);
            let status = asked.join().unwrap().unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_eq!((status.head, status.solid, status.solid_id), (1, 1, first.block_id.clone()), "{what}");
        });
    }
}
/// The state of an imported block is committed before its results are stored. Until all
/// of it is there clients see the block before, and only the next start goes on.
#[test]
fn an_import_that_fails_on_its_way_is_not_seen_and_is_ended_by_the_next_start() {
    let temp = tempfile::tempdir().unwrap();
    let results = Arc::new(Full(MemBackend::new(), false.into()));
    let filters = tron_rpc::FilterRegistry::new();
    let mut stores = stores();
    stores.transaction_ret = results.clone();
    let r = rig_over(temp.path(), config(), stores);
    r.hook.attach_filters(filters.clone());
    let last_shown = || filters.last_shown().unwrap().id.as_bytes().to_vec();
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = bundle(&r);
    results.1.store(true, Ordering::SeqCst);
    assert!(r.import(&second).is_err());
    assert_eq!((r.head().unwrap().0, last_shown()), (2, first.block_id.clone()));
    results.1.store(false, Ordering::SeqCst);
    assert!(r.leadership.halt.is_set());
    let files = || files_of(&r.root);
    let left = files();
    assert!(left.iter().any(|(name, _)| name.ends_with("incoming.pb")));
    assert!(r.import(&second).is_err());
    let third = bundle(&r);
    let proof = journal::semantic_digest(&second).unwrap();
    assert!(r.import(&third).is_err());
    assert!(r.import_with_anchor(&third, Some(&proof)).is_err());
    assert!(r.align_anchor(1, &first.block_id).is_err());
    assert!(r.align_anchor(2, &second.block_id).is_err());
    // The partner has block 2 final, at which a receiver goes over to its own execution.
    let caught = wire::Status { head: 2, solid: 2, solid_id: second.block_id.clone(), ..Default::default() };
    assert!(r.observe_status(&caught).unwrap(), "it stays a receiver");
    assert!(r.switch_mode(false).is_err());
    assert!(files() == left, "what the next start goes on from is untouched");
    assert_eq!((r.head().unwrap().0, last_shown()), (2, first.block_id.clone()));

    let khaos = Arc::new(tron_consensus::KhaosDb::new());
    let lead = Arc::new(crate::sync::SyncLeadership::new());
    let next = AssistRuntime::open(config(), temp.path(), r.stores.clone(), r.hook.clone(), lead, khaos).unwrap();
    next.recover().unwrap();
    assert!(!next.has_pending_import());
    assert_eq!((next.head().unwrap().0, last_shown()), (2, second.block_id));
    assert!(results.get(&2i64.to_be_bytes()).unwrap().is_some());
}
/// Settings that do not take the final height while `.1` says so.
struct NoFinalHeight(MemBackend, AtomicBool);
impl KvBackend for NoFinalHeight {
    fn get(&self, key: &[u8]) -> Kv<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Kv<()> {
        let of_it = key == tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
        match of_it && self.1.load(Ordering::SeqCst) {
            true => Err(tron_chainbase::KvError::Backend("a full disk".into())),
            false => self.0.put(key, value),
        }
    }
    fn delete(&self, key: &[u8]) -> Kv<()> {
        self.0.delete(key)
    }
    fn scan_all(&self) -> Kv<Vec<(Vec<u8>, Vec<u8>)>> {
        self.0.scan_all()
    }
}
/// The state of an imported block is committed, and its final height cannot be written. The node stops with the
/// file, the cursor and the final height as they were, no Ack is given and nobody has the block shown. The lock is
/// whole. The next start ends the import.
#[test]
fn an_import_whose_final_height_is_not_written_is_ended_by_the_next_start() {
    let temp = tempfile::tempdir().unwrap();
    let settings = Arc::new(NoFinalHeight(MemBackend::new(), false.into()));
    let mut s = stores();
    s.dyn_props = settings.clone();
    let r = rig_over(temp.path(), config(), s.clone());
    let filters = tron_rpc::FilterRegistry::new();
    r.hook.attach_filters(filters.clone());
    let first = bundle(&r);
    r.import(&first).unwrap();
    let second = bundle(&r);
    let final_num = || DynamicPropertiesStore::new(s.dyn_props.clone()).latest_solidified_block_num();
    let cursor = || fs::read(temp.path().join("assisted-sync/receiver.json")).unwrap();
    let before = cursor();

    settings.1.store(true, Ordering::SeqCst);
    let told = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| r.import(&second)));
    assert!(matches!(told, Ok(Err(_))), "{told:?}");
    assert_eq!((r.head().unwrap().0, final_num()), (2, Some(1)));
    assert!(cursor() == before && r.cursor.lock().unwrap().height == 1);
    assert!(r.has_pending_import() && r.leadership.halt.is_set());
    assert_eq!(filters.last_shown().unwrap().id.as_bytes()[..], first.block_id[..]);
    assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(r.leadership.lock_apply()))).is_ok());
    drop(r);

    settings.1.store(false, Ordering::SeqCst);
    let goes_on_from = before_the_repair(&config(), temp.path(), &s).unwrap();
    assert_eq!(crate::final_blocks::repair(&s, temp.path(), goes_on_from).unwrap(), None);
    let r = opened_over(temp.path(), &s);
    assert_eq!((r.head().unwrap(), final_num()), ((2, second.block_id.clone()), Some(2)));
    assert_eq!((r.cursor.lock().unwrap().height, r.has_pending_import()), (2, false));
}
/// The commit of a partner's block, or of the way back to a common block, ends half way:
/// the node has stopped, and the next start finishes what was begun.
#[test]
fn a_commit_that_fails_in_an_import_or_a_rewind_stops_the_node() {
    for rewind in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let rows = Arc::new(Full(MemBackend::new(), false.into()));
        let mut stores = stores();
        stores.storage_row = rows.clone();
        let r = rig_over(temp.path(), config(), stores);
        let first = bundle(&r);
        r.import(&first).unwrap();
        // An imported block is final at once and not taken back.
        executed_here_with_a_row(&r, temp.path());
        let third = bundle(&r);
        rows.1.store(true, Ordering::SeqCst);
        if rewind {
            assert!(r.align_anchor(1, &first.block_id).is_err());
        } else {
            assert!(r.import(&third).is_err());
        }
        rows.1.store(false, Ordering::SeqCst);
        assert!(r.leadership.halt.is_set(), "rewind {rewind}");
        let checkpoints = tron_chainbase::CheckPointV2::new(temp.path());
        let left = checkpoints.list().unwrap();
        assert_eq!(left.len(), 1, "rewind {rewind}");
        assert!(r.import(&third).is_err() && r.align_anchor(1, &first.block_id).is_err());
        assert_eq!(checkpoints.list().unwrap(), left, "rewind {rewind}");

        crate::runtime::recover_own_checkpoints(&r.stores, &checkpoints).unwrap();
        let khaos = Arc::new(tron_consensus::KhaosDb::new());
        let lead = Arc::new(crate::sync::SyncLeadership::new());
        let next = AssistRuntime::open(config(), temp.path(), r.stores.clone(), r.hook.clone(), lead, khaos).unwrap();
        next.recover().unwrap();
        assert!(!next.has_pending_import());
        let head: i64 = if rewind { 1 } else { 3 };
        assert_eq!(next.head().unwrap().0, head);
        assert_eq!(rows.get(b"sample").unwrap(), Some(head.to_be_bytes().to_vec()));
    }
}
/// What a block that has left the chain, or never came in, has left at its height.
fn record_of_another_block() -> BlockUndoRecord {
    let mut record = BlockUndoRecord::new();
    for (store, key, before) in [
        (UndoStoreId::DynProps, &b"latest_block_header_hash"[..], vec![7; 32]),
        (UndoStoreId::StorageRow, b"sample", b"of another branch".to_vec()),
    ] {
        record.push(tron_chainbase::UndoEntry { store, key: key.to_vec(), before: Some(before) });
    }
    record
}
/// The record of a block upon `below`, which says that it was of `number`. It has a row that no block here writes, so no
/// record applied after it hides what it did.
fn record_upon(number: i64, below: &[u8]) -> BlockUndoRecord {
    let mut record = BlockUndoRecord::new();
    for (store, key, before) in [
        (UndoStoreId::DynProps, &b"latest_block_header_number"[..], number.to_be_bytes().to_vec()),
        (UndoStoreId::DynProps, b"latest_block_header_hash", below.to_vec()),
        (UndoStoreId::StorageRow, b"of another branch", b"left by it".to_vec()),
    ] {
        record.push(tron_chainbase::UndoEntry { store, key: key.to_vec(), before: Some(before) });
    }
    record
}
fn undo_bytes(s: &OpenedStores, height: i64) -> Option<Vec<u8>> {
    s.block_undo.backend().get(&height.to_be_bytes()).unwrap()
}

/// One process, which ends before its write of this number, whichever store that is to.
struct Process {
    ends_before: usize,
    counts: AtomicBool,
    writes: std::sync::atomic::AtomicUsize,
    gone: AtomicBool,
}
struct OfProcess(Arc<dyn KvBackend>, Arc<Process>);
type Kv<T> = std::result::Result<T, tron_chainbase::KvError>;
impl OfProcess {
    fn write(&self, write: impl FnOnce() -> Kv<()>) -> Kv<()> {
        let process = &self.1;
        if process.gone.load(Ordering::SeqCst) {
            return Err(tron_chainbase::KvError::Backend("the process has ended".into()));
        }
        if process.counts.load(Ordering::SeqCst) && process.writes.fetch_add(1, Ordering::SeqCst) + 1 == process.ends_before {
            process.gone.store(true, Ordering::SeqCst);
            std::panic::resume_unwind(Box::new("the process ends"));
        }
        write()
    }
}
impl KvBackend for OfProcess {
    fn get(&self, key: &[u8]) -> Kv<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Kv<()> {
        self.write(|| self.0.put(key, value))
    }
    fn delete(&self, key: &[u8]) -> Kv<()> {
        self.write(|| self.0.delete(key))
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Kv<()> {
        self.write(|| self.0.write_batch(ops))
    }
    fn scan_all(&self) -> Kv<Vec<(Vec<u8>, Vec<u8>)>> {
        self.0.scan_all()
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Kv<Vec<(Vec<u8>, Vec<u8>)>> {
        self.0.scan_from(start, limit)
    }
}
/// The stores a received block is written to, as `process` has them.
fn of_process(s: &OpenedStores, process: &Arc<Process>) -> OpenedStores {
    let over = |store: &Arc<dyn KvBackend>| -> Arc<dyn KvBackend> { Arc::new(OfProcess(store.clone(), process.clone())) };
    let mut its = s.clone();
    for store in [
        &mut its.dyn_props,
        &mut its.storage_row,
        &mut its.blocks,
        &mut its.block_index,
        &mut its.transaction_ret,
        &mut its.transactions,
    ] {
        *store = over(store);
    }
    its.block_undo = tron_chainbase::BlockUndoStore::new(over(s.block_undo.backend()));
    its
}
/// A receiver over stores that have a chain already.
fn opened_over(path: &Path, s: &OpenedStores) -> AssistRuntime {
    let log = FirehoseWriter::open(
        path.join("firehose"),
        1 << 24,
        s.blocks.clone(),
        s.block_index.clone(),
        s.transaction_ret.clone(),
        s.dyn_props.clone(),
    );
    let hook = IndexHook::new(s.transaction_ret.clone()).with_firehose(Arc::new(log.unwrap()));
    let lead = Arc::new(crate::sync::SyncLeadership::new());
    let khaos = Arc::new(tron_consensus::KhaosDb::new());
    AssistRuntime::open(config(), path, s.clone(), Arc::new(hook), lead, khaos).unwrap()
}

/// At the height of a received block the undo record of another one is left. Wherever the node stops
/// between two writes to its stores: once the state is that of the block, the record is its own too, and the next
/// start ends as if nothing had stopped.
#[test]
fn a_received_block_has_its_undo_record_before_its_state_wherever_the_node_stops() {
    let rows = |s: &OpenedStores| {
        let stores = [
            ("settings", &s.dyn_props),
            ("rows of contracts", &s.storage_row),
            ("blocks", &s.blocks),
            ("names", &s.block_index),
            ("results", &s.transaction_ret),
            ("transactions", &s.transactions),
            ("undo records", s.block_undo.backend()),
        ];
        stores.map(|(name, store)| {
            let mut rows = store.scan_all().unwrap();
            rows.sort();
            (name, rows)
        })
    };
    let begin = |path: &Path| {
        let s = stores();
        let r = rig_over(path, config(), s.clone());
        r.import(&bundle(&r)).unwrap();
        r.import(&bundle(&r)).unwrap();
        s.block_undo.put(3, &record_of_another_block()).unwrap();
        s
    };
    let whole = tempfile::tempdir().unwrap();
    let s = begin(whole.path());
    let r = opened_over(whole.path(), &s);
    r.import(&bundle(&r)).unwrap();
    let expected = rows(&s);

    let mut wrong = Vec::new();
    for ends_before in 1.. {
        let temp = tempfile::tempdir().unwrap();
        let s = begin(temp.path());
        let process = Arc::new(Process {
            ends_before,
            counts: false.into(),
            writes: 0.into(),
            gone: false.into(),
        });
        let r = opened_over(temp.path(), &of_process(&s, &process));
        let third = bundle(&r);
        process.counts.store(true, Ordering::SeqCst);
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| r.import(&third).map(drop)));
        drop(r);
        if !process.gone.load(Ordering::SeqCst) {
            ended.unwrap().unwrap();
            assert!(ends_before > 6, "so few writes: {}", ends_before - 1);
            break;
        }
        assert!(ended.is_err() && temp.path().join("assisted-sync/incoming.pb").exists());

        let checkpoints = tron_chainbase::CheckPointV2::new(temp.path());
        crate::runtime::recover_own_checkpoints(&s, &checkpoints).unwrap();
        let own = journal::undo_record(&third).unwrap();
        if read_head(&s).unwrap().0 == 3 && undo_bytes(&s, 3) != Some(own) {
            wrong.push(format!("before write {ends_before}: the state is of block 3, the undo record of another"));
        }
        let goes_on_from = before_the_repair(&config(), temp.path(), &s).unwrap();
        assert_eq!(crate::final_blocks::repair(&s, temp.path(), goes_on_from).unwrap(), None);
        let r = opened_over(temp.path(), &s);
        let differ: Vec<_> = rows(&s).into_iter().zip(&expected).filter(|(l, r)| l != *r).map(|(l, _)| l.0).collect();
        if !differ.is_empty() || r.has_pending_import() {
            wrong.push(format!("before write {ends_before}, after the next start: other {differ:?}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// Five blocks, and the way back to the third is written down and not begun. A row is changed by block 3 alone,
/// so no record of the way back has it. Returns the ids of the blocks.
fn on_the_way_back(r: &Arc<AssistRuntime>, path: &Path) -> Vec<Vec<u8>> {
    for height in 1..=3 {
        let mut next = bundle(r);
        if height == 3 {
            next.deltas.push(Delta { store: UndoStoreId::StorageRow as u32, key: OF_BLOCK_3.to_vec(), before: None, after: Some(vec![3]) });
            next.deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
            next.before_digest = journal::before_digest_of(&next);
            next.digest = journal::block_digest(&next);
        }
        r.import(&next).unwrap();
    }
    executed_here_with_a_row(r, path);
    executed_here_with_a_row(r, path);
    let plan = Rewind {
        height: 3,
        block_id: r.canonical_id(3).unwrap(),
        records: [5, 4].map(|height| (height, undo_bytes(&r.stores, height).unwrap())).to_vec(),
    };
    journal::atomic_write(&r.root.join("rewind.json"), &serde_json::to_vec(&plan).unwrap()).unwrap();
    (1..=5).map(|height| r.canonical_id(height).unwrap()).collect()
}
const OF_BLOCK_3: &[u8] = b"of block 3";

/// What of a block is lost, or not that of the block.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Lost {
    Name(i64),
    Body(i64),
    OtherName(i64),
    HalfTheBody(i64),
}

impl Lost {
    /// Takes it away. Returns what puts it back.
    fn from(self, s: &OpenedStores) -> impl Fn(&OpenedStores) + use<> {
        let (Self::Name(height) | Self::Body(height) | Self::OtherName(height) | Self::HalfTheBody(height)) = self;
        let name = s.block_index.get(&height.to_be_bytes()).unwrap().unwrap();
        let body = s.blocks.get(&name).unwrap().unwrap();
        match self {
            Self::Name(_) => s.block_index.delete(&height.to_be_bytes()).unwrap(),
            Self::Body(_) => s.blocks.delete(&name).unwrap(),
            Self::OtherName(_) => s.block_index.put(&height.to_be_bytes(), &[&name[..8], &[7; 24]].concat()).unwrap(),
            Self::HalfTheBody(_) => s.blocks.put(&name, &body[..body.len() / 2]).unwrap(),
        }
        move |s: &OpenedStores| {
            s.block_index.put(&height.to_be_bytes(), &name).unwrap();
            s.blocks.put(&name, &body).unwrap();
        }
    }
}

/// `apply_rewind` alone, over a state that its plan is not of: the repair of an earlier build went to block 2, or
/// block 3, to go back to, is not whole, has lost its name or gave it to another block. It is refused before
/// anything is changed. The state of block 2 with the records of 5 and 4 would call itself that of block 3, and
/// have a row that only block 3 changes as it was before.
#[test]
fn a_way_back_over_another_state_changes_nothing() {
    for (what, lost) in [
        ("the state is of block 2", None),
        ("no name", Some(Lost::Name(3))),
        ("another name", Some(Lost::OtherName(3))),
        ("no body", Some(Lost::Body(3))),
        ("half a body", Some(Lost::HalfTheBody(3))),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), config());
        let ids = on_the_way_back(&r, temp.path());
        let put_back = lost.map(|lost| lost.from(&r.stores));
        if lost.is_none() {
            let checkpoint = tron_chainbase::CheckPointV2::new(temp.path());
            for height in (3..=5).rev() {
                let state = r.stores.to_state_backends();
                tron_executor::rollback_block_with_checkpoint(&state, height, &r.stores.block_undo, &checkpoint).unwrap();
            }
            assert_eq!(r.head().unwrap(), (2, ids[1].clone()));
            assert_eq!(r.stores.storage_row.get(OF_BLOCK_3).unwrap(), None);
        }
        let all = || (rows_of(&r.stores), r.cursor.lock().unwrap().height, files_of(&r.root));
        let before = all();
        let plan: Rewind = serde_json::from_slice(&fs::read(r.root.join("rewind.json")).unwrap()).unwrap();
        for _ in 0..2 {
            let told = r.apply_rewind(&plan);
            assert!(told.is_err() && all() == before, "{what}: {told:?}");
        }
        assert!(r.recover().is_err() && all() == before, "{what}");
        if let Some(put_back) = put_back {
            put_back(&r.stores);
            r.recover().unwrap();
            assert_eq!(r.head().unwrap(), (3, ids[2].clone()), "{what}");
            assert_eq!(r.stores.storage_row.get(OF_BLOCK_3).unwrap(), Some(vec![3]), "{what}");
            assert!(!r.has_pending_import(), "{what}");
        }
    }
}

/// A plan whose records are not those of the blocks above, or do not lead to the block it names.
#[test]
fn a_way_back_by_other_records_changes_nothing() {
    type Change = fn(&mut Rewind);
    let changes: [(&str, Change); 7] = [
        ("none", |plan| plan.records.clear()),
        ("one is missing", |plan| drop(plan.records.pop())),
        ("in another order", |plan| plan.records.reverse()),
        ("one is cut short", |plan| plan.records[1].1.truncate(9)),
        ("one of another block 4", |plan| plan.records[1].1 = record_of_another_block().encode()),
        ("one of another block 5", |plan| plan.records[0].1 = record_of_another_block().encode()),
        ("one of another block 5, which is there no more", |plan| plan.records[0].1 = record_of_another_block().encode()),
    ];
    for (what, change) in changes {
        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), config());
        on_the_way_back(&r, temp.path());
        if what.ends_with("no more") {
            // The state has come to block 4, which the record of block 5 must tell of.
            let checkpoint = tron_chainbase::CheckPointV2::new(temp.path());
            let state = r.stores.to_state_backends();
            tron_executor::rollback_block_with_checkpoint(&state, 5, &r.stores.block_undo, &checkpoint).unwrap();
        }
        let mut plan: Rewind = serde_json::from_slice(&fs::read(r.root.join("rewind.json")).unwrap()).unwrap();
        change(&mut plan);
        let before = rows_of(&r.stores);
        let told = r.apply_rewind(&plan);
        assert!(told.is_err() && rows_of(&r.stores) == before, "{what}: {told:?}");
    }
}

/// With the state of block 6 or 5 and the way back to block 3: the record of any block that is still to be taken back is
/// that of another one, by the id or by the number of the block below, while all others are right. Whoever asks for
/// the way back, all rows and files stay as they are; with the right record it is gone.
#[test]
fn each_record_that_is_still_to_be_applied_is_proven() {
    let mut wrong = Vec::new();
    for (head, foreign, by_number) in
        [(6, 6), (6, 5), (6, 4), (5, 5), (5, 4)].into_iter().flat_map(|(head, foreign)| [(head, foreign, false), (head, foreign, true)])
    {
        for asked in ["the way back alone", "a partner", "a start"] {
            let case = format!("the state is of block {head}, the record of another block {foreign}, its number {by_number}, {asked}");
            let temp = tempfile::tempdir().unwrap();
            let r = rig(temp.path(), config());
            let mut ids = on_the_way_back(&r, temp.path());
            executed_here_with_a_row(&r, temp.path());
            ids.push(r.canonical_id(6).unwrap());
            let file = r.root.join("rewind.json");
            let below = &ids[foreign as usize - 2];
            let another = [&below[..31], &[below[31] ^ 1]].concat();
            let record = match by_number {
                true => record_upon(foreign - 2, below),
                false => record_upon(foreign - 1, &another),
            };
            let of = |height: i64| if height == foreign { record.encode() } else { undo_bytes(&r.stores, height).unwrap() };
            let with = |record: &dyn Fn(i64) -> Vec<u8>| {
                let records = [6, 5, 4].map(|height| (height, record(height))).to_vec();
                Rewind { height: 3, block_id: ids[2].clone(), records }
            };
            let (whole, plan) = (with(&|height| undo_bytes(&r.stores, height).unwrap()), with(&of));
            let on_disk = |plan: &Rewind| journal::atomic_write(&file, &serde_json::to_vec(plan).unwrap()).unwrap();
            on_disk(&plan);
            if head == 5 {
                // Block 6 has been taken back already, its name too.
                let checkpoint = tron_chainbase::CheckPointV2::new(temp.path());
                let state = r.stores.to_state_backends();
                tron_executor::rollback_block_with_checkpoint(&state, 6, &r.stores.block_undo, &checkpoint).unwrap();
                r.stores.block_index.delete(&6i64.to_be_bytes()).unwrap();
            }
            let own = undo_bytes(&r.stores, foreign).unwrap();
            if asked == "a partner" {
                fs::remove_file(&file).unwrap();
                r.stores.block_undo.put(foreign, &record).unwrap();
            }
            let all = || (rows_of(&r.stores), r.cursor.lock().unwrap().height, files_of(&r.root));
            let before = all();
            let told: std::result::Result<(), String> = match asked {
                "the way back alone" => r.apply_rewind(&plan),
                "a partner" => r.align_anchor(3, &ids[2]).map(drop),
                _ => match before_the_repair(&config(), temp.path(), &r.stores) {
                    Err(why) => r.recover().map_err(|_| why),
                    Ok(_) => Ok(()),
                },
            };
            if told.is_ok() || all() != before || r.leadership.halt.is_set() {
                wrong.push(format!("{case}: {told:?}, changed: {}", all() != before));
                continue;
            }
            if asked == "a partner" {
                r.stores.block_undo.backend().put(&foreign.to_be_bytes(), &own).unwrap();
                assert!(r.align_anchor(3, &ids[2]).unwrap(), "{case}");
            } else {
                on_disk(&whole);
                r.recover().unwrap();
            }
            assert_eq!(r.head().unwrap(), (3, ids[2].clone()), "{case}");
            assert_eq!(r.stores.storage_row.get(b"sample").unwrap(), Some(3i64.to_be_bytes().to_vec()), "{case}");
            assert_eq!((r.stores.storage_row.get(b"of another branch").unwrap(), r.has_pending_import()), (None, false), "{case}");
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The name of block 4 is lost, and there is another block 4 upon block 3. A record of block 5 that leads to that one is
/// refuted by the bytes of block 5, which name their parent. If these are lost and the names are there, those refute
/// it. With the bytes of a block and its name or the one below lost nothing does, and the way back is refused, also with
/// the right records and also right above the block to go back to; the repair of a start would have taken that block
/// back.
#[test]
fn a_record_is_held_against_the_bytes_of_its_block_and_the_name_below() {
    for (what, right, goes) in [
        ("the name below is lost", false, false),
        ("the bytes are lost", false, false),
        ("the name below is lost", true, true),
        ("the bytes are lost", true, true),
        ("the name and the bytes are lost", true, false),
        ("the bytes and the name below are lost", false, false),
        ("the bytes and the name below are lost", true, false),
        ("the bytes of block 4 and the name of block 3 are lost", true, false),
    ] {
        let case = format!("{what}, the right record: {right}");
        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), config());
        let ids = on_the_way_back(&r, temp.path());
        let (other, other_id) = signed(4, &ids[2], 1);
        r.stores.blocks.put(&other_id, &other.encode_to_vec()).unwrap();
        match what {
            "the name below is lost" => r.stores.block_index.delete(&4i64.to_be_bytes()).unwrap(),
            "the bytes are lost" => r.stores.blocks.delete(&ids[4]).unwrap(),
            "the bytes and the name below are lost" => {
                r.stores.blocks.delete(&ids[4]).unwrap();
                r.stores.block_index.delete(&4i64.to_be_bytes()).unwrap();
            }
            "the bytes of block 4 and the name of block 3 are lost" => {
                r.stores.blocks.delete(&ids[3]).unwrap();
                r.stores.block_index.delete(&3i64.to_be_bytes()).unwrap();
            }
            _ => {
                r.stores.block_index.delete(&5i64.to_be_bytes()).unwrap();
                r.stores.blocks.delete(&ids[4]).unwrap();
            }
        }
        let mut plan: Rewind = serde_json::from_slice(&fs::read(r.root.join("rewind.json")).unwrap()).unwrap();
        if !right {
            plan.records[0].1 = record_upon(4, &other_id).encode();
        }
        let before = rows_of(&r.stores);
        let told = r.apply_rewind(&plan);
        assert_eq!(told.is_ok(), goes, "{case}: {told:?}");
        assert!(goes || rows_of(&r.stores) == before, "{case}");
        if goes {
            assert_eq!(r.head().unwrap(), (3, ids[2].clone()), "{case}");
        }
    }
}

/// Any number may be in a file. None ends the process.
#[test]
fn a_way_back_with_heights_no_chain_has_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    on_the_way_back(&r, temp.path());
    let whole: Rewind = serde_json::from_slice(&fs::read(r.root.join("rewind.json")).unwrap()).unwrap();
    let before = rows_of(&r.stores);
    for heights in [[i64::MIN, i64::MIN + 1], [i64::MIN, i64::MAX], [i64::MIN + 1, i64::MIN], [i64::MAX, i64::MAX - 1], [0, -1], [4, 3]] {
        let records = heights.iter().zip(&whole.records).map(|(height, (_, record))| (*height, record.clone())).collect();
        let plan = Rewind { height: 3, block_id: whole.block_id.clone(), records };
        let told = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| r.apply_rewind(&plan)));
        assert!(matches!(told, Ok(Err(_))) && rows_of(&r.stores) == before, "{heights:?}: {told:?}");
    }
}

/// The undo record of block 4 is that of another block 4. The way back is refused before it is written down: such a
/// file would hold up every start. Nothing is stopped by it.
#[test]
fn a_way_back_that_cannot_be_followed_is_not_written_down() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let ids = on_the_way_back(&r, temp.path());
    fs::remove_file(r.root.join("rewind.json")).unwrap();
    let whole = r.stores.block_undo.get(4).unwrap().unwrap();
    r.stores.block_undo.put(4, &record_of_another_block()).unwrap();
    let before = rows_of(&r.stores);
    let told = r.align_anchor(3, &ids[2]);
    assert!(told.is_err() && rows_of(&r.stores) == before, "{told:?}");
    assert!(!r.has_pending_import() && !r.leadership.halt.is_set());
    r.stores.block_undo.put(4, &whole).unwrap();
    assert!(r.align_anchor(3, &ids[2]).unwrap());
    assert_eq!(r.head().unwrap(), (3, ids[2].clone()));
}

/// A loss of power in the middle of a way back has taken a block too, and the start that repairs that is cut as
/// well, before each of its writes in turn. The one after it ends both: the state is that of block 3.
#[test]
fn a_repair_and_a_way_back_cut_anywhere_are_ended_by_the_next_start() {
    let starts = |path: &Path, s: &OpenedStores| -> std::result::Result<AssistRuntime, String> {
        crate::runtime::recover_own_checkpoints(s, &tron_chainbase::CheckPointV2::new(path)).map_err(|e| e.to_string())?;
        let goes_on_from = before_the_repair(&config(), path, s)?;
        crate::final_blocks::repair(s, path, goes_on_from).map_err(|e| e.to_string())?;
        Ok(opened_over(path, s))
    };
    for lost in [Lost::Name(3), Lost::Body(4), Lost::Body(5)] {
        for ends_before in 1.. {
            let temp = tempfile::tempdir().unwrap();
            let r = rig(temp.path(), config());
            let ids = on_the_way_back(&r, temp.path());
            let s = r.stores.clone();
            drop(r);
            let _ = lost.from(&s);
            let process = Arc::new(Process { ends_before, counts: true.into(), writes: 0.into(), gone: false.into() });
            let cut = of_process(&s, &process);
            let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| starts(temp.path(), &cut).map(drop)));
            let gone = process.gone.load(Ordering::SeqCst);
            assert!(ended.is_err() == gone, "{lost:?}, before write {ends_before}");
            let r = starts(temp.path(), &s).unwrap_or_else(|e| panic!("{lost:?}, before write {ends_before}: {e}"));
            assert_eq!(r.head().unwrap(), (3, ids[2].clone()), "{lost:?}, before write {ends_before}");
            let row = |key: &[u8]| s.storage_row.get(key).unwrap();
            assert_eq!((row(b"sample"), row(OF_BLOCK_3)), (Some(3i64.to_be_bytes().to_vec()), Some(vec![3])), "{lost:?}, {ends_before}");
            let named: Vec<bool> = (1..=5i64).map(|height| s.block_index.get(&height.to_be_bytes()).unwrap().is_some()).collect();
            assert_eq!((named, r.has_pending_import()), (vec![true, true, true, false, false], false), "{lost:?}, {ends_before}");
            if !gone {
                ended.unwrap().unwrap();
                assert!(ends_before > 6, "{lost:?}: only {} writes", ends_before - 1);
                break;
            }
        }
    }
}

/// A store that counts the batches it writes and syncs at once, and how often it is synced beside them.
#[derive(Default)]
struct Synced(MemBackend, std::sync::atomic::AtomicUsize, std::sync::atomic::AtomicUsize);
impl KvBackend for Synced {
    fn get(&self, key: &[u8]) -> Kv<Option<Vec<u8>>> {
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Kv<()> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Kv<()> {
        self.0.delete(key)
    }
    fn write_batch_sync(&self, ops: &[WriteOp]) -> Kv<()> {
        self.1.fetch_add(1, Ordering::SeqCst);
        self.0.write_batch(ops)
    }
    fn sync_wal(&self) -> Kv<()> {
        self.2.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
#[test]
fn a_received_block_writes_its_undo_record_once() {
    let temp = tempfile::tempdir().unwrap();
    let (records, mut s) = (Arc::new(Synced::default()), stores());
    s.block_undo = tron_chainbase::BlockUndoStore::new(records.clone());
    let r = rig_over(temp.path(), config(), s);
    let count = || (records.1.load(Ordering::SeqCst), records.2.load(Ordering::SeqCst));
    for blocks in 1..=3 {
        r.import(&bundle(&r)).unwrap();
        assert_eq!(count(), (blocks, 2 * blocks));
    }
}

/// The last block was executed here, and its undo record is lost or of another block. The journal for the
/// partners has the values it replaced, and a start writes the record from it.
#[test]
fn a_start_has_the_undo_record_of_its_own_last_block_from_the_journal() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    r.switch_mode(false).unwrap();
    let (height, _) = execute_next(&r, temp.path());
    let record = || {
        let mut record = r.stores.block_undo.get(height).unwrap().expect("a record");
        record.entries.sort_by(|a, b| (a.store as u8, &a.key).cmp(&(b.store as u8, &b.key)));
        record.encode()
    };
    let own = record();
    for lost in [true, false] {
        match lost {
            true => r.stores.block_undo.delete(height).unwrap(),
            false => r.stores.block_undo.put(height, &record_of_another_block()).unwrap(),
        }
        r.recover().unwrap();
        assert!(record() == own, "lost {lost}");
    }
}

/// The start of a real node, on disk. The certificate for its partners is not there: that
/// ends it, and only after all that a stop had left undone is done.
#[cfg(not(any(feature = "private-network", feature = "devnet-fast")))]
mod starts {
    use super::*;

    const CAME_TO_ITS_PARTNERS: &str = "No such file or directory";

    fn at_home() -> AssistConfig {
        AssistConfig { bootstrap: false, ..config() }
    }

    fn start(path: &Path) -> std::result::Result<(), String> {
        start_with(path, at_home())
    }
    fn start_with(path: &Path, assist: AssistConfig) -> std::result::Result<(), String> {
        start_of(path, assist, false)
    }
    fn start_with_the_archive(path: &Path) -> std::result::Result<(), String> {
        start_of(path, at_home(), true)
    }
    fn start_of(path: &Path, assist: AssistConfig, archive: bool) -> std::result::Result<(), String> {
        // The first node of a process keeps this store open for ever.
        tron_chainbase::set_account_asset_backend(Arc::new(MemBackend::new()));
        let mut config = crate::NodeConfig { data_dir: path.into(), assist, ..Default::default() };
        config.assist.certificate_file = path.join("no-such-certificate");
        config.index.enable = true;
        config.index.firehose.enable = true;
        config.index.archive.enabled = archive;
        config.rpc.disabled = true;
        config.p2p.disabled = true;
        config.metrics.disabled = true;
        config.grpc.disabled = true;
        config.http.disabled = true;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let shutdown = crate::ShutdownSignal::new();
        // Without partners nothing else would end a start that is not refused. The bundler is opened after all
        // that a stop has left undone is done, and it has no key.
        if !config.assist.enable {
            config.bundler = Some(toml::from_str("enable = true").unwrap());
        }
        let told = runtime.block_on(crate::runtime::run(config, shutdown));
        told.map_err(|e| e.to_string())
    }
    fn came_to_its_partners(told: &std::result::Result<(), String>) -> bool {
        told.as_ref().is_err_and(|why| why.contains(CAME_TO_ITS_PARTNERS))
    }

    /// A store that takes no rows while the disk is full.
    struct Refusing(Arc<dyn KvBackend>, Arc<AtomicBool>);
    impl KvBackend for Refusing {
        fn get(&self, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
            match self.1.load(Ordering::SeqCst) {
                true => Err(tron_chainbase::KvError::Backend("a full disk".into())),
                false => self.0.put(key, value),
            }
        }
        fn delete(&self, key: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
        fn sync_wal(&self) -> std::result::Result<(), tron_chainbase::KvError> {
            self.0.sync_wal()
        }
        fn scan_all(&self) -> std::result::Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Breaks {
        Nowhere,
        BeforeItBegins,
        InTheCommit,
        BeforeTheBody,
        BeforeTheName,
        BeforeTheUndoRecord,
        BeforeTheCursor,
    }

    /// Two blocks, and a third that a partner brings or the way back to block 1, which breaks
    /// off. Returns what was in `incoming.pb` or would have been.
    fn broken_off(path: &Path, rewind: bool, breaks: Breaks) -> wire::BlockBundle {
        let told = start(path);
        assert!(came_to_its_partners(&told), "{told:?}");
        let full = Arc::new(AtomicBool::new(false));
        let mut stores = OpenedStores::open_tuned(path, 2, 32).unwrap();
        let over = |store: &Arc<dyn KvBackend>| Arc::new(Refusing(store.clone(), full.clone()));
        match breaks {
            Breaks::InTheCommit => stores.storage_row = over(&stores.storage_row),
            Breaks::BeforeTheBody => stores.blocks = over(&stores.blocks),
            Breaks::BeforeTheName => stores.block_index = over(&stores.block_index),
            Breaks::BeforeTheUndoRecord => {
                stores.block_undo = tron_chainbase::BlockUndoStore::new(over(stores.block_undo.backend()))
            }
            Breaks::Nowhere | Breaks::BeforeItBegins | Breaks::BeforeTheCursor => {}
        }
        let r = disk_rig_over(path, at_home(), stores);
        let first = bundle(&r);
        r.import(&first).unwrap();
        // An imported block is final at once and not taken back.
        if rewind {
            // This is mainnet's genesis: the witness of the test has to be in turn.
            let witness = [tron_crypto::address::Address::from_raw(ALICE)];
            tron_chainbase::WitnessScheduleStore::new(r.stores.witness_schedule.clone()).save_active(&witness).unwrap();
            executed_here_with_a_row(&r, path);
        } else {
            r.import(&bundle(&r)).unwrap();
        }
        // Besides the rows that change, one goes and one is new.
        r.stores.storage_row.put(b"gone", b"1").unwrap();
        let mut third = bundle(&r);
        for (key, before, after) in [(b"gone".to_vec(), Some(b"1".to_vec()), None), (b"new".to_vec(), None, Some(b"3".to_vec()))] {
            third.deltas.push(Delta { store: UndoStoreId::StorageRow as u32, key, before, after });
        }
        third.deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
        third.before_digest = journal::before_digest_of(&third);
        third.digest = journal::block_digest(&third);
        if breaks == Breaks::BeforeItBegins {
            return third;
        }
        full.store(true, Ordering::SeqCst);
        // Where the cursor is written first.
        let in_the_way = r.root.join("receiver.tmp");
        if breaks == Breaks::BeforeTheCursor {
            fs::create_dir(&in_the_way).unwrap();
        }
        let done = if rewind { r.align_anchor(1, &first.block_id).map(|_| ()) } else { r.import(&third).map(|_| ()) };
        assert_eq!(done.is_ok(), breaks == Breaks::Nowhere, "{breaks:?}: {done:?}");
        assert_eq!(r.has_pending_import(), breaks != Breaks::Nowhere, "{breaks:?}");
        let checkpoints = tron_chainbase::CheckPointV2::new(path).list().unwrap().len();
        assert_eq!(checkpoints, usize::from(breaks == Breaks::InTheCommit), "{breaks:?}");
        if breaks == Breaks::BeforeTheCursor {
            fs::remove_dir(&in_the_way).unwrap();
        }
        third
    }

    /// The state is of block 4 and the file goes back to block 1. The record of any of the blocks, also of the one in the
    /// middle, is that of another block, by the id or by the number of the block below, while the others are right.
    /// Every start is refused with all as it was. With the right records the next one ends the way back.
    #[test]
    fn a_start_is_refused_by_a_way_back_with_the_record_of_another_block() {
        let temp = tempfile::tempdir().unwrap();
        broken_off(temp.path(), true, Breaks::BeforeItBegins);
        let r = disk_rig(temp.path(), at_home());
        executed_here_with_a_row(&r, temp.path());
        executed_here_with_a_row(&r, temp.path());
        let ids = [1, 2, 3].map(|height| r.canonical_id(height).unwrap());
        let own = [4, 3, 2].map(|height| (height, undo_bytes(&r.stores, height).unwrap()));
        assert_eq!(r.head().unwrap().0, 4);
        drop(r);
        let file = temp.path().join("assisted-sync/rewind.json");
        let put = |records: &[(i64, Vec<u8>)]| {
            let plan = Rewind { height: 1, block_id: ids[0].clone(), records: records.to_vec() };
            journal::atomic_write(&file, &serde_json::to_vec(&plan).unwrap()).unwrap();
        };
        for (at, foreign) in [(0, 4), (1, 3), (2, 2)] {
            let below = &ids[foreign as usize - 2];
            let another = [&below[..31], &[below[31] ^ 1]].concat();
            for record in [record_upon(foreign - 1, &another), record_upon(foreign - 2, below)] {
                let mut records = own.clone();
                records[at].1 = record.encode();
                put(&records);
                let before = all_of(temp.path());
                for time in ["first", "second"] {
                    let told = start(temp.path());
                    let block = format!("block {foreign}");
                    assert!(
                        told.as_ref().is_err_and(|why| why.contains("cannot be ended") && why.contains(&block)),
                        "{block}, {time}: {told:?}"
                    );
                    assert_eq!(differing(&all_of(temp.path()), &before), [""; 0], "{block}, {time}");
                    assert_eq!(pending_files(temp.path()), ["rewind.json"], "{block}, {time}");
                }
            }
        }
        put(&own);
        let told = start(temp.path());
        assert!(came_to_its_partners(&told), "{told:?}");
        let (_lock, s) = opened(temp.path());
        assert_eq!((read_head(&s).unwrap(), pending_files(temp.path())), ((1, ids[0].clone()), vec![]));
        assert_eq!(s.storage_row.get(b"of another branch").unwrap(), None);
    }

    /// Block 2 is final by the witnesses, and a stop came before that was written. The node starts, and a partner asks it
    /// to go back to block 1 before any driver has taken a block: block 2 stays, and its height is written.
    #[test]
    fn a_receiver_takes_no_final_block_back_whose_height_a_stop_has_lost() {
        let temp = tempfile::tempdir().unwrap();
        broken_off(temp.path(), true, Breaks::BeforeItBegins);
        let ids = {
            let (_lock, s) = opened(temp.path());
            let row = tron_proto::Witness { address: ALICE.to_vec(), latest_block_num: 2, ..Default::default() };
            let alice = tron_crypto::address::Address::from_raw(ALICE);
            tron_chainbase::WitnessStore::new(s.witnesses.clone()).put(&alice, &row).unwrap();
            assert_eq!(DynamicPropertiesStore::new(s.dyn_props.clone()).latest_solidified_block_num(), Some(1));
            [1i64, 2].map(|height| s.block_index.get(&height.to_be_bytes()).unwrap().unwrap())
        };
        let told = start(temp.path());
        assert!(came_to_its_partners(&told), "{told:?}");
        let r = disk_rig(temp.path(), at_home());
        for _ in 0..2 {
            let told = r.align_anchor(1, &ids[0]);
            assert!(told.as_ref().is_err_and(|why| why.contains("SOLID_CONFLICT")), "{told:?}");
        }
        assert_eq!(DynamicPropertiesStore::new(r.stores.dyn_props.clone()).latest_solidified_block_num(), Some(2));
        assert_eq!((r.head().unwrap(), r.has_pending_import()), ((2, ids[1].clone()), false));
        assert!(!r.leadership.halt.is_set() && r.align_anchor(2, &ids[1]).unwrap());
    }

    type Rows = Vec<(String, Vec<(Vec<u8>, Vec<u8>)>)>;

    fn state_of(s: &OpenedStores) -> Rows {
        let ids = (0..=u8::MAX).filter_map(UndoStoreId::from_u8).filter(|id| *id != UndoStoreId::BlockIndex);
        ids.map(|id| (format!("{id:?}"), state_backend(s, id).scan_all().unwrap())).collect()
    }
    /// The stores of a stopped node, also where a change is unfinished, which every command
    /// refuses.
    fn opened(path: &Path) -> (tron_chainbase::DataDirLock, OpenedStores) {
        let lock = crate::storage::lock_data_dir(path).unwrap();
        let provider = tron_chainbase::KvProvider { rocks_tuning: Some((2, 32)), ..Default::default() };
        (lock, OpenedStores::open_locked(path, &provider).unwrap())
    }
    /// All that is known of the blocks and the state, and how far the partner's blocks came.
    fn all_of(path: &Path) -> Rows {
        let (_lock, s) = opened(path);
        let mut all = state_of(&s);
        for (name, store) in [
            ("names", &s.block_index),
            ("blocks", &s.blocks),
            ("results", &s.transaction_ret),
            ("transactions", &s.transactions),
            ("undo records", s.block_undo.backend()),
        ] {
            all.push((name.into(), store.scan_all().unwrap()));
        }
        // The order of the rows in an undo record is no matter, and not the same each time.
        for (_, bytes) in &mut all.last_mut().unwrap().1 {
            let mut record = tron_chainbase::BlockUndoRecord::decode(bytes).unwrap();
            record.entries.sort_by(|a, b| (a.store as u8, &a.key).cmp(&(b.store as u8, &b.key)));
            *bytes = record.encode();
        }
        let cursor = fs::read(path.join("assisted-sync/receiver.json")).unwrap_or_default();
        all.push(("cursor".into(), vec![(Vec::new(), cursor)]));
        all
    }
    fn differing(left: &Rows, right: &Rows) -> Vec<String> {
        left.iter().zip(right).filter(|(l, r)| l != r).map(|(l, _)| l.0.clone()).collect()
    }
    fn pending_files(path: &Path) -> Vec<&'static str> {
        ["incoming.pb", "rewind.json"].into_iter().filter(|name| path.join("assisted-sync").join(name).exists()).collect()
    }

    /// Wherever it broke off, the start ends as on a node on which nothing did, and the
    /// next start finds nothing left to do.
    #[test]
    fn a_start_ends_what_was_begun_with_a_partner_wherever_it_broke_off() {
        let mut wrong = Vec::new();
        for rewind in [false, true] {
            let whole = tempfile::tempdir().unwrap();
            broken_off(whole.path(), rewind, Breaks::Nowhere);
            assert!(came_to_its_partners(&start(whole.path())));
            let expected = all_of(whole.path());
            let places: &[Breaks] = match rewind {
                false => &[
                    Breaks::InTheCommit,
                    Breaks::BeforeTheBody,
                    Breaks::BeforeTheName,
                    Breaks::BeforeTheUndoRecord,
                    Breaks::BeforeTheCursor,
                ],
                true => &[Breaks::InTheCommit, Breaks::BeforeTheCursor],
            };
            for breaks in places {
                let temp = tempfile::tempdir().unwrap();
                broken_off(temp.path(), rewind, *breaks);
                for time in ["first", "second"] {
                    let told = start(temp.path());
                    let (differ, left) = (differing(&all_of(temp.path()), &expected), pending_files(temp.path()));
                    if !came_to_its_partners(&told) || !differ.is_empty() || !left.is_empty() {
                        wrong.push(format!("rewind {rewind}, {breaks:?}, {time} start: {told:?}, differ {differ:?}, left {left:?}"));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The undo record comes out of the file too. With it the block is taken back to the state
    /// before it, row for row, as on a node that never had it.
    #[test]
    fn a_block_whose_import_a_start_has_ended_can_be_taken_back() {
        let without = tempfile::tempdir().unwrap();
        broken_off(without.path(), false, Breaks::BeforeItBegins);
        assert!(came_to_its_partners(&start(without.path())));
        let expected = state_of(&OpenedStores::open_tuned(without.path(), 2, 32).unwrap());
        for breaks in [Breaks::InTheCommit, Breaks::BeforeTheBody] {
            let temp = tempfile::tempdir().unwrap();
            broken_off(temp.path(), false, breaks);
            let told = start(temp.path());
            assert!(came_to_its_partners(&told), "{breaks:?}: {told:?}");
            let stores = OpenedStores::open_tuned(temp.path(), 2, 32).unwrap();
            assert_ne!(differing(&state_of(&stores), &expected), [""; 0], "{breaks:?}");
            let checkpoint = tron_chainbase::CheckPointV2::new(temp.path());
            tron_executor::rollback_block_with_checkpoint(&stores.to_state_backends(), 3, &stores.block_undo, &checkpoint).unwrap();
            // A partner's block is final at once, which is told beside its rows.
            DynamicPropertiesStore::new(stores.dyn_props.clone()).save_latest_solidified_block_num(2);
            assert_eq!(differing(&state_of(&stores), &expected), [""; 0], "{breaks:?}");
        }
    }

    /// A store in which the process ends when it is given `.1`.
    struct EndsAt(Arc<dyn KvBackend>, Vec<u8>);
    impl KvBackend for EndsAt {
        fn get(&self, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, tron_chainbase::KvError> {
            self.0.get(key)
        }
        fn put(&self, key: &[u8], value: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
            if value == self.1 {
                std::panic::resume_unwind(Box::new("the process ends"));
            }
            self.0.put(key, value)
        }
        fn delete(&self, key: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
            self.0.delete(key)
        }
        fn sync_wal(&self) -> std::result::Result<(), tron_chainbase::KvError> {
            self.0.sync_wal()
        }
        fn scan_all(&self) -> std::result::Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
            self.0.scan_all()
        }
    }

    fn a_donor() -> AssistConfig {
        AssistConfig { bootstrap: false, ..disk_donor_config() }
    }

    /// A node of mainnet's genesis where every slot is ALICE's turn.
    fn of_one_witness(path: &Path, assist: AssistConfig) -> OpenedStores {
        let told = start_with(path, assist);
        assert!(came_to_its_partners(&told), "{told:?}");
        let stores = OpenedStores::open_tuned(path, 2, 32).unwrap();
        let witness = [tron_crypto::address::Address::from_raw(ALICE)];
        tron_chainbase::WitnessScheduleStore::new(stores.witness_schedule.clone()).save_active(&witness).unwrap();
        DynamicPropertiesStore::new(stores.dyn_props.clone()).save_next_maintenance_time(i64::MAX);
        stores
    }

    /// Blocks 1 to 3, and another branch from block 1 on. With `cut` that one is longer, and the process ends
    /// when one block of it stands. Returns the id of block 3.
    fn another_branch_came(path: &Path, cut: bool) -> Vec<u8> {
        use crate::sync::AcceptOutcome;
        let mut stores = of_one_witness(path, a_donor());
        let genesis = BlockIndexStore::new(stores.block_index.clone()).get(0).unwrap();
        let (first, parts_at) = signed(1, genesis.as_bytes(), 0);
        let branch = |late: i64, last: i64| {
            let mut parent = parts_at.clone();
            let mut blocks = Vec::new();
            for height in 2..=last {
                let (block, id) = signed(height, &parent, late);
                parent = id.clone();
                blocks.push((block, id));
            }
            blocks
        };
        let (old, new) = (branch(0, 3), branch(30_000, if cut { 4 } else { 3 }));
        if cut {
            stores.block_index = Arc::new(EndsAt(stores.block_index.clone(), new[1].1.clone()));
        }
        let r = disk_rig_over(path, a_donor(), stores);
        let mut driver = driver_of(&r, path).with_checkpoint(tron_chainbase::CheckPointV2::new(path));
        for block in std::iter::once(&first).chain(old.iter().map(|(block, _)| block)) {
            let outcome = driver.accept_block(block, None);
            assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{outcome:?}");
        }
        let ended = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            for (block, _) in &new {
                let outcome = driver.accept_block(block, None);
                assert!(matches!(outcome, AcceptOutcome::SideFork(_)), "{outcome:?}");
            }
        }));
        assert_eq!((ended.is_err(), path.join(crate::cut_change::FILE).exists()), (cut, cut));
        assert_eq!(r.head().unwrap(), if cut { (2, new[0].1.clone()) } else { (3, old[1].1.clone()) });
        old[1].1.clone()
    }

    /// A stop has cut a change of branch. The start goes back to the branch it was leaving, with partners and
    /// without, and the next one finds nothing to do. A partner gets that branch and no other.
    #[test]
    fn a_start_ends_a_cut_change_of_branch_and_partners_get_what_comes_of_it() {
        for partners in [true, false] {
            let (whole, temp) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            another_branch_came(whole.path(), false);
            let last = another_branch_came(temp.path(), true);
            let started = |path: &Path| {
                let told = start_with(path, AssistConfig { enable: partners, ..a_donor() });
                assert!(if partners { came_to_its_partners(&told) } else { told.as_ref().is_err_and(|why| why.contains("[bundler]")) }, "partners {partners}: {told:?}");
            };
            started(whole.path());
            let expected = all_of(whole.path());
            for time in ["first", "second"] {
                started(temp.path());
                let mut differ = differing(&all_of(temp.path()), &expected);
                // Of the branch that is not taken, and of the partners.
                differ.retain(|name| !["blocks", "transactions", "cursor"].contains(&name.as_str()));
                assert_eq!(differ, [""; 0], "partners {partners}, the {time} start");
                assert!(!temp.path().join(crate::cut_change::FILE).exists());
            }
            if !partners {
                continue;
            }
            let donor = disk_rig(temp.path(), a_donor());
            // Only what is final is given away.
            DynamicPropertiesStore::new(donor.stores.dyn_props.clone()).save_latest_solidified_block_num(3);
            let other = tempfile::tempdir().unwrap();
            let receiver = disk_rig_over(other.path(), at_home(), of_one_witness(other.path(), at_home()));
            for _ in 1..=3 {
                let bundle = donor.export_next(&receiver.fetch_cursor().unwrap()).unwrap().unwrap();
                receiver.import(&bundle).unwrap();
            }
            assert_eq!(receiver.head().unwrap(), (3, last));
        }
    }

    /// Without `[assist]` nobody ends the import or the way back. Wherever it broke off, also
    /// where nothing but the cursor is missing, the start is refused before a store is opened,
    /// each time, and nothing is written. Switched on, it ends as on a node that did not stop.
    #[test]
    fn with_the_partners_switched_off_a_start_over_an_unfinished_change_is_refused() {
        let mut wrong = Vec::new();
        for (rewind, places) in [
            (false, &[Breaks::BeforeTheBody, Breaks::BeforeTheUndoRecord, Breaks::BeforeTheCursor][..]),
            (true, &[Breaks::BeforeTheCursor][..]),
        ] {
            let whole = tempfile::tempdir().unwrap();
            broken_off(whole.path(), rewind, Breaks::Nowhere);
            assert!(came_to_its_partners(&start(whole.path())));
            let expected = all_of(whole.path());
            for place in places {
                let temp = tempfile::tempdir().unwrap();
                broken_off(temp.path(), rewind, *place);
                let (before, files) = (all_of(temp.path()), pending_files(temp.path()));
                let file = temp.path().join("assisted-sync").join(files[0]);
                for time in ["first", "second"] {
                    let told = start_with(temp.path(), AssistConfig { enable: false, ..at_home() });
                    let (differ, left) = (differing(&all_of(temp.path()), &before), pending_files(temp.path()));
                    let refused = told.as_ref().is_err_and(|why| {
                        why.contains(file.to_str().unwrap()) && why.contains("with assisted sync on")
                    });
                    if !refused || !differ.is_empty() || left != files {
                        wrong.push(format!("rewind {rewind}, {place:?}, {time} start: {told:?}, differ {differ:?}, left {left:?}"));
                    }
                }
                let told = start(temp.path());
                let (differ, left) = (differing(&all_of(temp.path()), &expected), pending_files(temp.path()));
                if !came_to_its_partners(&told) || !differ.is_empty() || !left.is_empty() {
                    wrong.push(format!("rewind {rewind}, {place:?}, switched on: {told:?}, differ {differ:?}, left {left:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// That a file is there proves nothing. Unless it is of the last block of this very state the start is
    /// refused, each time: before the repair, which could take the last block back by its undo record, before
    /// the archive is opened, and with nothing written.
    #[test]
    fn a_start_over_an_import_that_is_not_proven_is_refused_and_writes_nothing() {
        type Change = fn(&mut wire::BlockBundle);
        let changes: [(&str, Change); 5] = [
            ("of another network", |b| b.network = vec![7; 32]),
            ("of another block", |b| {
                let mut other = block(3, &b.parent_id);
                other.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += 1;
                let id = block_id_from_block(&other).unwrap().as_bytes().to_vec();
                let mut event = fh::BlockApplied::decode(b.firehose_apply.as_slice()).unwrap();
                event.block_id = id.clone();
                b.firehose_apply = event.encode_to_vec();
                b.raw_block = other.encode_to_vec();
                b.block_id = id;
            }),
            ("without the values it replaced", |b| *b = journal::bare(b)),
            ("with other rows than its checksum is of", |b| b.previous_digest = vec![7; 32]),
            ("cut short", |_| {}),
        ];
        let mut wrong = Vec::new();
        let check = |what: &str, path: &Path, wrong: &mut Vec<String>| {
            let (before, files) = (all_of(path), pending_files(path));
            let file = path.join("assisted-sync/incoming.pb");
            for time in ["first", "second"] {
                let told = start_with_the_archive(path);
                let (differ, left) = (differing(&all_of(path), &before), pending_files(path));
                let refused = told.as_ref().is_err_and(|why| {
                    why.contains(file.to_str().unwrap()) && why.contains("Put back a whole copy of the data directory")
                });
                let archive = path.join("archive").exists();
                if !refused || !differ.is_empty() || left != files || archive {
                    wrong.push(format!("{what}, {time} start: {told:?}, differ {differ:?}, left {left:?}, an archive {archive}"));
                }
            }
        };
        for (what, change) in changes {
            let temp = tempfile::tempdir().unwrap();
            let mut third = broken_off(temp.path(), false, Breaks::BeforeTheBody);
            change(&mut third);
            if !what.starts_with("with other rows") {
                third.digest = journal::block_digest(&third);
            }
            let mut bytes = pending(&third);
            if what == "cut short" {
                bytes.truncate(bytes.len() / 2);
            }
            fs::write(temp.path().join("assisted-sync/incoming.pb"), bytes).unwrap();
            check(what, temp.path(), &mut wrong);
        }
        // The block below is not the one it was made on.
        let temp = tempfile::tempdir().unwrap();
        broken_off(temp.path(), false, Breaks::BeforeTheBody);
        {
            let (_lock, stores) = opened(temp.path());
            let mut other = [7; 32];
            other[..8].copy_from_slice(&2u64.to_be_bytes());
            stores.blocks.put(&other, b"another block").unwrap();
            BlockIndexStore::new(stores.block_index.clone()).put(&tron_types::BlockId::from_raw(other)).unwrap();
        }
        check("on another block", temp.path(), &mut wrong);
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// The database is another one, which is empty: no chain is begun beside a file of the former one.
    #[test]
    fn no_chain_begins_beside_an_unfinished_import() {
        let temp = tempfile::tempdir().unwrap();
        broken_off(temp.path(), false, Breaks::BeforeTheBody);
        fs::remove_dir_all(temp.path().join("database")).unwrap();
        let why = start(temp.path()).unwrap_err();
        assert!(why.contains("incoming.pb") && why.contains("Put back a whole copy"), "{why}");
        let (_lock, stores) = opened(temp.path());
        assert!(stores.blocks.scan_all().unwrap().is_empty() && stores.block_index.scan_all().unwrap().is_empty());
        assert_eq!(pending_files(temp.path()), ["incoming.pb"]);
    }

    /// A partner's block is final at once, and the start that ends its import writes that height. If the stored one is
    /// lost or damaged it does not: every start is refused, and the file, the cursor and the row stay. With the
    /// right row the next start ends the import, as on a node on which nothing broke off.
    #[test]
    fn a_start_that_ends_an_import_writes_no_height_over_one_that_cannot_be_told() {
        let key = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
        let whole = tempfile::tempdir().unwrap();
        broken_off(whole.path(), false, Breaks::Nowhere);
        assert!(came_to_its_partners(&start(whole.path())));
        let expected = all_of(whole.path());
        for (breaks, row, what) in [
            (Breaks::BeforeTheBody, None, "the final height is lost"),
            (Breaks::BeforeTheBody, Some(vec![1]), "the final height is [1]"),
            (Breaks::InTheCommit, Some(vec![]), "the final height is []"),
            (Breaks::BeforeTheCursor, Some((-1i64).to_be_bytes().to_vec()), "the final height is -1"),
        ] {
            let case = format!("{breaks:?}, {row:?}");
            let temp = tempfile::tempdir().unwrap();
            broken_off(temp.path(), false, breaks);
            let cursor = || fs::read(temp.path().join("assisted-sync/receiver.json")).unwrap();
            let before = cursor();
            let right = {
                let (_lock, s) = opened(temp.path());
                let right = s.dyn_props.get(key).unwrap().unwrap();
                match &row {
                    Some(row) => s.dyn_props.put(key, row).unwrap(),
                    None => s.dyn_props.delete(key).unwrap(),
                }
                right
            };
            for time in ["first", "second"] {
                let told = start(temp.path());
                assert!(told.as_ref().is_err_and(|why| why.contains(what)), "{case}, {time} start: {told:?}");
                assert_eq!(opened(temp.path()).1.dyn_props.get(key).unwrap(), row, "{case}, {time} start");
                assert_eq!(pending_files(temp.path()), ["incoming.pb"], "{case}, {time} start");
                assert!(cursor() == before, "{case}, {time} start");
            }
            opened(temp.path()).1.dyn_props.put(key, &right).unwrap();
            let told = start(temp.path());
            assert!(came_to_its_partners(&told), "{case}: {told:?}");
            assert_eq!(differing(&all_of(temp.path()), &expected), [""; 0], "{case}");
            assert_eq!(pending_files(temp.path()), [""; 0], "{case}");
        }
    }

    /// The very first import on a new chain broke off before its state was written. Nothing is wrong with
    /// that: the next start ends it.
    #[test]
    fn the_first_import_of_a_new_chain_is_ended_by_the_next_start() {
        let temp = tempfile::tempdir().unwrap();
        assert!(came_to_its_partners(&start(temp.path())));
        let first = bundle(&disk_rig_over(temp.path(), at_home(), OpenedStores::open_tuned(temp.path(), 2, 32).unwrap()));
        fs::write(temp.path().join("assisted-sync/incoming.pb"), pending(&first)).unwrap();
        for time in ["first", "second"] {
            let told = start(temp.path());
            assert!(came_to_its_partners(&told), "{time} start: {told:?}");
            assert_eq!(pending_files(temp.path()), [""; 0], "{time} start");
            assert_eq!(read_head(&opened(temp.path()).1).unwrap(), (1, first.block_id.clone()), "{time} start");
        }
    }

    /// The file is gone, by hand: the state has a last block that is not stored. Its own undo record, which was
    /// written before the state, takes it back. An earlier build wrote it last: without it the start is
    /// refused.
    #[test]
    fn without_the_file_the_last_block_goes_by_its_own_undo_record_only() {
        let without = tempfile::tempdir().unwrap();
        broken_off(without.path(), false, Breaks::BeforeItBegins);
        assert!(came_to_its_partners(&start(without.path())));
        let expected = all_of(without.path());
        for has_record in [true, false] {
            let temp = tempfile::tempdir().unwrap();
            broken_off(temp.path(), false, Breaks::BeforeTheBody);
            fs::remove_file(temp.path().join("assisted-sync/incoming.pb")).unwrap();
            if !has_record {
                opened(temp.path()).1.block_undo.delete(3).unwrap();
            }
            let before = all_of(temp.path());
            for time in ["first", "second"] {
                let told = start(temp.path());
                let good = match has_record {
                    true => came_to_its_partners(&told),
                    false => told.as_ref().is_err_and(|why| why.contains("no undo record for block 3")),
                };
                let differ = differing(&all_of(temp.path()), if has_record { &expected } else { &before });
                assert!(good && differ.is_empty(), "a record {has_record}, {time} start: {told:?}, differ {differ:?}");
            }
        }
    }

    /// Before the start asks for a repair the last block has its own undo record, though an earlier build
    /// left that of another block.
    #[test]
    fn the_undo_record_comes_out_of_the_file_before_the_repair() {
        let temp = tempfile::tempdir().unwrap();
        let third = broken_off(temp.path(), false, Breaks::BeforeTheBody);
        let (_lock, stores) = opened(temp.path());
        stores.block_undo.put(3, &record_of_another_block()).unwrap();
        before_the_repair(&at_home(), temp.path(), &stores).unwrap();
        assert!(undo_bytes(&stores, 3) == Some(journal::undo_record(&third).unwrap()));
    }

    /// A block that is below the one an unfinished change goes on from, or that block itself, is lost in part. Its
    /// name alone is put back: the bytes of the block prove it. Of all else the start is refused, twice, and the
    /// repair changes nothing: a repair would go below the block, and the file does not lead on from there. When what was lost is
    /// put back the next start ends the change, as on a node that has lost nothing.
    fn ends_or_waits(begun: &dyn Fn(&Path), cases: &[(Lost, bool)], from: i64, file: &str) {
        let whole = tempfile::tempdir().unwrap();
        begun(whole.path());
        assert!(came_to_its_partners(&start(whole.path())));
        // A repair deletes the blocks it takes back and their undo records, a way back leaves them; and where
        // the entered transactions end is made out anew after it.
        let left = |path: &Path| -> Rows {
            all_of(path).into_iter().filter(|(name, _)| file == "incoming.pb" || !["blocks", "undo records", "transactions"].contains(&&name[..])).collect()
        };
        let expected = left(whole.path());
        let mut wrong = Vec::new();
        for (lost, ends) in cases {
            let temp = tempfile::tempdir().unwrap();
            begun(temp.path());
            let put_back = lost.from(&opened(temp.path()).1);
            if !ends {
                let mut before = all_of(temp.path());
                // What the files prove is put right also where the repair refuses after it, and nothing else is.
                let proven = before_the_repair(&at_home(), temp.path(), &opened(temp.path()).1).is_ok();
                let after = all_of(temp.path());
                if proven {
                    before = after;
                } else if !differing(&after, &before).is_empty() {
                    wrong.push(format!("{file}, {lost:?}: not proven, and written to"));
                }
                for time in ["first", "second"] {
                    let told = start(temp.path());
                    let refused = told.as_ref().is_err_and(|why| {
                        why.contains(file) && why.contains(&format!("block {from}")) && why.contains("a whole copy of the data directory")
                    });
                    let differ = differing(&all_of(temp.path()), &before);
                    if !refused || !differ.is_empty() || pending_files(temp.path()) != [file] {
                        wrong.push(format!("{file}, {lost:?}, {time} start: {told:?}, differ {differ:?}"));
                    }
                }
                put_back(&opened(temp.path()).1);
            }
            for time in ["last", "one more"] {
                let told = start(temp.path());
                let (differ, files) = (differing(&left(temp.path()), &expected), pending_files(temp.path()));
                if !came_to_its_partners(&told) || !differ.is_empty() || !files.is_empty() {
                    wrong.push(format!("{file}, {lost:?}, the {time} start: {told:?}, differ {differ:?}, left {files:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[test]
    fn a_start_repairs_nothing_below_the_block_a_way_back_goes_to() {
        let begun = |path: &Path| {
            let told = start(path);
            assert!(came_to_its_partners(&told), "{told:?}");
            let r = disk_rig_over(path, at_home(), OpenedStores::open_tuned(path, 2, 32).unwrap());
            // This is mainnet's genesis: the witness of the test has to be in turn.
            let witness = [tron_crypto::address::Address::from_raw(ALICE)];
            tron_chainbase::WitnessScheduleStore::new(r.stores.witness_schedule.clone()).save_active(&witness).unwrap();
            on_the_way_back(&r, path);
        };
        let cases = [
            (Lost::Name(3), true),
            (Lost::Body(3), false),
            (Lost::OtherName(3), false),
            (Lost::Name(2), false),
            (Lost::Body(2), false),
            // The repair goes to block 3 or 4, and the way back goes on from there.
            (Lost::Name(4), true),
            (Lost::Body(4), true),
            (Lost::Body(5), true),
        ];
        ends_or_waits(&begun, &cases, 3, "rewind.json");
    }

    #[test]
    fn a_start_repairs_nothing_below_the_parent_of_an_import() {
        // The state is that of block 3, which is not stored, or still that of block 2.
        for breaks in [Breaks::BeforeTheBody, Breaks::BeforeItBegins] {
            let begun = |path: &Path| {
                let third = broken_off(path, false, breaks);
                if breaks == Breaks::BeforeItBegins {
                    fs::write(path.join("assisted-sync/incoming.pb"), pending(&third)).unwrap();
                }
            };
            let cases =
                [(Lost::Name(2), true), (Lost::Body(2), false), (Lost::OtherName(2), false), (Lost::Name(1), false), (Lost::Body(1), false)];
            ends_or_waits(&begun, &cases, 2, "incoming.pb");
        }
    }

    fn archive_db(path: &Path) -> Arc<dyn KvBackend> {
        let provider = tron_chainbase::KvProvider { rocks_tuning: Some((2, 32)), ..Default::default() };
        provider.open(&path.join("archive/db"), "archive").unwrap()
    }
    fn archive_rows(path: &Path) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut rows = archive_db(path).scan_all().unwrap();
        rows.sort();
        rows
    }
    /// Three blocks of a partner on a node with an archive. With `broken` the third is not stored, and what an
    /// earlier build can have left at its height is there: the undo record of another block.
    fn received_with_an_archive(path: &Path, broken: bool) {
        let told = start_with_the_archive(path);
        assert!(came_to_its_partners(&told), "{told:?}");
        let full = Arc::new(AtomicBool::new(false));
        let mut s = OpenedStores::open_tuned(path, 2, 32).unwrap();
        s.blocks = Arc::new(Refusing(s.blocks.clone(), full.clone()));
        let archive = tron_index::ArchiveWriter::new(archive_db(path), Some(s.block_undo.clone()), s.state_stores());
        archive.check_or_init().unwrap();
        archive.align_with_chain().unwrap();
        let log = FirehoseWriter::open(
            path.join("firehose"),
            1 << 24,
            s.blocks.clone(),
            s.block_index.clone(),
            s.transaction_ret.clone(),
            s.dyn_props.clone(),
        );
        let hook = IndexHook::new(s.transaction_ret.clone()).with_firehose(Arc::new(log.unwrap())).with_archive(Arc::new(archive));
        let lead = Arc::new(crate::sync::SyncLeadership::new());
        let khaos = Arc::new(tron_consensus::KhaosDb::new());
        let r = AssistRuntime::open(at_home(), path, s, Arc::new(hook), lead, khaos).unwrap();
        for _ in 1..=2 {
            r.import(&bundle(&r)).unwrap();
        }
        full.store(broken, Ordering::SeqCst);
        assert_eq!(r.import(&bundle(&r)).is_ok(), !broken);
        assert_eq!(r.head().unwrap().0, 3);
        if broken {
            r.stores.block_undo.put(3, &record_of_another_block()).unwrap();
        }
    }

    /// The file of the import cannot be read at one start. That start is refused and changes nothing, though
    /// the undo record at the height is of another block; the next one, which reads it, ends the import. State,
    /// blocks, undo records and archive are then those of a node that did not stop.
    #[test]
    fn an_import_that_is_not_read_stops_this_start_and_not_the_next() {
        let whole = tempfile::tempdir().unwrap();
        received_with_an_archive(whole.path(), false);
        assert!(came_to_its_partners(&start_with_the_archive(whole.path())));
        let (expected, archive) = (all_of(whole.path()), archive_rows(whole.path()));
        assert!(!archive.is_empty());
        for link in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            received_with_an_archive(temp.path(), true);
            let (before, archive_before) = (all_of(temp.path()), archive_rows(temp.path()));
            let file = temp.path().join("assisted-sync/incoming.pb");
            let aside = temp.path().join("aside");
            fs::rename(&file, &aside).unwrap();
            match link {
                true => std::os::unix::fs::symlink("nowhere", &file).unwrap(),
                false => fs::create_dir(&file).unwrap(),
            }
            let told = start_with_the_archive(temp.path());
            let refused = told.as_ref().is_err_and(|why| why.contains(file.to_str().unwrap()) && why.contains("Start the node again"));
            assert!(refused, "link {link}: {told:?}");
            assert_eq!(differing(&all_of(temp.path()), &before), [""; 0], "link {link}");
            assert!(archive_rows(temp.path()) == archive_before, "link {link}");

            if link { fs::remove_file(&file).unwrap() } else { fs::remove_dir(&file).unwrap() }
            fs::rename(&aside, &file).unwrap();
            for time in ["second", "third"] {
                let told = start_with_the_archive(temp.path());
                assert!(came_to_its_partners(&told), "link {link}, {time} start: {told:?}");
                assert_eq!(differing(&all_of(temp.path()), &expected), [""; 0], "link {link}, {time} start");
                assert!(archive_rows(temp.path()) == archive, "link {link}, {time} start");
                assert_eq!(pending_files(temp.path()), [""; 0], "link {link}, {time} start");
            }
        }
    }
}
/// The stores have failed in a block of the node's own: a partner's block is not even
/// written down for the next start, and nothing is taken back.
#[test]
fn after_the_stores_have_failed_no_import_and_no_rewind_begins() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    r.import(&bundle(&r)).unwrap();
    DynamicPropertiesStore::new(r.stores.dyn_props.clone()).save_latest_solidified_block_num(1);
    let third = bundle(&r);
    r.leadership.halt.set("a full disk");
    let refused = [r.import(&third).is_err(), r.align_anchor(1, &first.block_id).is_err()];
    assert_eq!((refused, r.has_pending_import(), r.head().unwrap().0), ([true; 2], false, 2));
}
#[test]
fn journal_ack_retention_restart_and_corruption() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let mut blocks = Vec::new();
    for _ in 0..4 {
        let b = bundle(&r);
        r.import(&b).unwrap();
        blocks.push(b);
    }
    let root = r.journal.lock().unwrap().root().to_path_buf();
    let mut cfg = config();
    cfg.retain_blocks = 1;
    cfg.peers = vec![super::super::AssistPeer {
        id: "slow".into(),
        allow_donate: true,
        required_for_retention: true,
        ..Default::default()
    }];
    let mut journal = Journal::open(
        root.clone(),
        cfg.clone(),
        r.network.clone(),
        r.profile.clone(),
        0,
        r.network.clone(),
    )
    .unwrap();
    assert_eq!(journal.prune(4).unwrap(), 0);
    let ack = wire::Ack {
        height: 3,
        block_id: blocks[2].block_id.clone(),
        digest: blocks[2].digest.clone(),
        semantic_digest: Vec::new(),
    };
    assert!(journal.acknowledge("slow", ack.clone()).unwrap());
    assert!(!journal.acknowledge("slow", ack.clone()).unwrap());
    assert!(journal.acknowledge("stranger", ack.clone()).is_err());
    assert_eq!(journal.prune(4).unwrap(), 2);
    drop(journal);
    let mut journal = Journal::open(
        root,
        cfg,
        r.network.clone(),
        r.profile.clone(),
        0,
        r.network.clone(),
    )
    .unwrap();
    assert_eq!(journal.acks["slow"], ack);
    assert_eq!(journal.meta.floor, 3);
    assert_eq!(journal.prune(4).unwrap(), 0);
    let mut wrong = ack;
    wrong.digest = vec![0; 32];
    assert!(journal.acknowledge("slow", wrong).is_err());
}

fn certificate_set(
    root: &Path,
) -> (
    std::path::PathBuf,
    Vec<(std::path::PathBuf, std::path::PathBuf, String)>,
) {
    use std::process::{Command, Stdio};
    fn openssl(root: &Path, args: &[&str]) {
        assert!(Command::new("/usr/bin/openssl")
            .current_dir(root)
            .args(args)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success());
    }
    openssl(
        root,
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.pem",
            "-days",
            "1",
            "-subj",
            "/CN=Assist-test-CA",
            "-addext",
            "basicConstraints=critical,CA:TRUE",
        ],
    );
    fs::write(root.join("ext"),"subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n").unwrap();
    let mut identities = vec![];
    for name in ["donor", "receiver", "outsider"] {
        let key = format!("{name}.key");
        let csr = format!("{name}.csr");
        let cert = format!("{name}.pem");
        openssl(
            root,
            &[
                "req",
                "-new",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                &key,
                "-out",
                &csr,
                "-subj",
                &format!("/CN={name}"),
            ],
        );
        openssl(
            root,
            &[
                "x509",
                "-req",
                "-in",
                &csr,
                "-CA",
                "ca.pem",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-out",
                &cert,
                "-days",
                "1",
                "-extfile",
                "ext",
            ],
        );
        let der = Command::new("/usr/bin/openssl")
            .current_dir(root)
            .args(["x509", "-in", &cert, "-outform", "DER"])
            .output()
            .unwrap();
        assert!(der.status.success());
        identities.push((
            root.join(cert),
            root.join(key),
            hex::encode(Sha256::digest(der.stdout)),
        ));
    }
    (root.join("ca.pem"), identities)
}
/// An address for a server that is started later. Until then its port is free for
/// everybody, and one of 127.0.0.1 may go to any connection meanwhile. So on Linux,
/// where all of 127.0.0.0/8 is this machine, it lies on an address no other test has.
fn port() -> std::net::SocketAddr {
    static GIVEN: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(1);
    let [.., high, low] = std::process::id().to_be_bytes();
    let own = [127, high | 128, low, GIVEN.fetch_add(1, Ordering::Relaxed)];
    let host = if cfg!(target_os = "linux") { own } else { [127, 0, 0, 1] };
    std::net::TcpListener::bind(std::net::SocketAddr::from((host, 0)))
        .unwrap()
        .local_addr()
        .unwrap()
}
async fn encrypted_pair(donor_dials: bool) {
    let temp = tempfile::tempdir().unwrap();
    let (ca, ids) = certificate_set(temp.path());
    let donor_address = port();
    let receiver_address = port();
    let peer = |id: &str, n: usize, donate: bool| super::super::AssistPeer {
        id: id.into(),
        certificate_sha256: ids[n].2.clone(),
        allow_donate: donate,
        allow_receive: !donate,
        tls_domain: "localhost".into(),
        server_ca_file: ca.clone(),
        ..Default::default()
    };
    let mut donor_cfg = AssistConfig {
        enable: true,
        node_id: "donor".into(),
        listen: Some(donor_address),
        certificate_file: ids[0].0.clone(),
        private_key_file: ids[0].1.clone(),
        client_ca_file: ca.clone(),
        peers: vec![peer("receiver", 1, true)],
        cooldown_seconds: 0,
        ..Default::default()
    };
    let mut receiver_cfg = AssistConfig {
        enable: true,
        node_id: "receiver".into(),
        listen: Some(receiver_address),
        certificate_file: ids[1].0.clone(),
        private_key_file: ids[1].1.clone(),
        client_ca_file: ca.clone(),
        peers: vec![peer("donor", 0, false)],
        upstream_peer: Some("donor".into()),
        start_assisted: true,
        cooldown_seconds: 0,
        ..Default::default()
    };
    if donor_dials {
        donor_cfg.peers[0].endpoint = Some(format!("https://{receiver_address}"));
    } else {
        receiver_cfg.peers[0].endpoint = Some(format!("https://{donor_address}"));
    }
    let donor = rig(&temp.path().join("d"), donor_cfg);
    donor.switch_mode(true).unwrap();
    for _ in 0..3 {
        let b = bundle(&donor);
        donor.import(&b).unwrap();
    }
    donor.switch_mode(false).unwrap();
    let receiver = rig(&temp.path().join("r"), receiver_cfg);
    let stop = crate::ShutdownSignal::new();
    let mut tasks = super::super::start(donor.clone(), stop.clone())
        .await
        .unwrap();
    tasks.extend(
        super::super::start(receiver.clone(), stop.clone())
            .await
            .unwrap(),
    );
    let acked = || {
        donor
            .journal
            .lock()
            .unwrap()
            .acks
            .get("receiver")
            .map_or(0, |a| a.height)
    };
    let moved =
        || receiver.head().unwrap().0 * 1000 + acked() * 2 + receiver.is_assisted() as i64;
    assert!(
        settled(moved, || receiver.head().unwrap().0 == 3
            && !receiver.is_assisted()
            && acked() == 3)
        .await,
        "authenticated pair must catch up and hand off in either dial direction"
    );
    assert_eq!(
        receiver.stores.storage_row.get(b"sample").unwrap(),
        donor.stores.storage_row.get(b"sample").unwrap()
    );
    let events = tron_index::FirehoseLogReader::new(temp.path().join("r/firehose"))
        .read_from(1, 100)
        .unwrap();
    assert_eq!(events.len(), 3);
    for (i, (seq, bytes)) in events.iter().enumerate() {
        let entry = fh::Entry::decode(bytes.as_slice()).unwrap();
        assert_eq!(*seq, i as u64 + 1);
        let Some(fh::entry::Event::Apply(a)) = entry.event else {
            panic!("expected APPLY")
        };
        assert_eq!(a.height, i as i64 + 1);
        assert_eq!(a.solidified_height, a.height);
    }
    // A later lag must re-enter over the SAME stream after a completed
    // handoff. This also exercises resetting the outstanding-fetch state.
    donor.switch_mode(true).unwrap();
    for _ in 0..6 {
        let next = bundle(&donor);
        donor.import(&next).unwrap();
    }
    donor.switch_mode(false).unwrap();
    assert!(
        settled(moved, || receiver.head().unwrap().0 == 9
            && !receiver.is_assisted()
            && acked() == 9)
        .await,
        "automatic lag re-entry must resume fetching after handoff"
    );
    assert_eq!(receiver.cursor.lock().unwrap().imported_blocks, 9);

    // A CA-signed but unlisted client still cannot open the replication RPC.
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};
    let channel = Endpoint::from_shared(format!("https://{donor_address}"))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .domain_name("localhost")
                .ca_certificate(Certificate::from_pem(fs::read(&ca).unwrap()))
                .identity(Identity::from_pem(
                    fs::read(&ids[2].0).unwrap(),
                    fs::read(&ids[2].1).unwrap(),
                )),
        )
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = wire::assisted_sync_client::AssistedSyncClient::new(channel);
    let error = client
        .link(tokio_stream::iter(vec![wire::Frame {
            message: Some(wire::frame::Message::Hello(wire::Hello {
                node_id: "receiver".into(),
                network: donor.network.clone(),
                profile: donor.profile.clone(),
                wants_donor: true,
                trusted_cluster: false,
            })),
        }]))
        .await
        .err()
        .expect("unknown client must be denied despite valid CA");
    assert_eq!(error.code(), tonic::Code::PermissionDenied);
    stop.shutdown();
    for task in tasks {
        tokio::time::timeout(std::time::Duration::from_secs(60), task)
            .await
            .unwrap()
            .unwrap();
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_receiver_dials_donor_and_unknown_certificate_is_denied() {
    encrypted_pair(false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mtls_donor_dials_receiver_and_unknown_certificate_is_denied() {
    encrypted_pair(true).await
}

#[test]
fn precommit_observer_failure_aborts_state_and_capture_matches_normal_commit() {
    use std::sync::atomic::AtomicBool;
    use tron_executor::{BlockCommitObserver, BlockExecutionReport, ExecConfig};
    struct Reject(AtomicBool);
    impl BlockCommitObserver for Reject {
        fn prepare(&self, _: &Block, _: &BlockExecutionReport, _: &BlockUndoRecord) -> Result<()> {
            self.0.store(true, Ordering::Relaxed);
            Err("injected journal disk failure".into())
        }
    }
    let temp = tempfile::tempdir().unwrap();
    let r = rig(&temp.path().join("observed"), config());
    let (_, parent) = r.head().unwrap();
    let b = block(1, &parent);
    let state = r.stores.to_state_backends();
    let undo = r.stores.block_undo.clone();
    let checkpoint = tron_chainbase::CheckPointV2::new(&temp.path().join("cp"));
    let cfg = ExecConfig {
        capture_state_deltas: true,
        verify_tx_trie: false,
        ..ExecConfig::unsigned()
    };
    let reject = Reject(AtomicBool::new(false));
    let result = tron_executor::execute_block_with_observer(
        &state,
        &b,
        None,
        &undo,
        &checkpoint,
        &cfg,
        None,
        &reject,
    );
    assert!(result.is_err());
    assert!(
        reject.0.load(Ordering::Relaxed),
        "must reach durable journal boundary"
    );
    assert_eq!(r.head().unwrap().0, 0);
    assert!(undo.get(1).unwrap().is_none());
    let report = tron_executor::execute_block_with_observer(
        &state,
        &b,
        None,
        &undo,
        &checkpoint,
        &cfg,
        None,
        r.as_ref(),
    )
    .unwrap();
    assert_eq!(r.head().unwrap().0, 1);
    let normal = rig(&temp.path().join("normal"), config());
    let normal_state = normal.stores.to_state_backends();
    let normal_undo = normal.stores.block_undo.clone();
    tron_executor::execute_block_with_undo_checkpoint_and_config(
        &normal_state,
        &b,
        None,
        &normal_undo,
        &checkpoint,
        &cfg,
        None,
    )
    .unwrap();
    for delta in report.state_deltas.as_ref().unwrap() {
        let observed = state_backend(&r.stores, delta.store)
            .get(&delta.key)
            .unwrap();
        assert_eq!(
            observed,
            state_backend(&normal.stores, delta.store)
                .get(&delta.key)
                .unwrap()
        );
        assert_eq!(observed, delta.after);
    }
    assert!(r
        .journal
        .lock()
        .unwrap()
        .read(1, report.block_id.as_bytes())
        .unwrap()
        .is_some());
}

#[test]
fn source_activation_anchor_can_move_only_before_finality_and_ack() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let root = temp.path().join("activation");
    let mut old = vec![7; 32];
    old[..8].copy_from_slice(&10u64.to_be_bytes());
    let mut new = vec![8; 32];
    new[..8].copy_from_slice(&10u64.to_be_bytes());
    let mut j = Journal::open(
        root,
        config(),
        r.network.clone(),
        r.profile.clone(),
        10,
        old,
    )
    .unwrap();
    assert_eq!(j.source_parent(10, &[0; 32], Ok(9)).unwrap(), None);
    assert_eq!(j.source_parent(11, &new, Ok(9)).unwrap(), Some(vec![0; 32]));
    assert_eq!(j.meta.anchor_id, new);
    let mut conflicting = new.clone();
    conflicting[10] = 99;
    assert!(j.source_parent(11, &conflicting, Ok(10)).is_err(), "the anchor itself is final");
    assert!(j.source_parent(11, &conflicting, Ok(11)).is_err());
    assert!(j.source_parent(11, &conflicting, Err("it is lost".into())).is_err());
    assert_eq!(j.meta.anchor_id, new);
    assert_eq!(j.source_parent(11, &new, Err("it is lost".into())).unwrap(), Some(vec![0; 32]));
    assert_eq!(j.source_parent(11, &new, Ok(10)).unwrap(), Some(vec![0; 32]));
    j.acks.insert("accepted".into(), wire::Ack::default());
    assert!(j.source_parent(11, &conflicting, Ok(9)).is_err());
}

fn disk_rig(path: &Path, cfg: AssistConfig) -> Arc<AssistRuntime> {
    disk_rig_over(path, cfg, OpenedStores::open_tuned(path, 2, 32).unwrap())
}
fn disk_rig_over(path: &Path, cfg: AssistConfig, s: OpenedStores) -> Arc<AssistRuntime> {
    if DynamicPropertiesStore::new(s.dyn_props.clone())
        .latest_block_header_number()
        .is_none()
    {
        let genesis = block(0, &[0; 32]);
        let id = block_id_from_block(&genesis).unwrap();
        BlockIndexStore::new(s.block_index.clone())
            .put(&id)
            .unwrap();
        s.blocks
            .put(id.as_bytes(), &genesis.encode_to_vec())
            .unwrap();
        let dp = DynamicPropertiesStore::new(s.dyn_props.clone());
        dp.save_latest_block_header_number(0);
        dp.save_latest_block_header_hash(id.as_bytes());
        dp.save_latest_solidified_block_num(0);
    }
    let fire = Arc::new(
        FirehoseWriter::open(
            path.join("firehose"),
            1 << 24,
            s.blocks.clone(),
            s.block_index.clone(),
            s.transaction_ret.clone(),
            s.dyn_props.clone(),
        )
        .unwrap(),
    );
    let hook = Arc::new(IndexHook::new(s.transaction_ret.clone()).with_firehose(fire));
    Arc::new(
        AssistRuntime::open(
            cfg,
            path,
            s,
            hook,
            Arc::new(crate::sync::SyncLeadership::new()),
            Arc::new(tron_consensus::KhaosDb::new()),
        )
        .unwrap(),
    )
}
#[test]
#[serial_test::serial]
fn bootstrap_checkpoint_resume_restart_install_and_post_snapshot_events() {
    use super::super::bootstrap::{Download, Manifest};
    let t = tempfile::tempdir().unwrap();
    let donor_path = t.path().join("donor");
    let receiver_path = t.path().join("receiver");
    let mut cfg = config();
    cfg.node_id = "donor".into();
    cfg.upstream_peer = None;
    cfg.start_assisted = false;
    cfg.peers[0].id = "receiver".into();
    cfg.peers[0].allow_donate = true;
    cfg.peers[0].allow_receive = false;
    let d = disk_rig(&donor_path, cfg.clone());
    let mut payload = vec![0u8; 9 * 1024 * 1024];
    use rand::RngCore;
    rand::thread_rng().fill_bytes(&mut payload);
    d.stores
        .storage_row
        .put(b"large-immutable", &payload)
        .unwrap();
    let mut download = Download::load_or_create(&receiver_path, "").unwrap();
    let open = wire::SnapshotOpen {
        request_id: download.request_id.clone(),
        replace_snapshot_id: String::new(),
    };
    let offered = d.snapshot_open("receiver", &open).unwrap();
    let m: Manifest = serde_json::from_slice(&offered.manifest_json).unwrap();
    assert!(offered.ready);
    assert_eq!(m.height, 0);
    assert!(d
        .snapshot_open("stranger", &open)
        .unwrap_err()
        .contains("SNAPSHOT_BUSY"));
    download
        .accept_manifest(&receiver_path, &offered, &d.network, cfg.max_snapshot_bytes)
        .unwrap();
    // Persist actual data first, then cursor. A restart must neither recreate the snapshot nor resend completed files.
    loop {
        let req = download.next_read().unwrap();
        let c = d.snapshot_read("receiver", &req).unwrap();
        download.accept_chunk(&receiver_path, &c).unwrap();
        if download.offset > 0 {
            break;
        }
    }
    assert!(
        download.offset > 0,
        "exercise a restart inside a multi-chunk file"
    );
    let saved_bytes = download.downloaded;
    drop(download);
    let mut download = Download::load_or_create(&receiver_path, "").unwrap();
    assert_eq!(download.downloaded, saved_bytes);
    d.switch_mode(true).unwrap();
    for _ in 0..5 {
        let b = bundle(&d);
        d.import(&b).unwrap();
    }
    d.switch_mode(false).unwrap();
    assert_eq!(
        d.journal.lock().unwrap().prune(10_000).unwrap(),
        0,
        "disconnected bootstrap pins B+1"
    );
    drop(d);
    let d = disk_rig(&donor_path, cfg);
    assert_eq!(
        d.snapshot_open("receiver", &open).unwrap().manifest_json,
        offered.manifest_json
    );
    // Corrupt wire bytes are rejected without advancing the durable cursor.
    let req = download.next_read().unwrap();
    let mut corrupt = d.snapshot_read("receiver", &req).unwrap();
    if corrupt.data.is_empty() {
        corrupt.sha256[0] ^= 1;
    } else {
        corrupt.data[0] ^= 1;
    }
    assert!(download.accept_chunk(&receiver_path, &corrupt).is_err());
    assert_eq!(download.downloaded, saved_bytes);
    while let Some(req) = download.next_read() {
        let c = d.snapshot_read("receiver", &req).unwrap();
        download.accept_chunk(&receiver_path, &c).unwrap();
    }
    // Emulate a crash after atomic DB activation but before receiver metadata/ACK.
    download.phase = "installing".into();
    download.save(&receiver_path).unwrap();
    fs::rename(
        download.stage(&receiver_path).join("database"),
        receiver_path.join("database"),
    )
    .unwrap();
    drop(download);
    let mut download = Download::load_or_create(&receiver_path, "").unwrap();
    let ack = download.install(&receiver_path).unwrap();
    assert_eq!(
        d.snapshot_installed("receiver", &ack).unwrap().snapshot_id,
        open.request_id
    );
    assert_eq!(
        d.snapshot_installed("receiver", &ack).unwrap().snapshot_id,
        open.request_id,
        "lost ACK response is idempotent"
    );
    let r = disk_rig(&receiver_path, config());
    assert_eq!(r.head().unwrap().0, 0);
    assert_eq!(
        r.stores.storage_row.get(b"large-immutable").unwrap(),
        Some(payload)
    );
    for h in 1..=5 {
        let b = d.export_next(&r.fetch_cursor().unwrap()).unwrap().unwrap();
        assert_eq!(b.height, h);
        let ack = r.import(&b).unwrap();
        d.accept_ack("receiver", ack).unwrap();
    }
    assert!(!r.observe_status(&d.status().unwrap()).unwrap());
    let events = tron_index::FirehoseLogReader::new(receiver_path.join("firehose"))
        .read_from(1, 100)
        .unwrap();
    assert_eq!(events.len(), 5);
    assert_eq!(
        r.stores.storage_row.get(b"sample").unwrap(),
        d.stores.storage_row.get(b"sample").unwrap()
    );
    // Explicit replacement captures the CURRENT head; replay of a retired create cannot replace it again.
    let newer = wire::SnapshotOpen {
        request_id: "reset-current".into(),
        replace_snapshot_id: open.request_id.clone(),
    };
    let state = d.snapshot_open("receiver", &newer).unwrap();
    let new_m: Manifest = serde_json::from_slice(&state.manifest_json).unwrap();
    assert_eq!(new_m.height, 5);
    assert!(d
        .snapshot_open("receiver", &open)
        .unwrap_err()
        .contains("SUPERSEDED"));
    let release = wire::SnapshotRelease {
        snapshot_id: newer.request_id.clone(),
    };
    assert!(d.snapshot_release("stranger", &release).is_err());
    d.snapshot_release("receiver", &release).unwrap();
    d.snapshot_release("receiver", &release).unwrap();
    assert_eq!(
        super::super::bootstrap::retention_pin(&donor_path.join("assisted-sync")).unwrap(),
        None
    );
    assert_eq!(
        fs::read_dir(donor_path.join("assisted-sync"))
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name() == "snapshot")
            .count(),
        0
    );
}
async fn empty_bootstrap_network(donor_dials: bool) {
    empty_bootstrap_network_mode(donor_dials, false).await
}
async fn empty_bootstrap_network_mode(donor_dials: bool, cluster: bool) {
    let t = tempfile::tempdir().unwrap();
    let (ca, ids) = certificate_set(t.path());
    let donor_address = port();
    let receiver_address = port();
    let mut dcfg = AssistConfig {
        enable: true,
        node_id: "donor".into(),
        listen: Some(donor_address),
        certificate_file: ids[0].0.clone(),
        private_key_file: ids[0].1.clone(),
        client_ca_file: ca.clone(),
        cooldown_seconds: 0,
        peers: vec![super::super::AssistPeer {
            id: "receiver".into(),
            certificate_sha256: ids[1].2.clone(),
            allow_donate: true,
            tls_domain: "localhost".into(),
            server_ca_file: ca.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut rcfg = AssistConfig {
        enable: true,
        node_id: "receiver".into(),
        listen: Some(receiver_address),
        certificate_file: ids[1].0.clone(),
        private_key_file: ids[1].1.clone(),
        client_ca_file: ca.clone(),
        cooldown_seconds: 0,
        start_assisted: true,
        upstream_peer: Some("donor".into()),
        peers: vec![super::super::AssistPeer {
            id: "donor".into(),
            certificate_sha256: ids[0].2.clone(),
            allow_receive: true,
            tls_domain: "localhost".into(),
            server_ca_file: ca.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };
    if cluster {
        dcfg.trusted_cluster = true;
        rcfg.trusted_cluster = true;
        rcfg.upstream_peer = None;
        rcfg.start_assisted = false;
        dcfg.enter_after_checks = 1;
        rcfg.enter_after_checks = 1;
        dcfg.enter_after_blocks = 1;
        rcfg.enter_after_blocks = 1;
        dcfg.peers[0].allow_donate = false;
        rcfg.peers[0].allow_receive = false;
    }
    if donor_dials {
        dcfg.peers[0].endpoint = Some(format!("https://{receiver_address}"));
    } else {
        rcfg.peers[0].endpoint = Some(format!("https://{donor_address}"));
    }
    let d = disk_rig(&t.path().join("d"), dcfg);
    let stop = crate::ShutdownSignal::new();
    let mut tasks = super::super::start(d.clone(), stop.clone()).await.unwrap();
    let mut node = crate::NodeConfig::default();
    node.data_dir = t.path().join("empty");
    node.assist = rcfg.clone();
    node.assist.bootstrap_genesis = Some(hex::encode(&d.network));
    assert!(
        !node.data_dir.exists(),
        "receiver starts with no state at all"
    );
    // A whole snapshot transfer has no step to watch from here; the limit only
    // guards against a hang.
    tokio::time::timeout(
        std::time::Duration::from_secs(300),
        super::super::receive_bootstrap(&node, stop.clone()),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(node.data_dir.join("database/properties/CURRENT").exists());
    let r = disk_rig(&node.data_dir, rcfg);
    if !cluster {
        tasks.extend(super::super::start(r.clone(), stop.clone()).await.unwrap());
    }
    // Fast private-chain writes continue after snapshot handoff.
    d.switch_mode(true).unwrap();
    for _ in 0..12 {
        let b = bundle(&d);
        d.import(&b).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    d.switch_mode(false).unwrap();
    if cluster {
        tasks.extend(super::super::start(r.clone(), stop.clone()).await.unwrap());
    }
    assert!(
        settled(
            || r.head().unwrap().0 * 2 + r.is_assisted() as i64,
            || r.head().unwrap().0 == 12 && !r.is_assisted()
        )
        .await,
        "empty bootstrap must switch to ordinary catch-up and autonomous leadership"
    );
    assert_eq!(
        r.stores.storage_row.get(b"sample").unwrap(),
        d.stores.storage_row.get(b"sample").unwrap()
    );
    stop.shutdown();
    for task in tasks {
        tokio::time::timeout(std::time::Duration::from_secs(60), task)
            .await
            .unwrap()
            .unwrap();
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn bootstrap_empty_receiver_dials_and_then_imports_events() {
    empty_bootstrap_network(false).await
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn bootstrap_empty_receiver_accepts_donor_dial_and_then_imports_events() {
    empty_bootstrap_network(true).await
}

fn disk_donor_config() -> AssistConfig {
    let mut c = config();
    c.node_id = "donor".into();
    c.upstream_peer = None;
    c.start_assisted = false;
    c.peers[0].id = "receiver".into();
    c.peers[0].allow_donate = true;
    c.peers[0].allow_receive = false;
    c
}
#[test]
#[ignore = "subprocess entry point for abrupt bootstrap crash recovery"]
fn bootstrap_crash_child() {
    use super::super::bootstrap::Download;
    let source = std::path::PathBuf::from(std::env::var("TRON_BOOTSTRAP_TEST_SOURCE").unwrap());
    let target = std::path::PathBuf::from(std::env::var("TRON_BOOTSTRAP_TEST_TARGET").unwrap());
    let d = disk_rig(&source, disk_donor_config());
    let mut download = Download::load_or_create(&target, "").unwrap();
    if download.phase != "complete" {
        let req = wire::SnapshotOpen {
            request_id: download.request_id.clone(),
            replace_snapshot_id: download.replace_snapshot_id.clone(),
        };
        let state = d.snapshot_open("receiver", &req).unwrap();
        assert!(state.ready);
        download
            .accept_manifest(&target, &state, &d.network, d.config.max_snapshot_bytes)
            .unwrap();
        while let Some(req) = download.next_read() {
            let chunk = d.snapshot_read("receiver", &req).unwrap();
            download.accept_chunk(&target, &chunk).unwrap();
        }
        // A ledger that was here is gone, and what it had as final with it.
        let records = [crate::final_blocks::FILE, crate::cut_change::FILE].map(|name| target.join(name));
        if !target.join("database").exists() {
            records.iter().for_each(|record| fs::write(record, b"{}").unwrap());
        }
        let ack = download.install(&target).unwrap();
        assert!(records.iter().all(|record| !record.exists()));
        d.snapshot_installed("receiver", &ack).unwrap();
        download.phase = "complete".into();
        download.save(&target).unwrap();
    }
    let r = disk_rig(&target, config());
    while r.head().unwrap().0 < d.head().unwrap().0 {
        let b = d.export_next(&r.fetch_cursor().unwrap()).unwrap().unwrap();
        let ack = r.import(&b).unwrap();
        d.accept_ack("receiver", ack).unwrap();
    }
    assert_eq!(r.head().unwrap(), d.head().unwrap());
    assert_eq!(
        r.stores.storage_row.get(b"sample").unwrap(),
        d.stores.storage_row.get(b"sample").unwrap()
    );
}
#[test]
#[serial_test::serial]
fn bootstrap_abrupt_process_exit_recovers_every_durable_boundary() {
    use std::process::{Command, Stdio};
    let t = tempfile::tempdir().unwrap();
    let source = t.path().join("source");
    let d = disk_rig(&source, disk_donor_config());
    d.stores
        .storage_row
        .put(b"seed", &vec![17; 128 * 1024])
        .unwrap();
    drop(d);
    let exe = std::env::current_exe().unwrap();
    for point in [
        "donor-pinned",
        "donor-checkpointed",
        "donor-ready",
        "chunk-data-synced",
        "chunk-cursor-synced",
        "receiver-install-intent",
        "receiver-database-activated",
        "receiver-base-cursor-synced",
        "receiver-installed",
        "donor-installed-ack",
    ] {
        let target = t.path().join(point);
        let command = || {
            let mut c = Command::new(&exe);
            c.args([
                "--exact",
                "assisted_sync::runtime::tests::bootstrap_crash_child",
                "--ignored",
                "--nocapture",
            ])
            .env("TRON_BOOTSTRAP_TEST_SOURCE", &source)
            .env("TRON_BOOTSTRAP_TEST_TARGET", &target)
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
            c
        };
        let crashed = command()
            .env("TRON_BOOTSTRAP_CRASH_AT", point)
            .output()
            .unwrap();
        assert_eq!(
            crashed.status.code(),
            Some(86),
            "crash boundary {point}: {}",
            String::from_utf8_lossy(&crashed.stderr)
        );
        // The healthy donor continues to grow between failure and receiver resume.
        let d = disk_rig(&source, disk_donor_config());
        d.switch_mode(true).unwrap();
        let b = bundle(&d);
        d.import(&b).unwrap();
        d.switch_mode(false).unwrap();
        drop(d);
        let resumed = command()
            .env_remove("TRON_BOOTSTRAP_CRASH_AT")
            .output()
            .unwrap();
        assert!(
            resumed.status.success(),
            "restart at {point}: {}",
            String::from_utf8_lossy(&resumed.stderr)
        );
    }
}

#[test]
fn independent_noop_captures_reenter_with_checked_logical_anchor() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.peers[0].allow_donate = true;
    let donor = rig(a.path(), cfg.clone());
    let receiver = rig(b.path(), cfg);
    let first = bundle(&donor);
    donor.import(&first).unwrap();
    receiver.import(&first).unwrap();
    let local = bundle(&donor);
    let mut source = local.clone();
    source.deltas.push(Delta {
        store: UndoStoreId::Code as u32,
        key: b"cached-read".to_vec(),
        before: None,
        after: None,
    });
    source
        .deltas
        .sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
    source.before_digest = journal::before_digest_of(&source);
    source.digest = journal::block_digest(&source);
    assert_ne!(source.before_digest, local.before_digest);
    assert_ne!(source.digest, local.digest);
    assert_eq!(
        journal::semantic_digest(&source).unwrap(),
        journal::semantic_digest(&local).unwrap()
    );
    donor.import(&source).unwrap();
    receiver.import(&local).unwrap();
    // Model a locally committed block: state/event receipt exists, upstream cursor remains at the previous import.
    {
        let mut c = receiver.cursor.lock().unwrap();
        c.height = first.height;
        c.block_id = first.block_id.clone();
        c.digest = first.digest.clone();
        receiver.persist_cursor(&c).unwrap();
    }
    receiver.switch_mode(false).unwrap();
    let ack = receiver.local_ack(2).unwrap().unwrap();
    donor.accept_ack("donor", ack).unwrap();
    assert_eq!(
        donor.journal.lock().unwrap().acks["donor"].digest,
        source.digest
    );
    let third = bundle(&donor);
    donor.import(&third).unwrap();
    receiver.switch_mode(true).unwrap();
    let fetch = receiver.fetch_cursor().unwrap();
    assert!(!fetch.after_semantic_digest.is_empty());
    let mut wrong = fetch.clone();
    wrong.after_semantic_digest[0] ^= 1;
    assert!(donor
        .export_next(&wrong)
        .unwrap_err()
        .contains("logical anchor writes differ"));
    let exported = donor.export_next(&fetch).unwrap().unwrap();
    // Preserve an independently produced candidate for the same future canonical block.
    assert!(!exported.preimages);
    let mut candidate = donor
        .journal
        .lock()
        .unwrap()
        .read(exported.height, &exported.block_id)
        .unwrap()
        .unwrap();
    candidate.previous_digest = local.digest.clone();
    candidate.digest = journal::block_digest(&candidate);
    receiver
        .journal
        .lock()
        .unwrap()
        .stage(&candidate, false)
        .unwrap();
    receiver
        .import_with_anchor(&exported, Some(&fetch.after_semantic_digest))
        .unwrap();
    assert_eq!(
        receiver.stores.storage_row.get(b"sample").unwrap(),
        donor.stores.storage_row.get(b"sample").unwrap()
    );
    assert_eq!(
        receiver.fetch_cursor().unwrap().after_digest,
        exported.digest
    );
    assert!(std::fs::read_dir(b.path().join("assisted-sync/blocks"))
        .unwrap()
        .any(|f| f
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".prior.pb")));
    let reopened = Journal::open(
        b.path().join("assisted-sync"),
        receiver.config.clone(),
        receiver.network.clone(),
        receiver.profile.clone(),
        3,
        exported.block_id.clone(),
    )
    .unwrap();
    assert_eq!(
        reopened.parent_digest(3, &source.block_id).unwrap(),
        source.digest
    );
    assert_eq!(
        reopened.parent_digest(4, &exported.block_id).unwrap(),
        exported.digest
    );
}

/// Two members that executed the same blocks and recorded one of the rows differently, so that their
/// records are the same writes under other digests. The donor is one block ahead.
fn two_with_records_of_their_own(donor: &Path, receiver: &Path, cfg: &AssistConfig) -> [Arc<AssistRuntime>; 2] {
    let [donor, receiver] = [donor, receiver].map(|path| rig(path, cfg.clone()));
    for r in [&donor, &receiver] {
        r.switch_mode(true).unwrap();
    }
    for _ in 1..=2 {
        let here = bundle(&receiver);
        let mut there = bundle(&donor);
        there.deltas.push(Delta { store: UndoStoreId::Code as u32, key: b"cached-read".to_vec(), before: None, after: None });
        there.deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
        there.before_digest = journal::before_digest_of(&there);
        there.digest = journal::block_digest(&there);
        assert_ne!(here.digest, there.digest);
        receiver.import(&here).unwrap();
        donor.import(&there).unwrap();
    }
    donor.import(&bundle(&donor)).unwrap();
    [donor, receiver]
}

/// A start makes a new cursor at the last block if there is none, and a way back leaves one without a
/// digest. Neither says that a partner gave the block: the node's own record of it is what it goes on from.
#[test]
fn a_cursor_without_a_digest_does_not_hide_the_record_of_the_last_block() {
    for new in [true, false] {
        let [a, b] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [donor, before] = two_with_records_of_their_own(a.path(), b.path(), &cluster_config());
        let cursor = b.path().join("assisted-sync/receiver.json");
        if new {
            fs::remove_file(&cursor).unwrap();
        } else {
            let mut left = before.cursor.lock().unwrap();
            left.digest = Vec::new();
            left.assisted = false;
            before.persist_cursor(&left).unwrap();
        }
        let receiver = started_again(&before.stores, b.path(), cluster_config(), &b.path().join("next"));
        assert_eq!(receiver.head().unwrap().0, 2);
        receiver.switch_mode(true).unwrap();

        let fetch = receiver.fetch_cursor().unwrap();
        assert!(!fetch.after_semantic_digest.is_empty(), "new cursor: {new}");
        let third = donor.export_next(&fetch).unwrap().unwrap();
        receiver.import_with_anchor(&third, Some(&fetch.after_semantic_digest)).unwrap();
        // The next one follows the donor's, and a start after it finds everything in order.
        donor.import(&bundle(&donor)).unwrap();
        let fourth = donor.export_next(&receiver.fetch_cursor().unwrap()).unwrap().unwrap();
        receiver.import(&fourth).unwrap();
        let next = started_again(&receiver.stores, b.path(), cluster_config(), &b.path().join("last"));
        assert_eq!((next.head().unwrap().0, next.has_pending_import()), (4, false));
    }
}

/// A partner's block that this node's records do not lead to, or that they have with other writes, also
/// where the last block is proven to be the partner's. It is refused before anything of it is written
/// down, or every start would try to end it: the node goes on by itself.
#[test]
fn a_block_that_does_not_fit_the_records_is_refused_and_the_node_goes_on() {
    #[derive(Debug, PartialEq)]
    enum Case {
        AnotherParent,
        OtherWrites,
        OtherWritesProven,
        OtherWritesProvenAndBound,
    }
    use Case::*;
    for case in [AnotherParent, OtherWrites, OtherWritesProven, OtherWritesProvenAndBound] {
        let [a, b] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [donor, receiver] = two_with_records_of_their_own(a.path(), b.path(), &cluster_config());
        let mut block = donor.export_next(&fetch_after_head(&receiver)).unwrap().unwrap();
        let (_, last) = receiver.head().unwrap();
        let mut proof = None;
        {
            let mut journal = receiver.journal.lock().unwrap();
            if case == OtherWritesProvenAndBound {
                journal.bind_parent(2, &last, &[5; 32]).unwrap();
            }
            if case == OtherWrites {
                block.previous_digest = journal.parent_digest(3, &last).unwrap();
                block.digest = journal::block_digest(&block);
            } else if case != AnotherParent {
                proof = Some(journal::semantic_digest(&journal.read(2, &last).unwrap().unwrap()).unwrap());
            }
            if case != AnotherParent {
                drop(journal);
                let mut recorded = bundle(&receiver);
                recorded.deltas.iter_mut().find(|delta| delta.key == b"sample").unwrap().after = Some(vec![9]);
                recorded.digest = journal::block_digest(&recorded);
                journal = receiver.journal.lock().unwrap();
                journal.stage(&recorded, false).unwrap();
            }
        }
        let bindings = || match fs::read_dir(b.path().join("assisted-sync/anchors")) {
            Ok(dir) => dir.map(|item| item.unwrap().path()).map(|path| (path.clone(), fs::read(path).unwrap())).collect(),
            Err(_) => Vec::new(),
        };
        let before = bindings();
        assert_eq!(before.len(), (case == OtherWritesProvenAndBound) as usize);

        let refused = receiver.import_with_anchor(&block, proof.as_deref()).unwrap_err();
        let why = if case == AnotherParent { "parent checksum differs" } else { "different write-set" };
        assert!(refused.contains(why), "{case:?}: {refused}");
        assert_eq!(receiver.head().unwrap().0, 2, "{case:?}");
        assert!(!receiver.has_pending_import() && !receiver.leadership.is_halted(), "{case:?}");
        assert!(bindings() == before, "{case:?}: the last block is bound to a digest of a refused block");
        // It executes blocks itself, and does not ask at once for the same block again.
        let behind = wire::Status { head: 9, solid: 9, head_id: vec![7; 32], solid_id: vec![7; 32], ..Default::default() };
        assert!(!receiver.is_assisted() && !receiver.observe_status(&behind).unwrap(), "{case:?}");
        let next = started_again(&receiver.stores, b.path(), cluster_config(), &b.path().join("next"));
        assert_eq!(next.head().unwrap().0, 2, "{case:?}");
    }
}

/// The next block was executed here once and not kept, and the node stopped when it had bound its last block to
/// the partner's digest and had not yet written the partner's block down. It executes that block itself then,
/// and records it under the new digest.
#[test]
fn a_block_is_recorded_anew_when_the_one_before_it_has_got_a_partners_digest() {
    let [a, b] = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let [donor, before] = two_with_records_of_their_own(a.path(), b.path(), &cluster_config());
    let own = bundle(&before);
    let (_, last) = before.head().unwrap();
    let given = donor.journal.lock().unwrap().read(2, &last).unwrap().unwrap().digest;
    {
        let mut journal = before.journal.lock().unwrap();
        journal.stage(&own, false).unwrap();
        journal.bind_parent(2, &last, &given).unwrap();
    }
    let next = started_again(&before.stores, b.path(), cluster_config(), &b.path().join("next"));
    let anew = bundle(&next);
    assert_eq!((&anew.previous_digest, &anew.block_id), (&given, &own.block_id));
    assert_ne!(own.previous_digest, given);
    let mut journal = next.journal.lock().unwrap();
    journal.stage(&anew, false).unwrap();
    assert_eq!(journal.read(3, &own.block_id).unwrap(), Some(anew));
    // The record of before is kept.
    let kept = format!("{:020}.{}.{}.prior.pb", 3, hex::encode(&own.block_id), hex::encode(&own.digest));
    let kept = fs::read(next.root.join("blocks").join(kept)).unwrap();
    assert_eq!(journal::unpack(&kept, next.config.max_block_bytes).unwrap(), own);
}

/// The journal of an acknowledged mode is full. A block for which there is no room is refused before the last
/// block is bound to the partner's digest and before anything is written; the last byte may be used.
#[test]
fn a_block_without_room_in_the_journal_is_refused_before_anything_is_written() {
    for short in [0, 1] {
        let [a, b] = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let mut cfg = config();
        cfg.max_block_bytes = 1024;
        let [donor, before] = two_with_records_of_their_own(a.path(), b.path(), &cfg);
        let mut cursor = before.cursor.lock().unwrap();
        cursor.digest = Vec::new();
        before.persist_cursor(&cursor).unwrap();
        drop(cursor);
        let third = donor.export_next(&fetch_after_head(&before)).unwrap().unwrap();
        let record = journal::pack(&before.with_local_preimages(&third).unwrap(), cfg.compression).unwrap();
        let used: u64 = fs::read_dir(before.root.join("blocks")).unwrap().map(|item| item.unwrap().metadata().unwrap().len()).sum();
        cfg.max_journal_bytes = used + record.len() as u64 - short;
        cfg.validate().unwrap();

        let receiver = started_again(&before.stores, b.path(), cfg.clone(), &b.path().join("next"));
        receiver.switch_mode(true).unwrap();
        let proof = receiver.fetch_cursor().unwrap().after_semantic_digest;
        let files = || {
            ["blocks", "anchors"].map(|dir| match fs::read_dir(receiver.root.join(dir)) {
                Ok(dir) => dir.map(|item| item.unwrap().path()).map(|path| (path.clone(), fs::read(path).unwrap())).collect(),
                Err(_) => std::collections::BTreeMap::new(),
            })
        };
        let left = files();
        let taken = receiver.import_with_anchor(&third, Some(&proof));
        if short == 0 {
            taken.unwrap();
        } else {
            assert!(taken.unwrap_err().contains("budget exhausted"));
            assert!(files() == left);
        }
        assert!(!receiver.has_pending_import() && !receiver.leadership.is_halted());
        let next = started_again(&receiver.stores, b.path(), cfg, &b.path().join("last"));
        assert_eq!(next.head().unwrap().0, if short == 0 { 3 } else { 2 });
    }
}

/// The settings bound the block with the values it replaces, not its file, which is longer when nothing is
/// packed. A block of just that size is taken, its files can be read again, also by a start that has to end the
/// import. One of a byte more is refused before it is written down, though it came without those values.
#[test]
fn the_largest_block_can_be_read_again_and_a_larger_one_is_not_written_down() {
    let whole = {
        let temp = tempfile::tempdir().unwrap();
        let mut whole = bundle(&rig(temp.path(), cluster_config()));
        whole.deltas.push(Delta { store: UndoStoreId::Code as u32, key: b"large".to_vec(), before: None, after: Some(vec![7; 2000]) });
        whole.deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
        whole.before_digest = journal::before_digest_of(&whole);
        whole.digest = journal::block_digest(&whole);
        whole
    };
    let sent = journal::bare(&whole);
    let largest = whole.encoded_len();
    assert!(sent.encoded_len() < largest);
    for keeps in [true, false] {
        let mut cfg = cluster_config();
        cfg.compression = Compression::None;
        cfg.max_block_bytes = largest;
        if !keeps {
            cfg.retain_blocks = 0;
        }
        cfg.validate().unwrap();
        let file = journal::pack(&whole, cfg.compression).unwrap();
        assert!(file.len() > largest);

        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), cfg.clone());
        r.switch_mode(true).unwrap();
        r.import(&sent).unwrap();
        assert_eq!(r.head().unwrap().0, 1);
        if keeps {
            assert_eq!(r.journal.lock().unwrap().read(1, &whole.block_id).unwrap(), Some(whole.clone()));
        }
        assert_eq!(started_again(&r.stores, temp.path(), cfg.clone(), &temp.path().join("next")).head().unwrap().0, 1);

        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), cfg.clone());
        r.switch_mode(true).unwrap();
        journal::atomic_write(&r.root.join("incoming.pb"), &file).unwrap();
        assert!(before_the_repair(&cfg, temp.path(), &r.stores).unwrap().is_some());
        let next = started_again(&r.stores, temp.path(), cfg.clone(), &temp.path().join("next"));
        assert_eq!((next.head().unwrap().0, next.has_pending_import()), (1, false));

        cfg.max_block_bytes = largest - 1;
        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), cfg.clone());
        r.switch_mode(true).unwrap();
        assert!(r.import(&sent).unwrap_err().contains("exceeds limit"), "keeps records: {keeps}");
        assert_eq!(r.head().unwrap().0, 0);
        assert!(!r.has_pending_import() && !r.leadership.is_halted() && !r.is_assisted());
        assert_eq!(started_again(&r.stores, temp.path(), cfg, &temp.path().join("next")).head().unwrap().0, 0);
    }
}

/// The results of blocks, on a disk that is full when told so, for one write.
struct FullOnce(MemBackend, AtomicBool);

impl KvBackend for FullOnce {
    fn get(&self, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        if self.1.swap(false, Ordering::SeqCst) {
            return Err(tron_chainbase::KvError::Backend("a full disk".into()));
        }
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
}

const ALICE: [u8; 21] = hex_literal::hex!("412e988a386a799f506693793c6a5af6b54dfaabfb");

/// A block a witness has signed, `late` milliseconds after its time.
fn signed(height: i64, parent: &[u8], late: i64) -> (Block, Vec<u8>) {
    signed_with(height, parent, late, vec![])
}

fn signed_with(height: i64, parent: &[u8], late: i64, transactions: Vec<tron_proto::Transaction>) -> (Block, Vec<u8>) {
    const ALICE_PRIV: [u8; 32] =
        hex_literal::hex!("1234567890123456789012345678901234567890123456789012345678901234");
    let mut block = block(height, parent);
    block.transactions = transactions;
    let raw = block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap();
    raw.timestamp += late;
    raw.witness_address = ALICE.to_vec();
    raw.tx_trie_root = tron_types::calc_tx_trie_root(&block.transactions).map_or_else(Vec::new, |root| root.to_vec());
    tron_types::sign_block(&mut block, &ALICE_PRIV).unwrap();
    let id = block_id_from_block(&block).unwrap().as_bytes().to_vec();
    (block, id)
}

/// What executes blocks on the node of `r`, which records them for partners.
fn driver_of(r: &Arc<AssistRuntime>, path: &Path) -> crate::sync::SyncDriver {
    let config = crate::sync::SyncConfig {
        peers: vec![],
        max_blocks: None,
        tail_interval: std::time::Duration::from_millis(1),
        initial_backoff: std::time::Duration::from_millis(1),
        blocks_backend: r.stores.blocks.clone(),
        progress_log_interval: 0,
        advertise_port: 18_888,
        tip_test: false,
        p2p_rate_limits: Default::default(),
        fetch_block_timeout: std::time::Duration::from_millis(200),
        fetch_inflight_per_peer: 64,
        peer_is_fast_forward: false,
        follow_tip: false,
    };
    crate::sync::SyncDriver::new(r.stores.to_state_backends(), config)
        .with_undo_store(r.stores.block_undo.clone())
        .with_checkpoint(tron_chainbase::CheckPointV2::new(&path.join("cp")))
        .with_index_hook(r.hook.clone())
        .with_assisted_sync(r.clone())
        .with_leadership(r.leadership.clone())
}

/// The next start over the same stores and files, with the log of the firehose in `log`.
fn started_again(s: &OpenedStores, path: &Path, cfg: AssistConfig, log: &Path) -> Arc<AssistRuntime> {
    let results = s.transaction_ret.clone();
    let fire = FirehoseWriter::open(log, 1 << 24, s.blocks.clone(), s.block_index.clone(), results.clone(), s.dyn_props.clone());
    let hook = Arc::new(IndexHook::new(results).with_firehose(Arc::new(fire.unwrap())));
    let lead = crate::final_blocks::leadership(s, path).unwrap();
    let khaos = Arc::new(tron_consensus::KhaosDb::new());
    let next = Arc::new(AssistRuntime::open(cfg, path, s.clone(), hook, lead, khaos).unwrap());
    s.chain_transactions().complete(&DynamicPropertiesStore::new(s.dyn_props.clone())).unwrap();
    next
}

/// A power loss took the blocks above `last`, and the start puts the state back to it. The
/// final height is not of the state and stays, above the last block.
fn repaired_down_to(r: &AssistRuntime, path: &Path, last: i64) {
    let head = r.head().unwrap().0;
    let settings = DynamicPropertiesStore::new(r.stores.dyn_props.clone());
    let final_num = settings.latest_solidified_block_num();
    lose_blocks_above(r, last);
    assert_eq!(repair(r, path).unwrap(), Some((head, last)));
    assert_eq!(r.head().unwrap().0, last);
    assert_eq!(settings.latest_solidified_block_num(), final_num);
}

fn lose_blocks_above(r: &AssistRuntime, last: i64) {
    for height in last + 1..=r.head().unwrap().0 {
        r.stores.blocks.delete(&r.canonical_id(height).unwrap()).unwrap();
    }
}

/// The repair as a start does it.
fn repair(r: &AssistRuntime, path: &Path) -> std::result::Result<Option<(i64, i64)>, tron_executor::RollbackError> {
    crate::final_blocks::repair(&r.stores, path, None)
}

/// A node that executes blocks itself, of which every one is final at once, and six blocks for it.
fn an_executing_node(path: &Path) -> (Arc<AssistRuntime>, AssistConfig, Vec<Block>) {
    use tron_chainbase::{WitnessScheduleStore, WitnessStore};
    let mut cfg = config();
    cfg.start_assisted = false;
    let r = rig(path, cfg.clone());
    let alice = tron_crypto::address::Address::from_raw(ALICE);
    WitnessScheduleStore::new(r.stores.witness_schedule.clone()).save_active(&[alice]).unwrap();
    let row = tron_proto::Witness { address: ALICE.to_vec(), ..Default::default() };
    WitnessStore::new(r.stores.witnesses.clone()).put(&alice, &row).unwrap();
    let blocks = signed_from(&r, 6);
    (r, cfg, blocks)
}

/// The next `count` blocks on the last one of `r`.
fn signed_from(r: &AssistRuntime, count: i64) -> Vec<Block> {
    let (head, mut parent) = r.head().unwrap();
    let mut blocks = Vec::new();
    for height in head + 1..=head + count {
        let (block, id) = signed(height, &parent, 0);
        blocks.push(block);
        parent = id;
    }
    blocks
}

/// All rows of the stores a block, a repair or a refusal could change.
fn rows_of(s: &OpenedStores) -> Vec<Vec<(Vec<u8>, Vec<u8>)>> {
    let stores = [&s.blocks, &s.block_index, &s.dyn_props, &s.witnesses, &s.transaction_ret, &s.storage_row];
    stores.map(|store| store.scan_all().unwrap()).into()
}

/// After such a repair a node that executes blocks takes the same ones again. Until it is where
/// it was nothing is told or removed by the final height, and then all goes on.
#[test]
fn a_node_repaired_below_its_final_block_takes_the_blocks_again() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let (r, cfg, blocks) = an_executing_node(temp.path());
    let mut driver = driver_of(&r, temp.path());
    for block in &blocks[..5] {
        assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
    }
    repaired_down_to(&r, temp.path(), 2);

    let stores = r.stores.clone();
    drop((driver, r));
    let next = started_again(&stores, temp.path(), cfg, &temp.path().join("firehose"));
    let mut driver = driver_of(&next, temp.path());
    let settings = DynamicPropertiesStore::new(next.stores.dyn_props.clone());
    for (height, final_num) in [(3, None), (4, None), (5, Some(5)), (6, Some(6))] {
        let outcome = driver.accept_block(&blocks[height as usize - 1], None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{height}: {outcome:?}");
        assert_eq!(settings.latest_solidified_block_num(), Some(height.max(5)));
        // What pruning, events and the partners go by, and what a neighbour is told.
        assert_eq!(crate::storage::heights(&settings).ok(), final_num.map(|num| (height, num)));
        assert_eq!(next.status().ok().map(|status| status.solid), final_num);
        let told = crate::greeting::final_block(&next.stores.dyn_props, Some(&next.stores.block_index));
        assert_eq!(told.map(|id| id.num() as i64), final_num);
    }
}

/// A block that waits for a store that works is of the state it came upon. When a partner has brought blocks
/// since, or brings them now, it is let go and not tried.
#[test]
fn a_waiting_block_is_let_go_when_a_partner_has_brought_others() {
    let temp = tempfile::tempdir().unwrap();
    let (r, _, blocks) = an_executing_node(temp.path());
    let mut driver = driver_of(&r, temp.path());
    assert!(matches!(driver.accept_block(&blocks[0], None), crate::sync::AcceptOutcome::Accepted(_)));
    r.generation.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    assert_eq!(driver.try_again_for_test(blocks[1].clone()), 0, "of a state that is gone");
    assert_eq!(driver.try_again_for_test(blocks[1].clone()), 1);
    assert_eq!(r.head().unwrap().0, 2);
    r.switch_mode(true).unwrap();
    assert_eq!(driver.try_again_for_test(blocks[2].clone()), 0, "the partner brings them");
    assert_eq!(r.head().unwrap().0, 2);
}

/// A receiver has every block it took final, so after such a repair no block of a partner fits
/// any more. It executes blocks itself then, up to the final height, and takes no other way
/// before; from there on the partner may help again.
#[test]
fn a_receiver_repaired_below_its_final_block_executes_up_to_it() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let blocks = signed_from(&r, 4);
    // The donor executes them, so what the receiver has recorded of a block is what it will find
    // when it executes the block itself.
    let mut cfg = config();
    cfg.start_assisted = false;
    let donor = rig(&temp.path().join("donor"), cfg);
    let mut executing = driver_of(&donor, &temp.path().join("donor"));
    for block in &blocks {
        let outcome = executing.accept_block(block, None);
        let AcceptOutcome::Accepted(id) = outcome else { panic!("{outcome:?}") };
        let made = donor.journal.lock().unwrap().read(id.num() as i64, id.as_bytes()).unwrap().unwrap();
        r.import(&made).unwrap();
    }
    let was_final = r.status().unwrap().solid_id;
    repaired_down_to(&r, temp.path(), 2);

    let stores = r.stores.clone();
    drop(r);
    let next = started_again(&stores, temp.path(), config(), &temp.path().join("firehose"));
    assert!(!next.is_assisted(), "it would wait for a partner for ever");
    let far = wire::Status { head: 30, solid: 20, solid_id: vec![1; 32], ..Default::default() };
    let mut driver = driver_of(&next, temp.path());
    for height in [3, 4] {
        for _ in 0..4 {
            assert!(!next.observe_status(&far).unwrap(), "at {}", height - 1);
        }
        // Another block would make another one final at the same height.
        let (other, _) = signed(height, &next.head().unwrap().1, 3000);
        let outcome = driver.accept_block(&other, None);
        assert!(refused_as_not_the_final_one(&outcome), "{height}: {outcome:?}");
        let outcome = driver.accept_block(&blocks[height as usize - 1], None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{height}: {outcome:?}");
    }
    assert_eq!(next.status().map(|status| (status.head, status.solid, status.solid_id)), Ok((4, 4, was_final)));
    assert!((0..3).any(|_| next.observe_status(&far).unwrap()));
    next.import(&bundle(&next)).unwrap();
    assert_eq!(next.head().unwrap().0, 5);
}

fn refused_as_not_the_final_one(outcome: &crate::sync::AcceptOutcome) -> bool {
    matches!(outcome, crate::sync::AcceptOutcome::RejectedSolidifiedDiverged(_))
}

/// Up to the final height, and at it, only the blocks that were final are taken again, whatever
/// starts lie between. Of another one nothing is written.
#[test]
fn after_a_repair_only_the_blocks_that_were_final_are_taken_again() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let (r, cfg, blocks) = an_executing_node(temp.path());
    let mut driver = driver_of(&r, temp.path());
    for block in &blocks[..5] {
        assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
    }
    repaired_down_to(&r, temp.path(), 2);
    let stores = r.stores.clone();
    drop((driver, r));
    for height in 3..=6 {
        let next = started_again(&stores, temp.path(), cfg.clone(), &temp.path().join("firehose"));
        let mut driver = driver_of(&next, temp.path());
        let block = &blocks[height as usize - 1];
        if height <= 5 {
            let (other, id) = signed(height, &next.head().unwrap().1, 3000);
            let (longer, _) = signed(height + 1, &id, 3000);
            let before = rows_of(&stores);
            for _ in 0..2 {
                let outcome = driver.accept_block(&other, None);
                assert!(refused_as_not_the_final_one(&outcome), "{height}: {outcome:?}");
                let outcome = driver.accept_block(&longer, None);
                let unlinked = matches!(outcome, AcceptOutcome::RejectedValidation(_));
                assert!(unlinked || refused_as_not_the_final_one(&outcome), "{height}: {outcome:?}");
            }
            assert_eq!(rows_of(&stores), before, "{height}");
        }
        let outcome = driver.accept_block(block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{height}: {outcome:?}");
    }
}

/// A repair after a repair: what the first one has kept stays, and what the second one takes back
/// comes to it.
#[test]
fn a_second_repair_keeps_what_the_first_one_has_kept() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let (r, cfg, blocks) = an_executing_node(temp.path());
    let mut driver = driver_of(&r, temp.path());
    for block in &blocks[..5] {
        assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
    }
    repaired_down_to(&r, temp.path(), 3);
    let stores = r.stores.clone();
    drop((driver, r));
    let start = || started_again(&stores, temp.path(), cfg.clone(), &temp.path().join("firehose"));
    let next = start();
    assert!(matches!(driver_of(&next, temp.path()).accept_block(&blocks[3], None), AcceptOutcome::Accepted(_)));
    repaired_down_to(&next, temp.path(), 2);
    drop(next);
    let next = start();
    let mut driver = driver_of(&next, temp.path());
    for height in 3..=5 {
        let (other, _) = signed(height, &next.head().unwrap().1, 3000);
        let outcome = driver.accept_block(&other, None);
        assert!(refused_as_not_the_final_one(&outcome), "{height}: {outcome:?}");
        assert!(matches!(driver.accept_block(&blocks[height as usize - 1], None), AcceptOutcome::Accepted(_)));
    }
}

/// The repair is cut short after the record is written, or between two blocks: the next start ends
/// it, and still only the same blocks are taken. A record that says otherwise stops the repair.
#[test]
fn a_repair_cut_short_is_ended_by_the_next_start() {
    use crate::sync::AcceptOutcome;
    for taken_back in [0, 1] {
        let temp = tempfile::tempdir().unwrap();
        let (r, cfg, blocks) = an_executing_node(temp.path());
        let mut driver = driver_of(&r, temp.path());
        for block in &blocks[..5] {
            assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
        }
        lose_blocks_above(&r, 2);
        let record = temp.path().join("final-blocks.json");
        let id = |height: usize| hex::encode(block_id_from_block(&blocks[height - 1]).unwrap().as_bytes());
        let kept = |four: &str| format!(r#"{{"format":1,"blocks":{{"3":"{}","4":"{four}","5":"{}"}}}}"#, id(3), id(5));
        let state = r.stores.to_state_backends();
        for height in (5..).take(taken_back) {
            tron_executor::rollback_block(&state, height, &r.stores.block_undo).unwrap();
        }
        let before = rows_of(&r.stores);
        let (other, _) = signed(4, &[7; 32], 0);
        std::fs::write(&record, kept(&hex::encode(block_id_from_block(&other).unwrap().as_bytes()))).unwrap();
        assert!(matches!(repair(&r, temp.path()), Err(tron_executor::RollbackError::RepairRefused(_))));
        assert_eq!(rows_of(&r.stores), before);

        std::fs::write(&record, kept(&id(4))).unwrap();
        assert_eq!(repair(&r, temp.path()).unwrap(), Some((5 - taken_back as i64, 2)));
        assert_eq!(std::fs::read_to_string(&record).unwrap(), kept(&id(4)));
        let stores = r.stores.clone();
        drop((driver, r));
        let start = || started_again(&stores, temp.path(), cfg.clone(), &temp.path().join("firehose"));
        let next = start();
        let mut driver = driver_of(&next, temp.path());
        for block in &blocks[2..5] {
            assert!(record.exists());
            assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
        }
        drop((driver, next));
        start();
        assert!(!record.exists(), "the last block is the final one again");
    }
}

/// Which block was final cannot be told, or not how far they were: nothing is taken back.
#[test]
fn a_repair_that_cannot_tell_the_final_blocks_changes_nothing() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let (r, _, blocks) = an_executing_node(temp.path());
    let mut driver = driver_of(&r, temp.path());
    for block in &blocks[..5] {
        assert!(matches!(driver.accept_block(block, None), AcceptOutcome::Accepted(_)));
    }
    lose_blocks_above(&r, 2);
    let undo = r.stores.block_undo.clone();
    // The change of block 5 names block 4 as the one before it.
    let whole = undo.get(5).unwrap().unwrap();
    let mut without = whole.clone();
    without.entries.retain(|entry| entry.key != tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH);
    assert_eq!(without.entries.len() + 1, whole.entries.len());
    let row = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
    for (record, final_row) in [(&without, 5i64.to_be_bytes().to_vec()), (&whole, vec![5])] {
        undo.put(5, record).unwrap();
        r.stores.dyn_props.put(row, &final_row).unwrap();
        let before = rows_of(&r.stores);
        let refused = repair(&r, temp.path());
        assert!(matches!(&refused, Err(tron_executor::RollbackError::RepairRefused(why)) if why.contains("snapshot")), "{refused:?}");
        assert_eq!(rows_of(&r.stores), before);
        assert!((3..=5).all(|height| undo.get(height).unwrap().is_some()));
    }
    // Block 5 was final by the record, and the final height is no longer: which of the two is wrong
    // cannot be told once the blocks are taken back.
    let record = temp.path().join(crate::final_blocks::FILE);
    let five = hex::encode(block_id_from_block(&blocks[4]).unwrap().as_bytes());
    std::fs::write(&record, format!(r#"{{"format":1,"blocks":{{"5":"{five}"}}}}"#)).unwrap();
    r.stores.dyn_props.put(row, &2i64.to_be_bytes()).unwrap();
    let before = rows_of(&r.stores);
    let refused = repair(&r, temp.path());
    assert!(matches!(&refused, Err(tron_executor::RollbackError::RepairRefused(why)) if why.contains("final height is 2")), "{refused:?}");
    assert_eq!(rows_of(&r.stores), before);
    assert!(record.exists());

    r.stores.dyn_props.put(row, &5i64.to_be_bytes()).unwrap();
    assert_eq!(repair(&r, temp.path()).unwrap(), Some((5, 2)));
}

/// The name of a height that is of another one is of no use: a partner gets an error, and a
/// neighbour is told what it is told while the final block is not known.
#[test]
fn a_final_block_of_another_height_is_told_to_nobody() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    for _ in 0..3 {
        r.import(&bundle(&r)).unwrap();
    }
    DynamicPropertiesStore::new(r.stores.dyn_props.clone()).save_latest_solidified_block_num(2);
    let told = || crate::greeting::final_block(&r.stores.dyn_props, Some(&r.stores.block_index)).map(|id| id.num());
    assert_eq!((told(), r.status().unwrap().solid), (Some(2), 2));
    r.stores.block_index.put(&2i64.to_be_bytes(), &r.canonical_id(3).unwrap()).unwrap();
    assert!(r.status().is_err());
    assert_eq!(told(), None);
}

/// A crash can come after the commit of a block and before consumers are told of it: the start
/// tells them, of a final height that no chain writes with 0 in its place.
#[test]
fn the_block_told_after_a_crash_names_no_final_height_that_cannot_be() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.start_assisted = false;
    let r = rig(temp.path(), cfg.clone());
    let (block, _) = signed(1, &r.head().unwrap().1, 0);
    assert!(matches!(driver_of(&r, temp.path()).accept_block(&block, None), AcceptOutcome::Accepted(_)));
    let long = |height: i64| height.to_be_bytes().to_vec();
    for (n, (row, told)) in [(vec![1], 0), (long(2), 0), (long(-1), 0), (long(1), 1)].into_iter().enumerate() {
        r.stores.dyn_props.put(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, &row).unwrap();
        if row == long(2) {
            // Only a repair that has kept which block 2 was lets the start go on.
            assert!(crate::final_blocks::awaited(&r.stores, temp.path()).is_err());
            let two = format!("{:016x}{}", 2, "ab".repeat(24));
            std::fs::write(temp.path().join("final-blocks.json"), format!(r#"{{"format":1,"blocks":{{"2":"{two}"}}}}"#)).unwrap();
        }
        // A log that has not got the block.
        let log = temp.path().join(format!("log-{n}"));
        started_again(&r.stores, temp.path(), cfg.clone(), &log);
        let entries = tron_index::FirehoseLogReader::new(log).read_from(1, 10).unwrap();
        let entries: Vec<_> = entries.iter().map(|(_, entry)| fh::Entry::decode(&entry[..]).unwrap().event).collect();
        let [Some(fh::entry::Event::Apply(event))] = &entries[..] else { panic!("{entries:?}") };
        assert_eq!((event.height, event.solidified_height), (1, told), "{row:?}");
        // With the record no other height would do.
        journal::remove_durable(&temp.path().join(crate::final_blocks::FILE)).unwrap();
    }
}

/// The records for partners are removed by the final height. One that no chain writes removes
/// none of them, and the block is taken all the same: with it the height comes right.
#[test]
fn a_final_height_no_chain_writes_removes_no_record_for_partners() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let mut cfg = cluster_config();
    cfg.retain_blocks = 1;
    cfg.prune_batch_blocks = 1;
    let r = rig(temp.path(), cfg);
    let mut driver = driver_of(&r, temp.path());
    let mut parent = r.head().unwrap().1;
    let mut take = |height: i64, row: &[u8]| {
        r.stores.dyn_props.put(tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM, row).unwrap();
        let (block, id) = signed(height, &parent, 0);
        let outcome = driver.accept_block(&block, None);
        assert!(matches!(outcome, AcceptOutcome::Accepted(_)), "{row:?}: {outcome:?}");
        parent = id;
        r.journal.lock().unwrap().meta.floor
    };
    let zero = 0i64.to_be_bytes();
    assert_eq!([1, 2, 3].map(|height| take(height, &zero)), [1; 3]);
    let above = 5i64.to_be_bytes();
    let longer = [&[0][..], &3i64.to_be_bytes()].concat();
    for (height, row) in (4..).zip([&[][..], &[3], &longer, &(-1i64).to_be_bytes(), &i64::MAX.to_be_bytes()]) {
        assert_eq!(take(height, row), 1, "{row:?}");
    }
    assert_eq!(take(9, &9i64.to_be_bytes()), 1, "the block itself is not final before it is taken");
    assert_eq!(take(10, &above), 5);
}

/// The partners' record of a block is there before its results are stored. If that
/// fails the record is of a block that is not in the chain: the same block or another
/// one of its height is taken all the same, a start does not take the record for the
/// last block, and a partner gets the record of the block that is there.
#[test]
fn the_record_of_a_block_that_was_not_committed_is_in_nobodys_way() {
    use crate::sync::AcceptOutcome;
    let temp = tempfile::tempdir().unwrap();
    let results = Arc::new(FullOnce(MemBackend::new(), false.into()));
    let mut s = stores();
    s.transaction_ret = results.clone();
    let mut cfg = config();
    cfg.start_assisted = false;
    let r = rig_over(temp.path(), cfg, s);
    let mut driver = driver_of(&r, temp.path());
    let recorded = |height: i64, id: &[u8]| r.journal.lock().unwrap().read(height, id).unwrap();

    let (genesis_height, genesis) = r.head().unwrap();
    assert_eq!(genesis_height, 0);
    let (one, one_id) = signed(1, &genesis, 0);
    let (two, two_id) = signed(2, &one_id, 0);
    let (other, other_id) = signed(2, &one_id, 1);

    results.1.store(true, Ordering::SeqCst);
    assert!(matches!(driver.accept_block(&one, None), AcceptOutcome::StorageFailed(_)));
    assert_eq!(r.head().unwrap(), (0, genesis.clone()));
    let first = recorded(1, &one_id).expect("it is written before the results");
    assert!(matches!(driver.accept_block(&one, None), AcceptOutcome::Accepted(_)));
    assert_eq!(recorded(1, &one_id), Some(first));

    results.1.store(true, Ordering::SeqCst);
    assert!(matches!(driver.accept_block(&two, None), AcceptOutcome::StorageFailed(_)));
    // What a start does: the last block is 1, and the record of 2 is not looked at.
    r.recover().unwrap();
    assert_eq!(r.head().unwrap(), (1, one_id.clone()));
    assert!(r.canonical_id(2).is_err());
    assert_eq!(r.fetch_cursor().unwrap().after_id, one_id);

    assert!(matches!(driver.accept_block(&other, None), AcceptOutcome::Accepted(_)));
    assert_eq!(r.head().unwrap(), (2, other_id.clone()));
    DynamicPropertiesStore::new(r.stores.dyn_props.clone()).save_latest_solidified_block_num(2);
    let ask = wire::Fetch { after_height: 1, after_id: one_id, ..Default::default() };
    assert_eq!(r.export_next(&ask).unwrap().unwrap().block_id, other_id);
    assert!(recorded(2, &two_id).is_some());
}

/// A block executed once more may capture a row that was written as it was, or not:
/// that depends on what the first time has left in the caches.
#[test]
fn a_block_executed_once_more_keeps_its_first_record() {
    let temp = tempfile::tempdir().unwrap();
    let r = rig(temp.path(), config());
    let first = bundle(&r);
    let mut again = first.clone();
    again.deltas.push(Delta { store: UndoStoreId::Code as u32, key: b"cached-read".to_vec(), before: None, after: None });
    again.deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
    let seal = |record: &mut wire::BlockBundle| {
        record.before_digest = journal::before_digest_of(record);
        record.digest = journal::block_digest(record);
    };
    seal(&mut again);
    assert_ne!(again.digest, first.digest);
    let mut journal = r.journal.lock().unwrap();
    journal.stage(&first, false).unwrap();
    journal.stage(&again, false).unwrap();
    assert_eq!(journal.read(1, &first.block_id).unwrap(), Some(first.clone()));

    // Another state after the same block is still refused.
    let row = again.deltas.iter_mut().find(|delta| delta.key == b"sample").unwrap();
    row.after = Some(vec![9]);
    seal(&mut again);
    assert!(journal.stage(&again, false).unwrap_err().contains("different write-set"));
}

fn cluster_config() -> AssistConfig {
    let mut c = config();
    c.trusted_cluster = true;
    c.upstream_peer = None;
    c.start_assisted = false;
    c.enter_after_blocks = 1;
    c.enter_after_checks = 1;
    for p in &mut c.peers {
        p.allow_donate = false;
        p.allow_receive = false;
        p.required_for_retention = true;
    }
    c
}
#[test]
fn trusted_cluster_selects_peer_rejects_stale_writer_and_falls_back() {
    let t = tempfile::tempdir().unwrap();
    let mut cfg = cluster_config();
    let mut other = cfg.peers[0].clone();
    other.id = "third".into();
    other.certificate_sha256 = "22".repeat(32);
    cfg.peers.push(other);
    let r = rig(t.path(), cfg);
    let status = |height| wire::Status {
        head: height,
        solid: height,
        head_id: vec![7; 32],
        solid_id: vec![7; 32],
        retained_from: 1,
        mode: "autonomous".into(),
    };
    assert!(r.cluster_observe("untrusted", 99, status(20)).is_err());
    let a = r.cluster_observe("donor", 1, status(5)).unwrap().unwrap();
    assert!(r.is_assisted());
    let b = r.cluster_observe("third", 2, status(10)).unwrap().unwrap();
    assert!(!r.cluster_current(&a));
    assert!(r.cluster_current(&b));
    let block = bundle(&r);
    assert_eq!(
        r.import_from_cluster(&block, None, &a).unwrap_err(),
        "CLUSTER_SOURCE_CHANGED"
    );
    assert_eq!(r.head().unwrap().0, 0);
    assert!(!r.has_pending_import());
    r.cluster_disconnect("third", 2).unwrap();
    assert!(
        !r.is_assisted(),
        "a lost supplier must not block independent validation"
    );
    assert!(!r.cluster_current(&b));
}
#[test]
fn trusted_cluster_prunes_without_ack_or_snapshot_pin_in_whole_portions() {
    let t = tempfile::tempdir().unwrap();
    let mut cfg = cluster_config();
    cfg.retain_blocks = 3;
    cfg.prune_batch_blocks = 1;
    let r = rig(&t.path().join("count"), cfg);
    r.switch_mode(true).unwrap();
    for _ in 0..9 {
        let b = bundle(&r);
        r.import(&b).unwrap();
    }
    let mut j = r.journal.lock().unwrap();
    j.acks.insert(
        "disconnected".into(),
        wire::Ack {
            height: 1,
            ..Default::default()
        },
    );
    // This stale/corrupt pin must not even be read in fixed-window cluster mode.
    fs::write(
        t.path().join("count/assisted-sync/snapshot.json"),
        b"expired snapshot metadata",
    )
    .unwrap();
    j.prune(9).unwrap();
    assert_eq!(j.meta.floor, 7);
    assert!(j
        .read(
            6,
            &block_id_from_block(&block(6, &[0; 32]))
                .unwrap()
                .as_bytes()
                .to_vec()
        )
        .unwrap()
        .is_none());
    drop(j);
    let mut cfg = cluster_config();
    // The window is counted in blocks and cut in whole portions; the byte
    // budget of the acknowledged mode neither rotates nor refuses anything.
    cfg.max_block_bytes = 1024;
    cfg.max_journal_bytes = 1024;
    cfg.retain_blocks = 10;
    cfg.prune_batch_blocks = 5;
    let r = rig(&t.path().join("portions"), cfg.clone());
    r.switch_mode(true).unwrap();
    let mut floors = Vec::new();
    for _ in 0..40 {
        let b = bundle(&r);
        r.import(&b).unwrap();
        floors.push(r.journal.lock().unwrap().meta.floor);
    }
    // Import of block h treats h-1 as the solid bound: at h=40 the window
    // starts at 30, and the last whole portion ended at 26.
    assert_eq!(*floors.last().unwrap(), 26);
    assert!(floors.windows(2).all(|w| w[1] == w[0] || w[1] == w[0] + 5));
    let files = fs::read_dir(t.path().join("portions/assisted-sync/blocks"))
        .unwrap()
        .count();
    assert_eq!(files, 15);
    let bytes: u64 = fs::read_dir(t.path().join("portions/assisted-sync/blocks"))
        .unwrap()
        .map(|p| p.unwrap().metadata().unwrap().len())
        .sum();
    assert!(bytes > cfg.max_journal_bytes);
    assert!(r.journal.lock().unwrap().acks.is_empty());
    let gone = wire::Fetch {
        after_height: 0,
        after_id: r.network.clone(),
        ..Default::default()
    };
    assert!(r.export_next(&gone).unwrap_err().contains("HISTORY_GAP"));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trusted_cluster_three_members_reverse_flow_on_same_topology() {
    let t = tempfile::tempdir().unwrap();
    let (ca, ids) = certificate_set(t.path());
    let addresses = [port(), port(), port()];
    let names = ["node-a", "node-b", "node-c"];
    let mut nodes = Vec::new();
    for i in 0..3 {
        let mut c = cluster_config();
        c.node_id = names[i].into();
        c.listen = Some(addresses[i]);
        c.certificate_file = ids[i].0.clone();
        c.private_key_file = ids[i].1.clone();
        c.client_ca_file = ca.clone();
        c.peers = (0..3)
            .filter(|j| *j != i)
            .map(|j| super::super::AssistPeer {
                id: names[j].into(),
                certificate_sha256: ids[j].2.clone(),
                tls_domain: "localhost".into(),
                server_ca_file: ca.clone(),
                endpoint: ((i == 0 && j == 1) || (i == 1 && j == 2))
                    .then(|| format!("https://{}", addresses[j])),
                ..Default::default()
            })
            .collect();
        nodes.push(rig(&t.path().join(names[i]), c));
    }
    nodes[0].switch_mode(true).unwrap();
    for _ in 0..6 {
        let b = bundle(&nodes[0]);
        nodes[0].import(&b).unwrap();
    }
    nodes[0].switch_mode(false).unwrap();
    for target in [6, 12] {
        let stop = crate::ShutdownSignal::new();
        let mut tasks = Vec::new();
        for node in &nodes {
            tasks.extend(
                super::super::start(node.clone(), stop.clone())
                    .await
                    .unwrap(),
            );
        }
        let caught_up = settled(
            || nodes
                .iter()
                .map(|n| n.head().unwrap().0 * 2 + n.is_assisted() as i64)
                .sum(),
            || nodes
                .iter()
                .all(|n| n.head().unwrap().0 >= target - 1 && !n.is_assisted()),
        )
        .await;
        let heads: Vec<_> = nodes
            .iter()
            .map(|n| (n.head().unwrap().0, n.is_assisted()))
            .collect();
        assert!(
            caught_up,
            "all trusted members must catch up in both logical directions: {heads:?} of {target}"
        );
        stop.shutdown();
        for task in tasks {
            tokio::time::timeout(std::time::Duration::from_secs(60), task)
                .await
                .unwrap()
                .unwrap();
        }
        for node in &nodes {
            assert!(
                node.journal.lock().unwrap().acks.is_empty(),
                "cluster must not create replication ACKs"
            );
            last_block_from_the_network(node, target);
            assert_eq!(
                node.stores.storage_row.get(b"sample").unwrap(),
                Some(target.to_be_bytes().to_vec())
            );
        }
        if target == 6 {
            nodes[2].switch_mode(true).unwrap();
            for _ in 0..6 {
                let b = bundle(&nodes[2]);
                nodes[2].import(&b).unwrap();
            }
            nodes[2].switch_mode(false).unwrap();
        }
    }
    assert!(nodes[0].processing.snapshot().imported_blocks > 0);
    assert!(nodes[2].processing.snapshot().imported_blocks > 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[serial_test::serial]
async fn trusted_cluster_empty_bootstrap_requester_dials() {
    empty_bootstrap_network_mode(false, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[serial_test::serial]
async fn trusted_cluster_empty_bootstrap_supplier_dials() {
    empty_bootstrap_network_mode(true, true).await;
}
#[test]
#[serial_test::serial]
fn trusted_cluster_snapshot_idle_lease_releases_single_slot() {
    let t = tempfile::tempdir().unwrap();
    let d = disk_rig(t.path(), cluster_config());
    let open = wire::SnapshotOpen {
        request_id: "cluster-first".into(),
        replace_snapshot_id: String::new(),
    };
    d.snapshot_open("donor", &open).unwrap();
    assert!(t.path().join("assisted-sync/snapshot").exists());
    fs::write(t.path().join("assisted-sync/snapshot-lease.json"), b"0").unwrap();
    d.expire_cluster_snapshot().unwrap();
    assert!(!t.path().join("assisted-sync/snapshot").exists());
    let next = wire::SnapshotOpen {
        request_id: "cluster-next".into(),
        replace_snapshot_id: String::new(),
    };
    d.snapshot_open("third", &next).unwrap();
    assert!(d.journal.lock().unwrap().acks.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trusted_cluster_active_supplier_disconnect_fails_over_without_ack() {
    let t = tempfile::tempdir().unwrap();
    let (ca, ids) = certificate_set(t.path());
    let addresses = [port(), port(), port()];
    let names = ["node-a", "node-b", "node-c"];
    let mut nodes = Vec::new();
    let mut stops = Vec::new();
    let mut tasks = Vec::new();
    for i in 0..3 {
        let mut c = cluster_config();
        c.node_id = names[i].into();
        c.listen = Some(addresses[i]);
        c.certificate_file = ids[i].0.clone();
        c.private_key_file = ids[i].1.clone();
        c.client_ca_file = ca.clone();
        c.peers = (0..3)
            .filter(|j| *j != i)
            .map(|j| super::super::AssistPeer {
                id: names[j].into(),
                certificate_sha256: ids[j].2.clone(),
                tls_domain: "localhost".into(),
                server_ca_file: ca.clone(),
                endpoint: (i == 2).then(|| format!("https://{}", addresses[j])),
                ..Default::default()
            })
            .collect();
        nodes.push(rig(&t.path().join(names[i]), c));
        stops.push(crate::ShutdownSignal::new());
    }
    // Long enough that the supplier is stopped in the middle of a transfer,
    // short enough that preparing two suppliers is not most of the test.
    const BLOCKS: i64 = 160;
    nodes[0].switch_mode(true).unwrap();
    nodes[1].switch_mode(true).unwrap();
    for _ in 0..BLOCKS {
        let b = bundle(&nodes[0]);
        nodes[0].import(&b).unwrap();
        nodes[1].import(&b).unwrap();
    }
    nodes[0].switch_mode(false).unwrap();
    nodes[1].switch_mode(false).unwrap();
    for i in 0..3 {
        tasks.extend(
            super::super::start(nodes[i].clone(), stops[i].clone())
                .await
                .unwrap(),
        );
    }
    // Connection setup has no step to watch; the limit only guards against a hang.
    let selected = tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            let head = nodes[2].head().unwrap().0;
            if head > 3 {
                assert!(head < BLOCKS, "must interrupt an active transfer");
                if let Some(peer) = nodes[2].processing.snapshot().source_peer {
                    break peer;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    let failed = names.iter().position(|n| *n == selected).unwrap();
    assert!(failed < 2);
    stops[failed].shutdown();
    let finished = settled(
        || nodes[2].head().unwrap().0 * 2 + nodes[2].is_assisted() as i64,
        || nodes[2].head().unwrap().0 == BLOCKS && !nodes[2].is_assisted(),
    )
    .await;
    assert!(
        finished,
        "a second trusted member must finish the in-flight catch-up: head={:?} assisted={} pending={} failed={} stats={:?}",
        nodes[2].head().map(|h| h.0),
        nodes[2].is_assisted(),
        nodes[2].has_pending_import(),
        names[failed],
        nodes[2].processing.snapshot(),
    );
    assert!(nodes[2].processing.snapshot().source_switches >= 2);
    assert_eq!(
        nodes[2].stores.storage_row.get(b"sample").unwrap(),
        Some(BLOCKS.to_be_bytes().to_vec())
    );
    for node in &nodes {
        assert!(node.journal.lock().unwrap().acks.is_empty());
    }
    for stop in &stops {
        stop.shutdown();
    }
    for task in tasks {
        tokio::time::timeout(std::time::Duration::from_secs(60), task)
            .await
            .unwrap()
            .unwrap();
    }
}

#[test]
fn prior_value_hash_separates_absence_boundaries_and_order() {
    type Entry<'a> = (u32, &'a [u8], Option<&'a [u8]>);
    fn e<'a>(store: u32, key: &'a str, before: Option<&'a str>) -> Entry<'a> {
        (store, key.as_bytes(), before.map(str::as_bytes))
    }
    let hash = |entries: Vec<Entry>| journal::before_digest(entries.into_iter());
    let base = hash(vec![e(1, "k", Some("v")), e(1, "l", None)]);
    assert_eq!(base.len(), 8);
    assert_eq!(base, hash(vec![e(1, "k", Some("v")), e(1, "l", None)]));
    // A missing value is not an empty one.
    assert_ne!(base, hash(vec![e(1, "k", Some("v")), e(1, "l", Some(""))]));
    // Bytes cannot move between a key and its value, or between entries.
    assert_ne!(
        hash(vec![e(1, "ab", Some("c"))]),
        hash(vec![e(1, "a", Some("bc"))])
    );
    assert_ne!(base, hash(vec![e(1, "l", None), e(1, "k", Some("v"))]));
    assert_ne!(base, hash(vec![e(2, "k", Some("v")), e(1, "l", None)]));
    assert_ne!(base, hash(vec![e(1, "k", Some("v"))]));
    assert_ne!(hash(vec![]), hash(vec![e(0, "", None)]));
}

/// Leaving assisted mode, for whatever reason, tells the sync drivers that
/// the head moved under them; entering it does not.
#[test]
fn leaving_assisted_mode_tells_the_sync_drivers_once() {
    let dir = tempfile::tempdir().unwrap();
    let rt = rig(dir.path(), config());
    rt.switch_mode(true).unwrap();
    assert!(!rt.leadership.take_own_sync_resumes());
    rt.switch_mode(false).unwrap();
    assert!(rt.leadership.take_own_sync_resumes());
    assert!(!rt.leadership.take_own_sync_resumes());
}

/// The two forms of one account row met on mainnet before block 88773290: as
/// the node that executed the account's last block wrote it, and as the
/// snapshot of 2026-12-11 holds it, with one asset balance inline.
#[test]
fn account_row_from_a_snapshot_with_an_inline_asset_balance_is_the_same_prior_value() {
    const COMMON: &str = "1a1541ff1a262841c378139e547e2326173cd7e56c451020914e48c8959bd5c03350a8928394a6349801ce04b001c382cf9d02d2010d18bedfa4990248f8c0dd0d6001fa01241a056f776e657220013a190a1541ff1a262841c378139e547e2326173cd7e56c451010018a024b080210021a06616374697665200132207fff1fc0033ec30f0000000000000000000000000000000000000000000000003a190a1541ff1a262841c378139e547e2326173cd7e56c45101001";
    let executed = hex::decode(format!("{COMMON}e00301")).unwrap();
    let snapshot =
        hex::decode(format!("{COMMON}c203100a073130303531393010acb6858bac10e00301")).unwrap();
    let accounts = tron_chainbase::UndoStoreId::Accounts as u32;
    let key = &executed[2..23];
    let hash = |store: u32, row: &[u8]| journal::before_digest([(store, key, Some(row))].into_iter());
    assert_eq!(hash(accounts, &executed), hash(accounts, &snapshot));
    // Only for the account store, and only the inline balances.
    let other = tron_chainbase::UndoStoreId::Witnesses as u32;
    assert_ne!(hash(other, &executed), hash(other, &snapshot));
    let mut balance_changed = snapshot.clone();
    balance_changed[25] ^= 1;
    assert_ne!(hash(accounts, &snapshot), hash(accounts, &balance_changed));
    // A row not marked optimized keeps its inline balances in the comparison.
    let unmarked = &snapshot[..snapshot.len() - 3];
    let unmarked_bare = &executed[..executed.len() - 3];
    assert_ne!(hash(accounts, unmarked), hash(accounts, unmarked_bare));

    // A record written before this rule hashed the row as stored; it still
    // proves its own prior values, and a different row still does not.
    let record = |row: &[u8], hashed_as: &[u8]| {
        let mut block = wire::BlockBundle {
            deltas: vec![wire::Delta {
                store: accounts,
                key: key.to_vec(),
                before: Some(row.to_vec()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut old = twox_hash::XxHash64::with_seed(0);
        use std::hash::Hasher;
        old.write(&1u64.to_be_bytes());
        old.write(&accounts.to_be_bytes());
        old.write(&(key.len() as u64).to_be_bytes());
        old.write(key);
        old.write(&[1]);
        old.write(&(hashed_as.len() as u64).to_be_bytes());
        old.write(hashed_as);
        block.before_digest = old.finish().to_be_bytes().to_vec();
        block
    };
    assert!(journal::before_digest_holds(&record(&snapshot, &snapshot)));
    assert!(journal::before_digest_holds(&record(&executed, &executed)));
    assert!(journal::before_digest_holds(&record(&snapshot, &executed)));
    assert!(!journal::before_digest_holds(&record(&balance_changed, &snapshot)));
}

const OWNER: [u8; 21] = [0x41; 21];
/// An account marked as optimized, with a balance of asset 1000001 inside or none.
fn account_holding(balance: i64, inside: Option<i64>) -> tron_proto::Account {
    tron_proto::Account {
        address: OWNER.to_vec(),
        balance,
        asset_v2: inside.map(|n| ("1000001".to_string(), n)).into_iter().collect(),
        asset_optimized: true,
        ..Default::default()
    }
}

/// Records on disk and partners of earlier versions carry hashes made with these
/// forms of a value: they cannot change under the same profile.
#[test]
fn prior_values_enter_their_hash_in_the_form_earlier_versions_gave_them() {
    use std::hash::Hasher;
    let (properties, accounts, delegation) = (
        UndoStoreId::DynProps as u32,
        UndoStoreId::Accounts as u32,
        UndoStoreId::Delegation as u32,
    );
    let with = account_holding(7, Some(5)).encode_to_vec();
    let without = account_holding(7, None).encode_to_vec();
    let unmarked = tron_proto::Account { asset_optimized: false, ..account_holding(7, Some(5)) }.encode_to_vec();
    for (store, key, value, form) in [
        (properties, RING, &b"1101"[..], &3u64.to_be_bytes()[..]),
        (properties, RING_POSITION, &[0, 0, 0, 3], &[]),
        (properties, b"LATEST_SOLIDIFIED_BLOCK_NUM", &[9], &[9]),
        (properties, b"latest_block_header_number", &[9], &[9]),
        (accounts, &OWNER, &with, &without),
        (accounts, &OWNER, &without, &without),
        (accounts, &OWNER, &unmarked, &unmarked),
        (delegation, b"7-41-account-vote", &with, &with),
    ] {
        let mut expected = twox_hash::XxHash64::with_seed(0);
        expected.write(&1u64.to_be_bytes());
        expected.write(&store.to_be_bytes());
        expected.write(&(key.len() as u64).to_be_bytes());
        expected.write(key);
        expected.write(&[1]);
        expected.write(&(form.len() as u64).to_be_bytes());
        expected.write(form);
        assert_eq!(
            journal::before_digest([(store, key, Some(value))].into_iter()),
            expected.finish().to_be_bytes(),
            "{store} {}",
            String::from_utf8_lossy(key)
        );
    }
}

/// The partner's account comes without balances of issued assets inside. One that
/// this node has nowhere else would be lost with the row the block replaces.
#[test]
fn a_block_is_not_taken_over_a_balance_that_only_the_account_holds() {
    let t = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.peers[0].allow_donate = true;
    let asset = [&OWNER[..], b"1000001"].concat();
    for (n, (inside, row, taken)) in [
        (None, Some(5), true),
        (Some(5), Some(5), true),
        (Some(0), None, true),
        (Some(5), None, false),
        (Some(5), Some(6), false),
        (Some(0), Some(5), false),
    ]
    .into_iter()
    .enumerate()
    {
        let donor = rig(&t.path().join(format!("donor-{n}")), cfg.clone());
        let receiver = rig(&t.path().join(format!("receiver-{n}")), cfg.clone());
        for (rt, inside, row) in [(&donor, None, Some(5)), (&receiver, inside, row)] {
            let account = account_holding(7, inside).encode_to_vec();
            rt.stores.accounts.put(&OWNER, &account).unwrap();
            if let Some(row) = row {
                rt.stores.account_asset.put(&asset, &i64::to_be_bytes(row)).unwrap();
            }
        }
        let mut block = bundle(&donor);
        block.deltas.push(Delta {
            store: UndoStoreId::Accounts as u32,
            key: OWNER.to_vec(),
            before: Some(account_holding(7, None).encode_to_vec()),
            after: Some(account_holding(8, None).encode_to_vec()),
        });
        block.deltas.sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
        block.before_digest = journal::before_digest_of(&block);
        block.digest = journal::block_digest(&block);
        donor.import(&block).unwrap();
        let sent = donor.export_next(&fetch_after_head(&receiver)).unwrap().unwrap();

        let result = receiver.import(&sent);
        let what = format!("{inside:?} inside, {row:?} in a row");
        assert_eq!(result.is_ok(), taken, "{what}: {result:?}");
        assert_eq!(receiver.head().unwrap().0, taken as i64, "{what}");
        assert!(!receiver.has_pending_import());
        let left = if taken { account_holding(8, None) } else { account_holding(7, inside) };
        assert_eq!(receiver.stores.accounts.get(&OWNER).unwrap(), Some(left.encode_to_vec()), "{what}");
        assert_eq!(receiver.stores.account_asset.get(&asset).unwrap(), row.map(|n| i64::to_be_bytes(n).to_vec()));
        // Refused, the node executes blocks on its own for a while.
        assert_eq!(receiver.policy.lock().unwrap().state_refused_at.is_none(), taken, "{what}");
        if let Err(error) = result {
            assert!(error.contains("STATE_BALANCE_INSIDE_ONLY"), "{what}: {error}");
        }
    }
}

#[test]
fn blocks_travel_without_prior_values_and_are_proved_by_their_hash() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.peers[0].allow_donate = true;
    let donor = rig(a.path(), cfg.clone());
    let receiver = rig(b.path(), cfg);
    for _ in 0..3 {
        let local = bundle(&donor);
        donor.import(&local).unwrap();
        let sent = donor
            .export_next(&fetch_after_head(&receiver))
            .unwrap()
            .unwrap();
        assert!(!sent.preimages && sent.undo.is_empty());
        assert!(sent.deltas.iter().all(|d| d.before.is_none()));
        assert_eq!(sent.digest, local.digest);
        assert!(sent.encoded_len() < local.encoded_len());
        receiver.import(&sent).unwrap();
        // The receiver's undo record comes from its own state and is the donor's.
        let height = sent.height.to_be_bytes();
        let undo = receiver.stores.block_undo.backend().get(&height).unwrap().unwrap();
        assert_eq!(
            Some(&undo),
            donor.stores.block_undo.backend().get(&height).unwrap().as_ref()
        );
        assert_eq!(
            BlockUndoRecord::decode(&undo).unwrap().entries.len(),
            sent.deltas.len()
        );
    }
    let local = bundle(&donor);
    donor.import(&local).unwrap();
    let sent = donor
        .export_next(&fetch_after_head(&receiver))
        .unwrap()
        .unwrap();
    // Prior values that were smuggled in are refused, not trusted.
    let mut forged = sent.clone();
    forged.deltas[0].before = Some(vec![1]);
    assert!(receiver.import(&forged).is_err());
    // A receiver whose state differs cannot reproduce the donor's hash.
    receiver
        .stores
        .storage_row
        .put(b"sample", b"diverged")
        .unwrap();
    assert!(receiver
        .import(&sent)
        .unwrap_err()
        .contains("STATE_PREIMAGE_MISMATCH"));
    assert_eq!(receiver.head().unwrap().0, 3);
    assert!(!receiver.has_pending_import());
}

#[test]
fn receiver_only_member_records_nothing_and_takes_blocks() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.peers[0].allow_donate = true;
    let donor = rig(a.path(), cfg);
    let mut only = cluster_config();
    only.retain_blocks = 0;
    only.validate().unwrap();
    let mut acknowledged = config();
    acknowledged.retain_blocks = 0;
    assert!(acknowledged.validate().is_err());
    let receiver = rig(&b.path().join("taking"), only.clone());
    assert!(!receiver.config.keeps_journal());
    receiver.switch_mode(true).unwrap();
    assert_eq!(receiver.status().unwrap().retained_from, i64::MAX);
    for _ in 0..3 {
        let local = bundle(&donor);
        donor.import(&local).unwrap();
        let fetch = receiver.fetch_cursor().unwrap();
        let sent = donor.export_next(&fetch).unwrap().unwrap();
        receiver.import(&sent).unwrap();
    }
    assert_eq!(receiver.head().unwrap().0, 3);
    assert_eq!(
        receiver.stores.storage_row.get(b"sample").unwrap(),
        donor.stores.storage_row.get(b"sample").unwrap()
    );
    let recorded = |name: &str| {
        fs::read_dir(b.path().join(name).join("assisted-sync/blocks"))
            .unwrap()
            .count()
    };
    assert_eq!(recorded("taking"), 0);
    assert!(receiver
        .export_next(&wire::Fetch {
            after_height: 0,
            after_id: receiver.network.clone(),
            ..Default::default()
        })
        .unwrap_err()
        .contains("HISTORY_GAP"));
    // Consecutive imports stay chained through the cursor.
    let local = bundle(&donor);
    donor.import(&local).unwrap();
    let sent = donor
        .export_next(&receiver.fetch_cursor().unwrap())
        .unwrap()
        .unwrap();
    let mut detached = sent.clone();
    detached.previous_digest = vec![9; 32];
    detached.digest = journal::block_digest(&detached);
    assert!(receiver
        .import(&detached)
        .unwrap_err()
        .contains("does not continue"));
    assert!(!receiver.has_pending_import());
    // After a block executed here the head is named alone, without digests.
    {
        let mut cursor = receiver.cursor.lock().unwrap();
        cursor.height = 2;
        cursor.block_id = vec![5; 32];
    }
    let fetch = receiver.fetch_cursor().unwrap();
    assert!(fetch.after_digest.is_empty() && fetch.after_semantic_digest.is_empty());
    assert_eq!(
        donor.export_next(&fetch).unwrap().unwrap().digest,
        sent.digest
    );

    // Its own execution passes the commit boundary without recording anything.
    let executing = rig(&b.path().join("executing"), only);
    let (_, parent) = executing.head().unwrap();
    let state = executing.stores.to_state_backends();
    tron_executor::execute_block_with_observer(
        &state,
        &block(1, &parent),
        None,
        &executing.stores.block_undo,
        &tron_chainbase::CheckPointV2::new(&b.path().join("cp")),
        &tron_executor::ExecConfig {
            capture_state_deltas: true,
            verify_tx_trie: false,
            ..tron_executor::ExecConfig::unsigned()
        },
        None,
        executing.as_ref(),
    )
    .unwrap();
    assert_eq!(executing.head().unwrap().0, 1);
    assert_eq!(recorded("executing"), 0);
}

const RING: &[u8] = b"BLOCK_FILLED_SLOTS";
const RING_POSITION: &[u8] = b"BLOCK_FILLED_SLOTS_INDEX";
fn set_ring(rt: &AssistRuntime, slots: &[u8], position: i32) {
    rt.stores.dyn_props.put(RING, slots).unwrap();
    rt.stores
        .dyn_props
        .put(RING_POSITION, &position.to_be_bytes())
        .unwrap();
}
/// The next block as its producer records it: one more filled slot.
fn bundle_filling_a_slot(rt: &AssistRuntime) -> wire::BlockBundle {
    let mut out = bundle(rt);
    let slots = rt.stores.dyn_props.get(RING).unwrap().unwrap();
    let position = rt.stores.dyn_props.get(RING_POSITION).unwrap().unwrap();
    let at = i32::from_be_bytes(position.as_slice().try_into().unwrap()) as usize;
    let mut filled = slots.clone();
    filled[at] = b'1';
    let next = ((at + 1) % slots.len()) as i32;
    out.deltas.push(Delta {
        store: UndoStoreId::DynProps as u32,
        key: RING.to_vec(),
        before: Some(slots),
        after: Some(filled),
    });
    out.deltas.push(Delta {
        store: UndoStoreId::DynProps as u32,
        key: RING_POSITION.to_vec(),
        before: Some(position),
        after: Some(next.to_be_bytes().to_vec()),
    });
    out.deltas
        .sort_by(|a, b| (a.store, &a.key).cmp(&(b.store, &b.key)));
    out.before_digest = journal::before_digest_of(&out);
    out.digest = journal::block_digest(&out);
    out
}

#[test]
fn slot_ring_is_compared_by_its_filled_count_not_by_where_its_cursor_stands() {
    let t = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.peers[0].allow_donate = true;
    let donor = rig(&t.path().join("donor"), cfg.clone());
    let rotated = rig(&t.path().join("rotated"), cfg.clone());
    let reordered = rig(&t.path().join("reordered"), cfg.clone());
    let emptier = rig(&t.path().join("emptier"), cfg);
    // The same seven filled slots of eight, seen from two starting points.
    set_ring(&donor, b"11011111", 3);
    set_ring(&rotated, b"11111101", 7);
    // As many of them with the empty one in another place.
    set_ring(&reordered, b"10111111", 3);
    // One slot fewer is a different chain state.
    set_ring(&emptier, b"11001111", 3);

    let local = bundle_filling_a_slot(&donor);
    // The same block as each of the other two would have recorded it.
    let elsewhere = bundle_filling_a_slot(&rotated);
    assert_eq!(local.before_digest, elsewhere.before_digest);
    assert_eq!(
        journal::semantic_digest(&local).unwrap(),
        journal::semantic_digest(&elsewhere).unwrap()
    );
    let fewer = bundle_filling_a_slot(&emptier);
    assert_ne!(local.before_digest, fewer.before_digest);
    assert_ne!(
        journal::semantic_digest(&local).unwrap(),
        journal::semantic_digest(&fewer).unwrap()
    );

    donor.import(&local).unwrap();
    let sent = donor
        .export_next(&fetch_after_head(&rotated))
        .unwrap()
        .unwrap();
    // The block is taken, and with it the donor's ring: from here on the nodes
    // hold the same bytes, the one whose slots stood in another order too, which
    // the hash does not tell.
    for receiver in [&rotated, &reordered] {
        receiver.import(&sent).unwrap();
        for key in [RING, RING_POSITION] {
            assert_eq!(
                receiver.stores.dyn_props.get(key).unwrap(),
                donor.stores.dyn_props.get(key).unwrap()
            );
        }
    }
    // What the block replaced here is this node's own ring, so a rollback
    // returns it to its own state.
    let undo = rotated
        .stores
        .block_undo
        .backend()
        .get(&sent.height.to_be_bytes())
        .unwrap()
        .unwrap();
    let undo = BlockUndoRecord::decode(&undo).unwrap();
    let replaced = |key: &[u8]| {
        undo.entries
            .iter()
            .find(|e| e.key == key)
            .and_then(|e| e.before.clone())
            .unwrap()
    };
    assert_eq!(replaced(RING), b"11111101");
    assert_eq!(replaced(RING_POSITION), 7i32.to_be_bytes());

    assert!(emptier
        .import(&sent)
        .unwrap_err()
        .contains("STATE_PREIMAGE_MISMATCH"));
    assert_eq!(emptier.head().unwrap().0, 0);
}

#[test]
fn a_refused_state_keeps_the_node_validating_on_its_own_for_a_while() {
    let t = tempfile::tempdir().unwrap();
    let r = rig(t.path(), config());
    r.switch_mode(false).unwrap();
    let behind = wire::Status {
        head: 10,
        solid: 6,
        solid_id: vec![1; 32],
        ..Default::default()
    };
    r.state_refused(1);
    // Far behind for as many checks as it takes, and still not taking blocks.
    for _ in 0..10 {
        assert!(!r.observe_status(&behind).unwrap());
    }
    // Once the pause is over the ordinary rule applies again.
    r.policy.lock().unwrap().state_refused_at = Instant::now().checked_sub(STATE_REFUSAL_PAUSE);
    assert!(r.observe_status(&behind).unwrap());
}

#[test]
fn records_pack_at_every_level_and_a_foreign_window_is_restarted() {
    let t = tempfile::tempdir().unwrap();
    let r = rig(&t.path().join("source"), config());
    let mut block = bundle(&r);
    // Enough repetitive payload for compression to show.
    block.transaction_ret = vec![7; 64 * 1024];
    block.digest = journal::block_digest(&block);
    let raw = journal::pack(&block, Compression::None).unwrap();
    let low = journal::pack(&block, Compression::Low).unwrap();
    let high = journal::pack(&block, Compression::High).unwrap();
    assert!(low.len() < raw.len() / 10 && high.len() < raw.len() / 10);
    for packed in [&raw, &low, &high] {
        assert_eq!(journal::unpack(packed, 1 << 20).unwrap(), block);
    }
    assert!(journal::unpack(&low, 1024)
        .unwrap_err()
        .contains("oversized"));
    assert!(journal::unpack(&block.encode_to_vec(), 1 << 20).is_err());
    let level: Compression = serde_json::from_str("\"high\"").unwrap();
    assert_eq!(level, Compression::High);
    assert_eq!(AssistConfig::default().compression, Compression::Low);

    // A window written by another format cannot continue: a trusted cluster
    // drops it and records again from the current head.
    let root = t.path().join("window");
    fs::create_dir_all(root.join("blocks")).unwrap();
    let head = vec![3; 32];
    let stale = journal::Meta {
        format: 1,
        network: r.network.clone(),
        profile: vec![1; 32],
        anchor_height: 5,
        anchor_id: vec![2; 32],
        anchor_digest: vec![0; 32],
        floor: 6,
    };
    fs::write(root.join("donor.json"), serde_json::to_vec(&stale).unwrap()).unwrap();
    fs::write(root.join("blocks/00000000000000000006.old.pb"), b"old").unwrap();
    let open = |cfg: AssistConfig, height: i64| {
        Journal::open(
            root.clone(),
            cfg,
            r.network.clone(),
            r.profile.clone(),
            height,
            head.clone(),
        )
    };
    assert!(open(config(), 9).is_err());
    let journal = open(cluster_config(), 9).unwrap();
    assert!(journal.reset);
    assert_eq!(
        (journal.meta.format, journal.meta.floor),
        (journal::FORMAT, 10)
    );
    assert_eq!(journal.meta.anchor_id, head);
    assert_eq!(fs::read_dir(root.join("blocks")).unwrap().count(), 0);
    drop(journal);
    assert!(!open(cluster_config(), 9).unwrap().reset);
    // Blocks applied while nothing was recorded leave a hole: start again too.
    let journal = open(cluster_config(), 12).unwrap();
    assert!(journal.reset);
    assert_eq!(journal.meta.floor, 13);
}

/// Every file below `root` with its bytes.
fn files(root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut found = std::collections::BTreeMap::new();
    for item in fs::read_dir(root).unwrap() {
        let path = item.unwrap().path();
        match path.is_dir() {
            true => found.extend(files(&path)),
            false => drop(found.insert(path.clone(), fs::read(&path).unwrap())),
        }
    }
    found
}

/// Another version of the node finds a journal it cannot go on with. What that one
/// left unfinished only it can finish, so nothing is touched before it has.
#[test]
fn a_new_profile_waits_for_the_former_version_to_finish() {
    for (cfg, trusted) in [(cluster_config(), true), (config(), false)] {
        for unfinished in ["incoming.pb", "rewind.json"] {
            let t = tempfile::tempdir().unwrap();
            let r = rig(t.path(), cfg.clone());
            let former = Sha256::digest(b"tron-assist-v3/deltas-before-hash-ret-native-events-slot-ring").to_vec();
            let mut next = bundle(&r);
            next.profile = former.clone();
            next.digest = journal::block_digest(&next);
            journal::verify_block(&next, &r.network, &former, r.config.max_block_bytes).unwrap();
            let donor = r.root.join("donor.json");
            let mut meta: journal::Meta = serde_json::from_slice(&fs::read(&donor).unwrap()).unwrap();
            meta.profile = former.clone();
            fs::write(&donor, serde_json::to_vec(&meta).unwrap()).unwrap();
            let record = format!("{:020}.{}.pb", next.height, hex::encode(&next.block_id));
            let packed = journal::pack(&next, r.config.compression).unwrap();
            fs::write(r.root.join("blocks").join(record), &packed).unwrap();
            r.persist_cursor(&ReceiverCursor { digest: vec![5; 32], ..r.cursor.lock().unwrap().clone() }).unwrap();
            fs::write(r.root.join(unfinished), &packed).unwrap();

            let start = || {
                let khaos = Arc::new(tron_consensus::KhaosDb::new());
                let leadership = Arc::new(crate::sync::SyncLeadership::new());
                AssistRuntime::open(cfg.clone(), t.path(), r.stores.clone(), r.hook.clone(), leadership, khaos)
            };
            let before = files(t.path());
            let why = start().err().unwrap();
            assert!(why.contains(unfinished) && why.contains("former version"), "{trusted}: {why}");
            assert!(files(t.path()) == before, "{trusted}, {unfinished}: a file is changed");

            // It has finished. A trusted cluster's window is started again.
            fs::remove_file(r.root.join(unfinished)).unwrap();
            if trusted {
                let started = start().unwrap();
                let journal = started.journal.lock().unwrap();
                assert!(journal.reset && journal.meta.profile == started.profile);
                assert!(started.cursor.lock().unwrap().digest.is_empty());
                continue;
            }
            // Any other journal is not opened, and a new one is begun by hand.
            let before = files(t.path());
            let why = start().err().unwrap();
            assert!(why.contains("another network/profile"), "{why}");
            assert!(files(t.path()) == before);
            fs::rename(&r.root, t.path().join("assisted-sync.former")).unwrap();
            let started = start().unwrap();
            assert_eq!(started.journal.lock().unwrap().meta.anchor_height, 0);
        }
    }
}

/// A store that refuses a commit, or to be synced.
#[derive(Default)]
struct Refusing {
    rows: MemBackend,
    commit: AtomicBool,
    sync: AtomicBool,
}
impl KvBackend for Refusing {
    fn get(&self, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        self.rows.delete(key)
    }
    fn write_batch_sync(&self, ops: &[WriteOp]) -> std::result::Result<(), tron_chainbase::KvError> {
        if self.commit.load(Ordering::SeqCst) {
            return Err(tron_chainbase::KvError::Backend("a full disk".into()));
        }
        self.rows.write_batch(ops)
    }
    fn sync_wal(&self) -> std::result::Result<(), tron_chainbase::KvError> {
        if self.sync.load(Ordering::SeqCst) {
            return Err(tron_chainbase::KvError::Backend("a full disk".into()));
        }
        Ok(())
    }
}
/// The disk refuses a partner's block in the middle, or that it is taken back. Nobody writes over
/// it, and the next start ends the step.
#[test]
fn a_partners_block_that_did_not_end_stops_the_node_until_the_next_start() {
    for back in [false, true] {
        for sync in [false, true] {
            let case = format!("back {back}, sync {sync}");
            let temp = tempfile::tempdir().unwrap();
            let disk = Arc::new(Refusing::default());
            let mut s = stores();
            s.storage_row = disk.clone();
            let r = rig_over(temp.path(), config(), s.clone());
            let first = bundle(&r);
            r.import(&first).unwrap();
            let second = bundle(&r);
            if back {
                // An imported block is final at once and not taken back.
                executed_here_with_a_row(&r, temp.path());
            }
            // Of the last block, kept while catching up.
            let checkpoint = tron_chainbase::CheckPointV2::new(temp.path());
            checkpoint
                .write(&[tron_chainbase::CheckpointEntry {
                    db_name: UndoStoreId::StorageRow.db_name().into(),
                    key: b"sample".to_vec(),
                    value: s.storage_row.get(b"sample").unwrap(),
                }])
                .unwrap();
            let refuse = if sync { &disk.sync } else { &disk.commit };
            refuse.store(true, Ordering::SeqCst);
            let told = if back { r.align_anchor(1, &first.block_id).map(|_| ()) } else { r.import(&second).map(|_| ()) };
            refuse.store(false, Ordering::SeqCst);
            assert!(told.unwrap_err().contains("a full disk"), "{case}");
            assert!(r.leadership.is_halted(), "{case}");
            for step in ["block", "back"] {
                let done = match step {
                    "block" => r.import(&second).is_ok(),
                    _ => r.align_anchor(1, &first.block_id).is_ok(),
                };
                assert!(!done, "{case}: {step}");
            }

            tron_executor::replay_pending_checkpoints(&s.to_state_backends(), &checkpoint).unwrap();
            let khaos = Arc::new(tron_consensus::KhaosDb::new());
            let lead = Arc::new(crate::sync::SyncLeadership::new());
            let r = AssistRuntime::open(config(), temp.path(), s.clone(), r.hook.clone(), lead, khaos).unwrap();
            r.recover().unwrap();
            let height = if back { 1i64 } else { 2 };
            assert_eq!(r.head().unwrap().0, height, "{case}");
            assert_eq!(s.storage_row.get(b"sample").unwrap(), Some(height.to_be_bytes().to_vec()), "{case}");
            assert!(!r.has_pending_import() && !r.root.join("rewind.json").exists(), "{case}");
            r.import(&bundle(&r)).unwrap();
            assert_eq!(r.head().unwrap().0, height + 1, "{case}");
        }
    }
}

/// Two blocks, the second executed here, and what is asked of the node next: a partner's third
/// block, or the way back to the first.
fn before_a_step(path: &Path) -> (Arc<AssistRuntime>, wire::BlockBundle, wire::BlockBundle) {
    let r = rig(path, config());
    let first = bundle(&r);
    r.import(&first).unwrap();
    // An imported block is final at once and not taken back.
    executed_here_with_a_row(&r, path);
    let third = bundle(&r);
    (r, first, third)
}
/// The name of the file a step is written down in is changed, and that the disk has it cannot be
/// told. Whether the file is seen or not, nothing is taken until the next start, which ends the
/// step and has no block too many.
#[test]
fn a_step_whose_file_is_not_known_to_be_on_the_disk_stops_the_node() {
    let mut wrong = Vec::new();
    for back in [false, true] {
        for step in ["rename", "unlink"] {
            let temp = tempfile::tempdir().unwrap();
            let (r, first, third) = before_a_step(temp.path());
            let file = r.root.join(if back { "rewind.json" } else { "incoming.pb" });
            journal::faults::set(step, &file);
            let told = if back { r.align_anchor(1, &first.block_id).map(|_| ()) } else { r.import(&third).map(|_| ()) };
            assert!(told.unwrap_err().contains("cannot be synced"));
            assert_eq!(file.exists(), step == "rename");
            let halted = r.leadership.is_halted();
            let head = r.head().unwrap().0;
            let next = bundle(&r);
            let taken = r.import(&next).is_ok() || r.align_anchor(1, &first.block_id).is_ok() || r.switch_mode(false).is_ok();
            if !halted || taken || r.head().unwrap().0 != head {
                wrong.push((step, back, halted, taken));
                continue;
            }

            let khaos = Arc::new(tron_consensus::KhaosDb::new());
            let lead = Arc::new(crate::sync::SyncLeadership::new());
            let next = AssistRuntime::open(config(), temp.path(), r.stores.clone(), r.hook.clone(), lead, khaos).unwrap();
            let height: i64 = if back { 1 } else { 3 };
            assert_eq!(next.head().unwrap().0, height, "{step} {back}");
            assert_eq!(next.stores.storage_row.get(b"sample").unwrap(), Some(height.to_be_bytes().to_vec()));
            assert!(BlockIndexStore::new(next.stores.block_index.clone()).get(height + 1).is_err(), "{step} {back}");
            assert!(!next.has_pending_import());
            next.import(&bundle(&next)).unwrap();
            assert_eq!(next.head().unwrap().0, height + 1);
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}
/// What fails before the file has its name has begun nothing: the node goes on.
#[test]
fn a_step_that_could_not_be_written_down_has_not_begun() {
    for back in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let (r, first, third) = before_a_step(temp.path());
        let step = || if back { r.align_anchor(1, &first.block_id).map(|_| ()) } else { r.import(&third).map(|_| ()) };
        let in_the_way = r.root.join(if back { "rewind.tmp" } else { "incoming.tmp" });
        fs::create_dir(&in_the_way).unwrap();
        assert!(step().is_err());
        assert!(!r.leadership.is_halted() && !r.has_pending_import());
        assert_eq!(r.head().unwrap().0, 2);
        fs::remove_dir(&in_the_way).unwrap();
        step().unwrap();
        assert_eq!(r.head().unwrap().0, if back { 1 } else { 3 });
    }
}
/// That a file is gone is made sure of at a start too: one that came back later would take back
/// blocks taken since.
#[test]
fn a_start_goes_on_only_when_the_files_are_known_to_be_gone() {
    for name in journal::UNFINISHED {
        let temp = tempfile::tempdir().unwrap();
        let r = rig(temp.path(), config());
        journal::faults::set("unlink", &r.root.join(name));
        assert!(r.recover().is_err(), "{name}");
        r.recover().unwrap();
    }
}
/// The node was stopped after a partner's block was taken and its file was gone. The archive, which is
/// not synced with every block, may be without the last one: the next block brings that too.
#[test]
fn a_start_with_nothing_unfinished_goes_on_also_with_the_archive_one_block_behind() {
    for behind in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let s = stores();
        drop(rig_over(temp.path(), config(), s.clone()));
        let start = |rows: Arc<MemBackend>| {
            let archive = Arc::new(tron_index::ArchiveWriter::new(rows, Some(s.block_undo.clone()), s.state_stores()));
            archive.check_or_init().unwrap();
            archive.align_with_chain().unwrap();
            let log = FirehoseWriter::open(
                temp.path().join("firehose"),
                1 << 24,
                s.blocks.clone(),
                s.block_index.clone(),
                s.transaction_ret.clone(),
                s.dyn_props.clone(),
            );
            let hook = IndexHook::new(s.transaction_ret.clone()).with_firehose(Arc::new(log.unwrap())).with_archive(archive.clone());
            let khaos = Arc::new(tron_consensus::KhaosDb::new());
            let lead = Arc::new(crate::sync::SyncLeadership::new());
            (AssistRuntime::open(config(), temp.path(), s.clone(), Arc::new(hook), lead, khaos).unwrap(), archive)
        };
        let rows = Arc::new(MemBackend::new());
        let (r, _) = start(rows.clone());
        for _ in 0..2 {
            r.import(&bundle(&r)).unwrap();
        }
        let second = rows.scan_all().unwrap();
        r.import(&bundle(&r)).unwrap();
        assert!(!r.has_pending_import());
        drop(r);

        let left = Arc::new(MemBackend::new());
        for (key, value) in if behind { second } else { rows.scan_all().unwrap() } {
            left.put(&key, &value).unwrap();
        }
        let (r, archive) = start(left);
        assert_eq!(r.head().unwrap().0, 3);
        assert_eq!(archive.reader().coverage().is_ok(), !behind);
        r.import(&bundle(&r)).unwrap();
        assert_eq!(r.head().unwrap().0, 4);
        assert_eq!(archive.reader().coverage().unwrap(), Some((0, 4)));
    }
}
/// The link over which a partner told of the step ends the node, whichever step it was.
#[tokio::test]
async fn a_failed_step_ends_the_node_over_its_link() {
    use wire::frame::Message as M;
    for back in [false, true] {
        for step in ["rename", "unlink"] {
            let temp = tempfile::tempdir().unwrap();
            let (r, first, third) = before_a_step(temp.path());
            let file = r.root.join(if back { "rewind.json" } else { "incoming.pb" });
            journal::faults::set(step, &file);
            let hello = wire::Hello {
                node_id: "donor".into(),
                network: r.network.clone(),
                profile: r.profile.clone(),
                ..Default::default()
            };
            let status = wire::Status { head: 3, solid: 3, solid_id: third.block_id.clone(), ..Default::default() };
            let mut told = vec![M::Hello(hello), M::Status(status)];
            match back {
                true => told.push(M::Anchor(wire::Anchor { height: 1, block_id: first.block_id.clone() })),
                false => told.push(M::Block(third)),
            }
            let told = told.into_iter().map(|m| Ok(super::super::transport::frame(m))).collect::<Vec<_>>();
            // The link stays open: it is the step that ends it.
            let input = futures::StreamExt::chain(futures::stream::iter(told), futures::stream::pending());
            let (out, _kept) = tokio::sync::mpsc::channel(64);
            let stop = crate::ShutdownSignal::new();
            let peer = r.config.peers[0].clone();
            let ended = super::super::transport::link_inner(r.clone(), peer, Box::pin(input), out, stop.clone()).await;
            assert!(ended.unwrap_err().contains("cannot be synced"), "{step} {back}");
            assert!(r.leadership.is_halted() && stop.is_shutdown(), "{step} {back}");
        }
    }
}

/// The same over the link of a cluster.
#[tokio::test]
async fn a_failed_step_ends_the_node_over_the_link_of_its_cluster() {
    use wire::frame::Message as M;
    for back in [false, true] {
        for step in ["rename", "unlink"] {
            let temp = tempfile::tempdir().unwrap();
            let r = rig(temp.path(), cluster_config());
            let first = executed_here(&r, temp.path());
            executed_here_with_a_row(&r, temp.path());
            let third = bundle(&r);
            let file = r.root.join(if back { "rewind.json" } else { "incoming.pb" });
            journal::faults::set(step, &file);
            let status = wire::Status {
                head: 5,
                head_id: vec![7; 32],
                solid: 5,
                solid_id: vec![7; 32],
                retained_from: 1,
                mode: "autonomous".into(),
            };
            let mut told = vec![M::Status(status)];
            match back {
                true => told.push(M::Anchor(wire::Anchor { height: 1, block_id: first.block_id.clone() })),
                false => told.push(M::Block(third)),
            }
            let told = told.into_iter().map(|m| Ok(super::super::transport::frame(m))).collect::<Vec<_>>();
            // The link stays open: it is the step that ends it.
            let input = futures::StreamExt::chain(futures::stream::iter(told), futures::stream::pending());
            let (out, _kept) = tokio::sync::mpsc::channel(64);
            let stop = crate::ShutdownSignal::new();
            let peer = r.config.peers[0].clone();
            let link = super::super::cluster_transport::link(r.clone(), peer, 1, Box::pin(input), out, stop.clone());
            let ended = tokio::time::timeout(STALL, link).await.expect("the step ends the link");
            assert!(ended.unwrap_err().contains("cannot be synced"), "{step} {back}");
            assert!(r.leadership.is_halted() && stop.is_shutdown(), "{step} {back}");
        }
    }
}

/// Results that say themselves that they are of another block are not taken, though the ids are right
/// and so is the sum of the whole: nothing is written down, and a start does not take them either.
#[test]
fn results_of_another_block_are_not_taken_from_a_partner() {
    type Change = fn(&mut tron_proto::TransactionRet);
    let changes: [(&str, Change); 5] = [
        ("right", |_| {}),
        ("the row's number", |ret| ret.block_number += 1),
        ("the row's time", |ret| ret.block_time_stamp += 3000),
        ("the result's number", |ret| ret.transactioninfo[0].block_number += 1),
        ("the result's time", |ret| ret.transactioninfo[0].block_time_stamp += 3000),
    ];
    let mut wrong = Vec::new();
    for (what, change) in changes {
        for start in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let r = rig(temp.path(), config());
            let [paid] = signed_transfers(&r);
            let mut taken = bundle_with(&r, &paid);
            let mut ret = tron_proto::TransactionRet::decode(taken.transaction_ret.as_slice()).unwrap();
            change(&mut ret);
            taken.transaction_ret = ret.encode_to_vec();
            taken.digest = journal::block_digest(&taken);
            let done = if start {
                journal::atomic_write(&r.root.join("incoming.pb"), &pending(&taken)).unwrap();
                r.recover()
            } else {
                r.import(&taken).map(|_| ())
            };
            let right = what == "right";
            let written = !start && (r.has_pending_import() || r.leadership.is_halted());
            if done.is_ok() != right || written || r.head().unwrap().0 != i64::from(right) {
                wrong.push((what, start, done, written));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

/// A store that counts how often a row is read.
#[derive(Default)]
struct Counted(MemBackend, Mutex<BTreeMap<Vec<u8>, usize>>);

impl KvBackend for Counted {
    fn get(&self, key: &[u8]) -> std::result::Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        *self.1.lock().unwrap().entry(key.to_vec()).or_default() += 1;
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> std::result::Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
}

/// The filters are told what came with the block and was proven, when it is taken and when a start
/// finishes it: its results are not read back.
#[test]
fn the_filters_get_the_results_of_a_partners_block_as_it_brought_them() {
    for start in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let (rows, mut s) = (Arc::new(Counted::default()), stores());
        s.transaction_ret = rows.clone();
        let r = rig_over(temp.path(), config(), s);
        let filters = tron_rpc::FilterRegistry::new();
        r.hook.attach_filters(filters.clone());
        let filter = filters.create(tron_rpc::FilterKind::BlockHeader).unwrap();
        let [paid] = signed_transfers(&r);
        let mut taken = bundle_with(&r, &paid);
        let mut ret = tron_proto::TransactionRet::decode(taken.transaction_ret.as_slice()).unwrap();
        ret.transactioninfo[0].log = vec![Default::default(); 2];
        taken.transaction_ret = ret.encode_to_vec();
        taken.digest = journal::block_digest(&taken);
        if start {
            journal::atomic_write(&r.root.join("incoming.pb"), &pending(&taken)).unwrap();
            r.recover().unwrap();
        } else {
            r.import(&taken).unwrap();
        }
        let read = rows.1.lock().unwrap().get(&1i64.to_be_bytes()[..]).copied();
        assert_eq!(read, None, "start: {start}");
        let (_, events) = filters.changes(filter).unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].id.as_bytes()[..], taken.block_id);
        assert_eq!(events[0].logs.as_ref().unwrap()[0].1.log.len(), 2);
        assert_eq!(rows.0.get(&1i64.to_be_bytes()).unwrap(), Some(taken.transaction_ret));
    }
}
