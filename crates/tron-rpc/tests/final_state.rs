//! A confirmed read tells one state, also on a node whose producer waits for no
//! reader: a block applied in the middle of the read makes it read again.
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use tron_chainbase::{
    AccountAssetStore, AccountStore, BlockUndoRecord, BlockUndoStore, DynamicPropertiesStore, KvBackend, KvError,
    MemBackend, UndoEntry, UndoStoreId as Id,
};
use tron_crypto::address::Address;
use tron_proto::Account;
use tron_rpc::methods::{at_final_state, trigger_constant_contract_solidity};
use tron_rpc::{EthCallBackends, RpcState};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn address(byte: u8) -> Address {
    let mut address = [byte; 21];
    address[0] = 0x41;
    Address::from_raw(address)
}

fn row(who: &Address, balance: i64) -> Vec<u8> {
    use prost::Message;
    Account { address: who.as_bytes().to_vec(), balance, ..Default::default() }.encode_to_vec()
}

const TOTAL: i64 = 1_000;

/// Two accounts that hold `TOTAL` together. Block `n` moves one from the first
/// to the second; the final block is `behind` the head.
#[derive(Clone)]
struct Chain {
    accounts: Arc<dyn KvBackend>,
    properties: Arc<dyn KvBackend>,
    undo: BlockUndoStore,
    behind: i64,
}

impl Chain {
    fn new(behind: i64) -> Self {
        let chain = Self { accounts: mem(), properties: mem(), undo: BlockUndoStore::new(mem()), behind };
        chain.accounts.put(address(1).as_bytes(), &row(&address(1), TOTAL)).unwrap();
        chain.accounts.put(address(2).as_bytes(), &row(&address(2), 0)).unwrap();
        let properties = DynamicPropertiesStore::new(chain.properties.clone());
        properties.save_latest_block_header_number(0);
        properties.save_latest_solidified_block_num(0);
        chain
    }

    fn apply(&self) -> Result<(), KvError> {
        let properties = DynamicPropertiesStore::new(self.properties.clone());
        let number = properties.latest_block_header_number().unwrap() + 1;
        self.undo.changing(|| {
            let mut record = BlockUndoRecord::new();
            for (who, balance) in [(address(1), TOTAL - number), (address(2), number)] {
                let key = who.as_bytes();
                record.push(UndoEntry { store: Id::Accounts, key: key.to_vec(), before: self.accounts.get(key)? });
                self.accounts.put(key, &row(&who, balance))?;
            }
            let head = b"latest_block_header_number".to_vec();
            record.push(UndoEntry { store: Id::DynProps, before: self.properties.get(&head)?, key: head });
            properties.save_latest_block_header_number(number);
            self.undo.put(number, &record).map_err(|e| KvError::Backend(e.to_string()))
        })?;
        properties.save_latest_solidified_block_num((number - self.behind).max(0));
        Ok(())
    }

    /// A node over this chain; `undo` is what it is told of the blocks by.
    fn node(&self, undo: BlockUndoStore) -> RpcState {
        RpcState::new(self.accounts.clone(), mem(), mem(), mem(), self.properties.clone(), 1)
            .with_final_state(undo, vec![(Id::Accounts, self.accounts.clone()), (Id::DynProps, self.properties.clone())])
    }
}

/// The number of the block and both balances, with `between` in the middle.
fn told(state: &RpcState, mut between: impl FnMut()) -> Result<(i64, i64, i64), String> {
    let balance = |at: &RpcState, n| at.accounts.get(&address(n)).unwrap().unwrap().balance;
    at_final_state(state, |at| {
        let first = balance(at, 1);
        between();
        Ok((at.dyn_props.latest_block_header_number().unwrap(), first, balance(at, 2)))
    })
    .map_err(|e| e.message)
}

#[test]
fn a_block_in_the_middle_of_a_read_does_not_mix_two_states() {
    let chain = Chain::new(0);
    (0..5).for_each(|_| chain.apply().unwrap());
    let read = |undo: BlockUndoStore| {
        let mut left = 3;
        told(&chain.node(undo), || {
            if left > 0 {
                left -= 1;
                chain.apply().unwrap();
            }
        })
    };
    // Three times another block came between; the fourth reading had peace.
    assert_eq!(read(chain.undo.clone()), Ok((8, TOTAL - 8, 8)));
    // The same with records that tell nothing of the blocks being written.
    let blind = BlockUndoStore::new(chain.undo.backend().clone());
    let (_, first, second) = read(blind).unwrap();
    assert_ne!(first + second, TOTAL, "without the count the two halves are of two blocks");
    let mut count = 0;
    let busy = told(&chain.node(chain.undo.clone()), || {
        count += 1;
        chain.apply().unwrap();
    });
    assert_eq!((busy, count), (Err("solidified state unavailable: the state kept changing while it was read".into()), 5));
}

/// The final height rises after the block that makes it so has been written, and no change of
/// the state is counted then. A read is of the height it began with, wherever it finds it.
#[test]
fn the_final_height_does_not_rise_in_the_middle_of_a_read() {
    const FINAL: &[u8] = b"LATEST_SOLIDIFIED_BLOCK_NUM";
    let chain = Chain::new(2);
    (0..8).for_each(|_| chain.apply().unwrap());
    let state = chain.node(chain.undo.clone());
    let mut reads = 0;
    let heights = |at: &RpcState| {
        let final_num = at.dyn_props.latest_solidified_block_num().unwrap();
        (final_num, at.dyn_props.latest_block_header_number().unwrap(), at.accounts.get(&address(2)).unwrap().unwrap().balance)
    };
    let answer = at_final_state(&state, |at| {
        reads += 1;
        let before = heights(at);
        DynamicPropertiesStore::new(chain.properties.clone()).save_latest_solidified_block_num(7);
        Ok((before, heights(at)))
    });
    assert_eq!((answer.unwrap(), reads), (((6, 6, 6), (6, 6, 6)), 1));
    assert_eq!(at_final_state(&state, |at| Ok(heights(at))).unwrap(), (7, 7, 7));
    assert_eq!(chain.properties.get(FINAL).unwrap(), Some(7i64.to_be_bytes().to_vec()), "the store itself");
}

/// A node whose blocks are applied under a lock, which a gated read takes too, and how often one
/// has come to it.
fn gated(chain: &Chain) -> (RpcState, Arc<Mutex<()>>, Arc<std::sync::atomic::AtomicUsize>) {
    let (lock, came) = (Arc::new(Mutex::new(())), Arc::<std::sync::atomic::AtomicUsize>::default());
    let (apply, count) = (lock.clone(), came.clone());
    let gate = tron_rpc::state::CommittedReadGate::new(move |read| {
        count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let _apply = apply.lock().unwrap();
        read()
    });
    (chain.node(chain.undo.clone()).with_committed_read_gate(gate), lock, came)
}

/// The next block comes while a long read is under way: it does not wait, and the read is made
/// again.
#[test]
fn a_block_does_not_wait_for_a_read_of_the_final_state() {
    let chain = Chain::new(0);
    (0..5).for_each(|_| chain.apply().unwrap());
    let (state, apply, came) = gated(&chain);
    let mut waited = Vec::new();
    let answer = told(&state, || {
        let free = apply.try_lock();
        waited.push(free.is_err());
        if waited.len() == 1 {
            chain.apply().unwrap();
        }
    });
    assert_eq!((answer, waited), (Ok((6, TOTAL - 6, 6)), vec![false, false]));
    assert_eq!(came.load(std::sync::atomic::Ordering::SeqCst), 0);
}

/// A block comes under every read that lets one: the last read lets none and has the answer.
#[test]
fn a_read_that_is_always_disturbed_holds_the_blocks_at_last() {
    let chain = Chain::new(0);
    (0..5).for_each(|_| chain.apply().unwrap());
    let (state, apply, came) = gated(&chain);
    let mut waited = Vec::new();
    let answer = told(&state, || {
        let free = apply.try_lock();
        waited.push(free.is_err());
        if free.is_ok() {
            chain.apply().unwrap();
        }
    });
    assert_eq!((answer, waited), (Ok((7, TOTAL - 7, 7)), vec![false, false, true]));
    assert_eq!(came.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A block that is written for longer than a free read waits is waited for at the gate.
#[test]
fn a_block_that_is_written_for_long_is_waited_for_at_the_gate() {
    let chain = Chain::new(0);
    chain.apply().unwrap();
    let (state, apply, came) = gated(&chain);
    std::thread::scope(|threads| {
        let held = apply.lock().unwrap();
        let reader = chain
            .undo
            .changing(|| {
                let reader = threads.spawn(|| told(&state, || ()));
                while came.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    std::thread::yield_now();
                }
                chain.apply().map(|()| reader)
            })
            .unwrap();
        drop(held);
        assert_eq!(reader.join().unwrap(), Ok((2, TOTAL - 2, 2)));
    });
}

/// A node stops with its records whole and no change of the state counted. Before a read and
/// after it that is asked, however often a block has disturbed it, and with no gate as well.
/// Whoever has stopped the node may hold the blocks for long: at the gate nobody waits then.
#[test]
fn a_read_of_the_final_state_is_refused_once_the_node_has_stopped() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    let mut wrong = Vec::new();
    for (with_gate, most) in [(true, 3), (false, 5)] {
        // Stopped in the middle of this read; 0: before the first.
        for at in 0..=most {
            let chain = Chain::new(0);
            chain.apply().unwrap();
            let stopped = Arc::new(AtomicBool::new(at == 0));
            let (gated, _, came) = gated(&chain);
            let state = if with_gate { gated } else { chain.node(chain.undo.clone()) };
            let asked = stopped.clone();
            let state = state.with_may_read(move || match asked.load(SeqCst) {
                true => Err(tron_rpc::methods::RpcError::internal("stopped")),
                false => Ok(()),
            });
            let mut reads = 0;
            let answer = told(&state, || {
                reads += 1;
                match reads == at {
                    true => stopped.store(true, SeqCst),
                    false => chain.apply().unwrap(),
                }
            });
            let at_the_gate = usize::from(with_gate && at == most);
            if (&answer, reads, came.load(SeqCst)) != (&Err("stopped".into()), at, at_the_gate) {
                wrong.push((with_gate, at, answer, reads, came.load(SeqCst)));
            }
        }
    }
    // Other reads of committed state are made once.
    for (with_gate, before) in [(true, true), (true, false), (false, true), (false, false)] {
        let chain = Chain::new(0);
        let stopped = Arc::new(AtomicBool::new(before));
        let state = if with_gate { gated(&chain).0 } else { chain.node(chain.undo.clone()) };
        let asked = stopped.clone();
        let state = state.with_may_read(move || match asked.load(SeqCst) {
            true => Err(tron_rpc::methods::RpcError::internal("stopped")),
            false => Ok(()),
        });
        let mut reads = 0;
        let answer = tron_rpc::methods::with_committed_state(&state, || {
            reads += 1;
            stopped.store(true, SeqCst);
            Ok((0, 0, 0))
        });
        let answer = answer.map_err(|e| e.message);
        if (&answer, reads) != (&Err("stopped".into()), usize::from(!before)) {
            wrong.push((with_gate, usize::from(!before), answer, reads, 0));
        }
    }
    assert!(wrong.is_empty(), "gate, stopped in read, answer, reads, at the gate: {wrong:#?}");
}

/// The producer never waits, so a read waits for the block it writes; one that
/// broke off is told at once.
#[test]
fn a_read_waits_for_the_end_of_the_block_being_written() {
    let chain = Chain::new(1);
    chain.apply().unwrap();
    let (state, order) = (chain.node(chain.undo.clone()), Mutex::new(Vec::new()));
    let (half, written) = std::sync::mpsc::channel();
    std::thread::scope(|threads| {
        let reader = chain
            .undo
            .changing(|| {
                let reader = threads.spawn(|| {
                    half.send(()).unwrap();
                    let answer = told(&state, || ());
                    order.lock().unwrap().push("read");
                    answer
                });
                written.recv().unwrap();
                chain.apply().unwrap();
                order.lock().unwrap().push("written");
                Ok::<_, ()>(reader)
            })
            .unwrap();
        assert_eq!(reader.join().unwrap(), Ok((1, TOTAL - 1, 1)));
    });
    assert_eq!(*order.lock().unwrap(), ["written", "read"]);

    chain.undo.changing(|| Err::<(), _>(())).unwrap_err();
    assert!(told(&state, || ()).unwrap_err().contains("written in part"));
}

/// Which state is final is told by the two heights and by the state built itself. A
/// height that is not there, cannot be read or does not fit the other one is an
/// error, never the latest state.
#[test]
fn heights_that_prove_no_final_state_give_no_answer() {
    const HEAD: &[u8] = b"latest_block_header_number";
    const FINAL: &[u8] = b"LATEST_SOLIDIFIED_BLOCK_NUM";
    let chain = || {
        let chain = Chain::new(1);
        (0..8).for_each(|_| chain.apply().unwrap());
        chain
    };
    let ask = |chain: &Chain| {
        let second = |at: &RpcState| Ok(at.accounts.get(&address(2)).unwrap().unwrap().balance);
        at_final_state(&chain.node(chain.undo.clone()), second).map_err(|e| e.message)
    };
    assert_eq!(ask(&chain()), Ok(7));

    let mut wrong = Vec::new();
    for (what, key, value) in [
        ("no head", HEAD, None),
        ("no final block", FINAL, None),
        ("a final block above the head", FINAL, Some(9)),
        ("a final block below zero", FINAL, Some(-1)),
        ("a head below zero", HEAD, Some(-1)),
        ("a head at the end of the numbers", HEAD, Some(i64::MAX)),
        ("numbers whose difference is none", FINAL, Some(i64::MIN)),
        ("a head of seven bytes", HEAD, Some(0)),
    ] {
        let chain = chain();
        match value {
            None => chain.properties.delete(key).unwrap(),
            Some(0) => chain.properties.put(key, &[0; 7]).unwrap(),
            Some(value) => chain.properties.put(key, &i64::to_be_bytes(value)).unwrap(),
        }
        wrong.push((what, ask(&chain)));
    }
    // Both alike below zero: the state built names the same height.
    {
        let chain = chain();
        for key in [HEAD, FINAL] {
            chain.properties.put(key, &i64::to_be_bytes(-1)).unwrap();
        }
        wrong.push(("both heights below zero", ask(&chain)));
    }
    // The heights are those of the chain, and the records are not: the state built
    // is of the head.
    let chain = chain();
    let mut record = chain.undo.get(8).unwrap().unwrap();
    record.entries.retain(|entry| entry.key != HEAD);
    chain.undo.put(8, &record).unwrap();
    wrong.push(("a record that does not lead to the final block", ask(&chain)));

    for (what, told) in &wrong {
        let why = told.as_ref().err().map(String::as_str).unwrap_or("answered");
        assert!(why.starts_with("solidified state unavailable: "), "{what}: {told:?}\nall: {wrong:#?}");
    }
}

/// Clients see the chain up to the block they were told of, and the state may be further:
/// what the blocks above that one changed is taken back too, from the head of the state
/// itself. Where that head is not known, the one clients see does not stand in for it.
#[test]
fn a_state_ahead_of_what_clients_see_is_taken_back_to_their_final_block() {
    let chain = Chain::new(1);
    (0..8).for_each(|_| chain.apply().unwrap());
    let state = chain.node(chain.undo.clone());
    let show = |number: u64| {
        let mut id = [7; 32];
        id[..8].copy_from_slice(&number.to_be_bytes());
        state.filters.show(tron_rpc::LastBlock { id: tron_types::BlockId::from_raw(id), time: 0 });
    };
    for (shown, last) in [(8, 7), (7, 7), (5, 5)] {
        show(shown);
        assert_eq!(state.dyn_props.latest_block_header_number(), Some(shown as i64));
        assert_eq!(told(&state, || ()), Ok((last, TOTAL - last, last)), "shown: {shown}");
    }
    chain.properties.delete(b"latest_block_header_number").unwrap();
    assert_eq!(state.dyn_props.latest_block_header_number(), Some(5));
    let why = told(&state, || ()).unwrap_err();
    assert_eq!(why, "solidified state unavailable: head height unknown");
}

/// Thousands of reads from several threads while blocks are applied without a
/// pause between them.
#[test]
fn no_answer_mixes_two_states_while_blocks_are_applied() {
    [0, 1, 5].into_iter().for_each(read_while_blocks_are_applied);
}

fn read_while_blocks_are_applied(behind: i64) {
    let chain = Chain::new(behind);
    let state = chain.node(chain.undo.clone());
    let (answered, stop) = (std::sync::atomic::AtomicUsize::new(0), std::sync::atomic::AtomicBool::new(false));
    use std::sync::atomic::Ordering::SeqCst;
    std::thread::scope(|threads| {
        for _ in 0..4 {
            threads.spawn(|| {
                let mut last = 0;
                while !stop.load(SeqCst) {
                    // Too many blocks at once is an error, not a wrong answer.
                    if let Ok((number, first, second)) = told(&state, || ()) {
                        assert_eq!((first, second), (TOTAL - number, number));
                        assert!(number >= last, "{number} after {last}");
                        last = number;
                        answered.fetch_add(1, SeqCst);
                    }
                }
            });
        }
        let mut applied = 0;
        while applied < 300 || answered.load(SeqCst) < 5_000 {
            // Not more blocks than coins; after them the readers go on alone.
            if applied < TOTAL {
                chain.apply().unwrap();
                applied += 1;
            } else {
                std::thread::yield_now();
            }
        }
        stop.store(true, SeqCst);
    });
}

/// The virtual machine takes TRC-10 balances from the store the whole process
/// has; a confirmed call takes them from the final state all the same.
#[test]
fn a_confirmed_call_sees_the_token_balance_of_the_final_state() {
    let (accounts, properties, code, contracts, balances) = (mem(), mem(), mem(), mem(), mem());
    tron_chainbase::set_account_asset_backend(balances.clone());
    let undo = BlockUndoStore::new(mem());
    let contract = address(3);
    let dp = DynamicPropertiesStore::new(properties.clone());
    for name in [&b"ALLOW_TVM_TRANSFER_TRC10"[..], b" ALLOW_SAME_TOKEN_NAME", b"ALLOW_ASSET_OPTIMIZATION"] {
        dp.put_long(name, 1);
    }
    let head = b"latest_block_header_number".to_vec();
    dp.save_latest_block_header_number(11);
    let head = UndoEntry { store: Id::DynProps, before: properties.get(&head).unwrap(), key: head };
    dp.save_latest_block_header_number(12);
    dp.save_latest_solidified_block_num(11);
    // tokenBalance(this, 1000001)
    let program = hex::decode("30620f4241d160005260206000f3").unwrap();
    let hash = tron_tvm::database::code_hash(&program).to_vec();
    tron_chainbase::CodeStore::new(code.clone()).put(&hash, &program).unwrap();
    let account = Account {
        address: contract.as_bytes().to_vec(),
        code: program,
        code_hash: hash,
        asset_optimized: true,
        ..Default::default()
    };
    AccountStore::new(accounts.clone()).put(&contract, &account).unwrap();
    tron_chainbase::ContractStore::new(contracts.clone()).put(&contract, &Default::default()).unwrap();
    let rows = AccountAssetStore::new(balances.clone());
    rows.put(&contract, b"1000001", 5).unwrap();
    let (key, before) = balances.scan_all().unwrap().remove(0);
    rows.put(&contract, b"1000001", 7).unwrap();
    let tokens = UndoEntry { store: Id::AccountAsset, key, before: Some(before) };
    let record = BlockUndoRecord { entries: vec![head, tokens] };
    undo.put(12, &record).unwrap();
    let backends = EthCallBackends {
        accounts: accounts.clone(),
        code,
        storage: mem(),
        witnesses: mem(),
        votes: mem(),
        contract_state: mem(),
        dyn_props: properties.clone(),
        delegated_resources: mem(),
        delegation: mem(),
        contracts: contracts.clone(),
        block_index: None,
    };
    let stores = vec![(Id::Accounts, accounts.clone()), (Id::DynProps, properties.clone()), (Id::AccountAsset, balances)];
    let state = RpcState::new(accounts, mem(), mem(), mem(), properties, 1)
        .with_contract_stores(contracts, mem())
        .with_support_constant(true)
        .with_eth_call_backends(backends)
        .with_final_state(undo, stores);
    let call = json!([{"owner_address": hex::encode(address(1).as_bytes()), "contract_address": hex::encode(contract.as_bytes()), "data": ""}]);
    let balance = |answer: Value| answer["constant_result"][0].as_str().unwrap().to_owned();
    let latest = tron_rpc::methods::trigger_constant_contract(&call, &state).unwrap();
    assert_eq!(balance(latest), format!("{:064x}", 7));
    let confirmed = trigger_constant_contract_solidity(&call, &state).unwrap();
    assert_eq!(balance(confirmed), format!("{:064x}", 5));
}
