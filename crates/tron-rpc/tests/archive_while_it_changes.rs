//! Whoever reads an earlier state while the chain goes on is told what was in one state, or
//! that he should ask again. Every reader of the archive is stopped before each of its reads
//! in turn, of the archive and of the stores of now, and something happens there, or the read
//! fails.
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::Request;
use http_body_util::BodyExt;
use prost::Message;
use serde_json::{json, Value};
use tower::ServiceExt;
use tron_chainbase::{
    dynamic_properties_keys::LATEST_BLOCK_HEADER_HASH, BlockUndoStore, DynamicPropertiesStore, KvBackend, KvError,
    MemBackend, UndoStoreId as Id, WriteOp,
};
use tron_crypto::address::Address;
use tron_index::{ArchiveWriter, DeltaRef};
use tron_proto::transaction::{contract::ContractType, Contract, Raw};
use tron_proto::{Account, Block, BlockHeader, Transaction, TriggerSmartContract};
use tron_rpc::{sim, ArchiveApiState, EthCallBackends, RpcState};
use tron_sim::{SimConfig, SimState};

/// What happens is over when it has happened: waiting for it would change nothing.
const WAIT: std::time::Duration = std::time::Duration::ZERO;

type Happens = Box<dyn FnOnce() -> Result<(), KvError> + Send>;

/// Something happens before the read of this number, counted from when it was asked for.
#[derive(Clone, Default)]
struct Moment(Arc<Mutex<Option<(usize, Happens)>>>);

impl Moment {
    fn read(&self) -> Result<(), KvError> {
        let mut next = self.0.lock().unwrap();
        let happens = match next.take() {
            Some((0, happens)) => Some(happens),
            Some((left, happens)) => {
                *next = Some((left - 1, happens));
                None
            }
            None => None,
        };
        drop(next);
        happens.map_or(Ok(()), |happens| happens())
    }
}

#[derive(Default)]
struct Watched {
    rows: MemBackend,
    moment: Moment,
}

impl KvBackend for Watched {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.moment.read()?;
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), KvError> {
        self.rows.delete(key)
    }
    fn write_batch(&self, ops: &[WriteOp]) -> Result<(), KvError> {
        self.rows.write_batch(ops)
    }
    fn scan_from(&self, start: &[u8], limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.moment.read()?;
        self.rows.scan_from(start, limit)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, KvError> {
        self.rows.scan_all()
    }
}

const CALLER: [u8; 21] = [0x41; 21];
const CONTRACT: [u8; 21] = of(3);
const OTHER: [u8; 21] = of(4);

const fn of(byte: u8) -> [u8; 21] {
    let mut address = [byte; 21];
    address[0] = 0x41;
    address
}

/// A block of the chain, or of another branch of it.
fn id_of(height: i64, branch: u8) -> [u8; 32] {
    let mut id = [branch; 32];
    id[..8].copy_from_slice(&height.to_be_bytes());
    id
}

/// Its own balance, that of the other account, and how often it has run.
fn program() -> Vec<u8> {
    let other = hex::encode(&OTHER[1..]);
    hex::decode(format!("303160005273{other}316020526000546001018060005560405260606000f3")).unwrap()
}

/// A chain in which the contract and the other account always have the same balance.
#[derive(Clone)]
struct Chain {
    moment: Moment,
    stores: Vec<(Id, Arc<dyn KvBackend>)>,
    undo: BlockUndoStore,
    archive: Arc<ArchiveWriter>,
}

type Written = Vec<(Id, Vec<u8>, Option<Vec<u8>>, Option<Vec<u8>>)>;

impl Chain {
    /// Both have 100 and the last block is 10, the one before the first of the archive.
    fn new() -> Self {
        let moment = Moment::default();
        let watched = || -> Arc<dyn KvBackend> { Arc::new(Watched { moment: moment.clone(), ..Default::default() }) };
        let stores: Vec<_> = [
            Id::Accounts,
            Id::AccountAsset,
            Id::Code,
            Id::StorageRow,
            Id::Witnesses,
            Id::ContractState,
            Id::DynProps,
            Id::DelegatedResources,
            Id::Delegation,
            Id::Contracts,
            Id::Votes,
            Id::Abi,
            Id::BlockIndex,
        ]
        .map(|id| (id, watched()))
        .into();
        let archive = Arc::new(ArchiveWriter::new(watched(), None, stores.clone()));
        archive.check_or_init().unwrap();
        let chain = Self { moment, stores, undo: BlockUndoStore::new(Arc::new(MemBackend::new())), archive };
        let program = program();
        chain.store(Id::Code).put(&tron_tvm::database::code_hash(&program)[..], &program).unwrap();
        tron_chainbase::ContractStore::new(chain.store(Id::Contracts))
            .put(&Address::from_raw(CONTRACT), &Default::default())
            .unwrap();
        let names = tron_chainbase::BlockIndexStore::new(chain.store(Id::BlockIndex));
        names.put(&tron_types::BlockId::from_raw(id_of(0, b'a'))).unwrap();
        chain.applied(10, b'a', Some(100));
        chain
    }

    fn store(&self, id: Id) -> Arc<dyn KvBackend> {
        self.stores.iter().find(|(known, _)| *known == id).unwrap().1.clone()
    }

    /// The state goes over to this block, or back to it.
    fn applied(&self, height: i64, branch: u8, balance: Option<i64>) -> Written {
        let (accounts, properties) = (self.store(Id::Accounts), self.store(Id::DynProps));
        let id = id_of(height, branch);
        let mut written = vec![(
            Id::DynProps,
            LATEST_BLOCK_HEADER_HASH.to_vec(),
            properties.get(LATEST_BLOCK_HEADER_HASH).unwrap(),
            Some(id.to_vec()),
        )];
        for (address, program) in [(CONTRACT, program()), (OTHER, Vec::new())] {
            let Some(balance) = balance else { break };
            let code_hash = if program.is_empty() { Vec::new() } else { tron_tvm::database::code_hash(&program).to_vec() };
            let account = Account { address: address.to_vec(), code: program, code_hash, balance, ..Default::default() };
            written.push((Id::Accounts, address.to_vec(), accounts.get(&address).unwrap(), Some(account.encode_to_vec())));
        }
        let head = DynamicPropertiesStore::new(properties);
        self.undo
            .changing(|| {
                for (_, key, _, after) in &written[1..] {
                    accounts.put(key, after.as_deref().unwrap())?;
                }
                head.save_latest_block_header_number(height);
                head.save_latest_block_header_hash(&id);
                Ok::<_, KvError>(())
            })
            .unwrap();
        written
    }

    fn tell(&self, height: i64, written: &Written) {
        let deltas: Vec<_> = written
            .iter()
            .map(|(store, key, before, after)| DeltaRef { store: *store, key, before: before.as_deref(), after: after.as_deref() })
            .collect();
        self.archive.on_block_applied(height, Some(&deltas)).unwrap();
    }

    fn block(&self, height: i64, branch: u8, balance: Option<i64>) {
        self.tell(height, &self.applied(height, branch, balance));
    }

    /// Block 12 has two calls of the contract and between them a payment. With it the first call.
    fn rpc(&self) -> (RpcState, String) {
        let call = TriggerSmartContract {
            owner_address: CALLER.to_vec(),
            contract_address: CONTRACT.to_vec(),
            ..Default::default()
        };
        let transaction = |kind: ContractType, timestamp| {
            let value = if kind == ContractType::TriggerSmartContract { call.encode_to_vec() } else { Vec::new() };
            let parameter = Some(prost_types::Any { value, ..Default::default() });
            let contract = Contract { r#type: kind as i32, parameter, ..Default::default() };
            let raw = Raw { contract: vec![contract], timestamp, ..Default::default() };
            Transaction { raw_data: Some(raw), ..Default::default() }
        };
        let kinds = [ContractType::TriggerSmartContract, ContractType::TransferContract, ContractType::TriggerSmartContract];
        let transactions: Vec<_> = kinds.into_iter().zip(1..).map(|(kind, time)| transaction(kind, time)).collect();
        let tx_ids: Vec<_> = transactions.iter().map(|transaction| tron_types::tx_id(transaction).unwrap()).collect();
        let block = |number, transactions| {
            let parent_hash = id_of(number - 1, b'a').to_vec();
            let header = tron_proto::block_header::Raw { number, parent_hash, ..Default::default() };
            Block { transactions, block_header: Some(BlockHeader { raw_data: Some(header), ..Default::default() }) }
        };
        let backends = EthCallBackends {
            accounts: self.store(Id::Accounts),
            code: self.store(Id::Code),
            storage: self.store(Id::StorageRow),
            witnesses: self.store(Id::Witnesses),
            votes: self.store(Id::Votes),
            contract_state: self.store(Id::ContractState),
            dyn_props: self.store(Id::DynProps),
            delegated_resources: self.store(Id::DelegatedResources),
            delegation: self.store(Id::Delegation),
            contracts: self.store(Id::Contracts),
            block_index: Some(self.store(Id::BlockIndex)),
        };
        let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
        let state = RpcState::new(self.store(Id::Accounts), mem(), mem(), mem(), self.store(Id::DynProps), 1)
            .with_contract_stores(self.store(Id::Contracts), mem())
            .with_support_constant(true)
            .with_eth_call_backends(backends)
            .with_archive(ArchiveApiState::new(self.archive.reader().with_wait(WAIT), self.stores.clone()))
            .with_final_state(self.undo.clone(), self.stores.clone())
            .with_sim(Arc::new(SimState::new(SimConfig { enabled: true, ..Default::default() })));
        for (number, transactions) in [(10, Vec::new()), (11, Vec::new()), (12, transactions)] {
            let id = tron_types::BlockId::from_raw(id_of(number, b'a'));
            state.blocks.put(&id, &block(number, transactions)).unwrap();
            state.block_index.put(&id).unwrap();
        }
        state.block_index.put(&tron_types::BlockId::from_raw(id_of(0, b'a'))).unwrap();
        tx_ids.iter().for_each(|id| state.transactions.put_block_ref(id, 12).unwrap());
        (state, format!("0x{}", hex::encode(tx_ids[0])))
    }
}

/// What happens beside the reader.
#[derive(Clone, Copy, Debug)]
enum Beside {
    /// The state is a block further, and the archive is never told.
    StateOnly,
    /// The next block.
    Block,
    /// The blocks below the last one are let go.
    LetGo,
    /// The archive begins anew and is open again.
    Anew,
    /// Another branch, with another balance after the asked block.
    Branch,
    /// The same above the asked block.
    BranchAbove,
}

impl Beside {
    /// The asked block, and the balances that were in a state after it.
    fn asked(self) -> (i64, &'static [i64]) {
        match self {
            Beside::Branch => (12, &[200, 500]),
            _ => (11, &[100]),
        }
    }

    fn chain(self) -> Chain {
        let chain = Chain::new();
        chain.block(11, b'a', None);
        // Where the next block comes nobody has written the balances since the archive began.
        let written = !matches!(self, Beside::StateOnly | Beside::Block);
        chain.block(12, b'a', written.then_some(200));
        chain
    }

    fn happens(self, chain: Chain) -> Happens {
        Box::new(move || Ok(match self {
            Beside::StateOnly => drop(chain.applied(13, b'a', Some(300))),
            Beside::Block => chain.block(13, b'a', Some(300)),
            Beside::LetGo => assert!(!chain.archive.prune_below(12).unwrap().noop),
            Beside::Anew => {
                chain.applied(13, b'a', None);
                chain.archive.on_block_applied(13, None).unwrap();
                chain.block(14, b'a', None);
                assert_eq!(chain.archive.reader().coverage().unwrap(), Some((13, 14)));
            }
            Beside::Branch | Beside::BranchAbove => {
                chain.applied(11, b'a', Some(100));
                chain.archive.on_blocks_taken_back(11).unwrap();
                chain.block(12, b'b', Some(500));
                chain.block(13, b'b', None);
                assert_eq!(chain.archive.reader().coverage().unwrap(), Some((10, 13)));
            }
        }))
    }
}

const ALL: [Beside; 6] =
    [Beside::StateOnly, Beside::Block, Beside::LetGo, Beside::Anew, Beside::BranchAbove, Beside::Branch];

/// Asks with something happening before each read in turn. `ask` gets ready, and gives what
/// then asks: for the words the contract answers, or why there are none.
fn at_every_read<A: FnOnce() -> Result<String, String>>(cases: &[Beside], ask: impl Fn(&Chain, i64) -> A) {
    let mut wrong = Vec::new();
    for case in cases {
        let (block, balances) = case.asked();
        let (mut told, mut refused) = (0, 0);
        for moment in 0.. {
            let chain = case.chain();
            let ask = ask(&chain, block);
            *chain.moment.0.lock().unwrap() = Some((moment, case.happens(chain.clone())));
            let answer = ask();
            // It has read less than that.
            let done = chain.moment.0.lock().unwrap().take().is_some();
            let right = |answer: &String| {
                balances.iter().any(|balance| *answer == format!("{balance:064x}{balance:064x}{:064x}", 1))
            };
            match &answer {
                Ok(answer) if right(answer) => told += 1,
                Ok(answer) => wrong.push(format!("{case:?} before read {moment}: {answer}")),
                Err(why) if why.contains("ask again") || why.contains("coverage") => refused += 1,
                Err(why) => wrong.push(format!("{case:?} before read {moment}: refused with {why}")),
            }
            if done {
                assert!(right(answer.as_ref().unwrap()), "{case:?}: nothing has happened");
                break;
            }
        }
        // One who is overtaken by a block or a branch is not sent away: he is told a moment later.
        if matches!(case, Beside::Block | Beside::Branch | Beside::BranchAbove) {
            assert_eq!(refused, 0, "{case:?}");
        }
        // Nobody else is told what he cannot be told: there the last read is of what has changed.
        assert!(told > 0, "{case:?}: {told} answers");
    }
    assert!(wrong.is_empty(), "{} wrong: {:#?}", wrong.len(), &wrong[..wrong.len().min(2)]);
}

fn broken() -> KvError {
    KvError::Backend("a broken disk".into())
}

/// Asks with one of the reads failing, each in turn: that is no answer, and nothing that is told
/// of the archive where it is not.
fn at_every_failure<A: FnOnce() -> Result<String, String>>(ask: impl Fn(&Chain, i64) -> A) {
    let mut wrong = Vec::new();
    // With the balances in the archive, and in the state of now.
    for case in [Beside::LetGo, Beside::Block] {
        for read in 0.. {
            let chain = case.chain();
            let ask = ask(&chain, 11);
            *chain.moment.0.lock().unwrap() = Some((read, Box::new(|| Err(broken()))));
            let answer = ask();
            if chain.moment.0.lock().unwrap().take().is_some() {
                assert_eq!(answer.unwrap(), format!("{:064x}{:064x}{:064x}", 100, 100, 1));
                assert!(read > 3, "{read}");
                break;
            }
            if !answer.as_ref().is_err_and(|why| !why.contains("ask again") && !why.contains("coverage")) {
                wrong.push(format!("{case:?}, read {read} failed: {answer:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {:#?}", wrong.len(), &wrong[..wrong.len().min(3)]);
}

fn post(state: &RpcState, path: &str, body: Value) -> Value {
    let request = Request::post(path).header("content-type", "application/json").body(Body::from(body.to_string())).unwrap();
    let runtime = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    runtime.block_on(async {
        let answer = tron_rpc::http_rest::router(state.clone()).oneshot(request).await.unwrap();
        serde_json::from_slice(&answer.into_body().collect().await.unwrap().to_bytes()).unwrap()
    })
}

fn calls() -> Value {
    let address = |raw: [u8; 21]| tron_crypto::base58check::encode_address(&Address::from_raw(raw));
    json!([{"ownerAddress": address(CALLER), "contractAddress": address(CONTRACT)}])
}

fn simulated(answer: Result<Value, tron_rpc::methods::RpcError>) -> Result<String, String> {
    let answer = answer.map_err(|e| e.message)?;
    let call = &answer["blocks"][0]["calls"][0];
    Ok(call["returnData"].as_str().unwrap_or_default().trim_start_matches("0x").into())
}

#[test]
fn a_call_of_a_contract() {
    let ask = |chain: &Chain, block: i64| {
        let (state, _) = chain.rpc();
        move || {
            let body = json!({
                "owner_address": hex::encode(CALLER), "contract_address": hex::encode(CONTRACT), "data": "", "block": block,
            });
            let answer = post(&state, "/v1/archive/triggerconstantcontract", body);
            match answer["error"].as_str() {
                Some(why) => Err(why.into()),
                None => Ok(answer["data"]["constant_result"][0].as_str().unwrap_or("nothing").into()),
            }
        }
    };
    at_every_read(&ALL, ask);
    at_every_failure(ask);
}

#[test]
fn an_account() {
    let ask = |chain: &Chain, block: i64| {
        let (state, _) = chain.rpc();
        move || {
            let answer = post(&state, "/v1/archive/account", json!({"address": hex::encode(OTHER), "block": block}));
            match answer["error"].as_str() {
                Some(why) => Err(why.into()),
                None => {
                    let balance = answer["data"]["balance"].as_i64().unwrap_or(-1);
                    Ok(format!("{balance:064x}{balance:064x}{:064x}", 1))
                }
            }
        }
    };
    at_every_read(&ALL, ask);
    at_every_failure(ask);
}

#[test]
fn a_simulation() {
    let ask = |chain: &Chain, block: i64| {
        let (state, _) = chain.rpc();
        move || simulated(sim::tron_simulate_bundle(&json!([{"base": {"block": block}, "calls": calls()}]), &state))
    };
    at_every_read(&ALL, ask);
    at_every_failure(ask);
}

#[test]
fn a_geth_simulation() {
    let ask = |chain: &Chain, block: i64| {
        let (state, _) = chain.rpc();
        move || {
            let evm = |raw: [u8; 21]| format!("0x{}", hex::encode(&raw[1..]));
            let call = json!({"from": evm(CALLER), "to": evm(CONTRACT)});
            let call = json!([{"blockStateCalls": [{"calls": [call]}]}, format!("0x{block:x}")]);
            let answer = sim::eth_simulate_v1_via_engine(&call, &state).map_err(|e| e.message)?;
            let told = answer[0]["calls"][0]["returnData"].as_str().unwrap_or_default();
            Ok(told.trim_start_matches("0x").into())
        }
    };
    at_every_read(&ALL, ask);
    at_every_failure(ask);
}

#[test]
fn a_new_fork() {
    let ask = |chain: &Chain, block: i64| {
        let (state, _) = chain.rpc();
        let moment = chain.moment.clone();
        move || {
            let new = || {
                let fork = json!([{"base": {"block": block}, "overrides": {"accounts": {}}}]);
                Ok::<_, String>(sim::tron_fork_create(&fork, &state).map_err(|e| e.message)?["forkId"].clone())
            };
            let call = |fork: Value| simulated(sim::tron_fork_call(&json!([fork, {"calls": calls()}]), &state));
            let fork = new()?;
            let is_new = moment.0.lock().unwrap().is_some();
            match call(fork) {
                // It was made before the block was replaced, not while.
                Err(why) if is_new && why.contains("replaced") => call(new()?),
                answer => answer,
            }
        }
    };
    at_every_read(&ALL, ask);
    at_every_failure(ask);
}

/// What a call has written stays in the fork once, however often it was run.
#[test]
fn a_call_in_a_fork() {
    // The block it was made upon is no more after a branch, and it does not go over to another.
    at_every_read(&ALL[..5], |chain, block| {
        let (state, _) = chain.rpc();
        let fork = sim::tron_fork_create(&json!([{"base": {"block": block}}]), &state).unwrap()["forkId"].clone();
        let overtaken = chain.clone();
        move || {
            let call = || simulated(sim::tron_fork_call(&json!([fork, {"calls": calls()}]), &state));
            let first = call();
            if let (Ok(first), Ok(second)) = (&first, call()) {
                assert_eq!(second, format!("{}{:064x}", &first[..128], 2));
                let changed = sim::tron_fork_state_diff(&json!([fork]), &state);
                if overtaken.archive.reader().coverage().unwrap().unwrap().0 <= 11 {
                    let changed = changed.map_err(|e| e.message);
                    assert!(changed.as_ref().is_ok_and(|d| d.to_string().contains(&format!("{:064x}", 2))) || changed.is_err_and(|e| e.contains("ask again")));
                }
            }
            first
        }
    });
}

#[test]
fn a_fork_of_a_block_that_is_replaced_is_no_more() {
    let chain = Beside::Branch.chain();
    let (state, _) = chain.rpc();
    let fork = sim::tron_fork_create(&json!([{"base": {"block": 12}}]), &state).unwrap()["forkId"].clone();
    Beside::Branch.happens(chain.clone())().unwrap();
    let refused = sim::tron_fork_call(&json!([fork, {"calls": calls()}]), &state).unwrap_err().message;
    assert!(refused.contains("block 12") && refused.contains("replaced"), "{refused}");
    // One of a block that both branches have goes on.
    let chain = Beside::Branch.chain();
    let (state, _) = chain.rpc();
    let fork = sim::tron_fork_create(&json!([{"base": {"block": 11}}]), &state).unwrap()["forkId"].clone();
    Beside::Branch.happens(chain.clone())().unwrap();
    let told = simulated(sim::tron_fork_call(&json!([fork, {"calls": calls()}]), &state)).unwrap();
    assert_eq!(told, format!("{:064x}{:064x}{:064x}", 100, 100, 1));
}

/// The transaction of block 12 on the state after block 11, or on that of now, which says so.
#[test]
fn a_trace() {
    let ask = |chain: &Chain, _: i64| {
        let (state, tx_id) = chain.rpc();
        move || {
            let trace = tron_rpc::methods::debug_trace_transaction(&json!([tx_id]), &state).map_err(|e| e.message)?;
            match trace["tracedAtHeight"].as_i64() {
                Some(11) => Ok(trace["returnValue"].as_str().unwrap_or_default().trim_start_matches("0x").into()),
                None => Err("out of coverage, by the state of now".into()),
                other => Ok(format!("at {other:?}")),
            }
        }
    };
    at_every_read(&ALL[..5], ask);
    at_every_failure(ask);
}

type Method = fn(&Value, &RpcState) -> Result<Value, tron_rpc::methods::RpcError>;

/// What each contract call of a block has given back, and on the state after which block.
fn calls_in(method: Method, block: &str, state: &RpcState) -> Result<Vec<(String, Option<i64>)>, String> {
    let traces = method(&json!([block, {"tracer": "callTracer"}]), state).map_err(|e| e.message)?;
    let call = |trace: &Value, output: &Value| {
        let output = output.as_str().unwrap_or_default().trim_start_matches("0x").to_owned();
        assert!(trace.get("tracedAtHeight").is_some(), "{trace}");
        (output, trace["tracedAtHeight"].as_i64())
    };
    // Of the flat ones the frame of the transaction itself.
    let whole = |trace: &&Value| trace.get("traceAddress").is_none_or(|at| *at == json!([]));
    Ok(traces.as_array().unwrap().iter().filter(whole).filter_map(|trace| match &trace["result"] {
        // The payment.
        Value::String(why) => {
            assert!(why.contains("non-VM"), "{why}");
            None
        }
        told if trace.get("txHash").is_some() => Some(call(told, &told["output"])),
        told => Some(call(trace, &told["output"])),
    }).collect())
}

const OF_A_BLOCK: [Method; 3] =
    [tron_rpc::methods::debug_trace_block_by_number, tron_rpc::methods::debug_trace_block_by_hash, tron_rpc::methods::trace_block];

/// Both calls of the block on one state: that after block 11, or that of now, which says so.
fn a_block_traced_by(method: Method, block: String) {
    let ask = |chain: &Chain, _: i64| {
        let (state, _) = chain.rpc();
        let block = block.clone();
        move || {
            let calls = match calls_in(method, &block, &state) {
                // Nobody has asked for a height.
                Err(why) if why.contains("outside") => return Ok(why),
                calls => calls?,
            };
            match &calls[..] {
                [first, second] if first == second && first.1 == Some(11) => Ok(first.0.clone()),
                [first, second] if first == second && first.1.is_none() => Err("out of coverage, by the state of now".into()),
                _ => Ok(format!("{calls:?}")),
            }
        }
    };
    at_every_read(&ALL[..5], ask);
    at_every_failure(ask);
}

#[test]
fn the_traces_of_a_block_by_number() {
    a_block_traced_by(OF_A_BLOCK[0], "0xc".into());
}

#[test]
fn the_traces_of_a_block_by_hash() {
    a_block_traced_by(OF_A_BLOCK[1], format!("0x{}", hex::encode(id_of(12, b'a'))));
}

#[test]
fn the_flat_traces_of_a_block() {
    a_block_traced_by(OF_A_BLOCK[2], "0xc".into());
}

/// The state of now is chosen before anything is run, and not for what has begun on the earlier
/// one: the first read tells where the archive begins, and by it that is chosen.
#[test]
fn a_block_that_was_begun_on_an_earlier_state_is_not_told_of_now() {
    for case in [Beside::LetGo, Beside::Anew] {
        for method in OF_A_BLOCK {
            let mut refused = 0;
            for moment in 0.. {
                let chain = case.chain();
                let (state, _) = chain.rpc();
                *chain.moment.0.lock().unwrap() = Some((moment, case.happens(chain.clone())));
                let hash = format!("0x{}", hex::encode(id_of(12, b'a')));
                let calls = calls_in(method, &hash, &state);
                if chain.moment.0.lock().unwrap().take().is_some() {
                    break;
                }
                match calls {
                    Ok(calls) => assert!(calls.iter().all(|call| call.1.is_none() == (moment == 0)), "{case:?} before read {moment}: {calls:?}"),
                    Err(why) => {
                        assert!(moment > 0 && why.contains("ask again"), "{case:?} before read {moment}: {why}");
                        refused += 1;
                    }
                }
            }
            assert!(refused > 0, "{case:?}");
        }
    }
}

/// What is no call of a contract is named where each transaction has its place, and left out of
/// the list of calls.
#[test]
fn the_traces_of_a_block_name_what_is_no_call() {
    let (state, _) = Beside::LetGo.chain().rpc();
    let traces = tron_rpc::methods::debug_trace_block_by_number(&json!(["0xc"]), &state).unwrap();
    assert_eq!(traces.as_array().unwrap().len(), 3);
    assert!(traces[1]["result"].as_str().unwrap().contains("non-VM"), "{traces}");
    let frames = tron_rpc::methods::trace_block(&json!(["0xc"]), &state).unwrap();
    let mut of: Vec<_> = frames.as_array().unwrap().iter().map(|frame| &frame["transactionHash"]).collect();
    of.dedup();
    assert_eq!(of, [&traces[0]["txHash"], &traces[2]["txHash"]]);
}

/// A stored transaction of which nobody can tell what it called is no payment: the list of calls
/// is not given without it.
#[test]
fn a_call_that_cannot_be_read_is_not_left_out() {
    fn contract(of: &mut Transaction) -> &mut Contract {
        &mut of.raw_data.as_mut().unwrap().contract[0]
    }
    fn put(of: &mut Transaction, call: TriggerSmartContract) {
        contract(of).parameter.as_mut().unwrap().value = call.encode_to_vec();
    }
    let short = CONTRACT[1..].to_vec();
    let spoil: [(&str, Box<dyn Fn(&mut Transaction)>); 7] = [
        ("no raw_data", Box::new(|of| of.raw_data = None)),
        ("no contracts", Box::new(|of| of.raw_data.as_mut().unwrap().contract.clear())),
        ("unknown contract type 999", Box::new(|of| contract(of).r#type = 999)),
        ("no parameter", Box::new(|of| contract(of).parameter = None)),
        ("decode TriggerSmartContract", Box::new(|of| contract(of).parameter.as_mut().unwrap().value = vec![0x0a, 5, 1])),
        ("address", Box::new(|of| put(of, TriggerSmartContract { owner_address: CALLER.to_vec(), ..Default::default() }))),
        ("address", Box::new(move |of| {
            put(of, TriggerSmartContract { owner_address: short.clone(), contract_address: CONTRACT.to_vec(), ..Default::default() })
        })),
    ];
    let mut wrong = Vec::new();
    for (why, spoil) in spoil {
        let (state, _) = Beside::LetGo.chain().rpc();
        let id = tron_types::BlockId::from_raw(id_of(12, b'a'));
        let mut block = state.blocks.get(&id).unwrap();
        spoil(&mut block.transactions[2]);
        state.blocks.put(&id, &block).unwrap();
        // Named in its place, and the others as ever.
        let debug = tron_rpc::methods::debug_trace_block_by_number(&json!(["0xc"]), &state).unwrap();
        assert!(debug[0]["result"].is_object() && debug[1]["result"].as_str().unwrap().contains("non-VM"), "{debug}");
        let tx_id = debug[2]["txHash"].as_str().unwrap();
        let mut told = vec![("in its place", debug[2]["result"].as_str().unwrap_or("a trace").to_owned())];
        state.transactions.put_block_ref(&hex::decode(&tx_id[2..]).unwrap().try_into().unwrap(), 12).unwrap();
        for (name, method, asked) in [
            ("alone", tron_rpc::methods::debug_trace_transaction as Method, tx_id),
            ("alone and flat", tron_rpc::methods::trace_transaction, tx_id),
            ("the flat traces of the block", tron_rpc::methods::trace_block, "0xc"),
        ] {
            told.push((name, method(&json!([asked]), &state).map_or_else(|e| e.message, |frames| format!("{} frames", frames.as_array().map_or(1, Vec::len)))));
        }
        assert!(told[3].1.contains("frames") || told[3].1.contains(tx_id), "{told:?}");
        if why == "no raw_data" {
            // The id is the hash of what is missing, so nothing finds it by one.
            told.retain(|(name, _)| !name.starts_with("alone"));
        }
        wrong.extend(told.into_iter().filter(|(_, told)| !told.contains(why)).map(|(name, told)| format!("{why}, {name}: {told}")));
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// What is known to have no trace is left out whatever else is wrong with it.
#[test]
fn a_payment_without_a_parameter_is_left_out() {
    let (state, _) = Beside::LetGo.chain().rpc();
    let ask = || tron_rpc::methods::trace_block(&json!(["0xc"]), &state);
    let whole = ask().unwrap();
    let id = tron_types::BlockId::from_raw(id_of(12, b'a'));
    let mut block = state.blocks.get(&id).unwrap();
    block.transactions[1].raw_data.as_mut().unwrap().contract[0].parameter = None;
    state.blocks.put(&id, &block).unwrap();
    assert_eq!(ask().unwrap(), whole);
}

/// The archive went over to another branch and the block is still found, or the other way round.
#[test]
fn a_block_is_not_traced_on_the_state_of_another_branch() {
    let chain = Beside::Branch.chain();
    let (state, tx_id) = chain.rpc();
    chain.applied(10, b'a', Some(100));
    chain.archive.on_blocks_taken_back(10).unwrap();
    chain.block(11, b'b', Some(500));
    chain.block(12, b'b', None);
    assert_eq!(chain.archive.reader().coverage().unwrap(), Some((10, 12)));
    let one = tron_rpc::methods::debug_trace_transaction(&json!([tx_id]), &state);
    assert!(one.as_ref().is_err_and(|e| e.message.contains("ask again")), "{one:?}");
    let hash = format!("0x{}", hex::encode(id_of(12, b'a')));
    for method in OF_A_BLOCK {
        let answer = calls_in(method, &hash, &state);
        assert!(answer.as_ref().is_err_and(|why| why.contains("ask again")), "{answer:?}");
    }
    state.block_index.put(&tron_types::BlockId::from_raw(id_of(12, b'b'))).unwrap();
    for method in OF_A_BLOCK {
        let answer = calls_in(method, &hash, &state);
        assert!(answer.as_ref().is_err_and(|why| why.contains("not in the chain")), "{answer:?}");
    }
}

/// The same of the stores of now, where the answer has a place for what is not there.
#[test]
fn a_read_that_fails_is_no_absence() {
    let address = hex::encode(CONTRACT);
    for (path, body) in [
        ("/wallet/getaccountbalance", json!({"account_identifier": {"address": address}, "address": address})),
        ("/wallet/getcontract", json!({"value": address})),
        ("/wallet/getcontractinfo", json!({"value": address})),
        ("/wallet/getdelegatedresourceaccountindex", json!({"value": address})),
    ] {
        for read in 0.. {
            let moment = Moment::default();
            let watched = || -> Arc<dyn KvBackend> { Arc::new(Watched { moment: moment.clone(), ..Default::default() }) };
            let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
            let (accounts, contracts, abis, code) = (watched(), watched(), watched(), watched());
            let of = Address::from_raw(CONTRACT);
            tron_chainbase::AccountStore::new(accounts.clone()).put(&of, &Account { balance: 7, ..Default::default() }).unwrap();
            tron_chainbase::ContractStore::new(contracts.clone()).put(&of, &Default::default()).unwrap();
            tron_chainbase::AbiStore::new(abis.clone()).put(&of, &Default::default()).unwrap();
            code.put(&CONTRACT, &[1]).unwrap();
            let mut state = RpcState::new(accounts, mem(), mem(), mem(), mem(), 1)
                .with_contract_stores(contracts, abis)
                .with_delegated_resource_account_index(watched());
            state.code = Some(Arc::new(tron_chainbase::CodeStore::new(code)));
            *moment.0.lock().unwrap() = Some((read, Box::new(|| Err(broken()))));
            let answer = post(&state, path, body.clone());
            let done = moment.0.lock().unwrap().take().is_some();
            assert_eq!(answer.get("Error").is_none(), done, "{path}, read {read}: {answer}");
            if done {
                assert!(read > 0, "{path}: {answer}");
                break;
            }
        }
    }
}

/// Where the slots of a contract lie is told by its row. Without it a fork of the last block, which
/// no reading of the archive guards, would have them changed in another place.
#[test]
fn a_fork_with_other_slots_needs_the_row_of_the_contract() {
    let mut chain = Beside::LetGo.chain();
    let moment = Moment::default();
    let rows = Arc::new(Watched { moment: moment.clone(), ..Default::default() });
    tron_chainbase::ContractStore::new(rows.clone()).put(&Address::from_raw(CONTRACT), &Default::default()).unwrap();
    chain.stores.iter_mut().find(|(id, _)| *id == Id::Contracts).unwrap().1 = rows;
    let (state, _) = chain.rpc();
    let word = |n: u8| format!("0x{n:064x}");
    let accounts = json!({format!("0x{}", hex::encode(&CONTRACT[1..])): {"stateDiff": {word(1): word(2)}}});
    let fork = || sim::tron_fork_create(&json!([{"base": "latest", "overrides": {"accounts": accounts}}]), &state).map_err(|e| e.message);
    assert!(fork().is_ok());
    *moment.0.lock().unwrap() = Some((0, Box::new(|| Err(broken()))));
    let refused = fork();
    assert!(moment.0.lock().unwrap().is_none());
    assert!(refused.as_ref().is_err_and(|why| why.contains("a broken disk")), "{refused:?}");
    assert!(fork().is_ok());
}

#[test]
fn a_balance() {
    at_every_failure(|chain, block| {
        let (state, _) = chain.rpc();
        move || {
            let told = tron_rpc::methods::balance_at(&Address::from_raw(OTHER), block, &id_of(block, b'a'), &state);
            told.map(|told| format!("{0:064x}{0:064x}{1:064x}", told.balance, 1)).map_err(|e| e.message)
        }
    });
}

/// Neither whoever has the same ticket nor the reader itself takes away what the reading rests on.
#[test]
fn a_ticket_that_is_read_is_refused() {
    for replaced in [false, true] {
        let chain = Beside::Branch.chain();
        let ticket = chain.archive.reader().with_wait(WAIT).ticket(12, None);
        let rows = ticket.over(Id::Accounts, chain.store(Id::Accounts));
        let balance = || rows.get(&OTHER).unwrap().map(|row| Account::decode(&row[..]).unwrap().balance);
        let other = ticket.clone();
        let answer = ticket.once(|| {
            let first = balance();
            if replaced {
                Beside::Branch.happens(chain.clone())().unwrap();
            }
            let beside = std::thread::scope(|threads| threads.spawn(|| other.once(|| ())).join().unwrap());
            for again in [beside, other.once(|| ()), ticket.read(|| ())] {
                assert!(again.as_ref().is_err_and(|e| e.to_string().contains("being read")), "{again:?}");
            }
            (first, balance())
        });
        match answer {
            Ok(told) if !replaced => assert_eq!(told, (Some(200), Some(200))),
            Err(why) if replaced => assert!(why.to_string().contains("ask again"), "{why}"),
            answer => panic!("{answer:?}"),
        }
        // It is free again, also after a panic.
        let now = Some(if replaced { 500 } else { 200 });
        assert_eq!(ticket.once(balance).unwrap(), now);
        let panics = || ticket.once(|| panic!("in the middle"));
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(panics)).is_err());
        assert_eq!(other.read(balance).unwrap(), now);
    }
}

/// A call that was refused has written nothing, wherever it was, and the fork is as it was.
#[test]
fn a_refused_call_leaves_nothing_in_the_fork() {
    a_call_that_is_refused(false);
}

#[test]
fn a_failed_call_leaves_nothing_in_the_fork() {
    a_call_that_is_refused(true);
}

fn a_call_that_is_refused(fails: bool) {
    let mut refused = 0;
    for moment in 0.. {
        let chain = Beside::StateOnly.chain();
        let (state, _) = chain.rpc();
        let fork = sim::tron_fork_create(&json!([{"base": {"block": 11}}]), &state).unwrap()["forkId"].clone();
        let call = || simulated(sim::tron_fork_call(&json!([fork, {"calls": calls()}]), &state));
        let told = |times: i64| format!("{:064x}{:064x}{times:064x}", 100, 100);
        assert_eq!(call().unwrap(), told(1));
        let (archive_is_told, written) = (chain.clone(), Arc::new(Mutex::new(None)));
        let (ahead, keeps) = (chain.clone(), written.clone());
        let happens = move || {
            if fails {
                return Err(broken());
            }
            *keeps.lock().unwrap() = Some(ahead.applied(13, b'a', None));
            Ok(())
        };
        *chain.moment.0.lock().unwrap() = Some((moment, Box::new(happens)));
        let answer = call();
        if chain.moment.0.lock().unwrap().take().is_some() {
            break;
        }
        if let Some(written) = written.lock().unwrap().take() {
            archive_is_told.tell(13, &written);
        }
        let done = match answer {
            Ok(answer) => {
                assert!(!fails, "read {moment} failed: {answer}");
                assert_eq!(answer, told(2), "before read {moment}");
                2
            }
            Err(why) => {
                assert_eq!(why.contains("ask again"), !fails, "{why}");
                refused += 1;
                1
            }
        };
        assert_eq!(call().unwrap(), told(done + 1), "before read {moment}");
    }
    assert!(refused > 10, "{refused}");
}

/// The traces of a block do not each wait for an archive that is closed, nor for a state that
/// does not come to rest.
#[test]
fn the_traces_of_a_block_wait_once_at_most() {
    let long = std::time::Duration::from_secs(10);
    let chain = Beside::StateOnly.chain();
    let (state, _) = chain.rpc();
    let patient = state.clone().with_archive(ArchiveApiState::new(chain.archive.reader().with_wait(long), chain.stores.clone()));
    let traced = |state: &RpcState| tron_rpc::methods::debug_trace_block_by_number(&json!(["0xc"]), state);
    assert_eq!(traced(&patient).unwrap()[0]["result"]["tracedAtHeight"], 11);
    chain.applied(13, b'a', Some(300));
    assert!(traced(&state).unwrap_err().message.contains("ask again"));
    let frames = tron_rpc::methods::trace_block(&json!(["0xc"]), &state);
    assert!(frames.unwrap_err().message.contains("ask again"));
    // Closed for good.
    chain.archive.align_with_chain().unwrap();
    let began = std::time::Instant::now();
    for method in OF_A_BLOCK {
        let calls = calls_in(method, &format!("0x{}", hex::encode(id_of(12, b'a'))), &patient).unwrap();
        assert!(calls.len() == 2 && calls.iter().all(|call| call.0.starts_with(&format!("{:064x}", 300)) && call.1.is_none()), "{calls:?}");
    }
    assert!(began.elapsed() < long);
}
