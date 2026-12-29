//! How many answers are worked on at once, and what is left for the node itself.
//!
//! Each answer is held by a gate of the test while it reads, so nothing here
//! depends on how fast the machine is. The waits have an end only for the case that
//! the test fails.
use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpStream};
use std::sync::{mpsc, Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use axum::http::Request;
use futures_util::FutureExt as _;
use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tron_chainbase::{KvBackend, KvError, MemBackend};
use tron_proto::Message as _;
use tron_rpc::blocking::{limit_answers, run_in_place, run_scan};
use tron_rpc::RpcState;

/// `tokio_max_blocking_threads` here. Half of it is for answers.
const THREADS: usize = 16;
const PATIENCE: Duration = Duration::from_secs(20);

/// The limit is one for the process.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The runtime of a test. At its end, also when it has failed, the gate is opened
/// and no thread is waited for: a failure is told at once.
struct Node {
    runtime: Option<Runtime>,
    gate: Arc<Gate>,
}

impl Node {
    fn start(gate: &Arc<Gate>) -> Self {
        limit_answers(THREADS);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .max_blocking_threads(THREADS)
            .enable_all()
            .build()
            .unwrap();
        Self { runtime: Some(runtime), gate: gate.clone() }
    }
}

impl std::ops::Deref for Node {
    type Target = Runtime;
    fn deref(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.gate.open();
        self.runtime.take().unwrap().shutdown_background();
    }
}

/// Holds every answer that comes to it until it is opened.
#[derive(Default)]
struct Gate {
    seen: Mutex<Seen>,
    changed: Condvar,
}

#[derive(Default)]
struct Seen {
    open: bool,
    /// How many are at work now, were at most, and came at all.
    now: usize,
    most: usize,
    all: usize,
}

impl Gate {
    fn pass(&self) {
        let mut seen = self.seen.lock().unwrap();
        seen.now += 1;
        seen.all += 1;
        seen.most = seen.most.max(seen.now);
        self.changed.notify_all();
        let (mut seen, waited) =
            self.changed.wait_timeout_while(seen, 2 * PATIENCE, |seen| !seen.open).unwrap();
        seen.now -= 1;
        drop(seen);
        assert!(!waited.timed_out(), "the gate was never opened");
    }

    fn wait_until_at_work(&self, answers: usize) {
        let seen = self.seen.lock().unwrap();
        let (seen, waited) =
            self.changed.wait_timeout_while(seen, PATIENCE, |seen| seen.now < answers).unwrap();
        assert!(!waited.timed_out(), "{} of {answers} at work", seen.now);
    }

    fn open(&self) {
        self.seen.lock().unwrap_or_else(PoisonError::into_inner).open = true;
        self.changed.notify_all();
    }

    fn close(&self) {
        self.seen.lock().unwrap().open = false;
    }
}

/// The results of the blocks, all without a log, each read held by the gate.
struct HeldResults(Arc<Gate>);

impl KvBackend for HeldResults {
    fn get(&self, _: &[u8]) -> Result<Option<Vec<u8>>, KvError> {
        self.0.pass();
        Ok(Some(tron_proto::TransactionRet::default().encode_to_vec()))
    }
    fn put(&self, _: &[u8], _: &[u8]) -> Result<(), KvError> {
        Ok(())
    }
    fn delete(&self, _: &[u8]) -> Result<(), KvError> {
        Ok(())
    }
}

/// A node with one block whose gate holds the reads of the last final block and of logs.
fn node(gate: &Arc<Gate>) -> RpcState {
    let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
    let held = gate.clone();
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1)
        .with_transaction_ret(Arc::new(HeldResults(gate.clone())))
        .with_committed_read_gate(tron_rpc::state::CommittedReadGate::new(move |read| {
            held.pass();
            read()
        }));
    let raw = tron_proto::block_header::Raw { number: 1, ..Default::default() };
    let header = tron_proto::BlockHeader { raw_data: Some(raw), ..Default::default() };
    let block = tron_proto::Block { block_header: Some(header), ..Default::default() };
    let id = tron_types::block_id_from_block(&block).unwrap();
    state.blocks.put(&id, &block).unwrap();
    state.block_index.put(&id).unwrap();
    state.dyn_props.save_latest_block_header_number(1);
    state
}

/// Asks the HTTP interface, or with `/` JSON-RPC.
async fn ask(state: RpcState, path: &str, body: Value) -> Value {
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let request = if body.is_null() { Request::get(path) } else { Request::post(path) };
    let request = request
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(if body.is_null() { String::new() } else { body.to_string() }))
        .unwrap();
    let router = match path {
        "/" => tron_rpc::server::router(state),
        _ => tron_rpc::http_rest::router(state),
    };
    let answer = router.oneshot(request).await.unwrap().into_body().collect().await.unwrap();
    serde_json::from_slice(&answer.to_bytes()).unwrap()
}

fn call(method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
}

/// Sends all these requests, each from a task of its own, and comes back when every
/// task has run. The answers are told by the receiver.
fn ask_all(
    rt: &Runtime,
    state: &RpcState,
    requests: Vec<(&'static str, Value)>,
) -> mpsc::Receiver<Value> {
    let (begun, begins) = mpsc::channel();
    let (answered, answers) = mpsc::channel();
    let asked = requests.len();
    for (path, body) in requests {
        let (state, begun, answered) = (state.clone(), begun.clone(), answered.clone());
        rt.spawn(async move {
            begun.send(()).unwrap();
            answered.send(ask(state, path, body).await).unwrap();
        });
    }
    for n in 0..asked {
        begins.recv_timeout(PATIENCE).unwrap_or_else(|_| panic!("{n} of {asked} have a thread"));
    }
    answers
}

/// Looks at an answer more often than one without a limit needs to be ready.
fn assert_waits(rt: &Runtime, state: &RpcState, path: &str, body: Value) {
    rt.block_on(async {
        let mut answer = Box::pin(ask(state.clone(), path, body.clone()));
        for _ in 0..10 {
            assert!((&mut answer).now_or_never().is_none(), "{path} {body} did not wait");
        }
    });
}

#[test]
fn answers_leave_threads_for_the_node() {
    let _alone = alone();
    let gate = Arc::new(Gate::default());
    let state = node(&gate);
    let rt = Node::start(&gate);

    let asked = [
        ("/walletsolidity/getnowblock", json!({})),
        ("/", call("getNowBlockSolidity", json!([]))),
    ];
    let answers = ask_all(&rt, &state, asked.iter().cycle().take(5 * THREADS).cloned().collect());
    gate.wait_until_at_work(THREADS / 2);

    // The node applies a block and a task of its own needs a thread.
    let (done, node_works) = mpsc::channel();
    let applied = done.clone();
    rt.spawn(async move { run_in_place(|| applied.send("a block").unwrap()) });
    rt.spawn_blocking(move || done.send("a task").unwrap());
    for _ in 0..2 {
        node_works.recv_timeout(PATIENCE).expect("the node has no thread for its own work");
    }

    let address = "41".repeat(21);
    for (path, body) in [
        ("/", call("eth_chainId", json!([]))),
        ("/wallet/getnowblock", json!({})),
        ("/wallet/getblock", json!({})),
        ("/wallet/getblockbynum", json!({"num": 1})),
        ("/wallet/getblockbyid", json!({"value": "00".repeat(32)})),
        ("/wallet/getblockbylatestnum", json!({"num": 1})),
        ("/wallet/getblockbylimitnext", json!({"startNum": 0, "endNum": 1})),
        ("/wallet/gettransactionbyid", json!({"value": "00".repeat(32)})),
        ("/wallet/getaccount", json!({"address": address})),
        ("/wallet/getaccountbalance", json!({"account_identifier": {"address": address}})),
        ("/wallet/getreward", json!({"address": address})),
        ("/wallet/getchainparameters", json!({})),
        ("/wallet/createtransaction", json!({"owner_address": address, "to_address": address, "amount": 1})),
        ("/walletsolidity/getblockbynum", json!({"num": 1})),
        ("/walletsolidity/getblock", json!({})),
        ("/monitor/getstatsinfo", json!({})),
        ("/v1/accounts/T/transactions", Value::Null),
        ("/v1/accounts/T/transactions/trc20", Value::Null),
        ("/v1/accounts/T/transactions/trc721", Value::Null),
        ("/v1/accounts/T/transactions/internal", Value::Null),
        ("/v1/contracts/T/events", Value::Null),
        ("/v1/archive/coverage", Value::Null),
        ("/v1/archive/account", json!({})),
        ("/v1/archive/accountresource", json!({})),
        ("/v1/archive/storage", json!({})),
        ("/v1/archive/triggerconstantcontract", json!({})),
        ("/v1/commitment/root", Value::Null),
        ("/v1/commitment/roots", Value::Null),
        ("/v1/commitment/status", Value::Null),
        ("/v1/commitment/proof", json!({})),
        ("/v1/sim/bundle", json!({})),
    ] {
        assert_waits(&rt, &state, path, body);
    }

    gate.open();
    for n in 0..5 * THREADS {
        answers.recv_timeout(PATIENCE).unwrap_or_else(|_| panic!("answer {n} never came"));
    }
    assert_eq!(gate.seen.lock().unwrap().most, THREADS / 2);
}

#[test]
fn four_scans_run_at_a_time() {
    let _alone = alone();
    let gate = Arc::new(Gate::default());
    let state = node(&gate);
    let rt = Node::start(&gate);

    let block = json!({"fromBlock": "0x1", "toBlock": "0x1"});
    // A filter is made only for blocks whose results can be read.
    gate.open();
    let filter = rt.block_on(ask(state.clone(), "/", call("eth_newFilter", json!([block]))));
    gate.close();
    let asked = [
        ("/", call("eth_getLogs", json!([block]))),
        ("/", call("eth_getFilterLogs", json!([filter["result"]]))),
    ];
    let answers = ask_all(&rt, &state, asked.iter().cycle().take(200).cloned().collect());
    gate.wait_until_at_work(4);

    // The changes of a filter that was not asked for long are read from the store.
    for method in ["eth_getLogs", "eth_getFilterLogs", "eth_getFilterChanges"] {
        assert_waits(&rt, &state, "/", call(method, json!(["0x0"])));
    }
    let other = ask(state.clone(), "/", call("eth_chainId", json!([])));
    let other = rt.block_on(async { tokio::time::timeout(PATIENCE, other).await });
    assert_eq!(other.expect("other answers wait for scans")["result"], json!("0x1"));

    gate.open();
    for _ in 0..200 {
        assert_eq!(answers.recv_timeout(PATIENCE).expect("a scan never ended")["result"], json!([]));
    }
    assert_eq!(gate.seen.lock().unwrap().most, 4);
}

/// An answer that panics gives its place back, and that of a scan.
#[test]
fn a_panic_costs_no_place() {
    let _alone = alone();
    let gate = Arc::new(Gate::default());
    let rt = Node::start(&gate);
    for _ in 0..=THREADS {
        let answer = rt.spawn(run_scan::<_, ()>(|| panic!("a test of a panic")));
        assert!(rt.block_on(answer).unwrap_err().is_panic());
    }
    let answer = async { tokio::time::timeout(PATIENCE, run_scan(|| 7)).await };
    assert_eq!(rt.block_on(answer).expect("no place is left"), 7);
}

#[test]
fn a_batch_ends_when_its_client_has_left() {
    let _alone = alone();
    let gate = Arc::new(Gate::default());
    let state = node(&gate);
    let rt = Node::start(&gate);

    let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let address = listener.local_addr().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = rt.spawn(async move {
        let app = tron_rpc::server::router(state);
        let stopped = async { stopped.await.unwrap_or_default() };
        axum::serve(listener, app).with_graceful_shutdown(stopped).await
    });
    let send = |address: SocketAddr, body: Value| {
        let mut client = TcpStream::connect(address).unwrap();
        client.set_read_timeout(Some(PATIENCE)).unwrap();
        let body = body.to_string();
        let head = "POST / HTTP/1.1\r\nHost: node\r\nConnection: close";
        write!(client, "{head}\r\nContent-Length: {}\r\n\r\n{body}", body.len()).unwrap();
        client
    };

    let batch = vec![call("getNowBlockSolidity", json!([])); 5];
    let client = send(address, json!(batch));
    gate.wait_until_at_work(1);
    drop(client);
    // Whoever is answered now came after the other had left.
    let mut answer = String::new();
    send(address, call("eth_chainId", json!([]))).read_to_string(&mut answer).unwrap();
    assert!(answer.contains(r#""result":"0x1""#), "{answer}");

    gate.open();
    stop.send(()).unwrap();
    let ended = rt.block_on(async { tokio::time::timeout(PATIENCE, server).await });
    ended.expect("the server does not end").unwrap().unwrap();
    assert_eq!(gate.seen.lock().unwrap().all, 1);
}
