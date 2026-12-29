//! The JSON-RPC interface answers as java-tron's does: what a program written
//! for java-tron sends, and what it gets back.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;
use tron_chainbase::{CodeStore, ContractStore, KvBackend, MemBackend};
use tron_crypto::address::Address;
use tron_crypto::hash::keccak256;
use tron_proto::transaction_info::Log;
use tron_proto::{block_header, Block, BlockHeader, Transaction, TransactionInfo, TransactionRet};
use tron_rpc::{server::router, EthCallBackends, RpcState, MAINNET_CHAIN_ID};
use tron_types::{block_id_from_block, BlockId};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn empty_state() -> RpcState {
    RpcState::new(mem(), mem(), mem(), mem(), mem(), MAINNET_CHAIN_ID)
}

/// The block `num`, three seconds after the one before, with these transactions.
fn put_block(s: &RpcState, num: i64, transactions: Vec<Transaction>) -> BlockId {
    put_block_after(s, num, transactions, &[7; 32], Vec::new())
}

fn put_block_after(
    s: &RpcState,
    num: i64,
    transactions: Vec<Transaction>,
    parent: &[u8],
    tx_trie_root: Vec<u8>,
) -> BlockId {
    let raw = block_header::Raw {
        number: num,
        timestamp: 1_700_000_000_000 + num * 3000,
        parent_hash: parent.to_vec(),
        tx_trie_root,
        witness_address: vec![0x41; 21],
        ..Default::default()
    };
    let header = BlockHeader { raw_data: Some(raw), ..Default::default() };
    let block = Block { transactions, block_header: Some(header) };
    let id = block_id_from_block(&block).unwrap();
    s.blocks.put(&id, &block).unwrap();
    s.block_index.put(&id).unwrap();
    id
}

fn transaction(timestamp: i64) -> Transaction {
    let raw = tron_proto::transaction::Raw { timestamp, ..Default::default() };
    Transaction { raw_data: Some(raw), ..Default::default() }
}

/// The results of a block as the index keeps them. Every transaction used as
/// much Energy as its place in the block, from 1 on, and wrote two logs.
fn put_results(s: &RpcState, id: &BlockId) {
    put_results_with(s, id, 0);
}

/// [`put_results`] with so much more Energy for every transaction.
fn put_results_with(s: &RpcState, id: &BlockId, more: i64) {
    let block = s.blocks.get(id).unwrap();
    let num = id.num() as i64;
    let block_time_stamp = 1_700_000_000_000 + num * 3000;
    let infos = s.blocks.tx_ids_for(id, &block).into_iter().zip(1..).map(|(tx_id, place)| {
        s.transactions.put_block_ref(&tx_id, num).unwrap();
        let receipt = tron_proto::ResourceReceipt { energy_usage_total: place + more, ..Default::default() };
        let log = |topics: Vec<Vec<u8>>| Log { address: vec![place as u8; 20], topics, data: vec![9] };
        TransactionInfo {
            id: tx_id.to_vec(),
            block_number: num,
            block_time_stamp,
            receipt: Some(receipt),
            log: vec![log(vec![vec![1; 32], vec![2; 32]]), log(vec![vec![1; 32]])],
            ..Default::default()
        }
    });
    let transactioninfo = infos.collect();
    let ret = TransactionRet { block_number: num, block_time_stamp, transactioninfo };
    s.transaction_ret.as_ref().unwrap().put(num, &ret).unwrap();
}

/// Blocks 0 to 9, each with as many transactions as its number; 6 is final.
fn chain() -> RpcState {
    chain_in(mem(), mem())
}

/// [`chain`] with its index of blocks and its results in these stores.
fn chain_in(index: Arc<dyn KvBackend>, results: Arc<dyn KvBackend>) -> RpcState {
    let s = RpcState::new(mem(), mem(), index, mem(), mem(), MAINNET_CHAIN_ID).with_transaction_ret(results);
    for num in 0..10 {
        let id = put_block(&s, num, (0..num).map(|i| transaction(num * 100 + i)).collect());
        if num > 0 {
            put_results(&s, &id);
        }
    }
    s.dyn_props.save_latest_block_header_number(9);
    s.dyn_props.save_latest_solidified_block_num(6);
    s
}

/// The whole answer to one call, without the members every answer has.
async fn ask(s: &RpcState, method: &str, params: Value) -> Value {
    let call = json!({ "jsonrpc": "2.0", "method": method, "params": params, "id": 1 });
    let (_, _, text) = post(&router(s.clone()), "/", call.to_string()).await;
    let mut answer: Value = serde_json::from_str(&text).unwrap();
    let members = answer.as_object_mut().unwrap();
    assert_eq!((members.remove("jsonrpc"), members.remove("id")), (Some(json!("2.0")), Some(json!(1))));
    match members.remove("result") {
        Some(result) => result,
        None => answer,
    }
}

/// Code and message of a refusal.
async fn refused(s: &RpcState, method: &str, params: Value) -> (i64, String) {
    let answer = ask(s, method, params).await;
    let error = &answer["error"];
    let told = error["code"].as_i64().zip(error["message"].as_str());
    told.map(|(code, message)| (code, message.to_owned())).unwrap_or_else(|| panic!("{method}: {answer}"))
}

fn no(code: i64, message: &str) -> (i64, String) {
    (code, message.to_owned())
}

async fn post(app: &Router, path: &str, body: String) -> (StatusCode, String, String) {
    let response =
        app.clone().oneshot(Request::post(path).body(Body::from(body)).unwrap()).await.unwrap();
    let status = response.status();
    let kind = response
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_owned())
        .unwrap_or_default();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, kind, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn a_batch_goes_to_javas_path_whatever_the_type_of_its_content() {
    let app = router(empty_state());
    let call = |id: u8| json!({ "jsonrpc": "2.0", "method": "eth_chainId", "id": id });
    for path in ["/", "/jsonrpc"] {
        let (status, kind, text) = post(&app, path, json!([call(1), call(2)]).to_string()).await;
        assert_eq!((status, kind.as_str()), (StatusCode::OK, "application/json-rpc"));
        let answer = |id: u8| json!({ "jsonrpc": "2.0", "id": id, "result": "0x2b6653dc" });
        assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), json!([answer(1), answer(2)]));
    }
    let note = json!({ "jsonrpc": "2.0", "method": "eth_chainId" }).to_string();
    let (status, _, text) = post(&app, "/jsonrpc", note).await;
    assert_eq!((status, text.as_str()), (StatusCode::OK, ""));
}

#[tokio::test]
async fn a_request_may_have_four_mebibytes() {
    let app = router(empty_state());
    let body = |size: usize| {
        let call = json!({ "jsonrpc": "2.0", "method": "eth_chainId", "id": 1 }).to_string();
        let room = size - call.len();
        call + &" ".repeat(room)
    };
    assert_eq!(post(&app, "/jsonrpc", body(4 << 20)).await.0, StatusCode::OK);
    assert_eq!(post(&app, "/jsonrpc", body((4 << 20) + 1)).await.0, StatusCode::PAYLOAD_TOO_LARGE);
}

const ACCOUNT: &str = "0x2e988a386a799f506693793c6a5af6b54dfaabfb";
const NO_HASH: &str = "0xabababababababababababababababababababababababababababababababab";

#[tokio::test]
async fn state_is_read_of_the_last_block_only() {
    let s = chain();
    let account = tron_proto::Account { balance: 7, ..Default::default() };
    let address = Address::from_raw(hex_literal::hex!("412e988a386a799f506693793c6a5af6b54dfaabfb"));
    s.accounts.put(&address, &account).unwrap();
    for (method, before, last) in [
        ("eth_getBalance", vec![ACCOUNT], json!("0x7")),
        ("eth_getCode", vec![ACCOUNT], json!("0x")),
        ("eth_getStorageAt", vec![ACCOUNT, "0x0"], json!(format!("0x{}", "00".repeat(32)))),
    ] {
        let of = |block: Value| {
            let mut params: Vec<Value> = before.iter().map(|p| json!(p)).collect();
            params.push(block);
            Value::Array(params)
        };
        for tag in ["latest", "LATEST"] {
            assert_eq!(ask(&s, method, of(json!(tag))).await, last, "{method} {tag}");
        }
        for tag in ["earliest", "pending", "finalized", "safe"] {
            let told = refused(&s, method, of(json!(tag))).await;
            assert_eq!(told, no(-32602, "TAG [earliest | pending | finalized | safe] not supported"));
        }
        for number in ["0x9", "5"] {
            let told = refused(&s, method, of(json!(number))).await;
            assert_eq!(told, no(-32602, "QUANTITY not supported, just support TAG as latest"));
        }
        for wrong in [json!("zz"), json!("0x"), json!(""), json!("0x-1"), json!("0x8000000000000000"), Value::Null] {
            let told = refused(&s, method, of(wrong.clone())).await;
            assert_eq!(told, no(-32602, "invalid block number"), "{method} {wrong}");
        }
    }
}

/// The genesis writes the final height, 0. A node without one has lost it and does not
/// name the first block instead.
#[tokio::test]
async fn a_lost_final_height_is_an_error_and_not_the_first_block() {
    let mut s = chain();
    let rows = mem();
    s.dyn_props = Arc::new(tron_chainbase::DynamicPropertiesStore::new(rows.clone()));
    s.dyn_props.save_latest_block_header_number(9);
    s.dyn_props.save_latest_solidified_block_num(0);
    let asked = json!(["finalized", false]);
    assert_eq!(ask(&s, "eth_getBlockByNumber", asked.clone()).await["number"], "0x0");
    rows.delete(b"LATEST_SOLIDIFIED_BLOCK_NUM").unwrap();
    let count = json!(["finalized"]);
    for (method, params) in [("eth_getBlockByNumber", asked), ("eth_getBlockTransactionCountByNumber", count)] {
        assert_eq!(refused(&s, method, params).await, no(-32603, "final height unknown"), "{method}");
    }
}

#[tokio::test]
async fn a_block_is_named_by_its_number_or_by_a_tag_java_knows() {
    let s = chain();
    for (block, transactions) in [
        ("latest", json!("0x9")),
        ("Finalized", json!("0x6")),
        ("earliest", json!("0x0")),
        ("0x3", json!("0x3")),
        ("4", json!("0x4")),
        ("0xa", Value::Null),
    ] {
        let count = ask(&s, "eth_getBlockTransactionCountByNumber", json!([block])).await;
        assert_eq!(count, transactions, "{block}");
        let found = ask(&s, "eth_getBlockByNumber", json!([block, false])).await;
        assert_eq!(found["number"], transactions, "{block}");
        let first = ask(&s, "eth_getTransactionByBlockNumberAndIndex", json!([block, "0x0"])).await;
        let has_one = !matches!(transactions.as_str(), None | Some("0x0"));
        assert_eq!(first["blockNumber"], if has_one { transactions } else { Value::Null }, "{block}");
    }
    for (method, rest) in [
        ("eth_getBlockByNumber", vec![json!(false)]),
        ("eth_getBlockTransactionCountByNumber", vec![]),
        ("eth_getTransactionByBlockNumberAndIndex", vec![json!("0x0")]),
        ("eth_getBlockReceipts", vec![]),
    ] {
        for (block, message) in [
            ("pending", "TAG pending not supported"),
            ("safe", "TAG safe not supported"),
            ("0x1ffffffffffffffff", "invalid block number"),
            ("0xffffffffffffffff", "invalid block number"),
            ("nope", "invalid block number"),
        ] {
            let params = [vec![json!(block)], rest.clone()].concat();
            assert_eq!(refused(&s, method, json!(params)).await, no(-32602, message), "{method}");
        }
    }
    for none in ["earliest", "0xa", NO_HASH] {
        assert_eq!(ask(&s, "eth_getBlockReceipts", json!([none])).await, Value::Null, "{none}");
    }
}

#[tokio::test]
async fn receipts_come_from_the_results_kept_by_block() {
    let s = chain();
    let receipts = ask(&s, "eth_getBlockReceipts", json!(["0x3"])).await;
    let receipts = receipts.as_array().unwrap();
    assert_eq!(receipts.len(), 3);
    for (i, receipt) in receipts.iter().enumerate() {
        assert_eq!(receipt["transactionIndex"], json!(format!("0x{i:x}")));
        assert_eq!(receipt["gasUsed"], json!(format!("0x{:x}", i + 1)));
        assert_eq!(receipt["cumulativeGasUsed"], json!(["0x1", "0x3", "0x6"][i]));
        assert_eq!(receipt["logs"][0]["logIndex"], json!(["0x0", "0x2", "0x4"][i]));
        let one = ask(&s, "eth_getTransactionReceipt", json!([receipt["transactionHash"]])).await;
        assert_eq!(&one, receipt);
        let tx = ask(&s, "eth_getTransactionByHash", json!([receipt["transactionHash"]])).await;
        assert_eq!((&tx["gas"], &tx["blockHash"]), (&receipt["gasUsed"], &receipt["blockHash"]));
    }
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["0x3", false])).await["gasUsed"], "0x6");
    assert_eq!(ask(&s, "eth_getTransactionReceipt", json!([NO_HASH])).await, Value::Null);

    // A block whose results are not those of its transactions.
    s.transaction_ret.as_ref().unwrap().put(3, &TransactionRet::default()).unwrap();
    let told = refused(&s, "eth_getBlockReceipts", json!(["0x3"])).await;
    let message = "TransactionList size mismatch: block has 3 transactions, but transactionInfoList has 0";
    assert_eq!(told, no(-32000, message));
}

/// Block, transaction and index in the block of every log found.
async fn logs(s: &RpcState, method: &str, params: Value) -> Vec<(String, String, String)> {
    let found = ask(s, method, params).await;
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    let found = found.as_array().unwrap_or_else(|| panic!("{found}"));
    found.iter().map(|l| (text(&l["blockNumber"]), text(&l["transactionIndex"]), text(&l["logIndex"]))).collect()
}

fn places(of: &[(&str, &str, &str)]) -> Vec<(String, String, String)> {
    of.iter().map(|(a, b, c)| (a.to_string(), b.to_string(), c.to_string())).collect()
}

#[tokio::test]
async fn logs_are_found_by_block_address_and_topic() {
    let s = chain();
    let third = format!("0x{}", "03".repeat(20));
    let (one, two) = ("01".repeat(32), format!("0x{}", "02".repeat(32)));
    let hash = ask(&s, "eth_getBlockByNumber", json!(["0x4", false])).await["hash"].clone();

    let of_third = places(&[("0x3", "0x2", "0x4"), ("0x3", "0x2", "0x5"), ("0x4", "0x2", "0x4"), ("0x4", "0x2", "0x5")]);
    let filter = json!({ "fromBlock": "0x1", "toBlock": "0x4", "address": third });
    assert_eq!(logs(&s, "eth_getLogs", json!([filter])).await, of_third);
    // A filter that is kept finds the same.
    let id = ask(&s, "eth_newFilter", json!([filter])).await;
    assert_eq!(logs(&s, "eth_getFilterLogs", json!([id])).await, of_third);

    let filter = json!({ "blockHash": hash, "address": [third], "topics": [one, two] });
    assert_eq!(logs(&s, "eth_getLogs", json!([filter])).await, places(&[("0x4", "0x2", "0x4")]));
    let filter = json!({ "blockHash": hash, "address": third, "topics": [[two, one], null] });
    assert_eq!(logs(&s, "eth_getLogs", json!([filter])).await, places(&[("0x4", "0x2", "0x4")]));
    let filter = json!({ "blockHash": hash, "topics": [two] });
    assert_eq!(logs(&s, "eth_getLogs", json!([filter])).await, vec![]);

    // Without blocks: the last one. With a first alone: up to the last.
    assert_eq!(logs(&s, "eth_getLogs", json!([{}])).await.len(), 2 * 9);
    assert_eq!(logs(&s, "eth_getLogs", json!([{ "fromBlock": "0x8" }])).await.len(), 2 * (8 + 9));
    assert_eq!(logs(&s, "eth_getLogs", json!([{ "toBlock": "finalized" }])).await.len(), 2 * 6);
    assert_eq!(logs(&s, "eth_getLogs", json!([{ "fromBlock": "0xffff" }])).await, vec![]);

    let log = &ask(&s, "eth_getLogs", json!([{ "blockHash": hash }])).await[0];
    assert_eq!((&log["blockHash"], &log["blockTimestamp"]), (&hash, &json!("0x6553f10c")));
}

#[tokio::test]
async fn a_filter_tells_the_logs_of_the_blocks_that_came_after_it() {
    let s = chain();
    let id = ask(&s, "eth_newFilter", json!([{ "address": format!("0x{}", "0a".repeat(20)) }])).await;
    assert_eq!(logs(&s, "eth_getFilterChanges", json!([id])).await, vec![]);
    // The block is the last one a moment before its results can be read.
    s.dyn_props.save_latest_block_header_number(10);
    assert_eq!(logs(&s, "eth_getFilterChanges", json!([id])).await, vec![]);
    apply(&s, 10, (0..10).map(|i| transaction(1000 + i)).collect(), last(&s, 9));
    let new = places(&[("0xa", "0x9", "0x12"), ("0xa", "0x9", "0x13")]);
    assert_eq!(logs(&s, "eth_getFilterChanges", json!([id])).await, new);
    assert_eq!(logs(&s, "eth_getFilterChanges", json!([id])).await, vec![]);
}

fn last(s: &RpcState, num: i64) -> BlockId {
    s.block_index.get(num).unwrap()
}

/// What the node does when a block becomes the last one.
fn apply(s: &RpcState, num: i64, transactions: Vec<Transaction>, parent: BlockId) -> BlockId {
    let root = tron_types::calc_tx_trie_root(&transactions).map_or_else(Vec::new, |root| root.to_vec());
    let id = put_block_after(s, num, transactions, parent.as_bytes(), root);
    put_results(s, &id);
    s.dyn_props.save_latest_block_header_number(num);
    let infos = s.transaction_ret.as_ref().unwrap().get(num).unwrap().unwrap().transactioninfo;
    s.filters.block_applied(id, parent.as_bytes(), infos);
    id
}

/// The block of every log, its place there and whether it is gone.
async fn log_changes(s: &RpcState, filter: &Value) -> Vec<(Value, Value, bool)> {
    let changes = ask(s, "eth_getFilterChanges", json!([filter])).await;
    let of = |l: &Value| (l["blockHash"].clone(), l["logIndex"].clone(), l["removed"].as_bool().unwrap());
    changes.as_array().unwrap().iter().map(of).collect()
}

#[tokio::test]
async fn a_filter_tells_that_logs_are_gone_after_a_change_of_branch() {
    let s = chain();
    let of_first = |to: Value| json!([{ "address": format!("0x{}", "01".repeat(20)), "toBlock": to }]);
    let filter = ask(&s, "eth_newFilter", of_first(Value::Null)).await;
    let late = ask(&s, "eth_newFilter", of_first(Value::Null)).await;
    let short = ask(&s, "eth_newFilter", of_first(json!("0xa"))).await;
    let blocks = ask(&s, "eth_newBlockFilter", json!([])).await;
    let hash = |id: BlockId| json!(format!("0x{}", hex::encode(id.as_bytes())));
    // Every block has two logs of the address.
    let logs = |of: &[(BlockId, bool)]| -> Vec<(Value, Value, bool)> {
        let both = |(id, gone): &(BlockId, bool)| ["0x0", "0x1"].map(|n| (hash(*id), json!(n), *gone));
        of.iter().flat_map(both).collect()
    };

    let a10 = apply(&s, 10, vec![transaction(5000)], last(&s, 9));
    let a11 = apply(&s, 11, vec![transaction(5001)], a10);
    let old = [(a10, false), (a11, false)];
    assert_eq!(log_changes(&s, &filter).await, logs(&old));
    assert_eq!(ask(&s, "eth_getFilterChanges", json!([blocks])).await, json!([hash(a10), hash(a11)]));

    let b10 = apply(&s, 10, vec![transaction(6000)], last(&s, 9));
    let b11 = apply(&s, 11, vec![transaction(6001)], b10);
    let b12 = apply(&s, 12, vec![transaction(6002)], b11);
    let new = [(a11, true), (a10, true), (b10, false), (b11, false), (b12, false)];
    assert_eq!(log_changes(&s, &filter).await, logs(&new));
    assert_eq!(log_changes(&s, &filter).await, vec![]);
    // A block filter gives the new blocks and does not speak of the old ones.
    let hashes = json!([hash(b10), hash(b11), hash(b12)]);
    assert_eq!(ask(&s, "eth_getFilterChanges", json!([blocks])).await, hashes);
    // One that was not asked in between is told of both branches, one with an end
    // only of the blocks up to it.
    assert_eq!(log_changes(&s, &late).await, logs(&[&old[..], &new[..]].concat()));
    assert_eq!(log_changes(&s, &short).await, logs(&[(a10, false), (a10, true), (b10, false)]));

    // The logs themselves are those of the chain as it is.
    let kept = ask(&s, "eth_getFilterLogs", json!([filter])).await;
    let kept: Vec<_> = kept.as_array().unwrap().iter().map(|l| (&l["blockHash"], &l["removed"])).collect();
    let (gone, b12) = (json!(false), hash(b12));
    assert_eq!(kept[kept.len() - 1], (&b12, &gone));
    assert!(kept.iter().all(|(id, removed)| **id != hash(a11) && *removed == &gone));
}

#[tokio::test]
async fn a_filter_java_would_refuse_is_refused_in_its_words() {
    let s = chain();
    s.dyn_props.save_latest_block_header_number(6000);
    let many = |item: Value| vec![item; 1001];
    let hash = format!("0x{}", "01".repeat(32));
    for (filter, message) in [
        (json!({ "fromBlock": "pending" }), "TAG pending not supported"),
        (json!({ "toBlock": "safe" }), "TAG safe not supported"),
        (json!({ "fromBlock": "5" }), "Incorrect hex syntax"),
        (json!({ "fromBlock": "0x8000000000000000" }), "invalid block number"),
        (json!({ "fromBlock": "0x5", "toBlock": "0x1" }), "please verify: fromBlock <= toBlock"),
        (json!({ "blockHash": NO_HASH }), "invalid blockHash"),
        (json!({ "blockHash": "0x1" }), "invalid hash value"),
        (
            json!({ "blockHash": NO_HASH, "toBlock": "0x1" }),
            "cannot specify both BlockHash and FromBlock/ToBlock, choose one or the other",
        ),
        (json!({ "address": 5 }), "invalid addresses in query"),
        (json!({ "address": "0x1" }), "invalid address: 0x1"),
        (json!({ "address": [ACCOUNT, 5] }), "invalid address at index 1: 5"),
        (json!({ "address": ["0x1"] }), "invalid address at index 0: 0x1"),
        (json!({ "address": many(json!(ACCOUNT)) }), "exceed max addresses: 1000"),
        (json!({ "topics": ["0x1"] }), "invalid topic(s): 0x1"),
        (json!({ "topics": [[null]] }), "invalid topic(s): null"),
        (json!({ "topics": [5] }), "invalid topic(s)"),
        (json!({ "topics": [null, null, null, null, null] }), "topics size should be <= 4"),
        (json!({ "topics": [many(json!(hash))] }), "exceed max topics: 1000"),
    ] {
        for method in ["eth_getLogs", "eth_newFilter"] {
            assert_eq!(refused(&s, method, json!([filter])).await, no(-32602, message), "{method}");
        }
    }
    let final_blocks = json!([{ "toBlock": "finalized" }]);
    let told = refused(&s, "eth_newFilter", final_blocks).await;
    assert_eq!(told, no(-32602, "invalid block range params"));

    // The length of the range is looked at when the logs are asked for.
    for num in 999..=6000 {
        s.transaction_ret.as_ref().unwrap().put(num, &TransactionRet::default()).unwrap();
        put_block(&s, num, vec![]);
    }
    let (long, fits) = (json!([{ "fromBlock": "0x3e7" }]), json!([{ "fromBlock": "0x3e8" }]));
    let too_long = no(-32602, "exceed max block range: 5000");
    assert_eq!(refused(&s, "eth_getLogs", long.clone()).await, too_long);
    assert_eq!(logs(&s, "eth_getLogs", fits).await, vec![]);
    let id = ask(&s, "eth_newFilter", long).await;
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([id])).await, too_long);
    let blocks = ask(&s, "eth_newBlockFilter", json!([])).await;
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([blocks])).await, no(-32000, "filter not found"));
}

/// Gives back 32 bytes with 0x42 for 15 of Energy.
const ANSWERS: &str = "0x00000000000000000000000000000000000000a1";
/// Reverts with `Error("boom")`.
const REVERTS: &str = "0x00000000000000000000000000000000000000a2";
/// Is no program.
const HALTS: &str = "0x00000000000000000000000000000000000000a3";
/// Has 5 TRX; the contracts have none.
const RICH: &str = "0x00000000000000000000000000000000000000b1";
/// Has an account and nothing on it.
const POOR: &str = "0x00000000000000000000000000000000000000b2";

/// Has 7 of the token 1000001.
const HOLDER: &str = "0x00000000000000000000000000000000000000b3";

fn tron_address(hex_address: &str) -> Address {
    let body = hex::decode(&hex_address[2..]).unwrap();
    Address::from_raw([&[0x41], &body[..]].concat().try_into().unwrap())
}

fn boom() -> Vec<u8> {
    let mut data = vec![0x08, 0xc3, 0x79, 0xa0];
    data.extend([[0; 31].as_slice(), &[0x20], &[0; 31], &[4], b"boom", &[0; 28]].concat());
    data
}

fn callable() -> RpcState {
    let (accounts, dyn_props, code, contracts) = (mem(), mem(), mem(), mem());
    let s = RpcState::new(accounts.clone(), mem(), mem(), mem(), dyn_props.clone(), MAINNET_CHAIN_ID);
    let account = |address: &str, balance: i64, code_hash: Vec<u8>| {
        let of = tron_address(address);
        let account = tron_proto::Account {
            address: of.as_bytes().to_vec(),
            balance,
            code_hash,
            ..Default::default()
        };
        s.accounts.put(&of, &account).unwrap();
    };
    account(RICH, 5_000_000, vec![]);
    let holder = tron_proto::Account {
        address: tron_address(HOLDER).as_bytes().to_vec(),
        asset_v2: [("1000001".to_owned(), 7)].into(),
        ..Default::default()
    };
    s.accounts.put(&tron_address(HOLDER), &holder).unwrap();
    account(POOR, 0, vec![]);
    let reverts = [&hex::decode("6064600c60003960646000fd").unwrap()[..], &boom()].concat();
    for (address, program) in [
        (ANSWERS, hex::decode("604260005260206000f3").unwrap()),
        (REVERTS, reverts),
        (HALTS, vec![0xfe]),
    ] {
        let hash = keccak256(&program).to_vec();
        CodeStore::new(code.clone()).put(&hash, &program).unwrap();
        account(address, 0, hash);
        let row = tron_proto::SmartContract::default();
        ContractStore::new(contracts.clone()).put(&tron_address(address), &row).unwrap();
    }
    s.with_contract_stores(contracts.clone(), mem()).with_eth_call_backends(EthCallBackends {
        accounts,
        code,
        storage: mem(),
        witnesses: mem(),
        votes: mem(),
        contract_state: mem(),
        dyn_props,
        delegated_resources: mem(),
        delegation: mem(),
        contracts,
        block_index: None,
    })
}

#[tokio::test]
async fn estimate_gas_is_the_energy_used() {
    let s = callable();
    let energy = |s: RpcState, call: Value| async move { ask(&s, "eth_estimateGas", json!([call])).await };
    assert_eq!(energy(s.clone(), json!({ "to": ANSWERS })).await, "0xf");
    // The gas of the call is not looked at.
    assert_eq!(energy(s.clone(), json!({ "to": ANSWERS, "gas": "0x1" })).await, "0xf");
    assert_eq!(energy(s.clone(), json!({ "data": "0x60016000f3" })).await, "0xd1");
    assert_eq!(energy(s.clone(), json!({ "to": "0x", "input": "0x60016000f3" })).await, "0xd1");
    let transfer = json!({ "from": RICH, "to": POOR, "value": "0x4c4b40" });
    assert_eq!(energy(s.clone(), transfer).await, "0x0");
    // A block may be named, which java-tron has no place for.
    assert_eq!(ask(&s, "eth_estimateGas", json!([{ "to": ANSWERS }, "latest"])).await, "0xf");

    // What the call needs, as java-tron finds it: twice what so small a one uses.
    let s = s.with_estimate_energy(true);
    assert_eq!(energy(s.clone(), json!({ "to": ANSWERS })).await, "0x1e");
    assert_eq!(energy(s.clone(), json!({ "data": "0x60016000f3" })).await, "0x1a2");
    let told = refused(&s, "eth_estimateGas", json!([{ "to": REVERTS }])).await;
    assert_eq!(told, no(3, "REVERT opcode executed: boom"));
}

#[tokio::test]
async fn calls_are_refused_in_the_words_of_java() {
    let s = callable();
    let answer = ask(&s, "eth_call", json!([{ "to": ANSWERS, "value": "", "gas": "0x1" }, "latest"])).await;
    assert_eq!(answer, format!("0x{:0>64}", "42"));

    let not_hex = "exception decoding Hex string: invalid characters encountered in Hex string";
    for (call, code, message) in [
        (json!(null), -32602, "invalid params"),
        (json!({ "from": "0x1", "to": ANSWERS }), -32602, "invalid address"),
        (json!({ "from": "0xzz", "to": ANSWERS }), -32602, not_hex),
        (json!({ "to": ANSWERS, "data": "zz" }), -32602, "invalid hex string for \"data\""),
        (json!({ "to": ANSWERS, "input": "00" }), -32602, "invalid hex string for \"input\""),
        (json!({ "to": ANSWERS, "input": "0x0" }), -32602, "invalid hex string for \"input\""),
        (json!({ "to": REVERTS }), 3, "REVERT opcode executed: boom"),
    ] {
        assert_eq!(refused(&s, "eth_call", json!([call, "latest"])).await, no(code, message), "{call}");
        assert_eq!(refused(&s, "eth_estimateGas", json!([call])).await, no(code, message), "{call}");
    }
    for method in ["eth_call", "eth_estimateGas"] {
        assert_eq!(refused(&s, method, json!([{ "to": HALTS }, "latest"])).await.0, -32000);
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": [{ "to": REVERTS }, "latest"] });
        let (_, _, answer) = post(&router(s.clone()), "/", body.to_string()).await;
        let answer: Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["error"]["data"], format!("0x{}", hex::encode(boom())));
    }

    for (call, code, message) in [
        (json!({}), -32602, "invalid address"),
        (json!({ "to": RICH }), -32600, "Smart contract is not exist."),
        (json!({ "to": ANSWERS, "value": "5" }), -32602, "invalid param value: invalid hex number"),
        (json!({ "to": ANSWERS, "value": "0x-5" }), -32602, "invalid param value: negative"),
    ] {
        assert_eq!(refused(&s, "eth_call", json!([call, "latest"])).await, no(code, message), "{call}");
    }
    let sends = |from: &str, to: &str, value: &str| json!({ "from": from, "to": to, "value": value });
    let short = "Validate TransferContract error, balance is not sufficient.";
    for (call, code, message) in [
        (json!({}), -32600, "invalid json request"),
        (json!({ "to": "", "data": "0x" }), -32600, "invalid json request"),
        (json!({ "to": RICH }), -32600, "invalid json request: invalid value"),
        (json!({ "to": ANSWERS, "value": "5" }), -32000, "invalid param value: invalid hex number"),
        (sends(RICH, POOR, "5"), -32602, "invalid param value: invalid hex number"),
        (sends(RICH, RICH, "0x1"), -32600, "Cannot transfer TRX to yourself."),
        (sends(RICH, POOR, "0x0"), -32600, "Amount must be greater than 0."),
        (sends(RICH, POOR, "0x4c4b41"), -32600, short),
        (sends(ACCOUNT, POOR, "0x1"), -32600, "Validate TransferContract error, no OwnerAccount."),
    ] {
        assert_eq!(refused(&s, "eth_estimateGas", json!([call])).await, no(code, message), "{call}");
    }
}

#[tokio::test]
async fn the_state_of_the_network_is_told_as_java_tells_it() {
    let s = chain();
    assert_eq!(ask(&s, "net_version", json!([])).await, "0x2b6653dc");
    assert_eq!(ask(&s, "eth_chainId", json!([])).await, "0x2b6653dc");
    // Nobody is connected.
    assert_eq!(ask(&s, "net_listening", json!([])).await, json!(false));
    assert_eq!(ask(&s, "net_peerCount", json!([])).await, "0x0");
    assert_eq!(ask(&s, "eth_syncing", json!([])).await, json!(false));

    let metrics = Arc::new(tron_rpc::metrics::Metrics::new());
    let s = s.with_metrics(metrics.clone());
    metrics.set_p2p_inbound_peers(1);
    assert_eq!(ask(&s, "net_listening", json!([])).await, json!(false));
    metrics.set_active_peers(11);
    assert_eq!(ask(&s, "net_listening", json!([])).await, json!(true));
    assert_eq!(ask(&s, "net_peerCount", json!([])).await, "0xc");
    // A last block from the future, so that the clock has nothing to add.
    s.dyn_props.save_latest_block_header_timestamp(i64::MAX);
    let blocks = json!({ "startingBlock": "0x0", "currentBlock": "0x9", "highestBlock": "0x9" });
    assert_eq!(ask(&s, "eth_syncing", json!([])).await, blocks);
}

#[tokio::test]
async fn deleted_blocks_are_told_from_those_that_are_not_there() {
    let s = chain();
    let hash = ask(&s, "eth_getBlockByNumber", json!(["0x3", false])).await["hash"].clone();
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["earliest", false])).await["number"], "0x0");
    for num in 1..5 {
        let id = s.block_index.get(num).unwrap();
        s.blocks.delete(&id).unwrap();
        s.block_index.delete(num).unwrap();
    }
    // The results go with the blocks, here even one more.
    let results = mem();
    let kept = tron_chainbase::TransactionRetStore::new(results.clone());
    for num in 6..10 {
        let row = s.transaction_ret.as_ref().unwrap().get(num).unwrap().unwrap();
        kept.put(num, &row).unwrap();
    }
    let s = s.with_transaction_ret(results);

    let deleted = no(4444, "Pruned history unavailable");
    for (method, params) in [
        ("eth_getBlockByNumber", json!(["0x4", false])),
        ("eth_getBlockTransactionCountByNumber", json!(["0x1"])),
        ("eth_getTransactionByBlockNumberAndIndex", json!(["0x4", "0x0"])),
        ("eth_getBlockReceipts", json!(["0x4"])),
        // The block is there and its results are not.
        ("eth_getBlockReceipts", json!(["0x5"])),
        ("eth_getLogs", json!([{ "fromBlock": "0x5" }])),
        ("eth_getLogs", json!([{ "fromBlock": "0x0", "toBlock": "0x6" }])),
        ("eth_newFilter", json!([{ "fromBlock": "0x4" }])),
    ] {
        assert_eq!(refused(&s, method, params.clone()).await, deleted, "{method} {params}");
    }
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["earliest", false])).await["number"], "0x6");
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["0x0", false])).await["number"], "0x0");
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["0x5", false])).await["number"], "0x5");
    assert_eq!(ask(&s, "eth_getLogs", json!([{ "fromBlock": "0x0", "toBlock": "0x0" }])).await, json!([]));
    assert_eq!(logs(&s, "eth_getLogs", json!([{ "fromBlock": "earliest", "toBlock": "0x6" }])).await.len(), 12);
    // Not there yet, or asked for by hash.
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["0xa", false])).await, Value::Null);
    assert_eq!(ask(&s, "eth_getBlockByHash", json!([hash, false])).await, Value::Null);
    let call = json!([{ "to": ACCOUNT }, { "blockNumber": "0x4" }]);
    assert_eq!(refused(&callable(), "eth_call", call).await, no(-32000, "header not found"));
}

#[tokio::test]
async fn the_results_of_the_last_block_may_come_after_it() {
    let s = chain();
    put_block(&s, 10, vec![transaction(1)]);
    s.dyn_props.save_latest_block_header_number(10);
    let message = "TransactionList size mismatch: block has 1 transactions, but transactionInfoList has 0";
    let not_yet = no(-32000, message);
    assert_eq!(refused(&s, "eth_getBlockReceipts", json!(["latest"])).await, not_yet);
    // Without them nobody can say that the block has no logs.
    for blocks in [json!({}), json!({ "fromBlock": "0x9" }), json!({ "fromBlock": "0xa", "toBlock": "0xa" })] {
        assert_eq!(refused(&s, "eth_getLogs", json!([blocks])).await, not_yet, "{blocks}");
    }
    assert_eq!(logs(&s, "eth_getLogs", json!([{ "fromBlock": "0x9", "toBlock": "0x9" }])).await.len(), 18);
    // A filter that waits for the blocks to come can be made.
    assert!(ask(&s, "eth_newFilter", json!([{}])).await.is_string());
    // A node without an index has none at all.
    let s = s.with_transaction_ret(mem());
    let missing = no(4444, "Pruned history unavailable");
    assert_eq!(refused(&s, "eth_getBlockReceipts", json!(["latest"])).await, missing);
    assert_eq!(refused(&s, "eth_getLogs", json!([{}])).await, missing);
}

#[tokio::test]
async fn parameters_are_read_as_java_reads_them() {
    let s = chain();
    let count = || no(-32602, "method parameters invalid");
    let unread = |i: usize| no(-32602, &format!("Failed to read method parameter at index {i}"));
    for (method, params, told) in [
        ("eth_chainId", json!([1]), count()),
        ("eth_getBlockByNumber", json!(["0x1"]), count()),
        ("eth_getBlockByNumber", json!(["0x1", false, 1]), count()),
        ("eth_getBalance", json!({ "address": ACCOUNT }), count()),
        ("eth_getBalance", Value::Null, count()),
        ("eth_sign", json!([]), count()),
        ("eth_getBalance", json!([[ACCOUNT], "latest"]), unread(0)),
        ("eth_getBalance", json!([ACCOUNT, {}]), unread(1)),
        ("eth_getBlockByNumber", json!(["0x1", "yes"]), unread(1)),
        ("eth_getBlockByNumber", json!(["0x1", 0.5]), unread(1)),
        ("eth_getLogs", json!(["0x1"]), unread(0)),
        ("eth_getLogs", json!([{ "topics": "0x1" }]), unread(0)),
        ("eth_call", json!([{ "to": [] }, "latest"]), unread(0)),
    ] {
        assert_eq!(refused(&s, method, params.clone()).await, told, "{method} {params}");
    }
    assert_eq!(ask(&s, "eth_chainId", json!({})).await, "0x2b6653dc");
    let block = ask(&s, "eth_getBlockByNumber", json!(["0x2", true])).await;
    assert!(block["transactions"][0].is_object());
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!([2, 1])).await, block);
    assert_eq!(ask(&s, "eth_getBlockByNumber", json!(["2", "true"])).await, block);
}

#[tokio::test]
async fn errors_have_the_codes_and_words_of_java() {
    let s = chain();
    let not_hex = "exception decoding Hex string: invalid characters encountered in Hex string";
    let long_key = format!("0x{}", "0".repeat(65));
    let refuses = "the method eth_sign does not exist/is not available";
    for (method, params, code, message) in [
        ("eth_getBalance", json!(["0x1", "latest"]), -32602, "invalid address"),
        ("eth_getBalance", json!([null, "latest"]), -32602, "invalid address"),
        ("eth_getBalance", json!(["zz", "latest"]), -32602, not_hex),
        ("eth_getCode", json!(["0x42", "latest"]), -32602, "invalid address"),
        ("eth_getStorageAt", json!([ACCOUNT, "zz", "latest"]), -32602, "invalid storage key value"),
        ("eth_getStorageAt", json!([ACCOUNT, long_key, "latest"]), -32602, "invalid storage key value"),
        ("eth_getStorageAt", json!([ACCOUNT, null, "latest"]), -32602, "invalid storage key value"),
        ("eth_getBlockByNumber", json!(["0x1", null]), -32602, "invalid params"),
        ("eth_getBlockByNumber", json!(["zz", null]), -32602, "invalid block number"),
        ("eth_getBlockByHash", json!(["0x12", false]), -32602, "invalid hash value"),
        ("eth_getBlockByHash", json!([NO_HASH, null]), -32602, "invalid params"),
        ("eth_getBlockTransactionCountByHash", json!(["0x12"]), -32602, "invalid hash value"),
        ("eth_getTransactionByHash", json!([null]), -32602, "invalid hash value"),
        ("eth_getTransactionReceipt", json!(["0x12"]), -32602, "invalid hash value"),
        ("eth_getTransactionByBlockHashAndIndex", json!(["0x12", "1"]), -32602, "invalid index value"),
        ("eth_getTransactionByBlockHashAndIndex", json!(["0x12", "0x1"]), -32602, "invalid hash value"),
        ("eth_getTransactionByBlockNumberAndIndex", json!(["zz", "0x80000000"]), -32602, "invalid index value"),
        ("web3_sha3", json!(["zz"]), -32602, "invalid input value"),
        ("eth_getLogs", json!([null]), -32602, "invalid filter request"),
        ("eth_getFilterChanges", json!([null]), -32602, "invalid params"),
        ("eth_getFilterChanges", json!(["0x5"]), -32000, "filter not found"),
        ("eth_getFilterLogs", json!(["no id"]), -32000, "filter not found"),
        ("eth_sign", json!([ACCOUNT, "0x"]), -32601, refuses),
    ] {
        let body = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let (_, _, answer) = post(&router(s.clone()), "/", body.to_string()).await;
        let answer: Value = serde_json::from_str(&answer).unwrap();
        assert_eq!(answer["error"], json!({ "code": code, "message": message, "data": "{}" }), "{body}");
    }
    let body = json!({ "jsonrpc": "2.0", "id": 1, "method": "eth_nothing", "params": [1] });
    let (_, _, answer) = post(&router(s.clone()), "/", body.to_string()).await;
    let answer: Value = serde_json::from_str(&answer).unwrap();
    assert_eq!(answer["error"], json!({ "code": -32601, "message": "method not found" }));

    assert_eq!(ask(&s, "eth_uninstallFilter", json!(["0x5"])).await, json!(false));
    let of_third = json!(["0x3", "0x2"]);
    assert!(ask(&s, "eth_getTransactionByBlockNumberAndIndex", of_third).await.is_object());
    for nowhere in [json!(["0x3", "0x3"]), json!(["0x3", "0x-1"]), json!(["0xffff", "0x0"])] {
        assert_eq!(ask(&s, "eth_getTransactionByBlockNumberAndIndex", nowhere).await, Value::Null);
    }
    let of_one = "0x5fe7f977e71dba2ea1a68e21057beebb9be2ac30c6410aa38d4f3fbe41dcffd2";
    assert_eq!(ask(&s, "web3_sha3", json!(["0x1"])).await, of_one);
}

/// The hex address of twenty equal bytes, and the same as stored.
fn both(byte: u8) -> (String, Vec<u8>) {
    let body = [byte; 20];
    (format!("0x{}", hex::encode(body)), [&[0x41], &body[..]].concat())
}

#[tokio::test]
async fn every_kind_of_contract_tells_who_to_whom_and_how_much() {
    use tron_proto::transaction::contract::ContractType as Kind;
    let ((owner_hex, owner), (to_hex, to), (third_hex, third)) = (both(1), both(2), both(3));
    let owner_address = owner.clone();
    let vote = |address: &[u8], vote_count| tron_proto::vote_witness_contract::Vote {
        vote_address: address.to_vec(),
        vote_count,
    };
    macro_rules! tx {
        ($kind:ident { $($field:ident: $value:expr),* }) => {{
            let message = tron_proto::$kind {
                $($field: $value,)*
                owner_address: owner_address.clone(),
                ..Default::default()
            };
            let value = prost::Message::encode_to_vec(&message);
            let parameter = Some(prost_types::Any { type_url: String::new(), value });
            let r#type = Kind::$kind as i32;
            let contract = tron_proto::transaction::Contract { r#type, parameter, ..Default::default() };
            let raw = tron_proto::transaction::Raw { contract: vec![contract], ..Default::default() };
            Transaction { raw_data: Some(raw), ..Default::default() }
        }};
    }
    let nobody = Value::Null;
    let cases = vec![
        (tx!(TransferContract { to_address: to.clone(), amount: 5 }), json!(to_hex), 5),
        (tx!(TransferAssetContract { to_address: to.clone(), amount: 6 }), json!(to_hex), 6),
        (tx!(AccountCreateContract { account_address: to.clone() }), json!(to_hex), 0),
        (tx!(VoteWitnessContract { votes: vec![vote(&third, 2), vote(&to, 5)] }), json!(third_hex), 7),
        (tx!(FreezeBalanceContract { frozen_balance: 8 }), nobody.clone(), 8),
        (tx!(FreezeBalanceV2Contract { frozen_balance: 8 }), nobody.clone(), 0),
        (tx!(DelegateResourceContract { receiver_address: to.clone(), balance: 9 }), json!(to_hex), 0),
        (tx!(TriggerSmartContract { contract_address: to.clone(), call_value: 10 }), json!(to_hex), 10),
        (tx!(CreateSmartContract {}), nobody.clone(), 0),
        (tx!(AccountPermissionUpdateContract {}), nobody.clone(), 100_000_000),
        (tx!(ExchangeInjectContract { quant: 11 }), nobody.clone(), 11),
        (tx!(ClearAbiContract { contract_address: to.clone() }), json!(to_hex), 0),
        (tx!(UnfreezeBalanceV2Contract { unfreeze_balance: 1 }), nobody.clone(), 21),
        (tx!(WithdrawBalanceContract {}), nobody.clone(), 22),
        (tx!(WithdrawExpireUnfreezeContract {}), nobody.clone(), 23),
        (tx!(CancelAllUnfreezeV2Contract {}), nobody.clone(), 25),
        (tx!(UnfreezeAssetContract {}), nobody.clone(), 30),
    ];
    let count = cases.len();

    let assets = mem();
    let s = empty_state()
        .with_transaction_ret(mem())
        .with_governance_stores(mem(), mem(), mem(), mem(), assets.clone(), mem());
    let supply = |frozen_amount| tron_proto::asset_issue_contract::FrozenSupply { frozen_amount, frozen_days: 1 };
    let asset = tron_proto::AssetIssueContract {
        frozen_supply: vec![supply(10), supply(20)],
        ..Default::default()
    };
    tron_chainbase::AssetIssueV2Store::new(assets).put(1_000_001, &asset).unwrap();
    let issuer = tron_proto::Account { asset_issued_id: b"1000001".to_vec(), ..Default::default() };
    s.accounts.put(&tron_address(&owner_hex), &issuer).unwrap();

    let id = put_block(&s, 1, cases.iter().map(|(tx, ..)| tx.clone()).collect());
    put_results(&s, &id);
    let rets = s.transaction_ret.as_ref().unwrap();
    let mut ret = rets.get(1).unwrap().unwrap();
    for info in &mut ret.transactioninfo {
        info.unfreeze_amount = 21;
        info.withdraw_amount = 22;
        info.withdraw_expire_amount = 23;
        info.cancel_unfreeze_v2_amount = [("ENERGY".to_owned(), 12), ("BANDWIDTH".to_owned(), 13)].into();
        info.contract_address = third.clone();
    }
    rets.put(1, &ret).unwrap();
    s.dyn_props.save_latest_block_header_number(1);

    let block = ask(&s, "eth_getBlockByNumber", json!(["0x1", true])).await;
    let receipts = ask(&s, "eth_getBlockReceipts", json!(["0x1"])).await;
    for (i, (_, to, value)) in cases.iter().enumerate() {
        let tx = &block["transactions"][i];
        assert_eq!((&tx["from"], &tx["to"]), (&json!(owner_hex), to), "{i}");
        assert_eq!(tx["value"], json!(format!("0x{value:x}")), "{i}");
        assert_eq!(tx["nonce"], "0x0");
        assert!(tx.get("pqAuthSigList").is_none());
        let place = json!(["0x1", format!("0x{i:x}")]);
        assert_eq!(&ask(&s, "eth_getTransactionByBlockNumberAndIndex", place).await, tx);
        assert_eq!(&ask(&s, "eth_getTransactionByHash", json!([tx["hash"]])).await, tx);

        let receipt = &receipts[i];
        assert_eq!((&receipt["from"], &receipt["to"]), (&json!(owner_hex), to));
        // Only what creates a contract names one.
        let created = if i == 8 { json!(third_hex) } else { Value::Null };
        assert_eq!(receipt["contractAddress"], created, "{i}");
        assert_eq!(receipt["logs"][0]["blockTimestamp"], "0x6553f103");
    }
    assert_eq!(receipts.as_array().unwrap().len(), count);
}

#[tokio::test]
async fn post_quantum_signatures_are_listed() {
    let s = empty_state();
    let signature = tron_proto::PqAuthSig { scheme: 1, public_key: vec![1, 2], signature: vec![3] };
    put_block(&s, 1, vec![Transaction { pq_auth_sig: vec![signature], ..transaction(1) }]);
    let block = ask(&s, "eth_getBlockByNumber", json!(["0x1", true])).await;
    let tx = &block["transactions"][0];
    let listed = json!([{ "scheme": "FN_DSA_512", "publicKey": "0x0102", "signature": "0x03" }]);
    assert_eq!(tx["pqAuthSigList"], listed);
    assert_eq!((&tx["v"], &tx["from"]), (&json!("0x00"), &json!(format!("0x{}", "00".repeat(20)))));
}

#[tokio::test]
async fn a_node_tells_its_witness_and_the_last_block() {
    let (witnesses, own) = (mem(), tron_address(RICH));
    let s = empty_state().with_governance_stores(witnesses.clone(), mem(), mem(), mem(), mem(), mem());
    let id = put_block(&s, 1, vec![]);
    s.dyn_props.save_latest_block_header_number(1);
    let hash = format!("0x{}", hex::encode(id.as_bytes()));
    assert_eq!(ask(&s, "eth_getWork", json!([])).await, json!([hash, null, null]));

    let no_base = no(-32000, "etherbase must be explicitly specified");
    let store = tron_chainbase::WitnessStore::new(witnesses);
    let witness = |is_jobs| tron_proto::Witness { is_jobs, ..Default::default() };
    store.put(&own, &witness(true)).unwrap();
    assert_eq!(ask(&s, "eth_mining", json!([])).await, json!(false));
    assert_eq!(refused(&s, "eth_coinbase", json!([])).await, no_base);
    let s = s.with_own_witness(own);
    assert_eq!(ask(&s, "eth_mining", json!([])).await, json!(true));
    assert_eq!(ask(&s, "eth_coinbase", json!([])).await, format!("0x41{}", &RICH[2..]));
    store.put(&own, &witness(false)).unwrap();
    assert_eq!(ask(&s, "eth_mining", json!([])).await, json!(false));
}

/// What `buildTransaction` answers: the transaction, its contract's type and message.
async fn built(s: &RpcState, args: Value) -> (Value, String, Value) {
    let answer = ask(s, "buildTransaction", json!([args])).await;
    let tx = answer["transaction"].clone();
    let raw = hex::decode(tx["raw_data_hex"].as_str().unwrap()).unwrap();
    assert_eq!(tx["txID"], hex::encode(tron_crypto::hash::sha256(&raw)));
    let contract = &tx["raw_data"]["contract"][0];
    let kind = contract["type"].as_str().unwrap().to_owned();
    assert_eq!(contract["parameter"]["type_url"], format!("type.googleapis.com/protocol.{kind}"));
    let value = contract["parameter"]["value"].clone();
    (tx, kind, value)
}

#[tokio::test]
async fn build_transaction_chooses_the_contract_as_java_does() {
    let s = callable();
    s.dyn_props.put_long(b"ENERGY_FEE", 100);
    let bare = |address: &str| format!("41{}", &address[2..]);

    let transfer = json!({
        "from": RICH, "to": POOR, "value": "0x5", "permissionId": 2, "extraData": "0x6869",
    });
    let (tx, kind, value) = built(&s, transfer).await;
    assert_eq!(kind, "TransferContract");
    assert_eq!(value, json!({ "owner_address": bare(RICH), "to_address": bare(POOR), "amount": 5 }));
    assert_eq!(tx["raw_data"]["contract"][0]["Permission_id"], 2);
    assert_eq!((&tx["raw_data"]["data"], &tx["visible"]), (&json!("6869"), &json!(false)));
    assert_eq!(tx["raw_data"]["ref_block_bytes"], "0000");
    assert!(tx.get("signature").is_none() && tx["raw_data"].get("fee_limit").is_none());

    let tokens = json!({ "from": HOLDER, "to": RICH, "tokenId": 1000001, "tokenValue": "7", "value": "0x0" });
    let (_, kind, value) = built(&s, tokens).await;
    assert_eq!((kind.as_str(), &value["amount"]), ("TransferAssetContract", &json!(7)));
    assert_eq!(value["asset_name"], hex::encode("1000001"));

    // A call of a contract, also without data.
    let call = json!({ "from": RICH, "to": ANSWERS, "value": "0x5", "gas": "0x10" });
    let (tx, kind, value) = built(&s, call).await;
    assert_eq!((kind.as_str(), &tx["raw_data"]["fee_limit"]), ("TriggerSmartContract", &json!(1600)));
    let called = json!({ "owner_address": bare(RICH), "contract_address": bare(ANSWERS), "call_value": 5 });
    assert_eq!(value, called);
    let call = json!({ "from": RICH, "to": ANSWERS, "input": "0xabcd", "data": "ABCD", "visible": true });
    let (tx, _, value) = built(&s, call).await;
    assert_eq!((&value["data"], tx.get("visible")), (&json!("abcd"), None));
    assert!(value["contract_address"].as_str().unwrap().starts_with('T'));

    let abi = json!([{
        "type": "function", "name": "f", "stateMutability": "view",
        "inputs": [{ "name": "a", "type": "uint256", "internalType": "uint256" }],
    }]);
    let create = json!({
        "from": RICH, "data": "0x6001", "abi": abi.to_string(), "name": "x", "gas": "0x1",
        "consumeUserResourcePercent": 30, "originEnergyLimit": 9,
    });
    let (tx, kind, value) = built(&s, create).await;
    assert_eq!(kind, "CreateSmartContract");
    let entry = json!({
        "type": "Function", "name": "f", "stateMutability": "View",
        "inputs": [{ "name": "a", "type": "uint256" }],
    });
    let new_contract = json!({
        "origin_address": bare(RICH), "abi": { "entrys": [entry] }, "bytecode": "6001", "name": "x",
        "consume_user_resource_percent": 30, "origin_energy_limit": 9,
    });
    assert_eq!(value, json!({ "owner_address": bare(RICH), "new_contract": new_contract }));
    assert_eq!(tx["contract_address"].as_str().unwrap().len(), 42);
}

#[tokio::test]
async fn build_transaction_refuses_what_java_refuses() {
    let s = callable();
    s.dyn_props.put_long(b"ENERGY_FEE", 100);
    let conflict = "both \"data\" and \"input\" are set and not equal. \
                    Please use \"input\" to pass transaction call data";
    let sends = |to: &str, id: i64, value: i64| json!({ "from": HOLDER, "to": to, "tokenId": id, "tokenValue": value });
    for (args, code, message) in [
        (json!(null), -32602, "invalid params"),
        (json!({}), -32600, "invalid json request"),
        (json!({ "from": RICH }), -32600, "invalid json request"),
        (json!({ "from": RICH, "to": POOR, "data": "0x1234" }), -32600, "invalid json request"),
        (json!({ "from": RICH, "to": "0x1" }), -32602, "invalid address"),
        (json!({ "from": RICH, "to": ANSWERS, "data": "0x1", "input": "0x02" }), -32602, conflict),
        (json!({ "from": RICH, "to": ANSWERS, "gas": "5" }), -32602, "invalid param value: invalid hex number"),
        (
            json!({ "from": RICH, "to": ANSWERS, "gas": "0x7fffffffffffffff" }),
            -32602,
            "invalid gas: fee limit overflow",
        ),
        (json!({ "from": RICH, "data": "0x01", "abi": "[5" }), -32602, "invalid abi"),
        (json!({ "from": RICH, "data": "0x01", "abi": "[{\"type\":\"no\"}]" }), -32602, "invalid abi"),
        (
            json!({ "from": RICH, "data": "0x01", "consumeUserResourcePercent": 101 }),
            -32600,
            "percent must be >= 0 and <= 100",
        ),
        (json!({ "from": RICH, "to": RICH, "value": "0x1" }), -32600, "Cannot transfer TRX to yourself."),
        (sends(HOLDER, 1000001, 1), -32600, "Cannot transfer asset to yourself."),
        (sends(RICH, 1000001, 8), -32600, "assetBalance is not sufficient."),
        (sends(RICH, 1000002, 8), -32600, "assetBalance must be greater than 0."),
        (json!({ "tokenId": "x" }), -32602, "Failed to read method parameter at index 0"),
    ] {
        assert_eq!(refused(&s, "buildTransaction", json!([args])).await, no(code, message), "{args}");
    }
}

fn hash(id: &BlockId) -> String {
    format!("0x{}", hex::encode(id.as_bytes()))
}

fn transactions_of(s: &RpcState, id: &BlockId) -> Vec<String> {
    let ids = s.blocks.tx_ids_for(id, &s.blocks.get(id).unwrap());
    ids.iter().map(|id| format!("0x{}", hex::encode(id))).collect()
}

/// Another block of a height, which the node has only by its id.
fn put_side_block(s: &RpcState, num: i64, transactions: Vec<Transaction>, parent: &[u8]) -> BlockId {
    let in_chain = last(s, num);
    let id = put_block_after(s, num, transactions, parent, vec![0xbb; 32]);
    s.block_index.put(&in_chain).unwrap();
    id
}

fn several(count: i64, from: i64) -> Vec<Transaction> {
    (0..count).map(|i| transaction(from + i)).collect()
}

fn gone() -> (i64, String) {
    no(4444, "Pruned history unavailable")
}

#[tokio::test]
async fn a_side_block_has_no_results_and_is_not_given_those_of_the_chain() {
    let s = chain();
    let a9 = last(&s, 9);
    let others = put_side_block(&s, 9, several(9, 7000), &[7; 32]);
    let same = put_side_block(&s, 9, several(9, 900), &[8; 32]);
    assert_eq!(transactions_of(&s, &same), transactions_of(&s, &a9));
    for side in [others, same] {
        let side_hash = hash(&side);
        assert_eq!(refused(&s, "eth_getBlockReceipts", json!([side_hash])).await, gone());
        assert_eq!(refused(&s, "eth_getLogs", json!([{ "blockHash": side_hash }])).await, gone());
        // The block itself is told, with nothing of what its transactions would have used.
        let block = ask(&s, "eth_getBlockByHash", json!([side_hash, true])).await;
        assert_eq!((&block["hash"], &block["gasUsed"]), (&json!(side_hash), &json!("0x0")));
        for (i, id) in transactions_of(&s, &side).iter().enumerate() {
            let tx = &block["transactions"][i];
            assert_eq!((&tx["hash"], &tx["gas"], &tx["blockHash"]), (&json!(id), &json!("0x0"), &json!(side_hash)));
            let place = json!([side_hash, format!("0x{i:x}")]);
            assert_eq!(&ask(&s, "eth_getTransactionByBlockHashAndIndex", place).await, tx);
        }
    }
    let block = ask(&s, "eth_getBlockByHash", json!([hash(&a9), true])).await;
    assert_eq!((&block["gasUsed"], &block["transactions"][8]["gas"]), (&json!("0x2d"), &json!("0x9")));
    let receipts = ask(&s, "eth_getBlockReceipts", json!([hash(&a9)])).await;
    assert_eq!((receipts.as_array().unwrap().len(), &receipts[8]["blockHash"]), (9, &json!(hash(&a9))));
}

/// Nothing the node says is of two blocks: the transactions of an answer are those
/// of the block it names, and what they used is what they used there.
async fn assert_of_one_block(s: &RpcState, blocks: &[(BlockId, i64)]) {
    let of = |hash: &Value| blocks.iter().find(|(id, _)| *hash == json!(self::hash(id))).unwrap();
    let gas = |more: i64, place: usize| json!(format!("0x{:x}", more + place as i64 + 1));
    let mut asked = vec![json!("0x9")];
    asked.extend(blocks.iter().map(|(id, _)| json!(hash(id))));
    for block in asked {
        let receipts = ask(s, "eth_getBlockReceipts", json!([block])).await;
        for (i, receipt) in receipts.as_array().into_iter().flatten().enumerate() {
            let (id, more) = of(&receipt["blockHash"]);
            assert_eq!(receipt["transactionHash"], json!(transactions_of(s, id)[i]), "{block}");
            assert_eq!(receipt["gasUsed"], gas(*more, i), "{block}");
        }
    }
    for (id, more) in blocks {
        for (i, tx) in transactions_of(s, id).iter().enumerate() {
            let receipt = ask(s, "eth_getTransactionReceipt", json!([tx])).await;
            if !receipt.is_null() {
                let (id, more) = of(&receipt["blockHash"]);
                assert_eq!((&transactions_of(s, id)[i], &receipt["gasUsed"]), (tx, &gas(*more, i)));
            }
            let told = ask(s, "eth_getTransactionByHash", json!([tx])).await;
            if !told.is_null() && told["gas"] != "0x0" {
                let (id, more) = of(&told["blockHash"]);
                assert_eq!((&transactions_of(s, id)[i], &told["gas"]), (tx, &gas(*more, i)));
            }
        }
        let block = ask(s, "eth_getBlockByHash", json!([hash(id), true])).await;
        for (i, tx) in block["transactions"].as_array().unwrap().iter().enumerate() {
            assert!(tx["gas"] == "0x0" || tx["gas"] == gas(*more, i), "{tx}");
        }
    }
    let mut filters = vec![json!({ "fromBlock": "0x9", "toBlock": "0x9" })];
    filters.extend(blocks.iter().map(|(id, _)| json!({ "blockHash": hash(id) })));
    for filter in filters {
        let logs = ask(s, "eth_getLogs", json!([filter])).await;
        for log in logs.as_array().into_iter().flatten() {
            let (id, _) = of(&log["blockHash"]);
            assert!(transactions_of(s, id).contains(&log["transactionHash"].as_str().unwrap().to_owned()), "{filter}");
        }
    }
}

#[tokio::test]
async fn an_answer_in_the_middle_of_a_change_of_branch_is_of_one_block() {
    // There and back, and by the way the results of either block under the name of
    // the other, as a node stopped in between may have left them.
    let results = mem();
    let s = chain_in(mem(), results.clone());
    let a = (last(&s, 9), 0);
    let b = (put_side_block(&s, 9, several(9, 7000), &[7; 32]), 50);
    let blocks = [a, b];
    for (from, to) in [(a, b), (b, a)] {
        let whole = ask(&s, "eth_getBlockReceipts", json!(["0x9"])).await;
        assert_eq!(whole[8]["blockHash"], hash(&from.0));
        assert_of_one_block(&s, &blocks).await;

        put_results_with(&s, &to.0, to.1);
        assert_of_one_block(&s, &blocks).await;
        for id in transactions_of(&s, &to.0) {
            assert_eq!(ask(&s, "eth_getTransactionReceipt", json!([id])).await, Value::Null);
        }
        let not_yet = refused(&s, "eth_getLogs", json!([{ "fromBlock": "0x9" }])).await;
        assert_eq!(not_yet.0, -32000, "{}", not_yet.1);

        results.delete(&9i64.to_be_bytes()).unwrap();
        assert_of_one_block(&s, &blocks).await;
        s.block_index.put(&to.0).unwrap();
        assert_of_one_block(&s, &blocks).await;
        assert_eq!(refused(&s, "eth_getLogs", json!([{ "fromBlock": "0x9" }])).await, not_yet);

        put_results_with(&s, &to.0, to.1);
        assert_of_one_block(&s, &blocks).await;
        let whole = ask(&s, "eth_getBlockReceipts", json!(["0x9"])).await;
        assert_eq!((whole.as_array().unwrap().len(), &whole[8]["blockHash"]), (9, &json!(hash(&to.0))));
        assert_eq!(refused(&s, "eth_getBlockReceipts", json!([hash(&from.0)])).await, gone());
    }
    // The same transactions in a block of another height or time.
    let kept = s.transaction_ret.as_ref().unwrap();
    let whole = kept.get(9).unwrap().unwrap();
    for (height, time) in [(1, 0), (0, 3000)] {
        let mut other = whole.clone();
        other.transactioninfo[8].block_number += height;
        other.transactioninfo[8].block_time_stamp += time;
        kept.put(9, &other).unwrap();
        let told = refused(&s, "eth_getBlockReceipts", json!(["0x9"])).await;
        assert_eq!(told.0, -32000, "{height} {time}: {}", told.1);
    }
}

type Change = Box<dyn FnOnce() + Send>;

/// A store that lets something happen just before one of its reads.
struct Interrupted {
    rows: Arc<dyn KvBackend>,
    after: std::sync::Mutex<Option<(usize, Change)>>,
}

impl Interrupted {
    fn new() -> Arc<Self> {
        Arc::new(Self { rows: mem(), after: std::sync::Mutex::new(None) })
    }
}

impl KvBackend for Interrupted {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        let mut after = self.after.lock().unwrap();
        let due = after.as_ref().is_some_and(|(reads, _)| *reads == 0);
        let change = if due { after.take() } else { None };
        if let Some((reads, _)) = after.as_mut() {
            *reads -= 1;
        }
        drop(after);
        if let Some((_, change)) = change {
            change();
        }
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.delete(key)
    }
}

#[tokio::test]
async fn a_branch_that_changes_during_an_answer_is_not_mixed_with_the_other() {
    let mut changed = 0;
    for at in 0..24 {
        for in_results in [false, true] {
            for (method, params) in [
                ("eth_getBlockReceipts", json!(["0x9"])),
                ("eth_getBlockByNumber", json!(["0x9", true])),
                ("eth_getLogs", json!([{ "fromBlock": "0x8" }])),
            ] {
                let (index, results) = (Interrupted::new(), Interrupted::new());
                let s = chain_in(index.clone(), results.clone());
                let a = [last(&s, 8), last(&s, 9)];
                let b8 = put_side_block(&s, 8, several(8, 7000), last(&s, 7).as_bytes());
                let b = [b8, put_side_block(&s, 9, several(9, 8000), b8.as_bytes())];
                let to = s.clone();
                let change: Change = Box::new(move || {
                    for id in b {
                        to.block_index.put(&id).unwrap();
                        put_results(&to, &id);
                    }
                });
                let store = if in_results { &results } else { &index };
                *store.after.lock().unwrap() = Some((at, change));

                let answer = ask(&s, method, params).await;
                let left = store.after.lock().unwrap().is_some();
                changed += usize::from(!left);
                let list = match method {
                    "eth_getBlockByNumber" => answer["transactions"].as_array(),
                    _ => answer.as_array(),
                };
                let list = list.unwrap_or_else(|| panic!("{method} {at}: {answer}"));
                let named = |branch: &[BlockId; 2]| list.iter().all(|item| {
                    let block = branch.iter().find(|id| item["blockHash"] == hash(id));
                    let tx = item.get("transactionHash").unwrap_or(&item["hash"]);
                    block.is_some_and(|id| transactions_of(&s, id).iter().any(|id| tx == id))
                });
                assert!(named(&a) || named(&b), "{method} {at} {in_results}: {answer}");
                assert_eq!(list.len(), if method == "eth_getLogs" { 2 * (8 + 9) } else { 9 }, "{method} {at}");
                if method == "eth_getBlockByNumber" {
                    assert_eq!(answer["gasUsed"], "0x2d", "{at} {in_results}");
                }
            }
        }
    }
    assert!(changed > 20, "the branch has changed during {changed} answers");
}

/// The chain has `id` at its height now, and `more` is the Energy of its results: as
/// the node does it when another block was there.
fn rename(s: &RpcState, results: &dyn KvBackend, id: &BlockId, more: i64) {
    s.filters.block_renamed();
    results.delete(&(id.num() as i64).to_be_bytes()).unwrap();
    s.block_index.put(id).unwrap();
    put_results_with(s, id, more);
}

#[tokio::test]
async fn a_branch_that_goes_and_comes_back_during_an_answer_leaves_nothing_of_the_other() {
    let mut there_and_back = 0;
    // It goes before one read of the results and is back before a read of the index.
    for (at, back) in (0..6).flat_map(|at| (0..4).map(move |back| (at, back))) {
        for method in ["eth_getBlockByHash", "eth_getBlockReceipts", "eth_getTransactionReceipt", "eth_getLogs"] {
            let (index, results) = (Interrupted::new(), Interrupted::new());
            let s = chain_in(index.clone(), results.clone());
            let a = [last(&s, 8), last(&s, 9)];
            // The same transactions at the same time, after another block.
            let b8 = put_side_block(&s, 8, several(8, 800), &[8; 32]);
            let b = [b8, put_side_block(&s, 9, several(9, 900), b8.as_bytes())];
            assert_eq!(transactions_of(&s, &a[1]), transactions_of(&s, &b[1]));
            let (to, of_index, rows) = (s.clone(), index.clone(), results.rows.clone());
            let change: Change = Box::new(move || {
                b.iter().for_each(|id| rename(&to, &*rows, id, 100));
                let undo: Change = Box::new(move || a.iter().for_each(|id| rename(&to, &*rows, id, 0)));
                *of_index.after.lock().unwrap() = Some((back, undo));
            });
            *results.after.lock().unwrap() = Some((at, change));

            let nine = json!(hash(&a[1]));
            let params = match method {
                "eth_getBlockByHash" => json!([nine, true]),
                "eth_getBlockReceipts" => json!(["0x9"]),
                "eth_getTransactionReceipt" => json!([transactions_of(&s, &a[1])[4]]),
                _ => json!([{ "fromBlock": "0x8" }]),
            };
            let answer = ask(&s, method, params).await;
            let whole = results.after.lock().unwrap().is_none() && index.after.lock().unwrap().is_none();
            there_and_back += usize::from(whole);
            // B is told only as long as it was there.
            let check = |receipt: &Value, of_a: i64| {
                let more = if receipt["blockHash"] == nine { 0 } else { 100 };
                assert_eq!(receipt["gasUsed"], json!(format!("0x{:x}", of_a + more)), "{method} {at} {back}: {answer}");
            };
            match method {
                "eth_getBlockByHash" => {
                    let used = &answer["gasUsed"];
                    assert!(*used == "0x2d" || (!whole && *used == "0x0"), "{at} {back}: {used}");
                }
                "eth_getBlockReceipts" => {
                    let receipts = answer.as_array().unwrap_or_else(|| panic!("{at} {back}: {answer}"));
                    receipts.iter().zip(1..).for_each(|(receipt, place)| check(receipt, place));
                }
                "eth_getTransactionReceipt" => check(&answer, 5),
                _ => {
                    let logs = answer.as_array().unwrap_or_else(|| panic!("{at} {back}: {answer}"));
                    let of = |branch: &[BlockId; 2]| {
                        logs.iter().all(|log| branch.iter().any(|id| log["blockHash"] == hash(id)))
                    };
                    assert!(logs.len() == 2 * (8 + 9) && (of(&a) || of(&b)), "{at} {back}: {answer}");
                }
            }
        }
    }
    assert!(there_and_back >= 8, "during {there_and_back} answers");
}

/// An old database has results by transaction, and those of a block that has left the
/// chain may still be among them.
#[tokio::test]
async fn results_kept_by_transaction_are_not_taken_for_those_of_another_block() {
    let (history, results) = (mem(), mem());
    let s = chain_in(mem(), results.clone()).with_tx_history(history.clone());
    let b = put_side_block(&s, 9, several(9, 900), &[8; 32]);
    for num in [6, 9] {
        for info in s.transaction_ret.as_ref().unwrap().get(num).unwrap().unwrap().transactioninfo {
            history.put(&info.id, &prost::Message::encode_to_vec(&info)).unwrap();
        }
        results.delete(&num.to_be_bytes()).unwrap();
    }
    s.block_index.put(&b).unwrap();
    for block in ["0x9".to_owned(), hash(&b)] {
        let told = refused(&s, "eth_getBlockReceipts", json!([block])).await;
        assert_eq!(told.0, -32000, "{}", told.1);
    }
    let block = ask(&s, "eth_getBlockByNumber", json!(["0x9", true])).await;
    assert_eq!((&block["hash"], &block["gasUsed"]), (&json!(hash(&b)), &json!("0x0")));
    // No other block will ever be at the height of a final one.
    assert_eq!(ask(&s, "eth_getBlockReceipts", json!(["0x6"])).await.as_array().unwrap().len(), 6);

    put_results_with(&s, &b, 100);
    let receipts = ask(&s, "eth_getBlockReceipts", json!(["0x9"])).await;
    assert_eq!((&receipts[0]["blockHash"], &receipts[0]["gasUsed"]), (&json!(hash(&b)), &json!("0x65")));
}

#[tokio::test]
async fn a_filter_made_for_a_block_stays_with_that_block() {
    let s = chain();
    let nine = last(&s, 9);
    let a10 = apply(&s, 10, vec![transaction(5000)], nine);
    let b10 = put_side_block(&s, 10, vec![transaction(6000)], nine.as_bytes());
    let of_a = ask(&s, "eth_newFilter", json!([{ "blockHash": hash(&a10) }])).await;
    let of_b = ask(&s, "eth_newFilter", json!([{ "blockHash": hash(&b10) }])).await;
    let logs = |id: BlockId, gone: bool| ["0x0", "0x1"].map(|n| (json!(hash(&id)), json!(n), gone)).to_vec();
    let found = |logs: Value| -> Vec<Value> {
        logs.as_array().unwrap().iter().map(|log| log["blockHash"].clone()).collect()
    };
    assert_eq!(found(ask(&s, "eth_getFilterLogs", json!([of_a])).await), vec![json!(hash(&a10)); 2]);
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([of_b])).await, gone());

    let becomes_last = |id: BlockId| {
        s.block_index.put(&id).unwrap();
        put_results(&s, &id);
        let infos = s.transaction_ret.as_ref().unwrap().get(10).unwrap().unwrap().transactioninfo;
        s.filters.block_applied(id, nine.as_bytes(), infos);
    };
    becomes_last(b10);
    assert_eq!(log_changes(&s, &of_a).await, logs(a10, true));
    assert_eq!(log_changes(&s, &of_b).await, logs(b10, false));
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([of_a])).await, gone());
    assert_eq!(found(ask(&s, "eth_getFilterLogs", json!([of_b])).await), vec![json!(hash(&b10)); 2]);

    becomes_last(a10);
    assert_eq!(log_changes(&s, &of_a).await, logs(a10, false));
    assert_eq!(log_changes(&s, &of_b).await, logs(b10, true));
    assert_eq!(found(ask(&s, "eth_getFilterLogs", json!([of_a])).await), vec![json!(hash(&a10)); 2]);
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([of_b])).await, gone());
}

#[tokio::test]
async fn logs_are_of_every_block_of_the_range_or_of_none() {
    let results = mem();
    let s = chain_in(mem(), results.clone());
    let range = json!([{ "fromBlock": "0x7", "toBlock": "0x9" }]);
    let filter = ask(&s, "eth_newFilter", range.clone()).await;
    let of_eight = ask(&s, "eth_newFilter", json!([{ "blockHash": hash(&last(&s, 8)) }])).await;
    assert_eq!(logs(&s, "eth_getFilterLogs", json!([filter])).await.len(), 2 * (7 + 8 + 9));

    let key = 8i64.to_be_bytes();
    let row = results.get(&key).unwrap().unwrap();
    results.delete(&key).unwrap();
    for (method, params) in [
        ("eth_getLogs", json!([{ "fromBlock": "0x8", "toBlock": "0x8" }])),
        ("eth_getLogs", range.clone()),
        ("eth_getLogs", json!([{ "fromBlock": "0x7" }])),
        ("eth_getFilterLogs", json!([filter])),
        ("eth_getFilterLogs", json!([of_eight])),
        ("eth_getBlockReceipts", json!(["0x8"])),
    ] {
        assert_eq!(refused(&s, method, params.clone()).await, gone(), "{method} {params}");
    }
    // A list that is too short.
    let mut short = s.transaction_ret.as_ref().unwrap().get(9).unwrap().unwrap();
    short.transactioninfo.truncate(7);
    s.transaction_ret.as_ref().unwrap().put(8, &short).unwrap();
    let message = "TransactionList size mismatch: block has 8 transactions, but transactionInfoList has 7";
    assert_eq!(refused(&s, "eth_getLogs", range.clone()).await, no(-32000, message));
    // As many results, of other transactions.
    short.transactioninfo.push(short.transactioninfo[0].clone());
    s.transaction_ret.as_ref().unwrap().put(8, &short).unwrap();
    assert_eq!(refused(&s, "eth_getLogs", range.clone()).await, gone());
    results.put(&key, &row).unwrap();
    assert_eq!(logs(&s, "eth_getLogs", range.clone()).await.len(), 2 * (7 + 8 + 9));

    // The block itself is deleted.
    s.blocks.delete(&last(&s, 8)).unwrap();
    s.block_index.delete(8).unwrap();
    assert_eq!(refused(&s, "eth_getLogs", range).await, gone());
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([filter])).await, gone());
    assert_eq!(refused(&s, "eth_getFilterLogs", json!([of_eight])).await, gone());
}

#[tokio::test]
async fn an_empty_block_is_no_gap() {
    let s = chain();
    let empty = put_block(&s, 10, vec![]);
    let id = put_block(&s, 11, vec![transaction(1)]);
    put_results(&s, &id);
    s.dyn_props.save_latest_block_header_number(11);
    assert_eq!(logs(&s, "eth_getLogs", json!([{ "fromBlock": "0x9" }])).await.len(), 2 * (9 + 1));
    for name in ["0xa".to_owned(), hash(&empty)] {
        assert_eq!(ask(&s, "eth_getBlockReceipts", json!([name])).await, json!([]));
    }
    assert_eq!(ask(&s, "eth_getLogs", json!([{ "blockHash": hash(&empty) }])).await, json!([]));
}

/// A store one row of which cannot be read.
struct Broken {
    rows: Arc<dyn KvBackend>,
    row: std::sync::Mutex<Option<Vec<u8>>>,
}

impl KvBackend for Broken {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        if self.row.lock().unwrap().as_deref() == Some(key) {
            return Err(tron_chainbase::KvError::Backend("a bad sector".into()));
        }
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.delete(key)
    }
}

#[tokio::test]
async fn a_row_that_cannot_be_read_is_an_error_and_no_gap() {
    let broken = || Arc::new(Broken { rows: mem(), row: std::sync::Mutex::new(None) });
    let (index, results) = (broken(), broken());
    let s = chain_in(index.clone(), results.clone());
    let filter = ask(&s, "eth_newFilter", json!([{ "fromBlock": "0x7" }])).await;
    let tx = transactions_of(&s, &last(&s, 8))[0].clone();
    let props = broken();
    let mut other = s.clone();
    other.dyn_props = Arc::new(tron_chainbase::DynamicPropertiesStore::new(props.clone()));
    other.dyn_props.save_latest_block_header_number(9);
    other.dyn_props.save_latest_solidified_block_num(6);
    let whole = logs(&other, "eth_getLogs", json!([{ "fromBlock": "0x7" }])).await;
    for (row, asked) in [
        (
            "latest_block_header_number",
            vec![
                ("eth_blockNumber", json!([])),
                ("eth_getBlockByNumber", json!(["latest", false])),
                ("eth_getBlockReceipts", json!(["0x8"])),
                ("eth_getTransactionByHash", json!([tx])),
                ("eth_newFilter", json!([{}])),
                ("eth_getLogs", json!([{ "fromBlock": "0x7" }])),
            ],
        ),
        (
            "LATEST_SOLIDIFIED_BLOCK_NUM",
            vec![
                ("eth_getBlockByNumber", json!(["finalized", false])),
                ("eth_getLogs", json!([{ "fromBlock": "0x7" }])),
            ],
        ),
    ] {
        *props.row.lock().unwrap() = Some(row.as_bytes().to_vec());
        for (method, params) in asked {
            let (code, message) = refused(&other, method, params).await;
            assert!(code == -32603 && message.contains("a bad sector"), "{method}: {code} {message}");
        }
        *props.row.lock().unwrap() = None;
    }
    assert_eq!(logs(&other, "eth_getLogs", json!([{ "fromBlock": "0x7" }])).await, whole);
    for store in [index, results] {
        *store.row.lock().unwrap() = Some(8i64.to_be_bytes().to_vec());
        for (method, params) in [
            ("eth_getLogs", json!([{ "fromBlock": "0x7" }])),
            ("eth_getFilterLogs", json!([filter])),
            ("eth_getBlockReceipts", json!(["0x8"])),
            ("eth_getBlockByNumber", json!(["0x8", false])),
            ("eth_getTransactionReceipt", json!([tx])),
        ] {
            let (code, message) = refused(&s, method, params).await;
            assert!(code == -32603 && message.contains("a bad sector"), "{method}: {code} {message}");
        }
        *store.row.lock().unwrap() = None;
    }
}

#[tokio::test]
async fn results_kept_by_transaction_have_their_places_in_the_block() {
    let history = mem();
    let s = empty_state().with_tx_history(history.clone());
    let id = put_block(&s, 1, several(3, 100));
    put_block(&s, 2, vec![]);
    s.dyn_props.save_latest_block_header_number(2);
    s.dyn_props.save_latest_solidified_block_num(1);
    let ids = s.blocks.tx_ids_for(&id, &s.blocks.get(&id).unwrap());
    for (tx, place) in ids.iter().zip(1..) {
        let log = Log { address: vec![place; 20], ..Default::default() };
        let info = TransactionInfo {
            id: tx.to_vec(),
            block_number: 1,
            block_time_stamp: 1_700_000_003_000,
            log: vec![log],
            ..Default::default()
        };
        history.put(tx, &prost::Message::encode_to_vec(&info)).unwrap();
    }
    let all = json!([{ "fromBlock": "0x1" }]);
    let second = json!([format!("0x{}", hex::encode(ids[1]))]);
    let receipt = ask(&s, "eth_getTransactionReceipt", second.clone()).await;
    assert_eq!((&receipt["transactionIndex"], &receipt["logs"][0]["logIndex"]), (&json!("0x1"), &json!("0x1")));
    let found = places(&[("0x1", "0x0", "0x0"), ("0x1", "0x1", "0x1"), ("0x1", "0x2", "0x2")]);
    assert_eq!(logs(&s, "eth_getLogs", all.clone()).await, found);

    // Without the first nobody can tell the numbers of the others' logs.
    history.delete(&ids[0]).unwrap();
    assert_eq!(ask(&s, "eth_getTransactionReceipt", second).await, Value::Null);
    assert_eq!(refused(&s, "eth_getBlockReceipts", json!(["0x1"])).await, gone());
    assert_eq!(refused(&s, "eth_getLogs", all).await, gone());
}

#[tokio::test]
async fn changes_that_cannot_be_told_are_told_the_next_time() {
    let results = mem();
    let s = chain_in(mem(), results.clone());
    let filter = ask(&s, "eth_newFilter", json!([{}])).await;
    let mut parent = last(&s, 9);
    // So many that the results of the first are not in memory any more.
    for num in 10..=120 {
        parent = apply(&s, num, vec![transaction(num)], parent);
    }
    let key = 10i64.to_be_bytes();
    let row = results.get(&key).unwrap().unwrap();
    results.delete(&key).unwrap();
    for _ in 0..2 {
        assert_eq!(refused(&s, "eth_getFilterChanges", json!([filter])).await, gone());
    }
    results.put(&key, &row).unwrap();
    assert_eq!(logs(&s, "eth_getFilterChanges", json!([filter])).await.len(), 2 * 111);
    assert_eq!(logs(&s, "eth_getFilterChanges", json!([filter])).await, vec![]);
}

/// java's `head - revokingStore.size()`: a layer for every block since the start,
/// and never more than reach down to the last final block.
#[tokio::test]
async fn a_sync_begins_where_the_layers_of_java_begin() {
    let start = |s: RpcState| s.with_pubsub(tron_rpc::PubSubBroker::new_arc());
    let metrics = Arc::new(tron_rpc::metrics::Metrics::new());
    metrics.set_active_peers(1);
    let s = start(chain().with_metrics(metrics));
    async fn begins(s: &RpcState) -> Value {
        ask(s, "eth_syncing", json!([])).await["startingBlock"].clone()
    }
    assert_eq!(begins(&s).await, "0x9", "no layer yet, whatever is final");
    let mut parent = last(&s, 9);
    for (num, solid, begin) in [
        (10, 7, "0x9"),
        (11, 11, "0x9"),
        // The layers are cut as the final block before this one lets them.
        (12, 12, "0xa"),
        (13, 12, "0xb"),
        (14, 12, "0xb"),
    ] {
        s.dyn_props.save_latest_solidified_block_num(solid);
        parent = apply(&s, num, vec![], parent);
        assert_eq!(begins(&s).await, begin, "{num}");
    }
    // Another branch takes layers away with the blocks and puts others there.
    let b14 = apply(&s, 14, vec![transaction(1)], last(&s, 13));
    assert_eq!(begins(&s).await, "0xb");
    apply(&s, 15, vec![], b14);
    assert_eq!(begins(&s).await, "0xb");
    assert_eq!(begins(&start(s)).await, "0xf", "a node that has just started");
}

#[tokio::test]
async fn a_start_that_cannot_be_read_is_an_error_until_it_can() {
    let props = Arc::new(Broken { rows: mem(), row: std::sync::Mutex::new(None) });
    let head = b"latest_block_header_number".to_vec();
    tron_chainbase::DynamicPropertiesStore::new(props.clone()).save_latest_block_header_number(9);
    *props.row.lock().unwrap() = Some(head);
    let metrics = Arc::new(tron_rpc::metrics::Metrics::new());
    metrics.set_active_peers(1);
    let s = RpcState::new(mem(), mem(), mem(), mem(), props.clone(), MAINNET_CHAIN_ID).with_metrics(metrics);
    let (code, message) = refused(&s, "eth_syncing", json!([])).await;
    assert!(code == -32603 && message.contains("a bad sector"), "{code} {message}");
    *props.row.lock().unwrap() = None;
    assert_eq!(ask(&s, "eth_syncing", json!([])).await["startingBlock"], "0x9");
}

/// A store that counts its reads.
#[derive(Default)]
struct Counted(MemBackend, std::sync::atomic::AtomicUsize);

impl Counted {
    /// The reads since the last time.
    fn reads(&self) -> usize {
        self.1.swap(0, std::sync::atomic::Ordering::SeqCst)
    }
}

impl KvBackend for Counted {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.0.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
}

/// The block, the ids of its transactions and its length come with one read of its row, and what
/// is answered is what the row says.
#[tokio::test]
async fn a_block_is_read_once_for_an_answer() {
    let rows = Arc::new(Counted::default());
    let whole = chain();
    let mut s = whole.clone();
    s.blocks = Arc::new(tron_chainbase::BlockStore::new(rows.clone()));
    for num in 0..10 {
        let id = last(&whole, num);
        s.blocks.put_raw(&id, &whole.blocks.get_raw(&id).unwrap()).unwrap();
    }
    let six = last(&s, 6);
    let tx = transactions_of(&whole, &six)[2].clone();
    let id = json!(hash(&six));
    let mut wrong = Vec::new();
    for (method, params, blocks) in [
        ("eth_getBlockByNumber", json!(["0x6", true]), 1),
        ("eth_getBlockByNumber", json!(["0x6", false]), 1),
        ("eth_getBlockByHash", json!([id, true]), 1),
        ("eth_getTransactionByHash", json!([tx]), 1),
        ("eth_getTransactionByBlockNumberAndIndex", json!(["0x6", "0x2"]), 1),
        ("eth_getTransactionByBlockHashAndIndex", json!([id, "0x2"]), 1),
        ("eth_getBlockReceipts", json!(["0x6"]), 1),
        ("eth_getTransactionReceipt", json!([tx]), 1),
        ("getNowBlock", json!([]), 1),
        ("getBlock", json!(["6", true]), 1),
        ("getBlockByNum", json!([6]), 1),
        ("getBlockById", json!([id]), 1),
        ("getBlockByLimitNext", json!([3, 6]), 3),
        ("getBlockByLatestNum", json!([2]), 2),
        ("getNowBlockSolidity", json!([]), 1),
        ("getBlockByNumSolidity", json!([6]), 1),
    ] {
        rows.reads();
        let answer = ask(&s, method, params.clone()).await;
        let reads = rows.reads();
        assert!(!answer.is_null() && answer.get("error").is_none(), "{method}: {answer}");
        assert_eq!(answer, ask(&whole, method, params.clone()).await, "{method}");
        if reads != blocks {
            wrong.push(format!("{method} {params}: {reads} reads"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
