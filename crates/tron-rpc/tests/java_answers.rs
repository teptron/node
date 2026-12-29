//! The answers of `/wallet` in java-tron's form: its names, what it leaves out,
//! addresses without `0x` or in Base58 as asked.
use std::sync::Arc;

use serde_json::{json, Value};
use tron_chainbase::{DelegatedResourceStore, KvBackend, MemBackend};
use tron_crypto::address::Address;
use tron_proto::{DelegatedResource, DelegatedResourceAccountIndex, Message as _};
use tron_rpc::{state::CommittedReadGate, RpcState};

const A: [u8; 21] = [0x41; 21];
const B: [u8; 21] = {
    let mut b = [0xbb; 21];
    b[0] = 0x41;
    b
};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
fn base58(address: [u8; 21]) -> String {
    tron_crypto::base58check::encode_address(&Address::from_raw(address))
}
async fn ask(state: &RpcState, path: &str, body: Value) -> Value {
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let request = axum::http::Request::post(path)
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let response = tron_rpc::http_rest::router(state.clone()).oneshot(request).await.unwrap();
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn delegations_have_javas_names_and_no_zeros() {
    let delegated = mem();
    let index = mem();
    let store = DelegatedResourceStore::new(delegated.clone());
    let (a, b) = (Address::from_raw(A), Address::from_raw(B));
    let row = DelegatedResource {
        from: A.to_vec(),
        to: B.to_vec(),
        frozen_balance_for_energy: 5,
        ..Default::default()
    };
    store.put_raw(&DelegatedResourceStore::v2_unlocked_key(&a, &b), &row).unwrap();
    store.put_raw(&DelegatedResourceStore::v1_key(&a, &b), &row).unwrap();
    for prefix in [tron_chainbase::V1_FROM_PREFIX, tron_chainbase::V2_FROM_PREFIX] {
        let to = DelegatedResourceAccountIndex { account: B.to_vec(), timestamp: 9, ..Default::default() };
        index.put(&[&[prefix][..], &A, &B].concat(), &to.encode_to_vec()).unwrap();
    }
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1)
        .with_governance_stores(mem(), mem(), delegated, mem(), mem(), mem())
        .with_delegated_resource_account_index(index);
    let (hex_a, hex_b) = (hex::encode(A), hex::encode(B));
    for version in ["", "v2"] {
        let path = format!("/wallet/getdelegatedresource{version}");
        let asked = ask(&state, &path, json!({"fromAddress": hex_a, "toAddress": hex_b})).await;
        assert_eq!(
            asked,
            json!({"delegatedResource": [{"from": hex_a, "to": hex_b, "frozen_balance_for_energy": 5}]})
        );
        let body = json!({"fromAddress": base58(A), "toAddress": base58(B), "visible": true});
        assert_eq!(
            ask(&state, &path, body).await,
            json!({"delegatedResource": [{"from": base58(A), "to": base58(B), "frozen_balance_for_energy": 5}]})
        );
        let none = json!({"fromAddress": hex_b, "toAddress": hex_a});
        assert_eq!(ask(&state, &path, none).await, json!({}));

        let path = format!("/wallet/getdelegatedresourceaccountindex{version}");
        assert_eq!(
            ask(&state, &path, json!({"value": hex_a})).await,
            json!({"account": hex_a, "toAccounts": [hex_b]})
        );
        assert_eq!(
            ask(&state, &path, json!({"value": base58(A), "visible": true})).await,
            json!({"account": base58(A), "toAccounts": [base58(B)]})
        );
        assert_eq!(ask(&state, &path, json!({"value": hex_b})).await, json!({"account": hex_b}));
    }
}

/// Three blocks: the first without a transaction and with the number zero, a
/// transfer in the second, a deployment in the third.
fn chain() -> (RpcState, Vec<String>, Vec<[u8; 32]>) {
    use tron_proto::transaction::{contract::ContractType, Contract, Raw, Result as Ret};
    let transfer = tron_proto::TransferContract { owner_address: A.to_vec(), to_address: B.to_vec(), amount: 5 };
    let create = tron_proto::CreateSmartContract {
        owner_address: A.to_vec(),
        new_contract: Some(tron_proto::SmartContract { name: "Coin".into(), ..Default::default() }),
        ..Default::default()
    };
    let transaction = |kind: ContractType, value: Vec<u8>| tron_proto::Transaction {
        raw_data: Some(Raw {
            contract: vec![Contract {
                r#type: kind as i32,
                parameter: Some(prost_types::Any {
                    type_url: format!("type.googleapis.com/protocol.{}", kind.as_str_name()),
                    value,
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        signature: vec![vec![7]],
        ret: vec![Ret { contract_ret: 1, ..Default::default() }],
        ..Default::default()
    };
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1);
    let (mut ids, mut txids) = (Vec::new(), Vec::new());
    for (number, txs) in [
        vec![],
        vec![transaction(ContractType::TransferContract, transfer.encode_to_vec())],
        vec![transaction(ContractType::CreateSmartContract, create.encode_to_vec())],
    ]
    .into_iter()
    .enumerate()
    {
        let number = number as i64;
        for tx in &txs {
            let id = tron_types::tx_id(tx).unwrap();
            state.transactions.put_block_ref(&id, number).unwrap();
            txids.push(id);
        }
        let block = tron_proto::Block {
            transactions: txs,
            block_header: Some(tron_proto::BlockHeader {
                raw_data: Some(tron_proto::block_header::Raw { number, timestamp: 9, ..Default::default() }),
                ..Default::default()
            }),
        };
        let mut id = [0x77; 32];
        id[..8].copy_from_slice(&number.to_be_bytes());
        let id = tron_types::BlockId::from_raw(id);
        state.blocks.put(&id, &block).unwrap();
        state.block_index.put(&id).unwrap();
        ids.push(hex::encode(id.as_bytes()));
        state.dyn_props.save_latest_block_header_number(number);
    }
    (state, ids, txids)
}

fn transfer_json(txid: &[u8; 32], owner: String, to: String, raw: &str) -> Value {
    json!({
        "ret": [{"contractRet": "SUCCESS"}],
        "signature": ["07"],
        "txID": hex::encode(txid),
        "raw_data": {"contract": [{
            "parameter": {
                "value": {"amount": 5, "owner_address": owner, "to_address": to},
                "type_url": "type.googleapis.com/protocol.TransferContract",
            },
            "type": "TransferContract",
        }]},
        "raw_data_hex": raw,
    })
}

/// Puts a transaction with a field this node does not know into block 1. Its id is
/// that of the bytes it was signed with, also those of this field.
fn put_unknown_field(state: &RpcState) -> [u8; 32] {
    // `ref_block_bytes`, and the unknown field 20 with the number 3.
    let raw = [0x0a, 2, 0xab, 0xcd, 0xa0, 0x01, 0x03];
    let block = [&[0x0a, 9, 0x0a, 7][..], &raw].concat();
    state.blocks.put_raw(&state.block_index.get(1).unwrap(), &block).unwrap();
    tron_crypto::hash::sha256(&raw)
}

/// A database without results by block has them by transaction.
#[tokio::test]
async fn results_kept_by_transaction_are_found_by_the_block() {
    let state = chain().0.with_tx_history(mem());
    let txid = put_unknown_field(&state);
    let info = tron_proto::TransactionInfo { id: txid.to_vec(), block_number: 1, ..Default::default() };
    state.tx_history.as_ref().unwrap().put(&txid, &info).unwrap();
    state.dyn_props.save_latest_solidified_block_num(1);
    let infos = ask(&state, "/wallet/gettransactioninfobyblocknum", json!({"num": 1})).await;
    assert_eq!(infos[0]["id"], hex::encode(txid), "{infos}");
}

#[test]
fn blocks_name_a_transaction_by_the_bytes_it_was_signed_with() {
    use tron_rpc::methods;
    let (state, ids, _) = chain();
    let txid = json!(format!("0x{}", hex::encode(put_unknown_field(&state))));
    let whole = methods::get_block_by_num(&json!([1]), &state).unwrap();
    assert_eq!(whole["transactions"][0]["hash"], txid, "{whole}");
    // Of its row, with the three bytes of the unknown field.
    assert_eq!(whole["size"], "0xb", "{whole}");
    let short = methods::get_block(&json!([format!("0x{}", ids[1]), false]), &state).unwrap();
    assert_eq!(short["transactions"], json!([txid]), "{short}");
    let traces = methods::debug_trace_block_by_number(&json!(["0x1"]), &state).unwrap();
    assert_eq!(traces[0]["txHash"], txid, "{traces}");
}

/// Whoever asks for the header alone does not wait for the transactions to be read:
/// here they cannot be.
#[tokio::test]
async fn a_header_is_told_without_reading_the_transactions() {
    let (state, ids, _) = chain();
    state.dyn_props.save_latest_solidified_block_num(2);
    let id = state.block_index.get(1).unwrap();
    let block = state.blocks.get(&id).unwrap();
    let header = tron_proto::Block { transactions: vec![], ..block }.encode_to_vec();
    // One transaction, a byte long, that is none.
    state.blocks.put_raw(&id, &[&[0x0a, 1, 0xff][..], &header].concat()).unwrap();
    for path in ["/wallet/getblock", "/walletsolidity/getblock"] {
        let told = ask(&state, path, json!({"id_or_num": "1"})).await;
        let raw_data = json!({"number": 1, "timestamp": 9});
        assert_eq!(told, json!({"blockID": ids[1], "block_header": {"raw_data": raw_data}}), "{path}");
        assert_eq!(ask(&state, path, json!({"id_or_num": "1", "detail": true})).await, json!({}), "{path}");
    }
}

/// A pool that holds the transaction with this id and these bytes, and takes any.
struct Holding([u8; 32], Vec<u8>);
impl tron_rpc::Mempool for Holding {
    fn submit_tron(&self, _: &[u8]) -> tron_rpc::SubmitOutcome {
        tron_rpc::SubmitOutcome::Accepted(self.0)
    }
    fn pending_snapshot(&self) -> Vec<tron_rpc::mempool::MempoolEntry> {
        vec![tron_rpc::mempool::MempoolEntry { tx_id: self.0, raw_bytes: self.1.clone(), received_at_ms: 0 }]
    }
}

/// The signed bytes of a deployment have a field this node does not know. Every
/// answer has these bytes, their hash for an id, and the address made of it.
#[tokio::test]
async fn a_transaction_is_printed_from_its_own_bytes() {
    use tron_rpc::methods;
    let (state, ids, _) = chain();
    let id = state.block_index.get(2).unwrap();
    let block = state.blocks.get(&id).unwrap();
    let known = block.transactions[0].raw_data.as_ref().unwrap().encode_to_vec();
    // The unknown field 20 with the number 3.
    let unknown = [0xa0, 0x01, 0x03];
    let raw = [&known[..], &unknown].concat();
    // `raw_data` of a transaction and `transactions` of a block are fields 1, as is
    // the one of this message.
    let field_1 = |value: Vec<u8>| tron_proto::BytesMessage { value }.encode_to_vec();
    // With a signature of another length java does not answer how much it weighs.
    let signature = vec![vec![7; 65]];
    let rest = tron_proto::Transaction { raw_data: None, signature, ..block.transactions[0].clone() }.encode_to_vec();
    let transaction = |raw: Vec<u8>| [field_1(raw), rest.clone()].concat();
    let header = tron_proto::Block { transactions: vec![], ..block }.encode_to_vec();
    let row = [field_1(transaction(raw.clone())), header].concat();
    state.blocks.put_raw(&id, &row).unwrap();
    let block = methods::eth_get_block_by_number(&json!(["0x2", false]), &state).unwrap();
    assert_eq!(block["size"], format!("0x{:x}", row.len()), "{block}");
    let txid = tron_crypto::hash::sha256(&raw);
    state.transactions.put_block_ref(&txid, 2).unwrap();
    state.dyn_props.save_latest_solidified_block_num(2);
    let state = state.with_mempool(Arc::new(Holding(txid, transaction(raw.clone()))));

    let txid = hex::encode(txid);
    let made = tron_tvm::execute::derive_top_level_contract_address(&tron_crypto::hash::sha256(&raw), &A);
    let own = |from: &str, answer: &Value, at: &str| {
        let printed = answer.pointer(at).unwrap_or_else(|| panic!("{from}: {answer}"));
        assert_eq!(printed["raw_data_hex"], hex::encode(&raw), "{from}");
        assert_eq!(printed["txID"], txid, "{from}");
        assert_eq!(printed["contract_address"], hex::encode(made), "{from}");
    };
    for service in ["/wallet", "/walletsolidity"] {
        for (method, body, at) in [
            ("getnowblock", json!({}), "/transactions/0"),
            ("getblockbynum", json!({"num": 2}), "/transactions/0"),
            ("getblockbyid", json!({"value": ids[2]}), "/transactions/0"),
            ("getblock", json!({"id_or_num": "2", "detail": true}), "/transactions/0"),
            ("getblockbylatestnum", json!({"num": 1}), "/block/0/transactions/0"),
            ("getblockbylimitnext", json!({"startNum": 2, "endNum": 3}), "/block/0/transactions/0"),
            ("gettransactionbyid", json!({"value": txid}), ""),
        ] {
            let path = format!("{service}/{method}");
            own(&path, &ask(&state, &path, body).await, at);
        }
    }
    own("the pool", &ask(&state, "/wallet/gettransactionfrompending", json!({"value": txid})).await, "");
    let waiting = methods::get_transaction_from_pending(&json!([format!("0x{txid}")]), &state).unwrap();
    own("the pool, JSON-RPC", &waiting, "");

    // Sent with its fields in another order it is the same transaction to java.
    for sent in [raw.clone(), [&unknown[..], &known].concat()] {
        let sent = json!([format!("0x{}", hex::encode(transaction(sent)))]);
        let weight = methods::get_sign_weight(&sent, &state).unwrap();
        own("getSignWeight", &weight, "/transaction/transaction");
        assert_eq!(weight["transaction"]["txid"], txid);
        own("getApprovedList", &methods::get_approved_list(&sent, &state).unwrap(), "/transaction/transaction");
        let taken = ask(&state, "/wallet/broadcasthex", json!({"transaction": sent[0]})).await;
        assert_eq!(taken["txid"], txid);
    }

    // An old database has the transaction itself. Results by transaction may name a
    // block besides, whose body is gone.
    let id = tron_crypto::hash::sha256(&raw);
    let rows = mem();
    rows.put(&id, &transaction(raw.clone())).unwrap();
    let mut whole = state.clone();
    whole.transactions = Arc::new(tron_chainbase::TransactionStore::new(rows));
    let mut pruned = whole.clone().with_tx_history(mem());
    pruned.block_index = Arc::new(tron_chainbase::BlockIndexStore::new(mem()));
    let info = tron_proto::TransactionInfo { id: id.to_vec(), block_number: 1, ..Default::default() };
    pruned.tx_history.as_ref().unwrap().put(&id, &info).unwrap();
    for (from, state) in [("a whole transaction", whole), ("one of a block that is gone", pruned)] {
        own(from, &ask(&state, "/wallet/gettransactionbyid", json!({"value": txid})).await, "");
    }
}

#[tokio::test]
async fn blocks_and_transactions_are_whole_and_have_no_zeros() {
    let (state, ids, txids) = chain();
    let first = json!({"blockID": ids[0], "block_header": {"raw_data": {"timestamp": 9}}});
    assert_eq!(ask(&state, "/wallet/getblockbynum", json!({"num": 0})).await, first);

    let tx = ask(&state, "/wallet/gettransactionbyid", json!({"value": hex::encode(txids[0])})).await;
    let raw = tx["raw_data_hex"].as_str().unwrap().to_owned();
    assert_eq!(tron_crypto::hash::sha256(&hex::decode(&raw).unwrap()), txids[0]);
    assert_eq!(tx, transfer_json(&txids[0], hex::encode(A), hex::encode(B), &raw));
    let second = json!({
        "blockID": ids[1],
        "block_header": {"raw_data": {"number": 1, "timestamp": 9}},
        "transactions": [tx],
    });
    assert_eq!(ask(&state, "/wallet/getblockbynum", json!({"num": 1})).await, second);
    assert_eq!(ask(&state, "/wallet/getblockbyid", json!({"value": ids[1]})).await, second);
    let visible = ask(&state, "/wallet/getblockbynum", json!({"num": 1, "visible": true})).await;
    assert_eq!(visible["transactions"][0], transfer_json(&txids[0], base58(A), base58(B), &raw));

    let third = ask(&state, "/wallet/getnowblock", json!({})).await;
    let deployed = &third["transactions"][0];
    assert_eq!(
        deployed["raw_data"]["contract"][0]["parameter"]["value"],
        json!({"owner_address": hex::encode(A), "new_contract": {"name": "Coin"}})
    );
    assert_eq!(deployed["contract_address"].as_str().unwrap().len(), 42);

    let lists = [
        ("getblockbylatestnum", json!({"num": 2}), json!({"block": [second, third]})),
        ("getblockbylatestnum", json!({"num": 0}), json!({})),
        ("getblockbylatestnum", json!({"num": 100}), json!({})),
        ("getblockbylimitnext", json!({"startNum": 0, "endNum": 2}), json!({"block": [first, second]})),
        ("getblockbylimitnext", json!({"startNum": 7, "endNum": 8}), json!({"block": []})),
        ("getblockbylimitnext", json!({"startNum": 2, "endNum": 2}), json!({})),
        ("getblockbylimitnext", json!({"startNum": 0, "endNum": 101}), json!({})),
    ];
    for (path, body, expected) in lists {
        assert_eq!(ask(&state, &format!("/wallet/{path}"), body.clone()).await, expected, "{path} {body}");
    }
}

#[tokio::test]
async fn an_unsigned_transaction_is_as_java_makes_it() {
    let (state, ..) = chain();
    let body = json!({"owner_address": base58(A), "to_address": base58(B), "amount": 5, "visible": true});
    let mut tx = ask(&state, "/wallet/createtransaction", body).await;
    let raw = hex::decode(tx["raw_data_hex"].as_str().unwrap()).unwrap();
    assert_eq!(tx["txID"], hex::encode(tron_crypto::hash::sha256(&raw)));
    let mut members: Vec<String> = tx.as_object().unwrap().keys().cloned().collect();
    members.sort();
    assert_eq!(members, ["raw_data", "raw_data_hex", "txID", "visible"]);
    assert_eq!(tx["visible"], true);
    assert_eq!(
        tx["raw_data"]["contract"].take(),
        transfer_json(&[0; 32], base58(A), base58(B), "")["raw_data"]["contract"]
    );
    assert!(tx["raw_data"].get("fee_limit").is_none(), "{tx}");
}

/// A chain with four contracts: one answers 7, one reverts, one stops at an
/// invalid instruction, one calls the first.
fn contracts() -> (RpcState, [[u8; 21]; 4]) {
    let b = tron_rpc::EthCallBackends {
        accounts: mem(),
        code: mem(),
        storage: mem(),
        witnesses: mem(),
        votes: mem(),
        contract_state: mem(),
        dyn_props: mem(),
        delegated_resources: mem(),
        delegation: mem(),
        contracts: mem(),
        block_index: Some(mem()),
    };
    let address = |n: u8| {
        let mut address = [n; 21];
        address[0] = 0x41;
        address
    };
    let all = [address(1), address(2), address(3), address(4)];
    let mut calls = hex::decode("6000600060006000600073").unwrap();
    calls.extend(&all[0][1..]);
    calls.extend([0x5a, 0xf1, 0x00]);
    let codes = [hex::decode("600760005260206000f3").unwrap(), hex::decode("60006000fd").unwrap(), vec![0xfe], calls];
    for (address, code) in all.iter().zip(codes) {
        let id = Address::from_raw(*address);
        let hash = tron_tvm::database::code_hash(&code).to_vec();
        tron_chainbase::CodeStore::new(b.code.clone()).put(&hash, &code).unwrap();
        let account = tron_proto::Account { address: address.to_vec(), code, code_hash: hash, ..Default::default() };
        tron_chainbase::AccountStore::new(b.accounts.clone()).put(&id, &account).unwrap();
        tron_chainbase::ContractStore::new(b.contracts.clone()).put(&id, &Default::default()).unwrap();
    }
    let state = chain().0.with_support_constant(true).with_estimate_energy(true).with_eth_call_backends(b);
    (state, all)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_has_its_transaction_and_its_end() {
    let (state, [seven, reverts, invalid, calls]) = contracts();
    let call = |owner: [u8; 21], contract: [u8; 21]| {
        json!({"owner_address": hex::encode(owner), "contract_address": hex::encode(contract), "data": "aabb"})
    };
    let constant = |body: Value| ask(&state, "/wallet/triggerconstantcontract", body);

    // Another contract may be named as the caller.
    for owner in [A, reverts] {
        let answer = constant(call(owner, seven)).await;
        assert_eq!(answer["result"], json!({"result": true}), "{answer}");
        assert_eq!(answer["constant_result"], json!([format!("{:064x}", 7)]));
        assert!(answer["energy_used"].as_u64().unwrap() > 0 && answer.get("logs").is_none(), "{answer}");
        let tx = &answer["transaction"];
        assert_eq!((&tx["ret"], &tx["visible"]), (&json!([{}]), &json!(false)));
        assert_eq!(
            tx["raw_data"]["contract"],
            json!([{"type": "TriggerSmartContract", "parameter": {
                "type_url": "type.googleapis.com/protocol.TriggerSmartContract",
                "value": {"owner_address": hex::encode(owner), "contract_address": hex::encode(seven), "data": "aabb"},
            }}])
        );
        let raw = hex::decode(tx["raw_data_hex"].as_str().unwrap()).unwrap();
        assert_eq!(tx["txID"], hex::encode(tron_crypto::hash::sha256(&raw)));
    }
    let mut body = call(A, seven);
    for (field, address) in [("owner_address", A), ("contract_address", seven)] {
        body[field] = json!(base58(address));
    }
    body["visible"] = json!(true);
    let value = &constant(body).await["transaction"]["raw_data"]["contract"][0]["parameter"]["value"];
    assert_eq!((&value["owner_address"], &value["contract_address"]), (&json!(base58(A)), &json!(base58(seven))));

    let answer = constant(call(A, calls)).await;
    let row = &answer["internal_transactions"][0];
    assert_eq!(
        (&row["caller_address"], &row["transferTo_address"], &row["note"], &row["callValueInfo"]),
        (&json!(hex::encode(calls)), &json!(hex::encode(seven)), &json!(hex::encode("call")), &json!([{}])),
        "{answer}"
    );

    let answer = constant(call(A, reverts)).await;
    assert_eq!(answer["result"], json!({"result": true, "message": hex::encode("REVERT opcode executed")}));
    assert_eq!(answer["constant_result"], json!([""]));
    assert_eq!(answer["transaction"]["ret"], json!([{"ret": "FAILED", "contractRet": "REVERT"}]));

    let answer = constant(call(A, invalid)).await;
    assert_eq!(answer["result"]["code"], "OTHER_ERROR", "{answer}");
    let text = String::from_utf8(hex::decode(answer["result"]["message"].as_str().unwrap()).unwrap()).unwrap();
    let end = "Invalid operation code: opCode[fe];";
    assert_eq!(text, format!("class org.tron.core.vm.program.Program$IllegalOperationException : {end}"));
    // JSON-RPC tells the message alone.
    let asked = json!([{"from": hex::encode(A), "to": hex::encode(invalid)}, "latest"]);
    let refused = tron_rpc::methods::eth_call(&asked, &state).unwrap_err();
    assert_eq!((refused.code, refused.message.as_str()), (-32000, end));
    assert_eq!(answer.as_object().unwrap().len(), 1, "{answer}");

    let refused = |code: &str, text: &str| json!({"result": {"code": code, "message": hex::encode(text)}});
    let none = refused("CONTRACT_VALIDATE_ERROR", "Smart contract is not exist.");
    assert_eq!(constant(call(A, B)).await, none);
    let estimate = |contract| ask(&state, "/wallet/estimateenergy", call(A, contract));
    assert_eq!(estimate(B).await, none);
    assert_eq!(estimate(reverts).await, refused("CONTRACT_EXE_ERROR", "REVERT opcode executed"));
    let answer = estimate(seven).await;
    assert_eq!(answer["result"], json!({"result": true}));
    assert!(answer["energy_required"].as_u64().unwrap() > 0, "{answer}");

    let build = |contract| ask(&state, "/wallet/triggersmartcontract", call(A, contract));
    assert_eq!(build(B).await, refused("CONTRACT_VALIDATE_ERROR", "No contract or not a valid smart contract"));
    let answer = build(seven).await;
    assert_eq!(answer["result"], json!({"result": true}));
    let tx = &answer["transaction"];
    assert_eq!(tx["raw_data"]["contract"][0]["parameter"]["value"]["data"], "aabb");
    let raw = hex::decode(tx["raw_data_hex"].as_str().unwrap()).unwrap();
    assert_eq!(tx["txID"], hex::encode(tron_crypto::hash::sha256(&raw)));
}

#[tokio::test]
async fn an_account_has_its_windows_and_no_zeros() {
    let dp = mem();
    let properties = tron_chainbase::DynamicPropertiesStore::new(dp.clone());
    properties.put_long(b"UNFREEZE_DELAY_DAYS", 14);
    properties.put_long(b"ALLOW_CANCEL_ALL_UNFREEZE_V2", 1);
    properties.save_latest_block_header_timestamp(300_000_000_000);
    let witnesses = mem();
    let state = RpcState::new(mem(), mem(), mem(), mem(), dp, 1)
        .with_governance_stores(witnesses.clone(), mem(), mem(), mem(), mem(), mem());
    let account = tron_proto::Account {
        address: A.to_vec(),
        account_name: b"cafe".to_vec(),
        asset_issued_id: b"1000001".to_vec(),
        balance: 5,
        // All of it recovered long ago.
        net_usage: 250,
        latest_consume_time: 7,
        ..Default::default()
    };
    state.accounts.put(&Address::from_raw(A), &account).unwrap();
    let witness = tron_proto::Witness { address: A.to_vec(), vote_count: 3, ..Default::default() };
    tron_chainbase::WitnessStore::new(witnesses).put(&Address::from_raw(A), &witness).unwrap();

    let asked = json!({"address": hex::encode(A)});
    let visible = json!({"address": base58(A), "visible": true});
    let expected = |address: String, name: &str| {
        json!({
            "address": address,
            "account_name": name,
            "asset_issued_ID": "1000001",
            "balance": 5,
            "latest_consume_time": 21_000,
            "net_window_size": 28_800_000,
            "net_window_optimized": true,
            "account_resource": {"energy_window_size": 28_800_000, "energy_window_optimized": true},
            "frozenV2": [{}, {"type": "ENERGY"}, {"type": "TRON_POWER"}],
        })
    };
    assert_eq!(ask(&state, "/wallet/getaccount", asked.clone()).await, expected(hex::encode(A), "63616665"));
    assert_eq!(ask(&state, "/wallet/getaccount", visible).await, expected(base58(A), "cafe"));
    // An address is read in either form, whatever `visible` says.
    let mixed = json!({"address": base58(A)});
    assert_eq!(ask(&state, "/wallet/getaccount", mixed).await["address"], hex::encode(A));
    let nobody = json!({"address": hex::encode(B)});
    let whole = json!({"freeNetLimit": 5_000, "TotalNetLimit": 43_200_000_000i64});
    let net = ask(&state, "/wallet/getaccountnet", asked.clone()).await;
    assert_eq!((&net["NetUsed"], &net["freeNetUsed"], &net["assetNetUsed"]), (&Value::Null, &Value::Null, &Value::Null));
    let resource = ask(&state, "/wallet/getaccountresource", asked).await;
    for name in ["freeNetLimit", "TotalNetLimit"] {
        assert_eq!((&net[name], &resource[name]), (&whole[name], &whole[name]));
    }
    assert!(resource.as_object().unwrap().values().all(|v| *v != json!(0) && *v != json!([])), "{resource}");
    for path in ["getaccount", "getaccountnet", "getaccountresource"] {
        assert_eq!(ask(&state, &format!("/wallet/{path}"), nobody.clone()).await, json!({}), "{path}");
    }
    let listed = json!({"witnesses": [{"address": base58(A), "voteCount": 3}]});
    assert_eq!(ask(&state, "/wallet/listwitnesses", json!({"visible": true})).await, listed);
}

#[tokio::test]
async fn balance_changes_are_told_only_where_they_were_recorded() {
    let (state, ids, _) = chain();
    let traces = mem();
    let state = state.with_balance_trace(traces.clone());
    let identifier = tron_proto::block_balance_trace::BlockIdentifier { hash: hex::decode(&ids[1]).unwrap(), number: 1 };
    let trace = tron_proto::BlockBalanceTrace { block_identifier: Some(identifier), timestamp: 9, ..Default::default() };
    let recorded = tron_chainbase::BalanceTraceStore::new(traces);
    recorded.put(1, &trace).unwrap();
    // The block the database came with has been replaced since; java's record has the hash
    // and the number of its block, and one without them is of nobody knows which.
    let of = |hash: &str, number| {
        Some(tron_proto::block_balance_trace::BlockIdentifier { hash: hex::decode(hash).unwrap(), number })
    };
    for block_identifier in [of(&ids[1], 1), of(&ids[1], 0), of(&ids[0], 1), None] {
        recorded.put(0, &tron_proto::BlockBalanceTrace { block_identifier, ..trace.clone() }).unwrap();
        let refused = ask(&state, "/wallet/getblockbalance", json!({"hash": ids[0], "number": 0})).await;
        assert_eq!(refused["Error"], "This block does not exist", "{refused}");
    }
    let asked = |hash: &str, number: i64| ask(&state, "/wallet/getblockbalance", json!({"hash": hash, "number": number}));
    assert_eq!(
        asked(&ids[1], 1).await,
        json!({"block_identifier": {"hash": ids[1], "number": 1}, "timestamp": 9, "transaction_balance_trace": []})
    );
    for (hash, number, error) in [
        (&ids[2][..], 2, "This block does not exist"),
        (&ids[1][..], 2, "number and hash do not match"),
        ("", 2, "block_identifier hash length not equals 32"),
        (&ids[1][..], -1, "block_identifier number less than 0"),
    ] {
        assert_eq!(asked(hash, number).await["Error"], error);
    }
}

/// Tokens, proposals, exchanges and orders are answered from java's messages:
/// their names, no zeros, bytes in hexadecimal or, with `visible`, as text.
#[tokio::test]
async fn lists_and_their_pages_are_javas() {
    let (dp, delegation, proposals, tokens, exchanges) = (mem(), mem(), mem(), mem(), mem());
    let properties = tron_chainbase::DynamicPropertiesStore::new(dp.clone());
    properties.put_long(b"LATEST_PROPOSAL_NUM", 3);
    properties.put_long(b"LATEST_EXCHANGE_NUM", 1);
    let state = RpcState::new(mem(), mem(), mem(), mem(), dp, 1).with_governance_stores(
        mem(),
        delegation,
        mem(),
        proposals.clone(),
        tokens.clone(),
        exchanges.clone(),
    );
    for empty in ["listproposals", "listexchanges", "getassetissuelist", "getmarketpairlist", "listnodes", "getnextmaintenancetime"] {
        assert_eq!(ask(&state, &format!("/wallet/{empty}"), json!({})).await, json!({}), "{empty}");
    }
    let store = tron_chainbase::ProposalStore::new(proposals);
    // The second was given up and its row is gone.
    for (id, create_time) in [(1, 10), (3, 30)] {
        let proposal = tron_proto::Proposal {
            proposal_id: id,
            create_time,
            proposer_address: A.to_vec(),
            parameters: [(0, 5)].into(),
            approvals: vec![B.to_vec()],
            ..Default::default()
        };
        store.put(id, &proposal).unwrap();
    }
    let proposal = |id: i64| {
        json!({"proposal_id": id, "create_time": id * 10, "proposer_address": hex::encode(A),
            "parameters": [{"key": 0, "value": 5}], "approvals": [hex::encode(B)]})
    };
    assert_eq!(
        ask(&state, "/wallet/listproposals", json!({})).await,
        json!({"proposals": [proposal(3), proposal(1)]})
    );
    assert_eq!(ask(&state, "/wallet/getproposalbyid", json!({"id": 3})).await, proposal(3));
    let page = |path: &'static str, offset: i64, limit: i64| {
        let state = &state;
        async move { ask(state, path, json!({"offset": offset, "limit": limit})).await }
    };
    let path = "/wallet/getpaginatedproposallist";
    assert_eq!(page(path, 0, 2).await, json!({"proposals": [proposal(1)]}));
    assert_eq!(page(path, 1, 5000).await, json!({"proposals": [proposal(3)]}));
    for (offset, limit) in [(3, 1), (0, 0), (-1, 5), (0, -1)] {
        assert_eq!(page(path, offset, limit).await, json!({}), "{offset} {limit}");
    }

    let exchange = tron_proto::Exchange {
        exchange_id: 1,
        creator_address: A.to_vec(),
        first_token_id: b"_".to_vec(),
        second_token_id: b"1000001".to_vec(),
        second_token_balance: 7,
        ..Default::default()
    };
    tron_chainbase::ExchangeV2Store::new(exchanges).put(1, &exchange).unwrap();
    let whole = json!({"exchange_id": 1, "creator_address": base58(A), "first_token_id": "_",
        "second_token_id": "1000001", "second_token_balance": 7});
    let asked = json!({"id": 1, "visible": true});
    assert_eq!(ask(&state, "/wallet/getexchangebyid", asked).await, whole);
    let listed = page("/wallet/getpaginatedexchangelist", 0, 10).await;
    assert_eq!(listed["exchanges"][0]["first_token_id"], hex::encode("_"));

    let store = tron_chainbase::AssetIssueV2Store::new(tokens);
    for (id, name) in [(1_000_001, "Beta"), (1_000_002, "Alpha"), (1_000_003, "Alpha")] {
        let token = tron_proto::AssetIssueContract {
            id: id.to_string(),
            name: name.into(),
            owner_address: A.to_vec(),
            ..Default::default()
        };
        store.put(id, &token).unwrap();
    }
    let token = |id: i64, name: &str| json!({"id": id.to_string(), "name": hex::encode(name), "owner_address": hex::encode(A)});
    let (one, two, three) = (token(1_000_001, "Beta"), token(1_000_002, "Alpha"), token(1_000_003, "Alpha"));
    assert_eq!(ask(&state, "/wallet/getassetissuebyid", json!({"value": "1000001"})).await, one);
    assert_eq!(page("/wallet/getpaginatedassetissuelist", 1, 2).await, json!({"assetIssue": [three, one]}));
    let named = |path: &'static str, name: String, visible: bool| {
        let state = &state;
        async move { ask(state, path, json!({"value": name, "visible": visible})).await }
    };
    let path = "/wallet/getassetissuebyname";
    assert_eq!(named(path, hex::encode("Beta"), false).await, one);
    assert_eq!(named(path, "1000001".into(), true).await["name"], "Beta");
    let several = named(path, "Alpha".into(), true).await;
    assert_eq!(several["Error"], "To get more than one asset, please use getAssetIssueById syntax");
    let path = "/wallet/getassetissuelistbyname";
    assert_eq!(named(path, hex::encode("Alpha"), false).await, json!({"assetIssue": [two, three]}));
    let mine = ask(&state, "/wallet/getassetissuebyaccount", json!({"address": hex::encode(A)})).await;
    assert_eq!(mine["assetIssue"].as_array().unwrap().len(), 3);

    // An address is read in either form, whatever `visible` says.
    for who in [hex::encode(A), base58(A)] {
        let asked = json!({"address": who});
        assert_eq!(ask(&state, "/wallet/getbrokerage", asked.clone()).await, json!({"brokerage": 20}));
        assert_eq!(ask(&state, "/wallet/getreward", asked).await, json!({"reward": 0}));
    }
}

/// The book of a pair: two orders at one price and one at the next.
#[tokio::test]
async fn the_market_is_read_price_by_price() {
    let (orders, accounts, pairs, book) = (mem(), mem(), mem(), mem());
    let state = RpcState::new(mem(), mem(), mem(), mem(), mem(), 1).with_market_stores(
        orders.clone(),
        accounts.clone(),
        pairs.clone(),
        book.clone(),
    );
    let mut pair = [0u8; 38];
    pair[..7].copy_from_slice(b"1000001");
    pair[19] = b'_';
    let key = |sell: i64, buy: i64| [&pair[..], &sell.to_be_bytes(), &buy.to_be_bytes()].concat();
    let book = tron_chainbase::MarketPairPriceToOrderStore::new(book);
    book.put(&key(0, 0), &Default::default()).unwrap();
    let list = |head: u8, tail: u8| tron_proto::MarketOrderIdList { head: vec![head], tail: vec![tail] };
    book.put(&key(1, 2), &list(1, 2)).unwrap();
    book.put(&key(1, 3), &list(3, 3)).unwrap();
    tron_chainbase::MarketPairToPriceStore::new(pairs).put(&pair, 2).unwrap();
    let store = tron_chainbase::MarketOrderStore::new(orders);
    for (id, prev, next) in [(1u8, vec![], vec![2]), (2, vec![1], vec![]), (3, vec![], vec![])] {
        let order = tron_proto::MarketOrder {
            order_id: vec![id],
            owner_address: A.to_vec(),
            sell_token_id: b"1000001".to_vec(),
            buy_token_id: b"_".to_vec(),
            prev,
            next,
            ..Default::default()
        };
        store.put(&[id], &order).unwrap();
    }
    let account = tron_proto::MarketAccountOrder { orders: vec![vec![2]], ..Default::default() };
    tron_chainbase::MarketAccountStore::new(accounts).put(&Address::from_raw(A), &account).unwrap();

    let order = |id: &str| {
        json!({"order_id": id, "owner_address": base58(A), "sell_token_id": "1000001", "buy_token_id": "_"})
    };
    let asked = json!({"sell_token_id": "1000001", "buy_token_id": "_", "visible": true});
    assert_eq!(
        ask(&state, "/wallet/getmarketorderlistbypair", asked.clone()).await,
        json!({"orders": [order("01"), order("02"), order("03")]})
    );
    let prices = json!([
        {"sell_token_quantity": 1, "buy_token_quantity": 2},
        {"sell_token_quantity": 1, "buy_token_quantity": 3},
    ]);
    assert_eq!(
        ask(&state, "/wallet/getmarketpricebypair", asked).await,
        json!({"sell_token_id": "1000001", "buy_token_id": "_", "prices": prices})
    );
    let (sell, buy) = (hex::encode("1000001"), hex::encode("_"));
    let in_hex = json!({"sell_token_id": sell, "buy_token_id": buy});
    assert_eq!(ask(&state, "/wallet/getmarketpricebypair", in_hex.clone()).await["prices"], prices);
    let wrong = json!({"sell_token_id": "012", "buy_token_id": "_"});
    assert_eq!(ask(&state, "/wallet/getmarketpricebypair", wrong).await["Error"], "sellTokenId is not a valid number");
    assert_eq!(ask(&state, "/wallet/getmarketpairlist", json!({})).await, json!({"orderPair": [in_hex]}));
    let mine = json!({"value": base58(A), "visible": true});
    assert_eq!(ask(&state, "/wallet/getmarketorderbyaccount", mine).await, json!({"orders": [order("02")]}));
    let second = ask(&state, "/wallet/getmarketorderbyid", json!({"value": "02"})).await;
    assert_eq!(second["prev"], "01");
}

#[tokio::test]
async fn only_stake_that_is_not_in_use_can_be_delegated() {
    use tron_proto::account::{AccountResource, FreezeV2};
    let (dp, state) = {
        let dp = mem();
        (tron_chainbase::DynamicPropertiesStore::new(dp.clone()), RpcState::new(mem(), mem(), mem(), mem(), dp, 1))
    };
    dp.put_long(b"UNFREEZE_DELAY_DAYS", 14);
    dp.put_long(b"ALLOW_CANCEL_ALL_UNFREEZE_V2", 1);
    // One unit of either resource for a staked TRX.
    for name in [&b"TOTAL_NET_LIMIT"[..], b"TOTAL_NET_WEIGHT", b"TOTAL_ENERGY_CURRENT_LIMIT", b"TOTAL_ENERGY_WEIGHT"] {
        dp.put_long(name, 1_000_000_000);
    }
    dp.save_latest_block_header_timestamp(3_000 * 100);
    let account = tron_proto::Account {
        address: A.to_vec(),
        frozen_v2: vec![FreezeV2 { r#type: 0, amount: 1_000_000_000 }, FreezeV2 { r#type: 1, amount: 1_000_000_000 }],
        account_resource: Some(AccountResource {
            energy_usage: 400,
            latest_consume_time_for_energy: 100,
            ..Default::default()
        }),
        ..Default::default()
    };
    state.accounts.put(&Address::from_raw(A), &account).unwrap();
    let size = |kind: Value| ask(&state, "/wallet/getcandelegatedmaxsize", json!({"owner_address": hex::encode(A), "type": kind}));
    assert_eq!(size(json!(1)).await, json!({"max_size": 600_000_000}));
    // A delegation takes 275 bytes, and here one more for the longer amount and
    // two for the lock.
    assert_eq!(size(json!(0)).await, json!({"max_size": 1_000_000_000 - 279_000_000}));
    let asked = json!({"owner_address": hex::encode(B), "type": 1});
    for path in ["getcandelegatedmaxsize", "getavailableunfreezecount", "getcanwithdrawunfreezeamount"] {
        assert_eq!(ask(&state, &format!("/wallet/{path}"), asked.clone()).await, json!({}), "{path}");
    }
}

async fn by_get(state: &RpcState, uri: &str) -> (u16, String) {
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let request = axum::http::Request::get(uri).body(axum::body::Body::empty()).unwrap();
    let answer = tron_rpc::http_rest::router(state.clone()).oneshot(request).await.unwrap();
    let status = answer.status().as_u16();
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

/// A GET names in its query what a POST has in its body.
#[tokio::test]
async fn a_read_is_answered_by_get_as_by_post() {
    let (state, ids, txids) = chain();
    let state = state.with_governance_stores(mem(), mem(), mem(), mem(), mem(), mem());
    let account = tron_proto::Account { address: A.to_vec(), account_name: b"cafe".to_vec(), ..Default::default() };
    state.accounts.put(&Address::from_raw(A), &account).unwrap();
    let (hex_a, base58_a) = (hex::encode(A), base58(A));
    for (path, query, body) in [
        ("getaccount", format!("address={base58_a}&visible=true"), json!({"address": base58_a, "visible": true})),
        ("getaccount", format!("address={hex_a}"), json!({"address": hex_a})),
        ("getaccountresource", format!("address={hex_a}"), json!({"address": hex_a})),
        ("getblockbynum", "num=1".into(), json!({"num": 1})),
        ("getblockbynum", String::new(), json!({"num": 0})),
        ("getblockbynum", String::new(), json!({})),
        ("getblockbyid", format!("value={}", ids[1]), json!({"value": ids[1]})),
        ("getblock", "id_or_num=1&detail=true".into(), json!({"id_or_num": "1", "detail": true})),
        ("getblock", "id_or_num=1".into(), json!({"id_or_num": "1"})),
        ("getblockbylimitnext", "startNum=1&endNum=3".into(), json!({"startNum": 1, "endNum": 3})),
        ("getblockbylatestnum", "num=2".into(), json!({"num": 2})),
        ("gettransactionbyid", format!("value={}&visible=true", hex::encode(txids[0])), json!({"value": hex::encode(txids[0]), "visible": true})),
        ("gettransactioncountbyblocknum", "num=1".into(), json!({"num": 1})),
        ("getavailableunfreezecount", format!("ownerAddress={hex_a}"), json!({"owner_address": hex_a})),
        ("getcandelegatedmaxsize", format!("owner_address={hex_a}&type=1"), json!({"owner_address": hex_a, "type": 1})),
        ("getpaginatedproposallist", "offset=0&limit=5".into(), json!({"offset": 0, "limit": 5})),
        ("validateaddress", format!("address={base58_a}"), json!({"address": base58_a})),
        ("getbrokerage", format!("address={base58_a}"), json!({"address": base58_a})),
    ] {
        let (status, by_get) = by_get(&state, &format!("/wallet/{path}?{query}")).await;
        assert_eq!(status, 200, "{path}?{query}");
        let by_post = ask(&state, &format!("/wallet/{path}"), body).await;
        assert!(by_post.get("Error").is_none(), "{path}: {by_post}");
        assert_eq!(serde_json::from_str::<Value>(&by_get).unwrap(), by_post, "{path}?{query}");
    }
    let (status, refused) = by_get(&state, "/wallet/getblockbynum?num=one").await;
    assert_eq!((status, refused.contains("Error")), (200, true), "{refused}");
    // java's servlets with an empty `doGet`, and without one.
    assert_eq!(by_get(&state, "/wallet/createtransaction").await, (200, String::new()));
    assert_eq!(by_get(&state, "/wallet/triggerconstantcontract").await, (200, String::new()));
    assert_eq!(by_get(&state, "/wallet/broadcasttransaction").await.0, 405);
    assert_eq!(by_get(&state, "/wallet/delegateresource").await.0, 405);
}

#[tokio::test]
async fn javas_spelling_and_small_letters_are_the_same_read() {
    let (state, ..) = chain();
    let state = state.with_governance_stores(mem(), mem(), mem(), mem(), mem(), mem());
    let asked = json!({"address": base58(A)});
    let bulk = ["getReward", "getreward", "getBrokerage", "getbrokerage"];
    let calls = bulk.map(|name| json!({"path": format!("/wallet/{name}"), "body": asked}));
    let app = tron_rpc::http_rest::with_bulk(tron_rpc::http_rest::router(state.clone()));
    for name in ["updateBrokerage", "updatebrokerage"] {
        let made = ask(&state, &format!("/wallet/{name}"), json!({"owner_address": hex::encode(A), "brokerage": 7})).await;
        let contract = &made["raw_data"]["contract"][0];
        assert_eq!(contract["type"], "UpdateBrokerageContract", "{name}: {made}");
        assert_eq!(contract["parameter"]["value"]["brokerage"], 7);
    }
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let request = axum::http::Request::post("/wallet/bulk").body(axum::body::Body::from(json!(calls).to_string())).unwrap();
    let answer = app.oneshot(request).await.unwrap().into_body().collect().await.unwrap().to_bytes();
    let answer: Value = serde_json::from_slice(&answer).unwrap();
    let (reward, brokerage) = (json!({"status": 200, "body": {"reward": 0}}), json!({"status": 200, "body": {"brokerage": 20}}));
    assert_eq!(answer, json!([reward, reward, brokerage, brokerage]));
    // Confirmed reads want the undo records, under either name.
    for name in bulk {
        let refused = ask(&state, &format!("/walletsolidity/{name}"), asked.clone()).await;
        assert!(refused["Error"].as_str().unwrap().contains("unavailable"), "{name}: {refused}");
    }
}

/// Every confirmed read tells the state after block 11, the last final one,
/// while the chain is at block 12: what `/wallet` said at block 11 is what
/// `/walletsolidity` says at block 12.
#[tokio::test(flavor = "multi_thread")]
async fn every_confirmed_read_answers_from_the_last_final_block() {
    use tron_chainbase as cb;
    use tron_chainbase::UndoStoreId as Id;
    const COIN: i64 = 1_000_000_000_000_000_000;
    let stores: Vec<(Id, Arc<dyn KvBackend>)> = [
        Id::Accounts,
        Id::AccountAsset,
        Id::DynProps,
        Id::IdIndex,
        Id::Witnesses,
        Id::Votes,
        Id::AssetV2,
        Id::ExchangeV2,
        Id::DelegatedResources,
        Id::DelegatedResourceAccountIndex,
        Id::Delegation,
        Id::MarketOrders,
        Id::MarketAccount,
        Id::Code,
        Id::StorageRow,
        Id::ContractState,
        Id::Contracts,
    ]
    .map(|id| (id, mem()))
    .into();
    let of = |id: Id| stores.iter().find(|(known, _)| *known == id).unwrap().1.clone();
    let (dp, a, contract) = (cb::DynamicPropertiesStore::new(of(Id::DynProps)), Address::from_raw(A), Address::from_raw(B));
    // The state after block 10 + n.
    let write = |n: i64| {
        dp.save_latest_block_header_number(10 + n);
        dp.save_latest_block_header_timestamp((10 + n) * 3_000);
        dp.save_latest_solidified_block_num(11);
        dp.save_unfreeze_delay_days(14);
        dp.put_long(b"BURN_TRX_AMOUNT", n);
        dp.save_energy_price_history(&format!("0:{n}"));
        dp.save_bandwidth_price_history(&format!("0:{n}"));
        let pending = |amount, expires| tron_proto::account::UnFreezeV2 {
            unfreeze_amount: amount,
            unfreeze_expire_time: expires,
            ..Default::default()
        };
        let mut unfrozen = vec![pending(n, 1)];
        unfrozen.extend((0..n).map(|_| pending(1, i64::MAX)));
        let account = tron_proto::Account {
            address: A.to_vec(),
            account_id: b"a".to_vec(),
            balance: n,
            allowance: n,
            net_usage: n,
            votes: vec![tron_proto::Vote { vote_address: A.to_vec(), vote_count: 10 }],
            frozen_v2: vec![tron_proto::account::FreezeV2 { r#type: 1, amount: n * 1_000_000 }],
            unfrozen_v2: unfrozen,
            ..Default::default()
        };
        cb::AccountStore::new(of(Id::Accounts)).put(&a, &account).unwrap();
        cb::AccountIdIndexStore::new(of(Id::IdIndex)).put(b"a", &a).unwrap();
        // It answers the number of the block, its first storage slot and its
        // balance, and takes the more memory the larger the slot.
        let code = hex::decode("436000526000546020523060405260006000546140000252303160405260606000f3").unwrap();
        let slot = cb::StorageRowStore::compose_key(&contract, &[0; 32]);
        let mut value = [0; 32];
        value[31] = n as u8;
        of(Id::StorageRow).put(&slot, &value).unwrap();
        let hash = tron_tvm::database::code_hash(&code).to_vec();
        cb::CodeStore::new(of(Id::Code)).put(&hash, &code).unwrap();
        let account = tron_proto::Account { address: B.to_vec(), balance: 100 * n, code, code_hash: hash, ..Default::default() };
        cb::AccountStore::new(of(Id::Accounts)).put(&contract, &account).unwrap();
        cb::ContractStore::new(of(Id::Contracts)).put(&contract, &Default::default()).unwrap();
        let witness = tron_proto::Witness { address: A.to_vec(), vote_count: n, ..Default::default() };
        cb::WitnessStore::new(of(Id::Witnesses)).put(&a, &witness).unwrap();
        let vote = tron_proto::Vote { vote_address: A.to_vec(), vote_count: 10 * n };
        let votes = tron_proto::Votes { address: B.to_vec(), new_votes: vec![vote], ..Default::default() };
        cb::VotesStore::new(of(Id::Votes)).put(&contract, &votes).unwrap();
        let token = tron_proto::AssetIssueContract { id: "1000001".into(), name: b"Coin".to_vec(), num: n as i32, ..Default::default() };
        cb::AssetIssueV2Store::new(of(Id::AssetV2)).put(1_000_001, &token).unwrap();
        let delegation = cb::DelegationStore::new(of(Id::Delegation));
        dp.put_long(b"CHANGE_DELEGATION", 1);
        dp.put_long(b"ALLOW_OLD_REWARD_OPT", 1);
        dp.put_long(b"NEW_REWARD_ALGORITHM_EFFECTIVE_CYCLE", 100);
        dp.put_long(b"CURRENT_CYCLE_NUMBER", 2 + n);
        delegation.set_begin_cycle(&a, 1);
        delegation.set_brokerage(2 + n, &a, 10 + n as i32);
        // Declared for the cycles to come: no answer tells it yet.
        delegation.set_brokerage_global(&a, 50);
        let row = tron_proto::DelegatedResource { from: A.to_vec(), to: B.to_vec(), frozen_balance_for_energy: n, ..Default::default() };
        for key in [
            cb::DelegatedResourceStore::v1_key(&a, &contract).to_vec(),
            cb::DelegatedResourceStore::v2_unlocked_key(&a, &contract).to_vec(),
        ] {
            of(Id::DelegatedResources).put(&key, &row.encode_to_vec()).unwrap();
        }
        let exchange = tron_proto::Exchange { exchange_id: 1, first_token_balance: n, ..Default::default() };
        cb::ExchangeV2Store::new(of(Id::ExchangeV2)).put(1, &exchange).unwrap();
        for prefix in [cb::V1_FROM_PREFIX, cb::V2_FROM_PREFIX] {
            let to = [n as u8; 21];
            let row = DelegatedResourceAccountIndex { account: to.to_vec(), timestamp: n, ..Default::default() };
            let key = [&[prefix][..], &A, &to].concat();
            of(Id::DelegatedResourceAccountIndex).put(&key, &row.encode_to_vec()).unwrap();
        }
        let order = tron_proto::MarketOrder { order_id: vec![1], sell_token_quantity_remain: n, ..Default::default() };
        cb::MarketOrderStore::new(of(Id::MarketOrders)).put(&[1], &order).unwrap();
        let orders = tron_proto::MarketAccountOrder { orders: vec![vec![1]], ..Default::default() };
        cb::MarketAccountStore::new(of(Id::MarketAccount)).put(&a, &orders).unwrap();
    };
    let backends = tron_rpc::EthCallBackends {
        accounts: of(Id::Accounts),
        code: of(Id::Code),
        storage: of(Id::StorageRow),
        witnesses: of(Id::Witnesses),
        votes: of(Id::Votes),
        contract_state: of(Id::ContractState),
        dyn_props: of(Id::DynProps),
        delegated_resources: of(Id::DelegatedResources),
        delegation: of(Id::Delegation),
        contracts: of(Id::Contracts),
        block_index: None,
    };
    let receipts = mem();
    // Written once for cycles long past: rows of later ones change no answer.
    let reward_vi = mem();
    for cycle in 1..=9i64 {
        let row = (cycle as i128 * COIN as i128).to_be_bytes();
        reward_vi.put(&cb::DelegationStore::vi_key(cycle, &a), &row).unwrap();
    }
    // No block writes the index of the market's prices.
    let (pairs, prices) = (mem(), mem());
    let mut price = [0; 54];
    price[0] = b'_';
    price[19..26].copy_from_slice(b"1000001");
    cb::MarketPairToPriceStore::new(pairs.clone()).put(&price[..38], 1).unwrap();
    price[45] = 3;
    price[53] = 4;
    let orders = tron_proto::MarketOrderIdList { head: vec![1], tail: vec![1] };
    cb::MarketPairPriceToOrderStore::new(prices.clone()).put(&price, &orders).unwrap();
    let undo = cb::BlockUndoStore::new(mem());
    let inside = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let state = RpcState::new(of(Id::Accounts), mem(), mem(), mem(), of(Id::DynProps), 1)
        .with_governance_stores(
            of(Id::Witnesses),
            of(Id::Delegation),
            of(Id::DelegatedResources),
            mem(),
            of(Id::AssetV2),
            of(Id::ExchangeV2),
        )
        .with_delegated_resource_account_index(of(Id::DelegatedResourceAccountIndex))
        .with_account_id_index(of(Id::IdIndex))
        .with_market_stores(of(Id::MarketOrders), of(Id::MarketAccount), pairs, prices)
        .with_reward_vi(reward_vi)
        .with_transaction_ret(receipts.clone())
        .with_support_constant(true)
        .with_estimate_energy(true)
        .with_eth_call_backends(backends)
        .with_final_state(undo.clone(), stores.clone())
        .with_committed_read_gate(CommittedReadGate::new(move |read| {
            use std::sync::atomic::Ordering::SeqCst;
            assert!(!inside.swap(true, SeqCst), "the gate is entered inside itself");
            let answer = read();
            inside.store(false, SeqCst);
            answer
        }));
    let block = |number: i64| {
        let transaction = tron_proto::Transaction {
            raw_data: Some(tron_proto::transaction::Raw { timestamp: number, ..Default::default() }),
            ..Default::default()
        };
        let id = tron_types::tx_id(&transaction).unwrap().to_vec();
        let info = tron_proto::TransactionInfo { id, block_number: number, ..Default::default() };
        let row = tron_proto::TransactionRet { transactioninfo: vec![info], ..Default::default() };
        cb::TransactionRetStore::new(receipts.clone()).put(number, &row).unwrap();
        let raw = tron_proto::block_header::Raw { number, ..Default::default() };
        let block = tron_proto::Block {
            transactions: vec![transaction],
            block_header: Some(tron_proto::BlockHeader { raw_data: Some(raw), ..Default::default() }),
        };
        let id = tron_types::block_id_from_block(&block).unwrap();
        state.blocks.put(&id, &block).unwrap();
        state.block_index.put(&id).unwrap();
        hex::encode(id.as_bytes())
    };
    write(1);
    let eleventh = block(11);

    let call = json!({"owner_address": hex::encode(A), "contract_address": hex::encode(B), "data": ""});
    let owner = json!({"owner_address": hex::encode(A), "type": 1, "timestamp": 5});
    let name = json!({"value": hex::encode("Coin")});
    let page = json!({"offset": 0, "limit": 5});
    let of_a = json!({"value": hex::encode(A)});
    let twelfth = json!({"num": 12});
    let who = json!({"address": hex::encode(A)});
    let delegated = json!({"fromAddress": hex::encode(A), "toAddress": hex::encode(B)});
    let pair = json!({"sell_token_id": hex::encode("_"), "buy_token_id": hex::encode("1000001")});
    let reads = [
        ("getaccount", who.clone()),
        ("getaccountresource", who.clone()),
        ("getReward", who.clone()),
        ("getBrokerage", who),
        ("getdelegatedresource", delegated.clone()),
        ("getdelegatedresourcev2", delegated),
        ("getmarketpairlist", json!({})),
        ("getmarketpricebypair", pair.clone()),
        ("getmarketorderlistbypair", pair),
        ("estimateenergy", call.clone()),
        ("getaccountbyid", json!({"account_id": hex::encode("a")})),
        ("getassetissuebyid", json!({"value": "1000001"})),
        ("getassetissuebyname", name.clone()),
        ("getassetissuelistbyname", name),
        ("getassetissuelist", json!({})),
        ("getpaginatedassetissuelist", page.clone()),
        ("getpaginatednowwitnesslist", page),
        ("getavailableunfreezecount", owner.clone()),
        ("getcanwithdrawunfreezeamount", owner.clone()),
        ("getcandelegatedmaxsize", owner),
        ("getbandwidthprices", json!({})),
        ("getenergyprices", json!({})),
        ("getburntrx", json!({})),
        ("getnodeinfo", json!({})),
        ("getblockbylatestnum", json!({"num": 1})),
        ("getblockbylimitnext", json!({"startNum": 11, "endNum": 13})),
        ("gettransactioncountbyblocknum", twelfth.clone()),
        ("gettransactioninfobyblocknum", twelfth),
        ("getdelegatedresourceaccountindex", of_a.clone()),
        ("getdelegatedresourceaccountindexv2", of_a.clone()),
        ("listwitnesses", json!({})),
        ("listexchanges", json!({})),
        ("getexchangebyid", json!({"id": 1})),
        ("getmarketorderbyid", json!({"value": "01"})),
        ("getmarketorderbyaccount", of_a),
        ("triggerconstantcontract", call.clone()),
    ];
    // The transaction of a constant call has the time of the host.
    let told = |mut answer: Value| {
        if let Some(answer) = answer.as_object_mut() {
            answer.remove("transaction");
        }
        answer
    };
    let share = ask(&state, "/wallet/getBrokerage", json!({"address": hex::encode(A)})).await;
    assert_eq!(share, json!({"brokerage": 11}));
    let mut before = Vec::new();
    for (path, body) in &reads {
        before.push(told(ask(&state, &format!("/wallet/{path}"), body.clone()).await));
    }
    let rows = |backend: &Arc<dyn KvBackend>| -> std::collections::BTreeMap<_, _> {
        backend.scan_all().unwrap().into_iter().collect()
    };
    let old: Vec<_> = stores.iter().map(|(_, backend)| rows(backend)).collect();
    write(2);
    let twelfth = block(12);
    let new: Vec<_> = stores.iter().map(|(_, backend)| rows(backend)).collect();
    let mut record = cb::BlockUndoRecord::new();
    for ((store, _), (old, new)) in stores.iter().zip(old.iter().zip(&new)) {
        for (key, _) in new.iter().filter(|(key, after)| old.get(*key) != Some(*after)) {
            record.push(cb::UndoEntry { store: *store, key: key.clone(), before: old.get(key).cloned() });
        }
    }
    undo.put(12, &record).unwrap();

    for ((path, body), before) in reads.iter().zip(before) {
        assert!(before.get("Error").is_none(), "{path}: {before}");
        let latest = told(ask(&state, &format!("/wallet/{path}"), body.clone()).await);
        if !["getmarketpairlist", "getmarketpricebypair"].contains(path) {
            assert_ne!(latest, before, "{path} is the same after both blocks");
        }
        let confirmed = told(ask(&state, &format!("/walletsolidity/{path}"), body.clone()).await);
        assert_eq!(confirmed, before, "{path}");
    }
    let reward = ask(&state, "/walletsolidity/getReward", json!({"address": hex::encode(A)})).await;
    assert_eq!(reward["reward"], 21, "the allowance, and 10 votes for each of two cycles");
    let book = ask(&state, "/walletsolidity/getmarketorderlistbypair", reads[8].1.clone()).await;
    assert_eq!(book["orders"][0]["sell_token_quantity_remain"], 1, "{book}");
    let by_id = |id: &str| ask(&state, "/walletsolidity/getblockbyid", json!({"value": id}));
    assert_eq!(by_id(&eleventh).await["blockID"], eleventh);
    assert_eq!(by_id(&twelfth).await, json!({}));
}

#[tokio::test]
async fn witnesses_are_told_with_the_votes_of_now() {
    use tron_chainbase as cb;
    let (dp, witnesses, votes) = (mem(), mem(), mem());
    let properties = cb::DynamicPropertiesStore::new(dp.clone());
    properties.put_long(b"CONSENSUS_LOGIC_OPTIMIZATION", 1);
    let (a, b) = (Address::from_raw(A), Address::from_raw(B));
    let third = {
        let mut third = [0xcc; 21];
        third[0] = 0x41;
        Address::from_raw(third)
    };
    let store = cb::WitnessStore::new(witnesses.clone());
    for (address, count) in [(&a, 10), (&b, 7), (&third, 7)] {
        let witness = tron_proto::Witness { address: address.as_bytes().to_vec(), vote_count: count, ..Default::default() };
        store.put(address, &witness).unwrap();
    }
    // Five votes went from the first to nobody.
    let vote = |count| tron_proto::Vote { vote_address: A.to_vec(), vote_count: count };
    let moved = tron_proto::Votes { address: B.to_vec(), old_votes: vec![vote(5)], new_votes: vec![vote(1)] };
    cb::VotesStore::new(votes.clone()).put(&b, &moved).unwrap();
    let backends = tron_rpc::EthCallBackends {
        accounts: mem(),
        code: mem(),
        storage: mem(),
        witnesses: witnesses.clone(),
        votes,
        contract_state: mem(),
        dyn_props: dp.clone(),
        delegated_resources: mem(),
        delegation: mem(),
        contracts: mem(),
        block_index: None,
    };
    let state = RpcState::new(mem(), mem(), mem(), mem(), dp, 1)
        .with_governance_stores(witnesses, mem(), mem(), mem(), mem(), mem())
        .with_eth_call_backends(backends);
    let page = |offset: i64, limit: i64| {
        ask(&state, "/wallet/getpaginatednowwitnesslist", json!({"offset": offset, "limit": limit}))
    };
    let row = |address: &Address, count: i64| json!({"address": hex::encode(address.as_bytes()), "voteCount": count});
    // Equal votes: the higher address first.
    assert_eq!(page(0, 9).await, json!({"witnesses": [row(&third, 7), row(&b, 7), row(&a, 6)]}));
    assert_eq!(page(2, 1).await, json!({"witnesses": [row(&a, 6)]}));
    assert_eq!((page(3, 1).await, page(0, 0).await), (json!({}), json!({})));
    properties.save_state_flag(1);
    let counted = page(0, 9).await;
    assert!(counted["Error"].as_str().unwrap().contains("maintenance period"), "{counted}");
}

#[tokio::test]
async fn a_waiting_transaction_and_a_receipt_are_told() {
    let (state, _, txids) = chain();
    let transaction = tron_proto::Transaction {
        raw_data: Some(tron_proto::transaction::Raw { timestamp: 5, ..Default::default() }),
        signature: vec![vec![7]],
        ..Default::default()
    };
    struct Waiting(tron_rpc::mempool::MempoolEntry);
    impl tron_rpc::Mempool for Waiting {
        fn submit_tron(&self, _: &[u8]) -> tron_rpc::SubmitOutcome {
            tron_rpc::SubmitOutcome::Unsupported
        }
        fn pending_snapshot(&self) -> Vec<tron_rpc::mempool::MempoolEntry> {
            vec![self.0.clone()]
        }
    }
    let list = "/wallet/gettransactionlistfrompending";
    assert_eq!(ask(&state, list, json!({})).await, json!({}));
    let id = tron_types::tx_id(&transaction).unwrap();
    let entry = tron_rpc::mempool::MempoolEntry { tx_id: id, raw_bytes: transaction.encode_to_vec(), received_at_ms: 1 };
    let info = tron_proto::TransactionInfo {
        id: txids[0].to_vec(),
        block_number: 1,
        block_time_stamp: 9,
        receipt: Some(tron_proto::ResourceReceipt { net_usage: 268, ..Default::default() }),
        ..Default::default()
    };
    let receipts = mem();
    let row = tron_proto::TransactionRet { transactioninfo: vec![info], ..Default::default() };
    tron_chainbase::TransactionRetStore::new(receipts.clone()).put(1, &row).unwrap();
    let state = state.with_mempool(Arc::new(Waiting(entry))).with_transaction_ret(receipts);
    assert_eq!(ask(&state, list, json!({})).await, json!({"txId": [hex::encode(id)]}));
    let of = |path: &'static str, id: String| {
        let state = &state;
        async move { ask(state, path, json!({"value": id})).await }
    };
    let told = of("/wallet/gettransactionfrompending", hex::encode(id)).await;
    assert_eq!((&told["txID"], &told["raw_data"]["timestamp"]), (&json!(hex::encode(id)), &json!(5)));
    assert_eq!(of("/wallet/gettransactionfrompending", hex::encode(txids[0])).await, json!({}));
    let receipt = of("/wallet/gettransactionreceiptbyid", hex::encode(txids[0])).await;
    assert_eq!(receipt, json!({"Receipt": {"net_usage": 268}}));
    assert_eq!(of("/wallet/gettransactionreceiptbyid", hex::encode(id)).await, json!({}));
    assert_eq!(ask(&state, "/net/listnodes", json!({})).await, json!({}));
}

/// One request makes a transaction of any type; those that have a request of
/// their own are made the same.
#[tokio::test]
async fn a_transaction_is_made_of_any_type_of_contract() {
    let (state, ..) = chain();
    let make = |body: Value| ask(&state, "/wallet/createCommonTransaction", body);
    for (path, kind, body) in [
        ("createtransaction", "TransferContract", json!({"owner_address": base58(A), "to_address": base58(B), "amount": 5})),
        ("freezebalancev2", "FreezeBalanceV2Contract", json!({"owner_address": base58(A), "frozen_balance": 9, "resource": "ENERGY"})),
        ("proposaldelete", "ProposalDeleteContract", json!({"owner_address": base58(A), "proposal_id": 3})),
    ] {
        let mut common = body.clone();
        common["contractType"] = json!(kind);
        for visible in [false, true] {
            let mut body = body.clone();
            body["visible"] = json!(visible);
            common["visible"] = json!(visible);
            let one = ask(&state, &format!("/wallet/{path}"), body).await;
            let other = make(common.clone()).await;
            assert_eq!(one["raw_data"]["contract"], other["raw_data"]["contract"], "{kind}: {one} {other}");
            assert_eq!((&other["visible"], other.get("signature")), (&json!(visible), None));
        }
    }
    let body = json!({"contractType": "VoteWitnessContract", "owner_address": hex::encode(A), "Permission_id": 2,
        "votes": [{"vote_address": hex::encode(B), "vote_count": 3}]});
    let contract = &make(body).await["raw_data"]["contract"][0];
    assert_eq!(contract["Permission_id"], 2);
    assert_eq!(contract["parameter"]["value"]["votes"], json!([{"vote_address": hex::encode(B), "vote_count": 3}]));
    for (body, error) in [
        (json!({}), "Field 'contractType' is missing"),
        (json!({"contractType": "Transfer"}), "invalid contractType: expect a ContractType name"),
        (json!({"contractType": "GetContract"}), "don't have this type: GetContract"),
        (json!({"contractType": "TransferContract", "Permission_id": "x"}), "invalid Permission_id: expect a 32-bit integer"),
        (json!({"contractType": "TransferContract", "amount": "x"}), "amount: \"x\" is not of its type"),
    ] {
        assert_eq!(make(body).await["Error"], error);
    }
}

/// The ABI of a new contract goes into its transaction, given as text or as a list.
#[tokio::test]
async fn a_new_contract_has_its_abi() {
    let (state, ..) = chain();
    let abi = json!([
        {"inputs": [{"internalType": "address", "name": "to", "type": "address"}], "name": "pay",
            "outputs": [{"internalType": "bool", "name": "", "type": "bool"}], "stateMutability": "nonpayable", "type": "function"},
        {"anonymous": false, "inputs": [{"indexed": true, "name": "to", "type": "address"}], "name": "Paid", "type": "event"},
        {"stateMutability": "payable", "type": "constructor"},
    ]);
    let make = |abi: Option<Value>| {
        let mut body = json!({"owner_address": hex::encode(A), "bytecode": "6001", "parameter": "02", "name": "Coin"});
        if let Some(abi) = abi {
            body["abi"] = abi;
        }
        ask(&state, "/wallet/deploycontract", body)
    };
    let told = |answer: &Value| answer["raw_data"]["contract"][0]["parameter"]["value"]["new_contract"]["abi"].clone();
    let expected = json!({"entrys": [
        {"inputs": [{"name": "to", "type": "address"}], "name": "pay", "outputs": [{"type": "bool"}],
            "stateMutability": "Nonpayable", "type": "Function"},
        {"inputs": [{"indexed": true, "name": "to", "type": "address"}], "name": "Paid", "type": "Event"},
        {"stateMutability": "Payable", "type": "Constructor"},
    ]});
    for given in [json!(abi.to_string()), abi] {
        assert_eq!(told(&make(Some(given)).await), expected);
    }
    // java takes one entry without its list, a kind by its number, and null for a field left out.
    let one = json!({"type": 2, "name": "f", "inputs": null});
    assert_eq!(told(&make(Some(one)).await), json!({"entrys": [{"type": "Function", "name": "f"}]}));
    for none in [None, Some(json!("[]")), Some(json!([])), Some(json!("null"))] {
        assert_eq!(told(&make(none).await), json!({}));
    }
    // An entry that is no object, a text that is no JSON and a kind it does not know are errors of java's parser.
    for wrong in [json!(""), json!("[5]"), json!("no"), json!([{"type": "no"}]), json!([{"inputs": [5]}])] {
        assert_eq!(make(Some(wrong)).await["Error"], "invalid abi");
    }
}

/// What a builder cannot read it says in `Error`, as text alone; a call in its
/// `result`, with java's exception.
#[tokio::test]
async fn a_builder_says_what_it_cannot_read() {
    let (state, ..) = chain();
    let (a, b) = (hex::encode(A), hex::encode(B));
    for (wrong, shown) in [(json!("x"), "\"x\""), (json!(1.5), "1.5")] {
        let asked = json!({"owner_address": a, "to_address": b, "amount": wrong});
        let answer = ask(&state, "/wallet/createtransaction", asked).await;
        assert_eq!(answer["Error"], format!("Couldn't parse integer: For input string: \"{shown}\""));
    }
    // A number may come as text.
    let asked = json!({"owner_address": a, "to_address": b, "amount": "1"});
    let made = ask(&state, "/wallet/createtransaction", asked).await;
    assert_eq!(made["raw_data"]["contract"][0]["parameter"]["value"]["amount"], 1, "{made}");

    for (asked, class) in [
        (json!({"owner_address": a}), "java.security.InvalidParameterException : contract_address isn't set."),
        (json!({"contract_address": b}), "java.security.InvalidParameterException : owner_address isn't set."),
        (json!({"owner_address": "zz", "contract_address": b}), "org.tron.core.services.http.servlets.JsonFormat$ParseException : "),
    ] {
        let answer = ask(&state, "/wallet/triggersmartcontract", asked).await;
        assert_eq!(answer["result"]["code"], "OTHER_ERROR", "{answer}");
        let text = hex::decode(answer["result"]["message"].as_str().unwrap()).unwrap();
        let text = String::from_utf8(text).unwrap();
        assert!(text.starts_with(&format!("class {class}")), "{text}");
    }
}

/// A multi-signature account names the permission it signs with: it goes into the
/// transaction of every builder. A memo goes where java takes one.
#[tokio::test(flavor = "multi_thread")]
async fn a_builder_takes_the_permission_and_the_memo() {
    let (state, [seven, ..]) = contracts();
    let (a, b) = (hex::encode(A), hex::encode(B));
    let permission = json!({"threshold": 1, "keys": [{"address": a, "weight": 1}]});
    let builders = [
        ("createtransaction", json!({"to_address": b, "amount": 1}), true),
        ("transferasset", json!({"to_address": b, "asset_name": "0x31", "amount": 1}), true),
        ("marketsellasset", json!({"sell_token_id": "0x5f", "sell_token_quantity": 1, "buy_token_id": "0x31", "buy_token_quantity": 1}), true),
        ("marketcancelorder", json!({"order_id": "0x01"}), true),
        ("triggerconstantcontract", json!({"contract_address": hex::encode(seven)}), true),
        ("triggersmartcontract", json!({"contract_address": hex::encode(seven)}), false),
        ("deploycontract", json!({"bytecode": "00"}), false),
        ("updatesetting", json!({"contract_address": b}), false),
        ("updateenergylimit", json!({"contract_address": b}), false),
        ("clearabi", json!({"contract_address": b}), false),
        ("freezebalancev2", json!({"frozen_balance": 1}), false),
        ("unfreezebalancev2", json!({"unfreeze_balance": 1}), false),
        ("withdrawexpireunfreeze", json!({}), false),
        ("cancelallunfreezev2", json!({}), false),
        ("delegateresource", json!({"receiver_address": b, "balance": 1}), false),
        ("undelegateresource", json!({"receiver_address": b, "balance": 1}), false),
        ("freezebalance", json!({"frozen_balance": 1}), false),
        ("unfreezebalance", json!({}), false),
        ("votewitnessaccount", json!({"votes": [{"vote_address": b, "vote_count": 1}]}), false),
        ("withdrawbalance", json!({}), false),
        ("createwitness", json!({"url": "0x61"}), false),
        ("updatewitness", json!({"update_url": "0x61"}), false),
        ("updateBrokerage", json!({"brokerage": 7}), false),
        ("createaccount", json!({"account_address": b}), false),
        ("updateaccount", json!({"account_name": "0x61"}), false),
        ("setaccountid", json!({"account_id": "0x61"}), false),
        ("accountpermissionupdate", json!({"owner": permission}), false),
        ("createassetissue", json!({"name": "0x61"}), false),
        ("updateasset", json!({}), false),
        ("participateassetissue", json!({"to_address": b, "asset_name": "0x31", "amount": 1}), false),
        ("unfreezeasset", json!({}), false),
        ("proposalcreate", json!({"parameters": [{"key": 0, "value": 1}]}), false),
        ("proposalapprove", json!({"proposal_id": 1}), false),
        ("proposaldelete", json!({"proposal_id": 1}), false),
        ("exchangecreate", json!({"first_token_id": "0x5f", "second_token_id": "0x31"}), false),
        ("exchangeinject", json!({"token_id": "0x5f"}), false),
        ("exchangewithdraw", json!({"token_id": "0x5f"}), false),
        ("exchangetransaction", json!({"token_id": "0x5f"}), false),
    ];
    let mut wrong_answers = Vec::new();
    for (path, body, memo) in builders {
        let make = |permission: Value, visible: bool, extra: &str| {
            let mut body = body.clone();
            body["owner_address"] = json!(a);
            body["visible"] = json!(visible);
            body["Permission_id"] = permission;
            body["extra_data"] = json!(extra);
            let state = &state;
            async move {
                let answer = ask(state, &format!("/wallet/{path}"), body).await;
                if answer.get("transaction").is_some() { answer["transaction"].clone() } else { answer }
            }
        };
        for (given, told) in [(json!(2), json!(2)), (json!("3"), json!(3)), (json!(0), Value::Null), (json!(-1), Value::Null)] {
            let made = make(given.clone(), false, "").await;
            let raw = hex::decode(made["raw_data_hex"].as_str().unwrap_or("")).unwrap();
            if made["raw_data"]["contract"][0]["Permission_id"] != told
                || made["txID"] != hex::encode(tron_crypto::hash::sha256(&raw))
            {
                wrong_answers.push(format!("{path} {given}: {made}"));
            }
        }
        for wrong in [json!("x"), json!(2_147_483_648i64), json!(1.5), Value::Null] {
            let answer = make(wrong.clone(), false, "").await;
            let text = "invalid Permission_id: expect a 32-bit integer";
            let expected = if path.starts_with("trigger") {
                let text = format!("class org.tron.core.exception.InvalidHttpParameterException : {text}");
                json!({"result": {"code": "OTHER_ERROR", "message": hex::encode(text)}})
            } else {
                json!({"Error": text, "code": -32602})
            };
            if answer != expected {
                wrong_answers.push(format!("{path} {wrong}: {answer}"));
            }
        }
        // Text comes in, but java prints a memo in hexadecimal always.
        for (visible, extra, told) in [(false, "6869", "6869"), (false, "0x869", "0869"), (true, "hi", "6869")] {
            let told = if memo { json!(told) } else { Value::Null };
            let made = make(json!(2), visible, extra).await;
            if made["raw_data"]["data"] != told {
                wrong_answers.push(format!("{path} {extra}: {made}"));
            }
        }
    }
    assert!(wrong_answers.is_empty(), "{}", wrong_answers.join("\n"));
}

/// The code of a new contract comes with or without 0x, its parameters behind it.
/// Code that cannot be read is refused, not left out.
#[tokio::test]
async fn a_new_contract_has_its_code() {
    let (state, ..) = chain();
    let make = |bytecode: &str, parameter: &str| {
        let body = json!({"owner_address": hex::encode(A), "bytecode": bytecode, "parameter": parameter});
        ask(&state, "/wallet/deploycontract", body)
    };
    for (bytecode, parameter) in [("6001", "02"), ("0x6001", "0x02"), ("6001", "0x02")] {
        let made = make(bytecode, parameter).await;
        assert_eq!(made["raw_data"]["contract"][0]["parameter"]["value"]["new_contract"]["bytecode"], "600102", "{made}");
    }
    for (bytecode, parameter) in [("60zz", ""), ("6001", "zz")] {
        let answer = make(bytecode, parameter).await;
        assert!(answer["Error"].is_string(), "{answer}");
    }
}

/// Names, sites and ids are given in hexadecimal and with `visible` as text, where
/// java takes `0x…` for text too. The id of an order is hexadecimal always.
#[tokio::test]
async fn a_builder_reads_bytes_as_java() {
    let (state, ..) = chain();
    let (a, b) = (hex::encode(A), hex::encode(B));
    // `None` is an error, null a field that is not set.
    let hexadecimal = [
        (json!("6162"), Some(json!("6162"))),
        (json!("0x6162"), Some(json!("6162"))),
        (json!("612"), Some(json!("0612"))),
        (json!(""), Some(Value::Null)),
        (Value::Null, Some(Value::Null)),
        (json!("zz"), None),
        (json!("é"), None),
        (json!(5), None),
    ];
    let text = [
        (json!("6162"), Some(json!("6162"))),
        (json!("0x6162"), Some(json!("0x6162"))),
        (json!("612"), Some(json!("612"))),
        (json!(""), Some(Value::Null)),
        (Value::Null, Some(Value::Null)),
        (json!("zz"), Some(json!("zz"))),
        (json!("é"), Some(json!("é"))),
        (json!(5), None),
    ];
    let mut wrong = Vec::new();
    for (path, field) in [
        ("transferasset", "asset_name"),
        ("participateassetissue", "asset_name"),
        ("createassetissue", "name"),
        ("createassetissue", "abbr"),
        ("createassetissue", "description"),
        ("createassetissue", "url"),
        ("updateasset", "description"),
        ("updateasset", "url"),
        ("updateaccount", "account_name"),
        ("setaccountid", "account_id"),
        ("createwitness", "url"),
        ("updatewitness", "update_url"),
        ("exchangecreate", "first_token_id"),
        ("exchangecreate", "second_token_id"),
        ("exchangeinject", "token_id"),
        ("exchangewithdraw", "token_id"),
        ("exchangetransaction", "token_id"),
        ("marketsellasset", "sell_token_id"),
        ("marketsellasset", "buy_token_id"),
        ("marketcancelorder", "order_id"),
    ] {
        for visible in [false, true] {
            let cases = if visible && field != "order_id" { &text } else { &hexadecimal };
            for (given, told) in cases {
                let mut body = json!({"owner_address": a, "to_address": b, "visible": visible});
                body[field] = given.clone();
                let made = ask(&state, &format!("/wallet/{path}"), body).await;
                let value = &made["raw_data"]["contract"][0]["parameter"]["value"];
                let right = match told {
                    Some(told) => value["owner_address"].is_string() && value[field] == *told,
                    None => made["Error"].is_string(),
                };
                if !right {
                    wrong.push(format!("{path} {field} {given} visible {visible}: {made}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// What a builder is not told stays unset in the contract: java has no values of
/// its own for it.
#[tokio::test]
async fn a_builder_adds_nothing_it_was_not_told() {
    let (state, ..) = chain();
    let (a, b) = (hex::encode(A), hex::encode(B));
    let vote = json!([{"vote_address": b, "vote_count": 1}]);
    let key = json!([{"address": a, "weight": 1}]);
    for (path, asked, expected) in [
        ("deploycontract", json!({"bytecode": "00"}), json!({"new_contract": {"origin_address": a, "abi": {}, "bytecode": "00"}})),
        ("updatesetting", json!({"contract_address": b}), json!({"contract_address": b})),
        ("updatebrokerage", json!({}), json!({})),
        ("freezebalance", json!({"frozen_balance": 1}), json!({"frozen_balance": 1})),
        ("proposalapprove", json!({"proposal_id": 1}), json!({"proposal_id": 1})),
        ("createassetissue", json!({"name": "0x61"}), json!({"name": "61"})),
        ("votewitnessaccount", json!({"votes": vote}), json!({"votes": vote})),
        ("votewitnessaccount", json!({"votes": vote, "support": true}), json!({"votes": vote, "support": true})),
        ("accountpermissionupdate", json!({"owner": {"keys": key}}), json!({"owner": {"keys": key}})),
    ] {
        let (mut body, mut expected) = (asked, expected);
        body["owner_address"] = json!(a);
        expected["owner_address"] = json!(a);
        let made = ask(&state, &format!("/wallet/{path}"), body).await;
        assert_eq!(made["raw_data"]["contract"][0]["parameter"]["value"], expected, "{path}: {made}");
    }
}

/// A constant call that names no contract runs its data as the constructor of a
/// new one: the answer has the code it would leave and the energy of keeping it.
#[tokio::test(flavor = "multi_thread")]
async fn a_call_without_a_contract_tries_out_a_deployment() {
    let (state, _) = contracts();
    let constant = |body: Value| ask(&state, "/wallet/triggerconstantcontract", body);
    let runtime = "600760005260206000f3";
    // The ten bytes of `runtime` into memory, and back as the contract's code.
    let constructor = format!("69{runtime}600052600a6016f3");
    let deploy = |data: &str| json!({"owner_address": hex::encode(A), "data": data});

    let answer = constant(deploy(&constructor)).await;
    assert_eq!(answer["result"], json!({"result": true}), "{answer}");
    assert_eq!(answer["constant_result"], json!([runtime]));
    // Two hundred for every byte of the code, and the constructor's own.
    let energy = answer["energy_used"].as_u64().unwrap();
    assert!((2_001..2_100).contains(&energy), "{answer}");
    let tx = &answer["transaction"];
    assert_eq!(
        tx["raw_data"]["contract"],
        json!([{"type": "CreateSmartContract", "parameter": {
            "type_url": "type.googleapis.com/protocol.CreateSmartContract",
            "value": {"owner_address": hex::encode(A), "new_contract": {
                "origin_address": hex::encode(A),
                "bytecode": constructor,
                "consume_user_resource_percent": 100,
                "origin_energy_limit": 1,
            }},
        }}])
    );
    let id = hex::decode(tx["txID"].as_str().unwrap()).unwrap();
    let address = tron_crypto::hash::keccak256(&[&id[..], &A].concat());
    assert_eq!(tx["contract_address"], format!("41{}", hex::encode(&address[12..])));

    let answer = constant(deploy("60006000fd")).await;
    assert_eq!(answer["result"], json!({"result": true, "message": hex::encode("REVERT opcode executed")}));
    let answer = constant(deploy("fe")).await;
    assert_eq!(answer["result"]["code"], "OTHER_ERROR", "{answer}");
    let estimate = |body: Value| ask(&state, "/wallet/estimateenergy", body);
    let answer = estimate(deploy(&constructor)).await;
    assert_eq!(answer["result"], json!({"result": true}), "{answer}");
    assert!(answer["energy_required"].as_u64().unwrap() >= energy, "{answer}");
    assert!(answer["energy_breakdown"]["ops_executed"].as_u64().unwrap() > 0, "{answer}");

    let nobody = json!({"data": constructor});
    let nothing = json!({"owner_address": hex::encode(A)});
    let mut both = deploy(&constructor);
    both["function_selector"] = json!("seven()");
    for (body, text) in [
        (nobody, "owner_address isn't set."),
        (nothing, "At least one of contract_address and data must be set."),
        (both, "While trying to deploy, function_selector and data can not be both set."),
    ] {
        let text = format!("class java.security.InvalidParameterException : {text}");
        let refused = json!({"result": {"code": "OTHER_ERROR", "message": hex::encode(text)}});
        assert_eq!(constant(body.clone()).await, refused, "{body}");
        assert_eq!(estimate(body.clone()).await, refused, "{body}");
    }
}

async fn post(state: &RpcState, uri: &str, kind: Option<&str>, body: &str) -> Value {
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let mut request = axum::http::Request::post(uri);
    if let Some(kind) = kind {
        request = request.header("Content-Type", kind);
    }
    let request = request.body(axum::body::Body::from(body.to_owned())).unwrap();
    let answer = tron_rpc::http_rest::router(state.clone()).oneshot(request).await.unwrap();
    assert_eq!(answer.status(), 200, "{uri} {body}");
    let body = answer.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&body).unwrap()
}

/// A form is read as one, JSON whatever it is said to be: `curl -d` calls it a form.
#[tokio::test]
async fn a_body_is_a_form_or_json() {
    const FORM: Option<&str> = Some("application/x-www-form-urlencoded");
    let (state, ids, _) = chain();
    let account = tron_proto::Account { address: A.to_vec(), balance: 5, ..Default::default() };
    state.accounts.put(&Address::from_raw(A), &account).unwrap();
    let by_id = json!({"value": ids[1]});
    let block = ask(&state, "/wallet/getblockbyid", by_id.clone()).await;
    assert_eq!(block["blockID"], ids[1]);
    for kind in [FORM, Some("text/plain"), Some("application/json; charset=utf-8"), None] {
        assert_eq!(post(&state, "/wallet/getblockbyid", kind, &by_id.to_string()).await, block, "{kind:?}");
    }
    assert_eq!(post(&state, "/wallet/getblockbyid", FORM, &format!("value={}", ids[1])).await, block);
    assert_eq!(post(&state, "/wallet/getblock", FORM, "{\"id_or_num\": 1}").await["blockID"], ids[1]);
    assert_eq!(post(&state, "/wallet/getblock", FORM, "id_or_num=1").await["blockID"], ids[1]);
    assert_eq!(post(&state, "/wallet/getblock", None, "").await["blockID"], ids[2]);
    let asked = format!("address={}&visible=true", base58(A));
    assert_eq!(post(&state, "/wallet/getaccount", FORM, &asked).await["address"], base58(A));
    let escaped = format!("%61ddress={}&visible=%74rue&", base58(A));
    assert_eq!(post(&state, "/wallet/getaccount", FORM, &escaped).await["address"], base58(A));

    let pairs = |n: usize| format!("{}value={}", "a=1&".repeat(n - 1), ids[1]);
    assert_eq!(post(&state, "/wallet/getblockbyid", FORM, &pairs(1000)).await, block);
    for (kind, body, error) in [
        (FORM, pairs(1001), "form has too many parameters, the limit is 1000"),
        (FORM, "value=%zz".into(), "INVALID form body"),
        (FORM, "value=%4".into(), "INVALID form body"),
        // The media type is compared as a whole.
        (Some("application/x-www-form-urlencoded; charset=utf-8"), "value=1".into(), "INVALID JSON body"),
        (Some("application/json"), "value=1".into(), "INVALID JSON body"),
        (Some("application/json"), "{\"value\":".into(), "INVALID JSON body"),
        (Some("application/json"), "[1]".into(), "INVALID JSON body"),
        (Some("application/json"), String::new(), "1:1: Expected \"{\"."),
        (FORM, String::new(), "1:1: Expected \"{\"."),
    ] {
        for path in ["getblockbyid", "getaccountbalance", "broadcasttransaction", "freezebalancev2"] {
            let refused = post(&state, &format!("/wallet/{path}"), kind, &body).await;
            assert_eq!(refused["Error"], error, "{path} {kind:?}");
        }
    }
    // A number is taken as text too; a name given twice is a list.
    assert_eq!(post(&state, "/wallet/getblockbynum", FORM, "num=1").await, block);
    assert_eq!(ask(&state, "/wallet/getblockbynum", json!({"num": "1"})).await, block);
    for body in ["num=x", "num=1&num=2"] {
        assert!(post(&state, "/wallet/getblockbynum", FORM, body).await.get("Error").is_some(), "{body}");
    }
    let asked = format!("owner_address={0}&receiver_address={0}&balance=5&lock=true&visible=true", base58(A));
    let made = post(&state, "/wallet/delegateresource", FORM, &asked).await;
    let value = &made["raw_data"]["contract"][0]["parameter"]["value"];
    assert_eq!((&value["balance"], &value["lock"]), (&json!(5), &json!(true)), "{made}");
}

/// With `int64_as_string=true` in the query of a GET the numbers of 64 bits are text.
#[tokio::test(flavor = "multi_thread")]
async fn large_numbers_are_text_where_it_is_asked_for() {
    let (state, ..) = chain();
    let state = state.with_governance_stores(mem(), mem(), mem(), mem(), mem(), mem());
    let account = tron_proto::Account { address: A.to_vec(), balance: i64::MAX, ..Default::default() };
    state.accounts.put(&Address::from_raw(A), &account).unwrap();
    state.dyn_props.put_long(b"MAINTENANCE_TIME_INTERVAL", 21_600_000);
    let address = hex::encode(A);
    for (asked, at, number) in [
        (format!("getaccount?address={address}"), "/balance", json!(i64::MAX)),
        ("getblockbynum?num=1".into(), "/block_header/raw_data/number", json!(1)),
        ("getburntrx?".into(), "/burnTrxAmount", json!(0)),
        ("getpendingsize?".into(), "/pendingSize", json!(0)),
        (format!("getReward?address={address}"), "/reward", json!(0)),
        ("gettransactioncountbyblocknum?num=1".into(), "/count", json!(1)),
        ("getchainparameters?".into(), "/chainParameter/0/value", json!(21_600_000)),
    ] {
        let read = |more: &'static str| {
            let (state, asked) = (state.clone(), asked.clone());
            async move {
                let answer: Value = serde_json::from_str(&by_get(&state, &format!("/wallet/{asked}{more}")).await.1).unwrap();
                answer.pointer(at).cloned()
            }
        };
        assert_eq!(read("&int64_as_string=false").await, Some(number.clone()), "{asked}");
        for more in ["&int64_as_string=true", "&int64_as_string=TRUE"] {
            assert_eq!(read(more).await, Some(json!(number.to_string())), "{asked}{more}");
        }
    }
    // Smaller ones stay numbers, and a POST is not asked.
    let brokerage = by_get(&state, &format!("/wallet/getBrokerage?address={address}&int64_as_string=true")).await.1;
    assert_eq!(serde_json::from_str::<Value>(&brokerage).unwrap(), json!({"brokerage": 20}));
    let block = post(&state, "/wallet/getblockbynum?int64_as_string=true", None, "{\"num\": 1}").await;
    assert_eq!(block["block_header"]["raw_data"]["number"], 1);
}

/// The balance is that of the block that was named, and the answer names the block
/// that made it so. What is not known is an error, not the balance of now.
#[tokio::test(flavor = "multi_thread")]
async fn a_balance_is_that_of_the_block_it_is_asked_for() {
    use tron_chainbase as cb;
    use tron_chainbase::UndoStoreId::Accounts;
    let backend = mem();
    let (state, mut ids, _) = chain();
    let mut state = state.with_state_changes(Default::default());
    state.accounts = Arc::new(cb::AccountStore::new(backend.clone()));
    let row = |address: [u8; 21], balance: i64, latest_consume_time: i64| {
        let account = tron_proto::Account { address: address.to_vec(), balance, latest_consume_time, ..Default::default() };
        state.accounts.put(&Address::from_raw(address), &account).unwrap();
        backend.get(&address).unwrap()
    };
    let stores = vec![(Accounts, backend.clone())];
    // Its blocks have no ids, so it is read past the writer.
    let rows = mem();
    let archive = tron_index::ArchiveWriter::new(rows.clone(), Some(cb::BlockUndoStore::new(mem())), stores.clone());
    archive.check_or_init().unwrap();
    row(B, 3, 0);
    let mut before = row(A, 5, 0);
    // The third block changes the account, but not its balance; the archive begins
    // after the first.
    for (number, change) in [(2, Some((7, 0))), (3, Some((7, 9))), (4, Some((9, 9))), (5, None)] {
        let after = change.map(|(balance, time)| row(A, balance, time));
        let changes: Vec<_> = after
            .iter()
            .map(|after| tron_index::DeltaRef { store: Accounts, key: &A, before: before.as_deref(), after: after.as_deref() })
            .collect();
        archive.on_block_applied(number, Some(&changes)).unwrap();
        before = after.unwrap_or(before);
    }
    for number in 3..=5i64 {
        let mut id = [0x77; 32];
        id[..8].copy_from_slice(&number.to_be_bytes());
        state.block_index.put(&tron_types::BlockId::from_raw(id)).unwrap();
        state.dyn_props.save_latest_block_header_number(number);
        ids.push(hex::encode(id));
    }
    let asked = |state: &RpcState, address: [u8; 21], number: i64, hash: &str| {
        let (state, hash) = (state.clone(), hash.to_owned());
        async move {
            let body = json!({
                "account_identifier": {"address": hex::encode(address)},
                "block_identifier": {"hash": hash, "number": number},
            });
            ask(&state, "/wallet/getaccountbalance", body).await
        }
    };
    let told = |balance: i64, number: usize| {
        json!({"balance": balance, "block_identifier": {"hash": ids[number], "number": number}})
    };
    let archived = state.clone().with_archive(tron_rpc::ArchiveApiState::new(tron_index::ArchiveReader::at_rest(rows), stores));
    for (address, number, balance, changed) in
        [(A, 1, 5, 1), (A, 2, 7, 2), (A, 3, 7, 2), (A, 4, 9, 4), (A, 5, 9, 4), (B, 5, 3, 1)]
    {
        let answer = asked(&archived, address, number, &ids[number as usize]).await;
        assert_eq!(answer, told(balance, changed), "{number}");
    }
    let mut stranger = [0xcc; 21];
    stranger[0] = 0x41;
    assert_eq!(asked(&archived, stranger, 3, &ids[3]).await, told(0, 3));

    // Without the archive only the balance of the last block is known.
    assert_eq!(asked(&state, A, 5, &ids[5]).await, told(9, 5));
    for (state, number) in [(&state, 4), (&archived, 0)] {
        let refused = asked(state, A, number, &ids[number as usize]).await;
        let text = refused["Error"].as_str().unwrap();
        assert!(text.contains(&format!("block {number}")) && text.contains("archive"), "{refused}");
        assert!(refused.get("balance").is_none(), "{refused}");
    }
    for (hash, number, error) in [
        (&ids[2][..], 3, "number and hash do not match"),
        ("abcdef", 2, "block_identifier hash length not equals 32"),
        (&ids[2][..], -1, "block_identifier number less than 0"),
        (&ids[2][..], 9, "number: 9 is not found!"),
    ] {
        assert_eq!(asked(&archived, A, number, hash).await["Error"], error);
    }

    // The chain goes over to another branch and back while the answer is made: once, and
    // each time anew.
    let index = Arc::new(OtherBranch { rows: mem(), filters: archived.filters.clone(), times: 0.into(), fails: false.into() });
    for number in 0..=5 {
        let id = state.block_index.get(number).unwrap();
        cb::BlockIndexStore::new(index.clone()).put(&id).unwrap();
    }
    let mut changing = archived.clone();
    changing.block_index = Arc::new(cb::BlockIndexStore::new(index.clone()));
    let times = |times| index.times.store(times, std::sync::atomic::Ordering::SeqCst);
    times(1);
    assert_eq!(asked(&changing, A, 3, &ids[3]).await, told(7, 2));
    times(usize::MAX);
    let began = std::time::Instant::now();
    let refused = asked(&changing, A, 3, &ids[3]).await;
    assert!(refused["Error"].as_str().unwrap().contains("changing its branch"), "{refused}");
    assert!(began.elapsed() >= std::time::Duration::from_millis(30), "it is not asked again at once");
    times(0);
    // A read that failed does not say that there is nothing.
    index.fails.store(true, std::sync::atomic::Ordering::SeqCst);
    let refused = asked(&changing, A, 3, &ids[3]).await;
    assert!(!refused["Error"].as_str().unwrap().contains("not found"), "{refused}");
    // Nor is the archive taken for none, whose answer would name the last block.
    let unread = tron_index::ArchiveReader::at_rest(index.clone());
    let unread = state.clone().with_archive(tron_rpc::ArchiveApiState::new(unread, vec![(Accounts, backend.clone())]));
    let refused = asked(&unread, A, 5, &ids[5]).await;
    assert!(refused["Error"].as_str().unwrap().contains("a bad disk"), "{refused}");

    // It goes over for good once the asked block has been looked at.
    let other = |number: i64| {
        let mut id = [0xdd; 32];
        id[..8].copy_from_slice(&number.to_be_bytes());
        tron_types::BlockId::from_raw(id)
    };
    let index = archived.block_index.clone();
    let switching = archived.clone().with_committed_read_gate(CommittedReadGate::new(move |read| {
        let answer = read();
        for number in 2..=5 {
            index.put(&other(number)).unwrap();
        }
        answer
    }));
    let refused = asked(&switching, A, 3, &ids[3]).await;
    assert_eq!(refused["Error"], "number and hash do not match", "{refused}");

    // The next block is there, and the archive has not been told of it.
    let mut id = [0x77; 32];
    id[..8].copy_from_slice(&6i64.to_be_bytes());
    archived.block_index.put(&tron_types::BlockId::from_raw(id)).unwrap();
    archived.dyn_props.save_latest_block_header_number(6);
    let refused = asked(&archived, A, 6, &hex::encode(id)).await;
    assert!(refused["Error"].as_str().unwrap().contains("the archive of states does not have block 6 yet"), "{refused}");
}

/// An index of blocks that has another branch's block 2 so many times, after which the
/// chain is back on its own.
struct OtherBranch {
    rows: Arc<dyn KvBackend>,
    filters: Arc<tron_rpc::FilterRegistry>,
    times: std::sync::atomic::AtomicUsize,
    fails: std::sync::atomic::AtomicBool,
}

impl KvBackend for OtherBranch {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.fails.load(SeqCst) {
            return Err(tron_chainbase::KvError::Backend("a bad disk".into()));
        }
        let left = self.times.load(SeqCst);
        if key != 2i64.to_be_bytes() || left == 0 {
            return self.rows.get(key);
        }
        self.times.store(left - 1, SeqCst);
        self.filters.block_renamed();
        let mut id = [0xdd; 32];
        id[..8].copy_from_slice(key);
        Ok(Some(id.to_vec()))
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.rows.delete(key)
    }
}

/// Rows before whose next reading something happens.
struct Before {
    rows: Arc<dyn KvBackend>,
    happens: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl KvBackend for Before {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        let happens = self.happens.lock().unwrap().take();
        if let Some(happens) = happens {
            happens();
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

/// A node with a witness has no gate, and gRPC has none. The state may be of another block
/// than the last one clients see: of the next one already, written whole or in part, or,
/// before a branch is taken back, of its blocks. The count of changes tells, of undo
/// records as well as of layers; without it and without a gate nothing is told.
#[test]
fn a_balance_of_now_is_that_of_the_last_block_that_is_seen() {
    for undo_records in [true, false] {
        balance_of_now(undo_records);
    }
}

fn balance_of_now(undo_records: bool) {
    use tron_chainbase as cb;
    let (accounts, props) = (mem(), mem());
    let read = Arc::new(Before { rows: accounts.clone(), happens: None.into() });
    let state = RpcState::new(read.clone(), mem(), mem(), mem(), props.clone(), 1);
    let stores = vec![(cb::UndoStoreId::Accounts, accounts.clone()), (cb::UndoStoreId::DynProps, props.clone())];
    let undo = cb::BlockUndoStore::new(mem());
    let changes = undo.changes().clone();
    let untold = state.clone();
    let state = match undo_records {
        true => state.with_final_state(undo, stores),
        false => state.with_state_changes(changes.clone()),
    };
    let written = cb::DynamicPropertiesStore::new(props);
    let index = state.block_index.clone();
    let id = |number: i64| {
        let mut id = [0x77; 32];
        id[..8].copy_from_slice(&number.to_be_bytes());
        tron_types::BlockId::from_raw(id)
    };
    let write_account = move |number: i64| {
        let account = tron_proto::Account { address: A.to_vec(), balance: number * 10, ..Default::default() };
        cb::AccountStore::new(accounts.clone()).put(&Address::from_raw(A), &account).unwrap();
    };
    let write_head = move |number: i64| {
        written.save_latest_block_header_number(number);
        written.save_latest_block_header_hash(id(number).as_bytes());
        index.put(&id(number)).unwrap();
    };
    let asked = |state: &RpcState, number: i64| {
        let answer = tron_rpc::methods::balance_at(&Address::from_raw(A), number, id(number).as_bytes(), state);
        answer.map(|answer| answer.balance).map_err(|e| e.message)
    };
    let refused = |answer: Result<i64, String>, why: &str| {
        assert!(answer.as_ref().is_err_and(|e| e.contains(why)), "undo records {undo_records}: {answer:?}");
    };
    write_account(1);
    write_head(1);
    state.filters.show(tron_rpc::LastBlock { id: id(1), time: 0 });
    assert_eq!(asked(&state, 1), Ok(10));
    refused(asked(&untold, 1), "whose state");
    let gated = untold.clone().with_committed_read_gate(CommittedReadGate::new(|read| read()));
    assert_eq!(asked(&gated, 1), Ok(10));

    // Block 2 is written once the state has been found to be of block 1, before the
    // account is read; its account comes before its head.
    let (written, by) = (Arc::new(std::sync::Barrier::new(2)), changes.clone());
    let (half, writer) = (written.clone(), std::sync::mpsc::channel());
    let (begin, begun) = writer;
    let writing = std::thread::spawn(move || {
        begun.recv().unwrap();
        by.changing(|| {
            write_account(2);
            half.wait();
            // The first answer has been refused by now.
            half.wait();
            write_head(2);
            Ok::<_, ()>(())
        })
        .unwrap();
    });
    let half = written.clone();
    *read.happens.lock().unwrap() = Some(Box::new(move || {
        begin.send(()).unwrap();
        half.wait();
    }));
    refused(asked(&state, 1), "a block is being applied");
    written.wait();
    writing.join().unwrap();
    // Then the block is there and is not shown yet.
    refused(asked(&state, 1), "a block is being applied, ask again");
    state.filters.show(tron_rpc::LastBlock { id: id(2), time: 0 });
    assert_eq!(asked(&state, 2), Ok(20));
}
