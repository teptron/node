//! Shielded transfers of Nile at the door of the pool, with the proofs they really
//! carry. The chain is the process's, so this has a process of its own.

use std::sync::Arc;

use prost::Message as _;
use serde_json::{json, Value};
use tron_chainbase::{AccountStore, DynamicPropertiesStore, KvBackend, MemBackend};
use tron_crypto::address::Address;
use tron_executor::StateBackends;
use tron_mempool::{MempoolError, RefusalCode, TxMempool};
use tron_node::mempool_validator::{build, refusals};
use tron_proto::transaction::Raw;
use tron_proto::{decode_lenient, Account, ShieldedTransferContract, Transaction};

const SHIELDED_TO_TWO: &str = include_str!("../../tron-executor/tests/fixtures/shielded/9011224.txt");
const TO_SHIELDED: &str = include_str!("../../tron-executor/tests/fixtures/shielded/42121573.txt");

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

/// The time of the block before the transaction's own.
fn time_of_the_head(text: &str) -> i64 {
    let block_time: i64 = text.lines().find_map(|line| line.strip_prefix("timestamp ")).unwrap().parse().unwrap();
    block_time - 3_000
}

/// The transaction and the pool of a node whose head is the block before its own.
fn case(text: &str) -> (Transaction, TxMempool) {
    tron_types::set_chain(tron_types::Chain::Nile);
    let all = |name: &str| -> Vec<Vec<u8>> {
        let values = text.lines().filter_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
        values.map(|value| hex::decode(value).unwrap()).collect()
    };
    let raw = decode_lenient::<Raw>(&all("raw_data")[0]).unwrap();
    let transfer = &raw.contract[0].parameter.as_ref().unwrap().value;
    let transfer = decode_lenient::<ShieldedTransferContract>(transfer).unwrap();
    let state = StateBackends {
        accounts: mem(),
        witnesses: mem(),
        votes: mem(),
        delegation: mem(),
        delegated_resources: mem(),
        delegated_resource_account_index: None,
        dyn_props: mem(),
        proposals: mem(),
        name_index: mem(),
        id_index: mem(),
        asset_v1: mem(),
        asset_v2: mem(),
        contracts: mem(),
        abi: mem(),
        exchange_v1: mem(),
        exchange_v2: mem(),
        market_orders: mem(),
        market_account: mem(),
        nullifiers: mem(),
        merkle_trees: Some(mem()),
        code: None,
        storage_row: None,
        contract_state: None,
        chain: None,
        block_index: None,
        witness_schedule: None,
        reward_vi: None,
        account_asset: None,
    };
    let properties = DynamicPropertiesStore::new(state.dyn_props.clone());
    properties.save_latest_block_header_timestamp(time_of_the_head(text));
    for (key, value) in [
        (&b" ALLOW_SAME_TOKEN_NAME"[..], 1),
        (b"ALLOW_SHIELDED_TRANSACTION", 1),
        (b"SHIELDED_TRANSACTION_FEE", 10_000_000),
        (b"SHIELDED_TRANSACTION_CREATE_ACCOUNT_FEE", 10_000_000),
        (b"TOTAL_SHIELDED_POOL_VALUE", 1_000_000_000),
    ] {
        properties.put_long(key, value);
    }
    let sender = &transfer.transparent_from_address;
    if !sender.is_empty() {
        let account = Account {
            address: sender.clone(),
            asset_v2: [("1000016".to_string(), transfer.from_amount)].into(),
            ..Default::default()
        };
        AccountStore::new(state.accounts.clone())
            .put(&Address::from_raw(sender.as_slice().try_into().unwrap()), &account)
            .unwrap();
    }
    state.merkle_trees.as_ref().unwrap().put(&all("root_before")[0], &all("tree_before")[0]).unwrap();
    let pool = TxMempool::new(Default::default())
        .with_properties(properties)
        .with_refusals(refusals(&state))
        .with_validator(build(&state));
    (Transaction { raw_data: Some(raw), signature: all("signature"), ..Default::default() }, pool)
}

#[test]
fn a_transfer_java_took_is_taken() {
    for text in [SHIELDED_TO_TWO, TO_SHIELDED] {
        let (tx, pool) = case(text);
        pool.submit(&tx.encode_to_vec()).unwrap();
    }
}

#[test]
fn a_wrong_signature_or_proof_is_refused() {
    let refused = |tx: &Transaction, pool: &TxMempool| match pool.submit(&tx.encode_to_vec()).unwrap_err() {
        MempoolError::ValidationFailed(refusal) => (refusal.code, refusal.reason),
        other => (other.refusal_code(), other.to_string()),
    };
    let (transparent, its_pool) = case(TO_SHIELDED);
    let unsigned = Transaction { signature: Vec::new(), ..transparent.clone() };
    assert_eq!(refused(&unsigned, &its_pool).0, RefusalCode::Signature);

    let (mut shielded, pool) = case(SHIELDED_TO_TWO);
    shielded.signature = transparent.signature;
    let (code, why) = refused(&shielded, &pool);
    assert_eq!(code, RefusalCode::Signature);
    let words = "there should be no signatures signed by transparent address when transfer from shielded address";
    assert!(why.ends_with(words), "{why}");

    // The proofs are over the whole of `raw_data`.
    shielded.signature.clear();
    shielded.raw_data.as_mut().unwrap().timestamp += 1;
    let (code, why) = refused(&shielded, &pool);
    assert_eq!((code, why.as_str()), (RefusalCode::ContractValidate, "librustzcashSaplingCheckSpend error"));
}

/// The transaction in the JSON of TronWeb, with what is to stand for its signatures.
fn envelope(tx: &Transaction, signature: Option<Value>) -> Value {
    let raw = tx.raw_data.as_ref().unwrap().encode_to_vec();
    let mut out = json!({"raw_data_hex": hex::encode(&raw), "txID": hex::encode(tron_crypto::hash::sha256(&raw))});
    if let Some(signature) = signature {
        out["signature"] = signature;
    }
    out
}

fn state(pool: TxMempool) -> tron_rpc::RpcState {
    tron_rpc::RpcState::new(mem(), mem(), mem(), mem(), mem(), 1).with_mempool(Arc::new(pool))
}

/// What the node's HTTP answers to a transaction.
async fn posted(pool: TxMempool, body: Value) -> Value {
    use tonic::codegen::Service as _;
    let request = axum::http::Request::post("/wallet/broadcasttransaction")
        .header("content-type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let answer = tron_rpc::http_rest::router(state(pool)).call(request).await.unwrap();
    let bytes = axum::body::to_bytes(answer.into_body(), 16_384).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

const NOBODY: fn() -> [Option<Value>; 3] = || [None, Some(json!([])), Some(Value::Null)];

/// From a shielded address nobody signs outside the proofs: a transaction given as
/// an object is taken without signatures as it is in its bytes.
#[tokio::test]
async fn a_shielded_sender_needs_no_signature_in_an_object_either() {
    for signature in NOBODY() {
        let (tx, _) = case(SHIELDED_TO_TWO);
        let body = envelope(&tx, signature);
        let taken = json!({"result": true, "txid": body["txID"]});
        let mut visible = body.clone();
        visible["visible"] = json!(true);
        for whole in [body.clone(), visible, json!({"transaction": body})] {
            assert_eq!(posted(case(SHIELDED_TO_TWO).1, whole.clone()).await, taken, "{whole}");
        }
        let answer = tron_rpc::methods::broadcast_transaction_v2(&json!([body]), &state(case(SHIELDED_TO_TWO).1)).unwrap();
        assert_eq!((&answer["result"], &answer["code"]), (&json!(true), &json!("SUCCESS")), "{answer}");
    }
    use tron_grpc::proto::wallet_server::Wallet as _;
    let (tx, pool) = case(SHIELDED_TO_TWO);
    let service = tron_grpc::WalletService::new(state(pool));
    let answer = service.broadcast_transaction(tonic::Request::new(tx)).await.unwrap().into_inner();
    assert!(answer.result, "{answer:?}");
}

/// The pool judges the length of a signature, so an object and its bytes are answered
/// alike. java takes 65 to 68 and reads the first 65.
#[tokio::test]
async fn a_signature_of_any_length_is_judged_alike_in_an_object_and_in_bytes() {
    let mut wrong = Vec::new();
    for length in [0, 1, 64, 65, 66, 67, 68, 69] {
        let (mut tx, pool) = case(TO_SHIELDED);
        tx.signature[0].resize(length, 0);
        let mut object = envelope(&tx, Some(json!([hex::encode(&tx.signature[0])])));
        object["visible"] = json!(true);
        let bytes = json!({"transaction": format!("0x{}", hex::encode(tx.encode_to_vec())), "visible": true});
        let of_bytes = posted(pool, bytes).await;
        let of_object = posted(case(TO_SHIELDED).1, object.clone()).await;
        let as_java = if (65..=68).contains(&length) {
            of_object["result"] == true
        } else {
            let why = of_object["message"].as_str().unwrap_or("");
            of_object["code"] == "SIGERROR" && why.contains(&length.to_string())
        };
        if of_object != of_bytes || !as_java || of_object["txid"] != object["txID"] {
            wrong.push(format!("{length}: object {of_object}, bytes {of_bytes}"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// java's codes in java's order (`Wallet.broadcastTransaction`): the time first, then
/// the signatures, then the contract with its proofs.
#[tokio::test]
async fn an_object_is_refused_as_java_refuses_it() {
    let sigerror = |why: &str| ("SIGERROR", format!("Validate signature error: {why}"));
    let check = |tx: Transaction, signature: Option<Value>, text: &'static str, (code, why): (&'static str, String)| async move {
        let mut body = envelope(&tx, signature);
        body["visible"] = json!(true);
        let answer = posted(case(text).1, body.clone()).await;
        let refused = answer["code"] == code && answer["message"].as_str().unwrap().starts_with(&why);
        assert!(refused && answer.get("result").is_none(), "{code} {why}: {answer}");
        assert_eq!(answer["txid"], body["txID"]);
    };
    let (transparent, _) = case(TO_SHIELDED);
    let (shielded, _) = case(SHIELDED_TO_TWO);
    for signature in NOBODY() {
        check(transparent.clone(), signature.clone(), TO_SHIELDED, sigerror("transaction has no signatures")).await;

        let mut other = shielded.clone();
        other.raw_data.as_mut().unwrap().timestamp += 1;
        let why = "Contract validate error : librustzcashSaplingCheckSpend error".to_string();
        check(other, signature.clone(), SHIELDED_TO_TWO, ("CONTRACT_VALIDATE_ERROR", why)).await;

        for (tx, text) in [(&transparent, TO_SHIELDED), (&shielded, SHIELDED_TO_TWO)] {
            let mut late = tx.clone();
            late.raw_data.as_mut().unwrap().expiration = time_of_the_head(text);
            let why = "Transaction expired".to_string();
            check(late, signature.clone(), text, ("TRANSACTION_EXPIRATION_ERROR", why)).await;
        }
    }
    let signed = json!([hex::encode(&transparent.signature[0])]);
    let (code, _) = sigerror("");
    check(shielded.clone(), Some(signed.clone()), SHIELDED_TO_TWO, (code, "Validate signature error: ".into())).await;
    // The transparent one with its own signature is taken.
    let taken = posted(case(TO_SHIELDED).1, envelope(&transparent, Some(signed))).await;
    assert_eq!(taken["result"], true, "{taken}");
}
