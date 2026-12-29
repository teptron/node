//! What `broadcasttransaction` answers over HTTP: the code of
//! `Return.response_code` the refusal was made with, typed where it was made;
//! a transaction whole in its form goes to the pool, signed or not; a body that
//! is no transaction is an error of the request.
use std::sync::{Arc, Mutex};

use prost::Message as _;
use serde_json::{json, Value};
use tron_chainbase::{KvBackend, MemBackend};
use tron_proto::transaction::Raw;
use tron_rpc::mempool::{Mempool, RefusalCode, SubmitOutcome};
use tron_rpc::{methods, RpcState};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}
/// A pool that answers with what it is told to, and keeps what it was sent.
struct Told {
    answer: SubmitOutcome,
    sent: Mutex<Vec<Vec<u8>>>,
}
impl Mempool for Told {
    fn submit_tron(&self, raw: &[u8]) -> SubmitOutcome {
        self.sent.lock().unwrap().push(raw.to_vec());
        self.answer.clone()
    }
}
fn state(answer: SubmitOutcome) -> (RpcState, Arc<Told>) {
    let pool = Arc::new(Told { answer, sent: Mutex::new(Vec::new()) });
    (RpcState::new(mem(), mem(), mem(), mem(), mem(), 11_111).with_mempool(pool.clone()), pool)
}
fn raw_hex() -> (String, String) {
    let raw = Raw { expiration: 1_900_000_000_000, timestamp: 1_800_000_000_000, ..Default::default() }.encode_to_vec();
    (hex::encode(&raw), hex::encode(tron_crypto::hash::sha256(&raw)))
}
fn broadcast(state: &RpcState, transaction: Value) -> Result<Value, methods::RpcError> {
    methods::broadcast_transaction_v2(&Value::Array(vec![transaction]), state)
}

#[test]
fn a_refusal_is_answered_with_its_code_and_its_reason() {
    let (raw, id) = raw_hex();
    let signed = json!({"txID":id,"raw_data_hex":raw,"signature":[hex::encode([7u8; 65])]});
    for code in [
        RefusalCode::Duplicate,
        RefusalCode::Signature,
        RefusalCode::Tapos,
        RefusalCode::Expiration,
        RefusalCode::TooBig,
        RefusalCode::Busy,
        RefusalCode::ContractValidate,
        RefusalCode::Resources,
        RefusalCode::Other,
    ] {
        let (state, _) = state(SubmitOutcome::Rejected { code, reason: format!("why {code:?}") });
        let answer = broadcast(&state, signed.clone()).unwrap();
        assert_eq!(
            answer,
            json!({"result":false,"code":code.java_name(),"message":format!("why {code:?}")}),
            "{code:?}"
        );
    }
    let (state, _) = state(SubmitOutcome::Accepted([9u8; 32]));
    let answer = broadcast(&state, signed).unwrap();
    assert_eq!((&answer["result"], &answer["code"]), (&json!(true), &json!("SUCCESS")), "{answer}");
    assert_eq!(RefusalCode::Duplicate.java_name(), "DUP_TRANSACTION_ERROR");
    assert_eq!(RefusalCode::Signature.java_name(), "SIGERROR");
}

/// Whether a transaction may come without signatures the pool says: a transfer from
/// a shielded address does. It is given the transaction as it is.
#[test]
fn a_whole_transaction_signed_by_no_one_is_the_pools_to_judge() {
    let (raw, id) = raw_hex();
    let wire = tron_proto::Transaction {
        raw_data: Some(Raw::decode(hex::decode(&raw).unwrap().as_slice()).unwrap()),
        ..Default::default()
    }
    .encode_to_vec();
    for unsigned in [
        json!({"txID":id,"raw_data_hex":raw,"signature":[]}),
        json!({"txID":id,"raw_data_hex":raw}),
        json!({"raw_data_hex":raw,"signature":null}),
    ] {
        let why = "transaction has no signatures";
        for (outcome, told) in [
            (SubmitOutcome::Accepted([9u8; 32]), (json!(true), json!("SUCCESS"))),
            (
                SubmitOutcome::Rejected { code: RefusalCode::Signature, reason: why.into() },
                (json!(false), json!("SIGERROR")),
            ),
        ] {
            let (state, pool) = state(outcome);
            let answer = broadcast(&state, unsigned.clone()).unwrap();
            assert_eq!((answer["result"].clone(), answer["code"].clone()), told, "{unsigned}: {answer}");
            assert_eq!(*pool.sent.lock().unwrap(), vec![wire.clone()], "{unsigned}");
        }
    }
}

/// Signatures of Nile's post-quantum schemes are part of the object as the others
/// are, in the names java prints them by.
#[test]
fn post_quantum_signatures_of_an_object_reach_the_pool() {
    let (raw, _) = raw_hex();
    let raw_data = Raw::decode(hex::decode(&raw).unwrap().as_slice()).unwrap();
    let pq = |scheme, byte: u8| tron_proto::PqAuthSig { scheme, public_key: vec![byte; 4], signature: vec![byte; 5] };
    let of = |scheme: Value, byte: u8| {
        json!({"scheme":scheme,"public_key":hex::encode([byte; 4]),"signature":hex::encode([byte; 5])})
    };
    let both = json!([of(json!("FN_DSA_512"), 0xaa), of(json!(2), 0xbb)]);
    for (signature, signatures) in [(json!(null), vec![]), (json!([hex::encode([7u8; 65])]), vec![vec![7u8; 65]])] {
        let (state, pool) = state(SubmitOutcome::Accepted([9u8; 32]));
        broadcast(&state, json!({"raw_data_hex":raw,"signature":signature,"pq_auth_sig":both})).unwrap();
        let expected = tron_proto::Transaction {
            raw_data: Some(raw_data.clone()),
            signature: signatures,
            pq_auth_sig: vec![pq(1, 0xaa), pq(2, 0xbb)],
            ..Default::default()
        };
        assert_eq!(*pool.sent.lock().unwrap(), vec![expected.encode_to_vec()]);
    }
    for wrong in [json!("not a list"), json!([{"scheme":"NO_SUCH"}]), json!([{"signature":"zz"}])] {
        let (state, pool) = state(SubmitOutcome::Accepted([9u8; 32]));
        assert!(broadcast(&state, json!({"raw_data_hex":raw,"pq_auth_sig":wrong})).is_err(), "{wrong}");
        assert!(pool.sent.lock().unwrap().is_empty(), "{wrong}");
    }
}

/// A body that is no transaction is an error of the request, signed or not,
/// read whole before its signature is looked at (review of c3df26a, R1): an
/// empty raw (it decodes as a default one), a `txID` that is no string or
/// names another hash, bad hex, no raw, signatures that are no list.
#[test]
fn a_body_that_is_no_transaction_stays_an_error_of_the_request() {
    let (raw, _) = raw_hex();
    let signature = json!([hex::encode([7u8; 65])]);
    let mut bodies = vec![
        json!({"raw_data_hex":"zz","signature":[]}),
        json!({"raw_data_hex":""}),
        json!({"raw_data_hex":"0x","signature":[]}),
        json!({"raw_data_hex":"","signature":signature}),
        json!({"signature":[]}),
        json!({"raw_data_hex":raw,"signature":"not a list"}),
        json!("not a transaction"),
    ];
    for id in [json!("00"), json!(123), json!(false), json!(null), json!(["00"])] {
        bodies.push(json!({"raw_data_hex":raw,"txID":id}));
        bodies.push(json!({"raw_data_hex":raw,"txID":id,"signature":[]}));
        bodies.push(json!({"raw_data_hex":raw,"txID":id,"signature":signature}));
    }
    for body in bodies {
        let (state, pool) = state(SubmitOutcome::Accepted([9u8; 32]));
        assert!(broadcast(&state, body.clone()).is_err(), "{body}");
        assert!(pool.sent.lock().unwrap().is_empty(), "{body}: sent to the pool");
    }
}

/// And a whole transaction, with its `txID` or without one, is read as one and
/// goes to the pool.
#[test]
fn a_whole_transaction_is_read_alike_with_its_id_or_without() {
    let (raw, id) = raw_hex();
    let signature = json!([hex::encode([7u8; 65])]);
    for body in [json!({"raw_data_hex":raw,"signature":signature}), json!({"txID":id,"raw_data_hex":raw,"signature":signature})] {
        let (state, pool) = state(SubmitOutcome::Accepted([9u8; 32]));
        assert_eq!(broadcast(&state, body.clone()).unwrap()["result"], true, "{body}");
        assert_eq!(pool.sent.lock().unwrap().len(), 1, "{body}");
    }
}

/// The codes' names and numbers are those java's own `Return.response_code`
/// pairs, as the proto generates them.
#[test]
fn each_code_is_named_and_numbered_as_the_proto_pairs_them() {
    use tron_proto::protocol::r#return::ResponseCode;
    for code in [
        RefusalCode::Signature,
        RefusalCode::Duplicate,
        RefusalCode::Tapos,
        RefusalCode::Expiration,
        RefusalCode::TooBig,
        RefusalCode::Busy,
        RefusalCode::ContractValidate,
        RefusalCode::Resources,
        RefusalCode::Other,
    ] {
        let generated = ResponseCode::from_str_name(code.java_name()).unwrap_or_else(|| panic!("{code:?}"));
        assert_eq!(generated as i32, code.java_number(), "{code:?}");
    }
}

async fn post(state: &RpcState, path: &str, body: Value) -> Value {
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;
    let request = axum::http::Request::post(path)
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let response = tron_rpc::http_rest::router(state.clone()).oneshot(request).await.unwrap();
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

/// TronWeb takes any `code` for a failure: on success there is none.
#[tokio::test]
async fn over_http_a_transaction_taken_in_is_answered_as_java_does() {
    let (raw, id) = raw_hex();
    let signed = json!({"txID":id,"raw_data_hex":raw,"signature":[hex::encode([7u8; 65])]});
    let (state, _) = state(SubmitOutcome::Accepted(hex::decode(&id).unwrap().try_into().unwrap()));
    let answer = post(&state, "/wallet/broadcasttransaction", signed).await;
    assert_eq!(answer, json!({"result":true,"txid":id}));
}

#[tokio::test]
async fn over_http_a_refusal_has_javas_text_in_hexadecimal_unless_visible() {
    let (raw, id) = raw_hex();
    let signed = json!({"txID":id,"raw_data_hex":raw,"signature":[hex::encode([7u8; 65])]});
    for (code, text) in [
        (RefusalCode::Duplicate, "Transaction already exists."),
        (RefusalCode::Signature, "Validate signature error: why"),
        (RefusalCode::Tapos, "Tapos check error."),
        (RefusalCode::Expiration, "Transaction expired"),
        (RefusalCode::TooBig, "why"),
        (RefusalCode::Busy, "Server busy."),
        (RefusalCode::ContractValidate, "Contract validate error : why"),
        (RefusalCode::Resources, "Account resource insufficient error."),
        (RefusalCode::Other, "Error: why"),
    ] {
        let (state, _) = state(SubmitOutcome::Rejected { code, reason: "why".into() });
        let mut body = signed.clone();
        let answer = post(&state, "/wallet/broadcasttransaction", body.clone()).await;
        assert_eq!(answer, json!({"code":code.java_name(),"message":hex::encode(text),"txid":id}));
        body["visible"] = json!(true);
        let answer = post(&state, "/wallet/broadcasttransaction", body).await;
        assert_eq!(answer, json!({"code":code.java_name(),"message":text,"txid":id}));
    }
}

/// `broadcasthex` takes the bytes with `0x` or without and always tells the code.
#[tokio::test]
async fn over_http_broadcasthex_answers_as_java_does() {
    let (raw, id) = raw_hex();
    let raw = hex::decode(raw).unwrap();
    let wire = tron_proto::Transaction {
        raw_data: Some(Raw::decode(raw.as_slice()).unwrap()),
        signature: vec![vec![7u8; 65]],
        ..Default::default()
    }
    .encode_to_vec();
    let printed = json!({
        "raw_data": {"expiration": 1_900_000_000_000_i64, "timestamp": 1_800_000_000_000_i64},
        "signature": [hex::encode([7u8; 65])],
    });
    for hex in [hex::encode(&wire), format!("0x{}", hex::encode(&wire))] {
        let (state, pool) = state(SubmitOutcome::Accepted([9u8; 32]));
        let mut answer = post(&state, "/wallet/broadcasthex", json!({"transaction":hex})).await;
        let transaction = answer.as_object_mut().unwrap().remove("transaction").unwrap();
        assert_eq!(serde_json::from_str::<Value>(transaction.as_str().unwrap()).unwrap(), printed);
        assert_eq!(answer, json!({"result":true,"code":"SUCCESS","message":"","txid":id}));
        assert_eq!(*pool.sent.lock().unwrap(), vec![wire.clone()]);
    }
    let (state, _) = state(SubmitOutcome::Rejected { code: RefusalCode::Tapos, reason: "why".into() });
    let answer = post(&state, "/wallet/broadcasthex", json!({"transaction":hex::encode(&wire)})).await;
    assert_eq!(
        (&answer["result"], &answer["code"], &answer["message"]),
        (&json!(false), &json!("TAPOS_ERROR"), &json!("Tapos check error."))
    );
}

/// `{"transaction": "0x…"}`, the whole transaction as bytes: `txid` is that of
/// what the pool took, or of what it was given and refused, in whatever order
/// the fields came. It names what the sender may look for, so there is none
/// where the bytes have no signed part.
#[tokio::test]
async fn over_http_bytes_are_answered_with_the_id_of_what_the_pool_was_given() {
    let (raw, id) = raw_hex();
    let raw = hex::decode(raw).unwrap();
    let field = |tag: u8, bytes: &[u8]| [&[tag, bytes.len() as u8][..], bytes].concat();
    // Each of the two fields of `raw_data` is a tag and six bytes of time.
    let turned = [&raw[7..], &raw[..7]].concat();
    assert_eq!(Raw::decode(turned.as_slice()).unwrap(), Raw::decode(raw.as_slice()).unwrap());
    let signature = field(0x12, &[7u8; 65]);
    for (order, wire) in [
        ("java's", [field(0x0a, &raw), signature.clone()].concat()),
        ("the signature first", [signature.clone(), field(0x0a, &raw)].concat()),
        ("the signed part turned round", [field(0x0a, &turned), signature.clone()].concat()),
    ] {
        let body = json!({"transaction": format!("0x{}", hex::encode(&wire))});
        let (taking, pool) = state(SubmitOutcome::Accepted([9u8; 32]));
        let answer = post(&taking, "/wallet/broadcasttransaction", body.clone()).await;
        assert_eq!(answer, json!({"result":true,"txid":hex::encode([9u8; 32])}), "{order}: the pool's own word");
        assert_eq!(*pool.sent.lock().unwrap(), vec![wire.clone()], "{order}");

        let (refusing, pool) = state(SubmitOutcome::Rejected { code: RefusalCode::Duplicate, reason: "why".into() });
        let answer = post(&refusing, "/wallet/broadcasttransaction", body).await;
        let told = json!({"code":"DUP_TRANSACTION_ERROR","message":hex::encode("Transaction already exists."),"txid":id});
        assert_eq!(answer, told, "{order}");
        assert_eq!(*pool.sent.lock().unwrap(), vec![wire], "{order}");
    }
    for (what, wire) in [("nothing", vec![]), ("a signature alone", signature.clone()), ("an empty signed part", field(0x0a, &[])), ("no message", vec![0x0a, 9])] {
        let (state, _) = state(SubmitOutcome::Rejected { code: RefusalCode::Other, reason: "why".into() });
        let answer = post(&state, "/wallet/broadcasttransaction", json!({"transaction": format!("0x{}", hex::encode(&wire))})).await;
        assert_eq!(answer, json!({"code":"OTHER_ERROR","message":hex::encode("Error: why")}), "{what}");
    }
}

/// Refused by the pool or without one: a whole transaction has its id, a body
/// that is none has not.
#[tokio::test]
async fn over_http_a_refusal_names_only_a_transaction() {
    let (raw, id) = raw_hex();
    let (with_pool, _) = state(SubmitOutcome::Rejected { code: RefusalCode::Signature, reason: "why".into() });
    let unsigned = json!({"transaction":{"raw_data_hex":raw}});
    let answer = post(&with_pool, "/wallet/broadcasttransaction", unsigned.clone()).await;
    assert_eq!((&answer["code"], &answer["txid"]), (&json!("SIGERROR"), &json!(id)), "{answer}");
    let without = RpcState::new(mem(), mem(), mem(), mem(), mem(), 11_111);
    let answer = post(&without, "/wallet/broadcasttransaction", unsigned).await;
    assert_eq!((&answer["code"], &answer["txid"]), (&json!("OTHER_ERROR"), &json!(id)), "{answer}");
    for body in [json!({}), json!({"raw_data_hex":""}), json!({"raw_data_hex":"zz"}), json!({"transaction":"0x"})] {
        let answer = post(&without, "/wallet/broadcasttransaction", body.clone()).await;
        assert_eq!((&answer["code"], answer.get("txid")), (&json!("OTHER_ERROR"), None), "{body}: {answer}");
    }
}
