//! One transaction, one payment, for as long as its signature is good: a day.
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use memnode::{Chain, Key, Profile};
use prost::Message;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const START: i64 = 1_750_000_000_000;
const HOUR: i64 = 3_600_000;
const FUNDS: i64 = 1_000_000_000;

async fn broadcast(at: std::net::SocketAddr, tx: &tron_proto::Transaction) -> Value {
    let body = json!({
        "txID": hex::encode(tron_types::tx_id(tx).unwrap()),
        "raw_data_hex": hex::encode(tx.raw_data.as_ref().unwrap().encode_to_vec()),
        "signature": tx.signature.iter().map(hex::encode).collect::<Vec<_>>(),
    })
    .to_string();
    let request = format!(
        "POST /wallet/broadcasttransaction HTTP/1.1\r\nHost: node\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let mut stream = tokio::net::TcpStream::connect(at).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.unwrap();
    let answer = String::from_utf8(answer).unwrap();
    serde_json::from_str(answer.split_once("\r\n\r\n").unwrap().1).unwrap()
}

/// The pool keeps the ids of included transactions for an hour, their signatures are
/// good for a day.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_signed_bytes_pay_once_as_long_as_they_live() {
    let mut wrong = Vec::new();
    for (when, later) in [("at once", 0), ("two hours later", 2 * HOUR), ("in the last minute", 24 * HOUR - 60_000)] {
        let (alice, bob) = (Key::of(3), Key::of(4));
        let now = Arc::new(AtomicI64::new(START));
        let of_chain = now.clone();
        let calendar: tron_mempool::ClockFn = Arc::new(move || of_chain.load(Ordering::SeqCst));
        let profile = Profile { calendar: Some(calendar), ..Default::default() };
        let mut chain = Chain::with_profile(START, &[&alice, &bob], FUNDS, profile);
        chain.block();
        let mut tx = chain.signed_transfer(&alice, &bob.address, 1_000);
        tx.raw_data.as_mut().unwrap().expiration = chain.head_time_ms() + 24 * HOUR;
        tx.signature.clear();
        tron_types::sign_transaction(&mut tx, &alice.secret).unwrap();

        let served = chain.serve().await;
        let first = broadcast(served.http, &tx).await;
        assert_eq!(first["result"], json!(true), "{first}");
        chain.block();
        assert_eq!(chain.balance(&bob.address), FUNDS + 1_000);
        let paid = chain.balance(&alice.address);

        now.fetch_add(later, Ordering::SeqCst);
        chain.time_ms += later;
        chain.block();
        let again = broadcast(served.http, &tx).await;
        chain.block();
        let balances = (chain.balance(&alice.address) - paid, chain.balance(&bob.address) - FUNDS);
        if again["code"] != "DUP_TRANSACTION_ERROR" || balances != (0, 1_000) {
            wrong.push(format!("{when}: {again}; since the first block ALICE {:+}, BOB has {:+}", balances.0, balances.1));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
