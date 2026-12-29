//! `/walletsolidity` tells the state after the last final block.
use crate::common::{hex41, wallet};
use crate::networks::{networks, on};
use memnode::{Chain, Fate, Key};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;

const TRX: i64 = 1_000_000;

/// A payment is there for `/wallet` with its block and for `/walletsolidity`
/// when that block is final, also after a change of branch before it.
#[tokio::test]
async fn a_payment_is_confirmed_when_its_block_is_final() {
    for network in networks() {
        let (mut chain, alice, bob) = on(&network);
        chain.solid = 1;
        let http = chain.serve().await;
        let ask = json!({"address": hex41(&bob.address)});
        let start = chain.balance(&bob.address);
        let balances = || async {
            let mut told = Vec::new();
            for door in ["wallet", "walletsolidity"] {
                let account = wallet(http.http, &format!("/{door}/getaccount"), ask.clone()).await;
                told.push(account["balance"].as_i64().unwrap_or_else(|| panic!("{door}: {account}")) - start);
            }
            (told[0], told[1])
        };
        let payment = chain.transfer(&alice, &bob.address, 5 * TRX);
        assert!(chain.block()[0].success);
        assert_eq!(balances().await, (5 * TRX, 0), "{}", network.name);
        // Its block goes and another takes the number, without the payment.
        chain.reorg(1, 1, &[(payment, Fate::Forget)]);
        assert_eq!(balances().await, (0, 0), "{}", network.name);
        chain.transfer(&alice, &bob.address, 7 * TRX);
        assert!(chain.block()[0].success);
        let paid = chain.number();
        // As far behind the head as the final block of a network is.
        while chain.solid < paid {
            chain.solid = (chain.number() - 18).max(1);
            chain.block();
            let confirmed = if chain.solid < paid { 0 } else { 7 * TRX };
            assert_eq!(balances().await, (7 * TRX, confirmed), "{}: {} final", network.name, chain.solid);
        }
        assert_eq!(chain.number(), paid + 19);
    }
}

/// Thousands of confirmed calls while blocks are made, without the gate that
/// makes a reader wait for a block and a block for a reader: each answer is of
/// one block. Where blocks came too fast the node says so, which is right too
/// but must stay rare.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_makes_blocks_answers_from_one_state() {
    let alice = Key::of(3);
    let mut chain = Chain::new(1_800_000_000_000, &[&alice], 1_000_000 * TRX);
    chain.witness = true;
    chain.freeze(&alice, 100_000 * TRX, 1);
    // With data it keeps the number of its block; without, it answers the
    // number of the block it is asked at and the one it keeps.
    let made = hex::decode("601a600c600039601a6000f33615600a5743600055005b4360005260005460205260406000f3").unwrap();
    let contract = chain.deploy(&alice, &made, &[]);
    assert!(chain.block().iter().all(|done| done.success));
    let next = |chain: &mut Chain| {
        chain.call(&alice, &contract, vec![1], 0);
        chain.solid = (chain.number() - 3).max(0);
        let done = chain.block();
        assert!(done[0].success, "{}", done[0].outcome);
    };
    (0..6).for_each(|_| next(&mut chain));
    let served = chain.serve().await;
    let (answered, disturbed) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let stop = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..3)
        .map(|_| {
            let (http, answered, disturbed, stop) = (served.checks, answered.clone(), disturbed.clone(), stop.clone());
            let ask = json!({"owner_address": hex41(&alice.address), "contract_address": hex41(&contract), "data": ""});
            tokio::spawn(async move {
                while !stop.load(SeqCst) {
                    let answer: Value = wallet(http, "/walletsolidity/triggerconstantcontract", ask.clone()).await;
                    if answer["Error"] == "solidified state unavailable: the state kept changing while it was read" {
                        disturbed.fetch_add(1, SeqCst);
                        continue;
                    }
                    let Some(told) = answer["constant_result"][0].as_str() else {
                        panic!("{answer}");
                    };
                    let number = |at: usize| i64::from_str_radix(&told[at + 48..at + 64], 16).unwrap();
                    assert_eq!(number(0), number(64), "the number of the block and what it wrote");
                    assert!(number(0) > 0);
                    answered.fetch_add(1, SeqCst);
                }
            })
        })
        .collect();
    let mut blocks = 0;
    while blocks < 100 || answered.load(SeqCst) + disturbed.load(SeqCst) < 3_000 {
        assert!(readers.iter().all(|reader| !reader.is_finished()), "a reader broke off");
        next(&mut chain);
        blocks += 1;
        tokio::task::yield_now().await;
    }
    stop.store(true, SeqCst);
    for reader in readers {
        reader.await.unwrap();
    }
    let (answered, disturbed) = (answered.load(SeqCst), disturbed.load(SeqCst));
    eprintln!("{answered} answers during {blocks} blocks, {disturbed} times none");
    assert!(disturbed * 10 <= answered, "{disturbed} times no answer, {answered} answers");
}
