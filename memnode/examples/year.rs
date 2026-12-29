//! A year in the life of a contract, with the parameters of mainnet or of Nile.
//!
//! Twelve people put a million TRX each into `savings/Savings.sol`. The contract
//! stakes it, votes, and once a day takes its reward and stakes that too. Half a
//! year later each of them leaves, waits as long as the network demands and is
//! paid.
//!
//!     cargo run --release --example year
//!     cargo run --release --example year nile
use memnode::{input, token, Chain, Key, Network, Profile};

const TRX: i64 = 1_000_000;
const DAY: i64 = 86_400_000;
const DEPOSIT: i64 = 1_000_000 * TRX;

fn main() {
    let name = std::env::args().nth(1).unwrap_or_else(|| "mainnet".into());
    let network = Network::named(&name);
    let parameter = |key: &str| {
        let row = network.parameters.iter().find(|row| row["key"] == key).expect("a parameter");
        row["value"].as_i64().unwrap_or(0)
    };
    // How often votes are counted, and how many days a stake waits for its way out.
    let (period, waiting) = (parameter("getMaintenanceTimeInterval"), parameter("getUnfreezeDelayDays"));

    let (representative, keeper) = (Key::of(100), Key::of(101));
    let savers: Vec<Key> = (1..=12).map(Key::of).collect();
    let everyone: Vec<&Key> = savers.iter().chain([&representative, &keeper]).collect();
    let (start, balance) = (1_800_000_000_000, 2 * DEPOSIT);
    let mut chain = Chain::with_profile(start, &everyone, balance, Profile { network: Some(network), ..Default::default() });
    let began = std::time::Instant::now();

    let code = hex::decode(include_str!("savings/Savings.bin").trim()).unwrap();
    chain.create_witness(&representative, "https://example.org");
    chain.made_by(&representative);
    let savings = chain.deploy(&keeper, &code, &[token(&representative.address)]);
    let mut done = chain.block();

    let (mut rewards, mut energy, mut fees, mut calls) = (0, 0, 0, 0);
    for day in 1..=365 {
        // Through every time the votes are counted, to the next midnight.
        while chain.time_ms + period < start + day * DAY {
            chain.time_ms += period;
            done.extend(chain.block());
        }
        chain.time_ms = start + day * DAY;

        for (saver, first) in savers.iter().zip((1..).step_by(15)) {
            if day == first {
                chain.call(saver, &savings, input("deposit()", &[]), DEPOSIT);
            } else if day == first + 180 {
                chain.call(saver, &savings, input("leave()", &[]), 0);
            } else if day == first + 180 + waiting + 1 {
                chain.call(&keeper, &savings, input("pay()", &[]), 0);
            }
        }
        done.extend(chain.block());

        // Every day, as long as somebody is in.
        if (2..=345).contains(&day) {
            chain.call(&keeper, &savings, input("compound()", &[]), 0);
            let called = chain.block().remove(0);
            let reward = called.logs.last().expect("a reward").data[24..].try_into().unwrap();
            rewards += i64::from_be_bytes(reward);
            energy += called.energy;
            fees += called.fee;
            calls += 1;
            done.push(called);
        }
    }

    let failed: Vec<_> = done.iter().filter(|done| !done.success).collect();
    assert!(failed.is_empty(), "{failed:?}");
    println!(
        "{name}: a year in {:.2} s, {} blocks, {} transactions, votes counted {} times",
        began.elapsed().as_secs_f64(),
        chain.number(),
        done.len(),
        365 * DAY / period,
    );
    println!("rewards of the votes, staked again: {} TRX", rewards / TRX);
    println!("one daily call: {} Energy, {:.2} TRX", energy / calls, fees as f64 / calls as f64 / TRX as f64);
    for saver in [&savers[0], &savers[11]] {
        println!("put in {} TRX, got {:.2} TRX more", DEPOSIT / TRX, (chain.balance(&saver.address) - balance) as f64 / TRX as f64);
    }
}
