# memnode

**A year in the life of your contract, in less than a second.**

memnode is a TRON chain in memory, for tests. Your compiled contracts really run in it: in
the node's own virtual machine, with Energy, Bandwidth, fees, staking, delegation, votes and
rewards, and with the parameters of mainnet or of Nile. There are no peers and there is no
waiting. The test says when a block is made and what time it has, so the two weeks until a
stake comes back are one line.

[`examples/year.rs`](examples/year.rs) is the proof. Twelve people put a million TRX each
into a [staking contract](examples/savings/Savings.sol). It votes, takes its reward every
day and stakes that too. Half a year later each of them leaves, waits as long as the network
demands and is paid.

| Parameters of | The whole year | Blocks | Transactions | Votes counted |
| --- | --- | --- | --- | --- |
| mainnet | **0.2 s** | 1,805 | 382 | 1,460 times |
| Nile | **0.9 s** | 17,865 | 382 | 17,520 times |

On one core of a Ryzen 9 9950X. A day of it is a few blocks: one for every count of the
votes and one for the transactions. The network pays for blocks, so what the savers earn
here is no forecast; what every call costs is exact.

- [Start](#start)
- [A first test](#a-first-test)
- [Making a chain](#making-a-chain)
- [Transactions](#transactions)
- [Blocks and time](#blocks-and-time)
- [Change of branch](#change-of-branch)
- [A service against it](#a-service-against-it)
- [What it is not](#what-it-is-not)

## Start

```sh
cd memnode
cargo run --release --example transfer    # a transfer, a contract and a call
cargo run --release --example year        # the year above; "year nile" for Nile's
cargo test --release
```

In a crate of your own, with the node's sources beside it:

```toml
[dev-dependencies]
memnode = { path = "../node/memnode" }

# The node has its own copies of these. Cargo takes such replacements only from the
# workspace that is being built, so they are repeated here.
[patch.crates-io]
revm-interpreter = { path = "../node/crates/revm-interpreter" }
revm-handler = { path = "../node/crates/revm-handler" }
revm-context-interface = { path = "../node/crates/revm-context-interface" }
revm-context = { path = "../node/crates/revm-context" }

[patch."https://github.com/tidesdb/tidesdb-rs"]
tidesdb = { path = "../node/vendor/tidesdb" }
```

What the build needs is the same [as for the node](../docs/running.md#build).

## A first test

```rust
use memnode::{input, token, Chain, Key, Network, Profile};

const TRX: i64 = 1_000_000;

let (alice, bob) = (Key::of(1), Key::of(2));
let mainnet = Profile { network: Some(Network::named("mainnet")), ..Default::default() };
// The time of the first block in milliseconds; who has TRX, and how much each.
let mut chain = Chain::with_profile(1_800_000_000_000, &[&alice], 100_000 * TRX, mainnet);

chain.transfer(&alice, &bob.address, 25 * TRX);
let done = chain.block();
assert!(done[0].success, "{}", done[0].outcome);
assert_eq!(done[0].fee, 1_100_000);                 // 1.1 TRX, for Bob's account is new
assert_eq!(chain.balance(&bob.address), 25 * TRX);

// A contract: what the compiler gave, and the arguments of its constructor.
let code = std::fs::read_to_string("examples/savings/Savings.bin").unwrap();
chain.create_witness(&alice, "https://example.org");
let savings = chain.deploy(&alice, &hex::decode(code.trim()).unwrap(), &[token(&alice.address)]);
assert!(chain.block().iter().all(|done| done.success));

chain.call(&alice, &savings, input("deposit()", &[]), 500 * TRX);
chain.call(&alice, &savings, input("shares(address)", &[token(&alice.address)]), 0);
let done = chain.block();
assert!(done[0].success, "{}", done[0].outcome);
println!("staked and voted: {} Energy, {} sun", done[0].energy, done[0].fee);
assert_eq!(done[1].returned[24..], (500 * TRX).to_be_bytes());
```

A contract compiled with TRON's own Solidity compiler can use everything TRON adds:
`freezebalancev2`, `vote`, `withdrawreward`, TRC-10 tokens and the rest.

## Making a chain

`Key::of(n)` is the test's key number `n`, with its `address`; `Key::from_secret` takes a
secret of yours. The accounts named when the chain is made hold the same balance each.

| `Profile` | |
| --- | --- |
| `network` | `Network::named("mainnet")` or `Network::named("nile")`: all parameters of that network, as its nodes answered in December 2026. `networks/capture.py` asks again |
| `new_resource_model` | Without a network: whether Tron Power is counted by the new model |
| `calendar` | A clock of yours in the place of the machine's: for what reads the present time, see [below](#a-service-against-it) |

Without a network, `Chain::new(time, &keys, balance)` makes a chain of its own for quick
tests: every upgrade is on, votes are counted every minute and a stake comes back after a
day.

A new chain has nobody else's stake in it, so a single TRX would get all its Energy. To have
Energy at the network's rate, let one account stake what the whole network has staked:

```rust
use memnode::{Chain, Key, Network, Profile};

const TRX: i64 = 1_000_000;

let (alice, others) = (Key::of(1), Key::of(200));
let network = Network::named("mainnet");
let stake = network.energy_weight * TRX;
let profile = Profile { network: Some(network), ..Default::default() };
let mut chain = Chain::with_profile(1_800_000_000_000, &[&alice, &others], 1_000 * TRX, profile);
chain.endow(&others.address, stake);                // before the first block
chain.freeze(&others, stake, 1);
chain.block();
```

## Transactions

Each of these signs a transaction and puts it into the next block. All but `deploy` give its
id.

| | |
| --- | --- |
| `transfer(by, to, sun)` | TRX |
| `deploy(by, code, arguments)` | A contract; gives its address |
| `deploy_paying(…, caller_percent, origin_energy_limit)` | The same, and how much of a call's Energy the caller pays |
| `call(by, contract, data, sun)` | A call. `input("method(types)", &[…])` makes the data |
| `freeze`, `unfreeze (by, sun, resource)` | Staking; `1` is Energy, `0` Bandwidth |
| `withdraw_unfrozen(by)` | What has finished waiting |
| `delegate`, `undelegate (by, to, sun, resource)` | Lending Energy or Bandwidth |
| `create_witness(by, url)`, `update_brokerage(by, percent)` | A representative and the share it keeps |
| `vote(by, &[(witness, votes)])`, `withdraw_reward(by)` | Votes and what they bring |
| `transaction(kind, name, value, by)` | Any other of TRON's contracts, by its protobuf message |

## Blocks and time

`block()` makes the next block and gives a `Done` for every transaction in it, in order:

| `Done` | |
| --- | --- |
| `success`, `outcome` | Whether it worked; how it ended |
| `energy`, `fee` | Energy it used; what it cost, in sun |
| `logs`, `returned` | Events; the data a call returned |
| `txid` | |

Before a block, set `chain.time_ms` to any later time. Each block moves it on by three
seconds.

```rust
use memnode::{Chain, Key, Network, Profile};

const TRX: i64 = 1_000_000;
const DAY: i64 = 86_400_000;

let alice = Key::of(1);
let mainnet = Profile { network: Some(Network::named("mainnet")), ..Default::default() };
let mut chain = Chain::with_profile(1_800_000_000_000, &[&alice], 1_000 * TRX, mainnet);
chain.freeze(&alice, 600 * TRX, 1);
chain.block();
chain.unfreeze(&alice, 600 * TRX, 1);
chain.block();
assert_eq!(chain.balance(&alice.address), 400 * TRX);

chain.time_ms += 14 * DAY;                          // two weeks later
chain.block();
chain.withdraw_unfrozen(&alice);
assert!(chain.block()[0].success);
assert_eq!(chain.balance(&alice.address), 1_000 * TRX);
```

- Votes are counted, and rewards settled, in the first block after the end of a period. To
  live through a week, make a block for every period in it.
- After a jump of more than a day make an empty block first: a transaction may not live
  longer than a day from the last block.
- `made_by(witness)` names who makes the blocks. From then on it and those with votes are
  paid for them, as on the network.
- `set_solid(n)` says which block is final.
- `witness = true`, set before `serve()`, makes the wallet that of a node with a witness:
  its reads and the blocks do not wait for each other.
- `block_now()` makes a block at the machine's present time.

`balance(address)` reads a balance. `chain.state` is all of the node's stores, `state_rows()`
every row of them, to compare two moments. `applied()` is the last block as the node gives it
to a [reader of blocks](../docs/firehose.md).

## Change of branch

On a live network a block sometimes loses against another at the same height, and
everything in it is undone. Programs that follow the chain are rarely tested for that. Here
it is one call:

```rust
use memnode::{Chain, Fate, Key};

const TRX: i64 = 1_000_000;

let (alice, bob) = (Key::of(1), Key::of(2));
let mut chain = Chain::new(1_800_000_000_000, &[&alice], 1_000 * TRX);
chain.block();
let paid = chain.transfer(&alice, &bob.address, 25 * TRX);
chain.block();
assert_eq!(chain.balance(&bob.address), 25 * TRX);

// Back to block 1, and another block 2 without the payment.
chain.reorg(1, 1, &[(paid, Fate::Forget)]);
assert_eq!(chain.number(), 2);
assert_eq!(chain.balance(&bob.address), 0);
```

`reorg(to, blocks, plan)` takes off every block above `to` and makes at least as many new
ones. Transactions that came in [over HTTP](#a-service-against-it) go back to the pool, as in
the node, and into the new blocks; the plan names those that should not: `Fate::Hold` keeps
one waiting until `release`, `Fate::Forget` loses it. The answer says what became of each.
The stream of blocks tells its readers of the change as the node does.

## A service against it

`serve()` opens the node's own interfaces on free ports of the machine, and a wallet, an
indexer or a backend works with them as with a real node:

```rust,no_run
use memnode::{Chain, Key};
use std::{sync::atomic::Ordering, time::Duration};

#[tokio::main]
async fn main() {
    let now = std::time::UNIX_EPOCH.elapsed().unwrap().as_millis() as i64;
    let mut chain = Chain::new(now, &[&Key::of(1)], 1_000_000_000_000);
    let served = chain.serve().await;
    println!("wallet http://{}, blocks http://{}", served.http, served.grpc);

    // The next transaction sent there is taken, but its sender gets no answer.
    served.stats.lose_broadcast_answers.store(1, Ordering::SeqCst);
    loop {
        chain.block_now();                          // with everything that was sent
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}
```

| `Served` | |
| --- | --- |
| `http` | The [wallet's interface](../docs/api.md), `/wallet/*` and `/walletsolidity/*`, and the [archive of state](../docs/state-archive.md). `/wallet/broadcasttransaction` puts a transaction into the node's own pool, with all its checks |
| `grpc` | The [stream of blocks](../docs/firehose.md) |
| `checks` | The same as `http`, for the test itself: nothing there is counted, delayed or lost |
| `stats` | What was asked, and the faults below |

| `stats` | A node that is far away or fails |
| --- | --- |
| `delay_ms` | Every answer comes so much later |
| `lose_broadcast_requests` | The next so many transactions never reach the node |
| `lose_broadcast_answers` | The next so many reach it, but the sender does not learn of it |
| `hold_broadcasts` | Sent transactions wait: `1` before the node takes them, `2` after |
| `calls_by_path()`, `exchanges_by_path()`, `take()`, `broadcasts_by_txid()` | How often the service asked for what |

`hold(txid)` keeps a transaction of the pool out of blocks, `release` lets it in, `forget`
drops it. `dropped()` says which ones the last block refused, and why.

The pool goes by the present time, as in the node: begin the chain at the present and make
blocks with `block_now()`. To move the time for a running service as well, give `Profile`
a `calendar`.

## What it is not

- A node. The chain is gone when the test ends, there are no peers, and its blocks carry no
  signature.
- A copy of the live chain: it begins empty, with the network's rules but not its contracts.
  To try a call on the present state of mainnet there is [simulation](../docs/simulation.md).
- JSON-RPC, the wallet over gRPC and account history are not served.

memnode is a Cargo workspace of its own, because it switches on a feature of the stores that
a node for mainnet must not have.
