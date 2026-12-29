# Teptron Node

A full node for the TRON network, written in Rust. It follows the same chain by
the same rules as [java-tron](https://github.com/tronprotocol/java-tron), speaks
the same network protocol and has the same interfaces over HTTP, gRPC and
JSON-RPC, so clients made for java-tron, like TronWeb and TronLink, work with it.
[What differs](docs/api.md#differences-from-java-tron) is listed method by method.

It does this on half the machine, and it keeps only as many blocks as you want.
Inside it has what otherwise takes a row of services around a node: the history of
accounts, a reliable stream of blocks, the state of the past, simulation of calls.
And it brings a [chain for tests](#memnode-a-year-in-a-second) in which a year
passes in a second. It runs on mainnet, on the Nile test network and on private
networks of your own.

## Main differences from java-tron

| | java-tron | Teptron Node |
| --- | --- | --- |
| Hardware for mainnet | [8 cores and 32 GB of memory for stable work](https://github.com/tronprotocol/java-tron#hardware-requirements-for-mainnet) | [4 cores and 16 GB](#what-it-needs) |
| The program | Java | One native program. Threads and memory are fixed numbers in the config and do not grow with the machine |
| Catching up | Transactions of a block one after another | Independent transactions of a block at the same time, with the same result byte for byte |
| Old blocks | Kept for ever; a separate tool cuts them off while the node is stopped | On request only the last N blocks are kept, and older ones are deleted while the node runs |
| Following the chain | Event plugins (Kafka, MongoDB) or ZeroMQ | Kafka, and a [stream of blocks](docs/firehose.md) over gRPC: every block applied or taken back, with logs, internal transactions and TRX balance changes. The reader names the block to go on from |
| History of an account | A separate service is needed | [Built in](docs/api.md#account-history), in TronGrid's `/v1` format |
| State in the past | TRX balances, if switched on | [Accounts, resources, storage and contract calls](docs/state-archive.md) at any block of a chosen window |
| Trying a call out | Constant calls and an Energy estimate | Also traces, chains of calls and [forks in memory](docs/simulation.md) with changed state |
| Several nodes of one owner | Each on its own | A node that has fallen behind [takes ready results from its neighbour](docs/cluster.md) |
| A node that cannot be reached | Its reader cannot use it | [The node itself connects to its reader](docs/uplink.md) |
| Pending transactions | Lost at a restart | Kept on disk and announced again |
| Proof of state | None | An optional [hash of the whole state](docs/state-root.md) with proofs that can be checked without the node |
| Tests of contracts | A private network, a block every three seconds | [memnode](#memnode-a-year-in-a-second): the node's own execution in memory, with mainnet's or Nile's parameters. A year in a second |

## What it needs

| Network | Cores | Memory | The node itself takes |
| --- | --- | --- | --- |
| Mainnet | 4 | 16 GB | 3 to 5 GB |
| Nile | 2 | 8 GB | 1.6 GB |

These are no estimates: our own nodes run stably under these limits. The mainnet node
stayed at the head of the chain for weeks with the stream of blocks and an archive of
state switched on. The rest of the memory is the system's file cache. The disk has to be a
fast SSD; [how it was observed](docs/running.md#hardware).

## A database that does not grow with every block

A java-tron node keeps every block it has received, and they can be cut off only with a
separate tool while the node is stopped. This node can keep the last blocks alone,
100,000 of them by default, about three and a half days. Older ones, with their
transactions and results, it deletes by itself while it runs. What still grows is the
state of the chain: accounts, contracts and their storage.

What it never reads it does not even take from a snapshot. Of Nile's official "Lite"
snapshot, 63 GB in December 2026, this node takes 13. Most of the rest are the witnesses'
signatures under every block, which java-tron keeps for ever on that network.

How to switch it on, and what other nodes and readers get then, is in
[Only recent blocks](docs/block-history.md).

## memnode: a year in a second

Contracts and the services around them need a chain to be tested on. A private network
is slow for that: a block comes every three seconds, votes count only after hours, and a
stake comes back after two weeks. [memnode](memnode/README.md) runs the node's own
executor and virtual machine in memory, and the test says what time it is.

A [whole year of a staking contract](memnode/examples/year.rs) takes **0.2 seconds** in it:
twelve savers and their deposits, 1,460 counts of the votes, the reward taken and staked
again every day, and the way out with its fourteen days of waiting. This is no model of the
network. Energy, Bandwidth, fees, staking, votes and rewards are computed by the same code
that runs the node, with the parameters of mainnet or of Nile.

The test decides which block is final and can take blocks back. The same chain answers over
the node's HTTP interface and its stream of blocks, so a whole service can be tested against
it, and against a node that loses its answers. The
[full documentation](memnode/README.md) has examples.

## What is the same

- The rules of execution and consensus, and their results. A block whose results
  differ from what the chain says is noticed at once.
- The database. The state of the chain lies in the same stores, under the same keys
  and with the same values as in java-tron on RocksDB, so its official RocksDB snapshots
  are used as they are. What java-tron writes only for itself is
  [left out](docs/storage.md#the-same-database-as-java-trons). In December 2026 the
  state of a node that had followed Nile was compared with the official snapshot of
  block 73,745,377, row by row, and it was the same;
  [how, and what such a comparison leaves aside](docs/development.md#comparing-with-an-official-snapshot).
- The methods of HTTP, gRPC and JSON-RPC, but for the
  [differences](docs/api.md#differences-from-java-tron): some are missing, some give
  the same answer in another form.

## What to keep in mind

- Producing blocks works and is used on private networks. No block of it has been made on
  mainnet or Nile yet.
- TRON's own market of TRC-10 orders is not supported. It is switched off on mainnet
  and on Nile.
- The config is a TOML file, not java-tron's `config.conf`, and the default ports
  are java-tron's plus one.

## Start

```sh
cargo build --release
./try.sh
```

`try.sh` shows mainnet live in the terminal, some seconds after it is started: the blocks as
they come, what is in them and who made them. It needs no snapshot and leaves nothing behind.

A node that keeps the state of the chain starts from a snapshot. The official ones for
RocksDB are taken as they are:

```sh
./snapshot.sh mainnet ./data &&
./target/release/tron-node start --data-dir ./data
```

`snapshot.sh` fetches the newest one, 64 GB for mainnet, checks it and imports it; after a
download that broke off the same command goes on with it. Without a config the node follows
mainnet. For Nile it is `./snapshot.sh nile ./data` and `chain = "nile"` in a `config.toml`
in the same directory. When the node has caught up:

```sh
curl -s -X POST http://127.0.0.1:8091/wallet/getnowblock
```

[Running a node](docs/running.md) says what the build needs, where the snapshots of both
networks are and what to watch.

## Documentation

| | |
| --- | --- |
| [Running a node](docs/running.md) | Build, snapshots, start and stop, monitoring, what to do when something is wrong |
| [Configuration](docs/configuration.md) | The sections of the config and moving from java-tron |
| [API](docs/api.md) | HTTP, gRPC, JSON-RPC, account history; differences from java-tron |
| [Stream of blocks](docs/firehose.md) | Following the chain from a program |
| [Only recent blocks](docs/block-history.md) | A node that does not grow with the number of blocks |
| [State in the past](docs/state-archive.md) | Reading accounts and calling contracts at an earlier block |
| [Hash of the state](docs/state-root.md) | A root over the whole state, and proofs |
| [Simulation](docs/simulation.md) | Forks in memory, chains of calls, traces |
| [Cluster](docs/cluster.md) | Nodes of one owner helping each other |
| [Uplink](docs/uplink.md) | A node behind NAT or a firewall |
| [Private network](docs/private-network.md) | A network of your own with mainnet's parameters |
| [Storage](docs/storage.md) | What lies where on disk; RocksDB and TidesDB |
| [How it is built](docs/architecture.md) | Crates and the way of a block |
| [Development](docs/development.md) | Tests, comparing with java-tron, rules for changes |

## License

[LGPL-3.0-or-later](LICENSE), as java-tron. The crates `uplink`, `pinned-tls`,
`critical-notify` and the changed copies of `revm-*` are MIT; `vendor/tidesdb` is
MPL-2.0.

This project began as [tron-goblin-node](https://github.com/Gingerbreadfork/tron-goblin-node)
1.4.0 and has been changed since October 2026.
