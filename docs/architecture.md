# How it is built

- [The way of a block](#the-way-of-a-block)
- [Several transactions at the same time](#several-transactions-at-the-same-time)
- [A change of branch](#a-change-of-branch)
- [After a power cut](#after-a-power-cut)
- [The crates](#the-crates)

## The way of a block

```text
 other nodes ──▶ sync ──▶ checks ──▶ execution ──▶ database
                                          │
                                          ├──▶ stream of blocks ──▶ your programs
                                          ├──▶ archive
                                          └──▶ neighbours of a cluster
 clients ──▶ HTTP, gRPC, JSON-RPC ──▶ database, pending transactions
```

1. **It is fetched.** While the node is behind, several other nodes send it blocks at the
   same time, each another part. They are applied in order, by one at a time.
2. **It is checked** before anything is executed: the parent, the Merkle root of the
   transactions over the very bytes received, the producer's signature, whether it was the
   producer's turn, and the block each transaction refers to.
3. **It is executed** in memory, over the state of the block before it. A transaction that
   fails leaves nothing behind but its fee.
4. **It is compared.** The result of every transaction has to be the one written in the
   block, see [A block with other results](running.md#a-block-with-other-results).
5. **It is written**, all stores together. While catching up the next block is already
   being executed meanwhile.
6. **It is told.** The stream, the archive and the neighbours of a cluster get exactly the
   changes the block made. Account history and the hash of the state are worked out from the
   database in the background and do not hold up the next block.

TRON's block headers carry no hash of the state. That is why step 4 is there, and why the
state itself has to be compared by other means: with a
[java-tron node or an official snapshot](development.md#is-it-still-the-same-as-java-tron),
or with another node by a [hash of the whole state](state-root.md).

## Several transactions at the same time

The transactions of a block are first executed all at once, as if none of them concerned
another. The node writes down what each has read. One that has read something an earlier
one changed is executed again, until nothing has to be repeated. Then the results are
written in the order of the block.

The outcome is the same, byte for byte, as executing them one after another, and tests
compare the two. `[vm] parallel_exec = false` switches it off.

## A change of branch

Every block is written together with the values it has replaced. When a longer branch
appears, the node puts the old values back, block by block down to the common ancestor,
and applies the blocks of the new branch. Each of these steps happens whole or not at all.
If one cannot be done, the node goes back to the old branch; if that fails too, it stops,
and the next start goes on from the last whole step. Transactions that are only in the
abandoned branch become pending again. The stream tells its readers about every block
taken back and every block applied.

A block that has become final is never taken back.

## After a power cut

The writes of a block concern many stores, and each of them is a database of its own. So
they are first written as a whole into `checkpoint/`, and only then into the stores. If
the power goes in between, the next start finishes the work from there. While a node is far
behind, `checkpoint/` keeps the last of them until the stores are put on disk together, and
before a block is taken back. A node that is stopped writes those that are left into the
stores and deletes them. If that fails, the log says so, they stay for the next start, and
the node still ends without an error. If the state has
come further than the stored blocks, it is put back to the last stored one. If the power went
while the chain was changing to another branch, the next start goes back to the branch it was
leaving, before it answers anybody. If a block of the new branch was final already, it stays on the new one. Both can
be needed after one power cut: the state is put back first,
and the stored blocks of the old branch are kept for the way back. If the block to go back to is itself
damaged, or it cannot be proven which branch the state is of while a block above the common one is final, the node does
not start and changes nothing. Until then the commands that work on a stopped node, such as
a replay, an export or the removal of history, refuse the data directory. A block that a
partner of the cluster was bringing is stored first, from the file it was written down in.

## The crates

| Crate | What it does |
| --- | --- |
| `tron-node` | The program itself: config, following the network, changes of branch, producing blocks, snapshots, cluster, commands |
| `tron-net` | The network protocol: messages, handshake, finding other nodes |
| `tron-proto`, `tron-types`, `tron-crypto` | Protobuf messages; ids and Merkle roots; hashes and signatures |
| `tron-chainbase` | The stores with java-tron's keys and values, over RocksDB, TidesDB or memory; writing together and undoing |
| `tron-executor` | A whole block: its transactions, Bandwidth and Energy; choosing transactions for a new block |
| `tron-actuator` | Everything that is not a contract call: transfers, staking, votes, proposals, TRC-10 |
| `tron-tvm`, `revm-*` | The virtual machine: TRON's rules on changed copies of four crates of [revm](https://github.com/bluealloy/revm) |
| `tron-consensus` | Whose turn it is, maintenance, final blocks, PBFT, choice of branch |
| `tron-mempool` | Pending transactions |
| `tron-rpc`, `tron-grpc` | HTTP and JSON-RPC; gRPC |
| `tron-sim` | [Forks in memory](simulation.md) |
| `tron-index` | [Account history](api.md#account-history), the log of the [stream](firehose.md), the [archive](state-archive.md), the [hash of the state](state-root.md) |
| `tron-eventer`, `tron-eventer-kafka` | java-tron's event subscription |
| `uplink` | [A node that connects to its reader](uplink.md) |
| `pinned-tls` | TLS between two programs that know each other's certificate and trust nobody else |
| `critical-notify` | Messages to a person when something is wrong |

Programs of their own are `tron-snapshot-convert`, `tron-state-diff`, `tron-wallet`,
`tron-replay` (makes and checks files of blocks) and the readers `tron-firehose-*`.
[memnode](../memnode/README.md) puts the same executor, virtual machine and interfaces
over stores in memory.

Where to begin reading:

| | |
| --- | --- |
| Start of the node, how the parts are wired | [`tron-node/src/runtime.rs`](../crates/tron-node/src/runtime.rs) |
| Following the network, accepting a block, changes of branch | [`tron-node/src/sync.rs`](../crates/tron-node/src/sync.rs) |
| Executing a block | [`tron-executor/src/lib.rs`](../crates/tron-executor/src/lib.rs) |
| Executing a contract | [`tron-tvm/src/execute.rs`](../crates/tron-tvm/src/execute.rs) |
| The stores | [`tron-chainbase/src/stores/`](../crates/tron-chainbase/src/stores) |
| The methods of the interfaces | [`tron-rpc/src/methods.rs`](../crates/tron-rpc/src/methods.rs) |
