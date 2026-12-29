# Development

- [Build and test](#build-and-test)
- [Is it still the same as java-tron](#is-it-still-the-same-as-java-tron)
- [Rules for changes](#rules-for-changes)

What the build needs is in [Running a node](running.md#build), which crate does what in
[How it is built](architecture.md).

## Build and test

```sh
cargo test --release -p tron-tvm                               # one crate
cargo test --release                                           # the whole node
cargo test --release -p tron-node --features private-network   # and of a private network
cargo test --release --manifest-path memnode/Cargo.toml        # the chain in memory
```

`memnode` is a workspace of its own, because it switches on a feature of the stores that
a node for mainnet must not have.

Tests that need the live network or compute for long are marked `#[ignore]` and run with
`-- --ignored`.

## Is it still the same as java-tron

A block's header has a hash of its transactions, but none of the state. A node can have
every block hash right and a wrong balance. So the state is compared in four ways.

### Results of transactions

Always on: the result of every transaction executed has to be the one written in the
block. See [A block with other results](running.md#a-block-with-other-results).

Blocks can be executed again without the network, for instance around a suspicious one:

```sh
tron-node dump-blocks --data-dir /data/tron --from 88700000 --to 88701000 --out blocks.bin
tron-node replay-blocks --data-dir /data/copy --blocks blocks.bin --verify
```

`/data/copy` holds the state from before these blocks, from a snapshot for example. It has to
be imported, or a node started on it once: `replay-blocks` does not read the checkpoints of
java-tron.

The blocks are applied by the rules of mainnet unless a configuration says otherwise. For a
database of Nile give one with `chain = "nile"`: `--config nile.toml`. A database of another
network than the configured one is refused.

`dump-blocks` writes the blocks of the chain, not those of branches that were left, byte for
byte as they are stored. It fails if it cannot write the whole range.

The file may begin at or below the head of the database. Those blocks are skipped: nothing
compares them with the ones in the database. From the first block applied each has to be the
next one. An empty database becomes one of the configured network with block 1, which has to
be on its genesis block. It gets no accounts or settings of the genesis.

With `--verify` it succeeds only when every block of the file after those was applied. If
`--to` is given, it stops there, and has to come that far; without `--to` it goes on to the
end of the file. Without `--verify` it is a benchmark: at whatever it cannot read or apply it
stops and says how far it came. Blocks are committed one after another here, whatever
`pipelined_apply` says, so this does not test the pipeline.

### Answers of a java-tron node

`tron-state-diff` waits until both nodes are at the same block and compares what they say
about accounts, resources and contracts. With `--constant` it also calls contracts on
both.

```sh
tron-state-diff --a http://127.0.0.1:8091 --b http://JAVA_TRON:8090 --from-recent-blocks 200 --constant
```

More is in its [own description](../crates/tron-state-diff/README.md).

### Comparing with an official snapshot

This compares the whole state, row by row. The node has to be able to look back to the
block of the snapshot. For that it keeps the changes of its last blocks, as in a
[cluster](cluster.md); a cluster of one node is enough.

```sh
cargo build --release -p tron-chainbase --example state_compare
PATH=$PATH:$PWD/target/release/examples

# the block of the unpacked snapshot
tron-node verify-snapshot --data-dir SNAPSHOT/output-directory

# with the node stopped: its state right after that block, and the snapshot's
state_compare digest --db /data/tron/database --journal /data/tron/assisted-sync/blocks \
  --after BLOCK --out ours.txt
state_compare digest --db SNAPSHOT/output-directory/database --out theirs.txt
diff ours.txt theirs.txt
```

Nothing printed means that the states are equal. If something differs,
`state_compare bucket` and `state_compare rows` find the row.

Every row of the state is compared as it is stored, except for a few that nodes in the same
state keep differently:

- the TRC-10 balances of an account count where the chain reads them, inside the account or
  in rows of their own, as in the [hash of the state](state-root.md#what-is-compared). So the
  account's mark of where they are is left out, and the copies of voters' accounts kept for
  the rewards are compared without them;
- the record of the last 128 slots is compared from the place on where the next one goes;
- the number of the final block and this node's mark of its database version are left out.

Not looked at are the blocks with their transactions and results, changes of balances for
`getblockbalance`, what is kept to undo blocks, pending transactions, and the stores this
node [does not take over](storage.md#the-same-database-as-java-trons).

### Another node of the same kind

Two of these nodes compare their whole state by a [hash](state-root.md), every 20 blocks.
A node of a [cluster](cluster.md) also checks, before it takes a block from another, that
both have the same values where the block writes.

## Rules for changes

- Stores, keys and values stay as java-tron writes them. Snapshots depend on it.
- A difference from java-tron is either a mistake to be fixed or an addition worth having.
  The second kind is [listed](api.md#differences-from-java-tron).
- Executing transactions one after another and at the same time must give the same result.
  A change to execution needs a test that compares the two.
- Fields with default values are left out of JSON, as java-tron does. A missing field can
  be right.
- A new or changed key, command or method is described in the same commit: in
  [config.example.toml](../config.example.toml) and on the page it belongs to.
- `revm-interpreter`, `revm-context`, `revm-context-interface` and `revm-handler` are
  changed copies of the originals. Keep the changes small, so that a newer version can be
  taken over.
- What reads the stream of blocks lives outside the node. A database or a queue is not a
  reason for a new dependency of `tron-node`.
