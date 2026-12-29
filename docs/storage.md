# Storage

- [What lies where](#what-lies-where)
- [The same database as java-tron's](#the-same-database-as-java-trons)
- [What takes the space](#what-takes-the-space)
- [TidesDB instead of RocksDB](#tidesdb-instead-of-rocksdb)

## What lies where

Everything a node keeps is in its data directory: `data_dir`, `./tron-data` by default.

| | What is in it | Deleted while the node is stopped |
| --- | --- | --- |
| `database/` | The state of the chain, the kept blocks and their results, pending transactions, and what it takes to undo the last blocks. Each store is a database of its own, 38 in all | The node starts anew from a snapshot |
| `checkpoint/` | The writes of a block until every store has them. This is what keeps the stores in agreement after a power cut | Never delete it |
| `index/` | [Account history](api.md#account-history) | It is built again from the kept blocks |
| `archive/` | [State in the past](state-archive.md) | It begins anew at the present block |
| `commitment/` | [Hash of the state](state-root.md) | It is calculated anew from the whole state |
| `firehose/` | The log of the [stream of blocks](firehose.md) | Readers that are behind cannot go on from where they were |
| `history-pruning/` | How far old blocks have been [deleted](block-history.md) | Leave it with `firehose/` |
| `assisted-sync/`, `bootstrap/` | Results kept for the neighbours of a [cluster](cluster.md); a copy of the database under way | Neighbours that are behind execute the blocks themselves |
| `final-blocks.json` | Only after a power cut that cost the node blocks that were final: which ones they were, so that no others take their place. If what is left names two blocks for one height, the start is refused and nothing is changed. It goes by itself when they are back | Only together with `database/` |
| `change-of-branch` | Only while the chain changes to another branch, or after a stop in the middle of that: what the next start needs to end it | Only together with `database/` |
| `peer_state.json` | When which node was called last, so that a restart does not call it too soon | Nothing is lost |

Only one process can have a data directory open.

## The same database as java-tron's

Stores, keys and values are java-tron's own, byte for byte, on RocksDB. That is why its
official snapshots can be used without converting anything, and why the state of a node
can be compared with an official snapshot, see
[Development](development.md#comparing-with-an-official-snapshot).

As java-tron does, the node looks at every start whether the database has all the settings
of the chain, and writes those that are missing with java-tron's default values. Those
that are there stay as they are, but for `allow_tvm_constantinople` in `[committee]`, which
is taken from the configuration at every start, as in java-tron.

What is different:

- `block-undo` and `mempool` are this node's own stores. They hold what is needed to
  undo the last blocks, and pending transactions.
- An account lists its tokens in the order they came to it, as in java-tron. Rows written
  by earlier versions of this node are sorted. The account is the same.
- What java-tron writes only for itself is not taken over from a snapshot: the votes of
  the witnesses about every block (`pbft-sign-data`), traces of accounts, filters of
  logs, caches. The import names what it left out.

A node that was set up with an earlier version may still have such directories in
`database/`. They are not opened any more. With the node stopped they can be deleted:

```sh
cd /data/tron/database
rm -r pbft-sign-data account-trace section-bloom tree-block-index \
      recent-block recent-transaction trans-cache
```

## What takes the space

The official Lite snapshot of Nile of 16 December 2026 is 63 GB on disk. This node takes
13 GB of it:

| | |
| --- | --- |
| The state of the chain | 7.6 GB. More than half of it are the votes and rewards of voters, cycle by cycle |
| Changes of balances in old blocks, for `getblockbalance` | 4.3 GB |
| The last 100,000 blocks with their results | 0.4 GB |
| What it takes to undo the last 10,000 blocks | 0.4 GB |

Of the 50 GB that stay behind, almost everything are the witnesses' votes. java-tron
stores them for every block for ever, on a chain where PBFT is switched on. Nile is one,
mainnet is not.

With [only recent blocks](block-history.md) kept, the state is all that still grows.
Account history, the archive and the hash of the state are separate and come on top; each
page says what it takes.

## TidesDB instead of RocksDB

[TidesDB](https://github.com/tidesdb/tidesdb) can be used as the engine instead of RocksDB.
It is there to be tried out; for everyday work RocksDB is the better choice.

```toml
[storage]
backend = "tidesdb"

[storage.tidesdb]
write_buffer_size_mb = 64
block_cache_mb = 8
max_open_sstables = 8192
flush_threads = 1
compaction_threads = 1
compression = "none"          # none, snappy, lz4, zstd
bloom_fpr = 0.01
wal_sync = "buffered"         # buffered, full, interval
wal_sync_interval_ms = 1000
```

- These are the defaults. They count for every store, so memory and threads add up.
- The limit of open files has to be 65,536 at least, or the node does not start.
- There is no conversion between the engines. A directory of the other engine is refused.
- Import and export of snapshots, `tron-node admin`, `tron-node diag` and copying the
  database to a neighbour work with RocksDB only.
- Repeated reads took about twice as long as with RocksDB in our measurement, 1.8 against
  0.8 microseconds. How it does with a database larger than memory has not been measured.
