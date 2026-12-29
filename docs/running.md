# Running a node

- [Hardware](#hardware)
- [Build](#build)
- [The chain's data](#the-chains-data)
- [Start and stop](#start-and-stop)
- [As a service](#as-a-service)
- [Memory and threads](#memory-and-threads)
- [What to watch](#what-to-watch)
- [Maintenance](#maintenance)
- [When something is wrong](#when-something-is-wrong)

## Hardware

| Network | Cores | Memory | The node itself takes | Database on disk, December 2026 |
| --- | --- | --- | --- | --- |
| Mainnet | 4 | 16 GB | 3 to 5 GB, 4.6 as a rule | 88 GB |
| Nile | 2 | 8 GB | 1.6 GB | 13 GB |

Our own nodes run stably under these limits. We have not tried less. The database is that of
a node started from a "Lite" snapshot: the whole state and the recent blocks.

- The mainnet node was looked at every four hours for 25 days in November and December
  2026, 140 times. It was at the head of the chain in 133 of them; in the other 7 it had
  just been started or was catching up from an older snapshot. The stream of blocks, the
  last 100,000 blocks and the [archive of state](state-archive.md) for as many were
  switched on.
- The memory the node does not take itself is the system's file cache, and reading gets
  faster by it. The figures are for `write_buffer_size_mb = 16` and `max_open_files = 128`
  in the section `[storage]` of the config.
- More cores are not used by themselves: the numbers of threads are set in the config,
  see [Memory and threads](#memory-and-threads).
- Account history, the stream of blocks and the archive of state come on top of the
  database. So do the blocks that arrive later, unless only
  [recent ones are kept](block-history.md).

**The disk matters most.** Take a local SSD. The same mainnet node on a virtual server
with 12 cores, where a read from the disk took 4 to 8 milliseconds, fell one or two
minutes behind a few times a day. It caught up at about 1 block a second; the machine of
the table did 8 on the same blocks.

## Build

The build needs Rust 1.91 or newer, a C and C++ compiler, CMake, libclang and
`protoc` 3.15 or newer.

```sh
# Debian, Ubuntu
sudo apt install build-essential cmake clang libclang-dev protobuf-compiler
cargo build --release
```

The `protoc` of Ubuntu 22.04 is too old (3.12): take a
[release](https://github.com/protocolbuffers/protobuf/releases) and name it in the
variable `PROTOC`. The node is developed and run on Linux.

The programs are in `target/release/`:

| Program | What it is |
| --- | --- |
| `tron-node` | The node |
| `tron-snapshot-convert` | Turns a LevelDB snapshot into a RocksDB one |
| `tron-wallet` | Keys, signing and sending from the command line |
| `tron-state-diff` | Compares the answers of this node and of java-tron ([how](../crates/tron-state-diff/README.md)) |
| `tron-firehose-postgres`, `-nats`, `-clickhouse` | Ready readers of the [stream of blocks](firehose.md) |

`tron-node --help` lists all commands and flags.

## The chain's data

A new node starts from a snapshot of the chain's database. Without one a mainnet node
begins at the genesis block and has the whole chain to go through; a node of Nile does not
start.

There are official snapshots of java-tron for RocksDB, and the node takes them as they are:

| Network | Where | A new one | "Lite" | Full |
| --- | --- | --- | --- | --- |
| Mainnet | `http://35.197.17.205/backupYYYYMMDD/` | twice a week | 64 GB | 3.8 TB |
| Nile | `https://snapshots.nileex.io/rocksdb-x86/backupYYYYMMDD/` | every day, about 19:00 UTC | 60 GB | 111 GB |

The sizes are those of the archives in December 2026. "Lite" is enough unless the node has
to serve old blocks: it holds the whole state and only recent blocks. `snapshot.sh` fetches
the newest one, checks it against its checksum and imports it:

```sh
./snapshot.sh mainnet /data/tron
./snapshot.sh nile /data/nile
```

After a download that broke off the same command goes on with the snapshot it began. The
archive lies in `download` inside the data directory and is deleted once it is imported, so
until then the disk needs room for both: about 150 GB for mainnet, 75 GB for Nile.

All places of snapshots, those for LevelDB too, are named in
[java-tron's documentation](https://tronprotocol.github.io/documentation-en/using_javatron/backup_restore/)
for mainnet and at [nileex.io](https://nileex.io/) for Nile. One you have fetched yourself
is imported by

```sh
tron-node import-snapshot --from FullNode_output-directory.tgz --data-dir /data/tron
```

`--from` takes the archive or an unpacked directory. An archive is unpacked inside the data
directory. For a directory `--mode` says what is done with it: `copy` (the default), `move`
(at once on one file system; the source is used up) or `symlink` (the data stays where it
is). A store or a file of the source can be a link, but not to nothing, nor to what the
import deletes or replaces, not even on the way to somewhere else, and with `move` not back
into the source: that is refused before anything is touched. Into a data directory that has a database nothing is imported without `--force`; with it
the old database is deleted before the new one is read. What this node never reads is left
out: Nile's snapshot of 16 December 2026 unpacks to 63 GB, and 13 GB of it are taken.

A source that lacks a store is refused with its name, for an empty one in its place would be
another state. Only the history a lite snapshot leaves out may be missing
(`transactionHistoryStore`, `transactionRetStore`, `balance-trace`); the report names it. One
process works in a data directory at a time, a node, an import or a conversion: the next one
is refused.

`firehose/` and `history-pruning/` in the data directory stay when a snapshot is imported over
an older database. If the snapshot does not have the blocks after the last one of that log, move
both away before the start, see [A log that is far behind](firehose.md#a-log-that-is-far-behind).

The command ends with a report: what was taken and what was not, the head block, and
whether the stores agree with each other. If they do not, the source was copied while its
node was running; the command then ends with an error, and the database is not to be used.

A copy of java-tron's database holds its last writes a second time, as checkpoints in
`checkpoint` or `tmp`, and the stores are whole only with them. The import writes all of
them into the stores. A node started on such a copy without an import takes those java-tron
would start from: the latest and what is at most 120,000 ms older than it. The rest was
written into the stores long before, and could put old values over newer ones.

A checkpoint that cannot be read stops the import or the start with its path, and none is
taken in its place. A directory with files but without `CURRENT` is such a one, and so is a
name in `checkpoint` that is not a time; an empty directory is not. Names whose order by
time differs from their order as text, in which java-tron takes them, stop it too. Copy the
source again.

### A LevelDB snapshot

```sh
# an unpacked snapshot; each store is deleted from the source once it is converted
tron-snapshot-convert --from /data/leveldb/output-directory/database --data-dir /data/tron

# or straight from the download, without keeping the archive on disk
curl -s SNAPSHOT_URL | tron-snapshot-convert --stream --gzip --data-dir /data/tron
```

Every store is checked by the number of its rows and a sum over them before its
source is deleted; `--keep-source` keeps it. A run that was interrupted goes on
from the store it stopped at.

Of java-tron's checkpoints those are converted that a start takes, and the first start of
the node writes them into the stores. At the source `checkpoint` and `tmp` stay.

It does not look for [an unfinished change](cluster.md#an-unfinished-change) of a cluster, neither
at the source nor in the data directory: be sure that there is no `incoming.pb` or `rewind.json`.

### From a java-tron node on the same machine

```sh
tron-node import-live --from /path/to/java-tron/output-directory/database --data-dir /data/tron
```

This reads the rows of the stores instead of copying their files. The stores make a state
only if they are of one moment, so java-tron has to be stopped, or at least write nothing,
until the import is over; or take a snapshot of the file system and import from that. If it
wrote meanwhile, the import ends with an error that names the
store, and what was in the data directory stays. Until the import is complete the disk needs
room for both.

The old state is moved to `.replaced` in the data directory until the new one is in place. If
`.replaced` is still there, the import was cut in that moment; the next import, and the start of
a node without its database, refuse to go on and say what to move back or delete.

## Start and stop

```sh
tron-node start --config /etc/tron/config.toml
```

Without `--config` the node reads `./config.toml` if there is one. Flags such as
`--data-dir` and `--peer` are stronger than the file. The smallest config for Nile:

```toml
chain = "nile"
data_dir = "/data/nile"
```

At first the log tells how far behind the node is and how fast it goes, then that
it has caught up:

```text
syncing #83,344,101 · 06-05 14:23:09 (3d 2h behind) · 142 blk/s · via 203.0.113.7
```

Logs go to the terminal and to a new file every day in `./logs/`.

| Variable | Meaning |
| --- | --- |
| `RUST_LOG` | How much is written: `info` by default, `debug`, or by module: `tron_node=debug,info` |
| `TRON_LOG_DIR` | The directory of the log files |
| `TRON_LOG_FILE=off` | No log files, only the terminal |
| `TRON_STOP_ON_EXECUTION_ERROR=1` | Stop on a block whose results differ, see [below](#a-block-with-other-results) |

`Ctrl-C` and `SIGTERM` stop the node in order: the block in work is finished and
everything is written. After a kill or a power cut it puts itself in order at the
next start.

If a store refuses a write in the middle of a block, or of a change to another branch of the
chain that can go neither forward nor back, on a full disk for example, and it is not known
how much was written, the node ends with exit code 75. Nobody reads such a state: the next
start finishes the step, so this code may be restarted automatically. If the state is
further than the stored blocks and cannot be taken back to them, the node does not start
and says why: then it needs a snapshot. If it names a file in `assisted-sync/`, that is not
needed: see [an unfinished change](cluster.md#an-unfinished-change).

### Ports

| | Default | Section of the config |
| --- | --- | --- |
| Other nodes (P2P) | `0.0.0.0:18889` | `[p2p]` |
| HTTP, `/wallet/*` and `/v1/*` | `127.0.0.1:8091` | `[http]` |
| gRPC, with the stream of blocks | `127.0.0.1:50052` | `[grpc]` |
| JSON-RPC | `127.0.0.1:8546` | `[rpc]` |
| Metrics | `127.0.0.1:9091` | `[metrics]` |

They are java-tron's ports plus one. On one machine with a java-tron node change the
HTTP port as well: 8091 is where java-tron answers `/walletsolidity`.

The gRPC port, like java-tron's, is usually in the range from which Linux takes ports
for outgoing connections: `net.ipv4.ip_local_port_range`, 32768 to 60999 unless it was
changed. A program that keeps calling the port while the node is down can be given that
very port and hold it for a minute. A port outside the range avoids it. The node takes
the addresses of all its interfaces before it does anything else with them, waits up
to 90 seconds for each one that is in use and says so in the log. An interface that is
turned on and still cannot open ends the start.

Only P2P is open to the outside. The others have no authentication, and HTTP, gRPC
and JSON-RPC accept transactions for broadcasting: put a proxy or a firewall in front
before opening them. If other nodes cannot reach yours, set `[p2p] listen = false`; it
will only connect outwards.

## As a service

```ini
[Service]
User=tron
WorkingDirectory=/var/lib/tron
ExecStart=/usr/local/bin/tron-node start --config /etc/tron/config.toml
Environment=TRON_STOP_ON_EXECUTION_ERROR=1
LimitNOFILE=1048576
Restart=on-failure
RestartPreventExitStatus=78
TimeoutStopSec=120

[Install]
WantedBy=multi-user.target
```

### A block that is refused

A block with a transaction that may not be in it breaks a rule: it has expired, is too big, is in
the chain already, carries no contract or several, is not signed by those it needs, or cannot pay.
The block is refused as a whole, as java-tron does. The node goes on, reports it as critical
(`node_block_not_applied`) and waits for another block of that height. No setting changes this.

### A block with other results

The headers of TRON's blocks hold no hash of the state, so a node whose state has
gone wrong would not notice it from the headers. What a block does carry is the
result of every transaction. The node compares its own results with them.

By default a difference is logged and counted in
`tron_node_consensus_divergences_total`, and the node goes on. With
`TRON_STOP_ON_EXECUTION_ERROR=1` the block is refused before anything of it is
written and the node ends with exit code 78. Do not restart it automatically then:
the same block would be refused again.

A contract call that carries no result at all, or another reason of its failure than
this node found, is a difference as well: java-tron refuses such a block. It is logged
but not counted, for the state is the same.

This strict setting is for a network whose block producers all run a build that writes
the results into its blocks. Upgrade the producers first and set it on the followers
after that: a follower with it stops at a block an earlier build has made.

### A disk that fails

If a store cannot be read or written and nothing of the block was written, the node keeps the
state it had, reports it once as critical (`node_store_failing`) and tries the block again every
second until it works. No setting is needed for it, and no peer is blamed.

If it is not known how much of a block was written, no block is taken any more: the node ends
with exit code 75, and the next start puts the stores in order.

## Memory and threads

Threads and buffers are plain numbers in the section
[`[limits]`](configuration.md#limits). They do not follow the number of cores or the
size of memory, so the node behaves the same on a small machine and on a large one. What
it takes is in [Hardware](#hardware).

## What to watch

`GET /metrics` on the metrics port gives Prometheus' format.

| Metric | Watch for |
| --- | --- |
| `tron_node_head_block_number` | The last block; it has to grow by one every three seconds |
| `tron_node_solidified_block_number` | The last final block, about 19 behind |
| `tron_node_consensus_divergences_total` | Anything above 0: this node's results differ from the chain's |
| `tron_node_active_peers` | 0: no connection to the network |
| `tron_node_sync_blocks_rejected_execution_total`, `…_validation_total` | Growth |
| `tron_node_reorgs_required_total` | Changes of branch; some are normal |
| `tron_node_mempool_size` | Pending transactions |
| `tron_node_index_lag_blocks` | How far account history is behind, if it is on |

Watch the free space on disk as well.

### Being told of trouble

The node can call a local HTTP address when something needs a person: a block
refused, a failed write to disk, neighbours of a [cluster](cluster.md) whose state
differs. Set `CRITICAL_NOTIFY_URL` (or `CRITICAL_NOTIFY_SOCKET`),
`CRITICAL_NOTIFY_TOKEN`, `CRITICAL_NOTIFY_COMPONENT` and
`CRITICAL_NOTIFY_STATE_DIR`; the request is described in
[critical-notify](../crates/critical-notify/README.md).

## Maintenance

Stop the node first. `export-snapshot`, `prune-before` and `db lite` refuse while its own
`checkpoint/` holds writes that may not be in every store yet, as after a crash: start the
node once and stop it again.

| Command | What it does |
| --- | --- |
| `tron-node verify-snapshot --data-dir DIR` | Opens the database and reports its head and whether the stores agree |
| `tron-node export-snapshot --data-dir DIR --to FILE.tar.gz` | Packs the database into an archive. On a copy of java-tron's database start the node once before, or import it: its checkpoints have to be in the stores |
| `tron-node admin compact --data-dir DIR` | Compacts every store, to give space back |
| `tron-node admin prune-before --data-dir DIR --before BLOCK` | Deletes older blocks |
| `tron-node admin db lite --src DIR --dst DIR --recent-blocks N` | Makes a copy with the whole state and only the last N blocks |
| `tron-node admin db copy --src PATH --dst PATH`, `… move …` | Copies or moves a database directory |
| `tron-node diag account ADDRESS --data-dir DIR` | Shows a row of the database as it is; also `delegation`, `dynprop`, `storage`, `contractstate`, `reward` |

To keep only recent blocks without stopping the node, see
[Only recent blocks](block-history.md).

Before an update make a copy of the stopped node's data, or have a second node: that
is the way back if something goes wrong.

### Going back to an earlier version

An earlier version may start over the same data directory only if the newer one has left nothing unfinished:

1. Stop the node and wait until it has ended by itself. The log must not say that writes stayed in `checkpoint/`.
2. Look into the data directory. `checkpoint/` must be empty, and there must be no `change-of-branch`, no
   `final-blocks.json`, and no `incoming.pb` or `rewind.json` in `assisted-sync/`.
3. Start the earlier version.

If one of them is there, start the newer version once more, let it finish and stop it again; or put back a whole copy of
the data directory that was made before the update. Do not remove these files by hand. An earlier version does not know
all that a newer one has written into them.

For a cluster see also [Changing the version](cluster.md#changing-the-version).

## When something is wrong

| What is seen | What to do |
| --- | --- |
| The build does not find `libclang` | Install it, or name its directory in `LIBCLANG_PATH` |
| The build fails in `.proto` files with `optional` | `protoc` is older than 3.15 |
| `Too many open files` | Every store is a database of its own, about 40 in all. Raise the limit (`ulimit -n 1048576`) or lower `[storage] max_open_files` |
| Import fails with errors about SST files or properties | It is a LevelDB snapshot: [convert it](#a-leveldb-snapshot) |
| Import reports that the stores do not agree | The snapshot was taken from a running node; take another |
| No peers, or the head does not move | Check that TCP port 18888 is open outwards and that the machine's clock is right: java-tron closes the connection to a node whose clock is ahead of its own. Name a node you know: `--peer HOST:18888` |
| Other nodes do not connect to this one | `listen = true`, `listen_host` not `127.0.0.1`, the port `advertise_port` open and forwarded, `advertise_host` set to the public IPv4 address |
| Calls from another machine are refused | The interfaces listen on `127.0.0.1` only, see [Ports](#ports) |
| `triggerconstantcontract` is refused | `[vm] support_constant = true` |
| Account history lacks token transfers of old blocks | The snapshot has no results of old transactions; the history is whole from the first block the node applied itself |
| A block below the kept window is asked for | It has been deleted, see [Only recent blocks](block-history.md) |
