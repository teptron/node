# Configuration

The config is a TOML file. [config.example.toml](../config.example.toml) lists every
key with its default value and a word on what it does; this page says how the parts
belong together.

A node needs very little of it:

```toml
chain = "nile"            # leave out for mainnet
data_dir = "/data/nile"
```

- [Where a value comes from](#where-a-value-comes-from)
- [The sections](#the-sections)
- [Limits](#limits)
- [Storage](#storage)
- [Coming from java-tron](#coming-from-java-tron)

## Where a value comes from

1. The default value built into the program.
2. The file named by `--config`, or `./config.toml` if there is one.
3. The flags of the command line: `--data-dir`, `--peer` (as often as needed),
   `--rpc-host`, `--rpc-port`, `--chain-id`, `--metrics-host`, `--metrics-port`,
   `--progress-log-interval`, `--no-rpc`, `--no-http`, `--no-grpc`, `--no-metrics`,
   `--no-sync`.

An unknown key is ignored without a word, so a misspelled one does nothing. Only
`[limits]`, `[assist]`, `[uplink]` and `[storage.tidesdb]` refuse unknown keys. The
node reads its config once, at the start.

`chain` sets the rules, the network's version, the nodes to begin with and the chain
id. A data directory belongs to one chain, and the node does not start over the data
of another.

## The sections

| Section | What it is for | More |
| --- | --- | --- |
| `[http]`, `[grpc]`, `[rpc]`, `[metrics]` | The interfaces: address, port, `disabled` | [API](api.md), [Ports](running.md#ports) |
| `[rate_limiter]` | Limits of requests: for all, for one address, for a single call | |
| `[p2p]`, `[mempool]` | The network: other nodes, how they are found, pending transactions | |
| `[storage]`, `[limits]` | The database; threads and memory | below |
| `[vm]` | Constant calls, traces, execution at the same time | |
| `[index]` | Account history | [API](api.md#account-history) |
| `[index.firehose]` | The stream of blocks | [Stream of blocks](firehose.md) |
| `[index.firehose.history]` | Deleting old blocks | [Only recent blocks](block-history.md) |
| `[index.archive]` | State in the past | [State in the past](state-archive.md) |
| `[index.commitment]` | A hash of the whole state | [Hash of the state](state-root.md) |
| `[sim]` | Forks in memory | [Simulation](simulation.md) |
| `[assist]` | Several nodes of one owner | [Cluster](cluster.md) |
| `[uplink]` | A node that cannot be reached from outside | [Uplink](uplink.md) |
| `[event]` | java-tron's event subscription, to Kafka | |
| `[witness]`, `[node_backup]` | Producing blocks, with a spare machine | |
| `[bundler]` | Bundling ERC-4337 user operations | [API](api.md#erc-4337) |
| `[private_network]`, `[committee]` | A network of your own | [Private network](private-network.md) |

Everything from `[index]` down is off by default.

## Limits

`[limits]` holds the threads and buffers of the process. They are plain numbers and
the only source: neither the number of cores nor the size of memory changes them, nor
do variables such as `MALLOC_ARENA_MAX`, `TOKIO_WORKER_THREADS` or
`RAYON_NUM_THREADS`. The node does not start with a value outside its range.

| Key | Default | Range | |
| --- | --- | --- | --- |
| `exec_threads` | 4 | 1–64 | Executing transactions and checking signatures |
| `tokio_worker_threads` | 4 | 1–64 | Network and interfaces |
| `tokio_max_blocking_threads` | 64 | 16–512 | Threads that read the database. Up to half of them work on answers to HTTP, gRPC and JSON-RPC, further requests wait; the rest is for the node's own work |
| `rocksdb_compaction_threads` | 4 | 1–64 | Shared by all stores |
| `rocksdb_flush_threads` | 2 | 1–16 | Shared by all stores |
| `rocksdb_write_buffer_budget_mb` | 2048 | 256–65536 | Memory for writes, all stores together; at the limit writes wait |
| `index_decode_threads` | 2 | 1–16 | Building the account history |
| `malloc_arena_max` | 2 | 1–64 | Arenas of the system's allocator, which RocksDB uses |

## Storage

Every store of the chain's state is a database of its own, about 40 in all. So
`write_buffer_size_mb` and `max_open_files` count for each of them, while
`block_cache_mb` and the budget in `[limits]` are shared by all.

For a small machine:

```toml
[storage]
write_buffer_size_mb = 16
max_open_files = 128
```

For catching up over a long distance on a large one:

```toml
[storage]
block_cache_mb = 8192

[limits]
exec_threads = 8
```

What lies where on disk and the second engine, TidesDB, are in [Storage](storage.md).

## Coming from java-tron

The file has another format, and most keys have other names. In `[vm]`, `[event]`,
`[node_backup]`, `[rate_limiter]`, `[mempool]` and `[committee]` java-tron's own
spelling is accepted as well (`supportConstant` for `support_constant`).

| java-tron's `config.conf` | Here |
| --- | --- |
| `-d`, `--output-directory` | `data_dir` |
| `node.p2p.version`, `seed.node.ip.list`, `genesis.block` | `chain` |
| `node.active` | `[p2p] peers` |
| `node.listen.port`, `node.discovery.external.ip` | `[p2p] advertise_port`, `advertise_host` |
| `node.discovery.enable`, `.persist`, `node.dns.treeUrls` | `[p2p] discover_enable`, `node_discovery_persist`, `discover_tree_urls` |
| `node.maxConnections` | `[p2p] max_peers` |
| `node.fastForward` | `[p2p] fast_forward_nodes` |
| `node.maxTransactionPendingSize`, `node.pendingTransactionTimeout` | `[mempool] max_transaction_pending_size`, `pending_transaction_timeout_ms` |
| `node.http.fullNodePort` | `[http] port` |
| `node.rpc.port` | `[grpc] port` |
| `node.jsonrpc.httpFullNodePort` | `[rpc] port` |
| `node.metrics.prometheus.port` | `[metrics] port` |
| `node.openHistoryQueryWhenLiteFN` | `open_history_query_when_lite_fn` |
| `rate.limiter` | `[rate_limiter]`, `paramString` is `params` |
| `vm.supportConstant` and the rest of `vm` | `[vm] support_constant` … |
| `storage.balance.history.lookup` | `[index.archive]` |
| `localwitness`, `localwitnesskeystore` | `[witness] key_env`, `keystore` |
| `node.backup` | `[node_backup]` |
| `event.subscribe` | `[event]` |

Different in substance:

- There are no separate ports for final data. `/walletsolidity/*` is answered on the
  HTTP port and `WalletSolidity` on the gRPC port. They need no setting, see
  [Final data](api.md#final-data).
- `node.disabledApi`, `node.trustNode` and `node.shutdown` have no counterpart.
- `[event]` publishes the topics `block`, `transaction`, `contractevent`,
  `contractlog` and `solidity`, to Kafka only. A node that makes blocks publishes
  nothing about its own ones: read the events from a follower. For a reader that must not miss
  anything there is the [stream of blocks](firehose.md).
- `[storage.db_settings]`, `[storage.tx_cache]` and, in `[vm]`, `lru_cache_size`,
  `min_time_ratio`, `max_time_ratio`, `long_running_time` and
  `save_cancel_all_unfreeze_v2_details` are accepted and do nothing.
