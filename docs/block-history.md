# Only recent blocks

A block is needed for a while: other nodes ask for it, a program follows the chain by it,
a change of branch takes it back. After some days nobody asks any more, but a node that
keeps every block grows by all of them for ever.

This node can keep the last blocks alone and delete older ones while it runs. The database
then grows with the state of the chain (accounts, contracts, their storage), not with the
number of blocks. java-tron cuts old blocks only with a separate tool, while the node is
stopped.

## Switch it on

```toml
[index]
enable = true

[index.firehose]
enable = true

[index.firehose.history]
enable = true
```

It needs the index and the [stream of blocks](firehose.md), because the stream's log is
cut together with the blocks.

| Key of `[index.firehose.history]` | Default | Meaning |
| --- | --- | --- |
| `retain_blocks` | 100000 | How many of the last blocks are kept. At least 65536: a transaction may refer to any of the last 65,536 blocks, and the node has to know them |
| `undo_retain_blocks` | 10000 | For how many of the last blocks the node keeps what it needs to take them back |
| `batch_blocks` | 1000 | Blocks are deleted in portions of this size, 1 to 4096 |
| `status_port` | 28092 | The port of the status on `127.0.0.1` |

100,000 blocks are 83 hours. Choose the number by the longest time a program that reads
the stream may be away.

## What is deleted

- The blocks and their transactions, also those of abandoned branches.
- The results of the transactions: receipts, logs, internal transactions.
- The part of the stream's log that is older.

The state is never touched. The last final block and the blocks of the 24 hours before it
are never deleted, even if the chain stops making blocks final for days: the next start needs
them. As long as the node cannot read which those are it deletes nothing. [Account history](api.md#account-history), the
[archive of state](state-archive.md) and the records for a [cluster](cluster.md) have
settings of their own and are not cut by this.

Nothing happens until a whole portion is over the limit, so between 100,000 and 101,000
blocks are kept. If this is switched on over an old database, everything too old is
deleted at once, portion after portion, while the node goes on.

RocksDB gives the space back when it compacts its files, which can take a while.
`tron-node admin compact` does it at once on a stopped node.

## What others get

| Who asks for a deleted block | The answer |
| --- | --- |
| HTTP and gRPC, by number or by id | As for a block that does not exist |
| JSON-RPC by number | The error 4444, `Pruned history unavailable`, as in java-tron. `eth_getLogs` and `eth_newFilter` give it when `fromBlock` is deleted. `earliest` is the lowest block kept |
| JSON-RPC by hash | `null` |
| `gettransactionbyid`, `gettransactioninfobyid` | Empty |
| A reader of the stream | The error `OUT_OF_RANGE` with the lowest block it can start from |

Other nodes are told when they connect: the node calls itself a Lite node and names the
lowest block it has, as java-tron does. A node that needs older blocks goes elsewhere.

Nobody can hold the deletion back. A reader keeps its own place and names the block it
wants to go on from.

## Status

```sh
curl -s http://127.0.0.1:28092/history
```

```json
{"prune_before":73839001,"retain_blocks":100000,"batch_blocks":1000,
 "undo_retain_blocks":10000,"undo_prune_before":73929783,"undo_removed":6000,
 "blocks_removed":5000,"segments_removed":0,"check_interval_seconds":30}
```

`prune_before` is the lowest block kept. The three counts start from zero when the node
starts.

## On a stopped node

Without the setting, two commands delete old blocks once. They take only the blocks; the
results of old transactions stay. After a crash start the node once and stop it again
before: they refuse while `checkpoint/` holds writes that may not be in every store yet.

A node needs the blocks of the 24 hours before its last final block, by the time in the
blocks and not by their number: a transaction can live that long, and without them the node
cannot tell whether the chain has it already. Each start reads them all. If one is missing or
does not follow the one before it, or has lost a transaction, the node does not start and says
which block it is. The
setting above keeps them, `prune-before` refuses to delete one of them, and a copy keeps them
however few blocks are asked for.

```sh
# delete the blocks below a number
tron-node admin prune-before --data-dir /data/tron --before 73800000

# make a copy with the whole state and only the last blocks
tron-node admin db lite --src /data/tron --dst /data/tron-lite --recent-blocks 100000
```

The copy is a database alone. If it is put into a data directory whose
[stream of blocks](firehose.md) ends below the blocks it has, move `firehose/` and
`history-pruning/` away from there, see
[A log that is far behind](firehose.md#a-log-that-is-far-behind).
