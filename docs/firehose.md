# Stream of blocks

A program that follows the chain usually asks again and again: is there a new block, what
was in it, was the one before taken back. With this stream it asks once. The node sends
every block as soon as it has applied it, with the results of its transactions, and says
so when a block is taken back. The program can be away for days: it names the block it
stopped at, gets everything since then in order, and goes on live.

- [Switch it on](#switch-it-on)
- [What comes](#what-comes)
- [When a branch changes](#when-a-branch-changes)
- [Where to start and how to go on](#where-to-start-and-how-to-go-on)
- [What is promised](#what-is-promised)
- [Ready readers](#ready-readers)

## Switch it on

```toml
[index]
enable = true

[index.firehose]
enable = true
retain_mb = 32768
```

The node writes the stream to a log in `<data_dir>/firehose` and serves it on the gRPC
port. The oldest parts of the log are deleted when it grows over `retain_mb`. If the node
keeps [only recent blocks](block-history.md), the log is cut together with the blocks
instead, and `retain_mb` is not used.

The definition is [`firehose.proto`](../crates/tron-grpc/proto/firehose.proto): one method,
`tronfirehose.Firehose/Tail`.

```sh
grpcurl -plaintext -import-path crates/tron-grpc/proto -proto firehose.proto \
  -d '{"from_height": "73939928"}' 127.0.0.1:50052 tronfirehose.Firehose/Tail
```

## What comes

Every entry has a number `seq`, which grows by one, and is one of two things: `apply`, a
block that was applied, or `unwind`, blocks that were taken back.

| Field of `apply` | |
| --- | --- |
| `height`, `block_id`, `parent_id`, `timestamp_ms`, `witness` | The block |
| `solidified_height` | The last final block at that moment, never above this block |
| `txs` | The transactions, in their order |
| `trx_balance_changes` | The TRX balance of every account that the block changed: before and after, in sun |
| `trx_balances_complete`, `tx_fees_complete`, `txinfo_missing` | Whether the balances, the fees and the results are all there |

| Field of a transaction | |
| --- | --- |
| `txid`, `contract_type`, `success` | |
| `from`, `to`, `amount`, `asset` | Who, to whom, how much; `asset` is the id of a TRC-10 token |
| `vm_contract`, `logs`, `internal_txs` | The contract called or created, its events, the calls and transfers inside |
| `fee` | All that the sender paid, in sun, also for a failed transaction |

`trx_balance_changes` is worth a second look. It has the final balances after everything
in the block: transfers, fees, transfers made by contracts, rewards. A program that adds
them up has every balance exactly and never has to ask for one. TRC-20 balances are not
in it; they follow from the events.

When `trx_balances_complete` is false, the balances of that block are not known. It does
not mean that nothing changed. The same goes for `tx_fees_complete`. This is so for blocks
that the node did not run itself while the stream was on, for example those of an imported
snapshot.

## When a branch changes

TRON's last blocks, about nineteen, are not final. When the chain goes over to another
branch, the stream sends `unwind` with `to_height`, and then the blocks of the new branch
as ordinary entries:

```text
apply 101a, apply 102a, unwind to 100, apply 101b, apply 102b, apply 103b
```

On `unwind` a program drops everything it has made from the blocks above `to_height`. That
is all it needs to do for a change of branch, and a crash of the node looks the same. A
program that never wants to drop anything works with the blocks up to
`solidified_height` only.

## Where to start and how to go on

| In the request | |
| --- | --- |
| `from_height` | From this block on. After a break name the block after the last final one you have |
| `from_seq` | From this entry on. After a break name the last `seq` you have, plus one: the fastest way |
| nothing | From the oldest entry of the log |

Only one of the two may be given. Keep the number in the same database as your data and
change both in one transaction. Then every block counts exactly once, whatever breaks.

| Error | What it means |
| --- | --- |
| `OUT_OF_RANGE` | The log does not have it: it was deleted already (the message names the lowest block there is) or is still to come |
| `DATA_LOSS` | A part is missing in the log: a block whose results the node never had, or a damaged file. Nothing is skipped in silence |
| `FAILED_PRECONDITION` | The log has ended: you have read all of it, and nothing follows. See below |
| `UNAVAILABLE` | The node has not been able to write its log for about a minute, and you have read all there is. Go on later from the same place |
| `INVALID_ARGUMENT` | Both were given, or a height below 1 |

The time to find `from_height` grows with the size of the log. `from_seq` is found at once.

A block that was once named final is never taken back. If the node's chain does have another
one there, for example because its database was replaced and the log was not, the log ends.
The node goes on without it and reports the critical event `node_firehose_log_ended`. Stop
the node, move `<data_dir>/firehose` away and start it again: a new log begins. Every reader
then has to begin anew, with nothing kept from the old one.

If the node cannot write the log, it goes on without it and tries again with every block. After
twenty blocks in a row it reports the critical event `node_firehose_log_stuck`. Once it can
write again the missing blocks follow in their order, and nothing has to be done.

A new log begins with the first block that the node applies while the stream is on, not with
those it had before. If the node is stopped before anything of a new log is on the disk, the
log begins with the block that comes after the start.

### A log that is far behind

The stream was off for long, or a newer snapshot was imported, and the log ends far below the
node's last block. If the node still has the blocks after it, it fills them in. If it does not,
because [old blocks were deleted](block-history.md) or the snapshot came without them, and what
is left does not lead down to the log's last block, the log is not gone on with: blocks would be
missing in it, and it could be of another branch. Nothing is written, and the node's own log says
so with the directory, the height the log ends at and the lowest block that is left. A node that
needs the stream, for `[index.firehose.history]` or a [cluster](cluster.md), does not start then.
Any other one starts without `[index]`.

With the node stopped move `<data_dir>/firehose` away, and `<data_dir>/history-pruning` if
there is one, and start it again. A new log begins, and every reader has to begin anew.

## What is promised

- An entry is sent only when it is safely on the node's disk. What a reader has seen, the
  node will not forget after a power cut.
- The entries come in the order of the chain, for every reader the same.
- A slow or absent reader holds nobody back: neither the node nor other readers. Any
  number of them can read at the same time, each from its own place.
- If the node was run for a while without the stream, it fills in the missing blocks from
  its database when the stream is switched on again.
- New fields may be added to the messages. Existing ones do not change their meaning.

One entry may have up to 64 MB. A larger one would be left out and written to the node's
log as an error; no block has come near it.

## Ready readers

Three programs are built together with the node. Each keeps its own place and goes on from
it after a break.

| Program | What it does |
| --- | --- |
| `tron-firehose-postgres` | Blocks, transactions, TRC-20 transfers and internal transactions as tables in PostgreSQL. An entry and the place are written in one transaction |
| `tron-firehose-clickhouse` | Blocks, transactions and TRC-20 transfers as tables in ClickHouse, for analysis |
| `tron-firehose-nats` | Every entry as a message in NATS JetStream, under `tron.firehose.apply` and `tron.firehose.unwind`, in the bytes of `firehose.proto` |

```sh
DATABASE_URL=postgres://USER:PASSWORD@HOST/DATABASE tron-firehose-postgres
CLICKHOUSE_URL=http://127.0.0.1:8123 tron-firehose-clickhouse
NATS_URL=nats://127.0.0.1:4222 tron-firehose-nats
```

`TRON_FIREHOSE_URL` names the node, `http://127.0.0.1:50052` if it is not set. `--help`
lists the other variables.
