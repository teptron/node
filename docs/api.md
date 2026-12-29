# API

The node answers java-tron's HTTP and gRPC methods under their own names, and
Ethereum's JSON-RPC. The examples use the default ports; how to change or close them
is in [Running a node](running.md#ports).

- [HTTP](#http)
- [Final data](#final-data)
- [Many reads in one request](#many-reads-in-one-request)
- [gRPC](#grpc)
- [JSON-RPC](#json-rpc)
- [Traces](#traces)
- [Account history](#account-history)
- [ERC-4337](#erc-4337)
- [Differences from java-tron](#differences-from-java-tron)

On pages of their own: [State in the past](state-archive.md),
[Hash of the state](state-root.md), [Simulation](simulation.md),
[Stream of blocks](firehose.md).

## HTTP

`/wallet/*` answers from the last block, `/walletsolidity/*` from the last final one,
about a minute earlier. Both are on the same port. See
[Final data](#final-data).

```sh
curl -s -X POST http://127.0.0.1:8091/wallet/getaccountresource \
  -H 'Content-Type: application/json' \
  -d '{"address": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t", "visible": true}'
```

- A read is asked for by `POST` with JSON or by `GET` with the same names in the query:
  `/wallet/getaccount?address=T…&visible=true`. A `POST` may carry a form
  (`application/x-www-form-urlencoded`) of up to 1000 fields, too.
- `int64_as_string=true` in the query of a `GET` gives numbers of 64 bits as text.
- `getReward`, `getBrokerage` and `updateBrokerage` are there in small letters as well.
- An address may be written as `T…`, `41…` or `0x…`. With `"visible": true` the answer
  has `T…` addresses, without it hexadecimal ones.
- A signed transaction is sent with `broadcasttransaction`, in the JSON of TronWeb or as
  `{"transaction": "0x…"}`, or with `broadcasthex`. `txid` is there also when the pool
  refuses it, and is left out where the request has no transaction to name.
- `triggerconstantcontract` needs `[vm] support_constant = true`, `estimateenergy` also
  `estimate_energy = true`. The estimate comes with `energy_breakdown`: which operations
  and which inner calls the Energy went to.
- What makes a transaction (`createtransaction`, `freezebalancev2`, …) checks it on the last
  block as the node checks a transaction that is sent, and answers `Error` with the reason
  when the chain would refuse it. `Permission_id` names the permission that will sign, and
  `extra_data` a memo, where java-tron takes them.
- `triggerconstantcontract` and `estimateenergy` without `contract_address` try out a
  deployment: `data` is the code that makes the contract, `constant_result` the code it
  would have.
- `getaccountbalance` answers for the block in `block_identifier`, with the block that
  changed the balance last. Any block but the last one needs the
  [archive of state](state-archive.md). Without `block_identifier` it is the balance of now.
- `getsignweight` and `getapprovedlist` take TronWeb's JSON for transfers of TRX and
  TRC-10 tokens and for contract calls, and any transaction as hexadecimal bytes with
  `0x`.
- `/monitor/getnodeinfo` and `/monitor/getstatsinfo` are java-tron's.

## Final data

What `/walletsolidity` and the gRPC service `WalletSolidity` tell cannot be taken back any
more. They need no setting: the node lays the values from before the blocks that are not
final yet over its latest state. Every answer is of one block, also on a node that makes
blocks. While such a question is answered over HTTP or JSON-RPC, a node that makes no blocks
does not apply the next one. Over gRPC, and on a node that makes blocks, it does, and the
question is answered anew. In these cases there is an error, "solidified state unavailable",
and never the latest state:

- The last final block is more than 128 blocks behind the head. Normally it is about 20
  behind. So many come together only when the network stops confirming blocks.
- What these blocks changed takes more than 256 MiB of memory. Normally it is about 30 MiB,
  held only while someone asks.
- For the first minute after a snapshot is taken over: the node knows what a block changed
  only of the blocks it has applied.
- The heights of the head and of the last final block cannot be read or do not fit each
  other, or a block was written only in part. The node says so until it is repaired.

The state at an older block is told by the [archive](state-archive.md).

## Many reads in one request

`POST /wallet/bulk` takes a list of 1 to 64 calls and answers them in the same order.
It saves the round trips of a program that asks for many things at once.

```sh
curl -s -X POST http://127.0.0.1:8091/wallet/bulk \
  -H 'Content-Type: application/json' \
  -d '[{"path": "/wallet/getnowblock", "body": {}},
       {"path": "/wallet/getaccount", "body": {"address": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t", "visible": true}}]'
# [{"status": 200, "body": {…}}, {"status": 200, "body": {…}}]
```

The calls run one after another, not at one moment: a new block may come between two
of them. A call that fails has `error` in place of `body`, and the others are answered
all the same. The request may have 1 MiB, the answers 16 MiB together. Allowed are
the common reads: blocks, transactions and their results, accounts, resources,
delegations, contracts, `triggerconstantcontract`, witnesses, rewards, prices and chain
parameters.

## gRPC

The services are java-tron's `Wallet`, `WalletSolidity` and `Database`; clients
and stubs made for java-tron work as they are. `Wallet` answers from the last block,
`WalletSolidity` from the last final one. The definitions are in
`crates/tron-proto/vendored/java-tron`:

```sh
grpcurl -plaintext \
  -import-path crates/tron-proto/vendored/java-tron -proto api/api.proto \
  -d '{}' 127.0.0.1:50052 protocol.Wallet/GetNowBlock
```

The [stream of blocks](firehose.md) is served on the same port when it is switched on.

## JSON-RPC

`POST /jsonrpc`, as in java-tron, or `POST /`. Gas means Energy, and amounts are in sun.
Up to 100 calls may come in one request, as a list. A request may have 4 MiB. The answers to
a list may have 25 MiB together: the call that would pass this and all after it get the error
-32003 in place of an answer. These errors are not counted, so that the whole may be somewhat
longer.

```sh
curl -s -X POST http://127.0.0.1:8546 -H 'Content-Type: application/json' \
  -d '{"jsonrpc": "2.0", "id": 1, "method": "eth_call", "params": [
        {"to": "0xa614f803b6fd780986a42c78ec9c7f77e6ded13c", "data": "0x313ce567"}, "latest"]}'
# {"id":1,"jsonrpc":"2.0","result":"0x0000000000000000000000000000000000000000000000000000000000000006"}
```

`eth_call`, `eth_getBalance`, `eth_getCode` and `eth_getStorageAt` read the last block and
refuse any other than `latest`, as java-tron does; for earlier ones there is the
[archive](state-archive.md). There is one exception, java-tron's too: `eth_call` also takes
an object, `{"blockNumber": "0x1"}` or `{"blockHash": "0x…"}`. The block it names has only to
exist, and the call runs on the last block all the same. `eth_estimateGas` takes a block as a
second parameter by the same rules; java-tron has no such parameter. Methods that give a
block, its transactions or logs take a number, `latest`, `finalized` or `earliest`.

An answer is always of one block. What transactions did, that is receipts, logs and the
Energy used, is kept of the blocks of the chain alone. A block of another branch can be read by
its hash: its `gasUsed` and the `gas` of its transactions are `0x0`, and for its receipts and
logs there is the error 4444. `eth_getLogs` tells of every block of its range or gives an error:
4444 when results of one have been deleted or never were kept. For the last block without results
it is -32000, "TransactionList size mismatch", if there are results of the block before it, and
4444 if there are none of that one either. `eth_getTransactionReceipt` has no error for it: it
gives `null` when the results of the block cannot be told, as for a transaction of no block. An
answer the chain changes its branch in is made anew, and after four times it is the error -32000
"the chain is changing its branch, ask again". Old databases keep results by transaction, which do
not say of which block they are: they are used for final blocks only.

A block is seen when its state is committed, by all methods of JSON-RPC, HTTP and gRPC at once and
before anybody is told of it. Until then there is nothing of it, by its number, its hash or its
transactions, and the last block is the one before. When the chain changes its branch, it ends for
a moment with the block both branches have, and the blocks of the new one come one by one.

`eth_getFilterChanges` gives the logs of the blocks since the last question. When the
chain has changed its branch, the logs of the blocks that are gone come once more with
`"removed": true`, before those of the new blocks. A filter made with `blockHash` stays with that
block: it tells when the block leaves the chain and when it comes back, and nothing of another
block of the same height. When results of a block have been deleted before they were asked for,
the answer is the error 4444, and nothing counts as told. Nor does an answer that is refused with
-32003 because it is too large.

`eth_syncing` gives as `startingBlock` what java-tron does, the last block less the layers its
store holds in memory: the block the node started with, and later one or two blocks below the
last final one. Layers java-tron adds for pending transactions are not counted.

A WebSocket at `/ws` serves `eth_subscribe` for `newHeads`, `logs`,
`newPendingTransactions` and `syncing`.

All methods of java-tron are there. These come in addition:

| Methods | What they are for |
| --- | --- |
| `debug_traceCall`, `debug_traceTransaction`, `debug_traceBlockByNumber`, `debug_traceBlockByHash` | [Traces](#traces) as geth gives them |
| `trace_call`, `trace_transaction`, `trace_block` | The tree of calls as Parity gives it |
| `eth_simulateV1`, `tron_simulateBundle`, `tron_fork…` | [Simulation](simulation.md): chains of calls and forks in memory |
| `txpool_status`, `txpool_content`, `txpool_inspect` | Pending transactions |
| `eth_newPendingTransactionFilter` | For libraries that ask for it. The filter never reports a transaction, `eth_getFilterChanges` always gives an empty list. Pending transactions are told by `eth_subscribe` |
| `eth_feeHistory`, `eth_getProof` | For libraries that ask for them. Fees are zero, and the proof has the values but no proof: TRON's blocks have no hash of the state |
| `decodeContractData`, `decodeEventLog` | Input data or an event in words, by the ABI kept on chain |
| `estimateEnergy` | As `/wallet/estimateenergy` |
| `getAccount`, `getNowBlock`, `getContract` … | The methods of the HTTP interface under their gRPC names |

`eth_call`, `eth_estimateGas` and the traces work without `[vm] support_constant`. One
call may use `[rpc] eth_call_gas_cap` of Energy, 50,000,000 by default, and not more than
`[vm] max_energy_limit_for_constant`. In `eth_getLogs` the last block may be
up to 5,000 above the first, which makes 5,001 blocks, and it gives up to 10,000 logs at a time. `eth_estimateGas` gives the Energy a call used, `0x0` for a transfer of
TRX, and with `[vm] estimate_energy` the Energy it needs. Receipts and logs need
`[index] enable = true`; without it, and for [deleted blocks](block-history.md), the answer
is the error 4444.

The node works on as many answers of HTTP, gRPC and JSON-RPC at once as half of
`[limits] tokio_max_blocking_threads`, 32 by default; further requests wait. Of
`eth_getLogs`, `eth_getFilterLogs`, `eth_getFilterChanges` and the searches for shielded
notes four run at a time. The calls of a batch run one after another, and the rest is
dropped when the client leaves.

## Traces

`debug_traceTransaction` runs a contract call again and returns every operation; with
`"tracer": "callTracer"` only the tree of calls.

```sh
curl -s -X POST http://127.0.0.1:8546 -H 'Content-Type: application/json' \
  -d '{"jsonrpc": "2.0", "id": 1, "method": "debug_traceTransaction", "params": [
        "0xTRANSACTION_ID", {"tracer": "callTracer"}]}'
```

What the call did at its time can be seen only on the state of its time. With the
[archive](state-archive.md) the call runs on the state after the block before its own,
and `tracedAtHeight` in the answer names that block; what earlier transactions of the
same block did is not in it. Without the archive it runs on today's state, and
`tracedAtHeight` is `null`. `trace_transaction` and `trace_block` say the same in each frame.
Which state it is, is chosen once for all calls of a block. If the earlier one is let go
meanwhile or cannot be read, the answer is an error for the whole block. Today's state moves
on with every block, also between two of the calls.

Only calls of a contract (`TriggerSmartContract`) are traced. `debug_traceBlockByNumber` and
`debug_traceBlockByHash` have a text in place of the trace of any other transaction, and
`trace_block` leaves it out. A stored transaction that cannot be read is an error for the whole
`trace_block`; the two others have the reason in its place.

`disableStack`, `disableMemory` and `disableStorage` make the answer smaller.
`debug_traceCall` and `trace_call` do the same for a call that was never sent, always on
the last state.

## Account history

Transactions and transfers of an address, in the format of TronGrid's `/v1`. Off by
default:

```toml
[index]
enable = true
scope = "trc20"
```

| `scope` | What is kept |
| --- | --- |
| `native` | Transactions of the account: TRX, TRC-10 and all others it has signed |
| `trc20` | Also transfers of TRC-20 and TRC-721 tokens, and internal transactions |
| `all` | Also every event of every contract |

| `GET` on the HTTP port | |
| --- | --- |
| `/v1/accounts/ADDRESS/transactions` | Transactions |
| `/v1/accounts/ADDRESS/transactions/trc20` | Transfers of TRC-20 tokens |
| `/v1/accounts/ADDRESS/transactions/trc721` | Transfers of TRC-721 tokens (not in TronGrid) |
| `/v1/accounts/ADDRESS/transactions/internal` | Internal transactions (not in TronGrid) |
| `/v1/contracts/ADDRESS/events` | Events of a contract; needs `scope = "all"` |

```sh
curl -s 'http://127.0.0.1:8091/v1/accounts/ADDRESS/transactions/trc20?limit=2&only_confirmed=true&contract_address=TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t'
```

| Parameter | |
| --- | --- |
| `limit` | Rows on a page: 20 if not given, up to 200 |
| `fingerprint` | The next page: the value from `meta` of the page before |
| `order_by` | `block_timestamp,desc` (default) or `block_timestamp,asc` |
| `min_timestamp`, `max_timestamp` | Milliseconds; for events `min_block_timestamp`, `max_block_timestamp` |
| `only_from`, `only_to` | Sent or received only |
| `only_confirmed`, `only_unconfirmed` | Final blocks only, or only those not final yet |
| `contract_address` | One token |
| `event_name`, `topic0`, `block_number` | For events. A name is found only if the contract's ABI is on chain; `topic0` always works |

The blocks that were there before the index was switched on are added in the
background, the newest first, and the history can be read meanwhile:
`meta.backfill.complete` says whether it is whole, `indexed_from` from which block on it
is. Names and decimals of tokens are asked from their contracts, which needs
`[vm] support_constant = true`.

A transaction or an event is told with what its own block has. `data_unavailable` says that
this is not there: it was deleted, or the block was replaced a moment ago and the index has
not followed yet.

The index may be deleted at any time (`<data_dir>/index`); the node builds it again from
the blocks it has. A node started from a Lite snapshot has no results of older
transactions, so token transfers and internal transactions begin with the blocks it has
applied itself.

## ERC-4337

The node can be a bundler: it takes user operations, checks them and sends them in
bundles to an EntryPoint contract with its own key. TRON has no EntryPoint that everyone
uses, so deploy one and name it.

```toml
[bundler]
enable = true
entry_points = ["0x0000000071727De22E5E9d8BAf0edAc6f37da032"]
key_env = "TRON_BUNDLER_KEY"
```

The account of the key pays for the bundles and needs TRX or Energy.

| Method | |
| --- | --- |
| `eth_supportedEntryPoints` | The addresses from the config |
| `eth_sendUserOperation` | Checks the operation by a trial run, takes it and returns its hash. A refusal carries the reason of the EntryPoint, such as `AA24 signature error` |
| `eth_estimateUserOperationGas` | The limits an operation needs, found by trial runs |
| `eth_getUserOperationByHash`, `eth_getUserOperationReceipt` | The operation and its result; `null` until it is in a block |
| `debug_bundler_…` | For tests: sending a bundle at once, reading and clearing the waiting operations |

Waiting operations are kept in memory and sent every two seconds, or with
`bundling_mode = "manual"` on `debug_bundler_sendBundleNow`. The rules of ERC-7562 for
the validation phase are applied; `enforce_validation_rules = false` turns them off.

## Differences from java-tron

Compared with java-tron 4.8.3 in December 2026. The meaning of the answers is the same;
what differs is listed here.

**HTTP**

- An error has a number, `code`, beside `Error`. The words are java-tron's where the check of
  a contract refuses; about proposals, smart contracts and the request itself they may be the
  node's own.
- Why a contract's run failed is told in java-tron's words, in `resMessage` and in a constant
  call. The node's own are those of a call stopped by the clock, of a precompiled contract
  that reads or writes outside of an array, and of one whose answer is beyond the memory limit.
- A number may come as text, in JSON (`"amount": "1"`) and in a form; java-tron refuses it.
- `estimateenergy` tells `energy_breakdown` as well. A constant call goes by `fee_limit` when
  it has one, and needs no `owner_address` where it names a contract.
- Lists that are maps in the definition, such as the tokens of an account and the
  parameters of a proposal, are sorted by key; java-tron gives them in the order of its map.
- `internal_transactions` has the calls, creations and destructions. java-tron can also have a
  row for each operation of a contract with its stake and votes: in the answer of a constant
  call always, in stored results with `vm.saveFeaturedInternalTx`, which is off by default.
- `hash` of an internal transaction is java-tron's for transactions applied by this version
  or a later one. Rows stored before have the id of their transaction there.
- `getaccountbalance` names the first block of the archive when the balance was changed
  before it.
- `getnodeinfo` has the blocks, the connections and the version, not the machine and the
  rest of the configuration. Of a peer it has the address and which side still needs blocks
  of the other. `port` is the peer's; java-tron gives the port of the node that is asked.
- `/walletsolidity` refuses what looks into the state when the last final block is more than
  128 blocks behind, see [Final data](#final-data).
- Not there: `/walletpbft/*`, the reads of shielded notes under `/walletsolidity`, and the
  methods for shielded TRC-20 transfers except the ones that derive keys. All but the first
  are there over gRPC.
- `listnodes` gives every node that discovery knows, java-tron those it could connect to.
- `getblockbalance` knows only the blocks of a database taken over from a java-tron that
  kept them (`storage.balance.history.lookup`, off by default there); the node itself does
  not record the changes of balances.

**gRPC**

- What is said of HTTP above holds here too, if the method is there.
- `WalletSolidity` is on the same port as `Wallet`. java-tron has it on ports of its own,
  one for final blocks and one for PBFT.
- Not there: `Monitor`, which java-tron has only with `node.metricsEnable`. The figures are
  at `/monitor/getstatsinfo` and in the [metrics](running.md#ports).
- The methods for shielded transfers always work; java-tron has them switched off unless
  `node.allowShieldedTransactionApi` is set.

**JSON-RPC**

- java-tron answers JSON-RPC also at a port of its own for final blocks and at one for
  PBFT. They are not there.
- An address may be written as `T…` too, and `eth_estimateGas` takes `latest` as a second
  parameter.
- `eth_getTransactionCount` and `parity_nextNonce` give `0x0`, and `eth_sendRawTransaction`
  sends a signed TRON transaction, where java-tron refuses all three.
- When a change of branch fails and the old blocks stay, a log filter gives their logs
  again after it has taken them back; in java-tron they stay taken back.
- `buildTransaction` does not run a function that only reads. java-tron does, and refuses if
  the function fails; the transaction it gives is the same, with an empty `ret` and without
  the function's result.
- `web3_clientVersion` names this node.
