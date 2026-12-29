# Simulation

Try a transaction before you send it. Or ten of them, one after another, on the state of
the last block or of any block in the archive, with other balances, another contract code
or another time. The node runs them in the same virtual machine in which it runs the
blocks of the chain, shows everything that happened, and forgets it: nothing is written to
the database, nothing is sent to the network, no key is needed.

It does for TRON what a fork in Anvil, `vm.warp` in Foundry or a simulation in Tenderly do
for Ethereum.

- [Switch it on](#switch-it-on)
- [The first call](#the-first-call)
- [What can be asked](#what-can-be-asked)
- [What comes back](#what-comes-back)
- [Examples](#examples)
- [A fork that lasts](#a-fork-that-lasts)
- [With Ethereum tools](#with-ethereum-tools)
- [What it does not do](#what-it-does-not-do)
- [Limits](#limits)

## Switch it on

```toml
[index]
enable = true

[index.archive]
enabled = true

[sim]
enabled = true
```

It reads the state through the [archive](state-archive.md) and can go back as far as the
archive does. A fork goes on until its base block is replaced or deleted from the archive; then
its calls are refused, and a new fork is needed. Keep the interface closed to strangers: a simulation is work for the node.

## The first call

```sh
curl -s -X POST http://127.0.0.1:8546 -H 'Content-Type: application/json' -d '{
  "jsonrpc": "2.0", "id": 1, "method": "tron_simulateBundle", "params": [{
    "base": {"block": 88900000},
    "calls": [{
      "from": "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
      "to": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
      "data": "0x313ce567"
    }]
  }]
}'
```

The answer has `returnData` ending in `06`: the token has six decimals.

## What can be asked

The one parameter of `tron_simulateBundle` is a bundle: a base and one or more blocks with
calls. Every call sees what the calls before it have done.

| Field of the bundle | |
| --- | --- |
| `base` | `{"block": N}` for the state after block N; without it the last block |
| `calls`, `overrides` | One block with these calls and changes |
| `blocks` | Several blocks: a list of `{"calls": […], "overrides": {…}}` |
| `trace` | `none`; `callTree`, the tree of calls; `full`, also every operation |
| `returnStateDiff` | `final`, what changed in the end; `perCall`, after every call; `none` |
| `energyCap` | The most Energy one call may use |
| `selfCheck` | `true`: run the first transaction of the block after the base and compare the result with the chain's |

| Field of a call | Also | |
| --- | --- | --- |
| `type` | | `trigger`, a call (the default), or `create`, a new contract |
| `from` | `ownerAddress` | Who calls: any account, no signature is asked for |
| `to` | `contractAddress` | The contract |
| `data` | `input` | Input data with `0x` |
| `initCode`, `name`, `consumeUserResourcePercent` | | For `create` |
| `callValue` | `value` | TRX sent with the call, in sun |
| `tokenId`, `tokenValue` | | A TRC-10 token sent with the call |
| `energy` | `gas` | The Energy the call may use |

`overrides` changes the state before the calls:

| `overrides.accounts.ADDRESS` | |
| --- | --- |
| `balance` | TRX, in sun |
| `code` | The contract's code; without a contract there, one is made |
| `stateDiff` | Single slots of the storage: `{"0xSLOT": "0xVALUE"}`. The slots are those of Solidity |
| `state` | The whole storage; all other slots are empty |
| `trc10` | TRC-10 balances: `{"1002000": "5000000"}` |

`overrides.block` sets `number`, `time` (seconds) and `coinbase`, the producer.

Addresses are written as `T…`, `41…` or `0x…`, numbers as numbers or as strings, decimal or
with `0x`.

## What comes back

Here five units of a token are sent on a small private network; long values are cut:

```json
{"basis": {"baseBlock": 1299, "mode": "vm", "granularity": "block-boundary",
           "archiveCoverage": {"base": 0, "head": 1299}, "warnings": []},
 "blocks": [{"number": 1300, "timestampMs": 1798378287000, "energyUsed": 27974,
   "calls": [{"status": "SUCCESS", "returnData": "0x…01", "energyUsed": 27974, "energyPenalty": 0,
              "logs": [{"address": "0x462d…e20d", "topics": ["0xddf2…b3ef", "0x…5b47", "0x…a7a6"], "data": "0x…05"}],
              "internalTransactions": []}]}],
 "stateDiff": {"accounts": [], "code": [], "totalChangedKeys": 3, "storage": [
   {"address": "TGNG…w2Ar", "slot": "0x832f…faf4", "before": "0x…e8d4a51000", "after": "0x…e8d4a50ffb"},
   {"address": "TGNG…w2Ar", "slot": "0xa981…d944", "before": "0x…00", "after": "0x…05"}]},
 "warnings": []}
```

| Field of a call | |
| --- | --- |
| `status` | `SUCCESS`, `REVERT`, `TRANSFER_FAILED`, `HALT`, `ERROR` or `TIMEOUT` |
| `energyUsed`, `energyPenalty` | Energy, and the part of it that TRON adds for busy contracts |
| `logs`, `internalTransactions` | Events; calls and transfers inside |
| `contractAddress` | For `create` |
| `callFrames`, `structLogs` | With `trace` |
| `stateDiff` | With `returnStateDiff: "perCall"`: balances, storage and code before and after |
| `error`, `haltReason` | Why it failed |

`stateDiff.storage` names the contract and the slot, as Solidity counts them, with the value
before and after; an empty slot is zero. `totalChangedKeys` counts every changed row of the
database, among them the node's own count of a contract's Energy. A slot emptied by the
override `state` which the calls have not touched is shown as `key`, the row in the database:
the node does not know its number.

## Examples

**What would have been needed?** A swap has failed for want of tokens or of an allowance.
Take the state before it, name the sender in `from`, give them what they lacked and look at
the tree of calls:

```json
{"base": {"block": 88900000}, "trace": "callTree",
 "overrides": {"accounts": {
   "SENDER": {"balance": "1000000000"},
   "TOKEN": {"stateDiff": {"0xSLOT_OF_THE_ALLOWANCE": "0xffffffffffffffff"}}}},
 "calls": [{"from": "SENDER", "to": "ROUTER", "data": "0x…"}]}
```

**What will it do in 2030?** `block.timestamp` is what you say:

```json
{"overrides": {"block": {"time": 1893456000}},
 "calls": [{"from": "OWNER", "to": "TIMELOCK", "data": "0x…"}]}
```

**Will the new version of a contract work on today's storage?** Put its code in place of
the old one:

```json
{"overrides": {"accounts": {"CONTRACT": {"code": "0x6080…"}}},
 "calls": [{"from": "USER", "to": "CONTRACT", "data": "0x…"}]}
```

## A fork that lasts

A fork keeps its changes from call to call, so an experiment can take many steps, be put
back and tried in another way.

| Method | |
| --- | --- |
| `tron_forkCreate [{"base": {"block": N}}]` | Opens a fork; the answer has its `forkId` |
| `tron_forkCall [forkId, bundle]` | Runs a bundle in it. The changes stay |
| `tron_forkSnapshot [forkId]` | Marks the present state; the answer has its `snapshotId` |
| `tron_forkRevert [forkId, snapshotId]` | Goes back to it |
| `tron_forkStateDiff [forkId]` | Everything that is different from the base |
| `tron_forkList []`, `tron_forkDelete [forkId]` | The open forks; closing one |

A fork lives in the node's memory: it is closed after an hour without a call and when the
node stops. Name a block in `base`. A fork of the last block goes on reading the live state
where you have changed nothing.

## With Ethereum tools

`eth_simulateV1` takes geth's request and gives geth's answer, so viem and similar
libraries work as they are. With `[sim]` on it also takes an earlier block, all of
`stateOverrides` and calls that create contracts.

The bundle is taken over HTTP as well: `POST /v1/sim/bundle` with the bundle as the body.

| In Anvil, Hardhat, Foundry | Here |
| --- | --- |
| `--fork-block-number N`, `vm.createSelectFork` | `base: {"block": N}` |
| `evm_snapshot`, `evm_revert` | `tron_forkSnapshot`, `tron_forkRevert` |
| `hardhat_setBalance`, `…setCode`, `…setStorageAt` | `overrides.accounts`: `balance`, `code`, `stateDiff` |
| `hardhat_impersonateAccount` | Name the account in `from` |
| `vm.warp`, `vm.roll` | `overrides.block`: `time`, `number` |

## What it does not do

- It runs contracts. Other transactions (staking, delegation, plain transfers) are not
  simulated, except where a contract does them.
- It charges no Bandwidth and does not check whether the sender could pay for the Energy.
  `energyUsed` is what the call uses, not what it costs.
- It checks no signatures and permissions.
- A base is the state after a whole block. A transaction from the middle of a block does
  not see those before it in the same block.

For a chain of your own with blocks, accounts and staking take
[memnode](../memnode/README.md).

The same request on the same base gives the same answer, down to the addresses of new
contracts. An account that is a contract cannot be in `from`.

## Limits

| Key of `[sim]` | Default | |
| --- | --- | --- |
| `energy_cap` | 50000000 | Energy of one call |
| `max_calls_per_bundle`, `max_blocks_per_bundle` | 256, 64 | |
| `max_forks`, `fork_ttl_secs` | 8, 3600 | Open forks; how long one stays without a call. The oldest gives way to a new one |
| `max_overlay_keys` | 1000000 | Changed values in one fork |
| `max_state_override_slots` | 10000 | Slots in `state` |
| `max_struct_logs`, `max_struct_log_bytes`, `max_call_frames` | 100000, 134217728, 100000 | Size of a trace. A shortened one says so: `structLogsTruncated`, `callFramesTruncated` |
| `call_timeout_ms` | 0 | Time for one call, 0 for no limit. With a limit the answer may depend on the speed of the machine |
