# State in the past

What did this account hold at block 83,000,000? What would this contract have answered
then? An ordinary node cannot tell: it knows the state of the last block and of the
[last final one](api.md#final-data), and nothing of the ones before. With the archive this node answers for every block it has recorded, as
fast as for the last one. It is off by default.

- [Switch it on](#switch-it-on)
- [How much room it takes](#how-much-room-it-takes)
- [Asking](#asking)
- [What else uses it](#what-else-uses-it)
- [Good to know](#good-to-know)

## Switch it on

```toml
[index]
enable = true

[index.archive]
enabled = true
mode = "rolling"
retain_blocks = 2592000
```

| Key | Meaning |
| --- | --- |
| `mode` | `rolling` keeps the last `retain_blocks` blocks; `full` deletes nothing |
| `retain_blocks` | For `rolling`: 2,592,000 blocks are 90 days |

**The archive begins with the block at which it is switched on.** What was before cannot be
brought back later, so switch it on in time.

For calls of contracts set `[vm] support_constant = true` as well.

## How much room it takes

The archive has a line for every value that a block has changed, so it grows with what
happens on the chain, not with the number of blocks alone. On Nile it took 2.4 GB for
272,000 blocks, 0.26 GB a day. For mainnet reckon with 8 to 15 GB a day; this is an
estimate, so watch the disk in the first days.

| Kept | Mainnet, estimate |
| --- | --- |
| 7 days, `retain_blocks = 201600` | 60 to 100 GB |
| 30 days, `864000` | 250 to 450 GB |
| 90 days, `2592000` | 0.8 to 1.3 TB |

It lies in `<data_dir>/archive`.

## Asking

On the HTTP port. `block` is the number of the block; the answer is the state after it.

| Request | |
| --- | --- |
| `GET /v1/archive/coverage` | From which block to which the archive goes |
| `GET /v1/archive/account?address=…&block=…` | As `getaccount` |
| `GET /v1/archive/accountresource?address=…&block=…` | As `getaccountresource`, with the limits of that time |
| `GET /v1/archive/storage?address=…&slot=…&block=…` | One slot of a contract's storage |
| `POST /v1/archive/triggerconstantcontract` | As `triggerconstantcontract`, with `block` in the body |

```sh
curl -s http://127.0.0.1:8091/v1/archive/coverage
# {"data":{"base":73667576,"blocks":272450,"head":73940025},"success":true}

curl -s -X POST http://127.0.0.1:8091/v1/archive/triggerconstantcontract \
  -H 'Content-Type: application/json' \
  -d '{"owner_address": "T9yD14Nj9j7xAB4dbGeiX9h8unkKHxuWwb",
       "contract_address": "TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t",
       "function_selector": "totalSupply()", "visible": true, "block": 88900000}'
```

- The answer of the usual method is in `data`. `visible=true` gives addresses as `T…`.
- The reads take their parameters by `POST` in JSON as well.
- A contract sees everything as it was: its storage, the balances, the number and the time
  of the block.
- A block outside the archive is an error 400 that names the blocks there are. 501 means
  that the archive is off.

## What else uses it

- [Traces](api.md#traces): `debug_traceTransaction` runs an old transaction on the state of
  its time.
- [Simulation](simulation.md): a fork of the chain can begin at a past block.

## Good to know

- After a crash, or if the node ran for a while with the archive off, the missing blocks
  are filled in from the records the node keeps for taking blocks back. If the gap is
  longer than these records, the archive starts anew from the current block and writes a
  warning to the log.
- The archive is read only while its last block is the last one of the chain, by height and
  id. After such a gap, or when it could not record a block or follow a change of branch,
  its reads answer with an error until a later block has put it in order.
- An answer is of the state after the asked block, though blocks are applied meanwhile. A read
  waits for that, a second at most in all. If blocks were taken back or deleted while it was
  made, it is made again. What cannot be proven is the error `ask again`, never a value: over
  HTTP it is a 500. If one read of the disk fails, there is no answer either.
- In mode `rolling` old blocks are deleted for good. Choose the window for the oldest
  question you will ask.
- TRON's blocks carry no hash of the state, so there is no proof that an answer is right:
  as with every node, you trust the one you ask. What you can check is whether two nodes
  agree, see [Hash of the state](state-root.md).
