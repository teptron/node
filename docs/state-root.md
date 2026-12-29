# Hash of the state

Do two nodes hold the same state? TRON itself has no answer: the headers of its blocks
carry no hash of the state, so a node can go wrong and nobody notices. This node can
compute such a hash, 32 bytes for all accounts, contracts, storage and settings of the
chain. Two nodes that give the same hash for the same block have the same state, whatever
snapshot each of them started from, and whether it executed the blocks or took them from a
[neighbour](cluster.md). What counts as the same is said [below](#what-is-compared).

From the same hash the node proves single values: this account held this much, or this
account did not exist. The proof is checked without the node.

It is off by default, and the chain does not depend on it: it is computed beside the
node's work and cannot hold it up.

- [Switch it on](#switch-it-on)
- [Comparing two nodes](#comparing-two-nodes)
- [What is compared](#what-is-compared)
- [Proof of a value](#proof-of-a-value)
- [Good to know](#good-to-know)

## Switch it on

```toml
[index]
enable = true

[index.commitment]
enabled = true
```

The node goes through its whole state once, in the background, while it takes blocks as
ever: 19 minutes for the 218 million rows of Nile (December 2026), on a machine busy with
other work. That was measured with format 4 of the hash; for the present one, format 6, it has
not been measured yet. A node that is catching up with the chain begins with it when it has caught
up. From then on the hash follows the chain: every 20 blocks the node adds what they have
changed, as a rule in 0.1 to 0.4 seconds on the same machine.

A stop does no harm: the hash goes on from where it was. The whole state is gone through
again only when

- the hash is more than a day behind, 28,800 blocks;
- the node no longer knows what the blocks since have changed. With
  [short history](block-history.md) `undo_retain_blocks` says how many of them it knows;
- the first pass itself was interrupted;
- the node was stopped while it added the changes of many blocks, and cannot tell any more what
  the state was after the last of them. It can when it is started again on the same chain and
  is not more than 200 blocks past that one;
- the block of the hash is not on the node's chain, because the node was given another
  database;
- a new version of the node computes or keeps the hash in another way. What an earlier one
  left, whole or half done, is deleted.

While the node waits for that, because it is still catching up, the hash it has can be asked
for, unless it was stopped while it added the changes of many blocks: then there is none until
that is ended or made anew. Once it goes through its state there is none until it is done.

If the hash cannot go on right after such a pass either, or the pass failed, the next one is
begun only when the chain is 1,200 blocks further, about an hour. If that did not help, the
node waits twice as long each time, up to a day of blocks; the wait is an hour again as soon as
the hash has gone on. So a node that never knows what its blocks changed does not read its
state without end. The log names the block from which it will try again.

## Comparing two nodes

```sh
curl -s http://127.0.0.1:8091/v1/commitment/root
```

```json
{"data":{"block":"0x00000000000007bcdd07b5e7c151d04a8bd6d26b352db7023bacb9ed8e2b75ee","height":1980,"root":"0x3bb302c68141b861924e99067e201a89b43cd3ab2d4c49cdcf9527bbbd475a70","rows":462},"success":true}
```

`root` is the hash of the state after block `height`, `block` is the id of that block and
`rows` the number of rows the hash is of. It is always a final block, and one whose number
divides by 20. Ask two nodes of the same network and of the same version. If one of them is a
step ahead, ask it for the earlier block: `/v1/commitment/root?height=1980`.

A node keeps the hashes it has made for a day of blocks, 28,800. It does not have one for
every twentieth block: one that catches up goes over many blocks at once and has the hash of
the last of them only, and a pass over the whole state begins the list anew. For a block
without a hash the answer is 404. `GET /v1/commitment/roots` lists the blocks that have one:

```json
{"data":{"heights":[1900,1920,1980]},"success":true}
```

Two nodes are compared at a block that both list. This finds the last such block and asks
both for its hash:

```bash
A=http://127.0.0.1:8091 B=http://192.0.2.7:8091
heights() { curl -s "$1/v1/commitment/roots" | jq '.data.heights[]?' | sort; }
height=$(comm -12 <(heights $A) <(heights $B) | sort -n | tail -1)
if [ -z "$height" ]; then
  echo "no block that both have a hash for"
else
  curl -s "$A/v1/commitment/root?height=$height"
  curl -s "$B/v1/commitment/root?height=$height"
fi
```

If there is none, ask again some minutes later: two nodes that are at the end of the chain
both make the hash of each twentieth block.

Look at `block` first, and then at `root`:

- **Different blocks:** the nodes are on different chains at this height. The hashes say
  nothing about each other.
- **The same block, the same hash:** the states are the same.
- **The same block, different hashes:** something in the states differs, be it only the way it
  is [written down](#what-is-compared). Ask both for the [proof](#proof-of-a-value) of accounts
  or storage you suspect; where `value_hash` differs, you have found it.

`GET /v1/commitment/status` tells how far the hash is behind: `head`, `last_final`, and in
`tree` the same as above. While the node goes through its whole state `tree` is `null`,
`first_pass` counts the rows, and the other requests answer 503. So they do after a start until
the node has found the block of its hash among the final blocks of its chain, as a rule for a
few seconds.

## What is compared

Every row of the state, by its key and all bytes of its value. A few rows look different on
two nodes with the same state, because of the snapshot a node started from. They are
compared by what they say:

- **The last 128 slots, with and without a block.** They stand in a ring, and where in it the
  next one goes depends on where the node's history began. The ring is compared from that
  place on. This is the row `BLOCK_FILLED_SLOTS_INDEX`; the ring's own row
  `BLOCK_FILLED_SLOTS` is left out.
- **TRC-10 balances.** Each that is not zero is a row of its own here, in `accountasset`. In
  the database that is so for accounts with the mark `asset_optimized`; what such an account
  still has inside goes before its row. An account without the mark has all its balances
  inside, and rows beside it are left over from earlier and do not count. The row of an account
  is compared without these balances and without the mark. Balances by the name of a token, from
  the time before tokens had numbers, stay in it, at its end and by name.
- **Copies of voters' accounts,** kept to compute rewards: without TRC-10 balances.

All else counts as it is written. That matters for four lists in the row of an account: when
each token was last moved, and how much of the free bandwidth of a token was used
(`latest_asset_operation_time`, `free_asset_net_usage`, and both with `V2`; the fields 18, 58,
20 and 59). The order of their entries takes part, and so does whether an entry of zero is
written or left out. An update of the node does not rewrite the rows that are there. So two
nodes can have different hashes though every balance is the same and every block was executed
alike.

Left out are the number of the final block, which follows from the blocks; the version of
the node's own database; and the index of blocks, for nodes keep different numbers of them.

The blocks themselves, their transactions and results, account history and the archive are
not part of the state.

## Proof of a value

```sh
# an account
curl -s 'http://127.0.0.1:8091/v1/commitment/proof?account=TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t'
# a slot of a contract's storage
curl -s 'http://127.0.0.1:8091/v1/commitment/proof?address=TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t&slot=0x1'
# any row of the database: the name of the store and the key
curl -s 'http://127.0.0.1:8091/v1/commitment/proof?store=code&key=41a614f803b6fd780986a42c78ec9c7f77e6ded13c'
```

The answer, here from a small private network:

```json
{
  "data": {
    "block": "0x00000000000007bcdd07b5e7c151d04a8bd6d26b352db7023bacb9ed8e2b75ee",
    "height": 1980,
    "included": true,
    "key": "0x41d8fc360c60ee28e85ec14354afe1ad84f1d55b47",
    "leaf_path": "0xcdf1dd82fff050a38510b34f83d678c8b120bb90c5ac8da0186dde91e46aa207",
    "root": "0x3bb302c68141b861924e99067e201a89b43cd3ab2d4c49cdcf9527bbbd475a70",
    "siblings": [
      "0x5570a553ffea16a60e65abd4c0ef31a3a5783bfc3c9b61435f05e577a708df47",
      "0x9c81c09bb2d71a09b65f0ea6d2bf590f37ae22bb571c19bac7af7068450d6b12",
      "0xaf350d92e0b0c5777f86266ea8a5d28fc438fd8fdf4c5407a64408551337395e",
      "0xe01e1700a9e2fc0a5c8c10bb42345f530f7364cb32a681ee22218d453d8cc710",
      "0xa6c9c3168e9de129f70a22f779fa2ae9b9e709b25b583daf05e72293bda8c53d",
      "0x6161591b1f37abc8192510a14a90a943a41bc72aec42c189feb2d397980241e3",
      "0xa9b2393efe72f6db137c34dfe6b9c4ad277d712ed8a03e3f4efc51e61d15eace",
      "0x494d0c5c481bd257b9f6c3ce4e429c23564813df3caca771b68e2ea768538316",
      "0x4f46cde4dea42f7a753965819b7e81867037978d4e8f58059c4bc15d33ded309",
      "0x17140617cdc58f75e262beb0f9a76391ca6d73cb5da7bf84b7dcdc38a25b1dd2"
    ],
    "store": "accounts",
    "value_hash": "0x77aa66ac5b83ad70ccdf3b448e1687ee80c6d72d4ea1c85a9cf63c9e4ec14e42"
  },
  "success": true
}
```

`value_hash` is keccak256 of the row's bytes, apart from the rows
[compared by what they say](#what-is-compared), accounts among them. For a slot these are the 32 bytes that
`eth_getStorageAt` gives, for `code` the code of the contract.

`"included": false` proves that there is no row with this `key`. `value_hash` is missing
then, and `neighbour` names the row that is alone where this one would be, if there is one.

The hash is the root of a tree. A row stands in it at a path of 256 bits: keccak256 of the
store's number, one byte, and the key. The first bit splits all rows in two halves, the next
splits each of these, and so on until a row is alone:

| Rows in a part of the tree | Its hash |
| --- | --- |
| None | 32 zero bytes |
| One | keccak256(`00`, the row's path, keccak256 of its value) |
| More | keccak256(`01`, hash of the left half, hash of the right half) |

`siblings` are the other halves on the way from the root to the row. This checks a proof,
without the node:

```python
from Crypto.Hash import keccak              # pip install pycryptodome

def keccak256(*parts):
    return keccak.new(digest_bits=256, data=b"".join(parts)).digest()

def holds(store, data):
    """store: its number; data: what the node answered in "data"."""
    raw = lambda text: bytes.fromhex(text[2:])
    bits = lambda path: format(int.from_bytes(path, "big"), "0256b")
    path = keccak256(bytes([store]), raw(data["key"]))
    siblings = [raw(s) for s in data["siblings"]]
    if data["included"]:
        node = keccak256(b"\0", path, raw(data["value_hash"]))
    elif "neighbour" in data:               # another row is alone there
        other = raw(data["neighbour"]["leaf_path"])
        if other == path or bits(other)[:len(siblings)] != bits(path)[:len(siblings)]:
            return False
        node = keccak256(b"\0", other, raw(data["neighbour"]["value_hash"]))
    else:
        node = bytes(32)                    # nothing is there
    for bit, sibling in reversed(list(zip(bits(path), siblings))):
        node = keccak256(b"\1", sibling, node) if bit == "1" else keccak256(b"\1", node, sibling)
    return node == raw(data["root"])
```

The stores by name and number:

`accounts` 0, `witnesses` 1, `votes` 2, `delegation` 3, `delegatedresources` 4, `dynprops` 5,
`proposals` 6, `nameindex` 7, `idindex` 8, `assetv1` 9, `assetv2` 10, `contracts` 11, `abi` 12,
`exchangev1` 13, `exchangev2` 14, `marketorders` 15, `nullifiers` 16, `merkletrees` 17,
`code` 18, `storagerow` 19, `contractstate` 20, `witnessschedule` 22,
`delegatedresourceaccountindex` 23, `marketaccount` 24, `accountasset` 25.

### A slot of a contract

A slot has one key of 32 bytes. Since the chain has optimized the storage of contracts
(`ALLOW_OPTIMIZE_TVM_STORAGE` or `ALLOW_OPTIMIZE_TVM_STORAGE_KEY` among its settings) it can
also lie under a newer key of 48 bytes, and that one is read first. The answer is about the
key that has the row or, if none has, about the first. When it takes a second key to be
sure, `not_under` proves that there is nothing under that one:

```json
"not_under":[{"key":"0x…", "leaf_path":"0x…", "siblings":["0x…"]}]
```

It is checked like the rest, with `"included": false` and the same `root`.

The keys are made of the contract's address, the row of the contract and the slot. The node
has that row as it is now, and the hash is of a state some blocks back. If the contract or
the settings have changed since, the answer is 503: ask again in a minute, or name the row by
`store=storagerow&key=…`. An address that had no contract then is answered with 404.

## Good to know

- A proof ties a value to a hash, not to TRON: the blocks do not carry the hash. Take the
  hash from a node you trust, or compare it on several.
- Proofs are made for the latest hash only, not for the earlier ones that can be asked for.
- The data lies in `<data_dir>/commitment`, about 60 bytes a row: 13 GB for Nile. While the node goes through its state,
  that directory holds about 70 bytes a row more.
- If you put another database in the place of the node's by hand, delete
  `<data_dir>/commitment` too. The node finds out by itself when the chain is another one, but
  not when the same chain is written down differently. `import-snapshot` deletes it.
- When it is off, the four requests answer 501.
- A private network begun with an earlier version of the node: each node adds the settings
  of java-tron it did not have at its next start, and its hash changes with them. Start all
  the nodes with the new version before you compare them. A node that is set up from block 0
  with the new version still has another hash than those, for they keep a few settings that
  are not written any more.
