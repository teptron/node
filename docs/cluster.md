# Cluster

Your own nodes can help each other:

- **A new node copies the state from a neighbour.** Start it with an empty directory and
  no snapshot from the internet. The neighbour keeps working meanwhile.
- **A node that has fallen behind takes ready results.** For every missing block it gets
  the changes the block made to the state and writes them down, instead of executing the
  transactions. When it has caught up, it goes on by itself.

There is no leader and nothing to switch by hand. Every member is a full node: it has its
own connections to the network, checks new blocks itself and gives its own programs the
same [stream of blocks](firehose.md). If its neighbours are away it goes on as any node.

java-tron has nothing of the kind.

- [Two nodes, step by step](#two-nodes-step-by-step)
- [When a member takes blocks](#when-a-member-takes-blocks)
- [Trust](#trust)
- [Changing the version](#changing-the-version)
- [Settings](#settings)
- [Watching it](#watching-it)

## Two nodes, step by step

Members talk over TLS, and each side shows a certificate. Make a small authority of your
own and one certificate for each node, with the names under which the others will reach
them:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
  -subj "/CN=my-nodes" -keyout ca.key -out ca.pem

for name in node-a node-b; do
  openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
    -subj "/CN=$name" -keyout $name.key -out $name.csr
  printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth,clientAuth\n' $name > $name.ext
  openssl x509 -req -in $name.csr -CA ca.pem -CAkey ca.key -CAcreateserial \
    -days 3650 -extfile $name.ext -out $name.pem
  echo $name $(openssl x509 -in $name.pem -outform DER | sha256sum | cut -d' ' -f1)
done
```

The last line of the loop prints the fingerprint of each certificate: the other node will
name it. Give every node `ca.pem`, its own `.pem` and its own `.key`. Keep `ca.key` away
from both.

Node A, which has a database already:

```toml
[index]
enable = true

[index.firehose]
enable = true

[assist]
enable = true
trusted_cluster = true
node_id = "node-a"
listen = "0.0.0.0:51054"
certificate_file = "/etc/tron/cluster/node-a.pem"
private_key_file = "/etc/tron/cluster/node-a.key"
client_ca_file = "/etc/tron/cluster/ca.pem"

[[assist.peers]]
id = "node-b"
certificate_sha256 = "FINGERPRINT_OF_NODE_B"
```

Node B, with an empty directory:

```toml
# [index], [index.firehose] and [storage] as above

[assist]
enable = true
trusted_cluster = true
node_id = "node-b"
certificate_file = "/etc/tron/cluster/node-b.pem"
private_key_file = "/etc/tron/cluster/node-b.key"
client_ca_file = "/etc/tron/cluster/ca.pem"

[[assist.peers]]
id = "node-a"
certificate_sha256 = "FINGERPRINT_OF_NODE_A"
endpoint = "https://10.0.0.1:51054"
tls_domain = "node-a"
server_ca_file = "/etc/tron/cluster/ca.pem"
```

One connection is enough, whoever opens it: here B calls A, so A needs no `endpoint` and B
no `listen`. A third node gets a `[[assist.peers]]` of its own on both others. Run one
version of the node on all of them.

Start B. Node A marks a copy of its database, and when the block at which it was made is
final, about a minute later, B fetches it, checks every file and goes on from that block. An
interrupted copy is continued after a restart. A directory that already has a database is
never overwritten.

On any network but mainnet the empty node has to be told the id of block 0:
`bootstrap_genesis = "0000000000000000d698d4192c56cb6be724a558448e2684802de4d6cd8690dc"`
for Nile.

## When a member takes blocks

A member begins when a neighbour's final block is more than three blocks above its own last
one at three looks in a row, a second apart. After a start, and after every change, it first
goes on by itself for 30 seconds. It takes final blocks only, so nothing it has taken is ever
taken back. At the neighbour's last final block it stops and goes on by itself.

With several neighbours it asks the one whose final block is the highest, and changes to
another when that one goes silent.

Blocks are asked for one at a time, so the speed depends on the connection. Between two
countries we have measured a few blocks a second: enough to catch up with a chain that
makes one block in three seconds, and less than a machine with a fast processor reaches by
executing.

A member keeps the changes of its last 10,000 final blocks for the others, about eight
hours. One that has been away for longer catches up in the ordinary way. If the ordinary way
is too long as well, start it with an empty directory.

## Trust

A member believes the results of another member. It does check, before every block it
takes, that the values the block replaces are the same on both nodes; of the record of the
last 128 slots, only how many of them had a block. If they are not the same, it refuses the
block, reports the critical event `node_cluster_state_mismatch` and executes blocks itself
for at least ten minutes. So two nodes with different states find it out, but a neighbour
that lies is not found out by this. Put only your own nodes into a cluster.

An account from a snapshot can have a TRC-10 balance inside that is not in a row of its own
yet. A member does not take a block that changes such an account, or the balance would be
lost. It executes blocks itself for the same ten minutes, which puts the balance into its
row, and says so in the log. That is no fault and no critical event.

A member that gives blocks as well keeps a record of every block, and each record names the one
before it. A block that does not go on from its own records is refused before anything of it is
written, and the member executes blocks itself for the same ten minutes. The log says so.

A caller gets in only with a certificate that is signed by `client_ca_file` and named by its
fingerprint in `[[assist.peers]]`.

## Changing the version

Members take blocks from each other only when their versions write the state and the records
in the same way. The name of that way is the profile of the journal in `assisted-sync/`. It
changed from v3 to v4 when the lists inside an account began to keep the order java-tron
gives them. Members of different profiles go on, each by itself, and give each other nothing.

Change all members, one after the other or at once:

1. Stop the node.
2. Look into `assisted-sync/` of its data directory. If there is an `incoming.pb` or a
   `rewind.json`, the node was stopped in the middle of a change. Start the **old** version
   once more, wait until the file is gone, and stop it again. The new version refuses to
   start before that, names the file and touches nothing.
   [An unfinished change](#an-unfinished-change) tells of the other cases.
3. If the first copy of a new member is still under way (`bootstrap/`), finish it with the old
   version, or begin it anew with the new one: a new value of `bootstrap_reset_token`.
4. Copy the whole data directory while the node is stopped: the database, `assisted-sync/`
   and all the rest, in one piece.
5. Start the new version.

With `trusted_cluster = true` the node throws the old records away and records again from its
last block. Until they are 10,000 blocks again, a member that has been away for longer than
they reach catches up in the ordinary way.

Without `trusted_cluster` the old journal is not opened, and the node does not start:
"replication journal belongs to another network/profile". After step 4 move `assisted-sync/`
out of the data directory and keep it: the node begins a new journal at its last block, and
its neighbours can take from it only the blocks above that one. So change the member that
gives first, and stop a receiver only when its own last block is not below the one at which
the giver was stopped. A receiver below it is told `HISTORY_GAP` and needs a new copy of the
state: start it with an empty directory.

The accounts that were written while the members ran different versions can have their lists in
different orders. Such a member reports `node_cluster_state_mismatch` when it is given a block
that changes one of them, and executes blocks itself. Start it once with an empty directory: it
copies the state from its neighbour.

To go back, stop all members and put the whole copy of step 4 back on each. Do not put back
`assisted-sync/` or the database alone: the one would not continue the other.

### An unfinished change

`incoming.pb` and `rewind.json` in `assisted-sync/` are there only while a block of a neighbour
is written or the node goes back to another branch. If the node was stopped just then, the next
start of the same version finishes it by itself. Every other start is refused before a database
is opened, with the path of the file and the reason, and writes nothing:

- another version began the change: start that version once more, as in step 2;
- assisted sync is off (`[assist] enable = false`): nothing would finish the change. Start the
  node once with it on, and switch it off when the file is gone;
- `donor.json` is missing or cannot be read, so nobody can tell which version began the change:
  put back the whole copy of the data directory, or start with an empty one.

A start that would finish the change refuses too, with the database open and before a block is taken
or taken back, if the file cannot be read or does not fit the state. `incoming.pb` must be of the last
block or the next one, `rewind.json` of the last blocks, and the block that the change goes on from
must be there whole. If only its name in the index is lost, the start puts it back, and it stores
the block of an import whose state is there: the file proves both. For a block lost further down it
may refuse after that, before the repair changes anything:

- it could not be read: start again. If it stays so, look for a fault of the disk;
- it is damaged or of another block, or the block it goes on from or one below that is lost: put back
  the whole copy of the data directory, or start with an empty one. Do not remove the file by hand:
  only it tells how far the change had come.

Every undo record is checked before a block is taken back by it: it must lead to the very block below. It does not name
its own block, so the record of another block with the same parent cannot be told from the right one. This version never
leaves such a record. A node that took blocks from a neighbour with an earlier version may have one among its last
blocks. If yours did, start it once with an empty directory before you rely on it.

The commands that open the database of a stopped node or copy it out of its directory
(`import-snapshot`, `export-snapshot`, `replay`, `dump-state`, `admin compact`, `admin db lite`
and the like) refuse in the same way. An import with `--force` replaces `assisted-sync/` with
the rest. That is about its destination: a source whose stores belong to a data directory with
an unfinished change is refused with `--force` too, and stays as it is. `admin db copy` and `admin db move` take a directory as it is: give them the whole data
directory, not `database/` alone.

## Settings

The cluster needs `[index]`, `[index.firehose]` and a
node that makes no blocks itself (no `[witness]`). A new node can copy a database only with
RocksDB.

| Key of `[assist]` | Default | Meaning |
| --- | --- | --- |
| `node_id` | | The name of this node: letters, digits, `-` and `_` |
| `listen` | | Address and port for the others |
| `certificate_file`, `private_key_file` | | The certificate of this node and its key |
| `client_ca_file` | | The authority of the certificates of those who call |
| `retain_blocks` | 10000 | For how many final blocks the changes are kept for the others. `0`: this member only takes and gives nothing |
| `compression` | `"low"` | How they are packed on disk: `none`, `low` or `high` |
| `automatic` | true | `false`: never take blocks from the others |
| `enter_after_blocks`, `enter_after_checks`, `cooldown_seconds` | 3, 3, 30 | When a member begins to take |
| `bootstrap` | true | An empty node copies the state from a neighbour |
| `bootstrap_genesis` | mainnet | The id of block 0 of another network |
| `bootstrap_reset_token` | | A new value here throws an unfinished copy away and begins anew |
| `max_block_bytes`, `max_snapshot_bytes` | 64 MiB, 1 TiB | The largest block and the largest copy it accepts |

| Key of `[[assist.peers]]` | Meaning |
| --- | --- |
| `id` | The `node_id` of the other node |
| `certificate_sha256` | The fingerprint of its certificate |
| `endpoint` | Where to call it: `https://HOST:PORT`. Without it this node waits to be called |
| `tls_domain` | The name in its certificate |
| `server_ca_file` | The authority that signed it |

Only one copy is made of a node at a time. Its files are links to the files of the running
database, so it takes almost no space at first. It is deleted when it has been fetched, or
when nobody has asked for it for five minutes.

## Watching it

In [`/metrics`](running.md#what-to-watch):

| Metric | |
| --- | --- |
| `tron_node_cluster_known_peers`, `tron_node_cluster_peer_connections` | Members in the settings; members connected now |
| `tron_node_processing_assisted` | 1 while blocks are being taken |
| `tron_node_processing_local_blocks_total`, `tron_node_processing_imported_blocks_total` | Blocks executed here; blocks taken from others |
| `tron_node_processing_source_info` | From whom |

If the connections stay below the known members, look for `assisted dial link closed` in the
log: the reason stands beside it.
