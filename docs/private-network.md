# Private network

A TRON network of your own on one machine: mainnet's rules, prices and limits, and as
much TRX as you want. Wallet libraries and your own services talk to it the way they talk
to mainnet. It runs in real time, with a block every three seconds, real signatures and
real finality.

It is for what needs real processes: a service installed the way it will run, restarts,
lost connections, several nodes. To test a contract take
[memnode](../memnode/README.md) instead: there the test itself decides when a block is
made and what time it has.

- [Make it](#make-it)
- [What is in it](#what-is-in-it)
- [Use it](#use-it)
- [Its files](#its-files)
- [Ports](#ports)
- [Other parameters](#other-parameters)
- [What differs from mainnet](#what-differs-from-mainnet)

## Make it

```sh
cargo build --release --locked -p tron-node --example private-node --features private-network
./target/release/examples/private-node create ./my-network
```

It takes some seconds, all of it on this machine, and says what to start:

```text
Network 2108943843 is made. Start its nodes, each on its own; the producer makes the blocks:

  private-node start /home/me/my-network/producer.toml
      HTTP 127.0.0.1:19100, JSON-RPC 19101, gRPC 19102

  private-node start /home/me/my-network/follower-a.toml
      HTTP 127.0.0.1:19120, JSON-RPC 19121, gRPC 19122

  private-node start /home/me/my-network/follower-b.toml
      HTTP 127.0.0.1:19140, JSON-RPC 19141, gRPC 19142

Accounts with TRX and their keys: /home/me/my-network/accounts.json
```

The producer alone is a whole network. The followers are ordinary full nodes that follow
it; start them when you need more than one node.

| Option of `create` | |
| --- | --- |
| `--ports 19100` | The first port. The network takes ports up to 45 above it |
| `--id NUMBER` | The network's id, 1,000,000,000 to 2,147,483,647. Without it, one by chance |
| `--parameters FILE` | [Another network's parameters](#other-parameters) instead of mainnet's |

## What is in it

| | |
| --- | --- |
| Rules, prices, limits | Mainnet's chain parameters, all of them, as its nodes gave them on 23 December 2026 |
| Energy and Bandwidth for a stake | As much as on mainnet for the same TRX. The network's whole stake is as large as mainnet's, and the account `resource-sponsor` really holds it |
| Super Representatives | 27, all in the producer. Each block is signed by the one whose turn it is, and it is final 18 blocks later, after about a minute |
| Votes | Counted every 6 hours, as on mainnet |
| Unstaking | Takes 5 minutes, not 14 days. `getUnfreezeDelayDays` still says 14, since it counts whole days; `getPrivateUnfreezeDelayMs` in the same answer gives the real time |
| Interfaces | All switched on: constant calls, [account history](api.md#account-history), the [stream of blocks](firehose.md), the [archive](state-archive.md) of the last 100,000 blocks, [simulation](simulation.md) |

The accounts are in `accounts.json` by name, each with its `address`, `hex` and `key`:

| | TRX |
| --- | --- |
| `treasury` | 1,000,000,000 |
| `admin`, `operator`, `keeper`, `alice`, `bob` | 1,000,000 each |
| `sr00` … `sr26`, the Super Representatives | 1,000 each |
| `resource-sponsor` | 1,000,000 besides its stake |

## Use it

```js
const { TronWeb } = require('tronweb');
const { alice, bob } = require('./my-network/accounts.json');

const tronWeb = new TronWeb({ fullHost: 'http://127.0.0.1:19100', privateKey: alice.key });

(async () => {
  const sent = await tronWeb.trx.sendTransaction(bob.address, 5_000_000);
  console.log(sent.result, sent.transaction.txID);
})();
```

The transaction is in a block within about three seconds and final a minute later.
Contracts are deployed and called as on mainnet.

The keys were made for this network. Never send real TRX to these addresses.

## Its files

| | |
| --- | --- |
| `producer.toml`, `follower-a.toml`, `follower-b.toml` | Ordinary [configs](configuration.md) with the section `[private_network]`. Change them as you would any |
| `producer/`, `follower-a/`, `follower-b/` | The databases |
| `accounts.json`, `witness-keys.json` | Private keys, readable by their owner alone |
| `profile.json` | What the network is: its id, accounts, stakes, parameters |

- A parameter that `profile.json` does not name has java-tron's default value.
- A node may be stopped with `Ctrl-C` and started again at any time. The chain goes on
  from its last block.
- Block 0 is made of the whole `profile.json`. A node does not open the database of
  another profile or of a public network, so a changed profile is a new network.
- To start one node from block 0 again, delete its database, run
  `private-node init SETTINGS` and start it; it takes the blocks from the others.
- To start the whole network again, delete the directory and `create` it.

## Ports

Counted from the node's first port: 19100 for the producer, 19120 and 19140 for the
followers.

| | |
| --- | --- |
| +0 | HTTP, `/wallet/*` and `/v1/*` |
| +1 | JSON-RPC |
| +2 | gRPC with the stream of blocks |
| +3 | Metrics |
| +4 | P2P |
| +5 | State of the [history of blocks](block-history.md) |

All of them listen on `127.0.0.1`, and a private node refuses settings with any other
address. From another machine they can be reached through a tunnel:

```sh
ssh -L 19100:127.0.0.1:19100 HOST
```

## Other parameters

The file for `--parameters` is made by a script that asks a public node of the network:

```sh
python3 memnode/networks/capture.py mainnet    # writes memnode/networks/mainnet.json
```

It keeps the chain parameters and the network's total stakes, and no accounts. A parameter
that is in force there and unknown to this node is an error, not something left out.

## What differs from mainnet

- It is empty. There are no accounts, tokens or contracts of mainnet, and a contract's
  dynamic Energy factor starts from nothing.
- One process makes all the blocks. When it stops, the network stops.
- Unstaking takes 5 minutes.
- Only this node can join it, java-tron cannot. The ordinary build of the node does not
  open such a network either: the rules above exist only with the feature
  `private-network`.
