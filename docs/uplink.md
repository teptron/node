# Uplink

A program normally connects to the node. That fails when the node stands at home or in an
office, behind a router that lets nobody in. With an uplink it is the other way round: the
node connects to the program, and the program finds the node's interfaces on its own
machine, as if the node ran there.

```text
        your server                                      the node
 program ──▶ 127.0.0.1:18090 ──▶ listener ◀══ TLS ══ node ──▶ 127.0.0.1:8091
```

No port of the node is opened, no address of it is published, no VPN is needed. Only the
server needs one port that can be reached.

The two ends know each other by certificate. Each holds a copy of the other's and talks to
nobody else: no certificate authority, no names, no dates. A stranger who finds the port
gets no answer.

## Set it up

Make a certificate for each end:

```sh
for name in reader node; do
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 3650 \
    -subj "/CN=$name" -keyout $name.key -out $name.pem
done
```

The server gets `reader.pem`, `reader.key` and `node.pem`; the node gets `node.pem`,
`node.key` and `reader.pem`.

**At the node**, in its settings:

```toml
[uplink]
server = "203.0.113.10:18790"
server_cert_file = "/etc/tron/uplink/reader.pem"
cert_file = "/etc/tron/uplink/node.pem"
key_file = "/etc/tron/uplink/node.key"

[uplink.services]
http = "127.0.0.1:8091"
grpc = "127.0.0.1:50052"
```

`[uplink.services]` names what the node lends. The names are yours: 1 to 16 characters of
`a-z`, `0-9` and `-`. Only addresses of the node's own machine can be lent.

**At the server**, a small program holds the other end:

```sh
cargo run --release -p uplink --example uplink-listen -- reader.json
```

`reader.json`:

```json
{
  "listen": "0.0.0.0:18790",
  "certFile": "/etc/reader/reader.pem",
  "keyFile": "/etc/reader/reader.key",
  "nodeCertFile": "/etc/reader/node.pem",
  "services": {"http": "127.0.0.1:18090", "grpc": "127.0.0.1:15005"}
}
```

Now `http://127.0.0.1:18090` on the server is the HTTP interface of the node:

```sh
curl -s -X POST http://127.0.0.1:18090/wallet/getnowblock
```

A program in Rust needs no second process. The crate `uplink` is the listener:

```rust
let config: uplink::ListenConfig = serde_json::from_str(&text)?;
let link = uplink::listen(config, Arc::new(|line: &str| println!("{line}"))).await?;
// The node's interfaces are at `link.services` for as long as `link` lives.
```

## How it behaves

- The node keeps the connection up by itself. When it is lost or the server is down, it
  tries again every 5 seconds; the node's own work goes on.
- Every use of a port is a connection of its own. The node keeps four of them open in
  advance, so a request does not wait for a new handshake across the network.
- One listener serves one node. A second node gets a listener of its own.
- While no node is connected, a use of the port is closed at once.
- Wrong settings do not stop the node: it says `uplink is off` in its log with the reason.
