//! What is told of the other nodes. The servers start before the node knows
//! any, so the state holds a place that is filled later.

use std::net::SocketAddr;
use std::sync::OnceLock;

pub use tron_proto::protocol::node_info::PeerInfo;

type Source<T> = OnceLock<Box<dyn Fn() -> Vec<T> + Send + Sync>>;

#[derive(Default)]
pub struct Network {
    peers: Source<PeerInfo>,
    nodes: Source<SocketAddr>,
}

impl Network {
    /// The connections of now are told by `read`; what it does not know of one
    /// it leaves at its default.
    pub fn peers_from(&self, read: impl Fn() -> Vec<PeerInfo> + Send + Sync + 'static) {
        let _ = self.peers.set(Box::new(read));
    }

    /// The nodes discovery knows are told by `read`.
    pub fn nodes_from(&self, read: impl Fn() -> Vec<SocketAddr> + Send + Sync + 'static) {
        let _ = self.nodes.set(Box::new(read));
    }

    pub fn peers(&self) -> Vec<PeerInfo> {
        self.peers.get().map_or_else(Vec::new, |read| read())
    }

    pub fn nodes(&self) -> Vec<SocketAddr> {
        self.nodes.get().map_or_else(Vec::new, |read| read())
    }
}
