//! One hash of the whole state (`[index.commitment]`, off by default).
//!
//! Two nodes that have the same hash for a block have the same accounts,
//! contracts, storage and settings after it, whatever snapshot each was raised
//! from ([`tron_chainbase::comparable_rows`]). And from the hash anyone can be
//! shown that the state has a row, or that it has not.
//!
//! It is no part of consensus and never on the way of a block.
//!
//! * [`tree`]: the tree over the rows, its hash and its proofs; no reading or
//!   writing of its own.
//! * [`store`]: the database the tree is kept in.
//! * [`state`]: the node's state as it was after one of the last blocks.
//! * [`builder`]: makes the tree and keeps it up with the chain.
//! * [`reader`]: the tree for the API.

mod builder;
mod reader;
mod state;
mod store;
mod tree;

pub use builder::{Advance, CommitmentBuilder, CommitmentProgress, EVERY as COMMITMENT_EVERY};
pub use reader::{leaf_path_for, CommitmentReader, CommitmentStatus, TreeView};
pub use state::StateSource;
pub use store::{Checkpoint, CommitmentStore, ROOTS_KEPT};
pub use tree::{path_bit, CommitmentError, End, Group, Leaf, LeafPath, NodeHash, Proof, EMPTY_ROOT};
