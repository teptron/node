//! What our Hello says of the blocks this node holds, and which peers are
//! refused for what theirs says of the chain. One place for both directions:
//! the peers we dial ([`crate::sync`]) and those that dial us
//! ([`crate::inbound`]).

use std::sync::Arc;

use tron_chainbase::{BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend};
use tron_proto::{HelloMessage, ReasonCode};
use tron_types::BlockId;

/// java `NodeType`.
const FULL: i32 = 0;
const LITE: i32 = 1;

/// `node_type` and `lowest_block_num` of our Hello, as java fills them
/// (`ChainBaseManager.init`, `HelloMessage`): a node without the first blocks
/// is LITE and names the lowest one it has, any other is FULL and names 0.
/// java looks once, at its start; here old blocks are cut while the node
/// runs, so every greeting looks anew.
pub(crate) fn held_blocks(block_index: Option<&Arc<dyn KvBackend>>) -> Result<(i32, i64), String> {
    let lowest = match block_index {
        Some(index) => BlockIndexStore::new(index.clone()).lowest_after_genesis(),
        None => Ok(None),
    };
    let lowest = lowest.map_err(|e| format!("the lowest block we have cannot be read: {e}"))?;
    Ok(match lowest {
        Some(lowest) if lowest > 1 => (LITE, lowest),
        _ => (FULL, 0),
    })
}

/// The last block our Hello names, `None` on a chain that has not begun. That it cannot be read, or that a
/// chain that has begun has lost it, is a fault of our own: nobody is told of another block in its place. The index
/// tells whether it has begun, and is asked only where there is no id.
pub(crate) fn our_last_block(
    dyn_props: &Arc<dyn KvBackend>,
    block_index: Option<&Arc<dyn KvBackend>>,
) -> Result<Option<BlockId>, String> {
    crate::storage::last_block(&DynamicPropertiesStore::new(dyn_props.clone()), block_index)
        .map_err(|e| format!("our last block cannot be read: {e}"))
}

/// The chain as this node has it, to hold a peer's Hello against.
pub(crate) struct OurChain<'a> {
    pub head: i64,
    pub genesis: BlockId,
    pub dyn_props: &'a Arc<dyn KvBackend>,
    pub blocks: &'a Arc<dyn KvBackend>,
    pub block_index: Option<&'a Arc<dyn KvBackend>>,
}

/// The final block a neighbour is told of, `None` while it cannot be told.
pub(crate) fn final_block(
    dyn_props: &Arc<dyn KvBackend>,
    block_index: Option<&Arc<dyn KvBackend>>,
) -> Option<BlockId> {
    let (_, final_num) = crate::storage::heights(&DynamicPropertiesStore::new(dyn_props.clone())).ok()?;
    BlockIndexStore::new(block_index?.clone()).get(final_num).ok()
}

/// Why a peer is of no use to us or we to it, in java's order
/// (`HandshakeService.processHelloMessage`; protocol version and genesis are
/// compared in the handshake itself):
///
/// - its lowest block is above our head: it has not the next block we need;
/// - its final block is not on our chain, though ours is as high: another
///   branch, or, when it lies below what we keep, a peer that needs blocks
///   we no longer have.
///
/// A block missing in the middle of what we keep proves nothing against the
/// peer, and neither does a store that cannot be read.
pub(crate) fn refusal(hello: &HelloMessage, ours: &OurChain<'_>) -> Option<ReasonCode> {
    if hello.lowest_block_num > ours.head {
        return Some(ReasonCode::LightNodeSyncFail);
    }
    let theirs = hello.solid_block_id.as_ref()?;
    let id = BlockId::from_raw(theirs.hash.as_slice().try_into().ok()?);
    let our_solid = crate::storage::final_height(&DynamicPropertiesStore::new(ours.dyn_props.clone())).ok()?;
    if our_solid < theirs.number || id == ours.genesis {
        return None;
    }
    if BlockStore::new(ours.blocks.clone()).contains(&id).ok()? {
        return None;
    }
    let index = BlockIndexStore::new(ours.block_index?.clone());
    if index.lowest_after_genesis().ok()?? > theirs.number {
        return Some(ReasonCode::LightNodeSyncFail);
    }
    match index.get(theirs.number) {
        Ok(at_that_height) if at_that_height != id => Some(ReasonCode::Forked),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tron_chainbase::MemBackend;

    /// A neighbour on another branch is refused by our final block, but by no height that no
    /// chain writes: the fault is ours then.
    #[test]
    fn no_neighbour_is_refused_by_a_final_height_that_cannot_be() {
        let mem = || -> Arc<dyn KvBackend> { Arc::new(MemBackend::new()) };
        let (dyn_props, blocks, index) = (mem(), mem(), mem());
        let id = |height: i64, tail: u8| BlockId::from_raw([&height.to_be_bytes()[..], &[tail; 24]].concat().try_into().unwrap());
        for height in 0..=9 {
            BlockIndexStore::new(index.clone()).put(&id(height, 1)).unwrap();
        }
        let ours = OurChain { head: 9, genesis: id(0, 1), dyn_props: &dyn_props, blocks: &blocks, block_index: Some(&index) };
        let hello = HelloMessage {
            solid_block_id: Some(tron_proto::hello_message::BlockId { hash: id(3, 2).as_bytes().to_vec(), number: 3 }),
            ..Default::default()
        };
        let row = tron_chainbase::dynamic_properties_keys::LATEST_SOLIDIFIED_BLOCK_NUM;
        for bytes in [vec![], vec![5], [&[0][..], &5i64.to_be_bytes()].concat(), (-1i64).to_be_bytes().to_vec()] {
            dyn_props.put(row, &bytes).unwrap();
            assert!(refusal(&hello, &ours).is_none(), "{bytes:?}");
        }
        dyn_props.put(row, &5i64.to_be_bytes()).unwrap();
        assert!(matches!(refusal(&hello, &ours), Some(ReasonCode::Forked)));
    }
}
