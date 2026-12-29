//! The same block on Nile. The chain is the process's, so this has a process of
//! its own.
#[path = "support/odd_block.rs"]
mod support;

#[tokio::test]
async fn a_block_in_an_encoding_of_its_own_is_taken_on_nile() {
    tron_types::set_chain(tron_types::Chain::Nile);
    support::a_follower_takes_the_block().await;
}
