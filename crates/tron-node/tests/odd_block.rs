//! A block of mainnet that java reads and prost refuses.
#[path = "support/odd_block.rs"]
mod support;

#[tokio::test]
async fn a_block_in_an_encoding_of_its_own_is_taken_on_mainnet() {
    support::a_follower_takes_the_block().await;
}
