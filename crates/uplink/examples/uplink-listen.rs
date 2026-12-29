//! The reader's end of the link as a program of its own, for a reader that is
//! not written in Rust or is not to be changed:
//!
//! ```sh
//! cargo run --release -p uplink --example uplink-listen -- reader.json
//! ```
//!
//! The file holds a [`uplink::ListenConfig`]. Once the node has dialed in,
//! its endpoints are at the loopback addresses named there under `services`.
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("usage: uplink-listen CONFIG.json")?;
    let config: uplink::ListenConfig = serde_json::from_slice(&std::fs::read(path)?)?;
    let listener = uplink::listen(config, Arc::new(|line: &str| println!("{line}"))).await?;
    println!("waiting for the node on {}", listener.listen);
    for (name, address) in &listener.services {
        println!("its {name} will be at {address}");
    }
    std::future::pending().await
}
