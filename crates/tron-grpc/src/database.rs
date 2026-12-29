//! `Database` gRPC service — four RPCs that wallets / SDKs hit for the
//! cheap "where's the chain right now?" loop, primarily:
//!
//! * `getBlockReference` — the number and the hash of the last block, for the
//!   `ref_block_bytes` / `ref_block_hash` of a transaction.
//! * `GetDynamicProperties` — solidified block num.
//! * `GetNowBlock` / `GetBlockByNum` — head + by-num lookups (mirror of
//!   the Wallet service's counterparts; included here for clients that
//!   were written against this older service surface).

use tonic::{Request, Response, Status};
use tron_proto::protocol::{
    BlockReference, DynamicProperties, EmptyMessage, NumberMessage,
};
use tron_proto::Block;
use tron_rpc::blocking::run_blocking;

use crate::proto::database_server::Database;
use crate::service::WalletService;

#[tonic::async_trait]
impl Database for WalletService {
    async fn get_block_reference(
        &self,
        _request: Request<EmptyMessage>,
    ) -> Result<Response<BlockReference>, Status> {
        let head = run_blocking(|| self.state.dyn_props.latest_block_header_hash()).await;
        let head = head.map_err(|e| Status::internal(format!("head read: {e}")))?;
        // The hash begins with the number. Read by itself, the number could be
        // that of the next block.
        let reference = head.map(|hash| {
            let (number, _) = hash.split_first_chunk().expect("a hash has 32 bytes");
            BlockReference { block_num: i64::from_be_bytes(*number), block_hash: hash.to_vec() }
        });
        Ok(Response::new(reference.unwrap_or_default()))
    }

    async fn get_dynamic_properties(
        &self,
        _request: Request<EmptyMessage>,
    ) -> Result<Response<DynamicProperties>, Status> {
        let last_solidity_block_num = self
            .state
            .dyn_props
            .latest_solidified_block_num()
            .unwrap_or(0);
        Ok(Response::new(DynamicProperties {
            last_solidity_block_num,
        }))
    }

    async fn get_now_block(
        &self,
        request: Request<EmptyMessage>,
    ) -> Result<Response<Block>, Status> {
        // Delegate to the Wallet impl — identical semantics.
        crate::proto::wallet_server::Wallet::get_now_block(self, request).await
    }

    async fn get_block_by_num(
        &self,
        request: Request<NumberMessage>,
    ) -> Result<Response<Block>, Status> {
        crate::proto::wallet_server::Wallet::get_block_by_num(self, request).await
    }
}
