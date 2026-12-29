//! The service `WalletSolidity`: the methods of `Wallet`, answered from the state
//! after the last final block. java has it on ports of its own; here it is on the
//! one port, beside `Wallet`.

use tonic::{Request, Response, Status};
use tron_proto::protocol::{
    Account, AssetIssueContract, AssetIssueList, Block, BlockExtention, BlockReq,
    BytesMessage, CanDelegatedMaxSizeRequestMessage, CanDelegatedMaxSizeResponseMessage,
    CanWithdrawUnfreezeAmountRequestMessage, CanWithdrawUnfreezeAmountResponseMessage,
    DecryptNotes, DecryptNotesMarked, DecryptNotesTrc20, DelegatedResourceAccountIndex,
    DelegatedResourceList, DelegatedResourceMessage, EmptyMessage, EstimateEnergyMessage,
    Exchange, ExchangeList, GetAvailableUnfreezeCountRequestMessage,
    GetAvailableUnfreezeCountResponseMessage, IncrementalMerkleVoucherInfo,
    IvkDecryptAndMarkParameters, IvkDecryptParameters, IvkDecryptTrc20Parameters, MarketOrder,
    MarketOrderList, MarketOrderPair, MarketOrderPairList, MarketPriceList, NfTrc20Parameters,
    NoteParameters, NullifierResult, NumberMessage, OutputPointInfo, OvkDecryptParameters,
    OvkDecryptTrc20Parameters, PaginatedMessage, PricesResponseMessage, SpendResult,
    Transaction, TransactionExtention, TransactionInfo, TransactionInfoList,
    TriggerSmartContract, WitnessList,
};

use crate::proto::wallet_solidity_server::WalletSolidity;
use crate::reads;
use crate::service::{not_a_block, refused, trc20_note_spent, WalletService};

#[tonic::async_trait]
impl WalletSolidity for WalletService {
    async fn get_account(&self, req: Request<Account>) -> Result<Response<Account>, Status> {
        self.at_final(req, reads::account).await
    }

    async fn get_account_by_id(&self, req: Request<Account>) -> Result<Response<Account>, Status> {
        self.at_final(req, reads::account_by_id).await
    }

    async fn list_witnesses(&self, req: Request<EmptyMessage>) -> Result<Response<WitnessList>, Status> {
        self.at_final(req, reads::witnesses).await
    }

    async fn get_paginated_now_witness_list(
        &self,
        req: Request<PaginatedMessage>,
    ) -> Result<Response<WitnessList>, Status> {
        self.at_final(req, reads::witness_page).await
    }

    async fn get_asset_issue_list(&self, req: Request<EmptyMessage>) -> Result<Response<AssetIssueList>, Status> {
        self.at_final(req, reads::assets).await
    }

    async fn get_paginated_asset_issue_list(
        &self,
        req: Request<PaginatedMessage>,
    ) -> Result<Response<AssetIssueList>, Status> {
        self.at_final(req, reads::asset_page).await
    }

    async fn get_asset_issue_by_name(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<AssetIssueContract>, Status> {
        self.at_final(req, reads::asset_by_name).await
    }

    async fn get_asset_issue_list_by_name(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<AssetIssueList>, Status> {
        self.at_final(req, reads::assets_by_name).await
    }

    async fn get_asset_issue_by_id(&self, req: Request<BytesMessage>) -> Result<Response<AssetIssueContract>, Status> {
        self.at_final(req, reads::asset).await
    }

    async fn get_now_block(&self, req: Request<EmptyMessage>) -> Result<Response<Block>, Status> {
        self.final_blocks(req, reads::now_block, refused).await
    }

    async fn get_now_block2(&self, req: Request<EmptyMessage>) -> Result<Response<BlockExtention>, Status> {
        self.final_blocks(req, reads::now_block2, refused).await
    }

    async fn get_block_by_num(&self, req: Request<NumberMessage>) -> Result<Response<Block>, Status> {
        self.final_blocks(req, reads::block_by_num, refused).await
    }

    async fn get_block_by_num2(&self, req: Request<NumberMessage>) -> Result<Response<BlockExtention>, Status> {
        self.final_blocks(req, reads::block_by_num2, refused).await
    }

    async fn get_transaction_count_by_block_num(
        &self,
        req: Request<NumberMessage>,
    ) -> Result<Response<NumberMessage>, Status> {
        self.final_blocks(req, reads::transaction_count, refused).await
    }

    async fn get_delegated_resource(
        &self,
        req: Request<DelegatedResourceMessage>,
    ) -> Result<Response<DelegatedResourceList>, Status> {
        self.at_final(req, reads::delegations).await
    }

    async fn get_delegated_resource_v2(
        &self,
        req: Request<DelegatedResourceMessage>,
    ) -> Result<Response<DelegatedResourceList>, Status> {
        self.at_final(req, reads::delegations_v2).await
    }

    async fn get_delegated_resource_account_index(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<DelegatedResourceAccountIndex>, Status> {
        self.at_final(req, reads::delegation_index).await
    }

    async fn get_delegated_resource_account_index_v2(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<DelegatedResourceAccountIndex>, Status> {
        self.at_final(req, reads::delegation_index_v2).await
    }

    async fn get_can_delegated_max_size(
        &self,
        req: Request<CanDelegatedMaxSizeRequestMessage>,
    ) -> Result<Response<CanDelegatedMaxSizeResponseMessage>, Status> {
        self.at_final(req, reads::can_delegate).await
    }

    async fn get_available_unfreeze_count(
        &self,
        req: Request<GetAvailableUnfreezeCountRequestMessage>,
    ) -> Result<Response<GetAvailableUnfreezeCountResponseMessage>, Status> {
        self.at_final(req, reads::unstakes_left).await
    }

    async fn get_can_withdraw_unfreeze_amount(
        &self,
        req: Request<CanWithdrawUnfreezeAmountRequestMessage>,
    ) -> Result<Response<CanWithdrawUnfreezeAmountResponseMessage>, Status> {
        self.at_final(req, reads::withdrawable).await
    }

    async fn get_exchange_by_id(&self, req: Request<BytesMessage>) -> Result<Response<Exchange>, Status> {
        self.at_final(req, reads::exchange).await
    }

    async fn list_exchanges(&self, req: Request<EmptyMessage>) -> Result<Response<ExchangeList>, Status> {
        self.at_final(req, reads::exchanges).await
    }

    async fn get_transaction_by_id(&self, req: Request<BytesMessage>) -> Result<Response<Transaction>, Status> {
        self.final_blocks(req, reads::final_transaction, refused).await
    }

    async fn get_transaction_info_by_id(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<TransactionInfo>, Status> {
        self.final_blocks(req, reads::transaction_info, refused).await
    }

    async fn get_merkle_tree_voucher_info(
        &self,
        req: Request<OutputPointInfo>,
    ) -> Result<Response<IncrementalMerkleVoucherInfo>, Status> {
        self.notes_at_final(req, crate::shielded::get_merkle_tree_voucher_info).await
    }

    async fn scan_note_by_ivk(&self, req: Request<IvkDecryptParameters>) -> Result<Response<DecryptNotes>, Status> {
        self.notes_at_final(req, crate::shielded::scan_note_by_ivk).await
    }

    async fn scan_and_mark_note_by_ivk(
        &self,
        req: Request<IvkDecryptAndMarkParameters>,
    ) -> Result<Response<DecryptNotesMarked>, Status> {
        self.notes_at_final(req, crate::shielded::scan_and_mark_note_by_ivk).await
    }

    async fn scan_note_by_ovk(&self, req: Request<OvkDecryptParameters>) -> Result<Response<DecryptNotes>, Status> {
        self.notes_at_final(req, crate::shielded::scan_note_by_ovk).await
    }

    async fn is_spend(&self, req: Request<NoteParameters>) -> Result<Response<SpendResult>, Status> {
        self.notes_at_final(req, crate::shielded::is_spend).await
    }

    async fn scan_shielded_trc20_notes_by_ivk(
        &self,
        req: Request<IvkDecryptTrc20Parameters>,
    ) -> Result<Response<DecryptNotesTrc20>, Status> {
        self.notes_at_final(req, crate::shielded::scan_shielded_trc20_notes_by_ivk).await
    }

    async fn scan_shielded_trc20_notes_by_ovk(
        &self,
        req: Request<OvkDecryptTrc20Parameters>,
    ) -> Result<Response<DecryptNotesTrc20>, Status> {
        self.notes_at_final(req, crate::shielded::scan_shielded_trc20_notes_by_ovk).await
    }

    async fn is_shielded_trc20_contract_note_spent(
        &self,
        req: Request<NfTrc20Parameters>,
    ) -> Result<Response<NullifierResult>, Status> {
        self.notes_at_final(req, trc20_note_spent).await
    }

    async fn get_reward_info(&self, req: Request<BytesMessage>) -> Result<Response<NumberMessage>, Status> {
        self.at_final(req, reads::reward).await
    }

    async fn get_brokerage_info(&self, req: Request<BytesMessage>) -> Result<Response<NumberMessage>, Status> {
        self.at_final(req, reads::brokerage).await
    }

    async fn trigger_constant_contract(
        &self,
        req: Request<TriggerSmartContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.at_final(req, reads::constant_call).await
    }

    async fn estimate_energy(
        &self,
        req: Request<TriggerSmartContract>,
    ) -> Result<Response<EstimateEnergyMessage>, Status> {
        self.at_final(req, reads::energy_estimate).await
    }

    async fn get_transaction_info_by_block_num(
        &self,
        req: Request<NumberMessage>,
    ) -> Result<Response<TransactionInfoList>, Status> {
        self.final_blocks(req, reads::block_infos, refused).await
    }

    async fn get_market_order_by_id(&self, req: Request<BytesMessage>) -> Result<Response<MarketOrder>, Status> {
        self.at_final(req, reads::market_order).await
    }

    async fn get_market_order_by_account(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<MarketOrderList>, Status> {
        self.at_final(req, reads::market_orders_of).await
    }

    async fn get_market_price_by_pair(
        &self,
        req: Request<MarketOrderPair>,
    ) -> Result<Response<MarketPriceList>, Status> {
        self.at_final(req, reads::market_prices).await
    }

    async fn get_market_order_list_by_pair(
        &self,
        req: Request<MarketOrderPair>,
    ) -> Result<Response<MarketOrderList>, Status> {
        self.at_final(req, reads::market_orders).await
    }

    async fn get_market_pair_list(&self, req: Request<EmptyMessage>) -> Result<Response<MarketOrderPairList>, Status> {
        self.at_final(req, reads::market_pairs).await
    }

    async fn get_burn_trx(&self, req: Request<EmptyMessage>) -> Result<Response<NumberMessage>, Status> {
        self.at_final(req, reads::burnt).await
    }

    async fn get_block(&self, req: Request<BlockReq>) -> Result<Response<BlockExtention>, Status> {
        self.final_blocks(req, reads::final_block, not_a_block).await
    }

    async fn get_bandwidth_prices(
        &self,
        req: Request<EmptyMessage>,
    ) -> Result<Response<PricesResponseMessage>, Status> {
        self.at_final(req, reads::bandwidth_prices).await
    }

    async fn get_energy_prices(&self, req: Request<EmptyMessage>) -> Result<Response<PricesResponseMessage>, Status> {
        self.at_final(req, reads::energy_prices).await
    }
}
