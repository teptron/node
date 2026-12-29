//! The reads of `Wallet` and `WalletSolidity`, one function for both: `Wallet`
//! gives it the newest state, `WalletSolidity` the one after the last final
//! block. What is found is found by the functions behind HTTP; here are only the
//! forms of gRPC: what is not there is an empty message, as in java.

use tron_crypto::address::Address;
use tron_proto::protocol::{
    self, r#return::ResponseCode, Account, BlockExtention, BlockLimit, BlockList, BlockListExtention, BlockReq,
    BytesMessage, DelegatedResourceMessage, EmptyMessage, EstimateEnergyMessage, NumberMessage, PaginatedMessage,
    PricesResponseMessage, Return, Transaction, TransactionExtention, TriggerSmartContract, WitnessList,
};
use tron_proto::Block;
use tron_rpc::methods::{self, FoundTransaction, RpcError};
use tron_rpc::RpcState;
use tron_types::BlockId;

type Read<T> = Result<T, RpcError>;

/// Most blocks of one answer (java `BLOCK_LIMIT_NUM`).
const MAX_BLOCKS: i64 = 100;

fn address(bytes: &[u8]) -> Option<Address> {
    Some(Address::from_raw(bytes.try_into().ok()?))
}

/// A number written as eight bytes.
fn id(asked: &BytesMessage) -> Option<i64> {
    Some(i64::from_be_bytes(asked.value[..].try_into().ok()?))
}

fn number(num: i64) -> NumberMessage {
    NumberMessage { num }
}

/// What `read` finds for the address, or nothing for what is no address.
fn of<T: Default>(bytes: &[u8], read: impl FnOnce(Address) -> Read<T>) -> Read<T> {
    address(bytes).map_or_else(|| Ok(T::default()), read)
}

// ---- Blocks: of those up to `last` ----

/// Without what the node keeps in a header for itself: the typed answer has no
/// place for the fields java does not know.
fn typed(mut block: Block) -> Block {
    if let Some(raw) = block.block_header.as_mut().and_then(|header| header.raw_data.as_mut()) {
        raw.unparsed_fields.clear();
    }
    block
}

fn by_id(s: &RpcState, id: &BlockId) -> Option<Block> {
    s.blocks.get(id).ok().map(typed)
}

fn id_at(s: &RpcState, num: i64, last: i64) -> Option<BlockId> {
    s.block_index.get(num).ok().filter(|_| (0..=last).contains(&num))
}

fn stored(s: &RpcState, num: i64, last: i64) -> Option<Block> {
    by_id(s, &id_at(s, num, last)?)
}

fn stored2(s: &RpcState, num: i64, last: i64) -> Option<BlockExtention> {
    extention(s, &id_at(s, num, last)?)
}

fn extention(s: &RpcState, id: &BlockId) -> Option<BlockExtention> {
    let (block, ids) = s.blocks.get_with_tx_ids(id).ok()?;
    let block = typed(block);
    let transactions = block.transactions.iter().zip(ids);
    Some(BlockExtention {
        transactions: transactions.map(|(transaction, id)| methods::told_transaction(transaction, &id)).collect(),
        block_header: block.block_header,
        blockid: id.as_bytes().to_vec(),
    })
}

/// [`extention`] of a block that is asked for without its transactions.
fn without_transactions(s: &RpcState, id: &BlockId) -> Option<BlockExtention> {
    let block_header = s.blocks.get_header(id).ok()?;
    let block_header = typed(Block { block_header, ..Default::default() }).block_header;
    Some(BlockExtention { block_header, blockid: id.as_bytes().to_vec(), ..Default::default() })
}

fn blocks(s: &RpcState, nums: impl Iterator<Item = i64>, last: i64) -> BlockList {
    BlockList { block: nums.filter_map(|num| stored(s, num, last)).collect() }
}

fn extentions(s: &RpcState, nums: impl Iterator<Item = i64>, last: i64) -> BlockListExtention {
    BlockListExtention { block: nums.filter_map(|num| stored2(s, num, last)).collect() }
}

pub fn now_block(s: &RpcState, _: &EmptyMessage, last: i64) -> Read<Block> {
    Ok(stored(s, last, last).unwrap_or_default())
}

pub fn now_block2(s: &RpcState, _: &EmptyMessage, last: i64) -> Read<BlockExtention> {
    Ok(stored2(s, last, last).unwrap_or_default())
}

pub fn block_by_num(s: &RpcState, asked: &NumberMessage, last: i64) -> Read<Block> {
    Ok(stored(s, asked.num, last).unwrap_or_default())
}

pub fn block_by_num2(s: &RpcState, asked: &NumberMessage, last: i64) -> Read<BlockExtention> {
    Ok(stored2(s, asked.num, last).unwrap_or_default())
}

pub fn block_by_id(s: &RpcState, asked: &BytesMessage) -> Read<Block> {
    let id: Option<[u8; 32]> = asked.value[..].try_into().ok();
    Ok(id.and_then(|id| by_id(s, &BlockId::from_raw(id))).unwrap_or_default())
}

/// By the number or the id, without the transactions unless they are asked for. By
/// its id also one beside the chain.
pub fn block(s: &RpcState, asked: &BlockReq, last: i64) -> Read<BlockExtention> {
    asked_block(s, asked, last, |_| Ok(true))
}

/// The same of the final blocks. Another block at the height of one is not final, and
/// is not there.
pub fn final_block(s: &RpcState, asked: &BlockReq, last: i64) -> Read<BlockExtention> {
    asked_block(s, asked, last, |id| match s.block_index.get(id.num() as i64) {
        Ok(of_chain) => Ok(of_chain == *id),
        Err(tron_chainbase::StoreError::NotFound) => Ok(false),
        Err(e) => Err(RpcError::internal(format!("block index read: {e}"))),
    })
}

fn asked_block(
    s: &RpcState,
    asked: &BlockReq,
    last: i64,
    told_by_id: impl Fn(&BlockId) -> Read<bool>,
) -> Read<BlockExtention> {
    let tell = if asked.detail { extention } else { without_transactions };
    let tell_at = |num| tell(s, &id_at(s, num, last)?);
    let text = asked.id_or_num.as_str();
    let found = if text.is_empty() {
        tell_at(last)
    } else if let Ok(num) = text.parse::<i64>() {
        if num < 0 {
            // java's words.
            return Err(RpcError::invalid_params("num must be non-positive number."));
        }
        tell_at(num)
    } else {
        let bytes: Option<[u8; 32]> = hex::decode(text).ok().and_then(|bytes| bytes.try_into().ok());
        let id = bytes.map(BlockId::from_raw).filter(|id| id.num() <= last.max(0) as u64);
        let id = id.ok_or_else(|| RpcError::invalid_params("id must be legal block hash."))?;
        if told_by_id(&id)? { tell(s, &id) } else { None }
    };
    Ok(found.unwrap_or_default())
}

/// The numbers from the first up to the one before the end; none if they are too
/// many.
fn limit_next(asked: &BlockLimit) -> std::ops::Range<i64> {
    let (start, end) = (asked.start_num, asked.end_num);
    let told = start >= 0 && end > start && end - start <= MAX_BLOCKS;
    if told { start..end } else { 0..0 }
}

/// The numbers of the latest blocks; none if they are too many.
fn latest(asked: &NumberMessage, last: i64) -> std::ops::RangeInclusive<i64> {
    let told = asked.num > 0 && asked.num < MAX_BLOCKS;
    if told { (last + 1 - asked.num).max(0)..=last } else { 1..=0 }
}

pub fn blocks_by_limit_next(s: &RpcState, asked: &BlockLimit, last: i64) -> Read<BlockList> {
    Ok(blocks(s, limit_next(asked), last))
}

pub fn blocks_by_limit_next2(s: &RpcState, asked: &BlockLimit, last: i64) -> Read<BlockListExtention> {
    Ok(extentions(s, limit_next(asked), last))
}

pub fn blocks_by_latest_num(s: &RpcState, asked: &NumberMessage, last: i64) -> Read<BlockList> {
    Ok(blocks(s, latest(asked, last), last))
}

pub fn blocks_by_latest_num2(s: &RpcState, asked: &NumberMessage, last: i64) -> Read<BlockListExtention> {
    Ok(extentions(s, latest(asked, last), last))
}

/// -1 for a block that is not there; over HTTP it is 0, in java too.
pub fn transaction_count(s: &RpcState, asked: &NumberMessage, last: i64) -> Read<NumberMessage> {
    Ok(number(stored(s, asked.num, last).map_or(-1, |block| block.transactions.len() as i64)))
}

// ---- Transactions ----

pub fn transaction(s: &RpcState, asked: &BytesMessage) -> Read<Transaction> {
    let Ok(id) = asked.value[..].try_into() else { return Ok(Transaction::default()) };
    Ok(whole(methods::find_transaction(&id, s)?))
}

fn whole(found: FoundTransaction) -> Transaction {
    match found {
        FoundTransaction::Whole(transaction, _) => transaction,
        FoundTransaction::Pruned(_) | FoundTransaction::Unknown => Transaction::default(),
    }
}

/// The transaction, if its block is final.
pub fn final_transaction(s: &RpcState, asked: &BytesMessage, last: i64) -> Read<Transaction> {
    let Ok(id) = asked.value[..].try_into() else { return Ok(Transaction::default()) };
    Ok(methods::final_transaction(&id, last, s)?.map(whole).unwrap_or_default())
}

pub fn transaction_info(s: &RpcState, asked: &BytesMessage, last: i64) -> Read<protocol::TransactionInfo> {
    let id = asked.value[..].try_into().ok();
    let info = id.map(|id| methods::transaction_info(&id, s)).transpose()?.flatten();
    Ok(info.filter(|info| info.block_number <= last).unwrap_or_default())
}

pub fn block_infos(s: &RpcState, asked: &NumberMessage, last: i64) -> Read<protocol::TransactionInfoList> {
    let infos = if asked.num <= last { methods::block_infos(asked.num, s)? } else { None };
    Ok(protocol::TransactionInfoList { transaction_info: infos.unwrap_or_default() })
}

// ---- Accounts ----

pub fn account(s: &RpcState, asked: &Account) -> Read<Account> {
    of(&asked.address, |address| Ok(methods::account(&address, s)?.unwrap_or_default()))
}

pub fn account_by_id(s: &RpcState, asked: &Account) -> Read<Account> {
    if asked.account_id.is_empty() {
        return Ok(Account::default());
    }
    Ok(methods::account_by_id(&asked.account_id, s)?.unwrap_or_default())
}

pub fn account_net(s: &RpcState, asked: &Account) -> Read<protocol::AccountNetMessage> {
    of(&asked.address, |address| {
        let account = methods::stored_account(&address, s)?;
        Ok(account.map(|mut account| methods::account_net_message(&mut account, s)).unwrap_or_default())
    })
}

pub fn account_resource(s: &RpcState, asked: &Account) -> Read<protocol::AccountResourceMessage> {
    of(&asked.address, |address| {
        let account = methods::stored_account(&address, s)?;
        Ok(account.map(|mut account| methods::account_resource_message(&mut account, s)).unwrap_or_default())
    })
}

pub fn delegations(s: &RpcState, asked: &DelegatedResourceMessage) -> Read<protocol::DelegatedResourceList> {
    of(&asked.from_address, |from| of(&asked.to_address, |to| methods::delegations(&from, &to, s)))
}

pub fn delegations_v2(s: &RpcState, asked: &DelegatedResourceMessage) -> Read<protocol::DelegatedResourceList> {
    of(&asked.from_address, |from| of(&asked.to_address, |to| methods::delegations_v2(&from, &to, s)))
}

pub fn delegation_index(s: &RpcState, asked: &BytesMessage) -> Read<protocol::DelegatedResourceAccountIndex> {
    of(&asked.value, |address| methods::delegation_index(&address, s))
}

pub fn delegation_index_v2(s: &RpcState, asked: &BytesMessage) -> Read<protocol::DelegatedResourceAccountIndex> {
    of(&asked.value, |address| methods::delegation_index_v2(&address, s))
}

pub fn can_delegate(
    s: &RpcState,
    asked: &protocol::CanDelegatedMaxSizeRequestMessage,
) -> Read<protocol::CanDelegatedMaxSizeResponseMessage> {
    of(&asked.owner_address, |owner| {
        let account = methods::stored_account(&owner, s)?.unwrap_or_default();
        let max_size = methods::can_delegated_max_size(&account, asked.r#type, &s.dyn_props);
        Ok(protocol::CanDelegatedMaxSizeResponseMessage { max_size })
    })
}

pub fn unstakes_left(
    s: &RpcState,
    asked: &protocol::GetAvailableUnfreezeCountRequestMessage,
) -> Read<protocol::GetAvailableUnfreezeCountResponseMessage> {
    of(&asked.owner_address, |owner| {
        Ok(protocol::GetAvailableUnfreezeCountResponseMessage { count: methods::unstakes_left(&owner, s)? })
    })
}

pub fn withdrawable(
    s: &RpcState,
    asked: &protocol::CanWithdrawUnfreezeAmountRequestMessage,
) -> Read<protocol::CanWithdrawUnfreezeAmountResponseMessage> {
    of(&asked.owner_address, |owner| {
        let amount = methods::withdrawable(&owner, asked.timestamp, s)?;
        Ok(protocol::CanWithdrawUnfreezeAmountResponseMessage { amount })
    })
}

pub fn reward(s: &RpcState, asked: &BytesMessage) -> Read<NumberMessage> {
    of(&asked.value, |owner| Ok(number(methods::reward(&owner, s)?)))
}

/// The usual one for what is no address, as for whoever has set none.
pub fn brokerage(s: &RpcState, asked: &BytesMessage) -> Read<NumberMessage> {
    let own = address(&asked.value).map(|witness| methods::brokerage(&witness, s));
    Ok(number(own.unwrap_or(tron_chainbase::DEFAULT_BROKERAGE.into())))
}

// ---- The chain ----

pub fn burnt(s: &RpcState, _: &EmptyMessage) -> Read<NumberMessage> {
    Ok(number(s.dyn_props.burn_trx_amount()))
}

pub fn next_maintenance(s: &RpcState, _: &EmptyMessage) -> Read<NumberMessage> {
    Ok(number(s.dyn_props.next_maintenance_time().unwrap_or(0)))
}

pub fn bandwidth_prices(s: &RpcState, _: &EmptyMessage) -> Read<PricesResponseMessage> {
    Ok(PricesResponseMessage { prices: s.dyn_props.bandwidth_price_history() })
}

pub fn energy_prices(s: &RpcState, _: &EmptyMessage) -> Read<PricesResponseMessage> {
    Ok(PricesResponseMessage { prices: s.dyn_props.energy_price_history() })
}

pub fn memo_fee(s: &RpcState, _: &EmptyMessage) -> Read<PricesResponseMessage> {
    Ok(PricesResponseMessage { prices: s.dyn_props.memo_fee_history() })
}

pub fn chain_parameters(s: &RpcState, _: &EmptyMessage) -> Read<protocol::ChainParameters> {
    Ok(methods::chain_parameters(s))
}

pub fn witnesses(s: &RpcState, _: &EmptyMessage) -> Read<WitnessList> {
    Ok(WitnessList { witnesses: methods::witnesses(s)? })
}

pub fn witness_page(s: &RpcState, asked: &PaginatedMessage) -> Read<WitnessList> {
    Ok(WitnessList { witnesses: methods::witness_page(asked.offset, asked.limit, s)? })
}

/// Of the newest state only: a final one is never in the middle of a maintenance.
pub fn latest_witness_page(s: &RpcState, asked: &PaginatedMessage) -> Read<WitnessList> {
    methods::not_in_maintenance(s)?;
    witness_page(s, asked)
}

pub fn proposals(s: &RpcState, _: &EmptyMessage) -> Read<protocol::ProposalList> {
    Ok(protocol::ProposalList { proposals: methods::proposals(s)? })
}

pub fn proposal_page(s: &RpcState, asked: &PaginatedMessage) -> Read<protocol::ProposalList> {
    Ok(protocol::ProposalList { proposals: methods::proposal_page(asked.offset, asked.limit, s) })
}

pub fn proposal(s: &RpcState, asked: &BytesMessage) -> Read<protocol::Proposal> {
    Ok(id(asked).map(|id| methods::proposal(id, s)).transpose()?.flatten().unwrap_or_default())
}

pub fn exchanges(s: &RpcState, _: &EmptyMessage) -> Read<protocol::ExchangeList> {
    Ok(protocol::ExchangeList { exchanges: methods::exchanges(s)? })
}

pub fn exchange_page(s: &RpcState, asked: &PaginatedMessage) -> Read<protocol::ExchangeList> {
    Ok(protocol::ExchangeList { exchanges: methods::exchange_page(asked.offset, asked.limit, s) })
}

pub fn exchange(s: &RpcState, asked: &BytesMessage) -> Read<protocol::Exchange> {
    Ok(id(asked).map(|id| methods::exchange(id, s)).transpose()?.flatten().unwrap_or_default())
}

/// The balance at the block that is asked for.
pub fn balance(s: &RpcState, asked: &protocol::AccountBalanceRequest) -> Read<protocol::AccountBalanceResponse> {
    let owner = asked.account_identifier.as_ref().and_then(|owner| address(&owner.address));
    let owner = owner.ok_or_else(|| RpcError::invalid_params("account_identifier is null"))?;
    let block = asked.block_identifier.clone().unwrap_or_default();
    methods::balance_at(&owner, block.number, &block.hash, s)
}

pub fn balance_changes(
    s: &RpcState,
    asked: &protocol::block_balance_trace::BlockIdentifier,
) -> Read<protocol::BlockBalanceTrace> {
    methods::balance_changes(asked.number, &asked.hash, s)
}

// ---- Tokens ----

pub fn assets(s: &RpcState, _: &EmptyMessage) -> Read<protocol::AssetIssueList> {
    Ok(protocol::AssetIssueList { asset_issue: methods::assets(s, |_| true)? })
}

pub fn asset_page(s: &RpcState, asked: &PaginatedMessage) -> Read<protocol::AssetIssueList> {
    Ok(protocol::AssetIssueList { asset_issue: methods::asset_page(asked.offset, asked.limit, s)? })
}

pub fn assets_of(s: &RpcState, asked: &Account) -> Read<protocol::AssetIssueList> {
    Ok(protocol::AssetIssueList { asset_issue: methods::assets(s, |asset| asset.owner_address == asked.address)? })
}

pub fn assets_by_name(s: &RpcState, asked: &BytesMessage) -> Read<protocol::AssetIssueList> {
    if asked.value.is_empty() {
        return Ok(protocol::AssetIssueList::default());
    }
    Ok(protocol::AssetIssueList { asset_issue: methods::assets(s, |asset| asset.name == asked.value)? })
}

/// Of several tokens with one name none is told, and that they are several only
/// over HTTP, in java too.
pub fn asset_by_name(s: &RpcState, asked: &BytesMessage) -> Read<protocol::AssetIssueContract> {
    match methods::asset_by_name(&asked.value, s) {
        Err(several) if several.code == RpcError::invalid_params("").code => Ok(Default::default()),
        found => Ok(found?.unwrap_or_default()),
    }
}

/// The number is written in digits.
pub fn asset(s: &RpcState, asked: &BytesMessage) -> Read<protocol::AssetIssueContract> {
    let id = std::str::from_utf8(&asked.value).ok().and_then(|text| text.parse().ok());
    Ok(id.map(|id| methods::asset(s, id)).transpose()?.flatten().unwrap_or_default())
}

// ---- The market ----

pub fn market_order(s: &RpcState, asked: &BytesMessage) -> Read<protocol::MarketOrder> {
    if asked.value.is_empty() {
        return Ok(protocol::MarketOrder::default());
    }
    methods::market_order(&asked.value, s)
}

pub fn market_orders_of(s: &RpcState, asked: &BytesMessage) -> Read<protocol::MarketOrderList> {
    of(&asked.value, |owner| methods::account_orders(&owner, s))
}

pub fn market_prices(s: &RpcState, asked: &protocol::MarketOrderPair) -> Read<protocol::MarketPriceList> {
    methods::market_price_list(s, asked.sell_token_id.clone(), asked.buy_token_id.clone())
}

pub fn market_orders(s: &RpcState, asked: &protocol::MarketOrderPair) -> Read<protocol::MarketOrderList> {
    methods::market_order_list(s, &asked.sell_token_id, &asked.buy_token_id)
}

pub fn market_pairs(s: &RpcState, _: &EmptyMessage) -> Read<protocol::MarketOrderPairList> {
    methods::market_pairs(s)
}

// ---- Contracts ----

pub fn contract(s: &RpcState, asked: &BytesMessage) -> Read<protocol::SmartContract> {
    of(&asked.value, |address| Ok(methods::load_contract_with_abi(s, &address)?.unwrap_or_default()))
}

pub fn contract_info(s: &RpcState, asked: &BytesMessage) -> Read<protocol::SmartContractDataWrapper> {
    of(&asked.value, |address| Ok(methods::contract_info(&address, s)?.unwrap_or_default()))
}

/// The ABI of the contract that is called; nothing if there is no such contract.
pub fn called_abi(s: &RpcState, asked: &TriggerSmartContract) -> Read<Option<tron_proto::smart_contract::Abi>> {
    of(&asked.contract_address, |address| {
        let contract = s.contracts.as_ref().map_or(Ok(None), |contracts| contracts.get(&address));
        let contract = contract.map_err(|e| RpcError::internal(format!("contract read: {e}")))?;
        let abi = s.abis.as_ref().map_or(Ok(None), |abis| abis.get(&address));
        let abi = abi.map_err(|e| RpcError::internal(format!("abi read: {e}")))?;
        Ok(contract.map(|_| abi.unwrap_or_default()))
    })
}

/// java's `result` of what was not carried out. What the VM throws has another
/// code here than over HTTP, in java too.
pub fn refusal((code, message): methods::Refusal) -> Return {
    let (code, message) = match code {
        ResponseCode::ContractValidateError => (code, format!("Contract validate error : {message}")),
        ResponseCode::OtherError => (ResponseCode::ContractExeError, message),
        code => (code, message),
    };
    Return { result: false, code: code as i32, message: message.into_bytes() }
}

fn not_supported(what: &str) -> methods::Refusal {
    (ResponseCode::ContractValidateError, format!("this node does not support {what}"))
}

pub fn constant_call(s: &RpcState, asked: &TriggerSmartContract) -> Read<TransactionExtention> {
    let answer = if s.support_constant {
        methods::constant_answer(asked, s.constant_call_energy_limit, s)?
    } else {
        Err(not_supported("constant"))
    };
    let mut told = match answer {
        Ok(told) => told,
        Err(why) => return Ok(TransactionExtention { result: Some(refusal(why)), ..Default::default() }),
    };
    if let Some(transaction) = &told.transaction {
        let id = tron_types::tx_id(transaction).map_err(|e| RpcError::internal(format!("transaction id: {e}")))?;
        told.txid = id.to_vec();
    }
    Ok(told)
}

pub fn energy_estimate(s: &RpcState, asked: &TriggerSmartContract) -> Read<EstimateEnergyMessage> {
    let answer = if !s.estimate_energy {
        Err(not_supported("estimate energy"))
    } else if !s.support_constant {
        Err(not_supported("constant, so estimate energy cannot work"))
    } else {
        methods::energy_needed(asked, s)?
    };
    let (energy_required, result) = match answer {
        Ok(energy) => (energy, Return { result: true, ..Default::default() }),
        Err(why) => (0, refusal(why)),
    };
    Ok(EstimateEnergyMessage { result: Some(result), energy_required })
}

// ---- Signatures ----

pub fn sign_weight(s: &RpcState, asked: &Transaction) -> Read<protocol::TransactionSignWeight> {
    Ok(methods::signed_weight(asked, &crate::service::tx_id(asked), s))
}

pub fn approved_list(s: &RpcState, asked: &Transaction) -> Read<protocol::TransactionApprovedList> {
    Ok(methods::approved_list(asked, &crate::service::tx_id(asked), s))
}

// ---- The node ----

pub fn node_info(s: &RpcState, _: &EmptyMessage) -> Read<protocol::NodeInfo> {
    methods::node_info(s)
}

pub fn nodes(s: &RpcState, _: &EmptyMessage) -> Read<protocol::NodeList> {
    Ok(methods::nodes(s))
}
