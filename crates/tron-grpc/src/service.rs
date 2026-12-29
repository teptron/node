//! Wallet service implementation — bridges tonic gRPC to existing
//! `tron-rpc` state.
//!
//! The reads are in [`crate::reads`], where `WalletSolidity` finds them too. The
//! transactions are built by `tron_rpc::builder`, shielded ones by
//! `crate::zen_builder`, and the keys of shielded addresses are derived in
//! `crate::shielded`.

use std::net::SocketAddr;

use tonic::{transport::Server, Request, Response, Status};
use tron_proto::protocol::{
    self, r#return, Account, Block, BlockExtention, BlockList, BlockListExtention, BlockReq,
    BytesMessage, ChainParameters, DelegatedResourceList, DelegatedResourceMessage,
    EmptyMessage, NodeInfo, NodeList, NumberMessage, Proposal, ProposalList, Return,
    Transaction, TransactionExtention, TransactionIdList, WitnessList,
};
use tron_proto::transaction::{contract::ContractType, Contract};
use tron_rpc::blocking::{run_blocking, run_scan};
use tron_rpc::builder::{create_transaction, wrap_contract};
use tron_rpc::methods::{at_final_state, final_head, with_committed_state, RpcError};
use tron_rpc::RpcState;

use crate::proto::database_server::DatabaseServer;
use crate::proto::wallet_server::Wallet;
use crate::proto::wallet_solidity_server::WalletSolidityServer;
use crate::reads;

#[derive(Clone)]
pub struct WalletService {
    pub(crate) state: RpcState,
}

impl WalletService {
    pub fn new(state: RpcState) -> Self {
        Self { state }
    }

    /// Gives the pool the bytes of a transaction, and java's answer to it.
    pub(crate) async fn broadcast(&self, bytes: &[u8]) -> Return {
        let Some(mempool) = &self.state.mempool else {
            return Return {
                result: false,
                code: r#return::ResponseCode::ServerBusy as i32,
                message: b"no mempool attached".to_vec(),
            };
        };
        match run_blocking(|| mempool.submit_tron(bytes)).await {
            tron_rpc::SubmitOutcome::Accepted(_) => Return {
                result: true,
                code: r#return::ResponseCode::Success as i32,
                message: Vec::new(),
            },
            tron_rpc::SubmitOutcome::Rejected { code, reason } => Return {
                result: false,
                code: code.java_number(),
                message: code.java_message(&reason).into_bytes(),
            },
            tron_rpc::SubmitOutcome::Unsupported => Return {
                result: false,
                code: r#return::ResponseCode::ServerBusy as i32,
                message: b"mempool does not accept new submissions".to_vec(),
            },
        }
    }
}

// =============================================================================
// Helpers shared across method impls
// =============================================================================

/// The hash the signatures inside a shielded transfer are over, of the bytes of
/// a transaction.
pub(crate) fn shield_transaction_hash(bytes: &[u8]) -> Result<BytesMessage, Status> {
    tron_types::wire::transaction_as_java_keeps_it(bytes, true)
        .and_then(|bytes| tron_types::wire::shielded_hash(tron_types::raw_data_from_tx_bytes(&bytes)?))
        .map(|hash| BytesMessage { value: hash.to_vec() })
        .ok_or_else(|| Status::invalid_argument("Not a shielded transaction"))
}

pub(crate) fn tx_id(tx: &Transaction) -> [u8; 32] {
    let mut h = [0u8; 32];
    if let Some(raw) = &tx.raw_data {
        let encoded = prost::Message::encode_to_vec(raw);
        h.copy_from_slice(&tron_crypto::hash::sha256(&encoded));
    }
    h
}

/// Core Sapling nullifier derivation. `nf = note.nf(&nk, position)` where
/// the note is reconstructed from `(payment_address, value, rcm)` using
/// pre-ZIP-212 `Rseed` semantics (TRON's shielded TRC-20 uses the legacy
/// trapdoor format — same as java-tron's `ComputeNfParams` FFI call).
///
/// Shared by `compute_shielded_trc20_nullifier` (TRC-20 path, position
/// from `NfTrc20Parameters.position`), `compute_shielded_nullifier`
/// (native shielded path, position from `NfParameters.voucher`), and
/// `is_spend` (position derived by block-walk).
pub(crate) fn derive_sapling_nullifier(
    payment_address: &str,
    value: u64,
    rcm_bytes: &[u8],
    nk_bytes: &[u8],
    position: u64,
) -> Result<[u8; 32], String> {
    use group::GroupEncoding;
    use sapling_crypto::keys::NullifierDerivingKey;
    use sapling_crypto::note::Rseed;
    use sapling_crypto::value::NoteValue;
    use sapling_crypto::{Note, PaymentAddress};

    let pa_bytes = tron_rpc::shielded_address::decode(payment_address)?;
    let payment_address = PaymentAddress::from_bytes(&pa_bytes)
        .ok_or_else(|| "payment_address is not a valid Sapling address".to_string())?;
    let rcm_bytes: [u8; 32] = rcm_bytes
        .try_into()
        .map_err(|_| "rcm must be 32 bytes".to_string())?;
    let rcm = jubjub::Fr::from_bytes(&rcm_bytes);
    if !bool::from(rcm.is_some()) {
        return Err("rcm is not in the Jubjub scalar field".into());
    }
    let rseed = Rseed::BeforeZip212(rcm.unwrap());
    let sapling_note = Note::from_parts(payment_address, NoteValue::from_raw(value), rseed);
    let nk_bytes: [u8; 32] = nk_bytes
        .try_into()
        .map_err(|_| "nk must be 32 bytes".to_string())?;
    let nk_point = jubjub::SubgroupPoint::from_bytes(&nk_bytes);
    if !bool::from(nk_point.is_some()) {
        return Err("nk is not a valid Jubjub subgroup point".into());
    }
    let nk = NullifierDerivingKey(nk_point.unwrap());
    let nf = sapling_note.nf(&nk, position);
    Ok(nf.0)
}

fn compute_shielded_trc20_nullifier(
    params: &tron_proto::protocol::NfTrc20Parameters,
) -> Result<[u8; 32], String> {
    let note = params.note.as_ref().ok_or_else(|| "missing note".to_string())?;
    let position = u64::try_from(params.position)
        .map_err(|_| "position must be non-negative".to_string())?;
    derive_sapling_nullifier(
        &note.payment_address,
        note.value as u64,
        &note.rcm,
        &params.nk,
        position,
    )
}

/// Compute the merkle leaf position for a voucher. Matches java-tron's
/// `IncrementalMerkleVoucherContainer.position()`, which is the tree's
/// `size() - 1`. Size is `left? + right? + sum(2^(i+1) for parents[i] present)`,
/// where "present" means the inner `PedersenHash.content` is non-empty.
///
/// java-tron path:
///   IncrementalMerkleVoucherContainer.position()
///     → tree.toMerkleTreeContainer().size() - 1
///   IncrementalMerkleTreeContainer.size()
///     → +1 if left.content != ∅
///       +1 if right.content != ∅
///       +2^(i+1) for each parents[i] with non-empty content
fn voucher_position(
    voucher: &tron_proto::protocol::IncrementalMerkleVoucher,
) -> Result<u64, String> {
    let tree = voucher
        .tree
        .as_ref()
        .ok_or_else(|| "voucher missing tree".to_string())?;
    let mut size: u64 = 0;
    if tree.left.as_ref().map(|p| !p.content.is_empty()).unwrap_or(false) {
        size += 1;
    }
    if tree.right.as_ref().map(|p| !p.content.is_empty()).unwrap_or(false) {
        size += 1;
    }
    for (i, parent) in tree.parents.iter().enumerate() {
        if !parent.content.is_empty() {
            let exponent = i as u32 + 1;
            // Sapling tree depth = 32, so `i+1` cannot reach 64 in
            // well-formed input — but guard explicitly so a malformed
            // voucher doesn't panic.
            if exponent >= 63 {
                return Err(format!(
                    "voucher tree parents[{i}] would overflow u64 size accumulator"
                ));
            }
            size = size
                .checked_add(1u64 << exponent)
                .ok_or_else(|| "voucher tree size overflowed".to_string())?;
        }
    }
    if size == 0 {
        return Err("voucher tree is empty — position undefined".into());
    }
    Ok(size - 1)
}

fn compute_shielded_nullifier(
    params: &tron_proto::protocol::NfParameters,
) -> Result<[u8; 32], String> {
    let note = params.note.as_ref().ok_or_else(|| "missing note".to_string())?;
    let voucher = params
        .voucher
        .as_ref()
        .ok_or_else(|| "missing voucher".to_string())?;
    let position = voucher_position(voucher)?;
    derive_sapling_nullifier(
        &note.payment_address,
        note.value as u64,
        &note.rcm,
        &params.nk,
        position,
    )
}

/// Runs a call without keeping what it writes; nothing if the node has no VM.
fn run_constant_call(
    state: &RpcState,
    trigger: &tron_proto::protocol::TriggerSmartContract,
) -> Option<tron_tvm::execute::VmOutcome> {
    let vm_stores = tron_rpc::methods::build_call_vm_stores(state.eth_call_backends.as_ref()?);
    let block_env = tron_tvm::execute::VmBlockEnv {
        block_number: state.dyn_props.latest_block_header_number().unwrap_or(0),
        block_timestamp_ms: state.dyn_props.latest_block_header_timestamp().unwrap_or(0),
        ..Default::default()
    };
    let limit = state.constant_call_energy_limit;
    Some(tron_rpc::methods::dispatch_constant_trigger(state, &vm_stores, block_env, trigger, limit).0)
}

/// Whether the note of a shielded TRC-20 contract is spent, as the contract says.
pub(crate) fn trc20_note_spent(
    state: &RpcState,
    params: protocol::NfTrc20Parameters,
) -> Result<protocol::NullifierResult, Status> {
    // Full implementation:
    //   1. Decode the Note's `payment_address` (86-char hex of
    //      `d || pk_d`) into a Sapling `PaymentAddress`.
    //   2. Parse `rcm` + `value` into a sapling-crypto `Note`
    //      via `Note::from_parts` with pre-ZIP-212 `Rseed`
    //      (java-tron's shielded TRC-20 uses the legacy
    //      trapdoor format).
    //   3. Reconstruct `NullifierDerivingKey` from the caller-
    //      supplied `nk`.
    //   4. Compute `nf = note.nf(&nk, position)`.
    //   5. Call the TRC-20 contract's `nullifiers(bytes32)` view
    //      via `run_constant_call`. Decode the returned bool.
    let nf_bytes = compute_shielded_trc20_nullifier(&params)
        .map_err(|e| Status::invalid_argument(e))?;
    let contract_addr: [u8; 21] = params
        .shielded_trc20_contract_address
        .as_slice()
        .try_into()
        .map_err(|_| {
            Status::invalid_argument("shielded_trc20_contract_address must be 21 bytes")
        })?;
    // Build calldata: keccak256("nullifiers(bytes32)") =
    // 0xa1aab33f for the most common shielded-TRC20 contract
    // shape (a `mapping(bytes32 => bool) public nullifiers`
    // exposes a getter with this signature).
    let mut data = Vec::with_capacity(4 + 32);
    let selector =
        &tron_crypto::hash::keccak256(b"nullifiers(bytes32)")[..4];
    data.extend_from_slice(selector);
    data.extend_from_slice(&nf_bytes);
    let owner_addr = vec![0x41u8; 21];
    let trigger = tron_proto::protocol::TriggerSmartContract {
        owner_address: owner_addr,
        contract_address: contract_addr.to_vec(),
        call_value: 0,
        data,
        call_token_value: 0,
        token_id: 0,
    };
    let outcome = run_constant_call(state, &trigger);
    let is_spent = match outcome {
        Some(tron_tvm::execute::VmOutcome::Success { return_data, .. }) => {
            // Solidity bool returns are 32-byte left-padded
            // zero/one. Treat any non-zero return as `true`.
            return_data.iter().any(|b| *b != 0)
        }
        Some(tron_tvm::execute::VmOutcome::Revert { .. }) => {
            // A revert typically means the contract isn't a
            // shielded-TRC20 contract or doesn't expose
            // `nullifiers(bytes32)`. Surface as "unknown" /
            // not-spent rather than failing the RPC.
            false
        }
        Some(_) => false,
        None => {
            return Err(Status::failed_precondition(
                "EVM call backends not configured on this node — cannot read contract storage",
            ));
        }
    };
    Ok(protocol::NullifierResult { is_spent })
}

/// The transaction of a call. A function the contract's ABI calls constant is run
/// at once, and the answer has its result, as java does.
fn triggered(
    state: &RpcState,
    asked: &protocol::TriggerSmartContract,
) -> Result<TransactionExtention, Status> {
    let Some(abi) = reads::called_abi(state, asked).map_err(refused)? else {
        let why = "No contract or not a valid smart contract";
        let refusal = (r#return::ResponseCode::ContractValidateError, why.to_string());
        return Ok(TransactionExtention { result: Some(reads::refusal(refusal)), ..Default::default() });
    };
    if tron_rpc::abi::is_constant(&abi, &asked.data) {
        return tron_rpc::methods::with_committed_state(state, || reads::constant_call(state, asked)).map_err(refused);
    }
    Ok(extention(create_transaction(state, wrap_contract(ContractType::TriggerSmartContract, asked, 0), 0)))
}

/// Whether the chain would refuse the contract; else the node has failed.
fn is_refused(e: &RpcError) -> bool {
    e.code == RpcError::invalid_request("").code
}

/// A transaction with its id, or why there is none.
fn extention(made: Result<Transaction, RpcError>) -> TransactionExtention {
    let result = match made {
        Ok(transaction) => {
            let txid = tx_id(&transaction).to_vec();
            let result = Some(Return { result: true, ..Default::default() });
            return TransactionExtention { transaction: Some(transaction), txid, result, ..Default::default() };
        }
        Err(e) if is_refused(&e) => reads::refusal((r#return::ResponseCode::ContractValidateError, e.message)),
        Err(e) => {
            Return { result: false, code: r#return::ResponseCode::OtherError as i32, message: e.message.into_bytes() }
        }
    };
    TransactionExtention { result: Some(result), ..Default::default() }
}

/// A refusal as java's `getRunTimeException` gives it.
pub(crate) fn refused(e: RpcError) -> Status {
    Status::internal(e.message)
}

/// The same of a method that lets an exception out: java then says nothing of what is
/// wrong in the request.
fn thrown(e: RpcError) -> Status {
    if e.code == RpcError::invalid_params("").code {
        return Status::unknown("");
    }
    refused(e)
}

/// The same of `GetBlock`, which blames the request for a bad number or id.
pub(crate) fn not_a_block(e: RpcError) -> Status {
    if e.code == RpcError::invalid_params("").code {
        return Status::invalid_argument(e.message);
    }
    refused(e)
}

/// A method java has only in the definitions.
fn not_there<Q, T>(name: &str, _: Request<Q>) -> Result<Response<T>, Status> {
    Err(Status::unimplemented(format!("Method protocol.Wallet/{name} is unimplemented")))
}

/// How a read is asked: of a state, or of the blocks up to a height.
type StateRead<Q, T> = fn(&RpcState, &Q) -> Result<T, RpcError>;
type BlockRead<Q, T> = fn(&RpcState, &Q, i64) -> Result<T, RpcError>;
type NoteRead<Q, T> = fn(&RpcState, Q) -> Result<T, Status>;

impl WalletService {
    fn head(&self) -> i64 {
        self.state.dyn_props.latest_block_header_number().unwrap_or(0)
    }

    /// The unsigned transaction of a contract; an empty one if it is refused.
    async fn made(&self, contract: Contract) -> Result<Response<Transaction>, Status> {
        match run_blocking(|| create_transaction(&self.state, contract, 0)).await {
            Ok(transaction) => Ok(Response::new(transaction)),
            Err(e) if is_refused(&e) => Ok(Response::new(Transaction::default())),
            Err(_) => Err(Status::unknown("")),
        }
    }

    /// The same of the newer methods, which say why.
    async fn told(&self, contract: Contract) -> Result<Response<TransactionExtention>, Status> {
        let made = run_blocking(|| create_transaction(&self.state, contract, 0)).await;
        Ok(Response::new(extention(made)))
    }

    /// Reads the newest state.
    async fn latest<Q, T>(&self, req: Request<Q>, read: StateRead<Q, T>) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| read(&self.state, &asked)).await;
        found.map(Response::new).map_err(refused)
    }

    /// The same of one applied state, not of one in the middle of a block.
    async fn latest_whole<Q, T>(&self, req: Request<Q>, read: StateRead<Q, T>) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| with_committed_state(&self.state, || read(&self.state, &asked))).await;
        found.map(Response::new).map_err(refused)
    }

    pub(crate) async fn latest_blocks<Q, T>(
        &self,
        req: Request<Q>,
        read: BlockRead<Q, T>,
    ) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| read(&self.state, &asked, self.head())).await;
        found.map(Response::new).map_err(refused)
    }

    async fn latest_notes<Q, T>(&self, req: Request<Q>, read: NoteRead<Q, T>) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let found = run_scan(|| read(&self.state, asked)).await;
        found.map(Response::new)
    }

    /// Reads the state after the last final block.
    pub(crate) async fn at_final<Q, T>(
        &self,
        req: Request<Q>,
        read: StateRead<Q, T>,
    ) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| at_final_state(&self.state, |at| read(at, &asked))).await;
        found.map(Response::new).map_err(refused)
    }

    /// Reads the final blocks, which need no state.
    pub(crate) async fn final_blocks<Q, T>(
        &self,
        req: Request<Q>,
        read: BlockRead<Q, T>,
        told: fn(RpcError) -> Status,
    ) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let read = || read(&self.state, &asked, final_head(&self.state)?);
        let found = run_blocking(|| with_committed_state(&self.state, read)).await;
        found.map(Response::new).map_err(told)
    }

    pub(crate) async fn notes_at_final<Q: Clone, T>(
        &self,
        req: Request<Q>,
        read: NoteRead<Q, T>,
    ) -> Result<Response<T>, Status> {
        let asked = req.into_inner();
        let found = run_scan(|| at_final_state(&self.state, |at| Ok(read(at, asked.clone())))).await;
        found.map_err(refused)?.map(Response::new)
    }
}

// =============================================================================
// Wallet trait impl
// =============================================================================

#[tonic::async_trait]
impl Wallet for WalletService {
    async fn get_now_block(&self, req: Request<EmptyMessage>) -> Result<Response<Block>, Status> {
        self.latest_blocks(req, reads::now_block).await
    }

    async fn get_now_block2(&self, req: Request<EmptyMessage>) -> Result<Response<BlockExtention>, Status> {
        self.latest_blocks(req, reads::now_block2).await
    }

    async fn get_block_by_num(&self, req: Request<NumberMessage>) -> Result<Response<Block>, Status> {
        self.latest_blocks(req, reads::block_by_num).await
    }

    async fn get_block_by_num2(&self, req: Request<NumberMessage>) -> Result<Response<BlockExtention>, Status> {
        self.latest_blocks(req, reads::block_by_num2).await
    }

    async fn get_block(&self, req: Request<BlockReq>) -> Result<Response<BlockExtention>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| reads::block(&self.state, &asked, self.head())).await;
        found.map(Response::new).map_err(not_a_block)
    }

    async fn get_account(&self, req: Request<Account>) -> Result<Response<Account>, Status> {
        self.latest(req, reads::account).await
    }

    async fn list_witnesses(&self, req: Request<EmptyMessage>) -> Result<Response<WitnessList>, Status> {
        self.latest(req, reads::witnesses).await
    }

    async fn get_node_info(&self, req: Request<EmptyMessage>) -> Result<Response<NodeInfo>, Status> {
        self.latest(req, reads::node_info).await
    }

    // ----- Block range / id queries -----

    async fn get_block_by_id(&self, req: Request<BytesMessage>) -> Result<Response<Block>, Status> {
        self.latest(req, reads::block_by_id).await
    }

    async fn get_block_by_latest_num(&self, req: Request<NumberMessage>) -> Result<Response<BlockList>, Status> {
        self.latest_blocks(req, reads::blocks_by_latest_num).await
    }

    async fn get_block_by_latest_num2(
        &self,
        req: Request<NumberMessage>,
    ) -> Result<Response<BlockListExtention>, Status> {
        self.latest_blocks(req, reads::blocks_by_latest_num2).await
    }

    async fn get_block_by_limit_next(&self, req: Request<protocol::BlockLimit>) -> Result<Response<BlockList>, Status> {
        self.latest_blocks(req, reads::blocks_by_limit_next).await
    }

    async fn get_block_by_limit_next2(
        &self,
        req: Request<protocol::BlockLimit>,
    ) -> Result<Response<BlockListExtention>, Status> {
        self.latest_blocks(req, reads::blocks_by_limit_next2).await
    }

    // ----- Transaction queries -----

    async fn get_transaction_by_id(&self, req: Request<BytesMessage>) -> Result<Response<Transaction>, Status> {
        self.latest(req, reads::transaction).await
    }

    async fn get_transaction_count_by_block_num(
        &self,
        req: Request<NumberMessage>,
    ) -> Result<Response<NumberMessage>, Status> {
        self.latest_blocks(req, reads::transaction_count).await
    }

    async fn total_transaction(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<NumberMessage>, Status> {
        // java-tron returns 0 here — the counter isn't maintained
        // through normal block apply. Mirroring keeps clients that
        // poll this endpoint happy without claiming false data.
        Ok(Response::new(NumberMessage { num: 0 }))
    }

    // ----- Account queries -----

    async fn get_account_by_id(&self, req: Request<Account>) -> Result<Response<Account>, Status> {
        self.latest(req, reads::account_by_id).await
    }

    async fn get_account_balance(
        &self,
        req: Request<protocol::AccountBalanceRequest>,
    ) -> Result<Response<protocol::AccountBalanceResponse>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| reads::balance(&self.state, &asked)).await;
        found.map(Response::new).map_err(thrown)
    }

    // ----- Governance / dyn-props queries -----

    async fn get_next_maintenance_time(&self, req: Request<EmptyMessage>) -> Result<Response<NumberMessage>, Status> {
        self.latest(req, reads::next_maintenance).await
    }

    async fn get_burn_trx(&self, req: Request<EmptyMessage>) -> Result<Response<NumberMessage>, Status> {
        self.latest(req, reads::burnt).await
    }

    async fn list_proposals(&self, req: Request<EmptyMessage>) -> Result<Response<ProposalList>, Status> {
        self.latest(req, reads::proposals).await
    }

    async fn get_proposal_by_id(&self, req: Request<BytesMessage>) -> Result<Response<Proposal>, Status> {
        self.latest(req, reads::proposal).await
    }

    // ----- Mempool queries / broadcast -----

    async fn get_pending_size(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<NumberMessage>, Status> {
        let n = self
            .state
            .mempool
            .as_ref()
            .map(|m| m.pending_count() as i64)
            .unwrap_or(0);
        Ok(Response::new(NumberMessage { num: n }))
    }

    async fn get_transaction_list_from_pending(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<TransactionIdList>, Status> {
        Ok(Response::new(tron_rpc::methods::pending_ids(&self.state)))
    }

    async fn broadcast_transaction(
        &self,
        req: Request<Transaction>,
    ) -> Result<Response<Return>, Status> {
        // Over the network it is answered from the bytes of the request
        // (`crate::broadcast`).
        Ok(Response::new(self.broadcast(&prost::Message::encode_to_vec(req.get_ref())).await))
    }

    // ----- Delegation queries -----

    async fn get_delegated_resource(
        &self,
        req: Request<DelegatedResourceMessage>,
    ) -> Result<Response<DelegatedResourceList>, Status> {
        self.latest(req, reads::delegations).await
    }

    async fn get_delegated_resource_v2(
        &self,
        req: Request<DelegatedResourceMessage>,
    ) -> Result<Response<DelegatedResourceList>, Status> {
        self.latest(req, reads::delegations_v2).await
    }

    // ----- Network -----

    async fn list_nodes(&self, req: Request<EmptyMessage>) -> Result<Response<NodeList>, Status> {
        self.latest(req, reads::nodes).await
    }

    async fn get_chain_parameters(&self, req: Request<EmptyMessage>) -> Result<Response<ChainParameters>, Status> {
        self.latest(req, reads::chain_parameters).await
    }

    // ----- Asset / exchange queries -----

    async fn get_asset_issue_list(
        &self,
        req: Request<EmptyMessage>,
    ) -> Result<Response<protocol::AssetIssueList>, Status> {
        self.latest(req, reads::assets).await
    }

    async fn get_paginated_asset_issue_list(
        &self,
        req: Request<protocol::PaginatedMessage>,
    ) -> Result<Response<protocol::AssetIssueList>, Status> {
        self.latest(req, reads::asset_page).await
    }

    async fn get_asset_issue_by_id(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::AssetIssueContract>, Status> {
        self.latest(req, reads::asset).await
    }

    async fn list_exchanges(&self, req: Request<EmptyMessage>) -> Result<Response<protocol::ExchangeList>, Status> {
        self.latest(req, reads::exchanges).await
    }

    async fn get_paginated_exchange_list(
        &self,
        req: Request<protocol::PaginatedMessage>,
    ) -> Result<Response<protocol::ExchangeList>, Status> {
        self.latest(req, reads::exchange_page).await
    }

    async fn get_exchange_by_id(&self, req: Request<BytesMessage>) -> Result<Response<protocol::Exchange>, Status> {
        self.latest(req, reads::exchange).await
    }

    async fn get_paginated_proposal_list(
        &self,
        req: Request<protocol::PaginatedMessage>,
    ) -> Result<Response<ProposalList>, Status> {
        self.latest(req, reads::proposal_page).await
    }

    // ----- Account resource queries -----

    async fn get_account_net(&self, req: Request<Account>) -> Result<Response<protocol::AccountNetMessage>, Status> {
        self.latest(req, reads::account_net).await
    }

    async fn get_account_resource(
        &self,
        req: Request<Account>,
    ) -> Result<Response<protocol::AccountResourceMessage>, Status> {
        self.latest(req, reads::account_resource).await
    }

    async fn get_available_unfreeze_count(
        &self,
        req: Request<protocol::GetAvailableUnfreezeCountRequestMessage>,
    ) -> Result<Response<protocol::GetAvailableUnfreezeCountResponseMessage>, Status> {
        self.latest(req, reads::unstakes_left).await
    }

    async fn get_can_withdraw_unfreeze_amount(
        &self,
        req: Request<protocol::CanWithdrawUnfreezeAmountRequestMessage>,
    ) -> Result<Response<protocol::CanWithdrawUnfreezeAmountResponseMessage>, Status> {
        self.latest(req, reads::withdrawable).await
    }

    // ----- Smart-contract metadata -----

    async fn get_contract(&self, req: Request<BytesMessage>) -> Result<Response<protocol::SmartContract>, Status> {
        self.latest(req, reads::contract).await
    }

    async fn get_bandwidth_prices(
        &self,
        req: Request<EmptyMessage>,
    ) -> Result<Response<protocol::PricesResponseMessage>, Status> {
        self.latest(req, reads::bandwidth_prices).await
    }

    async fn get_energy_prices(
        &self,
        req: Request<EmptyMessage>,
    ) -> Result<Response<protocol::PricesResponseMessage>, Status> {
        self.latest(req, reads::energy_prices).await
    }

    async fn get_memo_fee(
        &self,
        req: Request<EmptyMessage>,
    ) -> Result<Response<protocol::PricesResponseMessage>, Status> {
        self.latest(req, reads::memo_fee).await
    }

    // ----- Writer methods (build unsigned transactions) -----
    //
    // Each method checks the contract against the present state, as the
    // pool will, and gives an UNSIGNED transaction, which the client signs
    // locally (sha256 of raw_data, ECDSA with secp256k1) and broadcasts via
    // `broadcast_transaction`.
    //
    // Java-tron's API has both legacy (`Transaction` return) and `2`
    // variants (`TransactionExtention` return — adds txid + success
    // Return). We implement both for every contract type that has a
    // legacy form, because TronWeb defaults to the `2` variant but
    // older SDKs still use the legacy one.
    //
    // `permission_id` is always 0 here (owner permission). Multi-sig
    // callers can override post-build by setting `contract[0].permission_id`
    // before signing.

    async fn create_transaction(
        &self,
        req: Request<protocol::TransferContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::TransferContract, &req.into_inner(), 0)).await
    }
    async fn create_transaction2(
        &self,
        req: Request<protocol::TransferContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::TransferContract, &req.into_inner(), 0)).await
    }
    async fn transfer_asset(
        &self,
        req: Request<protocol::TransferAssetContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::TransferAssetContract, &req.into_inner(), 0)).await
    }
    async fn transfer_asset2(
        &self,
        req: Request<protocol::TransferAssetContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::TransferAssetContract, &req.into_inner(), 0)).await
    }
    async fn create_account(
        &self,
        req: Request<protocol::AccountCreateContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::AccountCreateContract, &req.into_inner(), 0)).await
    }
    async fn create_account2(
        &self,
        req: Request<protocol::AccountCreateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::AccountCreateContract, &req.into_inner(), 0)).await
    }
    async fn update_account(
        &self,
        req: Request<protocol::AccountUpdateContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::AccountUpdateContract, &req.into_inner(), 0)).await
    }
    async fn update_account2(
        &self,
        req: Request<protocol::AccountUpdateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::AccountUpdateContract, &req.into_inner(), 0)).await
    }
    async fn set_account_id(
        &self,
        req: Request<protocol::SetAccountIdContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::SetAccountIdContract, &req.into_inner(), 0)).await
    }
    async fn create_witness(
        &self,
        req: Request<protocol::WitnessCreateContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::WitnessCreateContract, &req.into_inner(), 0)).await
    }
    async fn create_witness2(
        &self,
        req: Request<protocol::WitnessCreateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::WitnessCreateContract, &req.into_inner(), 0)).await
    }
    async fn update_witness(
        &self,
        req: Request<protocol::WitnessUpdateContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::WitnessUpdateContract, &req.into_inner(), 0)).await
    }
    async fn update_witness2(
        &self,
        req: Request<protocol::WitnessUpdateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::WitnessUpdateContract, &req.into_inner(), 0)).await
    }
    async fn vote_witness_account(
        &self,
        req: Request<protocol::VoteWitnessContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::VoteWitnessContract, &req.into_inner(), 0)).await
    }
    async fn vote_witness_account2(
        &self,
        req: Request<protocol::VoteWitnessContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::VoteWitnessContract, &req.into_inner(), 0)).await
    }
    async fn create_asset_issue(
        &self,
        req: Request<protocol::AssetIssueContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::AssetIssueContract, &req.into_inner(), 0)).await
    }
    async fn create_asset_issue2(
        &self,
        req: Request<protocol::AssetIssueContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::AssetIssueContract, &req.into_inner(), 0)).await
    }
    async fn update_asset(
        &self,
        req: Request<protocol::UpdateAssetContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::UpdateAssetContract, &req.into_inner(), 0)).await
    }
    async fn update_asset2(
        &self,
        req: Request<protocol::UpdateAssetContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UpdateAssetContract, &req.into_inner(), 0)).await
    }
    async fn participate_asset_issue(
        &self,
        req: Request<protocol::ParticipateAssetIssueContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::ParticipateAssetIssueContract, &req.into_inner(), 0)).await
    }
    async fn participate_asset_issue2(
        &self,
        req: Request<protocol::ParticipateAssetIssueContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ParticipateAssetIssueContract, &req.into_inner(), 0)).await
    }
    async fn unfreeze_asset(
        &self,
        req: Request<protocol::UnfreezeAssetContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::UnfreezeAssetContract, &req.into_inner(), 0)).await
    }
    async fn unfreeze_asset2(
        &self,
        req: Request<protocol::UnfreezeAssetContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UnfreezeAssetContract, &req.into_inner(), 0)).await
    }
    async fn freeze_balance(
        &self,
        req: Request<protocol::FreezeBalanceContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::FreezeBalanceContract, &req.into_inner(), 0)).await
    }
    async fn freeze_balance2(
        &self,
        req: Request<protocol::FreezeBalanceContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::FreezeBalanceContract, &req.into_inner(), 0)).await
    }
    async fn freeze_balance_v2(
        &self,
        req: Request<protocol::FreezeBalanceV2Contract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::FreezeBalanceV2Contract, &req.into_inner(), 0)).await
    }
    async fn unfreeze_balance(
        &self,
        req: Request<protocol::UnfreezeBalanceContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::UnfreezeBalanceContract, &req.into_inner(), 0)).await
    }
    async fn unfreeze_balance2(
        &self,
        req: Request<protocol::UnfreezeBalanceContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UnfreezeBalanceContract, &req.into_inner(), 0)).await
    }
    async fn unfreeze_balance_v2(
        &self,
        req: Request<protocol::UnfreezeBalanceV2Contract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UnfreezeBalanceV2Contract, &req.into_inner(), 0)).await
    }
    async fn withdraw_balance(
        &self,
        req: Request<protocol::WithdrawBalanceContract>,
    ) -> Result<Response<Transaction>, Status> {
        self.made(wrap_contract(ContractType::WithdrawBalanceContract, &req.into_inner(), 0)).await
    }
    async fn withdraw_balance2(
        &self,
        req: Request<protocol::WithdrawBalanceContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::WithdrawBalanceContract, &req.into_inner(), 0)).await
    }
    async fn withdraw_expire_unfreeze(
        &self,
        req: Request<protocol::WithdrawExpireUnfreezeContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::WithdrawExpireUnfreezeContract, &req.into_inner(), 0)).await
    }
    async fn delegate_resource(
        &self,
        req: Request<protocol::DelegateResourceContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::DelegateResourceContract, &req.into_inner(), 0)).await
    }
    async fn un_delegate_resource(
        &self,
        req: Request<protocol::UnDelegateResourceContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UnDelegateResourceContract, &req.into_inner(), 0)).await
    }
    async fn cancel_all_unfreeze_v2(
        &self,
        req: Request<protocol::CancelAllUnfreezeV2Contract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::CancelAllUnfreezeV2Contract, &req.into_inner(), 0)).await
    }
    async fn proposal_create(
        &self,
        req: Request<protocol::ProposalCreateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ProposalCreateContract, &req.into_inner(), 0)).await
    }
    async fn proposal_approve(
        &self,
        req: Request<protocol::ProposalApproveContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ProposalApproveContract, &req.into_inner(), 0)).await
    }
    async fn proposal_delete(
        &self,
        req: Request<protocol::ProposalDeleteContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ProposalDeleteContract, &req.into_inner(), 0)).await
    }
    async fn exchange_create(
        &self,
        req: Request<protocol::ExchangeCreateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ExchangeCreateContract, &req.into_inner(), 0)).await
    }
    async fn exchange_inject(
        &self,
        req: Request<protocol::ExchangeInjectContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ExchangeInjectContract, &req.into_inner(), 0)).await
    }
    async fn exchange_withdraw(
        &self,
        req: Request<protocol::ExchangeWithdrawContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ExchangeWithdrawContract, &req.into_inner(), 0)).await
    }
    async fn exchange_transaction(
        &self,
        req: Request<protocol::ExchangeTransactionContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ExchangeTransactionContract, &req.into_inner(), 0)).await
    }
    async fn market_sell_asset(
        &self,
        req: Request<protocol::MarketSellAssetContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::MarketSellAssetContract, &req.into_inner(), 0)).await
    }
    async fn market_cancel_order(
        &self,
        req: Request<protocol::MarketCancelOrderContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::MarketCancelOrderContract, &req.into_inner(), 0)).await
    }
    async fn update_setting(
        &self,
        req: Request<protocol::UpdateSettingContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UpdateSettingContract, &req.into_inner(), 0)).await
    }
    async fn update_energy_limit(
        &self,
        req: Request<protocol::UpdateEnergyLimitContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UpdateEnergyLimitContract, &req.into_inner(), 0)).await
    }
    async fn clear_contract_abi(
        &self,
        req: Request<protocol::ClearAbiContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::ClearAbiContract, &req.into_inner(), 0)).await
    }
    async fn account_permission_update(
        &self,
        req: Request<protocol::AccountPermissionUpdateContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::AccountPermissionUpdateContract, &req.into_inner(), 0)).await
    }
    async fn update_brokerage(
        &self,
        req: Request<protocol::UpdateBrokerageContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::UpdateBrokerageContract, &req.into_inner(), 0)).await
    }
    async fn deploy_contract(
        &self,
        req: Request<protocol::CreateSmartContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.told(wrap_contract(ContractType::CreateSmartContract, &req.into_inner(), 0)).await
    }
    async fn trigger_contract(
        &self,
        req: Request<protocol::TriggerSmartContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        let asked = req.into_inner();
        run_blocking(|| triggered(&self.state, &asked)).await.map(Response::new)
    }

    // ----- Reward / brokerage / delegation -----

    async fn get_brokerage_info(&self, req: Request<BytesMessage>) -> Result<Response<NumberMessage>, Status> {
        self.latest(req, reads::brokerage).await
    }

    async fn get_reward_info(&self, req: Request<BytesMessage>) -> Result<Response<NumberMessage>, Status> {
        self.latest(req, reads::reward).await
    }

    async fn get_delegated_resource_account_index(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::DelegatedResourceAccountIndex>, Status> {
        self.latest(req, reads::delegation_index).await
    }

    async fn get_delegated_resource_account_index_v2(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::DelegatedResourceAccountIndex>, Status> {
        self.latest(req, reads::delegation_index_v2).await
    }

    async fn get_can_delegated_max_size(
        &self,
        req: Request<protocol::CanDelegatedMaxSizeRequestMessage>,
    ) -> Result<Response<protocol::CanDelegatedMaxSizeResponseMessage>, Status> {
        self.latest(req, reads::can_delegate).await
    }

    // ----- Asset by-account scan -----

    async fn get_asset_issue_by_account(
        &self,
        req: Request<Account>,
    ) -> Result<Response<protocol::AssetIssueList>, Status> {
        self.latest(req, reads::assets_of).await
    }

    // ----- Witness pagination -----

    async fn get_paginated_now_witness_list(
        &self,
        req: Request<protocol::PaginatedMessage>,
    ) -> Result<Response<WitnessList>, Status> {
        self.latest(req, reads::latest_witness_page).await
    }

    // ----- Block balance trace -----

    async fn get_block_balance_trace(
        &self,
        req: Request<protocol::block_balance_trace::BlockIdentifier>,
    ) -> Result<Response<protocol::BlockBalanceTrace>, Status> {
        let asked = req.into_inner();
        let found = run_blocking(|| reads::balance_changes(&self.state, &asked)).await;
        found.map(Response::new).map_err(thrown)
    }

    // ----- Contract metadata (full = ContractStore + bytecode) -----

    async fn get_contract_info(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::SmartContractDataWrapper>, Status> {
        self.latest(req, reads::contract_info).await
    }

    // ----- Results of transactions -----

    async fn get_transaction_info_by_id(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::TransactionInfo>, Status> {
        self.latest_blocks(req, reads::transaction_info).await
    }

    async fn get_transaction_info_by_block_num(
        &self,
        req: Request<NumberMessage>,
    ) -> Result<Response<protocol::TransactionInfoList>, Status> {
        self.latest_blocks(req, reads::block_infos).await
    }

    async fn get_transaction_from_pending(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<Transaction>, Status> {
        let found = tron_rpc::methods::pending_transaction(&req.into_inner().value, &self.state);
        Ok(Response::new(found.map_or_else(Default::default, |(transaction, _)| transaction)))
    }

    // ----- The transaction of any contract -----

    async fn create_common_transaction(
        &self,
        req: Request<Transaction>,
    ) -> Result<Response<TransactionExtention>, Status> {
        let asked = req.into_inner().raw_data.map_or_else(Vec::new, |raw| raw.contract);
        let why = match <[Contract; 1]>::try_from(asked) {
            // The rest of the transaction is not taken over, nor the permission.
            Ok([Contract { r#type, parameter, .. }]) => {
                return self.told(Contract { r#type, parameter, ..Default::default() }).await;
            }
            Err(none) if none.is_empty() => "No contract!".to_string(),
            Err(more) => format!("contract size should be exactly 1, this is extend feature ,actual :{}", more.len()),
        };
        Ok(Response::new(extention(Err(RpcError::invalid_request(why)))))
    }

    // ----- Multi-sig math -----

    async fn get_transaction_sign_weight(
        &self,
        req: Request<Transaction>,
    ) -> Result<Response<protocol::TransactionSignWeight>, Status> {
        self.latest(req, reads::sign_weight).await
    }

    async fn get_transaction_approved_list(
        &self,
        req: Request<Transaction>,
    ) -> Result<Response<protocol::TransactionApprovedList>, Status> {
        self.latest(req, reads::approved_list).await
    }

    // ----- Market queries (DEX) -----

    async fn get_market_order_by_id(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::MarketOrder>, Status> {
        self.latest(req, reads::market_order).await
    }

    async fn get_market_order_by_account(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::MarketOrderList>, Status> {
        self.latest(req, reads::market_orders_of).await
    }

    async fn get_market_pair_list(
        &self,
        req: Request<EmptyMessage>,
    ) -> Result<Response<protocol::MarketOrderPairList>, Status> {
        self.latest(req, reads::market_pairs).await
    }

    async fn get_market_price_by_pair(
        &self,
        req: Request<protocol::MarketOrderPair>,
    ) -> Result<Response<protocol::MarketPriceList>, Status> {
        self.latest(req, reads::market_prices).await
    }

    // ----- Asset by-name (v1 store) -----

    async fn get_asset_issue_by_name(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::AssetIssueContract>, Status> {
        self.latest(req, reads::asset_by_name).await
    }

    async fn get_asset_issue_list_by_name(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::AssetIssueList>, Status> {
        self.latest(req, reads::assets_by_name).await
    }

    // ----- Market order list by pair (prefix scan) -----

    async fn get_market_order_list_by_pair(
        &self,
        req: Request<protocol::MarketOrderPair>,
    ) -> Result<Response<protocol::MarketOrderList>, Status> {
        self.latest(req, reads::market_orders).await
    }

    // ----- Read-only VM execution (trigger_constant + estimate_energy) -----

    async fn trigger_constant_contract(
        &self,
        req: Request<protocol::TriggerSmartContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        self.latest_whole(req, reads::constant_call).await
    }

    async fn estimate_energy(
        &self,
        req: Request<protocol::TriggerSmartContract>,
    ) -> Result<Response<protocol::EstimateEnergyMessage>, Status> {
        self.latest(req, reads::energy_estimate).await
    }

    async fn buy_storage(
        &self,
        req: Request<protocol::BuyStorageContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        not_there("BuyStorage", req)
    }
    async fn buy_storage_bytes(
        &self,
        req: Request<protocol::BuyStorageBytesContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        not_there("BuyStorageBytes", req)
    }
    async fn sell_storage(
        &self,
        req: Request<protocol::SellStorageContract>,
    ) -> Result<Response<TransactionExtention>, Status> {
        not_there("SellStorage", req)
    }

    // =========================================================
    // Shielded TRC-20 — Sapling key-derivation helpers
    //
    // Stateless `(ak, nk, ivk, d, …)` derivation. Delegate to the
    // typed helpers in `crate::shielded` so the same code is reusable
    // outside the trait impl (and so the trait body stays narrow).
    // =========================================================

    async fn get_spending_key(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<BytesMessage>, Status> {
        crate::shielded::get_spending_key().map(Response::new)
    }

    async fn get_expanded_spending_key(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<protocol::ExpandedSpendingKeyMessage>, Status> {
        crate::shielded::get_expanded_spending_key(&req.into_inner().value).map(Response::new)
    }

    async fn get_ak_from_ask(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<BytesMessage>, Status> {
        crate::shielded::get_ak_from_ask(&req.into_inner().value).map(Response::new)
    }

    async fn get_nk_from_nsk(
        &self,
        req: Request<BytesMessage>,
    ) -> Result<Response<BytesMessage>, Status> {
        crate::shielded::get_nk_from_nsk(&req.into_inner().value).map(Response::new)
    }

    async fn get_incoming_viewing_key(
        &self,
        req: Request<protocol::ViewingKeyMessage>,
    ) -> Result<Response<protocol::IncomingViewingKeyMessage>, Status> {
        crate::shielded::get_incoming_viewing_key(req.into_inner()).map(Response::new)
    }

    async fn get_diversifier(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<protocol::DiversifierMessage>, Status> {
        crate::shielded::get_diversifier().map(Response::new)
    }

    async fn get_zen_payment_address(
        &self,
        req: Request<protocol::IncomingViewingKeyDiversifierMessage>,
    ) -> Result<Response<protocol::PaymentAddressMessage>, Status> {
        crate::shielded::get_zen_payment_address(req.into_inner()).map(Response::new)
    }

    async fn get_rcm(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<BytesMessage>, Status> {
        crate::shielded::get_rcm().map(Response::new)
    }

    async fn get_new_shielded_address(
        &self,
        _: Request<EmptyMessage>,
    ) -> Result<Response<protocol::ShieldedAddressInfo>, Status> {
        crate::shielded::get_new_shielded_address().map(Response::new)
    }

    async fn is_spend(
        &self,
        req: Request<protocol::NoteParameters>,
    ) -> Result<Response<protocol::SpendResult>, Status> {
        self.latest_notes(req, crate::shielded::is_spend).await
    }

    async fn is_shielded_trc20_contract_note_spent(
        &self,
        req: Request<protocol::NfTrc20Parameters>,
    ) -> Result<Response<protocol::NullifierResult>, Status> {
        self.latest_notes(req, trc20_note_spent).await
    }

    // =========================================================
    // Shielded TRC-20 / native — TX construction, scan, sig.
    //
    // FULLY IMPLEMENTED in-process: the Sapling MPC proving
    // parameters are embedded via `wagyu-zcash-parameters` (no
    // download, no JNI — java needs librustzcash through the FFI for
    // the same job), Groth16 proofs run through `bellman` on a
    // blocking thread (~1-2 s per spend/output), note scanning
    // trial-decrypts with `sapling-crypto`'s ChaCha20-Poly1305, and
    // spend-auth / binding signatures use `redjubjub`. See
    // `prover.rs` (proof construction), `zen_builder.rs`
    // (mint/transfer/burn parameter assembly + calldata packing) and
    // `shielded.rs` (key derivation, vouchers, scanning).
    // =========================================================

    async fn create_shielded_transaction(
        &self,
        req: Request<protocol::PrivateParameters>,
    ) -> Result<Response<TransactionExtention>, Status> {
        let params = req.into_inner();
        let builder =
            crate::zen_builder::ZenTransactionBuilder::from_private_parameters(&params)?;
        // Run the prover on a blocking thread — Groth16 takes ~1-2s
        // per spend/output and we don't want to stall the tokio
        // executor.
        let state = self.state.clone();
        let result = tokio::task::spawn_blocking(move || {
            let mut rng = rand::rngs::OsRng;
            builder.build_native(&state, &mut rng)
        })
        .await
        .map_err(|e| Status::internal(format!("prover task join: {e}")))??;
        Ok(Response::new(result))
    }

    async fn create_shielded_transaction_without_spend_auth_sig(
        &self,
        req: Request<protocol::PrivateParametersWithoutAsk>,
    ) -> Result<Response<TransactionExtention>, Status> {
        let params = req.into_inner();
        let builder =
            crate::zen_builder::ZenTransactionBuilder::from_private_parameters_without_ask(
                &params,
            )?;
        let state = self.state.clone();
        let result = tokio::task::spawn_blocking(move || {
            let mut rng = rand::rngs::OsRng;
            builder.build_native(&state, &mut rng)
        })
        .await
        .map_err(|e| Status::internal(format!("prover task join: {e}")))??;
        Ok(Response::new(result))
    }

    async fn create_spend_auth_sig(
        &self,
        req: Request<protocol::SpendAuthSigParameters>,
    ) -> Result<Response<BytesMessage>, Status> {
        // Implementation of the Sapling `SpendAuthSig` over RedJubjub:
        //   1. Parse `ask` (32-byte ASK scalar) and `alpha` (32-byte
        //      randomizer scalar) into the Jubjub scalar field.
        //   2. Compute the randomized signing scalar `rsk = ask + alpha`
        //      (the spec's `\rho` randomization).
        //   3. Build a `redjubjub::SigningKey<SpendAuth>` from rsk's
        //      bytes and sign `tx_hash`.
        //
        // Returns the 64-byte serialized signature. Matches java-tron's
        // `createSpendAuthSig` wire output byte-for-byte modulo the
        // per-call randomness in the signing nonce — which the protocol
        // expects to differ.
        use jubjub::Scalar;
        use redjubjub::{SigningKey, SpendAuth};
        let params = req.into_inner();
        let ask_bytes: [u8; 32] = params.ask.as_slice().try_into().map_err(|_| {
            Status::invalid_argument("ask must be 32 bytes")
        })?;
        let alpha_bytes: [u8; 32] = params.alpha.as_slice().try_into().map_err(|_| {
            Status::invalid_argument("alpha must be 32 bytes")
        })?;
        let ask_scalar = Scalar::from_bytes(&ask_bytes);
        if ask_scalar.is_none().into() {
            return Err(Status::invalid_argument(
                "ask is not a valid Jubjub scalar",
            ));
        }
        let alpha_scalar = Scalar::from_bytes(&alpha_bytes);
        if alpha_scalar.is_none().into() {
            return Err(Status::invalid_argument(
                "alpha is not a valid Jubjub scalar",
            ));
        }
        let ask_scalar = ask_scalar.unwrap();
        let alpha_scalar = alpha_scalar.unwrap();
        let rsk_scalar = ask_scalar + alpha_scalar;
        let rsk_bytes: [u8; 32] = rsk_scalar.to_bytes();
        let signing_key: SigningKey<SpendAuth> = rsk_bytes.try_into().map_err(|_| {
            Status::invalid_argument(
                "randomized signing key (ask + alpha) is not valid for RedJubjub",
            )
        })?;
        // RedJubjub sign needs a CSPRNG for the nonce. We use the
        // process-wide OsRng exposed by `rand_core` — same source the
        // standard sapling-crypto path uses.
        use rand_core::OsRng;
        let signature = signing_key.sign(OsRng, &params.tx_hash);
        let sig_bytes: [u8; 64] = signature.into();
        Ok(Response::new(BytesMessage {
            value: sig_bytes.to_vec(),
        }))
    }

    async fn create_shield_nullifier(
        &self,
        req: Request<protocol::NfParameters>,
    ) -> Result<Response<BytesMessage>, Status> {
        // java-tron path: Wallet.createShieldNullifier →
        // librustzcashComputeNf(d, pk_d, value, rcm, ak, nk, position).
        // We reconstruct the sapling-crypto Note and call `note.nf(&nk,
        // position)` — the position comes from the voucher's tree size
        // per `IncrementalMerkleVoucherContainer.position()`. `ak` is
        // accepted in the message but unused for nullifier derivation
        // (Sapling's `nf` is a function of nk + ρ only); java-tron's
        // FFI also doesn't use `ak` in the underlying compute.
        let params = req.into_inner();
        let nf = compute_shielded_nullifier(&params).map_err(Status::invalid_argument)?;
        Ok(Response::new(BytesMessage { value: nf.to_vec() }))
    }

    async fn create_shielded_contract_parameters(
        &self,
        req: Request<protocol::PrivateShieldedTrc20Parameters>,
    ) -> Result<Response<protocol::ShieldedTrc20Parameters>, Status> {
        let params = req.into_inner();
        let builder = crate::zen_builder::ShieldedTrc20Builder::from_private_trc20(&params)?;
        let result = tokio::task::spawn_blocking(move || {
            let mut rng = rand::rngs::OsRng;
            builder.build_trc20(true, &mut rng)
        })
        .await
        .map_err(|e| Status::internal(format!("prover task join: {e}")))??;
        Ok(Response::new(result))
    }

    async fn create_shielded_contract_parameters_without_ask(
        &self,
        req: Request<protocol::PrivateShieldedTrc20ParametersWithoutAsk>,
    ) -> Result<Response<protocol::ShieldedTrc20Parameters>, Status> {
        let params = req.into_inner();
        let builder =
            crate::zen_builder::ShieldedTrc20Builder::from_private_trc20_without_ask(&params)?;
        let result = tokio::task::spawn_blocking(move || {
            let mut rng = rand::rngs::OsRng;
            builder.build_trc20(false, &mut rng)
        })
        .await
        .map_err(|e| Status::internal(format!("prover task join: {e}")))??;
        Ok(Response::new(result))
    }

    async fn scan_note_by_ivk(
        &self,
        req: Request<protocol::IvkDecryptParameters>,
    ) -> Result<Response<protocol::DecryptNotes>, Status> {
        self.latest_notes(req, crate::shielded::scan_note_by_ivk).await
    }

    async fn scan_and_mark_note_by_ivk(
        &self,
        req: Request<protocol::IvkDecryptAndMarkParameters>,
    ) -> Result<Response<protocol::DecryptNotesMarked>, Status> {
        self.latest_notes(req, crate::shielded::scan_and_mark_note_by_ivk).await
    }

    async fn scan_note_by_ovk(
        &self,
        req: Request<protocol::OvkDecryptParameters>,
    ) -> Result<Response<protocol::DecryptNotes>, Status> {
        self.latest_notes(req, crate::shielded::scan_note_by_ovk).await
    }

    async fn scan_shielded_trc20_notes_by_ivk(
        &self,
        req: Request<protocol::IvkDecryptTrc20Parameters>,
    ) -> Result<Response<protocol::DecryptNotesTrc20>, Status> {
        self.latest_notes(req, crate::shielded::scan_shielded_trc20_notes_by_ivk).await
    }

    async fn scan_shielded_trc20_notes_by_ovk(
        &self,
        req: Request<protocol::OvkDecryptTrc20Parameters>,
    ) -> Result<Response<protocol::DecryptNotesTrc20>, Status> {
        self.latest_notes(req, crate::shielded::scan_shielded_trc20_notes_by_ovk).await
    }

    async fn get_shield_transaction_hash(
        &self,
        request: Request<Transaction>,
    ) -> Result<Response<BytesMessage>, Status> {
        // Over the network it is answered from the bytes of the request
        // (`crate::broadcast`).
        shield_transaction_hash(&prost::Message::encode_to_vec(request.get_ref())).map(Response::new)
    }

    async fn get_trigger_input_for_shielded_trc20_contract(
        &self,
        req: Request<protocol::ShieldedTrc20TriggerContractParameters>,
    ) -> Result<Response<BytesMessage>, Status> {
        crate::shielded::get_trigger_input_for_shielded_trc20_contract(req.into_inner())
            .map(Response::new)
    }

    async fn get_merkle_tree_voucher_info(
        &self,
        req: Request<protocol::OutputPointInfo>,
    ) -> Result<Response<protocol::IncrementalMerkleVoucherInfo>, Status> {
        self.latest_notes(req, crate::shielded::get_merkle_tree_voucher_info).await
    }

    // (Every Wallet trait method now has a real implementation
    // above; see the file-level doc for the three response classes.)

}

// =============================================================================
// Server bootstrap
// =============================================================================

/// gRPC transport limits (C3). Without these, a single connection can
/// open unlimited concurrent HTTP/2 streams and run requests with no time
/// bound, letting one peer exhaust the blocking pool / memory (amplifies
/// the prover and per-call scan RPCs). Values are generous for legit
/// wallet / query traffic. `max_decoding` matches tonic's 4 MiB default —
/// set explicitly so it's bounded regardless of upstream defaults.
const GRPC_MAX_DECODING_BYTES: usize = 4 * 1024 * 1024;
const GRPC_CONCURRENCY_PER_CONN: usize = 256;
const GRPC_MAX_CONCURRENT_STREAMS: u32 = 256;
const GRPC_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

pub async fn start_server(
    state: RpcState,
    addr: SocketAddr,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
) -> Result<(), tonic::codegen::StdError> {
    start_server_with_limits(
        state,
        addr,
        shutdown,
        tron_rpc::RateLimitRegistry::empty(),
        tron_rpc::GlobalRateLimiter::disabled(),
    )
    .await
}

/// [`start_server`] with rate-limit enforcement: the per-method
/// registry comes from `rate.limiter.rpc` config rows
/// (`protocol.Wallet/GetAccount`-style components), the global limiter
/// from `rate.limiter.global*`. Overruns answer `RESOURCE_EXHAUSTED`
/// — java-tron's `RateLimiterInterceptor` semantics.
pub async fn start_server_with_limits(
    state: RpcState,
    addr: SocketAddr,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    limits: tron_rpc::RateLimitRegistry,
    global: tron_rpc::GlobalRateLimiter,
) -> Result<(), tonic::codegen::StdError> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    start_server_with_limits_and_gates(state, listener, shutdown, limits, global, false).await
}

/// [`start_server_with_limits`] plus the lite-fullnode history gate
/// (java `LiteFnQueryGrpcInterceptor`): `lite_gate = true` closes the
/// history-query methods with `UNAVAILABLE`. The caller has bound the
/// listener: that the address could be taken is known before anything is served.
pub async fn start_server_with_limits_and_gates(
    state: RpcState,
    listener: tokio::net::TcpListener,
    shutdown: impl std::future::Future<Output = ()> + Send + 'static,
    limits: tron_rpc::RateLimitRegistry,
    global: tron_rpc::GlobalRateLimiter,
    lite_gate: bool,
) -> Result<(), tonic::codegen::StdError> {
    let addr = listener.local_addr()?;
    // As `serve` would open it itself: TCP_NODELAY on, no keepalive.
    let incoming = tonic::transport::server::TcpIncoming::from_listener(listener, true, None)?;
    let rate_limit_layer = (!limits.is_empty() || !global.is_disabled())
        .then(|| crate::rate_limit::GrpcRateLimitLayer::new(limits, global));
    let lite_gate_layer = lite_gate.then_some(crate::rate_limit::LiteGateLayer);
    let firehose = state.firehose.clone();
    let wallet = WalletService::new(state);
    let wallet_solidity = wallet.clone();
    let database = wallet.clone();
    tracing::info!(%addr, "gRPC server listening (Wallet + WalletSolidity + Database)");
    Server::builder()
        .layer(tower::util::option_layer(lite_gate_layer))
        .layer(tower::util::option_layer(rate_limit_layer))
        .timeout(GRPC_REQUEST_TIMEOUT)
        .concurrency_limit_per_connection(GRPC_CONCURRENCY_PER_CONN)
        .max_concurrent_streams(Some(GRPC_MAX_CONCURRENT_STREAMS))
        .add_service(crate::broadcast::WalletOverBytes::new(wallet, GRPC_MAX_DECODING_BYTES))
        .add_service(
            WalletSolidityServer::new(wallet_solidity)
                .max_decoding_message_size(GRPC_MAX_DECODING_BYTES),
        )
        .add_service(
            DatabaseServer::new(database).max_decoding_message_size(GRPC_MAX_DECODING_BYTES),
        )
        // The firehose tail — mounted only when the node runs the
        // durable log ([index.firehose] enable = true).
        .add_optional_service(firehose.map(|handle| {
            crate::firehose_proto::firehose_server::FirehoseServer::new(
                crate::firehose::FirehoseService::new(handle),
            )
        }))
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await?;
    Ok(())
}
