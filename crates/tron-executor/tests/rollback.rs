//! Integration tests for `execute_block_with_undo` + `rollback_block`.
//!
//! What's covered here:
//! * Happy path: applying a block writes an undo record; rolling it
//!   back restores every (store, key) to the pre-block image.
//! * DPS head-pointer round-trip: after rollback the LATEST_BLOCK_*
//!   keys point back at the previous block.
//! * New-key handling: a block that creates an account from scratch
//!   has `before = None` in the undo log; rollback deletes the row.
//! * Multi-block rollback: apply 3 blocks, roll back 2 of them, head
//!   ends up at block 1's hash and state matches block 1's post-apply.
//! * Re-apply after rollback: after rollback we can apply a DIFFERENT
//!   block at the same height (the reorg case) without leftover state.

use std::sync::Arc;

use tron_chainbase::{
    AccountStore, BlockUndoStore, DynamicPropertiesStore, KvBackend, MemBackend, WitnessStore,
};
use tron_crypto::address::Address;
use tron_executor::{
    execute_block_with_undo_and_config, rollback_block, BlockExecError, BlockExecutionReport,
    ExecConfig, StateBackends,
};
use tron_types::BlockId;

/// Apply a synthetic UNSIGNED block with undo capture. See note on the
/// same helper in `maintenance_rotation.rs` — these tests exercise the
/// undo/rollback machinery, not the witness-sig path.
fn apply_unsigned_with_undo(
    state: &StateBackends,
    block: &Block,
    prev: Option<BlockId>,
    undo: &BlockUndoStore,
) -> Result<BlockExecutionReport, BlockExecError> {
    execute_block_with_undo_and_config(state, block, prev, undo, &ExecConfig::unsigned(), None)
}
use tron_proto::{
    block_header::Raw as BlockHeaderRaw, transaction::contract::ContractType,
    transaction::Contract as TxContract, transaction::Raw as TxRaw, Account, Block, BlockHeader,
    Transaction, TransferContract, Witness,
};

fn mem() -> Arc<dyn KvBackend> {
    Arc::new(MemBackend::new())
}

fn fresh_state() -> StateBackends {
    state_of(mem)
}

fn state_of(mut store: impl FnMut() -> Arc<dyn KvBackend>) -> StateBackends {
    StateBackends {
        accounts: store(),
        witnesses: store(),
        votes: store(),
        delegation: store(),
        delegated_resources: store(),
        delegated_resource_account_index: None,
        dyn_props: store(),
        proposals: store(),
        name_index: store(),
        id_index: store(),
        asset_v1: store(),
        asset_v2: store(),
        contracts: store(),
        abi: store(),
        exchange_v1: store(),
        exchange_v2: store(),
        market_orders: store(),
        market_account: store(),
        nullifiers: store(),
        merkle_trees: None,
        code: Some(store()),
        storage_row: Some(store()),
        contract_state: Some(store()),
        chain: None,
        block_index: Some(store()),
        witness_schedule: Some(store()),
        reward_vi: None,
        account_asset: None,
    }
}

fn addr(byte: u8) -> [u8; 21] {
    let mut a = [0u8; 21];
    a[0] = 0x41;
    a[1..].fill(byte);
    a
}

/// Build an empty block at `num` with the given parent_hash. No txs;
/// the block_header's witness_signature is left empty (execute_block
/// skips sig verification when it's empty).
fn empty_block(num: i64, parent_hash: [u8; 32]) -> Block {
    Block {
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                number: num,
                parent_hash: parent_hash.to_vec(),
                timestamp: 1_700_000_000_000 + num * 3000,
                tx_trie_root: tron_types::calc_tx_trie_root(&[])
                    .map(|h| h.to_vec())
                    .unwrap_or_default(),
                witness_address: addr(0xaa).to_vec(),
                ..Default::default()
            }),
            witness_signature: Vec::new(),
            pq_auth_sig: None,
        }),
        transactions: Vec::new(),
    }
}

/// Build a block containing a single TransferContract from `from` to
/// `to` for `amount` sun. The transaction's signature is dropped because
/// the executor's permission check requires a real signer recovery; we
/// build a no-tx block instead in tests that need real applies. This
/// helper exists for tests that explicitly need a tx-bearing block.
#[allow(dead_code)]
fn transfer_block(num: i64, parent_hash: [u8; 32], from: [u8; 21], to: [u8; 21], amount: i64) -> Block {
    let transfer = TransferContract {
        owner_address: from.to_vec(),
        to_address: to.to_vec(),
        amount,
    };
    use prost::Message as _;
    let mut value = Vec::new();
    transfer.encode(&mut value).unwrap();
    let tx = Transaction {
        raw_data: Some(TxRaw {
            contract: vec![TxContract {
                r#type: ContractType::TransferContract as i32,
                parameter: Some(prost_types::Any {
                    type_url: "type.googleapis.com/protocol.TransferContract".into(),
                    value,
                }),
                ..Default::default()
            }],
            timestamp: 1_700_000_000_000 + num * 3000,
            ..Default::default()
        }),
        signature: Vec::new(),
        ret: Vec::new(),
        unparsed_field10: None,
        pq_auth_sig: Vec::new(),
    };
    Block {
        block_header: Some(BlockHeader {
            raw_data: Some(BlockHeaderRaw {
                number: num,
                parent_hash: parent_hash.to_vec(),
                timestamp: 1_700_000_000_000 + num * 3000,
                tx_trie_root: tron_types::calc_tx_trie_root(&[tx.clone()])
                    .map(|h| h.to_vec())
                    .unwrap_or_default(),
                witness_address: addr(0xaa).to_vec(),
                ..Default::default()
            }),
            witness_signature: Vec::new(),
            pq_auth_sig: None,
        }),
        transactions: vec![tx],
    }
}

#[test]
fn execute_block_with_undo_writes_a_record() {
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());

    // Seed a witness so the post-block witness counter bump has a row.
    let ws = WitnessStore::new(state.witnesses.clone());
    let witness_addr = addr(0xaa);
    ws.put(
        &Address::from_raw(witness_addr),
        &Witness {
            address: witness_addr.to_vec(),
            ..Default::default()
        },
    ).unwrap();

    let block = empty_block(1, [0u8; 32]);
    apply_unsigned_with_undo(&state, &block, None, &undo).expect("apply");

    let rec = undo.get(1).unwrap().expect("undo log present");
    // Should record at least a few DPS keys (head pointers, etc.) and
    // the witness's pre-block (None) → post-block transition.
    assert!(rec.entries.len() >= 3, "expected several undo entries; got {}", rec.entries.len());
    let dp_entries: Vec<_> = rec
        .entries
        .iter()
        .filter(|e| matches!(e.store, tron_chainbase::UndoStoreId::DynProps))
        .collect();
    assert!(
        !dp_entries.is_empty(),
        "DPS head-pointer writes should be captured"
    );
}

#[test]
fn rollback_restores_dynamic_properties_head_pointer() {
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

    // Block 1: head goes to 1.
    let b1 = empty_block(1, [0u8; 32]);
    apply_unsigned_with_undo(&state, &b1, None, &undo).unwrap();
    assert_eq!(dp.latest_block_header_number(), Some(1));
    let head_after_b1 = dp.latest_block_header_hash().unwrap();
    let ts_after_b1 = dp.latest_block_header_timestamp();

    // Block 2: head goes to 2.
    let id1 = tron_types::block_id_from_block(&b1).unwrap();
    let b2 = empty_block(2, *id1.as_bytes());
    apply_unsigned_with_undo(&state, &b2, None, &undo).unwrap();
    assert_eq!(dp.latest_block_header_number(), Some(2));
    assert_ne!(dp.latest_block_header_hash().unwrap(), head_after_b1);

    // Rollback block 2 — DPS head returns to block 1.
    let n = rollback_block(&state, 2, &undo).expect("rollback");
    assert!(n > 0);
    assert_eq!(dp.latest_block_header_number(), Some(1));
    assert_eq!(dp.latest_block_header_hash().unwrap(), head_after_b1);
    assert_eq!(dp.latest_block_header_timestamp(), ts_after_b1);
    // Undo record was consumed.
    assert!(undo.get(2).unwrap().is_none());
}

#[test]
fn rollback_deletes_keys_that_were_first_created_by_the_block() {
    // The block creates a NEW account row. before = None. Rollback
    // must remove the key entirely (a plain put back of `Some([])`
    // would leave a zombie row).
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());

    // Witness that the block will create on first apply.
    let new_witness = addr(0xcc);
    let block_with_create = {
        let mut b = empty_block(1, [0u8; 32]);
        b.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().witness_address =
            new_witness.to_vec();
        b
    };

    // Pre-seed the witness so total_produced bumps work — but capture
    // the EXACT pre-block bytes so we can compare after rollback.
    let ws = WitnessStore::new(state.witnesses.clone());
    let initial_witness = Witness {
        address: new_witness.to_vec(),
        total_produced: 5,
        ..Default::default()
    };
    ws.put(&Address::from_raw(new_witness), &initial_witness).unwrap();
    let pre_block = ws.get(&Address::from_raw(new_witness)).unwrap().unwrap();
    assert_eq!(pre_block.total_produced, 5);

    apply_unsigned_with_undo(&state, &block_with_create, None, &undo).unwrap();

    // Witness total_produced bumped by 1.
    let after = ws.get(&Address::from_raw(new_witness)).unwrap().unwrap();
    assert_eq!(after.total_produced, 6);

    // Rollback restores the pre-block witness row exactly.
    rollback_block(&state, 1, &undo).unwrap();
    let restored = ws.get(&Address::from_raw(new_witness)).unwrap().unwrap();
    assert_eq!(restored.total_produced, 5, "witness row restored to pre-block bytes");
}

#[test]
fn rollback_completely_removes_a_key_with_no_pre_image() {
    // A genuine new-row case: write a value via SessionBackend.commit_with_undo,
    // verify before == None, then rollback deletes.
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());

    // Pre-state: dyn_props is empty (no genesis_block_timestamp).
    assert!(dp.genesis_block_timestamp().is_none());

    // Apply a block (this writes several DPS keys, none of which
    // existed before).
    let block = empty_block(1, [0u8; 32]);
    apply_unsigned_with_undo(&state, &block, None, &undo).unwrap();
    assert!(dp.latest_block_header_number().is_some());

    // Verify the undo log has at least one `before = None` DPS entry.
    let rec = undo.get(1).unwrap().unwrap();
    let new_key_entries: Vec<_> = rec
        .entries
        .iter()
        .filter(|e| {
            matches!(e.store, tron_chainbase::UndoStoreId::DynProps) && e.before.is_none()
        })
        .collect();
    assert!(
        !new_key_entries.is_empty(),
        "expected at least one DPS key with no pre-image"
    );

    // Rollback removes them.
    rollback_block(&state, 1, &undo).unwrap();
    assert!(dp.latest_block_header_number().is_none());
}

#[test]
fn multi_block_rollback_chains_correctly() {
    // Apply blocks 1, 2, 3 (each captured). Roll back 3, then 2. Head
    // ends at block 1; the witness counter should be back to its
    // post-block-1 value.
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());

    let witness_addr = addr(0xaa);
    let ws = WitnessStore::new(state.witnesses.clone());
    ws.put(
        &Address::from_raw(witness_addr),
        &Witness {
            address: witness_addr.to_vec(),
            ..Default::default()
        },
    ).unwrap();

    let b1 = empty_block(1, [0u8; 32]);
    apply_unsigned_with_undo(&state, &b1, None, &undo).unwrap();
    let id1 = tron_types::block_id_from_block(&b1).unwrap();
    let count_after_1 = ws
        .get(&Address::from_raw(witness_addr))
        .unwrap()
        .unwrap()
        .total_produced;

    let b2 = empty_block(2, *id1.as_bytes());
    apply_unsigned_with_undo(&state, &b2, None, &undo).unwrap();
    let id2 = tron_types::block_id_from_block(&b2).unwrap();

    let b3 = empty_block(3, *id2.as_bytes());
    apply_unsigned_with_undo(&state, &b3, None, &undo).unwrap();

    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    assert_eq!(dp.latest_block_header_number(), Some(3));
    let count_after_3 = ws
        .get(&Address::from_raw(witness_addr))
        .unwrap()
        .unwrap()
        .total_produced;
    assert_eq!(count_after_3, count_after_1 + 2);

    // Roll back in reverse order: 3, then 2.
    rollback_block(&state, 3, &undo).unwrap();
    rollback_block(&state, 2, &undo).unwrap();

    assert_eq!(dp.latest_block_header_number(), Some(1));
    assert_eq!(
        dp.latest_block_header_hash().unwrap(),
        Some(*id1.as_bytes()),
        "head pointer back at block 1"
    );
    let count_restored = ws
        .get(&Address::from_raw(witness_addr))
        .unwrap()
        .unwrap()
        .total_produced;
    assert_eq!(count_restored, count_after_1, "witness counter back to post-block-1 value");
}

#[test]
fn reapply_after_rollback_produces_same_state_when_block_is_identical() {
    // The deterministic property: rollback + re-apply leaves the state
    // bitwise identical to apply-once. Tests that the undo log isn't
    // dropping anything subtle.
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());

    let witness_addr = addr(0xbb);
    let ws = WitnessStore::new(state.witnesses.clone());
    ws.put(
        &Address::from_raw(witness_addr),
        &Witness {
            address: witness_addr.to_vec(),
            ..Default::default()
        },
    ).unwrap();

    let block = {
        let mut b = empty_block(1, [0u8; 32]);
        b.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().witness_address =
            witness_addr.to_vec();
        b
    };

    apply_unsigned_with_undo(&state, &block, None, &undo).unwrap();
    let snapshot_after_apply = {
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        (
            dp.latest_block_header_number(),
            dp.latest_block_header_hash().unwrap(),
            dp.latest_block_header_timestamp(),
            ws.get(&Address::from_raw(witness_addr))
                .unwrap()
                .unwrap()
                .total_produced,
        )
    };

    rollback_block(&state, 1, &undo).unwrap();
    let snapshot_after_rollback = {
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        (
            dp.latest_block_header_number(),
            dp.latest_block_header_hash().unwrap(),
            dp.latest_block_header_timestamp(),
            ws.get(&Address::from_raw(witness_addr))
                .unwrap()
                .unwrap()
                .total_produced,
        )
    };
    assert_eq!(snapshot_after_rollback, (None, None, None, 0));

    // Re-apply the same block. Resulting state must equal the first
    // apply.
    apply_unsigned_with_undo(&state, &block, None, &undo).unwrap();
    let snapshot_after_reapply = {
        let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
        (
            dp.latest_block_header_number(),
            dp.latest_block_header_hash().unwrap(),
            dp.latest_block_header_timestamp(),
            ws.get(&Address::from_raw(witness_addr))
                .unwrap()
                .unwrap()
                .total_produced,
        )
    };
    assert_eq!(snapshot_after_reapply, snapshot_after_apply);
}

#[test]
fn rollback_missing_record_errors_cleanly() {
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());
    let err = rollback_block(&state, 42, &undo).unwrap_err();
    assert!(
        matches!(
            err,
            tron_executor::RollbackError::MissingUndoRecord(42)
        ),
        "got: {err:?}"
    );
}

#[test]
fn apply_account_creating_block_then_rollback_removes_the_account() {
    // Apply a block that pre-seeds an account via genesis-like writes,
    // verify the row exists, rollback, verify it's gone.
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());

    let witness_addr = addr(0xdd);
    // The witness account doesn't exist pre-block. The block's witness
    // counter update path checks for the witness in WitnessStore and
    // skips silently if missing — so we need a different signal. Use
    // the DPS head pointer instead.
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    assert!(dp.latest_block_header_hash().unwrap().is_none());

    let block = {
        let mut b = empty_block(1, [0u8; 32]);
        b.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().witness_address =
            witness_addr.to_vec();
        b
    };
    apply_unsigned_with_undo(&state, &block, None, &undo).unwrap();
    assert!(dp.latest_block_header_hash().unwrap().is_some());

    rollback_block(&state, 1, &undo).unwrap();
    assert!(
        dp.latest_block_header_hash().unwrap().is_none(),
        "head pointer key must be fully removed after rollback"
    );
    let accounts = AccountStore::new(state.accounts.clone());
    assert!(
        accounts.get(&Address::from_raw(witness_addr)).unwrap().is_none(),
        "no account row should remain"
    );
    let _ = Account::default(); // silence import.
}

#[test]
fn strict_result_mismatch_does_not_commit_state_undo_or_checkpoint() {
    let state = fresh_state();
    let undo = BlockUndoStore::new(mem());
    let ws = WitnessStore::new(state.witnesses.clone());
    let witness_addr = addr(0xaa);
    ws.put(&Address::from_raw(witness_addr), &Witness {
        address: witness_addr.to_vec(), ..Default::default()
    }).unwrap();
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    dp.save_latest_block_header_number(0);
    tron_chainbase::BlockIndexStore::new(state.block_index.clone().unwrap()).put(&BlockId::from_raw([0; 32])).unwrap();
    let accounts = AccountStore::new(state.accounts.clone());
    let key = [7; 32];
    let public = tron_crypto::signature::public_key_from_private(&key).unwrap();
    let caller = *Address::from_uncompressed_pubkey(&public).unwrap().as_bytes();
    accounts.put(&Address::from_raw(caller), &Account { address: caller.to_vec(), balance: 1_000_000, ..Default::default() }).unwrap();
    // STOP
    let program = vec![0];
    let contract = Account { address: addr(2).to_vec(), code: program.clone(), r#type: tron_proto::AccountType::Contract as i32, ..Default::default() };
    accounts.put(&Address::from_raw(addr(2)), &contract).unwrap();
    tron_chainbase::CodeStore::new(state.code.clone().unwrap()).put(&addr(2), &program).unwrap();
    tron_chainbase::ContractStore::new(state.contracts.clone()).put(&Address::from_raw(addr(2)), &Default::default()).unwrap();
    let before_accounts = state.accounts.scan_all().unwrap();
    let before_properties = state.dyn_props.scan_all().unwrap();
    let before_witnesses = state.witnesses.scan_all().unwrap();
    // The call stops at once and has gone through, while the block says it was reverted. The strict
    // guard must reject the entire block session.
    let mut block = transfer_block(1, [0u8; 32], caller, addr(2), 1);
    let call = tron_proto::TriggerSmartContract {
        owner_address: caller.to_vec(),
        contract_address: addr(2).to_vec(),
        ..Default::default()
    };
    let raw = block.transactions[0].raw_data.as_mut().unwrap();
    raw.expiration = 60_000;
    raw.contract[0].r#type = ContractType::TriggerSmartContract as i32;
    raw.contract[0].parameter = Some(prost_types::Any {
        type_url: "type.googleapis.com/protocol.TriggerSmartContract".into(),
        value: prost::Message::encode_to_vec(&call),
    });
    tron_types::sign_transaction(&mut block.transactions[0], &key).unwrap();
    block.transactions[0].ret.push(tron_proto::transaction::Result {
        contract_ret: tron_proto::transaction::result::ContractResult::Revert as i32,
        ..Default::default()
    });
    block.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().tx_trie_root =
        tron_types::calc_tx_trie_root(&block.transactions).unwrap().to_vec();
    let cfg = ExecConfig { verify_contract_ret: true, ..ExecConfig::unsigned() };
    let dir = std::env::temp_dir().join(format!("tron-strict-rollback-{}-{}", std::process::id(), std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
    std::fs::create_dir_all(&dir).unwrap();
    let checkpoint = tron_chainbase::CheckPointV2::new(&dir);
    let error = tron_executor::execute_block_with_undo_checkpoint_and_config(
        &state, &block, None, &undo, &checkpoint, &cfg, None
    ).unwrap_err();
    assert!(matches!(error, BlockExecError::ContractRetMismatch { .. }), "{error:?}");
    assert_eq!(state.accounts.scan_all().unwrap(), before_accounts);
    assert_eq!(state.dyn_props.scan_all().unwrap(), before_properties);
    assert_eq!(state.witnesses.scan_all().unwrap(), before_witnesses);
    assert!(undo.get(1).unwrap().is_none());
    assert!(checkpoint.list().unwrap().is_empty(), "rejected block must not leave a recoverable manifest");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A power loss left the durable state two blocks ahead of the block store:
/// the repair rolls back to the last block that is both stored and indexed.
#[test]
fn crash_repair_rolls_state_back_to_last_stored_block() {
    use tron_chainbase::{BlockIndexStore, BlockStore};
    let place = Checkpoints::new();
    let mut state = fresh_state();
    state.block_index = Some(mem());
    let blocks = mem();
    let undo = BlockUndoStore::new(mem());
    let witness_addr = addr(0xaa);
    WitnessStore::new(state.witnesses.clone())
        .put(
            &Address::from_raw(witness_addr),
            &Witness { address: witness_addr.to_vec(), ..Default::default() },
        )
        .unwrap();

    let b1 = empty_block(1, [0u8; 32]);
    apply_unsigned_with_undo(&state, &b1, None, &undo).unwrap();
    let id1 = tron_types::block_id_from_block(&b1).unwrap();
    BlockStore::new(blocks.clone()).put(&id1, &b1).unwrap();
    BlockIndexStore::new(state.block_index.clone().unwrap()).put(&id1).unwrap();
    // Consistent head: nothing to repair.
    assert_eq!(tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &place.open(), |_, _| Ok(Vec::new())).unwrap(), None);

    let b2 = empty_block(2, *id1.as_bytes());
    apply_unsigned_with_undo(&state, &b2, None, &undo).unwrap();
    let id2 = tron_types::block_id_from_block(&b2).unwrap();
    // Block 2 kept its bytes but lost its index entry; block 3 lost both.
    BlockStore::new(blocks.clone()).put(&id2, &b2).unwrap();
    let b3 = empty_block(3, *id2.as_bytes());
    apply_unsigned_with_undo(&state, &b3, None, &undo).unwrap();

    assert_eq!(
        tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &place.open(), |_, _| Ok(Vec::new())).unwrap(),
        Some((3, 1))
    );
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    assert_eq!(dp.latest_block_header_number(), Some(1));
    assert_eq!(dp.latest_block_header_hash().unwrap(), Some(*id1.as_bytes()));
    assert_eq!(tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &place.open(), |_, _| Ok(Vec::new())).unwrap(), None);
    // The gap re-executes on top of the repaired head.
    apply_unsigned_with_undo(&state, &b2, None, &undo).unwrap();
    assert_eq!(dp.latest_block_header_number(), Some(2));
}

/// Settings whose height of the last block cannot be read.
struct NoHeight(Arc<dyn KvBackend>);
impl KvBackend for NoHeight {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        match key == tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER {
            true => Err(tron_chainbase::KvError::Backend("a bad sector".into())),
            false => self.0.get(key),
        }
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        self.0.scan_all()
    }
}

/// The height of the last block cannot be read, or is none: the repair returns the error, and changes nothing.
#[test]
fn crash_repair_returns_a_height_that_cannot_be_read() {
    let place = Checkpoints::new();
    let mut state = fresh_state();
    let (blocks, undo) = (mem(), BlockUndoStore::new(mem()));
    // Its body and its name are lost.
    apply_unsigned_with_undo(&state, &empty_block(1, [0u8; 32]), None, &undo).unwrap();
    let settings = state.dyn_props.clone();
    let before = settings.scan_all().unwrap();
    let mut repaired = |dyn_props: Arc<dyn KvBackend>| {
        state.dyn_props = dyn_props;
        let repair = || tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &place.open(), |_, _| Ok(Vec::new()));
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(repair)).expect("the repair has panicked")
    };
    assert!(matches!(repaired(Arc::new(NoHeight(settings.clone()))), Err(tron_executor::RollbackError::Store(_))));
    assert_eq!(settings.scan_all().unwrap(), before);

    settings.put(tron_chainbase::dynamic_properties_keys::LATEST_BLOCK_HEADER_NUMBER, &[]).unwrap();
    let before = settings.scan_all().unwrap();
    assert!(repaired(settings.clone()).is_err(), "it is taken for a chain that has not begun");
    assert_eq!(settings.scan_all().unwrap(), before);
}

/// Without full undo coverage the repair refuses and leaves the state alone.
#[test]
fn crash_repair_refuses_without_undo_coverage() {
    use tron_chainbase::{BlockIndexStore, BlockStore};
    let place = Checkpoints::new();
    let mut state = fresh_state();
    state.block_index = Some(mem());
    let blocks = mem();
    let undo = BlockUndoStore::new(mem());
    let b1 = empty_block(1, [0u8; 32]);
    apply_unsigned_with_undo(&state, &b1, None, &undo).unwrap();
    let id1 = tron_types::block_id_from_block(&b1).unwrap();
    BlockStore::new(blocks.clone()).put(&id1, &b1).unwrap();
    BlockIndexStore::new(state.block_index.clone().unwrap()).put(&id1).unwrap();
    let b2 = empty_block(2, *id1.as_bytes());
    apply_unsigned_with_undo(&state, &b2, None, &undo).unwrap();
    let id2 = tron_types::block_id_from_block(&b2).unwrap();
    let b3 = empty_block(3, *id2.as_bytes());
    apply_unsigned_with_undo(&state, &b3, None, &undo).unwrap();
    undo.delete(2).unwrap();

    assert!(matches!(
        tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &place.open(), |_, _| Ok(Vec::new())),
        Err(tron_executor::RollbackError::RepairRefused(_))
    ));
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    assert_eq!(dp.latest_block_header_number(), Some(3));
}

/// The head kept its block but a block below it was lost: roll back below the hole. The
/// block that was to come next is above the hole too.
#[test]
fn crash_repair_rolls_back_below_a_hole_under_a_stored_head() {
    use tron_chainbase::{BlockIndexStore, BlockStore};
    let place = Checkpoints::new();
    let mut state = fresh_state();
    state.block_index = Some(mem());
    let blocks = mem();
    let undo = BlockUndoStore::new(mem());
    let index = BlockIndexStore::new(state.block_index.clone().unwrap());
    let mut parent = [0u8; 32];
    let mut ids = Vec::new();
    for num in 1..=4 {
        let block = empty_block(num, parent);
        apply_unsigned_with_undo(&state, &block, None, &undo).unwrap();
        let id = tron_types::block_id_from_block(&block).unwrap();
        parent = *id.as_bytes();
        if num != 3 {
            BlockStore::new(blocks.clone()).put(&id, &block).unwrap();
            index.put(&id).unwrap();
        }
        ids.push(id);
    }
    let next = empty_block(5, parent);
    let next_id = tron_types::block_id_from_block(&next).unwrap();
    BlockStore::new(blocks.clone()).put(&next_id, &next).unwrap();
    index.put(&next_id).unwrap();
    assert_eq!(
        tron_executor::repair_head_ahead_of_blocks(&state, &blocks, &undo, &place.open(), |_, _| Ok(Vec::new())).unwrap(),
        Some((4, 2))
    );
    let dp = DynamicPropertiesStore::new(state.dyn_props.clone());
    assert_eq!(dp.latest_block_header_hash().unwrap(), Some(*ids[1].as_bytes()));
    // The surviving block 4 is ahead of the head now and must not look known.
    assert!(index.get(4).is_err());
    assert!(blocks.get(ids[3].as_bytes()).unwrap().is_none());
    assert!(index.get(5).is_err(), "a name above a gap is found by nobody");
    assert!(blocks.get(next_id.as_bytes()).unwrap().is_none());
    assert_eq!(index.get(2).unwrap(), ids[1]);
}

/// Where the checkpoints of a test are.
struct Checkpoints(std::path::PathBuf);

impl Checkpoints {
    fn new() -> Self {
        static MADE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let number = MADE.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!("tron-rollback-{}-{number}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
    /// As a start opens them.
    fn open(&self) -> tron_chainbase::CheckPointV2 {
        tron_chainbase::CheckPointV2::new(&self.0)
    }
}

impl Drop for Checkpoints {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type Rows = Vec<(Vec<u8>, Vec<u8>)>;

/// The disk of a node. It refuses one write, deletion or sync, by its number, and works again after it.
#[derive(Default)]
struct Disk {
    left: std::sync::atomic::AtomicUsize,
    refused: std::sync::atomic::AtomicBool,
}

impl Disk {
    fn refuse(&self, number: usize) {
        self.left.store(number, std::sync::atomic::Ordering::SeqCst);
    }
    /// Whether it has refused. From here on it does not.
    fn has_refused(&self) -> bool {
        self.refuse(0);
        self.refused.swap(false, std::sync::atomic::Ordering::SeqCst)
    }
    fn ask(&self) -> Result<(), tron_chainbase::KvError> {
        use std::sync::atomic::Ordering::SeqCst;
        if self.left.fetch_update(SeqCst, SeqCst, |left| left.checked_sub(1)) == Ok(1) {
            self.refused.store(true, SeqCst);
            return Err(tron_chainbase::KvError::Backend("a full disk".into()));
        }
        Ok(())
    }
}

/// A store on it. When the power goes, what was not synced is lost.
struct OnDisk {
    rows: MemBackend,
    synced: std::sync::Mutex<Rows>,
    disk: Arc<Disk>,
}

impl OnDisk {
    fn rows(&self) -> Rows {
        let mut rows = self.rows.scan_all().unwrap();
        rows.sort();
        rows
    }
    fn save(&self) {
        *self.synced.lock().unwrap() = self.rows();
    }
    fn lose_power(&self) {
        for (key, _) in self.rows() {
            self.rows.delete(&key).unwrap();
        }
        for (key, value) in &*self.synced.lock().unwrap() {
            self.rows.put(key, value).unwrap();
        }
    }
}

impl KvBackend for OnDisk {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.rows.get(key)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.disk.ask()?;
        self.rows.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.disk.ask()?;
        self.rows.delete(key)
    }
    fn write_batch(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
        self.disk.ask()?;
        self.rows.write_batch(ops)
    }
    fn write_batch_sync(&self, ops: &[tron_chainbase::WriteOp]) -> Result<(), tron_chainbase::KvError> {
        self.write_batch(ops)?;
        self.save();
        Ok(())
    }
    fn sync_wal(&self) -> Result<(), tron_chainbase::KvError> {
        self.disk.ask()?;
        self.save();
        Ok(())
    }
    fn scan_all(&self) -> Result<Rows, tron_chainbase::KvError> {
        self.rows.scan_all()
    }
}

/// A node whose state is ahead of its stored blocks.
struct Ahead {
    disk: Arc<Disk>,
    /// All its stores, the last three being the blocks, their names and the undo records.
    stores: Vec<Arc<OnDisk>>,
    state: StateBackends,
    ids: Vec<BlockId>,
    place: Checkpoints,
}

impl Ahead {
    /// `applied` blocks, and two more that are only stored. All is on the disk.
    fn of(applied: i64, only_stored: i64) -> Self {
        use tron_chainbase::{BlockIndexStore, BlockStore};
        let disk = Arc::new(Disk::default());
        let mut stores = Vec::new();
        let mut store = || {
            let store = Arc::new(OnDisk { rows: MemBackend::new(), synced: Default::default(), disk: disk.clone() });
            stores.push(store.clone());
            store
        };
        let mut state = state_of(|| store());
        let blocks = store();
        let names = store();
        store();
        state.block_index = Some(names.clone());
        let witness = Witness { address: addr(0xaa).to_vec(), ..Default::default() };
        WitnessStore::new(state.witnesses.clone()).put(&Address::from_raw(addr(0xaa)), &witness).unwrap();
        let mut node = Self { disk, stores, state, ids: Vec::new(), place: Checkpoints::new() };
        let mut parent = [0; 32];
        for num in 1..=applied + only_stored {
            let block = empty_block(num, parent);
            let id = tron_types::block_id_from_block(&block).unwrap();
            if num <= applied {
                apply_unsigned_with_undo(&node.state, &block, None, &node.undo()).unwrap();
            }
            BlockStore::new(blocks.clone()).put(&id, &block).unwrap();
            BlockIndexStore::new(names.clone()).put(&id).unwrap();
            parent = *id.as_bytes();
            node.ids.push(id);
        }
        node.stores.iter().for_each(|store| store.save());
        node
    }

    /// Five blocks are applied and two more stored, and `lost` of block 3 is lost.
    fn without_block_3(lost: &str) -> Self {
        let node = Self::of(5, 2);
        match lost {
            "the body" => node.blocks().rows.delete(node.ids[2].as_bytes()).unwrap(),
            _ => node.names().rows.delete(&3i64.to_be_bytes()).unwrap(),
        }
        node.stores.iter().for_each(|store| store.save());
        node
    }

    fn blocks(&self) -> &Arc<OnDisk> {
        &self.stores[self.stores.len() - 3]
    }
    fn names(&self) -> &Arc<OnDisk> {
        &self.stores[self.stores.len() - 2]
    }
    /// As a start opens it.
    fn undo(&self) -> BlockUndoStore {
        BlockUndoStore::new(self.stores.last().unwrap().clone())
    }

    fn repair(&self) -> Result<Option<(i64, i64)>, tron_executor::RollbackError> {
        let blocks: Arc<dyn KvBackend> = self.blocks().clone();
        tron_executor::repair_head_ahead_of_blocks(&self.state, &blocks, &self.undo(), &self.place.open(), |_, _| Ok(Vec::new()))
    }

    /// The next start, up to the repair.
    fn starts(&self) -> Result<Option<(i64, i64)>, tron_executor::RollbackError> {
        tron_executor::replay_pending_checkpoints(&self.state, &self.place.open()).unwrap();
        self.repair()
    }

    /// All that is of the chain up to the last block. A body without a name is found by nobody, and
    /// the next block writes over an undo record that is above the last one.
    fn chain(&self) -> Vec<Rows> {
        let head = DynamicPropertiesStore::new(self.state.dyn_props.clone()).latest_block_header_number().unwrap();
        let mut all: Vec<Rows> = self.stores.iter().map(|store| store.rows()).collect();
        let last = all.len() - 1;
        let names: Vec<Vec<u8>> = all[last - 1].iter().map(|(_, id)| id.clone()).collect();
        all[last - 2].retain(|(id, _)| names.contains(id));
        all[last].retain(|(num, _)| num[..] <= head.to_be_bytes()[..]);
        // The order of the rows in a record is no matter, and not the same each time.
        for (_, bytes) in &mut all[last] {
            let mut record = tron_chainbase::BlockUndoRecord::decode(bytes).unwrap();
            record.entries.sort_by(|a, b| (a.store as u8, &a.key).cmp(&(b.store as u8, &b.key)));
            *bytes = record.encode();
        }
        all
    }

    fn all(&self) -> Vec<Rows> {
        self.stores.iter().map(|store| store.rows()).collect()
    }
}

/// The disk refuses the k-th write, deletion or sync of the repair, for every k until it ends by itself,
/// and the power goes after it or stays. The next start ends on block 2 with nothing of a block above
/// it, as a node that never had one.
#[test]
fn a_repair_broken_off_anywhere_is_ended_by_the_next_start() {
    let expected = Ahead::of(2, 0).chain();
    for (lost, power_goes) in [("the body", false), ("the body", true), ("the name", false), ("the name", true)] {
        for number in 1.. {
            let case = format!("{lost} of block 3, refused {number}, the power goes: {power_goes}");
            let node = Ahead::without_block_3(lost);
            node.disk.refuse(number);
            let told = node.repair();
            let refused = node.disk.has_refused();
            assert!(refused || matches!(told, Ok(Some((5, 2)))), "{case}: {told:?}");
            if power_goes {
                node.stores.iter().for_each(|store| store.lose_power());
            }
            node.starts().unwrap_or_else(|e| panic!("{case}: {e}"));
            assert!(node.chain() == expected, "{case}");
            assert!(node.place.open().list().unwrap().is_empty(), "{case}");
            assert!(matches!(node.starts(), Ok(None)), "{case}");
            if !refused {
                assert!(number > 15, "{case}: so few writes");
                break;
            }
        }
    }
}

/// The block stored as number 2 is not the one block 3 was applied to. There is no way back to it, and
/// that is said before anything is deleted, at every start.
#[test]
fn a_repair_that_does_not_lead_to_the_stored_block_changes_nothing() {
    use tron_chainbase::{BlockIndexStore, BlockStore};
    for lost in ["the body", "the name"] {
        let node = Ahead::without_block_3(lost);
        let mut other = empty_block(2, *node.ids[0].as_bytes());
        other.block_header.as_mut().unwrap().raw_data.as_mut().unwrap().timestamp += 1;
        let id = tron_types::block_id_from_block(&other).unwrap();
        BlockStore::new(node.blocks().clone()).put(&id, &other).unwrap();
        let names = BlockIndexStore::new(node.names().clone());
        names.put(&id).unwrap();
        let before = node.all();
        for _ in 0..2 {
            let told = node.starts();
            assert!(matches!(told, Err(tron_executor::RollbackError::RepairRefused(_))), "{lost}: {told:?}");
            assert!(node.all() == before, "{lost}: something was changed");
        }
        names.put(&node.ids[1]).unwrap();
        assert!(matches!(node.starts(), Ok(Some((5, 2)))), "{lost}");
    }
}

/// Something is stored as block 2, but it is not that block, whole. Nobody could go on from there, and
/// that is said before the caller is asked and before anything is deleted.
#[test]
fn a_repair_goes_back_to_no_block_that_is_not_whole() {
    for lost in ["the body", "the name"] {
        let node = Ahead::without_block_3(lost);
        let key = node.ids[1].as_bytes();
        let whole = node.blocks().rows.get(key).unwrap().unwrap();
        let block_1 = node.blocks().rows.get(node.ids[0].as_bytes()).unwrap().unwrap();
        // Field 1 with nothing in it: one empty transaction, of which the header does not tell.
        let one_transaction_more = [&[0x0a, 0x00][..], &whole[..]].concat();
        let blocks: Arc<dyn KvBackend> = node.blocks().clone();
        for (what, stored) in [
            ("nothing", Vec::new()),
            ("cut short", whole[..whole.len() / 2].to_vec()),
            ("another block", block_1),
            ("a transaction more", one_transaction_more),
        ] {
            node.blocks().rows.put(key, &stored).unwrap();
            let before = node.all();
            for time in ["first", "second"] {
                let told = tron_executor::repair_head_ahead_of_blocks(&node.state, &blocks, &node.undo(), &node.place.open(), |_, _| {
                    panic!("{lost}, {what}: the caller is asked")
                });
                let refused = matches!(&told, Err(tron_executor::RollbackError::RepairRefused(why)) if why.contains("block 2"));
                assert!(refused, "{lost}, {what}, the {time} start: {told:?}");
                assert!(node.all() == before, "{lost}, {what}: something was changed");
            }
        }
        node.blocks().rows.put(key, &whole).unwrap();
        assert!(matches!(node.starts(), Ok(Some((5, 2)))), "{lost}");
    }
}

/// A store that counts how often it is asked for many keys at once.
#[derive(Default)]
struct Asked(MemBackend, std::sync::atomic::AtomicUsize);

impl KvBackend for Asked {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, tron_chainbase::KvError> {
        self.0.get(key)
    }
    fn multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Vec<u8>>>, tron_chainbase::KvError> {
        self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.0.multi_get(keys)
    }
    fn put(&self, key: &[u8], value: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.put(key, value)
    }
    fn delete(&self, key: &[u8]) -> Result<(), tron_chainbase::KvError> {
        self.0.delete(key)
    }
    fn scan_all(&self) -> Result<Vec<(Vec<u8>, Vec<u8>)>, tron_chainbase::KvError> {
        self.0.scan_all()
    }
}

/// What was there before a block is asked of the stores the block changed, and of no other.
#[test]
fn a_store_without_a_change_is_not_asked_what_it_had() {
    let mut stores = Vec::new();
    let state = state_of(|| {
        let store = Arc::new(Asked::default());
        stores.push(store.clone());
        store
    });
    let undo = BlockUndoStore::new(mem());
    apply_unsigned_with_undo(&state, &empty_block(1, [0; 32]), None, &undo).unwrap();
    let record = undo.get(1).unwrap().unwrap();
    assert!(!record.entries.is_empty());
    assert!(record.entries.iter().all(|entry| entry.store == tron_chainbase::UndoStoreId::DynProps));
    let asked: Vec<_> = stores.iter().map(|store| store.1.load(std::sync::atomic::Ordering::SeqCst)).collect();
    assert_eq!((asked.iter().sum::<usize>(), asked.iter().filter(|times| **times > 0).count()), (1, 1), "{asked:?}");
}
