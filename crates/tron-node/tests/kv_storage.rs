//! Provider integration at the node store boundary, including checkpoint/reorg.
use tron_chainbase::{BlockUndoRecord, DynamicPropertiesStore, KvEngine, KvProvider, UndoEntry, UndoStoreId, WriteOp};
use tron_node::{OpenedStores, StorageError};
fn provider(engine: KvEngine) -> KvProvider {
    let mut p = KvProvider {
        engine,
        rocks_tuning: Some((1, 32)),
        ..Default::default()
    };
    p.tidesdb.write_buffer_size_mb = 1;
    p.tidesdb.block_cache_mb = 1;
    p.tidesdb.max_open_sstables = 64;
    p
}
#[test]
fn both_engines_recover_checkpoints_take_a_block_back_and_reopen() {
    // The process keeps the first one it is given open for ever.
    tron_chainbase::set_account_asset_backend(std::sync::Arc::new(tron_chainbase::MemBackend::new()));
    for engine in [KvEngine::Rocksdb, KvEngine::Tidesdb] {
        let tmp = tempfile::tempdir().unwrap();
        let p = provider(engine);
        let stores = OpenedStores::open_with_provider(tmp.path(), &p).unwrap();
        stores.accounts.put(b"account", b"parent").unwrap();
        let cp = tron_chainbase::CheckPointV2::new(tmp.path());
        let mut undo = BlockUndoRecord::new();
        for (key, before) in [(&b"account"[..], Some(b"parent".to_vec())), (b"new", None)] {
            undo.push(UndoEntry { store: UndoStoreId::Accounts, key: key.to_vec(), before });
        }
        stores.block_undo.put(1, &undo).unwrap();
        stores
            .accounts
            .write_batch(&[
                WriteOp::Put(b"account".to_vec(), b"block".to_vec()),
                WriteOp::Put(b"new".to_vec(), b"value".to_vec()),
            ])
            .unwrap();
        assert_eq!(stores.accounts.get(b"account").unwrap(), Some(b"block".to_vec()));
        tron_executor::rollback_block_with_checkpoint(&stores.to_state_backends(), 1, &stores.block_undo, &cp).unwrap();
        assert!(stores.block_undo.get(1).unwrap().is_none() && cp.list().unwrap().is_empty());
        assert_eq!(
            stores.accounts.get(b"account").unwrap(),
            Some(b"parent".to_vec())
        );
        assert_eq!(stores.accounts.get(b"new").unwrap(), None);
        cp.write(&[
            tron_chainbase::CheckpointEntry {
                db_name: "account".into(),
                key: b"account".to_vec(),
                value: Some(b"recovered".to_vec()),
            },
            tron_chainbase::CheckpointEntry {
                db_name: "storage-row".into(),
                key: vec![],
                value: Some(vec![42]),
            },
        ])
        .unwrap();
        assert_eq!(cp.recover(|name| stores.backend_for_store_name(name)).unwrap(), (1, 2));
        assert!(cp.list().unwrap().is_empty());
        drop(stores);
        let reopened = OpenedStores::open_with_provider(tmp.path(), &p).unwrap();
        assert_eq!(
            reopened.accounts.get(b"account").unwrap(),
            Some(b"recovered".to_vec())
        );
        assert_eq!(reopened.storage_row.get(&[]).unwrap(), Some(vec![42]));
    }
}
#[test]
fn execution_only_conversion_is_rejected_before_creating_missing_stores() {
    for engine in [KvEngine::Rocksdb, KvEngine::Tidesdb] {
        let tmp = tempfile::tempdir().unwrap();
        let p = provider(engine);
        let path = tmp.path().join("database/properties");
        let props = p.open(&path, "properties").unwrap();
        DynamicPropertiesStore::new(props.clone()).save_latest_block_header_number(87_000_000);
        props.sync_wal().unwrap();
        drop(props);
        let result = OpenedStores::open_with_provider(tmp.path(), &p);
        assert!(matches!(result, Err(StorageError::Incomplete(_))));
        assert!(!tmp.path().join("database/block").exists());
        assert!(!tmp.path().join("database/account").exists());
    }
}
