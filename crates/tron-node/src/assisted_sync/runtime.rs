use super::{
    journal::{self, Journal, Result},
    AssistConfig,
};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Instant,
};
use tron_chainbase::{BlockIndexStore, BlockStore, DynamicPropertiesStore, KvBackend, UndoStoreId, WriteOp};
use tron_executor::{BlockCommitObserver, BlockExecutionReport, CapturedDelta};
use tron_grpc::{assist_proto as wire, firehose_proto as fh};
use tron_proto::Block;
use tron_types::block_id_from_block;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ReceiverCursor {
    pub height: i64,
    pub block_id: Vec<u8>,
    pub digest: Vec<u8>,
    pub assisted: bool,
    pub imported_blocks: u64,
}

struct Policy {
    high_checks: u32,
    switched_at: Instant,
    /// When a partner's block last failed the state comparison.
    state_refused_at: Option<Instant>,
}

/// After a block is refused because the two states differ, the next one will
/// be refused for the same reason. Taking blocks is not tried again for this
/// long, so that the node spends the time validating on its own instead of
/// stopping its ordinary sync for every futile attempt.
const STATE_REFUSAL_PAUSE: std::time::Duration = std::time::Duration::from_secs(600);

/// One normal/import writer boundary for the entire process. Network reads
/// never hold it. All mutation work runs on blocking workers.
pub struct AssistRuntime {
    pub config: AssistConfig,
    pub stores: crate::storage::OpenedStores,
    pub network: Vec<u8>,
    pub profile: Vec<u8>,
    pub journal: Mutex<Journal>,
    pub leadership: Arc<crate::sync::SyncLeadership>,
    pub khaos: Arc<tron_consensus::KhaosDb>,
    hook: Arc<crate::index_hook::IndexHook>,
    pub(super) root: PathBuf,
    pub(super) snapshot_lock: Mutex<()>,
    cursor: Mutex<ReceiverCursor>,
    assisted: AtomicBool,
    policy: Mutex<Policy>,
    pub generation: AtomicU64,
    pub(super) cluster: Mutex<super::cluster::ClusterState>,
    pub processing: Arc<super::processing::ProcessingStats>,
    pool: std::sync::OnceLock<Arc<tron_mempool::TxMempool>>,
}

impl AssistRuntime {
    pub fn open(
        config: AssistConfig,
        data_dir: &std::path::Path,
        stores: crate::storage::OpenedStores,
        hook: Arc<crate::index_hook::IndexHook>,
        leadership: Arc<crate::sync::SyncLeadership>,
        khaos: Arc<tron_consensus::KhaosDb>,
    ) -> Result<Self> {
        config.validate()?;
        let network = BlockIndexStore::new(stores.block_index.clone())
            .get(0)
            .map_err(|e| format!("assist requires initialized genesis: {e}"))?
            .as_bytes()
            .to_vec();
        let profile = Sha256::digest(journal::PROFILE).to_vec();
        let (height, id) = read_head(&stores)?;
        let root = data_dir.join("assisted-sync");
        let journal = Journal::open(
            root.clone(),
            config.clone(),
            network.clone(),
            profile.clone(),
            height,
            id.clone(),
        )?;
        let cursor_path = root.join("receiver.json");
        let cursor: ReceiverCursor = if cursor_path.exists() {
            let mut cursor: ReceiverCursor =
                serde_json::from_slice(&fs::read(&cursor_path).map_err(|e| e.to_string())?)
                    .map_err(|e| format!("receiver cursor: {e}"))?;
            if journal.reset && !cursor.digest.is_empty() {
                // The old chain of record digests ended with the dropped window.
                cursor.digest.clear();
                journal::atomic_write(
                    &cursor_path,
                    &serde_json::to_vec(&cursor).map_err(|e| e.to_string())?,
                )?;
            }
            cursor
        } else {
            ReceiverCursor {
                height,
                block_id: id,
                digest: vec![0; 32],
                assisted: config.start_assisted,
                imported_blocks: 0,
            }
        };
        if cursor.block_id.len() != 32
            || (!cursor.digest.is_empty() && cursor.digest.len() != 32)
            || cursor.height < 0
        {
            return Err("invalid receiver cursor".into());
        }
        let processing = super::processing::ProcessingStats::open(
            stores.common.clone(),
            height,
            cursor.imported_blocks,
            cursor.assisted,
        )?;
        hook.attach_processing_stats(processing.clone());
        let runtime = Self {
            processing,
            config,
            stores,
            network,
            profile,
            journal: Mutex::new(journal),
            leadership,
            khaos,
            hook,
            root,
            snapshot_lock: Mutex::new(()),
            assisted: AtomicBool::new(cursor.assisted),
            cursor: Mutex::new(cursor),
            policy: Mutex::new(Policy {
                high_checks: 0,
                switched_at: Instant::now(),
                state_refused_at: None,
            }),
            generation: AtomicU64::new(0),
            cluster: Mutex::new(super::cluster::ClusterState::default()),
            pool: Default::default(),
        };
        runtime.recover()?;
        if runtime.is_assisted() {
            // The repair of a crash can take the state back below the final block, which for a
            // receiver is the last one it took. No block of a partner may be taken there, and
            // the head would never rise: the node executes blocks itself up to that height.
            let unfit = runtime.last_and_final().err();
            if let Some(reason) = &unfit {
                tracing::warn!(%reason, "no block can be taken from a partner; executing blocks here meanwhile");
            }
            if unfit.is_some() || runtime.config.trusted_cluster {
                let _writer = runtime.leadership.lock_apply();
                runtime.switch_mode(false)?;
            }
        }
        Ok(runtime)
    }

    /// The pool that the transactions of taken blocks leave. It is restored after the
    /// recovery, so it is not there from the start.
    pub fn attach_pool(&self, pool: Arc<tron_mempool::TxMempool>) {
        let _ = self.pool.set(pool);
    }

    pub fn is_assisted(&self) -> bool {
        self.assisted.load(Ordering::Acquire)
    }

    pub fn head(&self) -> Result<(i64, Vec<u8>)> {
        read_head(&self.stores)
    }

    /// The last block, which the index of blocks names at its height, and the final height, not
    /// above it. To take, take back or give away a block it is asked for between two blocks,
    /// under the apply lock or by [`Self::between_blocks`]. The end of an import or a rewind
    /// already begun does not ask it: until that is done the two may differ.
    pub(super) fn last_and_final(&self) -> Result<(i64, Vec<u8>, i64)> {
        let settings = DynamicPropertiesStore::new(self.stores.dyn_props.clone());
        let final_num = crate::storage::final_height(&settings).map_err(|e| e.to_string())?;
        let last = crate::storage::named_last_block(&settings, Some(&self.stores.block_index))
            .map_err(|e| e.to_string())?
            .ok_or("missing durable head")?;
        let height = last.num() as i64;
        if final_num > height {
            return Err(format!("the final height is {final_num}, and the last block {height}"));
        }
        Ok((height, last.as_bytes().to_vec(), final_num))
    }

    /// What is read of the chain in several steps, without holding anybody up. While a block is
    /// taken or taken back the steps may not agree with one another: it is read once more then,
    /// between two blocks, and only what is wrong there too is an error. Not to be called under
    /// the apply lock or the journal's.
    fn between_blocks<T>(&self, read: impl Fn() -> Result<T>) -> Result<T> {
        read().or_else(|_| {
            let _still = self.leadership.lock_apply_for_read().ok_or("the stores of the node have failed")?;
            read()
        })
    }

    pub fn canonical_id(&self, height: i64) -> Result<Vec<u8>> {
        BlockIndexStore::new(self.stores.block_index.clone())
            .get(height)
            .map(|id| id.as_bytes().to_vec())
            .map_err(|e| e.to_string())
    }

    pub fn status(&self) -> Result<wire::Status> {
        let (head, head_id, solid, solid_id) = self.between_blocks(|| {
            let (head, head_id, solid) = self.last_and_final()?;
            Ok((head, head_id, solid, self.canonical_id(solid)?))
        })?;
        Ok(wire::Status {
            head,
            head_id,
            solid,
            solid_id,
            retained_from: if self.config.keeps_journal() {
                self.journal
                    .lock()
                    .map_err(|_| "journal poisoned")?
                    .meta
                    .floor
            } else {
                i64::MAX // A receiver-only member has nothing to give.
            },
            mode: if self.is_assisted() {
                "assisted"
            } else {
                "autonomous"
            }
            .into(),
        })
    }

    pub fn export_next(&self, request: &wire::Fetch) -> Result<Option<wire::BlockBundle>> {
        let status = self.status()?;
        if request.after_height < 0 || request.after_height > status.solid {
            return Err("ANCHOR_AHEAD: receiver anchor is above donor solid".into());
        }
        if self.canonical_id(request.after_height)? != request.after_id {
            return Err("ANCHOR_MISMATCH: receiver and donor branches differ".into());
        }
        let next = request
            .after_height
            .checked_add(1)
            .ok_or("height overflow")?;
        if next > status.solid {
            return Ok(None);
        }
        let id = self.canonical_id(next)?;
        if !self.config.keeps_journal() {
            return Err("HISTORY_GAP: this member records no block changes".into());
        }
        let journal = self.journal.lock().map_err(|_| "journal poisoned")?;
        if next < journal.meta.floor {
            return Err("HISTORY_GAP: receiver needs a newer consistent snapshot".into());
        }
        let block = journal
            .read(next, &id)?
            .ok_or("HISTORY_GAP: finalized block has no write journal")?;
        if !request.after_semantic_digest.is_empty() {
            let anchor = journal
                .read(request.after_height, &request.after_id)?
                .ok_or("HISTORY_GAP: logical anchor receipt missing")?;
            if request.after_semantic_digest != journal::semantic_digest(&anchor)? {
                return Err("STATE_DIGEST_MISMATCH: logical anchor writes differ".into());
            }
        } else if !request.after_digest.is_empty()
            && request.after_digest != vec![0; 32]
            && request.after_digest != block.previous_digest
        {
            return Err("STATE_DIGEST_MISMATCH: receiver anchor writes differ".into());
        }
        // Prior values stay here; the partner proves them from its own state.
        Ok(Some(journal::bare(&block)))
    }

    pub fn accept_ack(&self, peer: &str, mut ack: wire::Ack) -> Result<()> {
        let status = self.status()?;
        if ack.height > status.solid || self.canonical_id(ack.height)? != ack.block_id {
            return Err("ACK must name a canonical solid block".into());
        }
        let mut journal = self.journal.lock().map_err(|_| "journal poisoned")?;
        if !ack.semantic_digest.is_empty() {
            if journal
                .acks
                .get(peer)
                .is_some_and(|old| old.height == ack.height && old.block_id == ack.block_id)
            {
                return Ok(());
            }
            let canonical = journal
                .read(ack.height, &ack.block_id)?
                .ok_or("ACK receipt unavailable")?;
            if journal::semantic_digest(&canonical)? != ack.semantic_digest {
                return Err("ACK logical writes differ".into());
            }
            ack.digest = canonical.digest;
            ack.semantic_digest.clear();
        }
        journal.acknowledge(peer, ack.clone())?;
        journal.prune(status.solid)?;
        drop(journal);
        super::bootstrap::advance_pin(self, peer, &ack)?;
        Ok(())
    }

    /// Local execution can release donor history too, but only when the
    /// canonical write-set digest is available for the same history chain.
    pub fn local_ack(&self, remote_solid: i64) -> Result<Option<wire::Ack>> {
        let height = self.between_blocks(|| self.last_and_final())?.0.min(remote_solid);
        let id = self.canonical_id(height)?;
        Ok(self
            .journal
            .lock()
            .map_err(|_| "journal poisoned")?
            .read(height, &id)?
            .map(|block| wire::Ack {
                height,
                block_id: id,
                semantic_digest: journal::semantic_digest(&block).unwrap_or_default(),
                digest: block.digest,
            }))
    }

    pub fn fetch_cursor(&self) -> Result<wire::Fetch> {
        let (height, id) = self.head()?;
        let cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
        // Without a digest it only says where the node was at its first start or after a way back,
        // and not that the block was taken from a partner.
        let taken = cursor.digest.len() == 32 && cursor.digest != [0; 32];
        if taken && cursor.height == height && cursor.block_id == id {
            return Ok(wire::Fetch {
                after_height: height,
                after_id: id,
                after_digest: cursor.digest.clone(),
                after_semantic_digest: Vec::new(),
            });
        }
        // The head was executed here. A member that records its own changes
        // proves them; a receiver-only member names the block alone and every
        // block it takes is checked against its state by the prior-value hash.
        let local = if self.config.keeps_journal() {
            let journal = self.journal.lock().map_err(|_| "journal poisoned")?;
            match journal.read(height, &id)? {
                Some(block) => Some(block),
                // Recording starts above this block; it has no record yet.
                None if journal.meta.anchor_height == height && journal.meta.anchor_id == id => {
                    None
                }
                None => return Err("local anchor receipt missing".into()),
            }
        } else {
            None
        };
        Ok(wire::Fetch {
            after_height: height,
            after_id: id,
            after_semantic_digest: match &local {
                Some(block) => journal::semantic_digest(block)?,
                None => Vec::new(),
            },
            after_digest: local.map(|b| b.digest).unwrap_or_default(),
        })
    }

    fn persist_cursor(&self, cursor: &ReceiverCursor) -> Result<()> {
        journal::atomic_write(
            &self.root.join("receiver.json"),
            &serde_json::to_vec(cursor).map_err(|e| e.to_string())?,
        )
    }

    /// Asked under the apply lock before anything is written. A node that was stopped
    /// leaves its stores and files to the next start, which goes on from them.
    pub(super) fn not_stopped(&self) -> Result<()> {
        match self.leadership.halt.is_set() {
            true => Err("the stores of the node have failed; no block is taken until it is started again".into()),
            false => Ok(()),
        }
    }

    pub(super) fn switch_mode(&self, assisted: bool) -> Result<()> {
        // Caller holds the same fleet apply lock as normal execution.
        self.not_stopped()?;
        let mut cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
        cursor.assisted = assisted;
        self.persist_cursor(&cursor)?;
        self.assisted.store(assisted, Ordering::Release);
        if let Err(error) = self.processing.mode(assisted) {
            tracing::error!(%error,"processing statistics persistence failed");
        }
        self.generation.fetch_add(1, Ordering::AcqRel);
        if !assisted {
            // The head moved under the sync drivers while blocks were imported.
            self.leadership.note_own_sync_resumes();
        }
        self.policy
            .lock()
            .map_err(|_| "policy poisoned")?
            .switched_at = Instant::now();
        tracing::info!(
            assisted,
            height = self.head()?.0,
            "assisted sync mode changed"
        );
        Ok(())
    }

    pub fn observe_status(&self, status: &wire::Status) -> Result<bool> {
        // A node that has stopped stays what it is, and says so.
        let _writer = self.leadership.lock_apply();
        self.observe_status_locked(status)
    }
    pub(super) fn observe_status_locked(&self, status: &wire::Status) -> Result<bool> {
        if status.solid < 0 || status.solid > status.head || status.solid_id.len() != 32 {
            return Err("invalid donor solid status".into());
        }
        if self.not_stopped().is_err() {
            return Ok(self.is_assisted());
        }

        let (head, _) = self.head()?;
        let mut policy = self.policy.lock().map_err(|_| "policy poisoned")?;
        let lag = status.solid.saturating_sub(head).max(0) as u64;
        if !self.is_assisted() && self.config.automatic && lag > self.config.enter_after_blocks {
            policy.high_checks = policy.high_checks.saturating_add(1);
            let enter = policy.high_checks >= self.config.enter_after_checks
                && policy.switched_at.elapsed().as_secs() >= self.config.cooldown_seconds
                && policy
                    .state_refused_at
                    .is_none_or(|at| at.elapsed() >= STATE_REFUSAL_PAUSE);
            drop(policy);
            // Below its final block, or while that cannot be told, the node goes on by itself.
            if enter && !self.hook.log_has_ended() && self.last_and_final().is_ok() {
                self.switch_mode(true)?;
            }
        } else {
            policy.high_checks = 0;
            drop(policy);
        }
        // A fixed solid barrier is enough: new solid blocks may be produced
        // while we hand off; never require the donor to pause its own chain.
        if self.is_assisted()
            && head >= status.solid
            && self.canonical_id(status.solid)? == status.solid_id
        {
            self.switch_mode(false)?;
        }
        Ok(self.is_assisted())
    }

    /// A partner's block did not match this node's state: report it and stay
    /// with ordinary validation for [`STATE_REFUSAL_PAUSE`].
    pub(super) fn state_refused(&self, height: i64) {
        self.validate_for_a_while();
        report_state_mismatch(height);
    }
    /// The log or the records of this node refuse what a partner gives, and would again. The chain
    /// does not wait for it: the node executes blocks itself meanwhile, and for good if the log has ended.
    fn or_execute_here(&self, asked: Result<()>) -> Result<()> {
        if let Err(error) = &asked {
            self.validate_for_a_while();
            self.switch_mode(false)?;
            tracing::warn!(%error, "no blocks of a partner are taken; executing them here");
        }
        asked
    }
    fn validate_for_a_while(&self) {
        if let Ok(mut policy) = self.policy.lock() {
            policy.state_refused_at = Some(Instant::now());
        }
    }

    pub fn recover(&self) -> Result<()> {
        let rewind = self.root.join("rewind.json");
        if journal::present(&rewind)? {
            let plan: Rewind =
                serde_json::from_slice(&fs::read(&rewind).map_err(|e| e.to_string())?)
                    .map_err(|e| e.to_string())?;
            let _writer = self.writer()?;
            self.apply_rewind(&plan)?;
        } else {
            journal::remove_durable(&rewind)?;
        }
        let pending = self.root.join("incoming.pb");
        if journal::present(&pending)? {
            let bytes = fs::read(&pending).map_err(|e| e.to_string())?;
            if bytes.len() > journal::longest_file(self.config.max_block_bytes) {
                return Err("oversized pending import".into());
            }
            let block = journal::unpack(&bytes, self.config.max_block_bytes)?;
            let _writer = self.writer()?;
            self.apply_prepared(&block, None)?;
        } else {
            journal::remove_durable(&pending)?;
        }
        // A source crash may happen after the consensus checkpoint commits
        // but before the block is announced to the archive and the firehose. Repair it
        // from the already durable pre-commit journal before serving clients.
        if !self.is_assisted() {
            let (height, id) = self.head()?;
            let record = self
                .journal
                .lock()
                .map_err(|_| "journal poisoned")?
                .read(height, &id)?;
            if let Some(bundle) = record {
                let Proven { block, mut event, ret } = Self::validate_payload(&bundle)?;
                Self::write_undo_record(&self.stores, &bundle)?;
                Self::write_auxiliary(&self.stores, &self.names(), &bundle, &block, &event)?;
                let settings = DynamicPropertiesStore::new(self.stores.dyn_props.clone());
                event.solidified_height = crate::storage::FinalToTell::default().read(&settings);
                let deltas: Vec<_> = bundle
                    .deltas
                    .iter()
                    .map(|d| CapturedDelta {
                        store: UndoStoreId::from_u8(d.store as u8).unwrap(),
                        key: d.key.clone(),
                        before: d.before.clone(),
                        after: d.after.clone(),
                    })
                    .collect();
                self.hook.on_assisted_block(&id, &deltas, event, ret)?;
                let cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
                if cursor.height != height || cursor.block_id != id {
                    self.processing.local(height, &id)?;
                }
            }
        }
        Ok(())
    }

    /// To be held while anything is written, also what is only written down for the next
    /// start.
    fn writer(&self) -> Result<std::sync::MutexGuard<'_, ()>> {
        let writer = self.leadership.lock_apply();
        self.not_stopped()?;
        Ok(writer)
    }

    pub fn import(&self, block: &wire::BlockBundle) -> Result<wire::Ack> {
        self.import_with_anchor(block, None)
    }
    pub fn import_with_anchor(
        &self,
        block: &wire::BlockBundle,
        proof: Option<&[u8]>,
    ) -> Result<wire::Ack> {
        self.import_checked(block, proof, None)
    }
    pub fn import_from_cluster(
        &self,
        block: &wire::BlockBundle,
        proof: Option<&[u8]>,
        lease: &super::cluster::SourceLease,
    ) -> Result<wire::Ack> {
        self.import_checked(block, proof, Some(lease))
    }
    fn import_checked(
        &self,
        block: &wire::BlockBundle,
        proof: Option<&[u8]>,
        source: Option<&super::cluster::SourceLease>,
    ) -> Result<wire::Ack> {
        journal::verify_block(
            block,
            &self.network,
            &self.profile,
            self.config.max_block_bytes,
        )?;
        let _writer = self.writer()?;
        if source.is_some_and(|lease| !self.cluster_current(lease)) {
            return Err("CLUSTER_SOURCE_CHANGED".into());
        }
        {
            let cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
            if cursor.height == block.height
                && cursor.block_id == block.block_id
                && cursor.digest == block.digest
            {
                return Ok(wire::Ack {
                    height: block.height,
                    block_id: block.block_id.clone(),
                    digest: block.digest.clone(),
                    semantic_digest: Vec::new(),
                });
            }
        }
        if !self.is_assisted() {
            return Err("import is not the current writer".into());
        }
        let (head, id, _) = self.last_and_final()?;
        if head + 1 != block.height || id != block.parent_id {
            return Err("import does not extend the local durable head".into());
        }
        self.or_execute_here(self.hook.may_import(block.height, &block.block_id))?;
        let proven = Self::validate_payload(block)?;
        // The values these writes replace are read from this node's own state:
        // their hash must be the donor's, and they become the undo record.
        let block = &self.with_local_preimages(block)?;
        let packed = journal::pack(block, self.config.compression)?;
        if !self.config.keeps_journal() {
            // No local records to chain to: consecutive imports are chained
            // through the receiver cursor instead.
            {
                let cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
                if cursor.height == head
                    && cursor.block_id == id
                    && cursor.digest.len() == 32
                    && cursor.digest != [0; 32]
                    && cursor.digest != block.previous_digest
                {
                    return Err("imported block does not continue the received chain".into());
                }
            }
            // It is larger now, by the values it replaces.
            let whole = journal::verify_block(block, &self.network, &self.profile, self.config.max_block_bytes);
            self.or_execute_here(whole)?;
        } else {
            let bound = proof.map(|_| &block.previous_digest[..]);
            let fits = {
                let journal = self.journal.lock().map_err(|_| "journal poisoned")?;
                if let Some(proof) = proof {
                    let local = journal
                        .read(head, &id)?
                        .ok_or("local anchor receipt missing")?;
                    if proof != journal::semantic_digest(&local)? {
                        return Err("local semantic anchor changed before import".into());
                    }
                }
                journal.fits(block, true, bound).and_then(|fit| match fit {
                    journal::Fit::Recorded => Ok(()),
                    journal::Fit::Write { .. } => journal.has_room(packed.len()),
                })
            };
            // Written down, a block that does not fit would hold up every start. Nothing is written of
            // one that is refused, nor is the last block bound to the partner's digest for it.
            self.or_execute_here(fits)?;
            if let Some(digest) = bound {
                self.journal.lock().map_err(|_| "journal poisoned")?.bind_parent(head, &id, digest)?;
            }
        }
        self.written_down_first("incoming.pb", &packed, || {
            self.apply_prepared(block, Some(proven))
        })?;
        Ok(wire::Ack {
            height: block.height,
            block_id: block.block_id.clone(),
            digest: block.digest.clone(),
            semantic_digest: Vec::new(),
        })
    }

    fn with_local_preimages(&self, bundle: &wire::BlockBundle) -> Result<wire::BlockBundle> {
        let mut local = bundle.clone();
        for delta in &mut local.deltas {
            let store = u8::try_from(delta.store)
                .ok()
                .and_then(UndoStoreId::from_u8)
                .ok_or("unknown store")?;
            delta.before = state_backend(&self.stores, store)
                .get(&delta.key)
                .map_err(|e| e.to_string())?;
        }
        if !journal::before_digest_holds(&local) {
            self.state_refused(local.height);
            return Err("STATE_PREIMAGE_MISMATCH: snapshot/writes differ from donor".into());
        }
        // The partner's accounts come without balances of issued assets inside. One
        // that this node has inside only, or not as its row says, would be lost with
        // the row it replaces. Executing the block moves it to a row of its own.
        if let Some(account) = self.account_with_a_balance_inside_only(&local)? {
            self.validate_for_a_while();
            tracing::warn!(
                height = local.height,
                account = %hex::encode(account),
                "cluster block not taken: a balance inside this account is not in its own row; executing blocks here meanwhile"
            );
            return Err("STATE_BALANCE_INSIDE_ONLY: an account's balance has no row of its own here".into());
        }
        local.preimages = true;
        Ok(local)
    }

    /// The first account among the rows a block replaces that holds a balance of
    /// an issued asset which this node's row for it does not confirm.
    fn account_with_a_balance_inside_only<'a>(
        &self,
        local: &'a wire::BlockBundle,
    ) -> Result<Option<&'a [u8]>> {
        for delta in local.deltas.iter().filter(|d| d.store == UndoStoreId::Accounts as u32) {
            let Some(row) = &delta.before else { continue };
            let balances = state_backend(&self.stores, UndoStoreId::AccountAsset);
            let confirmed = match tron_chainbase::balances_inside(row) {
                Some(inside) => {
                    let mut confirmed = true;
                    for (id, balance) in inside {
                        let key = [&delta.key[..], id.as_bytes()].concat();
                        let row = balances.get(&key).map_err(|e| e.to_string())?;
                        confirmed &= row.unwrap_or(vec![0; 8]) == balance.to_be_bytes();
                    }
                    confirmed
                }
                // None inside, or some in the older form by name, which no row has.
                None => *tron_chainbase::account_without_assets(row) == row[..],
            };
            if !confirmed {
                return Ok(Some(&delta.key));
            }
        }
        Ok(None)
    }

    fn validate_payload(bundle: &wire::BlockBundle) -> Result<Proven> {
        let block = tron_types::wire::read_block(bundle.raw_block.as_slice()).map_err(|e| e.to_string())?;
        let id = block_id_from_block(&block).map_err(|e| format!("{e:?}"))?;
        let raw = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .ok_or("missing block header")?;
        if id.as_bytes().as_slice() != bundle.block_id || raw.parent_hash != bundle.parent_id {
            return Err("raw block and write bundle identities differ".into());
        }
        let event = fh::BlockApplied::decode(bundle.firehose_apply.as_slice())
            .map_err(|e| e.to_string())?;
        let ret = tron_proto::decode_lenient::<tron_proto::TransactionRet>(bundle.transaction_ret.as_slice())
            .map_err(|e| e.to_string())?;
        if event.height != bundle.height
            || event.block_id != bundle.block_id
            || event.parent_id != bundle.parent_id
            || event.txinfo_missing
            || !event.trx_balances_complete
            || event.txs.len() != block.transactions.len()
            || ret.transactioninfo.len() != block.transactions.len()
        {
            return Err(
                "replication bundle has incomplete or mismatched block events/receipts".into(),
            );
        }
        tron_types::verify_tx_trie_root_raw(&block, &bundle.raw_block)
            .map_err(|e| format!("block {} has not the transactions of its root: {e}", bundle.height))?;
        // Where a transaction is, is written by the ids of the event. They must be those
        // of the signed bytes, each in its place.
        let wire = tron_types::tx_wire_infos_from_block_bytes(&bundle.raw_block)
            .filter(|wire| wire.len() == event.txs.len())
            .ok_or("the transactions of the raw block cannot be told apart")?;
        // The results are kept by the height alone, and say themselves which block they are of. So do
        // those of a block without transactions: a donor gives what it or another donor recorded when
        // it executed the block, never what a snapshot or another branch has left at the height.
        let (height, time) = (bundle.height, tron_types::wire::block_time(&block));
        let same = wire.iter().zip(&event.txs).zip(&ret.transactioninfo).all(|((wire, tx), info)| {
            let id = wire.tx_id.unwrap_or_default();
            tx.txid == id && tron_chainbase::is_result_of(info, height, time, &id)
        });
        if !same || ret.block_number != height || ret.block_time_stamp != time {
            return Err("replication bundle has events/receipts of other transactions".into());
        }
        Ok(Proven { block, event, ret })
    }

    /// Clients see the chain up to this block from now on.
    fn show(&self, id: &tron_types::BlockId, block: &Block) {
        if let Some(filters) = self.hook.filters() {
            filters.show(crate::block_commit::as_last(id, block));
        }
    }

    fn names(&self) -> crate::block_commit::ChainNames<'_> {
        crate::block_commit::ChainNames {
            blocks: &self.stores.blocks,
            index: Some(&self.stores.block_index),
            hook: Some(&self.hook),
            filters: self.hook.filters(),
        }
    }

    /// What takes the block back, on disk when this returns.
    fn write_undo_record(stores: &crate::storage::OpenedStores, bundle: &wire::BlockBundle) -> Result<()> {
        let record = journal::undo_record(bundle)?;
        stores.block_undo.put_encoded(bundle.height, record).map_err(|e| e.to_string())
    }

    /// All else that is kept of a block beside the state.
    fn write_auxiliary(
        stores: &crate::storage::OpenedStores,
        names: &crate::block_commit::ChainNames<'_>,
        bundle: &wire::BlockBundle,
        block: &Block,
        event: &fh::BlockApplied,
    ) -> Result<()> {
        stores
            .blocks
            .put(&bundle.block_id, &bundle.raw_block)
            .map_err(|e| e.to_string())?;
        let id = <[u8; 32]>::try_from(bundle.block_id.as_slice()).map_err(|_| "invalid block id")?;
        let id = tron_types::BlockId::from_raw(id);
        names.name(&id).map_err(|e| e.to_string())?;
        stores
            .transaction_ret
            .put(&bundle.height.to_be_bytes(), &bundle.transaction_ret)
            .map_err(|e| e.to_string())?;
        let balance = fh::BlockApplied {
            block_id: bundle.block_id.clone(),
            trx_balance_changes: event.trx_balance_changes.clone(),
            trx_balances_complete: true,
            ..Default::default()
        };
        stores
            .transaction_ret
            .put(
                &crate::firehose::balance_key(bundle.height),
                &balance.encode_to_vec(),
            )
            .map_err(|e| e.to_string())?;
        let parent = <[u8; 32]>::try_from(bundle.parent_id.as_slice()).map_err(|_| "invalid parent id")?;
        let ids = event.txs.iter().map(|tx| <[u8; 32]>::try_from(tx.txid.as_slice()));
        let ids: Vec<_> = ids.collect::<std::result::Result<_, _>>().map_err(|_| "invalid transaction id")?;
        stores
            .chain_transactions()
            .record(&id, &tron_types::BlockId::from_raw(parent), tron_types::wire::block_time(block), &ids)
            .map_err(|e| e.to_string())?;

        for backend in [
            &stores.blocks,
            &stores.block_index,
            &stores.transaction_ret,
            &stores.transactions,
            stores.block_undo.backend(),
        ] {
            backend.sync_wal().map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// Write chain state through the one commit boundary every executed
    /// block uses (`tron_executor::commit_received_state`), never straight
    /// into the base stores: manifests the executor retained are replayed at
    /// the next start, and a direct write would be overwritten by them.
    fn commit_state(&self, changes: Vec<(UndoStoreId, Vec<WriteOp>)>) -> Result<()> {
        let data_dir = self.root.parent().ok_or("assist directory has no parent")?;
        let checkpoint = tron_chainbase::CheckPointV2::new(data_dir);
        let stores: Vec<_> = changes
            .into_iter()
            .map(|(id, ops)| (id, state_backend(&self.stores, id), ops))
            .collect();
        self.stores.block_undo.changing(|| {
            tron_executor::commit_received_state(
                &stores,
                &checkpoint,
                &self.stores.to_state_backends(),
            )
            .map_err(|e| e.to_string())
        })
    }

    /// `proven` is what [`Self::validate_payload`] gave for this block. A start that ends an
    /// import has none: the block comes from the disk then, and is proven here.
    fn apply_prepared(&self, bundle: &wire::BlockBundle, proven: Option<Proven>) -> Result<()> {
        self.not_stopped()?;
        journal::verify_block(
            bundle,
            &self.network,
            &self.profile,
            self.config.max_block_bytes,
        )?;
        let recovery = proven.is_none();
        let Proven { block, mut event, ret } = match proven {
            Some(proven) => proven,
            None => Self::validate_payload(bundle)?,
        };
        {
            let cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
            if cursor.height > bundle.height {
                return Err("pending import is older than receiver cursor".into());
            }
            if cursor.height == bundle.height
                && cursor.digest == bundle.digest
                && cursor.block_id == bundle.block_id
            {
                journal::remove_durable(&self.root.join("incoming.pb"))?;
                return Ok(());
            }
        }
        let (h, id) = self.head()?;
        let parent = h + 1 == bundle.height && id == bundle.parent_id;
        let partial = recovery && h == bundle.height && id == bundle.block_id;
        if !parent && !partial {
            return Err("pending import head is neither parent nor partial committed block".into());
        }
        if !bundle.preimages {
            return Err("pending import carries no prior values".into());
        }
        if recovery {
            // The height of this block is written at the end. A live import has read the stored one before it began. If
            // it is damaged since, it is not written over here either.
            crate::storage::final_height(&DynamicPropertiesStore::new(self.stores.dyn_props.clone()))
                .map_err(|e| format!("the import of block {} cannot be ended: {e}; {}", bundle.height, crate::final_blocks::GO_ON))?;
        }
        if self.config.keeps_journal() {
            let mut journal = self.journal.lock().map_err(|_| "journal poisoned")?;
            journal.cluster_reserve(bundle.height - 1)?;
            journal.stage(bundle, true)?;
        }
        let mut batches: BTreeMap<u32, Vec<WriteOp>> = BTreeMap::new();
        let mut deltas = Vec::with_capacity(bundle.deltas.len());
        for delta in &bundle.deltas {
            let id = UndoStoreId::from_u8(delta.store as u8).ok_or("unknown store")?;
            batches
                .entry(delta.store)
                .or_default()
                .push(match &delta.after {
                    Some(v) => WriteOp::Put(delta.key.clone(), v.clone()),
                    None => WriteOp::Delete(delta.key.clone()),
                });
            deltas.push(CapturedDelta {
                store: id,
                key: delta.key.clone(),
                before: delta.before.clone(),
                after: delta.after.clone(),
            });
        }
        let mut received = Vec::with_capacity(batches.len());
        for (id, ops) in &batches {
            received.push((
                UndoStoreId::from_u8(*id as u8).ok_or("unknown store")?,
                ops.clone(),
            ));
        }
        self.stores.block_undo.changing(|| -> Result<()> {
            // First, as with a block executed here: the last block never has the record of another one
            // that was at its height.
            Self::write_undo_record(&self.stores, bundle)?;
            self.commit_state(received)?;
            // Auxiliary payloads are part of the SAME redo record, rather than
            // a best-effort hook after acknowledging the consensus state.
            Self::write_auxiliary(&self.stores, &self.names(), bundle, &block, &event)?;
            // Not written, the import has not ended: it stays in its file, and the next start ends it.
            DynamicPropertiesStore::new(self.stores.dyn_props.clone())
                .try_save_latest_solidified_block_num(bundle.height)
                .map_err(|e| format!("the final height {}: {e}", bundle.height))
        })?;
        for id in batches.keys() {
            state_backend(
                &self.stores,
                UndoStoreId::from_u8(*id as u8).ok_or("unknown store")?,
            )
            .sync_wal()
            .map_err(|e| e.to_string())?;
        }
        for backend in [
            &self.stores.blocks,
            &self.stores.block_index,
            &self.stores.transaction_ret,
            &self.stores.transactions,
            self.stores.block_undo.backend(),
            &self.stores.dyn_props,
        ] {
            backend.sync_wal().map_err(|e| e.to_string())?;
        }
        if let Some(pool) = self.pool.get() {
            let ids = event.txs.iter().filter_map(|tx| <[u8; 32]>::try_from(tx.txid.as_slice()).ok());
            pool.remove_all(&ids.collect::<Vec<_>>());
        }
        // Authenticated solid imports are final. The ordinary Firehose
        // payload carries that current fact for existing indexer consumers.
        event.solidified_height = bundle.height;
        self.show(&block_id_from_block(&block).map_err(|e| format!("{e:?}"))?, &block);
        self.hook
            .on_assisted_block(&bundle.block_id, &deltas, event, ret)?;
        self.khaos
            .start(block)
            .map_err(|e| format!("imported fork-tree seed: {e:?}"))?;
        let mut cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
        cursor.height = bundle.height;
        cursor.block_id = bundle.block_id.clone();
        cursor.digest = bundle.digest.clone();
        cursor.assisted = true;
        cursor.imported_blocks += 1;
        self.persist_cursor(&cursor)?;
        if let Err(error) = self
            .processing
            .imported(cursor.imported_blocks, cursor.height)
        {
            tracing::error!(%error,"processing statistics persistence failed");
        }
        self.assisted.store(true, Ordering::Release);
        self.generation.fetch_add(1, Ordering::AcqRel);
        journal::remove_durable(&self.root.join("incoming.pb"))?;
        tracing::debug!(
            height = bundle.height,
            "assisted block and events committed"
        );
        Ok(())
    }
}

/// What the repair of a start must know of an import or a way back that was broken off:
/// [`AssistRuntime::open`] ends it later, from the file it was written down in, and needs the block it goes on
/// from, which is the parent of the imported one or the one to go back to. Returns the height of that block and
/// the file. The repair may take blocks back down to it and not below: the file does not lead on from there.
///
/// Both files are proven to be of this very state before anything is written, and that block to be there whole.
/// If one cannot be read or proven the start is refused, and nothing is written: an undo record that is there may
/// be of another block, and a repair would take the state back by it.
///
/// Two things are put right here, also where the repair refuses after it: both are proven. An import commits the state before it stores the block, and a stop between the
/// two leaves a last block that is not stored: it is stored now with its name and its undo record, from the file.
/// And of the block to go on from the name alone may be lost: the file and the state say which block it is, its
/// bytes prove it, and it gets its name again. Cut after either, the next start does the same.
///
/// With `[assist]` switched off nobody would end the change: over a file such a start does not come
/// here, see [`journal::refuse_unfinished`].
pub(crate) fn before_the_repair(
    config: &AssistConfig,
    data_dir: &std::path::Path,
    stores: &crate::storage::OpenedStores,
) -> Result<Option<(i64, String)>> {
    let [rewind, import] = ["rewind.json", "incoming.pb"].map(|name| data_dir.join("assisted-sync").join(name));
    let way_back = unfinished_rewind(&rewind, stores).map_err(|why| why.told("way back", &rewind))?;
    let begun = unfinished_import(config, &import, stores).map_err(|why| why.told("import", &import))?;
    let from_import = begun.as_ref().map(|begun| (begun.bundle.height - 1, &begun.from));
    let from_rewind = way_back.as_ref().map(|(plan, from)| (plan.height, from));
    for (_, from) in from_import.iter().chain(&from_rewind) {
        from.put_the_name_back(stores)?;
    }
    if let Some(Begun { bundle, block, event, committed: true, .. }) = &begun {
        let names = crate::block_commit::ChainNames {
            blocks: &stores.blocks,
            index: Some(&stores.block_index),
            hook: None,
            filters: None,
        };
        AssistRuntime::write_undo_record(stores, bundle)
            .and_then(|()| AssistRuntime::write_auxiliary(stores, &names, bundle, block, event))
            .map_err(|e| format!("the block of an unfinished import is not stored: {e}"))?;
        tracing::info!(height = bundle.height, "stored the last block from the import that was begun");
    }
    let from_import = from_import.map(|(height, _)| (height, import.display().to_string()));
    let from_rewind = from_rewind.map(|(height, _)| (height, rewind.display().to_string()));
    Ok(from_import.max(from_rewind))
}

/// Why nobody can tell how far a change has come.
enum Unproven {
    /// Something could not be read. That may pass.
    NotRead(String),
    /// What was read is not of this state. That stays.
    Wrong(String),
}

impl Unproven {
    fn told(self, change: &str, file: &std::path::Path) -> String {
        let (why, what_to_do) = match self {
            Self::NotRead(why) => (why, "Start the node again; if it stays so, look for a fault of the disk"),
            Self::Wrong(why) => (why, "Put back a whole copy of the data directory, or start with an empty one"),
        };
        format!("the {change} that assisted sync has begun cannot be ended, {}: {why}. {what_to_do}", file.display())
    }

    fn why(self) -> String {
        match self {
            Self::NotRead(why) | Self::Wrong(why) => why,
        }
    }
}

/// The block a change goes on from. It is there whole; its name may be lost.
struct GoesOnFrom {
    block: tron_types::BlockId,
    named: bool,
}

impl GoesOnFrom {
    /// Block `id` at `height`, proven by its bytes. The genesis block is proven by its name, which is that of the
    /// network.
    fn proven(stores: &crate::storage::OpenedStores, height: i64, id: &[u8]) -> std::result::Result<Self, Unproven> {
        use Unproven::{NotRead, Wrong};
        let block = <[u8; 32]>::try_from(id).ok().map(tron_types::BlockId::from_raw);
        let block = block.filter(|block| block.num() as i64 == height);
        let block = block.ok_or_else(|| Wrong(format!("it names no block {height}")))?;
        let named = match BlockIndexStore::new(stores.block_index.clone()).get(height) {
            Ok(named) if named == block => true,
            Ok(_) => return Err(Wrong(format!("block {height} of the index is not the one it goes on from"))),
            Err(tron_chainbase::StoreError::NotFound) if height > 0 => false,
            Err(tron_chainbase::StoreError::NotFound) => return Err(Wrong("the index does not name block 0".into())),
            Err(e) => return Err(NotRead(format!("the name of block {height}: {e}"))),
        };
        if height > 0 {
            let raw = stores.blocks.get(block.as_bytes()).map_err(|e| NotRead(format!("block {height}: {e}")))?;
            let raw = raw.ok_or_else(|| Wrong(format!("block {height}, which it goes on from, is not stored")))?;
            tron_executor::stored_block(&block, &raw)
                .map_err(|why| Wrong(format!("block {height}, which it goes on from: {why}")))?;
        }
        Ok(Self { block, named })
    }

    fn put_the_name_back(&self, stores: &crate::storage::OpenedStores) -> Result<()> {
        if self.named {
            return Ok(());
        }
        let height = self.block.num();
        BlockIndexStore::new(stores.block_index.clone())
            .put(&self.block)
            .and_then(|()| Ok(stores.block_index.sync_wal()?))
            .map_err(|e| format!("the name of block {height} is not put back: {e}"))?;
        tracing::warn!(height, "the name of a block was lost; the change that goes on from it has given it back");
        Ok(())
    }
}

/// An import that was begun, proven to be of this state.
struct Begun {
    bundle: wire::BlockBundle,
    block: Block,
    event: fh::BlockApplied,
    /// The parent of the block.
    from: GoesOnFrom,
    /// Whether the state is that of the block already, and not of its parent still.
    committed: bool,
}

fn unfinished_import(
    config: &AssistConfig,
    path: &std::path::Path,
    stores: &crate::storage::OpenedStores,
) -> std::result::Result<Option<Begun>, Unproven> {
    use Unproven::{NotRead, Wrong};
    if !journal::present(path).map_err(NotRead)? {
        return Ok(None);
    }
    let bytes = fs::read(path).map_err(|e| NotRead(format!("it cannot be read: {e}")))?;
    if bytes.len() > journal::longest_file(config.max_block_bytes) {
        return Err(Wrong("it is larger than max_block_bytes".into()));
    }
    let bundle = journal::unpack(&bytes, config.max_block_bytes).map_err(Wrong)?;
    let network = match BlockIndexStore::new(stores.block_index.clone()).get(0) {
        Ok(id) => id,
        Err(tron_chainbase::StoreError::NotFound) => return Err(Wrong("the index does not name block 0".into())),
        Err(e) => return Err(NotRead(format!("the name of block 0: {e}"))),
    };
    journal::verify_block(&bundle, network.as_bytes(), &Sha256::digest(journal::PROFILE), config.max_block_bytes).map_err(Wrong)?;
    let Proven { block, event, .. } = AssistRuntime::validate_payload(&bundle).map_err(Wrong)?;
    let (head, id) = read_head(stores).map_err(NotRead)?;
    let committed = head == bundle.height && id == bundle.block_id;
    if !committed && (head + 1 != bundle.height || id != bundle.parent_id) {
        return Err(Wrong(format!("it is of block {}, and the state of another block {head}", bundle.height)));
    }
    let from = GoesOnFrom::proven(stores, bundle.height - 1, &bundle.parent_id)?;
    if committed {
        journal::undo_record(&bundle).map_err(Wrong)?;
    }
    Ok(Some(Begun { bundle, block, event, from, committed }))
}

/// The way back that was begun, proven to be of this state.
fn unfinished_rewind(
    path: &std::path::Path,
    stores: &crate::storage::OpenedStores,
) -> std::result::Result<Option<(Rewind, GoesOnFrom)>, Unproven> {
    use Unproven::{NotRead, Wrong};
    if !journal::present(path).map_err(NotRead)? {
        return Ok(None);
    }
    let bytes = fs::read(path).map_err(|e| NotRead(format!("it cannot be read: {e}")))?;
    let plan: Rewind = serde_json::from_slice(&bytes).map_err(|e| Wrong(e.to_string()))?;
    let (_, from) = plan.proven(stores, false)?;
    Ok(Some((plan, from)))
}

/// A partner's block replaces values this node does not have: the two states
/// differ. The block is refused and the node keeps validating on its own, but
/// the difference itself needs attention. Raised for the first such block and
/// then at most once in ten minutes while the condition lasts.
pub(super) fn report_state_mismatch(height: i64) {
    static LAST: Mutex<Option<Instant>> = Mutex::new(None);
    let Ok(mut last) = LAST.lock() else { return };
    if last.is_some_and(|at| at.elapsed().as_secs() < 600) {
        return;
    }
    *last = Some(Instant::now());
    tracing::error!(
        height,
        "cluster block refused: local state differs from the partner's"
    );
    crate::critical_notifications::report(
        critical_notify::CriticalEvent::new(
            "node_cluster_state_mismatch",
            "Cluster partner's block does not match this node's state",
        )
        .context("block", height),
        false,
    );
}

pub fn read_head(stores: &crate::storage::OpenedStores) -> Result<(i64, Vec<u8>)> {
    let dp = DynamicPropertiesStore::new(stores.dyn_props.clone());
    let height = crate::storage::head_height(&dp)
        .map_err(|e| e.to_string())?
        .ok_or("missing durable head number")?;
    let id = dp
        .latest_block_header_hash()
        .map_err(|e| e.to_string())?
        .ok_or("missing durable head hash")?;
    Ok((height, id.to_vec()))
}

pub fn state_backend(s: &crate::storage::OpenedStores, id: UndoStoreId) -> Arc<dyn KvBackend> {
    use UndoStoreId::*;
    match id {
        Accounts => s.accounts.clone(),
        Witnesses => s.witnesses.clone(),
        Votes => s.votes.clone(),
        Delegation => s.delegation.clone(),
        DelegatedResources => s.delegated_resources.clone(),
        DynProps => s.dyn_props.clone(),
        Proposals => s.proposals.clone(),
        NameIndex => s.name_index.clone(),
        IdIndex => s.id_index.clone(),
        AssetV1 => s.asset_v1.clone(),
        AssetV2 => s.asset_v2.clone(),
        Contracts => s.contracts.clone(),
        Abi => s.abi.clone(),
        ExchangeV1 => s.exchange_v1.clone(),
        ExchangeV2 => s.exchange_v2.clone(),
        MarketOrders => s.market_orders.clone(),
        MarketAccount => s.market_account.clone(),
        AccountAsset => s.account_asset.clone(),
        Nullifiers => s.nullifiers.clone(),
        MerkleTrees => s.merkle_trees.clone(),
        Code => s.code.clone(),
        StorageRow => s.storage_row.clone(),
        ContractState => s.contract_state.clone(),
        BlockIndex => s.block_index.clone(),
        WitnessSchedule => s.witness_schedule.clone(),
        DelegatedResourceAccountIndex => s.delegated_resource_account_index.clone(),
    }
}

impl BlockCommitObserver for AssistRuntime {
    fn prepare(
        &self,
        block: &Block,
        report: &BlockExecutionReport,
        undo: &tron_chainbase::BlockUndoRecord,
    ) -> Result<()> {
        if !self.config.keeps_journal() {
            return Ok(()); // Receiver only: nothing is recorded for partners.
        }
        let deltas = report
            .state_deltas
            .as_ref()
            .ok_or("replication requires complete state deltas")?;
        // The undo record is rebuilt from these prior values on a partner and
        // after a crash here, so both captures must describe the same writes.
        if undo.entries.len() != deltas.len()
            || undo
                .entries
                .iter()
                .zip(deltas)
                .any(|(u, d)| u.store != d.store || u.key != d.key || u.before != d.before)
        {
            return Err("captured state deltas and the undo record differ".into());
        }
        let id = report.block_id.as_bytes().to_vec();
        let raw = block
            .block_header
            .as_ref()
            .and_then(|h| h.raw_data.as_ref())
            .ok_or("missing block header")?;
        let raw_block = self
            .stores
            .blocks
            .get(&id)
            .map_err(|e| e.to_string())?
            .unwrap_or_else(|| tron_types::wire::encode_block(block));
        let ret = crate::index_hook::build_transaction_ret(block, &report.block_id, report);
        let tx_ids: Vec<_> = report.tx_results.iter().map(|result| result.tx_id).collect();
        let mut event = crate::firehose::build_apply(raw.number, block, &tx_ids, Some(&ret), 0)
            .map_err(|e| e.to_string())?;
        let balances = crate::firehose::capture_balances(&report.block_id, Some(deltas))
            .map_err(|e| e.to_string())?;
        event.trx_balance_changes = balances.trx_balance_changes;
        event.trx_balances_complete = balances.trx_balances_complete;
        if event.txinfo_missing
            || !event.trx_balances_complete
            || report.tx_results.len() != block.transactions.len()
        {
            return Err("refusing incomplete replication event capture".into());
        }
        let mut journal = self.journal.lock().map_err(|_| "journal poisoned")?;
        // The block is not the last one yet, so the final one is below it. While that cannot be
        // told no record is removed; the block is taken all the same, and the next one asks again.
        let settings = DynamicPropertiesStore::new(self.stores.dyn_props.clone());
        let solid = match crate::storage::final_height(&settings) {
            Ok(solid) if solid < raw.number => Ok(solid),
            Ok(solid) => Err(format!("the final height is {solid} before block {} is taken", raw.number)),
            Err(e) => Err(e.to_string()),
        };
        if raw.number % 128 == 0 {
            match &solid {
                Ok(solid) => drop(journal.prune(*solid)?),
                Err(error) => tracing::warn!(%error, "no record for partners is removed"),
            }
        }
        let Some(previous_digest) = journal.source_parent(raw.number, &raw.parent_hash, solid.clone())?
        else {
            return Ok(()); // Re-execution of the pre-activation reversible suffix.
        };
        let rotation = report.maintenance.as_ref().map(|m| wire::Rotation {
            before: m
                .prev_active
                .iter()
                .map(|a| a.as_bytes().to_vec())
                .collect(),
            current: m.new_active.iter().map(|a| a.as_bytes().to_vec()).collect(),
            before_maintenance_time_ms: m.before_maintenance_time_ms,
        });
        let mut bundle = wire::BlockBundle {
            format: journal::FORMAT,
            network: self.network.clone(),
            profile: self.profile.clone(),
            height: raw.number,
            block_id: id,
            parent_id: raw.parent_hash.clone(),
            previous_digest,
            deltas: deltas
                .iter()
                .map(|d| wire::Delta {
                    store: d.store as u32,
                    key: d.key.clone(),
                    before: d.before.clone(),
                    after: d.after.clone(),
                })
                .collect(),
            raw_block,
            transaction_ret: tron_types::wire::encode_results(&ret),
            firehose_apply: event.encode_to_vec(),
            undo: Vec::new(),
            rotation,
            digest: Vec::new(),
            before_digest: Vec::new(),
            preimages: true,
        };
        // The executor hands the changes over in their final order; the hash
        // and every partner follow that order as it is.
        bundle.before_digest = journal::before_digest_of(&bundle);
        bundle.digest = journal::block_digest(&bundle);
        if let Ok(solid) = solid {
            journal.cluster_reserve(solid)?;
        }
        journal.stage(&bundle, false)
    }
}

/// What a partner's block brings, decoded and proven to be of that block.
struct Proven {
    block: Block,
    event: fh::BlockApplied,
    ret: tron_proto::TransactionRet,
}

#[derive(Serialize, Deserialize)]
struct Rewind {
    height: i64,
    block_id: Vec<u8>,
    /// The undo records of all blocks above, from the top down. The stores may lose theirs before the end.
    records: Vec<(i64, Vec<u8>)>,
}

impl Rewind {
    /// The records as read, and the block to go back to. An error if they are not of this state, and nothing may be
    /// changed then: the state must be that of one of these blocks or of the block to go back to, and each record
    /// that is still to be applied must be of its block ([`Self::block_below`]). A state below has other values in
    /// the rows that the blocks between have changed, and no record here puts them right.
    ///
    /// Blocks above the last one have been taken back already: their names may be gone, and are not asked for.
    ///
    /// `repaired`: the repair of the start is over, or none is due. Before it the bytes of a block and names may be
    /// missing together: it takes that block back itself, by its own proof.
    ///
    /// What no record can say: it has the values from before its block and nothing of the block itself. The record
    /// of another block upon the same parent passes, and would leave the rows that only the true block has changed.
    /// None is there: a record is written directly before the commit of its block, upon the block below, and
    /// nothing writes at that height again while the block is in the state.
    fn proven(
        &self,
        stores: &crate::storage::OpenedStores,
        repaired: bool,
    ) -> std::result::Result<(Vec<(i64, tron_chainbase::BlockUndoRecord)>, GoesOnFrom), Unproven> {
        use Unproven::{NotRead, Wrong};
        let from = GoesOnFrom::proven(stores, self.height, &self.block_id)?;
        let blocks = self.records.len() as i64;
        let top = self.records.first().map_or(self.height, |(height, _)| *height);
        // Any numbers may be in the file.
        let as_many = (1..=10_000).contains(&blocks) && top.checked_sub(self.height) == Some(blocks);
        let one_by_one = || self.records.iter().zip(0..).all(|((height, _), at)| top.checked_sub(at) == Some(*height));
        if !as_many || !one_by_one() {
            return Err(Wrong(format!("its records do not go down to block {} one by one", self.height)));
        }
        let mut records = Vec::with_capacity(self.records.len());
        for (height, bytes) in &self.records {
            let record = tron_chainbase::BlockUndoRecord::decode(bytes);
            records.push((*height, record.map_err(|e| Wrong(format!("its record of block {height}: {e}")))?));
        }
        let (head, id) = read_head(stores).map_err(NotRead)?;
        if head < self.height || head > top {
            let height = self.height;
            return Err(Wrong(format!("it goes from block {top} back to block {height}, and the state is of block {head}")));
        }
        let mut id = <[u8; 32]>::try_from(id).ok().map(tron_types::BlockId::from_raw).filter(|id| id.num() as i64 == head);
        for (height, record) in &records {
            if *height == head + 1 && id != said_to_be_below(*height, record) {
                return Err(Wrong(format!("the state is of another block {head} than its records")));
            }
            if *height <= head {
                let block = id.ok_or_else(|| Wrong(format!("the id of the last block is not one of block {head}")))?;
                id = Some(Self::block_below(stores, &block, record, repaired)?);
            }
        }
        if id != Some(from.block) {
            return Err(Wrong(format!("its records do not lead to the block {} it names", self.height)));
        }
        Ok((records, from))
    }

    /// The block below `block`, by the record of `block`: that very number and id must have been those of the last
    /// block before it. They are held against what else tells which block is there: the header in the bytes of
    /// `block`, which its id proves, or the names of both blocks in the index. If the bytes are lost, neither name
    /// may be.
    fn block_below(
        stores: &crate::storage::OpenedStores,
        block: &tron_types::BlockId,
        record: &tron_chainbase::BlockUndoRecord,
        repaired: bool,
    ) -> std::result::Result<tron_types::BlockId, Unproven> {
        use Unproven::{NotRead, Wrong};
        let height = block.num() as i64;
        let of_another = || Wrong(format!("its record of block {height} is of another block"));
        let below = said_to_be_below(height, record).ok_or_else(of_another)?;

        let index = BlockIndexStore::new(stores.block_index.clone());
        let named = |height: i64| match index.get(height) {
            Ok(named) => Ok(Some(named)),
            Err(tron_chainbase::StoreError::NotFound) => Ok(None),
            Err(e) => Err(NotRead(format!("the name of block {height}: {e}"))),
        };
        let its_name = named(height)?;
        if its_name.is_some_and(|name| name != *block) {
            return Err(Wrong(format!("the index names another block {height}")));
        }
        let name_below = named(height - 1)?;
        if name_below.is_some_and(|name| name != below) {
            return Err(of_another());
        }
        let raw = stores.blocks.get(block.as_bytes()).map_err(|e| NotRead(format!("block {height}: {e}")))?;
        // One that is not whole says nothing, as one that is lost.
        let whole = raw.and_then(|raw| tron_executor::stored_block(block, &raw).ok());
        match &whole {
            Some(whole) => {
                let header = whole.block_header.as_ref().and_then(|header| header.raw_data.as_ref());
                if header.is_none_or(|header| header.parent_hash != below.as_bytes()) {
                    return Err(of_another());
                }
            }
            None if repaired && (its_name.is_none() || name_below.is_none()) => {
                let nameless = if its_name.is_none() { height } else { height - 1 };
                return Err(Wrong(format!("block {height} is lost, and so is the name of block {nameless}")));
            }
            None => {}
        }
        Ok(below)
    }
}

/// The last block before the one at `height`, if the record of that one says that it was of the height below.
fn said_to_be_below(height: i64, record: &tron_chainbase::BlockUndoRecord) -> Option<tron_types::BlockId> {
    use tron_chainbase::dynamic_properties_keys::{LATEST_BLOCK_HEADER_HASH, LATEST_BLOCK_HEADER_NUMBER};
    let before = |key: &[u8]| {
        let entry = record.entries.iter().rev().find(|entry| entry.store == UndoStoreId::DynProps && entry.key == key);
        entry.and_then(|entry| entry.before.as_deref())
    };
    let below = height.checked_sub(1)?;
    let id = tron_types::BlockId::from_raw(before(LATEST_BLOCK_HEADER_HASH)?.try_into().ok()?);
    let numbered = before(LATEST_BLOCK_HEADER_NUMBER) == Some(&below.to_be_bytes()[..]);
    (numbered && id.num() as i64 == below).then_some(id)
}
impl AssistRuntime {
    pub fn has_pending_import(&self) -> bool {
        // Where nobody can look there may be one.
        journal::UNFINISHED.iter().any(|name| journal::present(&self.root.join(name)).unwrap_or(true))
    }

    pub fn align_anchor(&self, height: i64, id: &[u8]) -> Result<bool> {
        self.align_checked(height, id, None)
    }
    pub fn align_from_cluster(
        &self,
        height: i64,
        id: &[u8],
        lease: &super::cluster::SourceLease,
    ) -> Result<bool> {
        self.align_checked(height, id, Some(lease))
    }
    fn align_checked(
        &self,
        height: i64,
        id: &[u8],
        source: Option<&super::cluster::SourceLease>,
    ) -> Result<bool> {
        let _writer = self.writer()?;
        if source.is_some_and(|lease| !self.cluster_current(lease)) {
            return Err("CLUSTER_SOURCE_CHANGED".into());
        }
        if !self.is_assisted() {
            return Err("receiver no longer owns the writer".into());
        }
        if self.leadership.halt.final_owed.any() {
            let finals = crate::final_height::FinalHeight {
                owed: &self.leadership.halt.final_owed,
                settings: &self.stores.dyn_props,
                witnesses: &self.stores.witnesses,
                schedule: Some(&self.stores.witness_schedule),
            };
            finals.settle(self.head()?.0)?;
        }
        let (head, _, solid) = self.last_and_final()?;
        if height < solid || height > head {
            return Err("SOLID_CONFLICT: anchor lies outside reversible suffix".into());
        }
        if self.canonical_id(height)? != id {
            if height == solid {
                return Err(
                    "SOLID_CONFLICT: authenticated donor disagrees with local finality".into(),
                );
            }
            return Ok(false);
        }
        if head == height {
            return Ok(true);
        }
        self.or_execute_here(self.hook.may_align(height))?;
        let mut records = Vec::new();
        for h in ((height + 1)..=head).rev() {
            let bytes = self
                .stores
                .block_undo
                .backend()
                .get(&h.to_be_bytes())
                .map_err(|e| e.to_string())?
                .ok_or("missing reversible undo")?;
            records.push((h, bytes));
        }
        let plan = Rewind {
            height,
            block_id: id.to_vec(),
            records,
        };
        // Written down, a plan that cannot be followed would hold up every start.
        plan.proven(&self.stores, true).map_err(Unproven::why)?;
        let bytes = serde_json::to_vec(&plan).map_err(|e| e.to_string())?;
        self.written_down_first("rewind.json", &bytes, || self.apply_rewind(&plan))?;
        Ok(true)
    }

    /// `apply`, which ends with the removal of the file `name` it is written down in first. From
    /// the moment the file may have its name until it is known to be gone, whatever fails is ended by
    /// the next start, and until then nobody applies a block to these stores: a file that is not
    /// seen now may be there after a loss of power. The caller holds the apply lock.
    fn written_down_first(&self, name: &str, bytes: &[u8], apply: impl FnOnce() -> Result<()>) -> Result<()> {
        let path = self.root.join(name);
        let file = journal::prepare(&path, bytes)?;
        let done = file.publish().and_then(|()| apply());
        if let Err(e) = &done {
            self.leadership.halt.set(e);
        }
        done
    }

    fn apply_rewind(&self, plan: &Rewind) -> Result<()> {
        self.not_stopped()?;
        let (records, from) = plan.proven(&self.stores, true).map_err(Unproven::why)?;
        if !from.named {
            return Err(format!("the index does not name block {}, to go back to", plan.height));
        }
        let (current, _) = self.head()?;
        let id = from.block;
        let anchor = BlockStore::new(self.stores.blocks.clone()).get(&id).map_err(|e| format!("anchor block: {e}"))?;
        self.show(&id, &anchor);
        let mut touched = BTreeMap::new();
        let mut undone = Vec::new();
        for (height, undo) in records {
            let mut batches: BTreeMap<u8, Vec<WriteOp>> = BTreeMap::new();
            for e in undo.entries {
                touched.insert(e.store as u8, ());
                batches
                    .entry(e.store as u8)
                    .or_default()
                    .push(match e.before {
                        Some(value) => WriteOp::Put(e.key, value),
                        None => WriteOp::Delete(e.key),
                    });
            }
            let mut reversed = Vec::with_capacity(batches.len());
            for (store, ops) in batches {
                reversed.push((UndoStoreId::from_u8(store).ok_or("invalid undo store")?, ops));
            }
            // Each block is taken back by one commit. One above the last block has been already: once more, and
            // the state would have rows of two blocks until the next commit, which may not come.
            if height <= current {
                self.commit_state(reversed)?;
            }
            if let Some(raw) = self
                .stores
                .transaction_ret
                .get(&height.to_be_bytes())
                .map_err(|e| e.to_string())?
            {
                let ret = tron_proto::decode_lenient::<tron_proto::TransactionRet>(raw.as_slice())
                    .map_err(|e| e.to_string())?;
                for tx in ret.transactioninfo {
                    if self
                        .stores
                        .transactions
                        .get(&tx.id)
                        .map_err(|e| e.to_string())?
                        == Some(height.to_be_bytes().to_vec())
                    {
                        self.stores
                            .transactions
                            .delete(&tx.id)
                            .map_err(|e| e.to_string())?;
                    }
                }
            }
            // None if a rewind that was broken off had come this far.
            undone.extend(self.stores.block_index.get(&height.to_be_bytes()).map_err(|e| e.to_string())?);
            self.stores
                .block_index
                .delete(&height.to_be_bytes())
                .map_err(|e| e.to_string())?;
            // Receipts are retained until the whole rewind commits: they
            // contain the tx references needed if redo repeats after a crash.
        }
        for store in touched.keys() {
            state_backend(
                &self.stores,
                UndoStoreId::from_u8(*store).ok_or("invalid store")?,
            )
            .sync_wal()
            .map_err(|e| e.to_string())?;
        }
        self.stores
            .block_index
            .sync_wal()
            .map_err(|e| e.to_string())?;
        let anchor = <[u8; 32]>::try_from(plan.block_id.as_slice()).map_err(|_| "invalid block id")?;
        self.stores
            .chain_transactions()
            .rewind_to(&tron_types::BlockId::from_raw(anchor))
            .map_err(|e| e.to_string())?;
        self.stores
            .transactions
            .sync_wal()
            .map_err(|e| e.to_string())?;
        let (height, id) = self.head()?;
        if height != plan.height || id != plan.block_id {
            return Err("rewind did not restore its anchored head".into());
        }
        for (height, _) in &plan.records {
            self.names().forget_results(*height).map_err(|e| e.to_string())?;
        }
        self.hook.on_assisted_rewind(height)?;
        let raw = self
            .stores
            .blocks
            .get(&id)
            .map_err(|e| e.to_string())?
            .ok_or("anchor block missing")?;
        self.khaos
            .start(tron_types::wire::read_block(raw.as_slice()).map_err(|e| e.to_string())?)
            .map_err(|e| format!("{e:?}"))?;
        let mut cursor = self.cursor.lock().map_err(|_| "cursor poisoned")?;
        cursor.height = height;
        cursor.block_id = id;
        cursor.digest = Vec::new();
        cursor.assisted = true;
        self.persist_cursor(&cursor)?;
        self.generation.fetch_add(1, Ordering::AcqRel);
        journal::remove_durable(&self.root.join("rewind.json"))?;
        self.give_back(&undone);
        Ok(())
    }

    /// The transactions of the blocks taken back are free again: the pool gets them, as
    /// after a change of branch. At a start there is no pool yet, and it knows of no block.
    fn give_back(&self, undone: &[Vec<u8>]) {
        let Some(pool) = self.pool.get() else { return };
        for id in undone {
            let row = self.stores.blocks.get(id).ok().flatten();
            let block = row.as_ref().and_then(|row| tron_types::wire::read_block(row).ok());
            match (block, row) {
                (Some(block), Some(row)) => {
                    crate::sync::give_back(pool, &block, Some(&row), &Default::default());
                }
                _ => tracing::warn!(block = %hex::encode(id), "transactions of a block taken back are not in the pool: it cannot be read"),
            }
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
