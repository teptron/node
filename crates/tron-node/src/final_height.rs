//! The height of the final block: how it is reckoned from the last blocks of the witnesses, and what is owed while
//! it cannot be written.
//!
//! What is reckoned after a block may be lower than after the one before, for a maintenance changes the schedule,
//! and a witness new in it brings an old last block. So a height that was reckoned but not written may not be found
//! again after the next block. It is owed, and no block is taken, made or taken back before it is written. A stop
//! forgets what is owed. So a process begins with a height that is to be reckoned: no block was taken since, and the
//! state is the same. It is reckoned by whoever is the first to take, make or take back a block, and not before what a
//! stop has left undone is ended.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

use tron_chainbase::{DynamicPropertiesStore, KvBackend, KvError, StoreError, WitnessScheduleStore, WitnessStore};

/// What was not written. One for all that take or make blocks in a node, who change it under their lock.
#[derive(Debug)]
pub(crate) struct Owed {
    /// Whether there is anything in `what`. A block asks this alone while all is written.
    any: AtomicBool,
    what: Mutex<What>,
    /// Whether a height was written that may not be on the disk yet.
    unsynced: AtomicBool,
}

#[derive(Clone, Copy, Debug, Default)]
struct What {
    /// The highest one that was reckoned.
    height: i64,
    /// The one after the last block is not known: the stores could not be read.
    reckon: bool,
}

/// As a process begins.
impl Default for Owed {
    fn default() -> Self {
        Self { any: true.into(), what: Mutex::new(What { height: 0, reckon: true }), unsynced: false.into() }
    }
}

impl Owed {
    pub fn any(&self) -> bool {
        self.any.load(Relaxed)
    }

    fn what(&self) -> What {
        match self.any() {
            true => *self.what.lock().unwrap_or_else(|held| held.into_inner()),
            false => What::default(),
        }
    }

    fn owe(&self, height: i64, reckon: bool) {
        let mut what = self.what.lock().unwrap_or_else(|held| held.into_inner());
        *what = What { height: what.height.max(height), reckon: what.reckon || reckon };
        self.any.store(true, Relaxed);
    }

    /// The height is to be reckoned before the next block.
    fn reckon(&self) {
        self.owe(0, true);
    }

    /// Nothing is owed: it is written, or the blocks it was reckoned by are taken back.
    pub fn forget(&self) {
        if self.any() {
            *self.what.lock().unwrap_or_else(|held| held.into_inner()) = What::default();
            self.any.store(false, Relaxed);
        }
    }

    /// The height that was written last is on the disk when this returns. Asked before a maintenance is committed: a
    /// loss of power could take the height and leave the state after the maintenance, by which a lower one is
    /// reckoned. After any other block the same or a higher one is.
    pub fn make_durable(&self, settings: &Arc<dyn KvBackend>) -> Result<(), KvError> {
        if self.unsynced.load(Relaxed) {
            settings.sync_wal()?;
            self.unsynced.store(false, Relaxed);
        }
        Ok(())
    }
}

/// The final height by the state as `witnesses` and `schedule` have it. It is stored in `settings`.
pub(crate) struct FinalHeight<'a> {
    pub owed: &'a Owed,
    pub settings: &'a Arc<dyn KvBackend>,
    pub witnesses: &'a Arc<dyn KvBackend>,
    pub schedule: Option<&'a Arc<dyn KvBackend>>,
}

impl FinalHeight<'_> {
    /// java `DposService.updateSolidBlock`: of the last blocks of the active witnesses, in ascending order, the one
    /// at `(int)(size * (1 - 70/100))`, which is 8 of 27. A witness without a row or a block counts as 0. `None`
    /// without a schedule.
    pub fn by_witnesses(&self) -> Result<Option<i64>, StoreError> {
        let Some(schedule) = self.schedule else { return Ok(None) };
        let active = WitnessScheduleStore::new(schedule.clone()).load_active()?.unwrap_or_default();
        let witnesses = WitnessStore::new(self.witnesses.clone());
        let latest = active.iter().map(|witness| Ok(witnesses.get(witness)?.map_or(0, |row| row.latest_block_num)));
        Ok(tron_consensus::solid_block_from_witnesses(&latest.collect::<Result<Vec<i64>, StoreError>>()?))
    }

    /// The same after the block `last`. A witness whose last block is above it has a row no chain writes, and what
    /// would follow from it is neither stored nor told as final.
    pub fn after(&self, last: i64) -> Result<Option<i64>, StoreError> {
        let solid = self.by_witnesses()?;
        if let Some(solid) = solid.filter(|solid| *solid > last) {
            tracing::error!(solid, last, "the final block by the witnesses is above the last one; it stays as it was");
            return Ok(None);
        }
        Ok(solid)
    }

    /// Store what was `reckoned` or is owed, if it is above the stored height: that never goes down (java's
    /// `newSolidNum < oldSolidNum`). Returns the height if it has risen, for the caller to tell of it. After an error
    /// it is owed.
    ///
    /// A stored height that is lost or is no height is not written over, for what was final cannot be told. What was
    /// reckoned is owed until the stored one is right again. If nothing is final by the witnesses the next block takes
    /// nothing away, and none is held up; a branch is not judged without the stored height.
    pub fn move_to(&self, reckoned: Result<Option<i64>, StoreError>) -> Result<Option<i64>, String> {
        let reckoned = reckoned.map_err(|e| {
            self.owed.reckon();
            format!("the final block cannot be told: {e}")
        })?;
        let solid = reckoned.unwrap_or(0).max(self.owed.what().height);
        if solid == 0 {
            self.owed.forget();
            return Ok(None);
        }
        let not_written = |why: String| {
            self.owed.owe(solid, false);
            Err(format!("the final height {solid}: {why}"))
        };
        let settings = DynamicPropertiesStore::new(self.settings.clone());
        let rises = match crate::storage::final_height(&settings) {
            Ok(current) => solid > current,
            Err(e) => return not_written(e.to_string()),
        };
        if rises {
            if let Err(e) = settings.try_save_latest_solidified_block_num(solid) {
                return not_written(e.to_string());
            }
            self.owed.unsynced.store(true, Relaxed);
        }
        self.owed.forget();
        Ok(rises.then_some(solid))
    }

    /// Before a block is taken or made upon `last`, whose state this is: write what is owed. With an error no block
    /// may follow yet.
    pub fn settle(&self, last: i64) -> Result<Option<i64>, String> {
        if !self.owed.any() {
            return Ok(None);
        }
        let reckoned = if self.owed.what().reckon { self.after(last) } else { Ok(None) };
        self.move_to(reckoned)
    }
}
