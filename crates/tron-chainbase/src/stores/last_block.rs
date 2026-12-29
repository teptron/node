//! The last block of the chain, as the settings have it.

use std::sync::Arc;

use tron_types::BlockId;

use crate::backend::KvBackend;
use crate::stores::{dynamic_properties_keys as keys, DynamicPropertiesStore, StoreError};

/// The last block of the chain, `None` if the chain has not begun. Its id says so: the
/// number is 0 both at the genesis block and in a database that has only its settings,
/// where the id is java's one zero byte. It is written last of the genesis block, so a
/// first start cut short leaves no id, no height and no block above the genesis block.
///
/// Anything else without an id, or an id of another height, is a database that has lost a
/// part. To begin or to repair it, or to take a block, would destroy the rest: an error.
/// `index`, the blocks by height, is asked only where there is no id.
///
/// The two are read one after the other, and a block may be committed between: if they do
/// not fit they are read again, twice.
pub fn last_block(
    settings: &DynamicPropertiesStore,
    index: Option<&Arc<dyn KvBackend>>,
) -> Result<Option<BlockId>, StoreError> {
    for _ in 0..2 {
        match read(settings, index) {
            Err(StoreError::Incomplete(_)) => {}
            answer => return answer,
        }
    }
    read(settings, index)
}

fn read(settings: &DynamicPropertiesStore, index: Option<&Arc<dyn KvBackend>>) -> Result<Option<BlockId>, StoreError> {
    let contradiction = |what: String| Err(StoreError::Incomplete(what));
    let number = settings.try_height(keys::LATEST_BLOCK_HEADER_NUMBER, "the head's number")?;
    let id = match settings.try_get_bytes(keys::LATEST_BLOCK_HEADER_HASH)?.as_deref() {
        None | Some([0]) => None,
        Some(id) => {
            let wrong = |_| StoreError::InvalidValueLength { got: id.len(), expected: 32 };
            Some(BlockId::from_raw(id.try_into().map_err(wrong)?))
        }
    };
    if let Some(id) = id {
        if number != Some(id.num() as i64) {
            return contradiction(format!("the head's number is {number:?}, its id is of block {}", id.num()));
        }
        return Ok(Some(id));
    }
    if let Some(number) = number.filter(|number| *number != 0) {
        return contradiction(format!("the head's number is {number}, but it has no id"));
    }
    let above = index.map_or_else(|| Ok(Vec::new()), |index| index.scan_from(&1i64.to_be_bytes(), 1))?;
    if !above.is_empty() {
        return contradiction("there are blocks above the genesis block, but no head".into());
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::MemBackend;

    /// What the settings say is judged by itself: with nothing in the index above the genesis
    /// block, and where the index is not asked.
    #[test]
    fn last_block_is_one_none_or_an_error() {
        let id = |height: i64| [&height.to_be_bytes()[..], &[9; 24]].concat();
        let number = |height: i64| Some(height.to_be_bytes().to_vec());
        let is = |height: i64| Ok(Some(BlockId::from_raw(id(height).try_into().unwrap())));
        let torn = || Err("torn");
        let cases = [
            ("nothing", None, None, Ok(None)),
            ("the settings alone", number(0), Some(vec![0]), Ok(None)),
            ("the genesis block", number(0), Some(id(0)), is(0)),
            ("a block", number(4), Some(id(4)), is(4)),
            ("a number and no id", number(4), None, torn()),
            ("a number and java's zero byte", number(4), Some(vec![0]), torn()),
            ("an id and no number", None, Some(id(4)), torn()),
            ("an id and the number 0", number(0), Some(id(4)), torn()),
            ("an id of another height", number(4), Some(id(3)), torn()),
            // The bytes of such an id read as the same height.
            ("a height below 0 in both", number(-1), Some(id(-1)), torn()),
            ("a height below 0 and no id", number(-1), None, torn()),
            ("a number of four bytes", Some(vec![0, 0, 0, 4]), Some(id(4)), torn()),
            ("half an id", number(4), Some(id(4)[..16].to_vec()), torn()),
        ];
        for (what, number, id, expected) in cases {
            let rows = Arc::new(MemBackend::new());
            for (key, value) in [(keys::LATEST_BLOCK_HEADER_NUMBER, number), (keys::LATEST_BLOCK_HEADER_HASH, id)] {
                if let Some(value) = value {
                    rows.put(key, &value).unwrap();
                }
            }
            let settings = DynamicPropertiesStore::new(rows);
            let index: Arc<dyn KvBackend> = Arc::new(MemBackend::new());
            index.put(&0i64.to_be_bytes(), &[9; 32]).unwrap();
            for index in [None, Some(&index)] {
                let answer = last_block(&settings, index);
                assert!(answer.as_ref().err().is_none_or(|e| e.is_store_failure()), "{what}: {answer:?}");
                assert_eq!(answer.map_err(|_| "torn"), expected, "{what}, index asked: {}", index.is_some());
            }
        }
    }
}
