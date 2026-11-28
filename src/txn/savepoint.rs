//! Transaction-local first before-images, one per key in each savepoint frame.

use std::{
    collections::hash_map::RandomState,
    hash::{BuildHasher, Hash, Hasher},
    mem::size_of,
};

use crate::{Error, ErrorKind, Result, storage::PhysicalTable};

const EMPTY_SLOT: usize = usize::MAX;

#[derive(Debug)]
pub(super) struct BeforeImage {
    pub(super) table: PhysicalTable,
    pub(super) key: Vec<u8>,
    pub(super) value: Option<Vec<u8>>,
    charge: usize,
}

#[derive(Debug)]
struct Frame {
    name: String,
    entries: Vec<BeforeImage>,
    /// Open-addressing index storing offsets into `entries` (`EMPTY_SLOT` = empty),
    /// eliminating duplicate key allocations and nested hash maps.
    slots: Vec<usize>,
    hasher: RandomState,
    charge: usize,
}

impl Frame {
    fn hash_key(&self, table: PhysicalTable, key: &[u8]) -> u64 {
        let mut h = self.hasher.build_hasher();
        (table as u8).hash(&mut h);
        key.hash(&mut h);
        h.finish()
    }

    fn contains(&self, table: PhysicalTable, key: &[u8]) -> bool {
        if self.slots.is_empty() {
            return false;
        }
        let mask = self.slots.len() - 1;
        let mut pos = (self.hash_key(table, key) as usize) & mask;
        loop {
            let idx = self.slots[pos];
            if idx == EMPTY_SLOT {
                return false;
            }
            let entry = &self.entries[idx];
            if entry.table == table && entry.key.as_slice() == key {
                return true;
            }
            pos = (pos + 1) & mask;
        }
    }

    fn ensure_slot_capacity(&mut self, next_len: usize) -> Result<()> {
        if self.slots.len() >= next_len.saturating_mul(2) && !self.slots.is_empty() {
            return Ok(());
        }
        let new_cap = (self.slots.len().saturating_mul(2))
            .max(16)
            .max(next_len.saturating_mul(2).next_power_of_two());
        let mut new_slots = Vec::new();
        new_slots.try_reserve_exact(new_cap).map_err(memory_error)?;
        new_slots.resize(new_cap, EMPTY_SLOT);
        let mask = new_cap - 1;
        for (idx, entry) in self.entries.iter().enumerate() {
            let mut pos = (self.hash_key(entry.table, &entry.key) as usize) & mask;
            while new_slots[pos] != EMPTY_SLOT {
                pos = (pos + 1) & mask;
            }
            new_slots[pos] = idx;
        }
        self.slots = new_slots;
        Ok(())
    }

    fn insert(&mut self, image: BeforeImage) -> Result<()> {
        let next_len = self.entries.len() + 1;
        self.ensure_slot_capacity(next_len)?;
        self.entries.try_reserve(1).map_err(memory_error)?;
        let hash = self.hash_key(image.table, &image.key);
        let idx = self.entries.len();
        self.entries.push(image);
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
        while self.slots[pos] != EMPTY_SLOT {
            pos = (pos + 1) & mask;
        }
        self.slots[pos] = idx;
        Ok(())
    }

    fn size(&self) -> usize {
        self.entries.iter().fold(self.charge, |total, entry| {
            total.saturating_add(entry.charge)
        })
    }
}

#[derive(Debug, Default)]
pub(super) struct Savepoints {
    frames: Vec<Frame>,
    bytes: usize,
}

impl Savepoints {
    pub(super) fn push(&mut self, name: &str, budget: usize) -> Result<()> {
        let charge = size_of::<Frame>()
            .saturating_add(name.len())
            .saturating_add(64);
        self.reserve(charge, budget)?;
        self.frames.try_reserve(1).map_err(memory_error)?;
        self.frames.push(Frame {
            name: name.to_owned(),
            entries: Vec::new(),
            slots: Vec::new(),
            hasher: RandomState::new(),
            charge,
        });
        self.bytes += charge;
        Ok(())
    }

    pub(super) fn needs_image(&self, table: PhysicalTable, key: &[u8]) -> bool {
        self.frames
            .last()
            .is_some_and(|frame| !frame.contains(table, key))
    }

    pub(super) fn record(
        &mut self,
        table: PhysicalTable,
        key: &[u8],
        value: Option<&[u8]>,
        budget: usize,
    ) -> Result<()> {
        if !self.needs_image(table, key) {
            return Ok(());
        }
        // Account for the stored before-image and its flat open-addressing slot.
        let charge = key
            .len()
            .saturating_add(value.map_or(0, |v| v.len()))
            .saturating_add(2 * size_of::<BeforeImage>() + 48);
        self.reserve(charge, budget)?;
        let image = BeforeImage {
            table,
            key: key.to_vec(),
            value: value.map(Vec::from),
            charge,
        };
        self.frames.last_mut().unwrap().insert(image)?;
        self.bytes += charge;
        Ok(())
    }

    pub(super) fn position(&self, name: &str) -> Result<usize> {
        self.frames
            .iter()
            .rposition(|frame| frame.name == name)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::InvalidSavepoint,
                    format!("savepoint {name:?} does not exist"),
                )
            })
    }

    pub(super) fn pop_undo_frame(&mut self, pos: usize) -> Option<Vec<BeforeImage>> {
        if self.frames.len() > pos + 1 {
            let frame = self.frames.pop().unwrap();
            self.bytes -= frame.size();
            return Some(frame.entries);
        }
        let target = &mut self.frames[pos];
        if target.entries.is_empty() {
            return None;
        }
        self.bytes -= target.size() - target.charge;
        target.slots = Vec::new();
        Some(std::mem::take(&mut target.entries))
    }

    pub(super) fn release(&mut self, pos: usize) -> Result<()> {
        // The caller abandons the entire transaction if a merge fails.
        let (retained, released) = self.frames.split_at_mut(pos);
        if let Some(parent) = retained.last_mut() {
            // Oldest child first; the earliest available image wins. Release
            // each child's flat slot table before merging into the parent.
            for frame in released {
                frame.slots = Vec::new();
                for image in std::mem::take(&mut frame.entries) {
                    if !parent.contains(image.table, &image.key) {
                        parent.insert(image)?;
                    }
                }
            }
        }
        self.frames.truncate(pos);
        self.bytes = self.frames.iter().map(Frame::size).sum();
        Ok(())
    }

    fn reserve(&self, additional: usize, budget: usize) -> Result<()> {
        if self
            .bytes
            .checked_add(additional)
            .is_none_or(|total| total > budget)
        {
            return Err(Error::new(
                ErrorKind::ResourceLimit,
                "savepoint undo budget exceeded",
            ));
        }
        Ok(())
    }
}

fn memory_error(error: std::collections::TryReserveError) -> Error {
    Error::caused_by(ErrorKind::ResourceLimit, error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layered_images_keep_the_first_value_and_reuse_markers() -> Result<()> {
        let mut log = Savepoints::default();
        let table = PhysicalTable::Rows;
        log.push("s", 4096)?;
        for i in 0..1000_u32 {
            log.record(table, b"row", Some(&i.to_be_bytes()), 4096)?;
        }
        assert_eq!(log.frames[0].entries.len(), 1);
        log.push("s", 4096)?;
        log.record(table, b"row", Some(b"new"), 4096)?;
        log.record(table, b"extra", None, 4096)?;
        log.release(log.position("s")?)?;
        let entries = log.pop_undo_frame(log.position("s")?).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].value, Some(0_u32.to_be_bytes().to_vec()));
        assert_eq!(entries[1].value, None);
        assert!(log.pop_undo_frame(log.position("s")?).is_none());
        Ok(())
    }

    #[test]
    fn flat_index_distinguishes_tables_and_resizes_across_many_keys() -> Result<()> {
        let mut log = Savepoints::default();
        let budget = 256 * 1024;
        log.push("s", budget)?;
        for i in 0..200u32 {
            let k = i.to_be_bytes();
            log.record(PhysicalTable::Rows, &k, Some(&k), budget)?;
            log.record(PhysicalTable::Indexes, &k, None, budget)?;
            // Duplicate recordings in the same frame must be ignored.
            log.record(PhysicalTable::Rows, &k, Some(b"overwrite"), budget)?;
        }
        let entries = log.pop_undo_frame(0).unwrap();
        assert_eq!(entries.len(), 400);
        assert_eq!(entries[0].table, PhysicalTable::Rows);
        assert_eq!(entries[0].value, Some(0u32.to_be_bytes().to_vec()));
        assert_eq!(entries[1].table, PhysicalTable::Indexes);
        assert_eq!(entries[1].value, None);
        Ok(())
    }
}
