//! Transaction-local first before-images, one per key in each savepoint frame.

use std::{
    hash::{BuildHasher, Hash, Hasher},
    mem::size_of,
};

use crate::{
    Error, ErrorKind, Result,
    storage::{FastBuildHasher, OverlayValueRef, PhysicalTable, PriorOverlay},
};

const EMPTY_SLOT: usize = usize::MAX;

#[derive(Debug)]
pub(super) struct BeforeImage {
    pub(super) table: PhysicalTable,
    pub(super) key: Vec<u8>,
    pub(super) prior: PriorOverlay,
    charge: usize,
}

#[derive(Debug)]
struct Frame {
    name: String,
    entries: Vec<BeforeImage>,
    /// Open-addressing index storing offsets into `entries` (`EMPTY_SLOT` = empty),
    /// eliminating duplicate key allocations and nested hash maps.
    slots: Vec<usize>,
    hasher: FastBuildHasher,
    charge: usize,
}

impl Frame {
    fn marker_charge(name: &str) -> usize {
        size_of::<Self>()
            .saturating_add(name.len())
            .saturating_add(64)
    }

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
            .max(4)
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
        if self.entries.len() == self.entries.capacity() {
            let grow = self.entries.capacity().max(1);
            self.entries.try_reserve_exact(grow).map_err(memory_error)?;
        }
        let hash = self.hash_key(image.table, &image.key);
        let idx = self.entries.len();
        self.charge += image.charge;
        self.entries.push(image);
        let mask = self.slots.len() - 1;
        let mut pos = (hash as usize) & mask;
        while self.slots[pos] != EMPTY_SLOT {
            pos = (pos + 1) & mask;
        }
        self.slots[pos] = idx;
        Ok(())
    }
}

#[derive(Debug, Default)]
pub(super) struct Savepoints {
    frames: Vec<Frame>,
    bytes: usize,
}

impl Savepoints {
    pub(super) fn push(&mut self, name: &str, budget: usize) -> Result<()> {
        let charge = Frame::marker_charge(name);
        self.reserve(charge, budget)?;
        self.frames.try_reserve(1).map_err(memory_error)?;
        self.frames.push(Frame {
            name: name.to_owned(),
            entries: Vec::new(),
            slots: Vec::new(),
            hasher: FastBuildHasher::seeded(),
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
        prior: OverlayValueRef<'_>,
        budget: usize,
    ) -> Result<()> {
        if !self.needs_image(table, key) {
            return Ok(());
        }
        // Account for the stored prior overlay state and its flat open-addressing slot.
        let charge = key
            .len()
            .saturating_add(prior.value_len())
            .saturating_add(2 * size_of::<BeforeImage>() + 48);
        self.reserve(charge, budget)?;
        let image = BeforeImage {
            table,
            key: key.to_vec(),
            prior: prior.into_owned(),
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
            self.bytes -= frame.charge;
            return Some(frame.entries);
        }
        let target = &mut self.frames[pos];
        if target.entries.is_empty() {
            return None;
        }
        let marker_charge = Frame::marker_charge(&target.name);
        self.bytes -= target.charge - marker_charge;
        target.charge = marker_charge;
        target.slots = Vec::new();
        Some(std::mem::take(&mut target.entries))
    }

    pub(super) fn release(&mut self, pos: usize) -> Result<()> {
        // The caller abandons the entire transaction if a merge fails.
        let (retained, released) = self.frames.split_at_mut(pos);
        let released_bytes: usize = released.iter().map(|frame| frame.charge).sum();
        let mut promoted_bytes = 0;
        if let Some(parent) = retained.last_mut() {
            let previous_charge = parent.charge;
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
            promoted_bytes = parent.charge - previous_charge;
        }
        self.frames.truncate(pos);
        self.bytes -= released_bytes - promoted_bytes;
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
    fn release_charges_only_first_images_promoted_to_the_parent() -> Result<()> {
        let mut log = Savepoints::default();
        let table = PhysicalTable::Rows;
        let budget = 64 * 1024;
        log.push("parent", budget)?;
        let marker = log.bytes;
        log.record(table, b"p", OverlayValueRef::Value(b"original"), budget)?;
        let parent = log.bytes;

        log.push("child", budget)?;
        log.record(table, b"p", OverlayValueRef::Value(b"parent edit"), budget)?;
        let before = log.bytes;
        log.record(table, b"c", OverlayValueRef::Unmodified, budget)?;
        let child_image = log.bytes - before;
        log.push("grandchild", budget)?;
        log.record(table, b"c", OverlayValueRef::Value(b"child edit"), budget)?;
        let before = log.bytes;
        log.record(table, b"g", OverlayValueRef::Tombstone, budget)?;
        let grandchild_image = log.bytes - before;

        log.release(1)?;
        assert_eq!(log.bytes, parent + child_image + grandchild_image);
        let charged = log.bytes;
        log.push("empty", charged + Frame::marker_charge("empty"))?;
        log.release(1)?;
        assert_eq!(log.bytes, charged);
        assert_eq!(log.pop_undo_frame(0).unwrap().len(), 3);
        assert_eq!(log.bytes, marker);
        log.release(0)?;
        assert_eq!(log.bytes, 0);
        Ok(())
    }

    #[test]
    fn layered_images_keep_the_first_value_and_reuse_markers() -> Result<()> {
        let mut log = Savepoints::default();
        let table = PhysicalTable::Rows;
        log.push("s", 4096)?;
        for i in 0..1000_u32 {
            log.record(
                table,
                b"row",
                OverlayValueRef::Value(&i.to_be_bytes()),
                4096,
            )?;
        }
        assert_eq!(log.frames[0].entries.len(), 1);
        log.push("s", 4096)?;
        log.record(table, b"row", OverlayValueRef::Value(b"new"), 4096)?;
        log.record(table, b"extra", OverlayValueRef::Unmodified, 4096)?;
        log.release(log.position("s")?)?;
        let entries = log.pop_undo_frame(log.position("s")?).unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(
            entries[0].prior,
            PriorOverlay::Value(0_u32.to_be_bytes().to_vec())
        );
        assert_eq!(entries[1].prior, PriorOverlay::Unmodified);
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
            log.record(PhysicalTable::Rows, &k, OverlayValueRef::Value(&k), budget)?;
            log.record(
                PhysicalTable::Indexes,
                &k,
                OverlayValueRef::Tombstone,
                budget,
            )?;
            // Duplicate recordings in the same frame must be ignored.
            log.record(
                PhysicalTable::Rows,
                &k,
                OverlayValueRef::Value(b"overwrite"),
                budget,
            )?;
        }
        let entries = log.pop_undo_frame(0).unwrap();
        assert_eq!(entries.len(), 400);
        assert_eq!(entries[0].table, PhysicalTable::Rows);
        assert_eq!(
            entries[0].prior,
            PriorOverlay::Value(0u32.to_be_bytes().to_vec())
        );
        assert_eq!(entries[1].table, PhysicalTable::Indexes);
        assert_eq!(entries[1].prior, PriorOverlay::Tombstone);
        Ok(())
    }
}
