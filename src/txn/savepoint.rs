//! Transaction-local first before-images, one per key in each savepoint frame.

use std::{collections::HashMap, mem::size_of};

use crate::{Error, ErrorKind, Result, storage::PhysicalTable};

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
    seen: HashMap<PhysicalTable, HashMap<Vec<u8>, ()>>,
    charge: usize,
}

impl Frame {
    fn contains(&self, table: PhysicalTable, key: &[u8]) -> bool {
        self.seen
            .get(&table)
            .is_some_and(|keys| keys.contains_key(key))
    }

    fn insert(&mut self, image: BeforeImage) -> Result<()> {
        let keys = self.seen.entry(image.table).or_default();
        keys.try_reserve(1).map_err(memory_error)?;
        self.entries.try_reserve(1).map_err(memory_error)?;
        keys.insert(image.key.clone(), ());
        self.entries.push(image);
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
            seen: HashMap::new(),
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
        // Include both the ordered entry and the lookup key plus bucket/vector overhead.
        let charge = key
            .len()
            .saturating_mul(2)
            .saturating_add(value.map_or(0, |v| v.len()))
            .saturating_add(3 * size_of::<BeforeImage>() + 96);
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
        target.seen = HashMap::new();
        Some(std::mem::take(&mut target.entries))
    }

    pub(super) fn release(&mut self, pos: usize) -> Result<()> {
        // The caller abandons the entire transaction if a merge fails.
        let (retained, released) = self.frames.split_at_mut(pos);
        if let Some(parent) = retained.last_mut() {
            // Oldest child first; the earliest available image wins. Release
            // each child's lookup keys before rebuilding the parent's lookup.
            for frame in released {
                frame.seen = HashMap::new();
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
}
