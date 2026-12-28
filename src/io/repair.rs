//! What to do about a unit in LV3 whose checksum is wrong.
//!
//! The disk gave back something else than was written, and did not say so. The rest of the
//! stripe still knows what it was, and the mapping has the checksum to recognise it by: see
//! `LogicalDisk::read_checked` of chunklet, which also writes it back. So the caller gets the
//! data, and only if there is nothing left to compute it from an error.
//!
//! Only for a unit that is certainly still what the mapping says: its blocks are pinned and the
//! mapping was looked up again after that. For one that may have been replaced meanwhile a
//! wrong checksum says nothing about the disks.

use std::sync::atomic::Ordering;

use crate::io::aligned::AlignedBuf;
use crate::io::block_backend::{BlockBackend, CheckedRead};
use crate::meta::schema::BlockmapValue;
use crate::metrics::EngineMetrics;
use crate::types::BLOCK_SIZE;

const BLOCK: usize = BLOCK_SIZE as usize;

/// Whether `raw`, read from the start of the unit, has the unit's data.
pub(crate) fn is_unit_good(raw: &[u8], mapping: &BlockmapValue) -> bool {
    let (start, end) = mapping.compressed_slice_range();
    raw.get(start..end).is_some_and(|bytes| crc32fast::hash(bytes) == mapping.crc32)
}

/// The data of a unit, though maybe not all of its disks give it back.
pub(crate) struct Reread {
    pub data: AlignedBuf,
    /// Blocks that are still wrong on a disk, as it did not take the right ones.
    pub failed: usize,
}

/// Read a unit again that had a wrong checksum, from `offset` of the device. `None` if its data
/// is lost.
pub(crate) fn reread_unit(
    device: &dyn BlockBackend,
    offset: u64,
    mapping: &BlockmapValue,
    metrics: &EngineMetrics,
) -> Option<Reread> {
    let size = mapping.compressed_read_size(BLOCK).next_multiple_of(BLOCK);
    let mut data = AlignedBuf::new(size, false).ok()?;
    let is_good = |raw: &[u8]| is_unit_good(raw, mapping);
    let failed = reread(device, offset, data.as_mut_slice(), mapping, metrics, &is_good)?;
    Some(Reread { data, failed })
}

/// [`reread_unit`] for blocks that follow each other on the disk and are a unit each. Those of
/// `raw` that are right are kept.
pub(crate) fn reread_raw_extent(
    device: &dyn BlockBackend,
    offset: u64,
    mappings: &[BlockmapValue],
    raw: &[u8],
    metrics: &EngineMetrics,
) -> Option<AlignedBuf> {
    let size = mappings.len() * BLOCK;
    let mut buf = AlignedBuf::new(size, false).ok()?;
    buf.as_mut_slice().copy_from_slice(raw.get(..size)?);
    let blocks = buf.as_mut_slice().chunks_exact_mut(BLOCK);
    let mut all_good = true;
    for (i, (block, mapping)) in blocks.zip(mappings).enumerate() {
        let is_good = |raw: &[u8]| is_unit_good(raw, mapping);
        let at = offset + (i * BLOCK) as u64;
        // Go on after one that is lost: the others get repaired.
        all_good &=
            is_good(block) || reread(device, at, block, mapping, metrics, &is_good).is_some();
    }
    all_good.then_some(buf)
}

/// Returns how many blocks are still wrong on a disk, and `None` if the data is lost.
fn reread(
    device: &dyn BlockBackend,
    offset: u64,
    buf: &mut [u8],
    mapping: &BlockmapValue,
    metrics: &EngineMetrics,
    is_good: &dyn Fn(&[u8]) -> bool,
) -> Option<usize> {
    let add = |counter: &std::sync::atomic::AtomicU64, n: usize| {
        counter.fetch_add(n as u64, Ordering::Relaxed);
    };
    let pba = mapping.pba.0;
    match device.read_checked(buf, offset, is_good) {
        Ok(CheckedRead::Good) => {
            add(&metrics.lv3_units_reread, 1);
            tracing::warn!(pba, "a unit had a wrong checksum, and is right when read again");
            Some(0)
        }
        Ok(CheckedRead::Repaired { blocks, failed }) => {
            add(&metrics.lv3_units_repaired, 1);
            add(&metrics.lv3_blocks_repaired, blocks);
            add(&metrics.lv3_blocks_not_repaired, failed);
            tracing::warn!(pba, blocks, failed, "damaged data was computed from the parity");
            Some(failed)
        }
        result => {
            add(&metrics.lv3_units_damaged, 1);
            let error = result.err().map(|e| e.to_string());
            tracing::error!(pba, ?error, "damaged data cannot be computed from the parity");
            None
        }
    }
}
