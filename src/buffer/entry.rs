use crate::error::{OnyxError, OnyxResult};
use crate::io::aligned::{round_up, AlignedBuf};
use crate::mem::payload::Payload;
use crate::meta::schema::MAX_VOLUME_ID_BYTES;
use crate::types::{Lba, BLOCK_SIZE};

pub const BUFFER_SUPERBLOCK_MAGIC: u32 = 0x4F42_5546; // "OBUF"
pub const BUFFER_ENTRY_MAGIC: u32 = 0x4245_4E54; // "BENT"
pub const BUFFER_SUPERBLOCK_SIZE: u64 = 4096;

/// Minimum entry size: fixed header (48 bytes) + at least 1 byte vol_id, 4KB-aligned = 4096
pub const MIN_ENTRY_SIZE: u32 = 4096;
/// Maximum entry size: 40 + 255 + 256*4096 ~= 1MB+. Cap at 2MB for sanity.
pub const MAX_ENTRY_SIZE: u32 = 2 * 1024 * 1024;

const CURRENT_SUPERBLOCK_VERSION: u32 = 3;
/// Fixed header size in bytes for all supported entry formats.
const FIXED_HEADER_SIZE: usize = 48;
/// Full-entry CRC format used by the direct-IO path.
const FULL_CRC_HEADER_VERSION: u8 = 1;
/// Compact buffered append format: payload is written first and the header is
/// written last, so the header alone acts as the durable commit record.
const COMPACT_HEADER_VERSION: u8 = 2;
/// Direct-IO compact format: payload blocks are written first starting at the
/// next 4KB slot, then a single 4KB header slot is written as the commit record.
const DIRECT_COMPACT_HEADER_VERSION: u8 = 3;

/// The payload is LZ4-compressed; its stored length follows the fixed header.
/// Payloads are whole blocks, so a raw entry takes one block more than its data
/// just for the header. Written where compression saves at least that block.
const COMPRESSED_HEADER_VERSION: u8 = 4;
const COMPRESSED_FIXED_SIZE: usize = FIXED_HEADER_SIZE + 4;

thread_local! {
    static COMPRESS_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

// ──────────────────────────── Superblock ────────────────────────────

/// Write buffer superblock (4096 bytes). Tracks byte offsets, not slot indices.
///
/// Layout:
///   0.. 4: magic
///   4.. 8: version
///   8..16: head_offset (next write position, bytes from device start)
///  16..24: tail_offset (oldest unflushed entry, bytes from device start)
///  24..32: capacity_bytes (total data area size in bytes)
///  32..40: used_bytes (current bytes occupied, disambiguates full vs empty when head==tail)
///  40..44: crc32
///  44..48: shard_count (current format)
#[derive(Debug, Clone, Copy)]
pub struct BufferSuperblock {
    pub magic: u32,
    pub version: u32,
    pub head_offset: u64,
    pub tail_offset: u64,
    pub capacity_bytes: u64,
    pub used_bytes: u64,
    pub crc32: u32,
    pub shard_count: u32,
}

impl BufferSuperblock {
    pub fn new(capacity_bytes: u64) -> Self {
        Self::new_with_shards(capacity_bytes, 1)
    }

    pub fn new_with_shards(capacity_bytes: u64, shard_count: u32) -> Self {
        let mut sb = Self {
            magic: BUFFER_SUPERBLOCK_MAGIC,
            version: CURRENT_SUPERBLOCK_VERSION,
            head_offset: BUFFER_SUPERBLOCK_SIZE,
            tail_offset: BUFFER_SUPERBLOCK_SIZE,
            capacity_bytes,
            used_bytes: 0,
            crc32: 0,
            shard_count: shard_count.max(1),
        };
        sb.update_crc();
        sb
    }

    pub fn to_bytes(&self) -> [u8; 4096] {
        let mut buf = [0u8; 4096];
        buf[0..4].copy_from_slice(&self.magic.to_le_bytes());
        buf[4..8].copy_from_slice(&self.version.to_le_bytes());
        buf[8..16].copy_from_slice(&self.head_offset.to_le_bytes());
        buf[16..24].copy_from_slice(&self.tail_offset.to_le_bytes());
        buf[24..32].copy_from_slice(&self.capacity_bytes.to_le_bytes());
        buf[32..40].copy_from_slice(&self.used_bytes.to_le_bytes());
        buf[40..44].copy_from_slice(&self.crc32.to_le_bytes());
        buf[44..48].copy_from_slice(&self.shard_count.to_le_bytes());
        buf
    }

    pub fn from_bytes(buf: &[u8; 4096]) -> Option<Self> {
        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        if magic != BUFFER_SUPERBLOCK_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if version != CURRENT_SUPERBLOCK_VERSION {
            return None;
        }

        let mut crc_buf = [0u8; 48];
        crc_buf.copy_from_slice(&buf[0..48]);
        crc_buf[40..44].fill(0);
        let expected_crc = crc32fast::hash(&crc_buf);

        let sb = Self {
            magic,
            version,
            head_offset: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            tail_offset: u64::from_le_bytes(buf[16..24].try_into().unwrap()),
            capacity_bytes: u64::from_le_bytes(buf[24..32].try_into().unwrap()),
            used_bytes: u64::from_le_bytes(buf[32..40].try_into().unwrap()),
            crc32: u32::from_le_bytes(buf[40..44].try_into().unwrap()),
            shard_count: u32::from_le_bytes(buf[44..48].try_into().unwrap()).max(1),
        };
        if sb.crc32 != expected_crc {
            return None;
        }
        Some(sb)
    }

    pub fn update_crc(&mut self) {
        let mut tmp = [0u8; 48];
        tmp[0..4].copy_from_slice(&self.magic.to_le_bytes());
        tmp[4..8].copy_from_slice(&self.version.to_le_bytes());
        tmp[8..16].copy_from_slice(&self.head_offset.to_le_bytes());
        tmp[16..24].copy_from_slice(&self.tail_offset.to_le_bytes());
        tmp[24..32].copy_from_slice(&self.capacity_bytes.to_le_bytes());
        tmp[32..40].copy_from_slice(&self.used_bytes.to_le_bytes());
        tmp[44..48].copy_from_slice(&self.shard_count.to_le_bytes());
        self.crc32 = crc32fast::hash(&tmp);
    }

    /// End of the data area (device end).
    pub fn data_end(&self) -> u64 {
        BUFFER_SUPERBLOCK_SIZE + self.capacity_bytes
    }

    /// Check if there's room for `entry_len` more bytes.
    /// Uses the explicit `used_bytes` counter to avoid head==tail ambiguity.
    pub fn has_room(&self, entry_len: u64) -> bool {
        let free = self.capacity_bytes.saturating_sub(self.used_bytes);
        entry_len <= free
    }
}

// ──────────────────────────── BufferEntry ────────────────────────────

/// Variable-length buffer entry. Stores raw (uncompressed) data for one or more
/// contiguous LBAs from the same volume.
///
/// On-disk layout (4KB-aligned total size):
///   0.. 4: total_len (u32 LE, 4KB-aligned)
///   4.. 8: magic
///   8..16: seq (u64 LE)
///  16..24: start_lba (u64 LE)
///  24..28: lba_count (u32 LE)
///  28..30: vol_id_len (u16 LE)
///  30    : flushed flag
///  31    : header_version (1 = 48-byte full CRC, 2 = 48-byte header-only CRC,
///          3 = header block of its own, 4 = compressed payload)
///  32..36: payload_crc32
///  36..40: entry_crc32
///  40..48: vol_created_at (u64 LE) — volume generation epoch
///  48 .. 48+vol_id_len              : vol_id
///  48+vol_id_len .. +payload_len    : payload (lba_count * BLOCK_SIZE raw)
///  ... zero padding to 4KB alignment, with an [`EntryLink`] at the very end
///
/// Header version 2 entries are used by the buffered fast path. Their entry CRC
/// covers only header bytes (including vol_id); payload integrity relies on the
/// write ordering: payload first, header last.
///
/// Header version 4 has `stored_len` (u32 LE) at 48 and vol_id at 52, followed
/// by the LZ4 block of the payload. The entry CRC covers the header; the payload
/// is checked against `payload_crc32` after decompression.
#[derive(Debug, Clone)]
pub struct BufferEntry {
    pub seq: u64,
    pub vol_id: String,
    pub start_lba: Lba,
    pub lba_count: u32,
    pub payload_crc32: u32,
    pub flushed: bool,
    /// Volume generation epoch (VolumeConfig.created_at at write time).
    pub vol_created_at: u64,
    pub payload: Payload,
}

/// A compressed payload on its way to the log.
#[derive(Debug, Clone)]
pub(crate) struct StoredPayload {
    blocks: Payload,
    len: usize,
}

/// What an entry knows of the ones before it in its shard. Recovery cannot see a missing
/// entry, but the next one says that it was there, and later ones that it was acknowledged.
///
/// The last bytes of the entry, behind everything its own checksum covers. Older versions
/// have zeros there and do not look at them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EntryLink {
    /// Seq of the entry before this one. 0 = the shard had none, or it is not known.
    pub(crate) previous: u64,
    /// Seq of the last entry that was on the disk, like all before it, when this one was
    /// written. 0 = none.
    pub(crate) acknowledged: u64,
}

pub(crate) const ENTRY_LINK_SIZE: usize = 24;
const ENTRY_LINK_MAGIC: u32 = 0x4B4E_4C42; // "BLNK"

impl EntryLink {
    /// `key` is a random number of the shard. It is what tells an entry from user data that
    /// was made to look like one: recovery comes across the insides of older entries that
    /// were overwritten in part. The seq is there because of what may be left of those, and
    /// `offset`, where the entry is in the ring, because a disk may write to another place.
    fn crc(key: u64, seq: u64, offset: u64, link: &[u8]) -> u32 {
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&key.to_le_bytes());
        hasher.update(&seq.to_le_bytes());
        hasher.update(&offset.to_le_bytes());
        hasher.update(&link[..ENTRY_LINK_SIZE - 4]);
        hasher.finalize()
    }

    /// `slot` is the whole entry `seq`.
    pub(crate) fn write(self, key: u64, seq: u64, offset: u64, slot: &mut [u8]) {
        let at = slot.len() - ENTRY_LINK_SIZE;
        let link = &mut slot[at..];
        link[0..4].copy_from_slice(&ENTRY_LINK_MAGIC.to_le_bytes());
        link[4..12].copy_from_slice(&self.previous.to_le_bytes());
        link[12..20].copy_from_slice(&self.acknowledged.to_le_bytes());
        let crc = Self::crc(key, seq, offset, link);
        link[20..24].copy_from_slice(&crc.to_le_bytes());
    }

    pub(crate) fn read(key: u64, seq: u64, offset: u64, slot: &[u8]) -> Option<Self> {
        let link = &slot[slot.len().checked_sub(ENTRY_LINK_SIZE)?..];
        let magic = u32::from_le_bytes(link[0..4].try_into().unwrap());
        let crc = u32::from_le_bytes(link[20..24].try_into().unwrap());
        (magic == ENTRY_LINK_MAGIC && crc == Self::crc(key, seq, offset, link)).then(|| Self {
            previous: u64::from_le_bytes(link[4..12].try_into().unwrap()),
            acknowledged: u64::from_le_bytes(link[12..20].try_into().unwrap()),
        })
    }
}

impl std::ops::Deref for StoredPayload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.blocks[..self.len]
    }
}

impl BufferEntry {
    pub fn encode_compact_parts(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
    ) -> OnyxResult<(Vec<u8>, u32)> {
        let id_bytes = vol_id.as_bytes();
        if id_bytes.len() > MAX_VOLUME_ID_BYTES {
            return Err(OnyxError::Config(format!(
                "vol_id too long: {} bytes (max {})",
                id_bytes.len(),
                MAX_VOLUME_ID_BYTES,
            )));
        }

        let total_len = Self::raw_size_for(vol_id, payload.len()) as u32;
        let mut header = vec![0u8; FIXED_HEADER_SIZE + id_bytes.len()];
        header[0..4].copy_from_slice(&total_len.to_le_bytes());
        header[4..8].copy_from_slice(&BUFFER_ENTRY_MAGIC.to_le_bytes());
        header[8..16].copy_from_slice(&seq.to_le_bytes());
        header[16..24].copy_from_slice(&start_lba.0.to_le_bytes());
        header[24..28].copy_from_slice(&lba_count.to_le_bytes());
        header[28..30].copy_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        header[30] = if flushed { 1 } else { 0 };
        header[31] = COMPACT_HEADER_VERSION;
        header[40..48].copy_from_slice(&vol_created_at.to_le_bytes());
        header[FIXED_HEADER_SIZE..FIXED_HEADER_SIZE + id_bytes.len()].copy_from_slice(id_bytes);

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&header[0..36]);
        hasher.update(&header[40..]);
        let entry_crc = hasher.finalize();
        header[36..40].copy_from_slice(&entry_crc.to_le_bytes());

        Ok((header, total_len))
    }

    pub(crate) fn encode_full_into_slice(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
        total_len: u32,
        buf: &mut [u8],
    ) -> OnyxResult<()> {
        let id_bytes = vol_id.as_bytes();
        if id_bytes.len() > MAX_VOLUME_ID_BYTES {
            return Err(OnyxError::Config(format!(
                "vol_id too long: {} bytes (max {})",
                id_bytes.len(),
                MAX_VOLUME_ID_BYTES,
            )));
        }

        let raw = FIXED_HEADER_SIZE + id_bytes.len() + payload.len();
        if total_len < raw as u32 {
            return Err(OnyxError::Config(format!(
                "total_len {} smaller than raw entry size {}",
                total_len, raw
            )));
        }
        if buf.len() < total_len as usize {
            return Err(OnyxError::Config(format!(
                "destination buffer too small: need {}, got {}",
                total_len,
                buf.len()
            )));
        }
        // The header (0..40), reserved gap (40..48), vol_id and
        // payload (48..data_end) are ALL written explicitly below.
        // The CRC compute reads only those regions — never the
        // padding tail. So we only need to zero `[data_end..total_len)`
        // for stale-byte hygiene (decoder ignores it, but defensive).
        //
        // Old code zeroed the entire `[0..total_len)` upfront, then
        // immediately overwrote `[0..data_end)`. Flamegraph
        // attributed ~20 G samples on the `persistent-slot` LV2
        // commit-log writer to that `__memset` plus its first-touch
        // page faults — pure double work for the bulk of every
        // entry. `data_end` is computed early so the bulk memset is
        // gone.
        let payload_start = FIXED_HEADER_SIZE + id_bytes.len();
        let data_end = payload_start + payload.len();
        if data_end < total_len as usize {
            buf[data_end..total_len as usize].fill(0);
        }

        buf[0..4].copy_from_slice(&total_len.to_le_bytes());
        buf[4..8].copy_from_slice(&BUFFER_ENTRY_MAGIC.to_le_bytes());
        buf[8..16].copy_from_slice(&seq.to_le_bytes());
        buf[16..24].copy_from_slice(&start_lba.0.to_le_bytes());
        buf[24..28].copy_from_slice(&lba_count.to_le_bytes());
        buf[28..30].copy_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        buf[30] = if flushed { 1 } else { 0 };
        buf[31] = FULL_CRC_HEADER_VERSION;
        buf[32..36].copy_from_slice(&payload_crc32.to_le_bytes());
        buf[40..48].copy_from_slice(&vol_created_at.to_le_bytes());

        buf[FIXED_HEADER_SIZE..payload_start].copy_from_slice(id_bytes);
        buf[payload_start..data_end].copy_from_slice(payload);

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..36]);
        hasher.update(&buf[40..payload_start]);
        // append already hashed the payload before staging this entry. Rebuild
        // that hash state and combine it with the header CRC so preparation
        // does not scan the payload a second time.
        let payload_hasher =
            crc32fast::Hasher::new_with_initial_len(payload_crc32, payload.len() as u64);
        hasher.combine(&payload_hasher);
        let entry_crc = hasher.finalize();
        buf[36..40].copy_from_slice(&entry_crc.to_le_bytes());

        Ok(())
    }

    fn encode_with_total_len(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
        total_len: u32,
    ) -> OnyxResult<Vec<u8>> {
        let mut buf = vec![0u8; total_len as usize];
        Self::encode_full_into_slice(
            seq,
            vol_id,
            start_lba,
            lba_count,
            payload_crc32,
            flushed,
            vol_created_at,
            payload,
            total_len,
            &mut buf,
        )?;
        Ok(buf)
    }

    pub fn raw_size_for(vol_id: &str, payload_len: usize) -> usize {
        FIXED_HEADER_SIZE + vol_id.len() + payload_len
    }

    pub fn encode(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
    ) -> OnyxResult<Vec<u8>> {
        let raw = Self::raw_size_for(vol_id, payload.len());
        let total_len = round_up(raw, BLOCK_SIZE as usize) as u32;
        Self::encode_with_total_len(
            seq,
            vol_id,
            start_lba,
            lba_count,
            payload_crc32,
            flushed,
            vol_created_at,
            payload,
            total_len,
        )
    }

    /// Serialize directly into a 4KB-aligned buffer for O_DIRECT writes.
    pub fn encode_aligned(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
    ) -> OnyxResult<AlignedBuf> {
        let raw = Self::raw_size_for(vol_id, payload.len());
        let total_len = round_up(raw, BLOCK_SIZE as usize) as u32;
        let mut buf = AlignedBuf::new(total_len as usize, false)?;
        Self::encode_into_aligned(
            seq,
            vol_id,
            start_lba,
            lba_count,
            payload_crc32,
            flushed,
            vol_created_at,
            payload,
            &mut buf,
        )?;
        Ok(buf)
    }

    /// Serialize into an existing 4KB-aligned buffer. Returns the encoded length.
    pub fn encode_into_aligned(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
        buf: &mut AlignedBuf,
    ) -> OnyxResult<u32> {
        let raw = Self::raw_size_for(vol_id, payload.len());
        let total_len = round_up(raw, BLOCK_SIZE as usize) as u32;
        if buf.len() < total_len as usize {
            return Err(OnyxError::Config(format!(
                "aligned buffer too small: need {}, got {}",
                total_len,
                buf.len()
            )));
        }
        Self::encode_full_into_slice(
            seq,
            vol_id,
            start_lba,
            lba_count,
            payload_crc32,
            flushed,
            vol_created_at,
            payload,
            total_len,
            buf.as_mut_slice(),
        )?;
        Ok(total_len)
    }

    /// The payload as a version 4 entry stores it; `None` where that would not
    /// take fewer blocks than the raw entry.
    pub(crate) fn compress_payload(vol_id: &str, payload: &[u8]) -> Option<StoredPayload> {
        COMPRESS_SCRATCH.with_borrow_mut(|scratch| {
            let bound = lz4_flex::block::get_maximum_output_size(payload.len());
            let bound = round_up(bound, BLOCK_SIZE as usize);
            if scratch.len() < bound {
                scratch.resize(bound, 0);
            }
            let stored = lz4_flex::block::compress_into(payload, scratch).ok()?;
            let raw = round_up(Self::raw_size_for(vol_id, payload.len()), BLOCK_SIZE as usize);
            if Self::compressed_disk_len(vol_id, stored) >= raw {
                return None;
            }
            // Whole blocks, because those buffers are recycled.
            let blocks = round_up(stored, BLOCK_SIZE as usize);
            scratch[stored..blocks].fill(0);
            Some(StoredPayload {
                blocks: Payload::copy_from(&scratch[..blocks]),
                len: stored,
            })
        })
    }

    /// A raw entry always has room for its [`EntryLink`]: the header takes a block of its
    /// own next to a payload of whole ones. Here it has to be counted.
    pub(crate) fn compressed_disk_len(vol_id: &str, stored_len: usize) -> usize {
        let len = COMPRESSED_FIXED_SIZE + vol_id.len() + stored_len + ENTRY_LINK_SIZE;
        round_up(len, BLOCK_SIZE as usize)
    }

    /// Fill `buf`, the whole slot of a version 4 entry. An entry that is `flushed`
    /// needs no payload; one written over the first block of an older entry of
    /// this version marks that one as flushed.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn encode_compressed_into_slice(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        stored: &[u8],
        total_len: u32,
        buf: &mut [u8],
    ) -> OnyxResult<()> {
        let id_bytes = vol_id.as_bytes();
        let header_end = COMPRESSED_FIXED_SIZE + id_bytes.len();
        let data_end = header_end + stored.len();
        if id_bytes.len() > MAX_VOLUME_ID_BYTES || buf.len() < data_end {
            return Err(OnyxError::Config(format!(
                "compressed buffer entry of {data_end} bytes (vol_id {}) does not fit {}",
                id_bytes.len(),
                buf.len()
            )));
        }
        buf[0..4].copy_from_slice(&total_len.to_le_bytes());
        buf[4..8].copy_from_slice(&BUFFER_ENTRY_MAGIC.to_le_bytes());
        buf[8..16].copy_from_slice(&seq.to_le_bytes());
        buf[16..24].copy_from_slice(&start_lba.0.to_le_bytes());
        buf[24..28].copy_from_slice(&lba_count.to_le_bytes());
        buf[28..30].copy_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        buf[30] = u8::from(flushed);
        buf[31] = COMPRESSED_HEADER_VERSION;
        buf[32..36].copy_from_slice(&payload_crc32.to_le_bytes());
        buf[40..48].copy_from_slice(&vol_created_at.to_le_bytes());
        buf[FIXED_HEADER_SIZE..COMPRESSED_FIXED_SIZE]
            .copy_from_slice(&(stored.len() as u32).to_le_bytes());
        buf[COMPRESSED_FIXED_SIZE..header_end].copy_from_slice(id_bytes);
        buf[header_end..data_end].copy_from_slice(stored);
        buf[data_end..].fill(0);

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..36]);
        hasher.update(&buf[40..header_end]);
        buf[36..40].copy_from_slice(&hasher.finalize().to_le_bytes());
        Ok(())
    }

    /// [`Self::from_bytes`] of a version 4 entry whose length, magic and version
    /// have been checked.
    fn from_compressed_bytes(buf: &[u8], total_len: usize) -> Option<Self> {
        let vol_id_len = u16::from_le_bytes(buf[28..30].try_into().unwrap()) as usize;
        let header_end = COMPRESSED_FIXED_SIZE + vol_id_len;
        if vol_id_len > MAX_VOLUME_ID_BYTES || header_end > total_len {
            return None;
        }
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..36]);
        hasher.update(&buf[40..header_end]);
        if hasher.finalize() != u32::from_le_bytes(buf[36..40].try_into().unwrap()) {
            return None;
        }
        let stored_len =
            u32::from_le_bytes(buf[FIXED_HEADER_SIZE..COMPRESSED_FIXED_SIZE].try_into().unwrap());
        let stored = buf[header_end..total_len].get(..stored_len as usize)?;
        let lba_count = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        let payload_crc32 = u32::from_le_bytes(buf[32..36].try_into().unwrap());
        let flushed = buf[30] != 0;
        let payload = if flushed {
            Payload::from(Vec::new())
        } else {
            let mut raw = AlignedBuf::new(lba_count as usize * BLOCK_SIZE as usize, false).ok()?;
            let len = lba_count as usize * BLOCK_SIZE as usize;
            let raw = &mut raw.as_mut_slice()[..len];
            if lz4_flex::block::decompress_into(stored, raw).ok()? != len
                || crc32fast::hash(raw) != payload_crc32
            {
                return None;
            }
            Payload::copy_from(raw)
        };
        Some(Self {
            seq: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            vol_id: std::str::from_utf8(&buf[COMPRESSED_FIXED_SIZE..header_end]).ok()?.to_string(),
            start_lba: Lba(u64::from_le_bytes(buf[16..24].try_into().unwrap())),
            lba_count,
            payload_crc32,
            flushed,
            vol_created_at: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
            payload,
        })
    }

    pub fn direct_compact_total_len(payload_len: usize) -> u32 {
        (BLOCK_SIZE as usize + payload_len) as u32
    }

    pub fn encode_direct_compact_header(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        flushed: bool,
        vol_created_at: u64,
        payload_len: usize,
    ) -> OnyxResult<AlignedBuf> {
        let mut buf = AlignedBuf::new(BLOCK_SIZE as usize, false)?;
        Self::encode_direct_compact_header_into(
            seq,
            vol_id,
            start_lba,
            lba_count,
            flushed,
            vol_created_at,
            payload_len,
            &mut buf,
        )?;
        Ok(buf)
    }

    pub fn encode_direct_compact_header_into(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        flushed: bool,
        vol_created_at: u64,
        payload_len: usize,
        buf: &mut AlignedBuf,
    ) -> OnyxResult<u32> {
        let id_bytes = vol_id.as_bytes();
        if id_bytes.len() > MAX_VOLUME_ID_BYTES {
            return Err(OnyxError::Config(format!(
                "vol_id too long: {} bytes (max {})",
                id_bytes.len(),
                MAX_VOLUME_ID_BYTES,
            )));
        }

        let header_end = FIXED_HEADER_SIZE + id_bytes.len();
        if header_end > BLOCK_SIZE as usize {
            return Err(OnyxError::Config(format!(
                "direct compact header exceeds one slot: {} bytes",
                header_end
            )));
        }
        if buf.len() < BLOCK_SIZE as usize {
            return Err(OnyxError::Config(format!(
                "aligned buffer too small: need {}, got {}",
                BLOCK_SIZE,
                buf.len()
            )));
        }

        let total_len = Self::direct_compact_total_len(payload_len);
        let slot = &mut buf.as_mut_slice()[..BLOCK_SIZE as usize];
        // Writes below cover 0..36, 40..48, FIXED_HEADER_SIZE..header_end
        // and 36..40 (entry_crc, written last). Bytes 36..40 are
        // overwritten before any read, so they don't need pre-zeroing.
        // Bytes header_end..BLOCK_SIZE are unused padding within the
        // header block and never read after `total_len` is set. Zero
        // only those two ranges instead of memsetting the full 4 KiB
        // slot every call — see `encode_full_into_slice` for the same
        // optimization (~20 G samples on the persistent-slot writer).
        slot[32..36].fill(0); // payload_crc32 field, intentionally zero for direct-compact
        if header_end < BLOCK_SIZE as usize {
            slot[header_end..BLOCK_SIZE as usize].fill(0);
        }
        slot[0..4].copy_from_slice(&total_len.to_le_bytes());
        slot[4..8].copy_from_slice(&BUFFER_ENTRY_MAGIC.to_le_bytes());
        slot[8..16].copy_from_slice(&seq.to_le_bytes());
        slot[16..24].copy_from_slice(&start_lba.0.to_le_bytes());
        slot[24..28].copy_from_slice(&lba_count.to_le_bytes());
        slot[28..30].copy_from_slice(&(id_bytes.len() as u16).to_le_bytes());
        slot[30] = if flushed { 1 } else { 0 };
        slot[31] = DIRECT_COMPACT_HEADER_VERSION;
        // payload_crc32 field already zeroed above; vol_created_at next.
        slot[40..48].copy_from_slice(&vol_created_at.to_le_bytes());
        slot[FIXED_HEADER_SIZE..header_end].copy_from_slice(id_bytes);

        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&slot[0..36]);
        hasher.update(&slot[40..header_end]);
        let entry_crc = hasher.finalize();
        slot[36..40].copy_from_slice(&entry_crc.to_le_bytes());
        Ok(total_len)
    }

    pub fn encode_compact(
        seq: u64,
        vol_id: &str,
        start_lba: Lba,
        lba_count: u32,
        payload_crc32: u32,
        flushed: bool,
        vol_created_at: u64,
        payload: &[u8],
    ) -> OnyxResult<Vec<u8>> {
        let raw = Self::raw_size_for(vol_id, payload.len()) as u32;
        Self::encode_with_total_len(
            seq,
            vol_id,
            start_lba,
            lba_count,
            payload_crc32,
            flushed,
            vol_created_at,
            payload,
            raw,
        )
    }

    /// Compute the 4KB-aligned disk size for this entry.
    pub fn disk_size(&self) -> u32 {
        let raw = FIXED_HEADER_SIZE + self.vol_id.len() + self.payload.len();
        round_up(raw, BLOCK_SIZE as usize) as u32
    }

    /// Serialize to a 4KB-aligned byte vector.
    pub fn to_bytes(&self) -> OnyxResult<Vec<u8>> {
        Self::encode(
            self.seq,
            &self.vol_id,
            self.start_lba,
            self.lba_count,
            self.payload_crc32,
            self.flushed,
            self.vol_created_at,
            &self.payload,
        )
    }

    /// Deserialize from a byte slice. The slice must be at least `total_len` bytes.
    /// Returns None if magic, CRC, or UTF-8 checks fail.
    /// Supports the current entry formats: version 1 (full CRC), version 2
    /// (header-only CRC), version 3 (direct compact header slot) and version 4
    /// (compressed payload).
    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < FIXED_HEADER_SIZE {
            return None;
        }

        let total_len = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        if (total_len as usize) < FIXED_HEADER_SIZE || total_len > MAX_ENTRY_SIZE {
            return None;
        }
        if buf.len() < total_len as usize {
            return None;
        }

        let magic = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if magic != BUFFER_ENTRY_MAGIC {
            return None;
        }

        let header_version = buf[31];
        if header_version == COMPRESSED_HEADER_VERSION {
            return Self::from_compressed_bytes(buf, total_len as usize);
        }
        if header_version != FULL_CRC_HEADER_VERSION
            && header_version != COMPACT_HEADER_VERSION
            && header_version != DIRECT_COMPACT_HEADER_VERSION
        {
            return None;
        }

        let vol_id_len = u16::from_le_bytes(buf[28..30].try_into().unwrap()) as usize;
        if vol_id_len > MAX_VOLUME_ID_BYTES {
            return None;
        }

        let lba_count = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        let payload_len = lba_count as usize * BLOCK_SIZE as usize;
        let payload_start = if header_version == DIRECT_COMPACT_HEADER_VERSION {
            BLOCK_SIZE as usize
        } else {
            FIXED_HEADER_SIZE + vol_id_len
        };
        let data_end = payload_start + payload_len;
        if data_end > total_len as usize {
            return None;
        }

        let header_end = FIXED_HEADER_SIZE + vol_id_len;

        // Verify entry CRC. Compact v4 entries only cover header bytes because
        // payload is written before the header commit record.
        let stored_crc = u32::from_le_bytes(buf[36..40].try_into().unwrap());
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..36]);
        if header_version >= COMPACT_HEADER_VERSION {
            hasher.update(&buf[40..header_end]);
        } else {
            hasher.update(&buf[40..data_end]);
        }
        let computed_crc = hasher.finalize();
        if stored_crc != computed_crc {
            return None;
        }

        let vol_created_at = u64::from_le_bytes(buf[40..48].try_into().unwrap());

        // vol_id must be valid UTF-8
        let vid_start = FIXED_HEADER_SIZE;
        let vol_id = std::str::from_utf8(&buf[vid_start..vid_start + vol_id_len])
            .ok()?
            .to_string();

        let payload = Payload::copy_from(&buf[payload_start..payload_start + payload_len]);

        let payload_crc32 = u32::from_le_bytes(buf[32..36].try_into().unwrap());
        if header_version == FULL_CRC_HEADER_VERSION && crc32fast::hash(&payload) != payload_crc32 {
            return None;
        }

        Some(Self {
            seq: u64::from_le_bytes(buf[8..16].try_into().unwrap()),
            vol_id,
            start_lba: Lba(u64::from_le_bytes(buf[16..24].try_into().unwrap())),
            lba_count,
            payload_crc32,
            flushed: buf[30] != 0,
            vol_created_at,
            payload,
        })
    }

    /// The seq that a header claims, before anything is checked. `None`: not a header.
    pub(crate) fn claimed_seq(buf: &[u8]) -> Option<u64> {
        let magic = u32::from_le_bytes(buf.get(4..8)?.try_into().unwrap());
        let seq = u64::from_le_bytes(buf.get(8..16)?.try_into().unwrap());
        (magic == BUFFER_ENTRY_MAGIC).then_some(seq)
    }

    /// An entry whose header is as it was written, whatever became of its payload. It
    /// comes without the payload, and with its length on the disk. Only for the versions
    /// that check the payload; the others are valid if their header is.
    pub(crate) fn from_intact_header(buf: &[u8]) -> Option<(Self, u32)> {
        let header = buf.get(..FIXED_HEADER_SIZE)?;
        let total_len = u32::from_le_bytes(header[0..4].try_into().unwrap());
        let seq = Self::claimed_seq(header)?;
        let version = header[31];
        let fixed = match version {
            FULL_CRC_HEADER_VERSION => FIXED_HEADER_SIZE,
            COMPRESSED_HEADER_VERSION => COMPRESSED_FIXED_SIZE,
            _ => return None,
        };
        let vol_id_len = u16::from_le_bytes(header[28..30].try_into().unwrap()) as usize;
        let lba_count = u32::from_le_bytes(header[24..28].try_into().unwrap());
        let payload_crc32 = u32::from_le_bytes(header[32..36].try_into().unwrap());
        let header_end = fixed + vol_id_len;
        if total_len > MAX_ENTRY_SIZE
            || vol_id_len > MAX_VOLUME_ID_BYTES
            || header_end > (total_len as usize).min(buf.len())
        {
            return None;
        }
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&buf[0..36]);
        hasher.update(&buf[40..header_end]);
        if version == FULL_CRC_HEADER_VERSION {
            // The checksum of the whole is made of those of the header and the payload,
            // and the header has the latter.
            let payload_len = u64::from(lba_count) * u64::from(BLOCK_SIZE);
            if header_end as u64 + payload_len > u64::from(total_len) {
                return None;
            }
            hasher.combine(&crc32fast::Hasher::new_with_initial_len(payload_crc32, payload_len));
        }
        if hasher.finalize() != u32::from_le_bytes(buf[36..40].try_into().unwrap()) {
            return None;
        }
        let entry = Self {
            seq,
            vol_id: std::str::from_utf8(&buf[fixed..header_end]).ok()?.to_string(),
            start_lba: Lba(u64::from_le_bytes(buf[16..24].try_into().unwrap())),
            lba_count,
            payload_crc32,
            flushed: buf[30] != 0,
            vol_created_at: u64::from_le_bytes(buf[40..48].try_into().unwrap()),
            payload: Payload::from(Vec::new()),
        };
        Some((entry, round_up(total_len as usize, BLOCK_SIZE as usize) as u32))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn combined_full_entry_crc_matches_direct_payload_scan() {
        for payload_len in [
            BLOCK_SIZE as usize,
            8 * BLOCK_SIZE as usize,
            32 * BLOCK_SIZE as usize,
        ] {
            let payload = (0..payload_len)
                .map(|index| (index.wrapping_mul(131) as u8) ^ 0x5a)
                .collect::<Vec<_>>();
            for volume_id_len in [1, MAX_VOLUME_ID_BYTES] {
                let volume_id = "v".repeat(volume_id_len);
                let payload_crc = crc32fast::hash(&payload);
                let encoded = BufferEntry::encode(
                    0x0102_0304_0506_0708,
                    &volume_id,
                    Lba(0x1112_1314_1516_1718),
                    (payload_len / BLOCK_SIZE as usize) as u32,
                    payload_crc,
                    false,
                    0x2122_2324_2526_2728,
                    &payload,
                )
                .unwrap();

                let payload_start = FIXED_HEADER_SIZE + volume_id_len;
                let data_end = payload_start + payload_len;
                let mut reference = crc32fast::Hasher::new();
                reference.update(&encoded[0..36]);
                reference.update(&encoded[40..data_end]);
                let stored = u32::from_le_bytes(encoded[36..40].try_into().unwrap());

                assert_eq!(stored, reference.finalize());
                assert!(BufferEntry::from_bytes(&encoded).is_some());
            }
        }
    }

    #[test]
    fn combined_full_entry_crc_rejects_mismatched_payload_crc() {
        let payload = vec![0xa5; BLOCK_SIZE as usize];
        let encoded = BufferEntry::encode(
            1,
            "v",
            Lba(2),
            1,
            crc32fast::hash(&payload) ^ 1,
            false,
            3,
            &payload,
        )
        .unwrap();

        assert!(BufferEntry::from_bytes(&encoded).is_none());
    }

    /// Pseudo-random blocks of which `zeros` bytes are zero.
    fn blocks(count: usize, zeros: usize) -> Vec<u8> {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        (0..count * BLOCK_SIZE as usize)
            .map(|at| {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                let keep = at % BLOCK_SIZE as usize >= zeros;
                if keep { (state >> 56) as u8 } else { 0 }
            })
            .collect()
    }

    fn compressed_entry(vol_id: &str, payload: &[u8]) -> Option<Vec<u8>> {
        let stored = BufferEntry::compress_payload(vol_id, payload)?;
        let len = BufferEntry::compressed_disk_len(vol_id, stored.len());
        let mut slot = vec![0xEE; len];
        BufferEntry::encode_compressed_into_slice(
            7,
            vol_id,
            Lba(90),
            (payload.len() / BLOCK_SIZE as usize) as u32,
            crc32fast::hash(payload),
            false,
            11,
            &stored,
            len as u32,
            &mut slot,
        )
        .unwrap();
        Some(slot)
    }

    #[test]
    fn compressed_entries_round_trip_and_take_fewer_blocks() {
        for vol_id in ["v".to_string(), "v".repeat(MAX_VOLUME_ID_BYTES)] {
            for count in [1, 4, 32, 256] {
                // Barely enough for the header, a quarter, and nothing but zeros.
                for zeros in [512, 1024, BLOCK_SIZE as usize] {
                    let payload = blocks(count, zeros);
                    let slot = compressed_entry(&vol_id, &payload).unwrap();
                    assert!(slot.len() <= payload.len(), "{count} blocks, {zeros} zeros");
                    let entry = BufferEntry::from_bytes(&slot).unwrap();
                    assert!(entry.payload.as_ref() == payload.as_slice());
                    assert_eq!(
                        (entry.seq, entry.start_lba, entry.lba_count, entry.vol_created_at),
                        (7, Lba(90), count as u32, 11)
                    );
                    assert_eq!((entry.vol_id.as_str(), entry.flushed), (vol_id.as_str(), false));
                }
            }
        }
        assert!(BufferEntry::compress_payload("v", &blocks(8, 0)).is_none());
        // Shrinks, but by less than the header takes.
        assert!(BufferEntry::compress_payload("v", &blocks(1, 40)).is_none());
    }

    #[test]
    fn a_damaged_compressed_entry_is_not_an_entry() {
        let slot = compressed_entry("vol", &blocks(4, 1024)).unwrap();
        let stored = u32::from_le_bytes(slot[48..52].try_into().unwrap()) as usize;
        let used = COMPRESSED_FIXED_SIZE + 3 + stored;
        for at in (0..COMPRESSED_FIXED_SIZE + 3).chain((60..used).step_by(97)) {
            for bit in [0x01, 0x80] {
                let mut damaged = slot.clone();
                damaged[at] ^= bit;
                let decoded = BufferEntry::from_bytes(&damaged);
                assert!(decoded.is_none(), "byte {at} bit {bit:#x} went unnoticed");
            }
        }
        // Its later blocks did not make it to the disk.
        let mut torn = slot.clone();
        torn[BLOCK_SIZE as usize..].fill(0);
        assert!(BufferEntry::from_bytes(&torn).is_none());
        assert!(BufferEntry::from_bytes(&slot[..slot.len() - 1]).is_none());
    }

    fn entry_of(version: u8) -> Vec<u8> {
        let payload = blocks(4, if version == COMPRESSED_HEADER_VERSION { 3000 } else { 0 });
        if version == COMPRESSED_HEADER_VERSION {
            return compressed_entry("volume", &payload).unwrap();
        }
        let crc = crc32fast::hash(&payload);
        BufferEntry::encode(9, "volume", Lba(5), 4, crc, false, 3, &payload).unwrap()
    }

    #[test]
    fn a_header_is_known_to_be_intact_without_the_payload() {
        for version in [FULL_CRC_HEADER_VERSION, COMPRESSED_HEADER_VERSION] {
            let whole = entry_of(version);
            assert_eq!(whole[31], version);
            let entry = BufferEntry::from_bytes(&whole).unwrap();

            let mut damaged = whole.clone();
            damaged[BLOCK_SIZE as usize..].fill(0);
            assert!(BufferEntry::from_bytes(&damaged).is_none());
            let (header, len) = BufferEntry::from_intact_header(&damaged).unwrap();
            assert_eq!(len as usize, whole.len());
            assert_eq!(
                (header.seq, header.vol_id, header.start_lba, header.lba_count),
                (entry.seq, entry.vol_id, entry.start_lba, entry.lba_count)
            );
            assert_eq!(
                (header.payload_crc32, header.vol_created_at, header.payload.len()),
                (entry.payload_crc32, entry.vol_created_at, 0)
            );

            for at in 0..FIXED_HEADER_SIZE + 4 {
                let mut damaged = damaged.clone();
                damaged[at] ^= 0x10;
                assert!(BufferEntry::from_intact_header(&damaged).is_none(), "byte {at}");
            }
        }
    }

    #[test]
    fn a_link_does_not_touch_its_entry_and_belongs_to_no_other() {
        let link = EntryLink { previous: 7, acknowledged: 4 };
        for version in [FULL_CRC_HEADER_VERSION, COMPRESSED_HEADER_VERSION] {
            let mut slot = entry_of(version);
            let payload = BufferEntry::from_bytes(&slot).unwrap().payload.to_vec();
            assert_eq!(EntryLink::read(1, 9, 8192, &slot), None);
            link.write(1, 9, 8192, &mut slot);
            assert_eq!(BufferEntry::from_bytes(&slot).unwrap().payload.to_vec(), payload);
            assert_eq!(EntryLink::read(1, 9, 8192, &slot), Some(link));
            assert_eq!(EntryLink::read(1, 10, 8192, &slot), None);
            assert_eq!(EntryLink::read(2, 9, 8192, &slot), None, "another log's");
            assert_eq!(EntryLink::read(1, 9, 4096, &slot), None, "written to another place");
            let at = slot.len() - 10;
            slot[at] ^= 1;
            assert_eq!(EntryLink::read(1, 9, 8192, &slot), None);
        }
    }

    #[test]
    fn every_entry_has_room_for_its_link() {
        for vol_id_len in [1, 7, MAX_VOLUME_ID_BYTES] {
            for stored in 1..3 * BLOCK_SIZE as usize {
                let used = COMPRESSED_FIXED_SIZE + vol_id_len + stored;
                let disk_len = BufferEntry::compressed_disk_len(&"v".repeat(vol_id_len), stored);
                assert!(disk_len - used >= ENTRY_LINK_SIZE);
            }
            let raw = BufferEntry::raw_size_for(&"v".repeat(vol_id_len), BLOCK_SIZE as usize);
            assert!(round_up(raw, BLOCK_SIZE as usize) - raw >= ENTRY_LINK_SIZE);
        }
    }
}
