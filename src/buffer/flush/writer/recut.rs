//! Units for free space without a run that holds them whole.
//!
//! A compressed unit is one blob on consecutive blocks. Overwrites at random
//! leave free space in single blocks, and then such a unit can never be placed,
//! however much is free: 3.8 TiB in 980 million single blocks once stopped all
//! writes of a test pool for good.

use super::*;
use crate::buffer::pipeline::DedupCompletion;
use crate::compress::codec::create_compressor;
use crate::error::OnyxError;

const BLOCK: usize = BLOCK_SIZE as usize;

/// How the LBAs of a unit are cut: how many each piece has, the codec and the
/// data.
type Pieces = Vec<(u32, u8, Vec<u8>)>;

impl BufferFlusher {
    /// `unit` as units of one block each. They complete together.
    pub(super) fn recut_into_blocks(
        unit: &CompressedUnit,
        seqs: &[u64],
        completion: Option<&Arc<DedupCompletion>>,
        metrics: &EngineMetrics,
    ) -> OnyxResult<Vec<CompressedUnit>> {
        if Self::is_full_raw_unit(unit) {
            return Ok(Self::split_raw_unit(unit, seqs, completion, metrics));
        }
        let pieces = compress_into_blocks(unit)?;
        let shared = share_completion(completion, pieces.len() as u32, seqs);
        let blocks_before = unit.payload_len().div_ceil(BLOCK) as u64;
        for (counter, n) in [
            (&metrics.flush_writer_recut_units, 1),
            (&metrics.flush_writer_recut_blocks_before, blocks_before),
            (&metrics.flush_writer_recut_blocks_after, pieces.len() as u64),
        ] {
            counter.fetch_add(n, Ordering::Relaxed);
        }
        let mut at = 0usize;
        Ok(pieces
            .into_iter()
            .map(|(count, compression, data)| {
                let payload = CompressedPayload::Contiguous(data);
                let piece = unit.piece(at, count, payload, compression, shared.clone());
                at += count as usize;
                piece
            })
            .collect())
    }

    /// An uncompressed unit as one unit per LBA. They complete together.
    pub(super) fn split_raw_unit(
        unit: &CompressedUnit,
        seqs: &[u64],
        completion: Option<&Arc<DedupCompletion>>,
        metrics: &EngineMetrics,
    ) -> Vec<CompressedUnit> {
        let pieces = unit.lba_count;
        let shared = share_completion(completion, pieces, seqs);
        metrics
            .flush_writer_raw_split_units
            .fetch_add(1, Ordering::Relaxed);
        metrics
            .flush_writer_raw_split_pieces
            .fetch_add(u64::from(pieces), Ordering::Relaxed);
        (0..pieces as usize)
            .map(|position| unit.single_block_unit(position, shared.clone()))
            .collect()
    }
}

/// The completion for `pieces` parts of a unit that held one count of
/// `completion`: done fires once the last of them settles.
fn share_completion(
    completion: Option<&Arc<DedupCompletion>>,
    pieces: u32,
    seqs: &[u64],
) -> Arc<DedupCompletion> {
    match completion {
        Some(completion) => {
            completion.add_pending(pieces - 1);
            completion.clone()
        }
        None => DedupCompletion::new(pieces, seqs.to_vec()),
    }
}

/// Decompress `unit` and store its LBAs in pieces of at most one block: as many
/// together as fit in it compressed, those that would be alone in it raw.
fn compress_into_blocks(unit: &CompressedUnit) -> OnyxResult<Pieces> {
    let algo = CompressionAlgo::from_u8(unit.compression)
        .ok_or_else(|| OnyxError::Compress(format!("unknown codec {}", unit.compression)))?;
    let codec = create_compressor(algo);
    let lbas = unit.lba_count as usize;
    let mut raw = vec![0u8; lbas * BLOCK];
    codec.decompress(&unit.materialize_payload(), &mut raw, lbas * BLOCK)?;

    let mut packed = vec![0u8; codec.max_compressed_size(raw.len())];
    // What an LBA takes; the first guess is the whole unit's average.
    let mut lba_bytes = unit.payload_len().div_ceil(lbas).max(1);
    let mut pieces = Pieces::with_capacity(lbas);
    let mut at = 0;
    while at < lbas {
        let mut count = (BLOCK / lba_bytes).clamp(1, lbas - at);
        let mut data = None;
        while count > 1 {
            let Some(size) = codec.compress(&raw[at * BLOCK..(at + count) * BLOCK], &mut packed)
            else {
                count = 1;
                break;
            };
            lba_bytes = size.div_ceil(count).max(1);
            if size <= BLOCK {
                data = Some(packed[..size].to_vec());
                break;
            }
            count = (BLOCK / lba_bytes).clamp(1, count - 1);
        }
        pieces.push(match data {
            Some(data) => (count as u32, unit.compression, data),
            None => (1, 0, raw[at * BLOCK..(at + 1) * BLOCK].to_vec()),
        });
        at += count;
    }
    Ok(pieces)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A unit whose LBA `i` starts with `noise[i]` bytes that do not compress.
    fn unit(noise: &[usize], algo: CompressionAlgo) -> (CompressedUnit, Vec<u8>) {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut raw = vec![7u8; noise.len() * BLOCK];
        for (block, &bytes) in raw.chunks_mut(BLOCK).zip(noise) {
            for byte in &mut block[..bytes] {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                *byte = (x >> 32) as u8;
            }
        }
        let codec = create_compressor(algo);
        let mut data = vec![0; codec.max_compressed_size(raw.len())];
        let size = codec.compress(&raw, &mut data).unwrap();
        data.truncate(size);
        let mut unit = super::super::super::tests::make_unit(0, 5);
        unit.start_lba = Lba(100);
        unit.lba_count = noise.len() as u32;
        unit.original_size = raw.len() as u32;
        unit.crc32 = crc32fast::hash(&data);
        unit.payload = CompressedPayload::Contiguous(data);
        unit.compression = algo.to_u8();
        // The first LBAs come from one write, the rest from a later one.
        let (first, rest) = (2, unit.lba_count - 2);
        unit.seq_lba_ranges = vec![(5, Lba(100), first), (6, Lba(102), rest)];
        unit.block_hashes = Some((0..noise.len()).map(|i| [i as u8; 8]).collect());
        (unit, raw)
    }

    /// Cut `unit`, check that the pieces hold `raw` and describe their LBAs, and
    /// return how many LBAs each has.
    fn cut(unit: &CompressedUnit, raw: &[u8]) -> Vec<u32> {
        let metrics = EngineMetrics::default();
        let pieces = BufferFlusher::recut_into_blocks(unit, &[5, 6], None, &metrics).unwrap();
        let mut read = Vec::new();
        for piece in &pieces {
            assert_eq!(piece.start_lba.0, 100 + (read.len() / BLOCK) as u64);
            assert!(piece.payload_len() <= BLOCK, "a piece takes one block");
            assert_eq!(piece.crc32, crc32fast::hash(piece.payload_contiguous().unwrap()));
            let data_len = piece.original_size as usize;
            let mut data = vec![0; data_len];
            assert_eq!(data_len, piece.lba_count as usize * BLOCK);
            create_compressor(CompressionAlgo::from_u8(piece.compression).unwrap())
                .decompress(piece.payload_contiguous().unwrap(), &mut data, data_len)
                .unwrap();
            let first = read.len() / BLOCK;
            let hashes = piece.block_hashes.as_ref().unwrap();
            assert_eq!(hashes.len(), piece.lba_count as usize);
            assert_eq!(hashes[0], [first as u8; 8]);
            for (seq, from, count) in &piece.seq_lba_ranges {
                let lbas = from.0..from.0 + u64::from(*count);
                assert!(lbas.start >= piece.start_lba.0);
                assert!(lbas.end <= piece.start_lba.0 + u64::from(piece.lba_count));
                assert!(lbas.clone().all(|lba| (lba < 102) == (*seq == 5)), "{lbas:?} of {seq}");
            }
            let covered: u32 = piece.seq_lba_ranges.iter().map(|range| range.2).sum();
            assert_eq!(covered, piece.lba_count);
            read.extend(data);
        }
        assert!(read == raw, "the pieces do not hold the unit's data");
        let load = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        assert_eq!(load(&metrics.flush_writer_recut_units), 1);
        assert_eq!(load(&metrics.flush_writer_recut_blocks_after), pieces.len() as u64);
        let completion = pieces[0].dedup_completion.as_ref().unwrap();
        for _ in 1..pieces.len() {
            assert_eq!(completion.decrement(), None);
        }
        assert_eq!(completion.decrement(), Some(vec![5, 6]), "done once, after the last piece");
        pieces.iter().map(|piece| piece.lba_count).collect()
    }

    #[test]
    fn lbas_go_together_where_one_block_holds_them() {
        for algo in [CompressionAlgo::Lz4, CompressionAlgo::Zstd { level: 3 }] {
            // 75 %: no two of them fit in a block, all are stored raw.
            let (six, raw) = unit(&[3000; 6], algo);
            assert_eq!(cut(&six, &raw), [1; 6]);
            // 45 %: two and two.
            let (six, raw) = unit(&[1850; 6], algo);
            assert_eq!(cut(&six, &raw), [2, 2, 2]);
            // 30 % and an odd one out at the end.
            let (seven, raw) = unit(&[1200; 7], algo);
            assert_eq!(cut(&seven, &raw), [3, 3, 1]);
        }
    }

    #[test]
    fn data_that_changes_along_the_unit_is_cut_as_it_comes() {
        let noise = [100, 100, 100, 4096, 4096, 3000, 1000, 1000];
        let (unit, raw) = unit(&noise, CompressionAlgo::Lz4);
        let counts = cut(&unit, &raw);
        assert_eq!(counts.iter().sum::<u32>(), 8);
        assert!(counts.len() < 8, "{counts:?}");
    }

    #[test]
    fn a_unit_that_does_not_decompress_is_an_error() {
        let (mut unit, _) = unit(&[3000; 6], CompressionAlgo::Lz4);
        unit.payload = CompressedPayload::Contiguous(vec![0xFF; 5000]);
        let metrics = EngineMetrics::default();
        assert!(BufferFlusher::recut_into_blocks(&unit, &[5], None, &metrics).is_err());
    }
}
