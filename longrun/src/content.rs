//! What a block has in it. It follows from the seed of the volume, the number of the block and
//! how many times it was written (its version), so nothing has to be kept but the version, and
//! data that is old, or of another block or volume, is not taken for the right one.

use std::cell::RefCell;

use serde::Deserialize;

use crate::util::{hash3, mix};

const MAGIC: u64 = 0x4e52_4c4f_4b4c_4231;
const POOL_MAGIC: u64 = 0x4e52_4c4f_5055_4431;
const POOL_SEED: u64 = 0x5555_aaaa_0f0f_3c3c;
/// Blocks that have the same content in many places, in runs of 16. 16 GiB of them: they come
/// again after some time, but while the engine still knows them.
const POOL_RUNS: u64 = 1 << 18;

/// How much of the data is of which kind, in percent.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Mix {
    /// Does not compress.
    pub random: u8,
    /// Compresses by a quarter, by half, and by three quarters.
    pub quarter: u8,
    pub half: u8,
    pub three_quarters: u8,
    pub text: u8,
    /// Is elsewhere too.
    pub repeated: u8,
    pub zero: u8,
}

impl Default for Mix {
    fn default() -> Self {
        Self { random: 25, quarter: 20, half: 20, three_quarters: 8, text: 10, repeated: 15, zero: 2 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    /// Bytes of each 512 that do not compress.
    Partly(usize),
    Text,
    Repeated,
    Zero,
}

#[derive(Clone, Debug)]
pub struct Source {
    pub seed: u64,
    pub mix: Mix,
}

/// Fast, and nothing that LZ4 finds anything in.
fn random_bytes(out: &mut [u8], key: u64) {
    let mut lanes = [0u64; 8];
    for (i, lane) in lanes.iter_mut().enumerate() {
        *lane = mix(key.wrapping_add(i as u64)) | 1;
    }
    let mut step = |chunk: &mut [u8]| {
        for x in &mut lanes {
            *x ^= *x << 13;
            *x ^= *x >> 7;
            *x ^= *x << 17;
        }
        for (word, x) in chunk.chunks_exact_mut(8).zip(&lanes) {
            word.copy_from_slice(&x.to_le_bytes());
        }
    };
    let mut chunks = out.chunks_exact_mut(64);
    for chunk in &mut chunks {
        step(chunk);
    }
    let rest = chunks.into_remainder();
    if !rest.is_empty() {
        let mut last = [0u8; 64];
        step(&mut last);
        let n = rest.len();
        rest.copy_from_slice(&last[..n]);
    }
}

fn text(out: &mut [u8], key: u64) {
    const LETTERS: &[u8; 32] = b"etaoinshrdlucmfwypvbgkqjxz etaoi";
    // 256 words of 7 letters and a space.
    thread_local!(static WORDS: Vec<[u8; 8]> = (0..256u64).map(|n| {
        let mut word = mix(n).to_le_bytes().map(|b| LETTERS[usize::from(b % 32)]);
        word[7] = b' ';
        word
    }).collect());
    random_bytes(out, key);
    WORDS.with(|words| {
        for piece in out.chunks_exact_mut(8) {
            piece.copy_from_slice(&words[usize::from(piece[0])]);
        }
    });
}

fn stamp(out: &mut [u8], words: [u64; 4]) {
    for (place, word) in out.chunks_exact_mut(8).zip(words) {
        place.copy_from_slice(&word.to_le_bytes());
    }
}

impl Source {
    fn kind(&self, lba: u64, version: u32) -> Kind {
        // The same for neighbours that are written together, as they are compressed together.
        let mut at = (hash3(self.seed, lba >> 5, u64::from(version)) % 100) as u8;
        let m = &self.mix;
        for (share, kind) in [
            (m.random, Kind::Partly(512)),
            (m.quarter, Kind::Partly(384)),
            (m.half, Kind::Partly(256)),
            (m.three_quarters, Kind::Partly(128)),
            (m.text, Kind::Text),
            (m.repeated, Kind::Repeated),
            (m.zero, Kind::Zero),
        ] {
            match at.checked_sub(share) {
                Some(rest) => at = rest,
                None => return kind,
            }
        }
        Kind::Partly(512)
    }

    /// Of a block of 512 or 4096 bytes. Version 0 is one that was never written.
    pub fn fill(&self, out: &mut [u8], lba: u64, version: u32) {
        if version == 0 {
            return out.fill(0);
        }
        let key = hash3(self.seed, lba, u64::from(version));
        let own = [MAGIC, self.seed, lba, u64::from(version)];
        match self.kind(lba, version) {
            Kind::Zero => out.fill(0),
            Kind::Repeated => {
                let run = hash3(!self.seed, lba >> 4, u64::from(version)) % POOL_RUNS;
                let n = run << 4 | lba & 15;
                random_bytes(out, hash3(POOL_SEED, n, out.len() as u64));
                stamp(out, [POOL_MAGIC, n, 0, 0]);
            }
            Kind::Text => {
                text(out, key);
                stamp(out, own);
            }
            Kind::Partly(512) => {
                random_bytes(out, key);
                stamp(out, own);
            }
            Kind::Partly(n) => {
                for (i, sector) in out.chunks_exact_mut(512).enumerate() {
                    random_bytes(&mut sector[..n], key.wrapping_add(i as u64 * 97));
                    sector[n..].fill(key as u8);
                }
                stamp(out, own);
            }
        }
    }

    pub fn is(&self, block: &[u8], lba: u64, version: u32) -> bool {
        thread_local!(static WANT: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) });
        WANT.with_borrow_mut(|want| {
            want.resize(block.len(), 0);
            self.fill(want, lba, version);
            want == block
        })
    }

    /// For a person: what this is, when it is not what it should be.
    pub fn explain(&self, block: &[u8], lba: u64) -> String {
        if block.iter().all(|b| *b == 0) {
            return "全是零".into();
        }
        let word = |i: usize| u64::from_le_bytes(block[i * 8..][..8].try_into().unwrap());
        match word(0) {
            MAGIC => {
                let (seed, at, version) = (word(1), word(2), word(3));
                let whole = Source { seed, mix: self.mix }.is(block, at, version as u32);
                let whole = if whole { "完整" } else { "头部之后不对" };
                let place = match (seed == self.seed, at == lba) {
                    (true, true) => "这个块自己的".to_string(),
                    (true, false) => format!("同一个卷的块 {at} 的"),
                    (false, _) => format!("另一个卷(种子 {seed:x})的块 {at} 的"),
                };
                format!("{place}第 {version} 版,{whole}")
            }
            POOL_MAGIC => format!("重复数据的第 {} 块", word(1)),
            other => format!("不是测试写的数据(开头 {other:016x})"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(source: &Source, lba: u64, version: u32, len: usize) -> Vec<u8> {
        let mut out = vec![0xEE; len];
        source.fill(&mut out, lba, version);
        out
    }

    #[test]
    fn content_is_stable_and_one_of_a_kind() {
        let source = Source { seed: 7, mix: Mix::default() };
        for len in [512, 4096] {
            let mut seen = std::collections::HashMap::new();
            let mut alike = 0;
            for lba in 0..2000 {
                for version in 1..4 {
                    let data = block(&source, lba, version, len);
                    assert!(source.is(&data, lba, version));
                    assert_eq!(data, block(&source, lba, version, len));
                    if let Some(at) = seen.insert(data.clone(), (lba, version)) {
                        let word = u64::from_le_bytes(data[..8].try_into().unwrap());
                        assert!(word == POOL_MAGIC || word == 0, "{at:?} {lba} {version}");
                        alike += 1;
                    }
                    let mut other = data.clone();
                    other[len - 1] ^= 1;
                    assert!(!source.is(&other, lba, version));
                }
            }
            assert!(alike > 0 && alike < 1000, "{alike}");
        }
        assert!(block(&source, 3, 0, 4096).iter().all(|b| *b == 0));
    }

    #[test]
    fn says_what_a_wrong_block_is() {
        let mix = Mix { random: 100, quarter: 0, half: 0, three_quarters: 0, text: 0, repeated: 0, zero: 0 };
        let (one, two) = (Source { seed: 1, mix }, Source { seed: 2, mix });
        assert!(one.explain(&block(&one, 5, 9, 4096), 5).starts_with("这个块自己的第 9 版,完整"));
        assert!(one.explain(&block(&one, 6, 9, 4096), 5).contains("块 6 的第 9 版"));
        assert!(one.explain(&block(&two, 5, 9, 4096), 5).contains("另一个卷"));
        let mut torn = block(&one, 5, 9, 4096);
        torn[3000] ^= 4;
        assert!(one.explain(&torn, 5).contains("头部之后不对"));
        assert_eq!(one.explain(&[0; 4096], 5), "全是零");
    }
}
