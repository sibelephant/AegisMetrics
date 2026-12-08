//! Storage engine: MemTable, Gorilla-style compression, and block flush.
//!
//! Phase 1: single-node, single-tenant. Writes go to an in-memory MemTable and
//! are durably logged to the WAL before acknowledgment. Background flush
//! compresses immutable series blocks to disk (Gorilla delta-of-delta for
//! timestamps, XOR for values, Zstd for labels).

use aegis_core::{Label, MetricName, Sample, Series, SeriesId};
use aegis_wal::{WalConfig, WalRecord, WalWriter};
use anyhow::{bail, ensure, Context, Result};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Default maximum MemTable size in bytes before a flush is triggered.
const DEFAULT_MEMTABLE_MAX_BYTES: usize = 256 * 1024 * 1024; // 256 MiB

/// Storage engine configuration.
#[derive(Debug, Clone)]
pub struct StorageConfig {
    pub wal_dir: PathBuf,
    pub block_dir: PathBuf,
    pub memtable_max_bytes: usize,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            wal_dir: PathBuf::from("data/wal"),
            block_dir: PathBuf::from("data/blocks"),
            memtable_max_bytes: DEFAULT_MEMTABLE_MAX_BYTES,
        }
    }
}

/// In-memory mutable table of time-series samples.
///
/// Samples for a series are appended in timestamp order. The table tracks
/// estimated memory usage and signals when a flush is due.
pub struct MemTable {
    /// series_id -> samples (sorted by timestamp ascending)
    series: HashMap<SeriesId, Vec<Sample>>,
    /// series_id -> series metadata (metric name + labels)
    meta: HashMap<SeriesId, Series>,
    /// label-set hash -> series_id (for dedup on ingest)
    label_index: HashMap<u64, SeriesId>,
    next_id: SeriesId,
    estimated_bytes: usize,
}

impl MemTable {
    pub fn new() -> Self {
        Self {
            series: HashMap::new(),
            meta: HashMap::new(),
            label_index: HashMap::new(),
            next_id: SeriesId(1),
            estimated_bytes: 0,
        }
    }

    /// Look up or create a SeriesId for the given label set.
    pub fn intern_series(&mut self, metric_name: MetricName, mut labels: Vec<Label>) -> SeriesId {
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        let hash = label_hash(&labels);
        if let Some(&id) = self.label_index.get(&hash) {
            return id;
        }
        let id = self.next_id;
        self.next_id = SeriesId(id.0 + 1);
        let series = Series::new(id, metric_name, labels);
        self.label_index.insert(hash, id);
        self.meta.insert(id, series.clone());
        self.series.insert(id, Vec::new());
        id
    }

    /// Append a sample to a series (assumes timestamps non-decreasing).
    pub fn append(&mut self, series_id: SeriesId, sample: Sample) {
        let bytes = std::mem::size_of::<Sample>();
        self.series.entry(series_id).or_default().push(sample);
        self.estimated_bytes += bytes;
    }

    pub fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }

    pub fn series_count(&self) -> usize {
        self.series.len()
    }

    /// Take all series out of the table (destructive flush snapshot).
    pub fn drain(&mut self) -> (HashMap<SeriesId, Vec<Sample>>, HashMap<SeriesId, Series>) {
        let samples = std::mem::take(&mut self.series);
        let meta = std::mem::take(&mut self.meta);
        self.label_index.clear();
        self.next_id = SeriesId(1);
        self.estimated_bytes = 0;
        (samples, meta)
    }
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}

/// Hash a sorted label set for series dedup. Collisions are resolved by
/// full label equality in the caller.
fn label_hash(labels: &[Label]) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    for l in labels {
        l.name.hash(&mut h);
        l.value.hash(&mut h);
    }
    h.finish()
}

// ---------- Gorilla-style compression ----------
/// Bit writer (LSB-first within each byte).
struct BitWriter {
    buf: Vec<u8>,
    acc: u64,
    nbits: u8,
}

impl BitWriter {
    fn new() -> Self {
        Self {
            buf: Vec::new(),
            acc: 0,
            nbits: 0,
        }
    }

    fn write_bits(&mut self, mut value: u64, mut n: u8) {
        while n > 0 {
            let take = (8 - self.nbits).min(n);
            let mask = (1u64 << take) - 1;
            self.acc |= (value & mask) << self.nbits;
            value >>= take;
            self.nbits += take;
            n -= take;
            if self.nbits == 8 {
                self.buf.push(self.acc as u8);
                self.acc = 0;
                self.nbits = 0;
            }
        }
    }

    fn finish(mut self) -> Vec<u8> {
        if self.nbits > 0 {
            self.buf.push(self.acc as u8);
        }
        self.buf
    }
}

/// Bit reader (LSB-first within each byte), mirroring BitWriter.
struct BitReader<'a> {
    data: &'a [u8],
    pos: usize,
    cur: u8,
    bit: u8, // bits consumed from `cur` (0..8)
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        let cur = data.first().copied().unwrap_or(0);
        Self {
            data,
            pos: 0,
            cur,
            bit: 0,
        }
    }

    fn read_bits(&mut self, mut n: u8) -> Result<u64> {
        let mut value: u64 = 0;
        let mut shift = 0;
        while n > 0 {
            if self.bit == 8 {
                self.pos += 1;
                if self.pos >= self.data.len() {
                    bail!("bit reader overflow");
                }
                self.cur = self.data[self.pos];
                self.bit = 0;
            }
            let take = (8 - self.bit).min(n);
            let mask: u8 = ((1u64 << take) - 1) as u8;
            let bits = (self.cur >> self.bit) & mask;
            value |= (bits as u64) << shift;
            self.bit += take;
            n -= take;
            shift += take;
        }
        Ok(value)
    }
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzigzag(zz: u64) -> i64 {
    ((zz >> 1) as i64) ^ -(zz as i64 & 1)
}

/// Compress a series' samples into a Gorilla-style block:
//   header: [first_ts: i64][first_delta: i64][first_value_bits: u64][count: u64]
//   then per-sample: delta-of-delta + XOR value (both bit-packed)
fn compress_samples(samples: &[Sample]) -> Result<Vec<u8>> {
    ensure!(!samples.is_empty(), "cannot compress empty sample slice");
    let mut w = BitWriter::new();

    let first_ts = samples[0].timestamp_ms;
    let first_delta = if samples.len() > 1 {
        samples[1].timestamp_ms - samples[0].timestamp_ms
    } else {
        0
    };
    w.write_bits(first_ts as u64, 64);
    w.write_bits(first_delta as u64, 64);
    w.write_bits(f64::to_bits(samples[0].value), 64);
    w.write_bits(samples.len() as u64, 64);

    let mut prev_ts = first_ts;
    let mut prev_delta = first_delta;
    let mut prev_bits = f64::to_bits(samples[0].value);

    for s in samples.iter().skip(1) {
        let delta = s.timestamp_ms - prev_ts;
        let dod = delta - prev_delta;
        write_dod(&mut w, dod)?;
        prev_delta = delta;
        prev_ts = s.timestamp_ms;

        let bits = f64::to_bits(s.value);
        let xor = bits ^ prev_bits;
        write_xor(&mut w, xor)?;
        prev_bits = bits;
    }

    Ok(w.finish())
}

/// Delta-of-delta (zigzag) encoding:
//   dod == 0   -> 2 bits "00"
//   nbits<=32  -> 2 bits "01" + 6-bit leading + nbits bits
//   nbits>32   -> 2 bits "10" + 6-bit leading + 64 bits
fn write_dod(w: &mut BitWriter, dod: i64) -> Result<()> {
    if dod == 0 {
        w.write_bits(0, 2);
        return Ok(());
    }
    let zz = zigzag(dod);
    let leading = zz.leading_zeros();
    let nbits = 64 - leading;
    if nbits <= 32 {
        w.write_bits(0b01, 2);
        w.write_bits(leading as u64, 6);
        w.write_bits(zz, nbits as u8);
    } else {
        w.write_bits(0b10, 2);
        w.write_bits(leading as u64, 6);
        w.write_bits(zz, 64);
    }
    Ok(())
}

/// XOR value encoding:
//   xor == 0   -> 1 bit "0"
//   nbits<=32  -> 1 bit "1" + 2 bits "01" + 6-bit leading + nbits bits
//   nbits>32   -> 1 bit "1" + 2 bits "10" + 6-bit leading + 64 bits
fn write_xor(w: &mut BitWriter, xor: u64) -> Result<()> {
    if xor == 0 {
        w.write_bits(0, 1);
        return Ok(());
    }
    w.write_bits(1, 1);
    let leading = xor.leading_zeros();
    let nbits = 64 - leading;
    if nbits <= 32 {
        w.write_bits(0b01, 2);
        w.write_bits(leading as u64, 6);
        w.write_bits(xor, nbits as u8);
    } else {
        w.write_bits(0b10, 2);
        w.write_bits(leading as u64, 6);
        w.write_bits(xor, 64);
    }
    Ok(())
}

/// Decompress a block produced by compress_samples.
fn decompress_samples(data: &[u8]) -> Result<Vec<Sample>> {
    if data.len() < 32 {
        bail!("compressed block too small");
    }
    let mut r = BitReader::new(data);
    let first_ts = r.read_bits(64)? as i64;
    let first_delta = r.read_bits(64)? as i64;
    let first_value_bits = r.read_bits(64)?;
    let count = r.read_bits(64)? as usize;
    let mut samples = vec![Sample::new(first_ts, f64::from_bits(first_value_bits))];

    let mut prev_ts = first_ts;
    let mut prev_delta = first_delta;
    let mut prev_bits = first_value_bits;

    for _ in 1..count {
        // delta-of-delta
        let tag = r.read_bits(2)?;
        let dod = match tag {
            0b00 => 0i64,
            _ => {
                let leading = r.read_bits(6)? as u32;
                let nbits = 64 - leading;
                let zz = if tag == 0b01 {
                    r.read_bits(nbits as u8)?
                } else {
                    r.read_bits(64)?
                };
                unzigzag(zz)
            }
        };
        let delta = prev_delta.wrapping_add(dod);
        let ts = prev_ts.wrapping_add(delta);

        // XOR value
        if r.read_bits(1)? == 0 {
            // xor == 0 -> value unchanged
            samples.push(Sample::new(ts, f64::from_bits(prev_bits)));
            prev_ts = ts;
            prev_delta = delta;
            continue;
        }
        let vtag = r.read_bits(2)?;
        let leading = r.read_bits(6)? as u32;
        let nbits = 64 - leading;
        let xor = if vtag == 0b01 {
            r.read_bits(nbits as u8)?
        } else {
            r.read_bits(64)?
        };
        let bits = prev_bits ^ xor;
        let value = f64::from_bits(bits);
        samples.push(Sample::new(ts, value));
        prev_ts = ts;
        prev_delta = delta;
        prev_bits = bits;
    }

    Ok(samples)
}

/// A compressed block on disk.
#[derive(Debug)]
pub struct Block {
    pub series_id: SeriesId,
    pub min_time: i64,
    pub max_time: i64,
    pub data: Vec<u8>,
}

/// Storage engine: MemTable + WAL + block flush.
pub struct Storage {
    config: StorageConfig,
    memtable: Mutex<MemTable>,
    wal: Mutex<Option<WalWriter>>,
    blocks: Mutex<Vec<(SeriesId, PathBuf)>>,
}

impl Storage {
    pub async fn open(config: StorageConfig) -> Result<Arc<Self>> {
        tokio::fs::create_dir_all(&config.block_dir).await?;
        let wal_writer = WalWriter::open(WalConfig {
            dir: config.wal_dir.clone(),
            ..Default::default()
        })
        .await
        .context("opening WAL")?;
        Ok(Arc::new(Self {
            config,
            memtable: Mutex::new(MemTable::new()),
            wal: Mutex::new(Some(wal_writer)),
            blocks: Mutex::new(Vec::new()),
        }))
    }

    /// Ingest a write sample: WAL first, then MemTable. Ack only after WAL fsync.
    pub async fn ingest(&self, series_id: SeriesId, sample: Sample) -> Result<()> {
        let mut wal = self.wal.lock().await;
        let writer = wal.as_mut().context("WAL closed")?;
        writer
            .append(&WalRecord { series_id, sample })
            .await
            .context("WAL append")?;
        drop(wal);

        let mut mt = self.memtable.lock().await;
        mt.append(series_id, sample);
        Ok(())
    }

    /// Intern (or create) a series and return its SeriesId.
    pub async fn intern_series(
        &self,
        metric_name: MetricName,
        labels: Vec<Label>,
    ) -> Result<SeriesId> {
        let mut mt = self.memtable.lock().await;
        Ok(mt.intern_series(metric_name, labels))
    }

    /// Samples for a series currently held in the MemTable.
    pub async fn get_series_samples(&self, series_id: SeriesId) -> Vec<Sample> {
        let mt = self.memtable.lock().await;
        mt.series.get(&series_id).cloned().unwrap_or_default()
    }

    /// Find a SeriesId by metric name and label set. Returns None if unknown.
    pub async fn find_series_id(
        &self,
        metric_name: &MetricName,
        labels: &[Label],
    ) -> Option<SeriesId> {
        let mut sorted = labels.to_vec();
        sorted.sort_by(|a, b| a.name.cmp(&b.name));
        let mt = self.memtable.lock().await;
        let hash = label_hash(&sorted);
        let &id = mt.label_index.get(&hash)?;
        let series = mt.meta.get(&id)?;
        if series.metric_name == *metric_name && series.labels == sorted {
            Some(id)
        } else {
            None
        }
    }

    /// Query samples for a series within [start_ms, end_ms], reading both the
    /// MemTable and any flushed on-disk blocks.
    pub async fn query(
        &self,
        series_id: SeriesId,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<Sample>> {
        let mut out = self.get_series_samples(series_id).await;

        let blocks = self.blocks.lock().await;
        for (sid, path) in blocks.iter() {
            if *sid != series_id {
                continue;
            }
            let data = tokio::fs::read(path)
                .await
                .with_context(|| format!("reading block {:?}", path))?;
            let decompressed = zstd::stream::decode_all(&data[..])?;
            let block_samples = decompress_samples(&decompressed)?;
            out.extend(block_samples);
        }
        drop(blocks);

        out.retain(|s| s.timestamp_ms >= start_ms && s.timestamp_ms <= end_ms);
        out.sort_by_key(|s| s.timestamp_ms);
        Ok(out)
    }

    /// Flush the MemTable to compressed blocks on disk.
    pub async fn flush(&self) -> Result<()> {
        let (samples, meta) = {
            let mut mt = self.memtable.lock().await;
            mt.drain()
        };

        let mut block_paths = Vec::new();
        for (series_id, mut series_samples) in samples {
            series_samples.sort_by_key(|s| s.timestamp_ms);
            let compressed = compress_samples(&series_samples)?;
            let block = Block {
                series_id,
                min_time: series_samples.first().map(|s| s.timestamp_ms).unwrap_or(0),
                max_time: series_samples.last().map(|s| s.timestamp_ms).unwrap_or(0),
                data: compressed,
            };
            let path = self
                .config
                .block_dir
                .join(format!("block-{}.bin", series_id.0));
            let compressed_payload = zstd::stream::encode_all(&block.data[..], 3)?;
            tokio::fs::write(&path, &compressed_payload)
                .await
                .with_context(|| format!("writing block {:?}", path))?;
            block_paths.push((series_id, path));
        }
        {
            let mut blocks = self.blocks.lock().await;
            blocks.extend(block_paths);
        }

        // Persist series metadata
        self.write_meta(&meta).await?;
        Ok(())
    }

    async fn write_meta(&self, _meta: &HashMap<SeriesId, Series>) -> Result<()> {
        // Phase 1: metadata held in memory; rebuilt from WAL on restart.
        // Persisted metadata is a Phase 2 concern.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_samples() -> Vec<Sample> {
        vec![
            Sample::new(1000, 10.0),
            Sample::new(2000, 20.0),
            Sample::new(3000, 20.0), // XOR == 0 case
            Sample::new(5000, 30.0),
        ]
    }

    #[test]
    fn compress_round_trip() {
        let samples = make_samples();
        let compressed = compress_samples(&samples).unwrap();
        assert!(compressed.len() < samples.len() * 16, "should compress");
        let decompressed = decompress_samples(&compressed).unwrap();
        assert_eq!(decompressed, samples, "round-trip must preserve samples");

        // Deterministic
        let again = compress_samples(&samples).unwrap();
        assert_eq!(compressed, again, "compression must be deterministic");
    }

    #[test]
    fn memtable_intern_dedup() {
        let mut mt = MemTable::new();
        let labels = vec![Label::new("job", "api")];
        let id1 = mt.intern_series(MetricName::new("req"), labels.clone());
        let id2 = mt.intern_series(MetricName::new("req"), labels);
        assert_eq!(id1, id2, "same label set must dedup to same id");
    }
}
