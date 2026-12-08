//! Write-Ahead Log (WAL) for crash-safe ingestion.
//!
//! Records are appended sequentially to segment files. Each record is
//! CRC32-checksummed and fsynced before the write is acknowledged, so an
//! acknowledged write is durable across a single-node crash.
//!
//! Record layout (all integers little-endian):
//!   [4 bytes magic] [1 byte type] [4 bytes payload_len] [N bytes payload] [4 bytes crc32]

use aegis_core::{Sample, SeriesId};
use anyhow::{bail, ensure, Context, Result};
use bytes::{BufMut, BytesMut};
use crc32fast::Hasher;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use thiserror::Error;
use tokio::fs::{self, File};
use tokio::io::{AsyncWriteExt, BufWriter};

const WAL_MAGIC: u32 = 0xA1E0_C7E1;
const RECORD_TYPE_WRITE_SAMPLE: u8 = 0x01;
const DEFAULT_MAX_SEGMENT_BYTES: u64 = 64 * 1024 * 1024; // 64 MiB

/// Configuration for the WAL.
#[derive(Debug, Clone)]
pub struct WalConfig {
    pub dir: PathBuf,
    pub max_segment_bytes: u64,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("wal"),
            max_segment_bytes: DEFAULT_MAX_SEGMENT_BYTES,
        }
    }
}

/// A durable WAL record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalRecord {
    pub series_id: SeriesId,
    pub sample: Sample,
}

/// Errors from WAL operations.
#[derive(Debug, Error)]
pub enum WalError {
    #[error("WAL directory missing: {0:?}")]
    MissingDir(PathBuf),
    #[error("corrupt record at offset {0}: {1}")]
    CorruptRecord(u64, String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Serialization(String),
}

/// Appends records to the active WAL segment, fsyncing on every write.
pub struct WalWriter {
    config: WalConfig,
    segment: File,
    segment_path: PathBuf,
    segment_size: u64,
    writer: BufWriter<File>,
}

impl WalWriter {
    /// Open (or create) the WAL and return a writer ready to append.
    pub async fn open(config: WalConfig) -> Result<Self> {
        fs::create_dir_all(&config.dir).await?;
        let segment_path = Self::next_segment_path(&config.dir, 0)?;
        let file = File::create(&segment_path).await?;
        Ok(Self {
            segment_size: 0,
            segment_path,
            segment: file.try_clone().await?,
            writer: BufWriter::new(file),
            config,
        })
    }

    /// Append a write sample, fsync, and return the byte offset of the record.
    pub async fn append(&mut self, record: &WalRecord) -> Result<u64> {
        let offset = self.segment_size;
        let payload =
            bincode::serialize(record).map_err(|e| WalError::Serialization(e.to_string()))?;
        let payload_len = payload.len();

        let mut buf = BytesMut::new();
        buf.put_u32_le(WAL_MAGIC);
        buf.put_u8(RECORD_TYPE_WRITE_SAMPLE);
        buf.put_u32_le(payload_len as u32);
        buf.extend_from_slice(&payload);

        let mut hasher = Hasher::new();
        hasher.update(&[RECORD_TYPE_WRITE_SAMPLE]);
        hasher.update(&(payload_len as u32).to_le_bytes());
        hasher.update(&payload);
        let crc = hasher.finalize();
        buf.put_u32_le(crc);

        let record_len = buf.len();
        self.writer.write_all_buf(&mut buf).await?;
        self.writer.flush().await?;
        self.segment.sync_all().await?;
        self.segment_size += record_len as u64;

        if self.segment_size >= self.config.max_segment_bytes {
            self.rotate_segment().await?;
        }

        Ok(offset)
    }

    async fn rotate_segment(&mut self) -> Result<()> {
        let next_index = self
            .segment_path
            .file_stem()
            .and_then(|s| s.to_str())
            .and_then(|s| s.trim_start_matches("segment-").parse::<u64>().ok())
            .unwrap_or(0)
            + 1;
        let new_path = Self::segment_path_for(&self.config.dir, next_index)?;
        let file = File::create(&new_path).await?;
        self.segment_path = new_path;
        self.segment = file.try_clone().await?;
        self.writer = BufWriter::new(file);
        self.segment_size = 0;
        Ok(())
    }

    fn segment_path_for(dir: &Path, index: u64) -> Result<PathBuf> {
        Ok(dir.join(format!("segment-{:06}.wal", index)))
    }

    fn next_segment_path(dir: &Path, start: u64) -> Result<PathBuf> {
        Ok(dir.join(format!("segment-{:06}.wal", start)))
    }
}

/// Replay all WAL records in segment order, yielding `(offset, record)`.
pub async fn replay<F>(config: &WalConfig, mut callback: F) -> Result<()>
where
    F: FnMut(u64, WalRecord),
{
    if !config.dir.exists() {
        return Ok(());
    }

    let mut entries = fs::read_dir(&config.dir).await?;
    let mut segments: Vec<PathBuf> = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if path.extension().and_then(|s| s.to_str()) == Some("wal") {
            segments.push(path);
        }
    }
    segments.sort();

    let mut offset: u64 = 0;
    for segment in segments {
        let data = fs::read(&segment)
            .await
            .with_context(|| format!("reading WAL segment {:?}", segment))?;
        let mut pos: usize = 0;
        while pos < data.len() {
            let (record, consumed) = read_record(&data, pos)?;
            callback(offset, record);
            pos += consumed;
            offset += consumed as u64;
        }
    }
    Ok(())
}

/// Read a single WAL record from a buffer slice, returning the record and
/// the number of bytes consumed.
fn read_record(buf: &[u8], pos: usize) -> Result<(WalRecord, usize)> {
    if buf.len() < pos + 13 {
        bail!(WalError::CorruptRecord(
            pos as u64,
            "truncated header".into()
        ));
    }
    let magic = u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap());
    if magic != WAL_MAGIC {
        bail!(WalError::CorruptRecord(pos as u64, "bad magic".into()));
    }
    let rtype = buf[pos + 4];
    ensure!(
        rtype == RECORD_TYPE_WRITE_SAMPLE,
        WalError::CorruptRecord(pos as u64, format!("unknown record type {}", rtype))
    );
    let len = u32::from_le_bytes(buf[pos + 5..pos + 9].try_into().unwrap()) as usize;
    let payload_start = pos + 9;
    if buf.len() < payload_start + len + 4 {
        bail!(WalError::CorruptRecord(
            pos as u64,
            "truncated payload".into()
        ));
    }
    let payload = &buf[payload_start..payload_start + len];
    let crc = u32::from_le_bytes(
        buf[payload_start + len..payload_start + len + 4]
            .try_into()
            .unwrap(),
    );

    let mut hasher = Hasher::new();
    hasher.update(&[rtype]);
    hasher.update(&(len as u32).to_le_bytes());
    hasher.update(payload);
    ensure!(
        hasher.finalize() == crc,
        WalError::CorruptRecord(pos as u64, "crc mismatch".into())
    );

    let record: WalRecord =
        bincode::deserialize(payload).map_err(|e| WalError::Serialization(e.to_string()))?;

    Ok((record, 9 + len + 4))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use tokio::runtime::Runtime;

    fn test_record() -> WalRecord {
        WalRecord {
            series_id: SeriesId(42),
            sample: Sample::new(1_700_000_000_000, 42.5),
        }
    }

    #[test]
    fn append_and_replay() {
        let rt = Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        };

        let mut writer = rt.block_on(WalWriter::open(config.clone())).unwrap();
        let r1 = test_record();
        let r2 = WalRecord {
            series_id: SeriesId(7),
            sample: Sample::new(1_700_000_001_000, 99.0),
        };

        let o1 = rt.block_on(writer.append(&r1)).unwrap();
        let o2 = rt.block_on(writer.append(&r2)).unwrap();
        assert!(o2 > o1);

        let mut seen = HashSet::new();
        rt.block_on(replay(&config, |offset, record| {
            seen.insert((offset, record.series_id.0, record.sample.timestamp_ms));
        }))
        .unwrap();

        assert!(seen.contains(&(o1, 42, 1_700_000_000_000)));
        assert!(seen.contains(&(o2, 7, 1_700_000_001_000)));
        assert_eq!(seen.len(), 2);
    }

    #[test]
    fn segment_rotation() {
        let rt = Runtime::new().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let config = WalConfig {
            dir: dir.path().to_path_buf(),
            max_segment_bytes: 256, // force rotation quickly
        };

        let mut writer = rt.block_on(WalWriter::open(config.clone())).unwrap();
        for _ in 0..20 {
            let r = test_record();
            rt.block_on(writer.append(&r)).unwrap();
        }

        let mut entries = Vec::new();
        let mut read_dir = rt.block_on(fs::read_dir(&config.dir)).unwrap();
        loop {
            match rt.block_on(read_dir.next_entry()) {
                Ok(Some(e)) => entries.push(e),
                Ok(None) => break,
                Err(e) => panic!("read dir entry: {}", e),
            }
        }
        assert!(entries.len() > 1, "expected multiple segments");
    }
}
