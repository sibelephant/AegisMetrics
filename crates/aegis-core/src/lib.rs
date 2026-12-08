//! Core data model for AegisMetrics.
//!
//! Canonical types shared across the WAL, storage, ingestion, and query layers.

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// A metric name (UTF-8).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MetricName(pub String);

/// A sorted label pair (name, value). Labels within a series must be sorted
/// by name for canonical SeriesId hashing and dedup.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Label {
    pub name: String,
    pub value: String,
}

/// A single time-series sample.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Sample {
    /// Unix epoch in milliseconds.
    pub timestamp_ms: i64,
    pub value: f64,
}

/// Internal identifier for a time series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SeriesId(pub u64);

/// Metadata for a time series.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Series {
    pub id: SeriesId,
    pub metric_name: MetricName,
    pub labels: Vec<Label>,
}

/// A write unit: a series plus one sample.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WriteSample {
    pub series: Series,
    pub sample: Sample,
}

impl MetricName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Label {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

impl Sample {
    pub fn new(timestamp_ms: i64, value: f64) -> Self {
        Self {
            timestamp_ms,
            value,
        }
    }
}

impl SeriesId {
    pub fn new(id: u64) -> Self {
        Self(id)
    }
}

impl Series {
    pub fn new(id: SeriesId, metric_name: MetricName, mut labels: Vec<Label>) -> Self {
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        Self {
            id,
            metric_name,
            labels,
        }
    }
}

/// Errors raised by the core data model.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("duplicate label name: {0}")]
    DuplicateLabel(String),
    #[error("unsorted labels")]
    UnsortedLabels,
    #[error("invalid sample: NaN or infinite value")]
    InvalidSample,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn series_sorts_labels() {
        let series = Series::new(
            SeriesId(1),
            MetricName::new("http_requests_total"),
            vec![Label::new("job", "api"), Label::new("instance", "host1")],
        );
        assert_eq!(series.labels[0].name, "instance");
        assert_eq!(series.labels[1].name, "job");
    }

    #[test]
    fn sample_round_trip() {
        let s = Sample::new(1_700_000_000_000, 42.5);
        assert_eq!(s.timestamp_ms, 1_700_000_000_000);
        assert_eq!(s.value, 42.5);
    }
}
