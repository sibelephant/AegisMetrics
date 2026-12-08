//! Ingestion layer: Prometheus Remote Write and OTLP/HTTP.
//!
//! Phase 1: single-tenant. Writes are validated and handed to the storage
//! engine (WAL + MemTable). Multi-tenant routing via `X-Scope-OrgID` is a
//! Phase 4 concern.

use aegis_core::{Label, MetricName, Sample};
use aegis_storage::Storage;
use axum::{body::Bytes, extract::State, http::StatusCode, response::Json, routing::post, Router};
use prost::Message;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

// ---------- Prometheus Remote Write protobuf messages ----------

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoWriteRequest {
    #[prost(message, repeated, tag = "1")]
    pub timeseries: Vec<ProtoTimeSeries>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoTimeSeries {
    #[prost(message, repeated, tag = "1")]
    pub labels: Vec<ProtoLabel>,
    #[prost(message, repeated, tag = "2")]
    pub samples: Vec<ProtoSample>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoLabel {
    #[prost(string, tag = "1")]
    pub name: String,
    #[prost(string, tag = "2")]
    pub value: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoSample {
    #[prost(uint64, tag = "1")]
    pub timestamp: u64,
    #[prost(double, tag = "2")]
    pub value: f64,
}

// ---------- OTLP/HTTP JSON payload ----------

#[derive(Debug, Deserialize, Serialize)]
pub struct OtlpWriteSample {
    pub metric_name: String,
    pub labels: Vec<Label>,
    #[serde(rename = "timestampMs")]
    pub timestamp_ms: i64,
    pub value: f64,
}

// ---------- Service ----------

#[derive(Clone)]
pub struct IngestService {
    storage: Arc<Storage>,
}

impl IngestService {
    pub fn new(storage: Arc<Storage>) -> Self {
        Self { storage }
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/api/v1/write/prometheus", post(Self::prometheus_write))
            .route("/api/v1/write/otlp", post(Self::otlp_write))
            .with_state(self)
    }

    async fn prometheus_write(
        state: State<Self>,
        body: Bytes,
    ) -> Result<Json<serde_json::Value>, StatusCode> {
        let storage = &state.storage;
        let decompressed = snap_decompress(&body);

        let req = ProtoWriteRequest::decode(decompressed.as_slice())
            .map_err(|_| StatusCode::BAD_REQUEST)?;

        for ts in req.timeseries {
            let labels: Vec<Label> = ts
                .labels
                .into_iter()
                .map(|l| Label::new(l.name, l.value))
                .collect();
            let series_id = storage
                .intern_series(MetricName::new("prometheus"), labels.clone())
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            for s in ts.samples {
                let sample = Sample::new(s.timestamp as i64, s.value);
                storage
                    .ingest(series_id, sample)
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            }
        }

        Ok(Json(serde_json::json!({"status": "success"})))
    }

    async fn otlp_write(
        State(state): State<Self>,
        Json(payload): Json<OtlpWriteSample>,
    ) -> Result<Json<serde_json::Value>, StatusCode> {
        let series_id = state
            .storage
            .intern_series(MetricName::new(payload.metric_name), payload.labels)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let sample = Sample::new(payload.timestamp_ms, payload.value);
        state
            .storage
            .ingest(series_id, sample)
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        Ok(Json(serde_json::json!({"status": "success"})))
    }
}

/// Decompress a snappy payload. Prometheus Remote Write uses raw snappy
/// blocks; fall back to the raw body if it isn't snappy (e.g. uncompressed).
fn snap_decompress(body: &[u8]) -> Vec<u8> {
    if let Ok(decoded) = snap::raw::Decoder::new().decompress_vec(body) {
        return decoded;
    }
    body.to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn otlp_write_ingests_sample() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::open(aegis_storage::StorageConfig {
            wal_dir: dir.path().join("wal"),
            block_dir: dir.path().join("blocks"),
            ..Default::default()
        })
        .await
        .unwrap();

        let label = Label::new("job", "api");
        let _ = IngestService::otlp_write(
            State(IngestService {
                storage: storage.clone(),
            }),
            Json(OtlpWriteSample {
                metric_name: "http_requests_total".into(),
                labels: vec![label],
                timestamp_ms: 1_700_000_000_000,
                value: 42.5,
            }),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn prometheus_write_ingests_samples() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Storage::open(aegis_storage::StorageConfig {
            wal_dir: dir.path().join("wal"),
            block_dir: dir.path().join("blocks"),
            ..Default::default()
        })
        .await
        .unwrap();

        let req = ProtoWriteRequest {
            timeseries: vec![ProtoTimeSeries {
                labels: vec![ProtoLabel {
                    name: "job".into(),
                    value: "api".into(),
                }],
                samples: vec![
                    ProtoSample {
                        timestamp: 1_700_000_000_000,
                        value: 1.0,
                    },
                    ProtoSample {
                        timestamp: 1_700_000_001_000,
                        value: 2.0,
                    },
                ],
            }],
        };
        let mut buf = Vec::new();
        req.encode(&mut buf).unwrap();

        let mut enc = snap::raw::Encoder::new();
        let compressed = enc.compress_vec(&buf).unwrap();

        let res = IngestService::prometheus_write(
            State(IngestService {
                storage: storage.clone(),
            }),
            Bytes::from(compressed),
        )
        .await;
        assert!(res.is_ok());
    }
}
