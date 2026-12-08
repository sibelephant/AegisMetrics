use aegis_core::{Label, MetricName, Sample, SeriesId};
use aegis_storage::Storage;
use std::sync::Arc;
use tempfile::TempDir;

async fn open_storage() -> (TempDir, aegis_storage::StorageConfig, Arc<Storage>) {
    let dir = TempDir::new().unwrap();
    let config = aegis_storage::StorageConfig {
        wal_dir: dir.path().join("wal"),
        block_dir: dir.path().join("blocks"),
        ..Default::default()
    };
    let storage = Storage::open(config.clone()).await.unwrap();
    (dir, config, storage)
}

fn series_labels() -> Vec<Label> {
    vec![Label::new("job", "api"), Label::new("env", "prod")]
}

#[tokio::test]
async fn ingest_then_query_from_memtable() {
    let (_dir, _config, storage) = open_storage().await;
    let metric = MetricName::new("http_requests_total");
    let labels = series_labels();
    let id = storage
        .intern_series(metric.clone(), labels.clone())
        .await
        .unwrap();

    for (ts, v) in [(1000, 10.0), (2000, 20.0), (3000, 30.0)] {
        storage.ingest(id, Sample::new(ts, v)).await.unwrap();
    }

    let samples = storage.query(id, 0, 10_000).await.unwrap();
    assert_eq!(
        samples,
        vec![
            Sample::new(1000, 10.0),
            Sample::new(2000, 20.0),
            Sample::new(3000, 30.0),
        ]
    );

    // find_series_id resolves the same series
    let found = storage.find_series_id(&metric, &labels).await.unwrap();
    assert_eq!(found, id);
}

#[tokio::test]
async fn flush_then_query_from_blocks() {
    let (_dir, _config, storage) = open_storage().await;
    let metric = MetricName::new("http_requests_total");
    let labels = series_labels();
    let id = storage
        .intern_series(metric.clone(), labels.clone())
        .await
        .unwrap();

    for (ts, v) in [(1000, 10.0), (2000, 20.0), (3000, 30.0), (4000, 40.0)] {
        storage.ingest(id, Sample::new(ts, v)).await.unwrap();
    }
    storage.flush().await.unwrap();

    // memtable drained, but blocks persist
    let samples = storage.query(id, 1500, 3500).await.unwrap();
    assert_eq!(
        samples,
        vec![Sample::new(2000, 20.0), Sample::new(3000, 30.0),]
    );
}

#[tokio::test]
async fn series_id_is_deterministic() {
    let (_dir, _config, storage) = open_storage().await;
    let metric = MetricName::new("m");
    let labels = series_labels();
    let id1: SeriesId = storage
        .intern_series(metric.clone(), labels.clone())
        .await
        .unwrap();
    let id2: SeriesId = storage.intern_series(metric, labels).await.unwrap();
    assert_eq!(id1, id2);
}
