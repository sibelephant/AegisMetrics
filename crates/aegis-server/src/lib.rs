use aegis_ingest::IngestService;
use aegis_query::QueryService;
use aegis_storage::Storage;
use axum::{routing::get, Router};
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::info;

pub fn build_app(storage: Arc<Storage>) -> Router {
    let ingest = IngestService::new(storage.clone()).router();
    let query = QueryService::new(storage).router();

    Router::new()
        .route("/health", get(health))
        .merge(ingest)
        .merge(query)
}

async fn health() -> &'static str {
    "ok"
}

pub async fn run(addr: SocketAddr, storage: Arc<Storage>) {
    let app = build_app(storage);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    info!("AegisMetrics listening on http://{}", addr);
    axum::serve(listener, app).await.unwrap();
}
