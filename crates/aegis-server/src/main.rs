use aegis_server::run;
use aegis_storage::Storage;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[tokio::main]
async fn main() {
    tracing_subscriber::registry()
        .with(tracing_subscriber::fmt::layer())
        .init();

    let addr: SocketAddr = std::env::var("AEGIS_LISTEN_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8080".to_string())
        .parse()
        .expect("valid AEGIS_LISTEN_ADDR");
    let storage: Arc<Storage> = Storage::open(aegis_storage::StorageConfig {
        wal_dir: "data/wal".into(),
        block_dir: "data/blocks".into(),
        ..Default::default()
    })
    .await
    .expect("opening storage");
    run(addr, storage).await;
}
