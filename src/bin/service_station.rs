use tokio::net::TcpListener;

use std::{error::Error, sync::Arc};
use tokio::sync::Mutex as AsyncMutex;
use tp2::services::{
    common::{logger::Logger, tcpstream_pool::TcpStreamPool, wal::Wal},
    service_station::{argparse::parse_args, serve::serve_client, wal::start_wal_loader},
};

pub const WAL_PATH: &str = "service_station_wal.jsonl";

/// Entry point for the service station service
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = parse_args()?;
    let hubs_list: Vec<String> = cli.hubs.split(',').map(|s| s.to_string()).collect();
    Logger::info(format!("Starting service station \"{}\"...", cli.name).as_str());

    let pool = TcpStreamPool::new(hubs_list.clone());
    let wal = Wal::new(format!("{}-{}", cli.name.to_lowercase(), WAL_PATH));
    let queue = start_wal_loader(&wal, pool).await?;
    let w = Arc::new(AsyncMutex::new(wal));

    let addr = format!("0.0.0.0:{}", cli.port);
    let listener = TcpListener::bind(&addr).await?;
    Logger::info(format!("Server running on port {}", cli.port).as_str());
    loop {
        let (client_socket, _) = listener.accept().await?;
        let q = queue.clone();
        let w_clone = w.clone();
        let hubs = hubs_list.clone();
        tokio::spawn(async move {
            let mut client_pool = TcpStreamPool::new(hubs);
            serve_client(w_clone, client_socket, q, &mut client_pool).await;
        });
    }
}
