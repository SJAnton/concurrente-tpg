use std::error::Error;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tp2::services::common::logger::Logger;
use tp2::services::hub::concensus::HubConsensus;
use tp2::services::hub::entity::Hub;
use tp2::services::hub::persistence::{build_hub_from_wal, build_wal};
use tp2::services::hub::serve::handle_connection;

/// Entry point for the hub service
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = tp2::services::hub::argparse::parse_args()?;
    let listen_address = format!("0.0.0.0:{}", cli.port);
    let serve_address = format!("127.0.0.1:{}", cli.port);
    Logger::info(format!("Starting hub {} on port {}", cli.name, cli.port).as_str());
    let wal = build_wal(&cli);
    let hub = Hub::new(cli.id, serve_address, cli.hubs.clone());
    let data = Arc::new(Mutex::new(build_hub_from_wal(&wal).await?));
    let consensus = Arc::new(Mutex::new(HubConsensus::new(cli.hubs)));
    let shared_wal = Arc::new(Mutex::new(wal));
    let hub = Arc::new(Mutex::new(hub));

    {
        hub.lock().await.get_leader().await;
    }

    {
        let hub_clone = hub.clone();
        tokio::spawn(async move {
            loop {
                {
                    if let Err(e) = hub_clone.lock().await.ping_leader().await {
                        Logger::warn(format!("Could not ping leader: {}", e).as_str());
                    }
                }
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }

    let listener = TcpListener::bind(listen_address.clone()).await?;
    Logger::info(format!("Server running on port {}", cli.port).as_str());
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                Logger::info(format!("Connection received from {}", peer_addr).as_str());
                tokio::spawn(handle_connection(
                    socket,
                    peer_addr,
                    hub.clone(),
                    data.clone(),
                    consensus.clone(),
                    shared_wal.clone(),
                ));
            }
            Err(e) => {
                Logger::error(format!("Connection failed: {}", e).as_str());
                continue;
            }
        };
    }
}
