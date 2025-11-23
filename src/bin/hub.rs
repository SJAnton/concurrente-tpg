use std::error::Error;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tp2::services::common::logger::Logger;
use tp2::services::hub::entities::Hub;
use tp2::services::hub::serve::handle_connection;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = tp2::services::hub::argparse::parse_args()?;
    let ip = format!("0.0.0.0:{}", cli.port);
    Logger::info(format!("Starting hub {} on port {}", cli.name, cli.port).as_str());
    let hub = Arc::new(Mutex::new(Hub::new(cli.id, ip.clone(), cli.hubs.clone())));

    {
        hub.lock().await.get_leader().await;
    }

    {
        let hub_clone = hub.clone();
        tokio::spawn(async move {
            loop {
                {
                    hub_clone.lock().await.ping_leader().await;
                }
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }

    let listener = TcpListener::bind(ip.clone()).await?;
    Logger::info(format!("Server running on port {}", cli.port).as_str());
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                Logger::info(format!("Connection received from {}", peer_addr).as_str());
                tokio::spawn(handle_connection(socket, peer_addr, hub.clone()));
            }
            Err(e) => {
                Logger::error(format!("Connection failed: {}", e).as_str());
                continue;
            }
        };
    }
}
