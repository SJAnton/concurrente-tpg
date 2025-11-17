use std::error::Error;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tp2::services::hub::entities::Hub;
use tp2::services::hub::serve::handle_connection;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = tp2::services::hub::argparse::parse_args()?;
    println!("Starting hub {} on port {}", cli.name, cli.port);
    let listener = TcpListener::bind(format!("0.0.0.0:{}", cli.port)).await?;
    println!("Server running on port {}", cli.port);

    let hub = Arc::new(Mutex::new(Hub::new()));
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                println!("[OK] Connection received from {}", peer_addr);
                tokio::spawn(handle_connection(socket, peer_addr, hub.clone()));
            }
            Err(e) => {
                eprintln!("[ERROR] Connection failed: {}", e);
                continue;
            }
        };
    }
}
