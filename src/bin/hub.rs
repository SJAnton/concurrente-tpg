use std::collections::HashMap;
use std::error::Error;
use std::sync::{Arc, atomic::AtomicU32};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tp2::services::hub::entities::{CompanyMap, Hub, IdCounter};
use tp2::services::hub::serve::handle_connection;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = tp2::services::hub::argparse::parse_args()?;
    println!("Starting hub {} on port {}", cli.name, cli.port);
    let listener = TcpListener::bind(format!("0.0.0.0:{}", cli.port))
        .await
        .expect("ERROR: Failed to bind port.");
    println!("Server running on port {}", cli.port);

    let companies: CompanyMap = Arc::new(Mutex::new(HashMap::new()));
    let next_acc_id: IdCounter = Arc::new(AtomicU32::new(1));
    let next_card_id: IdCounter = Arc::new(AtomicU32::new(1));
    let hub = Arc::new(Mutex::new(Hub::new()));
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                println!("[OK] Connection received from {}", peer_addr);
                tokio::spawn(handle_connection(
                    socket,
                    peer_addr,
                    companies.clone(),
                    next_acc_id.clone(),
                    next_card_id.clone(),
                    hub.clone(),
                ));
            }
            Err(e) => {
                eprintln!("[ERROR] Connection failed: {}", e);
                continue;
            }
        };
    }
}
