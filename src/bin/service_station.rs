use tokio::net::TcpListener;

use TP2::services::service_station::{
    argparse::parse_args, serve::serve_client, wal::start_wal_loader,
};
use std::error::Error;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = parse_args()?;
    let hubs_list: Arc<Vec<String>> =
        Arc::new(cli.hubs.split(',').map(|s| s.to_string()).collect());
    println!("Starting service...");
    println!("Connection received from service station \"{}\".", cli.name);

    let queue = start_wal_loader(hubs_list.clone()).await?;

    let addr = format!("0.0.0.0:{}", cli.port);
    let listener = TcpListener::bind(&addr).await?;
    println!("Server running on port {}", cli.port);
    loop {
        let (socket, _) = listener.accept().await?;
        let q = queue.clone();
        let main_hub = hubs_list.first().map(|s| s.to_string());
        tokio::spawn(async move {
            serve_client(socket, q, main_hub).await;
        });
    }
}
