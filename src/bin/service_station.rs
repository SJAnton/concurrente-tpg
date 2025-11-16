use tokio::net::TcpListener;

use std::error::Error;
use tp2::services::{
    common::tcpstream_pool::TcpStreamPool,
    service_station::{argparse::parse_args, serve::serve_client, wal::start_wal_loader},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = parse_args()?;
    let hubs_list: Vec<String> = cli.hubs.split(',').map(|s| s.to_string()).collect();
    println!("Starting service...");
    println!("Connection received from service station \"{}\".", cli.name);

    let pool = TcpStreamPool::new(hubs_list.clone());
    let queue = start_wal_loader(pool).await?;

    let addr = format!("0.0.0.0:{}", cli.port);
    let listener = TcpListener::bind(&addr).await?;
    println!("Server running on port {}", cli.port);
    loop {
        let (client_socket, _) = listener.accept().await?;
        let q = queue.clone();
        let hubs = hubs_list.clone();
        tokio::spawn(async move {
            let mut client_pool = TcpStreamPool::new(hubs);
            serve_client(client_socket, q, &mut client_pool).await;
        });
    }
}
