use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;

use crate::services::common::messages::Message;
use crate::services::hub::dispatch::process_message;
use crate::services::hub::entities::SharedHub;

pub async fn handle_connection(mut socket: TcpStream, peer_addr: SocketAddr, hub: SharedHub) {
    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => {
                println!("{} has disconnected.", peer_addr);
                return;
            }
            Ok(_) => {
                if let Ok(msg) = serde_json::from_str::<Message>(&line) {
                    process_message(&msg, &mut writer, hub.clone()).await;
                } else {
                    println!("WARN: Unknown message from {} {}", peer_addr, line.trim());
                }
            }
            Err(e) => {
                eprintln!("[ERROR] Failed to read from socket: {}", e);
                return;
            }
        };
    }
}
