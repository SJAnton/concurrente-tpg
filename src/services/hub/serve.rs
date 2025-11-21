use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::services::common::messages::Message;
use crate::services::hub::dispatch::process_message;
use crate::services::hub::entities::{RingMessage, SharedHub};

pub async fn is_leader_alive(leader_addr: String) -> bool {
    match TcpStream::connect(leader_addr).await {
        Ok(mut stream) => {
            let string = serde_json::to_string(&RingMessage::Ping).unwrap();
            match stream.write_all(format!("{}\n", string).as_bytes()).await {
                Ok(_) => true,
                Err(_) => false,
            }
        }
        Err(_) => false,
    }
}

pub async fn send_to_successor(hubs: &Vec<String>, msg: RingMessage) -> bool {
    let mut found_successor = false;
    for addr in hubs {
        match TcpStream::connect(addr).await {
            Ok(mut stream) => {
                let string = serde_json::to_string(&msg).unwrap();
                let _ = stream.write_all(format!("{}\n", string).as_bytes()).await;
                println!("Message sent to {}", addr);
                found_successor = true;
                break;
            }
            Err(_) => {}
        }
    }
    found_successor
}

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
                } else if let Ok(ring_msg) = serde_json::from_str::<RingMessage>(&line) {
                    let hub = hub.clone();
                    tokio::spawn(async move {
                        let mut hub = hub.lock().await;
                        hub.handle_leader_election(ring_msg).await;
                    });
                    return;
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
