use std::error::Error;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::services::common::logger::Logger;
use crate::services::common::messages::Message;
use crate::services::common::wal::SharedWal;
use crate::services::hub::dispatch::process_message;
use crate::services::hub::entities::{RingMessage, SharedHub};
use crate::services::hub::persistence::write_message_to_wal;

pub async fn is_leader_alive(leader_addr: String) -> bool {
    match TcpStream::connect(leader_addr).await {
        Ok(mut stream) => {
            let string = serde_json::to_string(&RingMessage::Ping).unwrap();
            stream
                .write_all(format!("{}\n", string).as_bytes())
                .await
                .is_ok()
        }
        Err(_) => false,
    }
}

pub async fn send_to_successor(hubs: &Vec<String>, msg: RingMessage) -> bool {
    let mut found_successor = false;
    for addr in hubs {
        if let Ok(mut stream) = TcpStream::connect(addr).await {
            let string = serde_json::to_string(&msg).unwrap();
            let _ = stream.write_all(format!("{}\n", string).as_bytes()).await;
            Logger::info(format!("Message sent to {}", addr).as_str());
            found_successor = true;
            break;
        }
    }
    found_successor
}

pub async fn handle_connection(
    mut socket: TcpStream,
    peer_addr: SocketAddr,
    hub: SharedHub,
    wal: SharedWal,
) {
    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => {
                Logger::info(format!("{} has disconnected.", peer_addr).as_str());
                return;
            }
            Ok(_) => {
                if read_message(
                    hub.clone(),
                    wal.clone(),
                    line.as_str(),
                    &mut writer,
                    peer_addr,
                )
                .await
                .is_err()
                {
                    Logger::error(format!("Failed to process message from {}", peer_addr).as_str());
                }
            }
            Err(e) => {
                Logger::error(format!("Failed to read from socket: {}", e).as_str());
                return;
            }
        };
    }
}

async fn read_message(
    hub: SharedHub,
    wal: SharedWal,
    line: &str,
    writer: &mut (impl AsyncWrite + Unpin),
    peer_addr: SocketAddr,
) -> Result<(), Box<dyn Error>> {
    if let Ok(msg) = serde_json::from_str::<Message>(line) {
        write_message_to_wal(wal.clone(), &msg).await?;
        process_message(&msg, writer, hub.clone()).await;
    } else if let Ok(ring_msg) = serde_json::from_str::<RingMessage>(line) {
        let hub = hub.clone();
        tokio::spawn(async move {
            let mut hub = hub.lock().await;
            hub.handle_leader_election(ring_msg).await;
        });
        return Ok(());
    } else {
        Logger::warn(format!("Unknown message from {} {}", peer_addr, line.trim()).as_str());
    }
    Ok(())
}
