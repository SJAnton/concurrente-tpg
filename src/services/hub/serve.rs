use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::Mutex;

use crate::services::common::messages::Message;
use crate::services::hub::dispatch::{process_company_action, process_message};
use crate::services::hub::entities::{CompanyMap, Hub, IdCounter};

pub async fn handle_connection(
    mut socket: TcpStream,
    peer_addr: SocketAddr,
    companies: CompanyMap,
    next_acc_id: IdCounter,
    next_card_id: IdCounter,
    hub: Arc<Mutex<Hub>>,
) {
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
                let fields: Vec<&str> = line.split_whitespace().collect();
                // TODO: Migrate Company communication to message_frame protocol
                if let Some(actor) = fields.first()
                    && *actor == "Company"
                {
                    process_company_action(
                        &fields,
                        &mut writer,
                        companies.clone(),
                        next_acc_id.clone(),
                        next_card_id.clone(),
                    )
                    .await;
                } else if let Ok(msg) = serde_json::from_str::<Message>(&line) {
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
