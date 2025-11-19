use tokio::{net::TcpStream, sync::Mutex as AsyncMutex};

use crate::services::{
    common::{
        message_frame::MessageFramed, messages::Message, tcpstream_pool::TcpStreamPool, wal::Wal,
    },
    service_station::process::process_fill,
};
use std::sync::Arc;

pub async fn serve_client(
    wal: Arc<AsyncMutex<Wal>>,
    client: TcpStream,
    q: Arc<AsyncMutex<Vec<Message>>>,
    pool: &mut TcpStreamPool,
) {
    let mut message_framed = MessageFramed::new(client);
    while let Ok(msg) = message_framed.receive().await {
        match &msg {
            Message::FillResponse {
                price,
                amount,
                currency,
                card_id,
                ..
            } => {
                let wal_guard = wal.lock().await;
                // Calculate locally in station so it can operate offline
                let response = Message::FillProcessed {
                    card_id: *card_id,
                    price: *price,
                    amount: *amount,
                    total: price.zip(*amount).map(|(p, a)| p * a),
                    currency: currency.clone(),
                };
                if process_fill(&wal_guard, response.clone(), q.clone(), pool).await {
                    println!("DEBUG: Could forward to hub");
                    match pool.receive_message().await {
                        Ok(hub_msg) => {
                            let msg: Message = match hub_msg {
                                Message::FillResponseSuccess => response,
                                _ => hub_msg,
                            };
                            message_framed.send(&msg).await.unwrap_or_else(|e| {
                                println!("ERROR: failed to send hub response: {}", e);
                            });
                            continue;
                        }
                        Err(e) => {
                            println!("WARN: Unknown message {}", e)
                        }
                    }
                }
                // Offline response
                println!("WARN: Could not forward to hub");
                message_framed.send(&response).await.unwrap_or_else(|e| {
                    println!("ERROR: failed to send fill response: {}", e);
                });
            }
            _ => {
                println!("WARN: Unknown operation {:?}", msg);
            }
        }
    }
}
