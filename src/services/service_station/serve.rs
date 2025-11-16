use tokio::{net::TcpStream, sync::Mutex as AsyncMutex};

use crate::{
    services::common::{message_frame::MessageFramed, tcpstream_pool::TcpStreamPool, messages::Message},
    services::service_station::process::process_fill,
};
use std::sync::Arc;

pub async fn serve_client(
    client: TcpStream,
    q: Arc<AsyncMutex<Vec<Message>>>,
    pool: &mut TcpStreamPool,
) {
    let mut message_framed = MessageFramed::new(client);
    while let Ok(msg) = message_framed.receive().await {
        match &msg {
            Message::FillResponse { price, amount, currency, ..} => {
                process_fill(msg.clone(), q.clone(), pool).await;
                let response = Message::FillResponse {
                    success: true,
                    price: *price,
                    amount: *amount,
                    total: price.zip(*amount).map(|(p, a)| p * a),
                    currency: currency.clone(),
                    reason: None,
                };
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
