use tokio::net::TcpStream;

use crate::services::{
    common::{
        logger::Logger,
        message_frame::MessageFramed,
        messages::{Id, Message},
        tcpstream_pool::TcpStreamPool,
        wal::SharedWal,
    },
    service_station::{process::forward_to_hub, wal::SharedMessageQueue},
};

/// Builds a FillResponse message based on the provided parameters
fn build_response_message(
    card_id: Id,
    price: Option<f32>,
    amount: Option<f32>,
    currency: Option<String>,
) -> Message {
    // Calculate locally in station so it can operate offline
    Message::FillProcessed {
        card_id,
        price,
        amount,
        total: price.zip(amount).map(|(p, a)| p * a),
        currency,
        is_async: false,
    }
}

/// Sends a message to the connected client
async fn send_message_to_client(message_framed: &mut MessageFramed, response: &Message) {
    message_framed
        .send(response)
        .await
        .unwrap_or_else(|e| Logger::error(format!("failed to send fill response: {}", e).as_str()))
}

/// Serves a connected client, processing incoming messages and forwarding them to the hub
pub async fn serve_client(
    wal: SharedWal,
    client: TcpStream,
    q: SharedMessageQueue,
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
                let response = build_response_message(*card_id, *price, *amount, currency.clone());
                match forward_to_hub(&wal_guard, response.clone(), q.clone(), pool).await {
                    Ok(msg) => {
                        let response = match msg {
                            Message::FillResponseSuccess => response,
                            _ => msg,
                        };
                        send_message_to_client(&mut message_framed, &response).await;
                    }
                    Err(e) => {
                        Logger::warn(
                            format!("Could not forward to hub. Will try later. {}", e).as_str(),
                        );
                        send_message_to_client(&mut message_framed, &response).await;
                    }
                }
            }
            _ => {
                Logger::warn(format!("Unknown operation {:?}", msg).as_str());
            }
        }
    }
}
