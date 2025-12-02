use tokio::net::TcpStream;

use crate::services::common::{
    logger::Logger, message_frame::MessageFramed, messages::Message, tcpstream_pool::TcpStreamPool,
};

const PRICE: f32 = 4.14;
const CURRENCY: &str = "USD";

/// Serves a connected driver, processing FillRequest messages and responding with FillResponse
pub async fn serve_client(service_station: &mut TcpStreamPool, driver: TcpStream) {
    let mut frame = MessageFramed::new(driver);
    if let Ok(msg) = frame.receive().await {
        match msg {
            Message::FillRequest {
                amount: liters,
                card_id,
                ..
            } => {
                if let Ok(response) = process_fillup(card_id, liters, service_station).await
                    && let Ok(_) = frame.send(&response).await
                {
                    Logger::info("Processed fill request");
                } else {
                    Logger::error("Could not process fill request");
                }
            }
            _ => {
                Logger::warn(format!("Unknown message {:?}", msg).as_str());
            }
        }
    }
}

/// Processes a FillRequest by sending a FillResponse to the service station
async fn process_fillup(
    card_id: u32,
    liters: f32,
    service_station: &mut TcpStreamPool,
) -> Result<Message, String> {
    let price = PRICE;
    let resp = Message::FillResponse {
        card_id,
        price: Some(price),
        amount: Some(liters),
        currency: Some(CURRENCY.to_string()),
    };

    service_station.send_message(&resp).await?;
    service_station.receive_message().await
}
