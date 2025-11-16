use tokio::net::TcpStream;

use crate::services::common::{message_frame::MessageFramed, messages::Message, tcpstream_pool::TcpStreamPool};

const PRICE: f64 = 4.14;
const CURRENCY: &str = "USD";

pub async fn serve_client(service_station: &mut TcpStreamPool, driver: TcpStream) {
    let mut frame = MessageFramed::new(driver);
    if let Ok(msg) = frame.receive().await {
        match msg {
            Message::Fill {liters, ..} => {

                if let Ok(response) = process_fillup(liters, service_station).await &&
                    let Ok(_) = frame.send(&response).await {
                    println!("INFO: Processed fill request");
                } else {
                    println!("ERROR: Could not process fill request");
                }
            }
            _ => {
                println!("WARN: Unknown message {:?}", msg);
            }
        }
    }
}

async fn process_fillup(liters: f64, service_station: &mut TcpStreamPool) -> Result<Message, String> {
    let price = PRICE;
    let resp = Message::FillResponse {
        success: true,
        price: Some(price),
        amount: Some(liters),
        total: None,
        currency: Some(CURRENCY.to_string()),
        reason: None,
    };

    service_station.send_message(&resp).await?;
    service_station.receive_message().await

}
