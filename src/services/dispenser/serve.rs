use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::services::common::messages::Message;

pub async fn serve_client(socket: TcpStream) {
    let mut framed = Framed::new(socket, LengthDelimitedCodec::new());
    while let Some(frame) = framed.next().await {
        if let Ok(bytes) = frame
            && let Ok(msg) = serde_json::from_slice::<Message>(&bytes)
        {
            match msg {
                Message::Fill { card_id: _, liters } => {
                    let price = 4.14;
                    let total = price * liters;
                    let resp = Message::FillResponse {
                        success: true,
                        price: Some(price),
                        amount: Some(liters),
                        total: Some(total),
                        currency: Some("USD".to_string()),
                        reason: None,
                    };
                    match serde_json::to_vec(&resp) {
                        Ok(payload) => {
                            let _ = framed.send(payload.into()).await;
                        }
                        Err(e) => {
                            println!("ERROR: failed to serialize FillResponse: {}", e)
                        }
                    }
                }
                Message::SaleRecord(sale) => {
                    println!(
                        "INFO: Dispenser received SaleRecord for vehicle {} liters {}",
                        sale.vehicle_id, sale.liters
                    );
                }
                Message::StationBatch(batch) => {
                    println!(
                        "INFO: Dispenser received StationBatch for station {} with {} sales",
                        batch.station_id,
                        batch.sales.len()
                    );
                }
                _ => {}
            }
        }
    }
}
