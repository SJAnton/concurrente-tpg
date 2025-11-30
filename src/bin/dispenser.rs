use tokio::net::TcpListener;

use std::error::Error;
use tp2::services::{
    common::{logger::Logger, tcpstream_pool::TcpStreamPool},
    dispenser::{argparse::parse_args, serve::serve_client},
};

/// Entry point for the dispenser service
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = parse_args()?;
    Logger::info("Starting service...");
    Logger::info(format!("Using {} as station server", cli.station_server).as_str());

    let station_server = cli.station_server.clone();
    let addr = format!("0.0.0.0:{}", cli.port);
    let listener = TcpListener::bind(&addr).await?;
    Logger::info(format!("Server running on port {}", cli.port).as_str());
    loop {
        let (socket, _) = listener.accept().await?;
        let server = station_server.clone();
        tokio::spawn(async move {
            let mut pool = TcpStreamPool::new(vec![server]);
            serve_client(&mut pool, socket).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use tp2::services::common::messages::Message;

    use super::*;

    #[test]
    fn message_fill_response_serializes() -> Result<(), Box<dyn Error>> {
        let resp = Message::FillResponse {
            card_id: 1,
            price: Some(4.14),
            amount: Some(20.0),
            currency: Some("USD".to_string()),
        };
        let b = serde_json::to_vec(&resp)?;
        let decoded: Message = serde_json::from_slice(&b)?;
        if let Message::FillResponse {
            card_id: 1,
            price,
            amount,
            currency,
        } = decoded
        {
            match price {
                Some(p) => assert_eq!(p, 4.14),
                None => panic!("price missing"),
            }
            match amount {
                Some(a) => assert_eq!(a, 20.0),
                None => panic!("amount missing"),
            }
            match currency {
                Some(c) => assert_eq!(c, "USD"),
                None => panic!("currency missing"),
            }
            Ok(())
        } else {
            panic!("unexpected variant");
        }
    }
}
