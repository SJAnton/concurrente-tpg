use futures::{SinkExt, StreamExt};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::{services::common::messages::Message, services::dispenser::argparse::Cli};

pub async fn connect_to_server(cli: &Cli) {
    match tokio::net::TcpStream::connect(&cli.station_server).await {
        Ok(stream) => {
            let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
            match serde_json::to_vec(&Message::Health) {
                Ok(p) => {
                    let _ = framed.send(p.into()).await;
                }
                Err(e) => println!("ERROR: failed to serialize health: {}", e),
            }
            if let Some(frame_res) = framed.next().await {
                match frame_res {
                    Ok(resp) => match serde_json::from_slice::<Message>(&resp) {
                        Ok(msg) => {
                            if matches!(msg, Message::HealthAck) {
                                println!(
                                    "[OK] Connection with station server {}",
                                    cli.station_server
                                );
                            }
                        }
                        Err(e) => println!("ERROR: failed to decode response from station: {}", e),
                    },
                    Err(e) => println!("ERROR: error reading frame from station: {}", e),
                }
            }
        }
        Err(_) => println!(
            "[ERR] Could not connect to station server {}",
            cli.station_server
        ),
    }
}
