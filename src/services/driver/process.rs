use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use super::argparse::Cli;
use crate::common::Message;
use std::error::Error;

pub async fn process_fillup(cli: &Cli) -> Result<(), Box<dyn Error>> {
    let liters: f64 = cli.amount;

    let stream = TcpStream::connect(&cli.dispenser_server)
        .await
        .map_err(|e| format!("error connecting to dispenser: {}", e))?;
    let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
    let bs = serde_json::to_vec(&Message::Fill {
        card_id: cli.card_id,
        liters,
    })
    .map_err(|e| format!("serialize error: {}", e))?;
    framed
        .send(bs.into())
        .await
        .map_err(|e| format!("failed to send fill: {}", e))?;

    let frame_res = framed
        .next()
        .await
        .ok_or_else(|| "no response from dispenser".to_string())?;
    let resp = frame_res.map_err(|e| format!("frame read error: {}", e))?;
    let msg: Message =
        serde_json::from_slice(&resp).map_err(|e| format!("failed to decode reply: {}", e))?;
    println!("{}", serde_json::to_string_pretty(&msg)?);
    Ok(())
}
