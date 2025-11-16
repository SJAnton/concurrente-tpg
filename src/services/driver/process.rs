use super::argparse::Cli;
use crate::services::common::{tcpstream_pool::TcpStreamPool, messages::Message};
use std::error::Error;

pub async fn process_fillup(cli: &Cli) -> Result<(), Box<dyn Error>> {
    let liters: f64 = cli.amount;
    let mut pool: TcpStreamPool = TcpStreamPool::new(vec![cli.dispenser_server.clone()]);
    pool.send_message(&Message::Fill {
        card_id: cli.card_id,
        liters,
    }).await?;

    let msg = pool.receive_message().await?;

    show_response(&msg)
}

fn show_response(msg: &Message) -> Result<(), Box<dyn Error>> {
    match msg {
        Message::FillResponse {
            success,
            reason,
            price,
            amount,
            total,
            currency,
        } => {
            if !success {
                println!("ERROR: FillUp operation failed: {:?}", reason);
            } else {
                println!(
                    "INFO: Fill up operation succeeded.\n \
                    {}{} x {} l = {}{}\n",
                    currency.clone().ok_or("Missing currency")?,
                    price.ok_or("Missing price")?,
                    amount.ok_or("Missing amount")?,
                    currency.clone().ok_or("Missing currency")?,
                    total.ok_or("Missing total")?,
                );
            }
        }
        _ => println!("WARN: Unknown response: {}", serde_json::to_string_pretty(&msg)?),
    }
    Ok(())
}
