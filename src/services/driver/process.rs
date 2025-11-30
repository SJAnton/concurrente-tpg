use super::argparse::Cli;
use crate::services::common::{logger::Logger, messages::Message, tcpstream_pool::TcpStreamPool};
use std::error::Error;

/// Processes a FillUp action by sending a FillRequest to the dispenser server and handling the response
pub async fn process_fillup(cli: &Cli) -> Result<(), Box<dyn Error>> {
    let liters: f32 = cli.amount;
    let mut pool: TcpStreamPool = TcpStreamPool::new(vec![cli.dispenser_server.clone()]);
    pool.send_message(&Message::FillRequest {
        card_id: cli.card_id,
        amount: liters,
    })
    .await?;

    let msg = pool.receive_message().await?;

    show_response(&msg)
}

/// Displays the response message to the user
fn show_response(msg: &Message) -> Result<(), Box<dyn Error>> {
    match msg {
        Message::FillProcessed {
            card_id,
            price,
            amount,
            total,
            currency,
            is_async: _,
        } => {
            Logger::info(
                format!(
                    "Fill up operation succeeded with card {}.\n \
                {}{} x {} l = {}{}\n",
                    card_id,
                    currency.clone().ok_or("Missing currency")?,
                    price.ok_or("Missing price")?,
                    amount.ok_or("Missing amount")?,
                    currency.clone().ok_or("Missing currency")?,
                    total.ok_or("Missing total")?,
                )
                .as_str(),
            );
        }
        Message::FillResponseError { reason } => {
            Logger::error(format!("FillUp operation failed: {}", reason).as_str());
        }
        _ => Logger::warn(
            format!("Unknown response: {}", serde_json::to_string_pretty(&msg)?).as_str(),
        ),
    }
    Ok(())
}
