//! # Processing module
//! This module is in charge of the processing of the `Cli` struct's arguments.

use crate::services::common::logger::Logger;
use crate::services::common::message_frame::MessageFramed;
use crate::services::common::messages::Message;
use crate::services::company::argparse::Cli;
use tokio::net::TcpStream;

/// Sends the a `Message::CompanyRequest` with the action to the hub and awaits its response.
pub async fn process(cli: &Cli) -> Result<(), String> {
    let stream = TcpStream::connect(&cli.server).await.map_err(|e| {
        format!(
            "[ERROR] Could not connect to root server {}: {}",
            cli.server, e
        )
    })?;
    let mut frame = MessageFramed::new(stream);
    let message = Message::CompanyRequest {
        company_id: cli.company_id,
        action: cli.action.clone(),
    };
    frame.send(&message).await?;
    match frame.receive().await? {
        Message::CompanyResponseSuccess { data } => {
            Logger::info(data.as_str());
        }
        Message::CompanyResponseError { reason } => {
            Logger::error(format!("Operation failed! {}", reason).as_str());
        }
        m => {
            Logger::warn(format!("unhandled message {:?}", m).as_str());
        }
    }
    Ok(())
}
