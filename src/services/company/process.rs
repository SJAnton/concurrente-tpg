//! # Processing module
//! This module is in charge of the processing of the `Cli` struct's arguments.

use crate::services::common::message_frame::MessageFramed;
use crate::services::common::messages::Message;
use crate::services::company::actor::{CompanyActor, ReceivedMessage, SentMessage};
use crate::services::company::argparse::Cli;
use actix::Actor;
use tokio::net::TcpStream;

/// Sends a `Message::CompanyRequest` with the action to the hub and awaits its response.
pub async fn process(cli: &Cli) -> Result<(), String> {
    let stream = TcpStream::connect(&cli.server).await.map_err(|e| {
        format!(
            "[ERROR] Could not connect to root server {}: {}",
            cli.server, e
        )
    })?;
    let frame = MessageFramed::new(stream);
    let message = Message::CompanyRequest {
        company_id: cli.company_id,
        action: cli.action.clone(),
    };
    let company = CompanyActor::new(Some(frame)).start();
    company
        .send(SentMessage { message })
        .await
        .map_err(|e| format!("Failed to send message: {}", e))?;
    company
        .send(ReceivedMessage {})
        .await
        .map_err(|e| format!("Failed to receive message: {}", e))?;
    Ok(())
}
