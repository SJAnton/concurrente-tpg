//! # Persistence module
//! This module's functions preserve and reconstruct the hub's state
//! by making use of the Write-Ahead Logging (WAL) method.

use std::error::Error;

use crate::services::{
    common::{
        logger::Logger,
        messages::{Id, Message},
        wal::{SharedWal, Wal},
    },
    company::argparse::Action,
    hub::{argparse::Cli, dispatch::process_message, entity::Hub},
};

/// Builds a WAL instance for the hub based on `Cli` parameters.
pub fn build_wal(cli: &Cli) -> Wal {
    Wal::new(format!(
        "hub_{}_{}_wal.jsonl",
        cli.name.to_lowercase().replace(" ", "_"),
        cli.id,
    ))
}

/// Reconstructs the Hub state from the WAL file.
pub async fn build_hub_from_wal(
    wal: &Wal,
    hub_id: Id,
    addr: &str,
    hubs: Vec<String>,
) -> Result<Hub, Box<dyn Error>> {
    let mut hub = Hub::new(hub_id, addr.to_string(), hubs);
    let messages = wal.load().await?;
    for message in messages {
        if process_message(&mut hub, &message).is_none() {
            Logger::warn(format!("Could not process message {:?}", message).as_str());
        }
    }
    Ok(hub)
}

/// Only store in the WAL the messages that modify the state
pub fn does_message_need_commit(message: &Message) -> bool {
    matches!(
        message,
        Message::FillProcessed { .. }
            | Message::CompanyRequest {
                action: Action::Register(_)
                    | Action::RequestNewCard { .. }
                    | Action::SetAccountLimit { .. }
                    | Action::SetCardLimit { .. },
                ..
            }
    )
}

/// Writes a message to the WAL if it requires committing.
pub async fn write_message_to_wal(wal: SharedWal, message: &Message) -> Result<(), Box<dyn Error>> {
    if does_message_need_commit(message) {
        wal.lock().await.append(message).await?;
    }
    Ok(())
}
