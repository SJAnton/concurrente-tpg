//! # Consensus module
//! This module contains everything related to the consensus mechanism.

use std::{
    collections::{HashMap, hash_map::Entry},
    error::Error,
    sync::Arc,
};

use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::Mutex,
};

use crate::services::common::{
    logger::Logger,
    messages::{Message, Transaction},
    wal::SharedWal,
};

pub type SharedConsensus = Arc<Mutex<HubConsensus>>;

/// Consensus mechanism for committing messages across multiple hub nodes
///
/// Implemented with a two-phase commit protocol to ensure consistency.
#[derive(Debug)]
pub struct HubConsensus {
    hubs: Vec<String>,
    hubs_streams: HashMap<String, TcpStream>,
}

/// Sends a message over a TCP stream with a timeout.
async fn send_message_stream(
    stream: &mut TcpStream,
    msg: &Transaction,
) -> Result<(), Box<dyn Error>> {
    let string =
        serde_json::to_string(msg).map_err(|e| format!("Could not parse message {:?}", e))?;
    stream.write_all(format!("{}\n", string).as_bytes()).await?;
    Ok(())
}

impl HubConsensus {
    /// Creates a new `HubConsensus`.
    pub fn new(hubs: Vec<String>) -> Self {
        Self {
            hubs,
            hubs_streams: HashMap::new(),
        }
    }

    /// Broadcasts a message to all nodes in the ring.
    async fn broadcast_message(&mut self, msg: &Transaction) -> Result<(), Box<dyn Error>> {
        Logger::debug("Broadcasting message to all nodes in the ring...");
        for hub_address in self.hubs.clone() {
            let stream = self.get_hub_stream(&hub_address).await?;
            if let Err(e) = send_message_stream(stream, msg).await {
                Logger::error(format!("Could not send message to {}: {}", hub_address, e).as_str());
                self.reset_hub_stream(&hub_address);
                return Err(e);
            } else {
                Logger::debug(format!("Message sent to node at {:?}", hub_address).as_str());
            }
        }
        Ok(())
    }

    /// Retrieves or establishes a TCP stream to a given hub address.
    async fn get_hub_stream(&mut self, addr: &String) -> Result<&mut TcpStream, String> {
        if let Entry::Vacant(entry) = self.hubs_streams.entry(addr.clone()) {
            Logger::debug(format!("New connection to {:?}", addr).as_str());
            let stream = TcpStream::connect(addr)
                .await
                .map_err(|e| format!("Could not connect to {}: {:?}", addr, e))?;
            entry.insert(stream);
        }
        self.hubs_streams
            .get_mut(&addr.clone())
            .ok_or(format!("Could not get a connection to {}", addr))
    }

    async fn wait_for_ready_ack(
        stream: &mut TcpStream,
        hub_address: String,
    ) -> Result<bool, Box<dyn Error>> {
        let mut buffer = BufReader::new(stream);
        let mut line = String::new();

        Logger::debug(format!("Waiting for {} response..", hub_address).as_str());
        buffer
            .read_line(&mut line)
            .await
            .map_err(|e| format!("Could not read response {}", e))?;
        let message = serde_json::from_str::<Transaction>(&line)
            .map_err(|e| format!("Could not parse message {:?}", e))?;
        if let Transaction::PrepareAck = message {
            Logger::debug(format!("Received READY ACK from node at {:?}", hub_address).as_str());
            Ok(true)
        } else {
            Logger::error(
                format!(
                    "Did not receive READY ACK from node at {:?}, received {:?} instead",
                    hub_address, message
                )
                .as_str(),
            );
            Ok(false)
        }
    }

    async fn broadcast_message_prepare(
        &mut self,
        message: Message,
    ) -> Result<bool, Box<dyn Error>> {
        Logger::debug("Broadcasting prepare message to all nodes in the ring...");
        let prepare_msg = Transaction::Prepare { message };
        let mut all_agree = true;
        for hub_address in self.hubs.clone() {
            let stream = self.get_hub_stream(&hub_address).await?;
            if let Err(e) = send_message_stream(stream, &prepare_msg).await {
                Logger::error(format!("Could not send message to {}: {}", hub_address, e).as_str());
                self.reset_hub_stream(&hub_address);
                return Err(e);
            } else {
                Logger::debug(format!("Message sent to node at {:?}", hub_address).as_str());
                all_agree &= Self::wait_for_ready_ack(stream, hub_address).await?;
            }
        }
        Ok(all_agree)
    }
    /// Commits a message to all nodes in the ring using a two-phase commit protocol.
    pub async fn commit_message(&mut self, wal: SharedWal, msg: &Message) -> Result<(), String> {
        Logger::debug("Committing message to all nodes in the ring...");
        let all_ack = self
            .broadcast_message_prepare(msg.clone())
            .await
            .map_err(|e| format!("Could not broadcast prepare {:?}", e))?;
        if all_ack {
            Logger::info("All nodes agreed to commit the message.");
            wal.lock().await.append(msg).await?;
            self.broadcast_message(&Transaction::Commit)
                .await
                .map_err(|e| format!("Could not send commit {:?}", e))?;
        } else {
            Logger::error("Not every node agreed to commit the message. Aborting commit.");
            self.broadcast_message(&Transaction::Abort)
                .await
                .map_err(|e| format!("Could not send accept {:?}", e))?;
            return Err("Commit aborted due to lack of consensus".into());
        }
        Ok(())
    }

    /// Resets the TCP stream for a given hub address.
    fn reset_hub_stream(&mut self, addr: &String) {
        self.hubs_streams.remove(addr);
    }
}
