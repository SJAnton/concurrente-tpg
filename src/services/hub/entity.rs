//! # Entity module
//! This module contains the `Hub` struct and its functions.

use std::{error::Error, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::Mutex,
};

use crate::services::{
    common::{
        logger::Logger,
        messages::{Id, Message, RingMessage},
    },
    hub::election::HubLeaderElection,
};

pub type SharedHub = Arc<Mutex<Hub>>;

/// Encapsulates the inner state of the hub.
/// - election: contains the implementation of the leader election related operations.
#[derive(Debug)]
pub struct Hub {
    election: HubLeaderElection,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new(1, "0.0.0.0:8080".to_string(), Vec::new())
    }
}

impl Hub {
    /// Creates a new `Hub`.
    pub fn new(id: Id, addr: String, hubs: Vec<String>) -> Self {
        Self {
            election: HubLeaderElection::new(id, addr, hubs.clone()),
        }
    }

    /// Gets the leader by calling the corresponding `HubLeaderElection` function.
    pub async fn get_leader(&mut self) {
        self.election.get_leader().await;
    }

    /// Resets the leader's stream by calling the corresponding `HubLeaderElection` function.
    pub fn reset_leader_stream(&mut self) {
        self.election.reset_leader_stream();
    }

    /// Handles the leader election by calling the corresponding `HubLeaderElection` function.
    pub async fn handle_leader_election(&mut self, msg: RingMessage) {
        self.election.handle_leader_election(msg).await;
    }

    /// Pings the leader by calling the corresponding `HubLeaderElection` function.
    pub async fn ping_leader(&mut self) -> Result<(), String> {
        self.election.ping_leader().await
    }

    /// Checks if it is the leader by calling the corresponding `HubLeaderElection` function.
    pub fn is_leader(&self) -> bool {
        self.election.is_leader
    }

    /// Checks if it is currently in election mode by calling
    /// the corresponding `HubLeaderElection` function.
    pub fn is_in_election(&self) -> bool {
        self.election.in_election
    }

    /// Forwards a `Message` to the leader by getting its stream calling the
    /// corresponding `HubLeaderElection` function and writing to it.
    pub async fn forward_message_to_leader(&mut self, msg: &Message) -> Result<(), String> {
        let leader_stream = self.election.get_leader_stream().await?;
        let string =
            serde_json::to_string(msg).map_err(|e| format!("Could not parse message {:?}", e))?;
        leader_stream
            .write_all(format!("{}\n", string).as_bytes())
            .await
            .map_err(|e| format!("Could not send forward {:?}", e))?;
        Logger::info(format!("Message forwarded to leader at {:?}", leader_stream).as_str());
        Ok(())
    }

    pub async fn wait_leader_response(&mut self) -> Result<Message, Box<dyn Error>> {
        Logger::debug("Waiting for a leader response...");
        let mut response = String::new();
        let leader_stream = self.election.get_leader_stream().await?;
        let mut buffer = BufReader::new(leader_stream);
        buffer
            .read_line(&mut response)
            .await
            .map_err(|e| format!("Could not receive leader response {:?}", e))?;
        Logger::debug(format!("Response: {}", response).as_str());
        let msg = serde_json::from_str::<Message>(&response)
            .map_err(|e| format!("Could not parse leader response {:?} {response}", e))?;
        Ok(msg)
    }
}
