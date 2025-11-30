use std::{error::Error, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    sync::Mutex,
};

use crate::services::{
    common::{
        logger::Logger,
        messages::{Id, Message, RingMessage},
        wal::SharedWal,
    },
    hub::{concensus::HubConsensus, election::HubLeaderElection, models::hub::HubData},
};

pub type SharedHub = Arc<Mutex<Hub>>;

#[derive(Debug)]
pub struct Hub {
    pub data: HubData,
    election: HubLeaderElection,
    consensus: HubConsensus,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new(1, "0.0.0.0:8080".to_string(), Vec::new())
    }
}

impl Hub {
    pub fn new(id: Id, addr: String, hubs: Vec<String>) -> Self {
        Self {
            data: HubData::new(),
            election: HubLeaderElection::new(id, addr, hubs.clone()),
            consensus: HubConsensus::new(hubs),
        }
    }

    pub async fn get_leader(&mut self) {
        self.election.get_leader().await;
    }

    pub fn reset_leader_stream(&mut self) {
        self.election.reset_leader_stream();
    }

    pub async fn handle_leader_election(&mut self, msg: RingMessage) {
        self.election.handle_leader_election(msg).await;
    }

    pub async fn ping_leader(&mut self) -> Result<(), String> {
        self.election.ping_leader().await
    }

    pub async fn commit_message(&mut self, wal: SharedWal, msg: &Message) -> Result<(), String> {
        self.consensus.commit_message(wal, msg).await
    }

    pub fn is_leader(&self) -> bool {
        self.election.is_leader
    }

    pub fn is_in_election(&self) -> bool {
        self.election.in_election
    }

    pub async fn forward_message_to_leader(
        &mut self,
        msg: &Message,
    ) -> Result<Message, Box<dyn Error>> {
        let leader_stream = self.election.get_leader_stream().await?;
        let string =
            serde_json::to_string(msg).map_err(|e| format!("Could not parse message {:?}", e))?;
        leader_stream
            .write_all(format!("{}\n", string).as_bytes())
            .await?;
        Logger::info(format!("Message forwarded to leader at {:?}", leader_stream).as_str());
        let mut response = String::new();
        Logger::debug("Waiting for a leader response...");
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
