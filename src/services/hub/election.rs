use std::collections::{HashMap, hash_map::Entry};

use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};

use crate::services::common::{
    logger::Logger,
    messages::{Id, RingMessage},
};

#[derive(Debug)]
pub struct HubLeaderElection {
    id: Id,
    addr: String,
    hubs: Vec<String>,
    hubs_streams: HashMap<String, TcpStream>,
    pub in_election: bool,
    leader_addr: Option<String>,
    leader_stream: Option<TcpStream>,
    pub is_leader: bool,
}

impl HubLeaderElection {
    pub fn new(id: Id, addr: String, hubs: Vec<String>) -> Self {
        HubLeaderElection {
            id,
            addr,
            hubs,
            hubs_streams: HashMap::new(),
            in_election: false,
            leader_addr: None,
            leader_stream: None,
            is_leader: false,
        }
    }

    pub fn reset_hub_stream(&mut self, addr: &String) {
        self.hubs_streams.remove(addr);
    }

    async fn is_leader_alive(&mut self) -> bool {
        let mut is_alive = false;
        if let Some(leader_addr) = &self.leader_addr.clone() {
            Logger::debug(format!("Checking leader at {}", leader_addr).as_str());
            if let Ok(stream) = self.get_hub_stream(leader_addr).await {
                let string = serde_json::to_string(&RingMessage::Ping).unwrap();

                if stream
                    .write_all(format!("{}\n", string).as_bytes())
                    .await
                    .is_ok()
                {
                    let mut reader = BufReader::new(stream);
                    let mut line = String::new();
                    if reader.read_line(&mut line).await.is_ok()
                        && let Ok(response) = serde_json::from_str::<RingMessage>(&line)
                        && let RingMessage::Pong = response
                    {
                        // Logger::debug("Received Pong from leader");
                        is_alive = true;
                    } else {
                        Logger::warn("Did not receive Pong from leader '{buf}'");
                    }
                }

                // Logger::debug("Ping sent to leader");
            }
            if !is_alive {
                self.reset_hub_stream(leader_addr);
            }
        }
        is_alive
    }

    async fn send_message(&mut self, addr: &String, msg: &RingMessage) -> Result<(), String> {
        let stream = self.get_hub_stream(addr).await?;
        let string =
            serde_json::to_string(&msg).map_err(|e| format!("Could not parse message {:?}", e))?;
        if let Err(e) = stream.write_all(format!("{}\n", string).as_bytes()).await {
            self.reset_hub_stream(addr);
            return Err(format!("Could not send message to {}: {}", addr, e));
        }
        Logger::info(format!("Message sent to {}", addr).as_str());
        Ok(())
    }

    async fn get_hub_stream(&mut self, addr: &String) -> Result<&mut TcpStream, String> {
        if let Entry::Vacant(entry) = self.hubs_streams.entry(addr.clone()) {
            let stream = TcpStream::connect(addr)
                .await
                .map_err(|e| format!("Could not connect to {}: {:?}", addr, e))?;
            entry.insert(stream);
        }
        self.hubs_streams
            .get_mut(&addr.clone())
            .ok_or(format!("Could not get a connection to {}", addr))
    }

    pub async fn get_leader_stream(&mut self) -> Result<&mut TcpStream, String> {
        self.ping_leader().await?;
        if self.leader_stream.is_none() {
            let leader_addr = self.leader_addr.clone().ok_or("No leader defined")?;
            let stream = TcpStream::connect(leader_addr)
                .await
                .map_err(|e| format!("Could not connect to leader: {:?}", e))?;

            self.leader_stream = Some(stream);
        }

        self.leader_stream
            .as_mut()
            .ok_or("Could not connect to leader".to_string())
    }

    pub async fn ping_leader(&mut self) -> Result<(), String> {
        if self.in_election || self.is_leader {
            return Ok(());
        }
        if !self.is_leader_alive().await {
            self.reset_leader_stream();
            Logger::warn(
                format!(
                    "Leader at {:?} is down, starting election...",
                    self.leader_addr.clone().unwrap_or("-".to_string())
                )
                .as_str(),
            );
            self.start_leader_election().await;
            return Ok(());
        }
        Logger::debug(
            format!(
                "Leader at {:?} is active",
                self.leader_addr.clone().unwrap_or("-".to_string())
            )
            .as_str(),
        );
        Ok(())
    }

    pub fn reset_leader_stream(&mut self) {
        self.leader_stream = None
    }

    pub async fn handle_leader_election(&mut self, msg: RingMessage) {
        match msg {
            RingMessage::Election {
                sender_id,
                mut highest_id,
                mut highest_id_addr,
            } => {
                if self.id == sender_id {
                    self.send_to_successor(RingMessage::Coordinator {
                        sender_id: self.id,
                        leader_id: highest_id,
                        leader_addr: highest_id_addr,
                    })
                    .await;
                    Logger::info(format!("Leader ID: {}", highest_id).as_str());
                    return;
                } else if self.id > highest_id {
                    highest_id = self.id;
                    highest_id_addr = self.addr.clone();
                }
                self.send_to_successor(RingMessage::Election {
                    sender_id,
                    highest_id,
                    highest_id_addr,
                })
                .await;
            }
            RingMessage::Coordinator {
                sender_id,
                leader_id,
                leader_addr,
            } => {
                self.leader_addr = Some(leader_addr.clone());
                self.is_leader = self.id == leader_id;
                self.in_election = false;
                Logger::info(format!("New leader ID: {}", leader_id).as_str());
                if self.id == sender_id {
                    return;
                }
                if self.is_leader {
                    Logger::info("I'm the leader");
                }
                self.send_to_successor(RingMessage::Coordinator {
                    sender_id,
                    leader_id,
                    leader_addr,
                })
                .await;
            }
            RingMessage::RequestLeader { requester_addr } => {
                match self
                    .send_message(
                        &requester_addr,
                        &RingMessage::RequestLeaderResponse {
                            leader_addr: self.leader_addr.clone(),
                        },
                    )
                    .await
                {
                    Ok(_) => Logger::debug(
                        format!("Request leader received from {}", requester_addr).as_str(),
                    ),
                    Err(e) => Logger::error(e.as_str()),
                };
            }
            RingMessage::RequestLeaderResponse { leader_addr } => {
                if let Some(addr) = leader_addr.clone() {
                    Logger::info(format!("Found leader at address {}", addr).as_str());
                    self.leader_addr = Some(addr);
                } else {
                    Logger::warn("No leader known by successor node");
                    self.start_leader_election().await;
                }
            }
            RingMessage::Ping => {}
            RingMessage::Pong => {}
        }
    }

    async fn send_to_successor(&mut self, msg: RingMessage) -> bool {
        let mut found_successor = false;
        for addr in self.hubs.clone() {
            match self.send_message(&addr, &msg).await {
                Ok(_) => {
                    found_successor = true;
                    break;
                }
                Err(e) => {
                    self.reset_hub_stream(&addr);
                    Logger::error(e.as_str());
                }
            }
        }
        found_successor
    }

    pub async fn get_leader(&mut self) {
        Logger::info("Sending message to successor to get the leader's IP address...");
        let found_successor = self
            .send_to_successor(RingMessage::RequestLeader {
                requester_addr: self.addr.clone(),
            })
            .await;
        if found_successor {
            return;
        }
        Logger::warn("Leader not found in hub ring");
        self.start_leader_election().await;
    }

    async fn start_leader_election(&mut self) {
        if self.in_election {
            return;
        }
        self.in_election = true;
        Logger::info("Starting leader election process...");
        let found_successor = self
            .send_to_successor(RingMessage::Election {
                sender_id: self.id,
                highest_id: self.id,
                highest_id_addr: self.addr.clone(),
            })
            .await;
        if found_successor {
            return;
        }
        self.is_leader = true;
        self.leader_addr = Some(self.addr.clone());
        self.in_election = false;
        Logger::info(format!("New leader ID: {}", self.id).as_str());
        Logger::info("I'm the new leader but I'm alone");
    }
}
