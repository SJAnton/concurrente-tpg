use std::{
    collections::{HashMap, hash_map::Entry},
    error::Error,
    sync::Arc,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::Mutex,
    time::timeout,
};

use crate::services::common::{
    logger::{self, Logger},
    messages::{Message, Transaction},
    wal::SharedWal,
};

const TIMEOUT: Duration = Duration::from_secs(5);

pub type Id = u32;
pub type SharedHub = Arc<Mutex<Hub>>;

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub enum RingMessage {
    Election {
        sender_id: Id,
        highest_id: Id,
        highest_id_addr: String,
    },
    Coordinator {
        sender_id: Id,
        leader_id: Id,
        leader_addr: String,
    },
    RequestLeader {
        requester_addr: String,
    },
    RequestLeaderResponse {
        leader_addr: Option<String>,
    },
    Ping,
    Pong,
}

#[derive(Debug)]
pub struct Hub {
    pub companies: HashMap<Id, Company>,
    next_acc_id: Id,
    next_card_id: Id,
    card_company_mapping: HashMap<Id, Id>,

    id: Id,
    addr: String,
    hubs: Vec<String>,
    hubs_streams: HashMap<String, TcpStream>,

    pub in_election: bool,
    leader_addr: Option<String>,
    leader_stream: Option<TcpStream>,
    pub is_leader: bool,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new(1, "0.0.0.0:8080".to_string(), Vec::new())
    }
}

impl Hub {
    pub fn new(id: Id, addr: String, hubs: Vec<String>) -> Self {
        Self {
            companies: HashMap::new(),
            card_company_mapping: HashMap::new(),
            next_acc_id: 1,
            next_card_id: 1,

            id,
            addr,
            hubs,
            in_election: false,
            leader_addr: None,
            hubs_streams: HashMap::new(),
            leader_stream: None,
            is_leader: false,
        }
    }

    pub fn register_company(&mut self, name: String) -> Result<Id, String> {
        let company_id = self.next_acc_id;
        self.next_acc_id += 1;
        self.companies
            .insert(company_id, Company::new(company_id, name));
        Ok(company_id)
    }

    pub fn register_card(&mut self, company_id: Id, driver_id: Id) -> Result<Id, String> {
        let company = self
            .companies
            .get_mut(&company_id)
            .ok_or("Company Id not registered")?;
        let card_id = self.next_card_id;
        self.next_card_id += 1;
        self.card_company_mapping.insert(card_id, company_id);
        company.add_card(card_id, driver_id);
        Ok(card_id)
    }

    pub fn process_fill(&mut self, card_id: Id, total: f32) -> Result<(), String> {
        let company = self
            .get_company_from_card_id(&card_id)
            .ok_or("Card not found")?;
        company.register_fill(&card_id, total)?;
        Ok(())
    }

    fn get_company_from_card_id(&mut self, card_id: &Id) -> Option<&mut Company> {
        let company_id = self.card_company_mapping.get(card_id)?;
        self.companies.get_mut(company_id)
    }

    pub fn get_card_balance(&self, company_id: Id, card_id: Id) -> Option<f32> {
        let company = self.companies.get(&company_id)?;
        Some(company.cards.get(&card_id)?.balance)
    }

    pub fn set_account_limit(&mut self, company_id: Id, limit: f32) -> Result<(), String> {
        let company = self
            .companies
            .get_mut(&company_id)
            .ok_or("Company does not exist")?;
        company.set_limit(limit);
        Ok(())
    }

    pub fn get_cards(&self, company_id: Id) -> Result<HashMap<Id, Card>, String> {
        Ok(self
            .companies
            .get(&company_id)
            .ok_or("Company does not exist")?
            .cards
            .clone())
    }

    pub fn get_total_balance(&self, company_id: Id) -> Result<f32, String> {
        Ok(self
            .companies
            .get(&company_id)
            .ok_or("Company does not exist")?
            .balance)
    }

    pub fn set_card_limit(
        &mut self,
        company_id: Id,
        card_id: Id,
        limit: f32,
    ) -> Result<(), String> {
        let company = self
            .companies
            .get_mut(&company_id)
            .ok_or("Company does not exist")?;
        let card = company
            .cards
            .get_mut(&card_id)
            .ok_or("Card does not exist for this company")?;
        card.set_limit(limit);
        Ok(())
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
                        Logger::debug("Received Pong from leader");
                        is_alive = true;
                    } else {
                        Logger::warn("Did not receive Pong from leader '{buf}'");
                    }
                }

                Logger::debug("Ping sent to leader");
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
        stream
            .write_all(format!("{}\n", string).as_bytes())
            .await
            .map_err(|e| format!("Could not send message to {}: {}", addr, e))?;
        Logger::info(format!("Message sent to {}", addr).as_str());
        Ok(())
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

    async fn get_leader_stream(&mut self) -> Result<&mut TcpStream, String> {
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

    pub async fn forward_message_to_leader(
        &mut self,
        msg: &Message,
    ) -> Result<Message, Box<dyn Error>> {
        let leader_stream = self.get_leader_stream().await?;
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

    async fn broadcast_message(&mut self, msg: &Transaction) -> Result<(), Box<dyn Error>> {
        logger::Logger::debug("Broadcasting message to all nodes in the ring...");
        for hub_address in self.hubs.clone() {
            let stream = self.get_hub_stream(&hub_address).await?;
            let string = serde_json::to_string(msg)
                .map_err(|e| format!("Could not parse message {:?}", e))?;
            timeout(
                TIMEOUT,
                stream.write_all(format!("{}\n", string).as_bytes()),
            )
            .await?
            .map_err(|e| format!("Could not send message to {}: {}", hub_address, e))?;
            logger::Logger::debug(
                format!("Message broadcasted to node at {:?}", hub_address).as_str(),
            );
        }
        Ok(())
    }

    async fn wait_for_ready_ack(&mut self) -> Result<bool, Box<dyn Error>> {
        logger::Logger::debug("Waiting for READY ACK from all nodes in the ring...");

        let mut all_agree = true;
        for hub_address in self.hubs.clone() {
            let mut line = String::new();
            let stream = self.get_hub_stream(&hub_address).await?;
            logger::Logger::debug(format!("Stream stablished {:?}", stream).as_str());

            let mut buffer = BufReader::new(stream);

            logger::Logger::debug(format!("Waiting for {} response..", hub_address).as_str());
            buffer.read_line(&mut line).await?;
            logger::Logger::debug(format!("Received response {}", line).as_str());
            let message = serde_json::from_str::<Transaction>(&line)
                .map_err(|e| format!("Could not parse message {:?}", e))?;
            if let Transaction::PrepareAck = message {
                logger::Logger::debug(
                    format!("Received READY ACK from node at {:?}", hub_address).as_str(),
                );
            } else {
                all_agree = false;
                logger::Logger::error(
                    format!(
                        "Did not receive READY ACK from node at {:?}, received {:?} instead",
                        hub_address, message
                    )
                    .as_str(),
                );
            }
        }
        Ok(all_agree)
    }

    fn reset_hub_stream(&mut self, addr: &String) {
        self.hubs_streams.remove(addr);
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

    pub async fn commit_message(
        &mut self,
        wal: SharedWal,
        msg: &Message,
    ) -> Result<(), Box<dyn Error>> {
        logger::Logger::debug("Committing message to all nodes in the ring...");
        self.broadcast_message(&Transaction::Prepare {
            message: msg.clone(),
        })
        .await?;
        let all_ack = self.wait_for_ready_ack().await?;
        if all_ack {
            logger::Logger::info("All nodes agreed to commit the message.");
            wal.lock().await.append(msg).await?;
            self.broadcast_message(&Transaction::Commit).await?;
        } else {
            logger::Logger::error("Not every node agreed to commit the message. Aborting commit.");
            self.broadcast_message(&Transaction::Abort).await?;
            return Err("Commit aborted due to lack of consensus".into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Card {
    #[allow(dead_code)]
    card_id: Id,
    pub driver_id: Id,
    pub balance: f32,
    pub limit: Option<f32>,
}

#[derive(Debug, Clone)]
pub struct Company {
    pub name: String,
    pub company_id: Id,
    pub cards: HashMap<Id, Card>,
    pub balance: f32,
    pub limit: Option<f32>,
}

impl Company {
    pub fn new(company_id: Id, name: String) -> Self {
        Company {
            company_id,
            name,
            cards: HashMap::new(),
            balance: 0.0,
            limit: None,
        }
    }

    pub fn add_card(&mut self, card_id: u32, driver_id: u32) {
        self.cards.insert(
            card_id,
            Card {
                card_id,
                driver_id,
                balance: 0.0,
                limit: None,
            },
        );
    }

    pub fn get_card(&self, card_id: u32) -> Option<&Card> {
        self.cards.get(&card_id)
    }

    pub fn set_limit(&mut self, limit: f32) {
        self.limit = Some(limit);
    }

    pub fn check_limit(&self, amount: f32) -> bool {
        match self.limit {
            None => true,
            Some(limit) => limit - self.balance >= amount,
        }
    }

    pub fn register_fill(&mut self, card_id: &Id, amount: f32) -> Result<(), String> {
        if !self.check_limit(amount) {
            return Err("Company limit exceeded".to_string());
        }
        let card = self
            .cards
            .get_mut(card_id)
            .ok_or("Card not fount".to_string())?;
        if !card.check_limit(amount) {
            return Err("Card limit exceeded".to_string());
        }
        self.balance += amount;
        card.register_fill(amount)?;
        Ok(())
    }
}

impl Card {
    pub fn register_fill(&mut self, amount: f32) -> Result<(), String> {
        if !self.check_limit(amount) {
            return Err("Card limit exceeded".to_string());
        }
        self.balance += amount;
        Ok(())
    }

    pub fn set_limit(&mut self, limit: f32) {
        self.limit = Some(limit);
    }

    pub fn check_limit(&self, amount: f32) -> bool {
        match self.limit {
            None => true,
            Some(limit) => limit - self.balance >= amount,
        }
    }
}
