use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;

use crate::services::{
    common::logger::Logger,
    hub::serve::{is_leader_alive, send_to_successor},
};

pub type Id = u32;
pub type SharedHub = Arc<Mutex<Hub>>;

#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub enum RingMessage {
    Election {
        sender_id: u64,
        highest_id: u64,
        highest_id_addr: String,
    },
    Coordinator {
        sender_id: u64,
        leader_id: u64,
        leader_addr: String,
    },
    RequestLeader {
        requester_addr: String,
    },
    RequestLeaderResponse {
        leader_addr: Option<String>,
    },
    Ping,
}

#[derive(Debug)]
pub struct Hub {
    pub companies: HashMap<Id, Company>,
    next_acc_id: Id,
    next_card_id: Id,
    card_company_mapping: HashMap<Id, Id>,

    id: u64,
    addr: String,
    hubs: Vec<String>,
    in_election: bool,
    leader_addr: Option<String>,
    pub is_leader: bool,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new(1, "0.0.0.1:8080".to_string(), Vec::new())
    }
}

impl Hub {
    pub fn new(id: u64, addr: String, hubs: Vec<String>) -> Self {
        Self {
            // TODO: These should be read from file if previous cards exist
            companies: HashMap::new(),
            card_company_mapping: HashMap::new(),
            next_acc_id: 1,
            next_card_id: 1,

            id: id,
            addr: addr,
            hubs: hubs,
            in_election: false,
            leader_addr: None,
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

    pub async fn get_leader(&mut self) {
        Logger::info("Sending message to successor to get the leader's IP address...");
        let found_successor = send_to_successor(
            &self.hubs,
            RingMessage::RequestLeader {
                requester_addr: self.addr.clone(),
            },
        )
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
        let found_successor = send_to_successor(
            &self.hubs,
            RingMessage::Election {
                sender_id: self.id,
                highest_id: self.id,
                highest_id_addr: self.addr.clone(),
            },
        )
        .await;
        if found_successor {
            return;
        }
        self.is_leader = true;
        self.leader_addr = Some(self.addr.clone());
        self.in_election = false;
        Logger::info(format!("New leader ID: {}", self.id).as_str());
    }

    pub async fn handle_leader_election(&mut self, msg: RingMessage) {
        match msg {
            RingMessage::Election {
                sender_id,
                mut highest_id,
                mut highest_id_addr,
            } => {
                if self.id == sender_id {
                    send_to_successor(
                        &self.hubs,
                        RingMessage::Coordinator {
                            sender_id: self.id,
                            leader_id: highest_id,
                            leader_addr: highest_id_addr,
                        },
                    )
                    .await;
                    return;
                } else if self.id > highest_id {
                    highest_id = self.id;
                    highest_id_addr = self.addr.clone();
                }
                send_to_successor(
                    &self.hubs,
                    RingMessage::Election {
                        sender_id,
                        highest_id,
                        highest_id_addr,
                    },
                )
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
                send_to_successor(
                    &self.hubs,
                    RingMessage::Coordinator {
                        sender_id,
                        leader_id,
                        leader_addr,
                    },
                )
                .await;
            }
            RingMessage::RequestLeader { requester_addr } => {
                send_to_successor(
                    &vec![requester_addr],
                    RingMessage::RequestLeaderResponse {
                        leader_addr: self.leader_addr.clone(),
                    },
                )
                .await;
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
            _ => return,
        }
    }

    pub async fn ping_leader(&mut self) {
        let leader_addr = match &self.leader_addr {
            Some(addr) => addr.clone(),
            None => return,
        };
        if self.in_election || self.is_leader {
            return;
        }
        Logger::debug("Checking if leader is active...");
        if !is_leader_alive(leader_addr.clone()).await {
            Logger::info(
                format!("Leader at {} is down, starting election...", leader_addr).as_str(),
            );
            self.start_leader_election().await;
            return;
        }
        Logger::info(format!("Leader at {} is active", leader_addr).as_str());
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
    #[allow(dead_code)]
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
