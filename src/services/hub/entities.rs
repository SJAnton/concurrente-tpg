use std::{collections::HashMap, sync::Arc};

use tokio::sync::Mutex;

pub type Id = u32;
pub type SharedHub = Arc<Mutex<Hub>>;

#[derive(Debug)]
pub struct Hub {
    pub companies: HashMap<Id, Company>,
    next_acc_id: Id,
    next_card_id: Id,
    card_company_mapping: HashMap<Id, Id>,
}

impl Default for Hub {
    fn default() -> Self {
        Self::new()
    }
}

impl Hub {
    pub fn new() -> Self {
        Self {
            // TODO: These should be read from file if previous cards exist
            companies: HashMap::new(),
            card_company_mapping: HashMap::new(),
            next_acc_id: 1,
            next_card_id: 1,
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
        let card_id = self.next_card_id;

        self.next_card_id += 1;
        let company = self
            .companies
            .get_mut(&company_id)
            .ok_or("Company Id not registered")?;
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
        company.limit = limit;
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
        card.limit = limit;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Card {
    #[allow(dead_code)]
    card_id: Id,
    pub driver_id: Id,
    pub balance: f32,
    // TODO: This should be an Option
    pub limit: f32,
}

#[derive(Debug, Clone)]
pub struct Company {
    #[allow(dead_code)]
    pub name: String,
    pub company_id: Id,
    pub cards: HashMap<Id, Card>,
    pub balance: f32,
    // TODO: This should be an Option
    pub limit: f32,
}

impl Company {
    pub fn new(company_id: Id, name: String) -> Self {
        Company {
            company_id,
            name,
            cards: HashMap::new(),
            balance: 0.0,
            limit: 0.0,
        }
    }

    pub fn add_card(&mut self, card_id: u32, driver_id: u32) {
        self.cards.insert(
            card_id,
            Card {
                card_id,
                driver_id,
                balance: 0.0,
                limit: 0.0,
            },
        );
    }

    pub fn get_card(&self, card_id: u32) -> Option<&Card> {
        self.cards.get(&card_id)
    }

    pub fn check_limit(&self, amount: f32) -> bool {
        self.limit == 0.0 || self.limit - self.balance >= amount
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

    pub fn check_limit(&self, amount: f32) -> bool {
        self.limit == 0.0 || self.limit - self.balance >= amount
    }
}
