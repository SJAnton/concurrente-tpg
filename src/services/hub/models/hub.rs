//! # Hub module
//! This module contains the `HubData` struct and its methods.

use std::{collections::HashMap, sync::Arc};

use tokio::sync::Mutex;

use crate::services::{
    common::messages::Id,
    hub::models::{card::Card, company::Company},
};

pub type SharedHubData = Arc<Mutex<HubData>>;

/// Represents the data managed by the hub, including companies and their cards.
/// - companies: all of the companies registered in the hub.
/// - next_acc_id: identification number for the next account to be registered.
/// - next_card_id: identification number for the next card to be registered.
/// - card_company_mapping: map that links a card to its company.
#[derive(Debug, Clone)]
pub struct HubData {
    pub companies: HashMap<Id, Company>,
    next_acc_id: Id,
    next_card_id: Id,
    card_company_mapping: HashMap<Id, Id>,
}

impl Default for HubData {
    fn default() -> Self {
        Self::new()
    }
}

impl HubData {
    /// Creates a new `HubData`.
    pub fn new() -> Self {
        HubData {
            companies: HashMap::new(),
            next_acc_id: 1,
            next_card_id: 1,
            card_company_mapping: HashMap::new(),
        }
    }

    /// Registers a new company and returns its assigned ID.
    pub fn register_company(&mut self, name: String) -> Result<Id, String> {
        let company_id = self.next_acc_id;
        self.next_acc_id += 1;
        self.companies
            .insert(company_id, Company::new(company_id, name));
        Ok(company_id)
    }

    /// Registers a new card for a given company and driver, returning the card ID.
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

    /// Processes a fill transaction for a given card.
    pub fn process_fill(
        &mut self,
        card_id: Id,
        total: f32,
        check_limit: bool,
    ) -> Result<(), String> {
        let company = self
            .get_company_from_card_id(&card_id)
            .ok_or("Card not found")?;
        company.register_fill(&card_id, total, check_limit)?;
        Ok(())
    }

    /// Gets the company that owns a specific card.
    fn get_company_from_card_id(&mut self, card_id: &Id) -> Option<&mut Company> {
        let company_id = self.card_company_mapping.get(card_id)?;
        self.companies.get_mut(company_id)
    }

    /// Retrieves the balance of a specific card for a given company.
    pub fn get_card_balance(&self, company_id: Id, card_id: Id) -> Option<f32> {
        let company = self.companies.get(&company_id)?;
        Some(company.cards.get(&card_id)?.balance)
    }

    /// Sets a spending limit on the company's account.
    pub fn set_account_limit(&mut self, company_id: Id, limit: f32) -> Result<(), String> {
        let company = self
            .companies
            .get_mut(&company_id)
            .ok_or("Company does not exist")?;
        company.set_limit(limit);
        Ok(())
    }

    /// Retrieves all cards associated with a given company.
    pub fn get_cards(&self, company_id: Id) -> Result<HashMap<Id, Card>, String> {
        Ok(self
            .companies
            .get(&company_id)
            .ok_or("Company does not exist")?
            .cards
            .clone())
    }

    /// Retrieves the total balance of a given company.
    pub fn get_total_balance(&self, company_id: Id) -> Result<f32, String> {
        Ok(self
            .companies
            .get(&company_id)
            .ok_or("Company does not exist")?
            .balance)
    }

    /// Sets a spending limit on a specific card for a given company.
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
}
