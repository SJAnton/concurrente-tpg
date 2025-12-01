//! # Company module
//! This module contains the `Company` struct and its methods.

use std::collections::HashMap;

use crate::services::{common::messages::Id, hub::models::card::Card};

/// Represents a company that manages multiple cards and their transactions.
/// - name: the company's name.
/// - company_id: identification number of the company.
/// - cards: all of the cards emitted for the company.
/// - balance: the company's total balance.
/// - limit: the value which the cards belonging to the company cannot surpass.
#[derive(Debug, Clone)]
pub struct Company {
    pub name: String,
    pub company_id: Id,
    pub cards: HashMap<Id, Card>,
    pub balance: f32,
    pub limit: Option<f32>,
}

impl Company {
    /// Creates a new `Company`.
    pub fn new(company_id: Id, name: String) -> Self {
        Company {
            company_id,
            name,
            cards: HashMap::new(),
            balance: 0.0,
            limit: None,
        }
    }

    /// Adds a new card to the company's collection of cards.
    pub fn add_card(&mut self, card_id: Id, driver_id: Id) {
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
    /// Retrieves a card by its ID.
    pub fn get_card(&self, card_id: Id) -> Option<&Card> {
        self.cards.get(&card_id)
    }

    /// Sets a spending limit on the company.
    pub fn set_limit(&mut self, limit: f32) {
        self.limit = Some(limit);
    }

    /// Checks if a transaction amount exceeds the company's limit.
    pub fn check_limit(&self, amount: f32) -> bool {
        match self.limit {
            None => true,
            Some(limit) => limit - self.balance >= amount,
        }
    }

    /// Registers a fill transaction, updating both the company's and the card's balances.
    pub fn register_fill(
        &mut self,
        card_id: &Id,
        amount: f32,
        check_limit: bool,
    ) -> Result<(), String> {
        if check_limit && !self.check_limit(amount) {
            return Err("Company limit exceeded".to_string());
        }
        let card = self
            .cards
            .get_mut(card_id)
            .ok_or("Card not fount".to_string())?;
        if check_limit && !card.check_limit(amount) {
            return Err("Card limit exceeded".to_string());
        }
        self.balance += amount;
        card.register_fill(amount)?;
        Ok(())
    }
}
