//! # Card module
//! This module contains the `Card` struct and its methods.

use crate::services::common::messages::Id;

/// Represents a card used by drivers for transactions.
/// - card_id: identification number of the card.
/// - driver_id: identification number of the driver that owns the card.
/// - balance: the card's current balance.
/// - limit: the value which the card cannot surpass.
#[derive(Debug, Clone, Copy)]
pub struct Card {
    pub card_id: Id,
    pub driver_id: Id,
    pub balance: f32,
    pub limit: Option<f32>,
}

impl Card {
    /// Registers a fill transaction on the card, updating its balance.
    pub fn register_fill(&mut self, amount: f32) -> Result<(), String> {
        if !self.check_limit(amount) {
            return Err("Card limit exceeded".to_string());
        }
        self.balance += amount;
        Ok(())
    }

    /// Sets a spending limit on the card.
    pub fn set_limit(&mut self, limit: f32) {
        self.limit = Some(limit);
    }

    /// Checks if a transaction amount exceeds the card's limit.
    pub fn check_limit(&self, amount: f32) -> bool {
        match self.limit {
            None => true,
            Some(limit) => limit - self.balance >= amount,
        }
    }
}
