use crate::services::common::messages::Id;

#[derive(Debug, Clone, Copy)]
pub struct Card {
    pub card_id: Id,
    pub driver_id: Id,
    pub balance: f32,
    pub limit: Option<f32>,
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
