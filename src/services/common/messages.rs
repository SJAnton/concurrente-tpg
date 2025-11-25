use serde::{Deserialize, Serialize};

use crate::services::{company::argparse::Action, hub::entities::Id};

// Protocol messages: JSON encoded.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum Message {
    // Health
    Health,
    HealthAck,

    // Dispenser/driver actions
    FillRequest {
        card_id: u32,
        amount: f32,
    },
    FillResponse {
        card_id: u32,
        price: Option<f32>,
        amount: Option<f32>,
        currency: Option<String>,
    },
    FillProcessed {
        card_id: u32,
        price: Option<f32>,
        amount: Option<f32>,
        total: Option<f32>,
        currency: Option<String>,
    },
    FillResponseSuccess,
    FillResponseError {
        reason: String,
    },
    CompanyRequest {
        company_id: Option<Id>,
        action: Action,
    },
    CompanyResponseSuccess {
        data: String,
    },
    CompanyResponseError {
        reason: String,
    },
    Unprocessed {
        reason: String,
    },
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum Transaction {
    Prepare { message: Message },
    PrepareAck,
    Abort,
    Commit,
}
