use serde::{Deserialize, Serialize};

use crate::services::company::argparse::Action;

pub type Id = u32;

// Protocol messages: JSON encoded.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum Message {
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
        is_async: bool,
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

/// Messages used in the two-phase commit protocol
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum Transaction {
    Prepare { message: Message },
    PrepareAck,
    Abort,
    Commit,
}

/// Messages used in the ring-based leader election protocol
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
