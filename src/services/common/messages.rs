use serde::{Deserialize, Serialize};

use crate::services::{company::argparse::Action, hub::entities::Id};

/// Registro de una venta individual generada por un surtidor.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct SaleRecord {
    pub sale_id: u128,
    pub pump_id: u64,
    pub station_id: u64,
    pub vehicle_id: u64,
    pub liters: f64,
    pub price_per_liter: f64,
    pub timestamp: u64,
}

/// Batch de ventas agrupadas por una estación.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
pub struct StationBatch {
    pub station_id: u64,
    pub sales: Vec<SaleRecord>,
}

// Protocol messages: JSON encoded and length-prefixed on the wire.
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
    SaleRecord(SaleRecord),
    StationBatch(StationBatch),
}
