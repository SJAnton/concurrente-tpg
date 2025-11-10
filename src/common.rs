use serde::{Deserialize, Serialize};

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
    Fill {
        card_id: u64,
        liters: f64,
    },
    FillResponse {
        success: bool,
        price: Option<f64>,
        amount: Option<f64>,
        total: Option<f64>,
        currency: Option<String>,
        reason: Option<String>,
    },

    SaleRecord(SaleRecord),
    StationBatch(StationBatch),
}
