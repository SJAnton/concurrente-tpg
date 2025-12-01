//! # Argument parsing module
//! This module contains the argument parsing function
//! and the struct `Cli`, composed of the values it returns.

use serde::{Deserialize, Serialize};

use std::error::Error;

use crate::services::common::messages::Id;

/// Command-line interface configuration for the `Company` service.
/// - server: the hub's address.
/// - company_id: identification number of the company.
/// - action: the action to be done in the hub.
#[derive(Debug)]
pub struct Cli {
    pub server: String,
    // Can be None before registration
    pub company_id: Option<Id>,
    pub action: Action,
}

/// Enum containing all of the types an `Action` can be.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq)]
#[serde(tag = "type", content = "data")]
pub enum Action {
    Register(String),
    RequestNewCard {
        company_id: Id,
        driver_id: Id,
    },
    GetCardBalance {
        company_id: Id,
        card_id: Id,
    },
    SetAccountLimit {
        company_id: Id,
        limit: f32,
    },
    SetCardLimit {
        company_id: Id,
        card_id: Id,
        limit: f32,
    },
    GetCards {
        company_id: Id,
    },
    GetTotalBalance {
        company_id: Id,
    },
}

/// Returns an `Action` made from the action written as an argument.
fn get_actions(
    company_id: Option<Id>,
    action: String,
    args: &mut impl Iterator<Item = String>,
) -> Result<Action, String> {
    let company_id = company_id.ok_or("company_id required for operation");
    match action.as_str() {
        "Register" => Ok(Action::Register(
            args.next()
                .ok_or("Required name arg".to_string())?
                .to_string(),
        )),
        "RequestNewCard" => Ok(Action::RequestNewCard {
            company_id: company_id?,
            driver_id: args
                .next()
                .and_then(|a| a.parse::<Id>().ok())
                .ok_or("Required driver_id arg".to_string())?,
        }),
        "GetCardBalance" => Ok(Action::GetCardBalance {
            company_id: company_id?,
            card_id: args
                .next()
                .and_then(|a| a.parse::<Id>().ok())
                .ok_or("Required card_id arg".to_string())?,
        }),
        "SetAccountLimit" => Ok(Action::SetAccountLimit {
            company_id: company_id?,
            limit: args
                .next()
                .and_then(|a| a.parse::<f32>().ok())
                .ok_or("Required limit arg".to_string())?,
        }),
        "GetCards" => Ok(Action::GetCards {
            company_id: company_id?,
        }),
        "GetTotalBalance" => Ok(Action::GetTotalBalance {
            company_id: company_id?,
        }),
        "SetCardLimit" => Ok(Action::SetCardLimit {
            company_id: company_id?,
            card_id: args
                .next()
                .and_then(|a| a.parse::<Id>().ok())
                .ok_or("Required card_id arg".to_string())?,
            limit: args
                .next()
                .and_then(|a| a.parse::<f32>().ok())
                .ok_or("Required limit arg".to_string())?,
        }),
        _ => Err(format!("Unknown action: {}", action)),
    }
}

/// Parses command-line arguments and returns a `Cli` struct.
pub fn parse_args() -> Result<Cli, Box<dyn Error>> {
    let mut server = None;
    let mut company_id = None;
    let mut args = std::env::args().skip(1);

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--hub-server" => {
                server = args.next();
            }
            "--company-id" => {
                company_id = args.next().and_then(|s| s.parse::<Id>().ok());
            }
            _ => {}
        }
    }

    let mut action = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        if arg.as_str() == "--action" {
            let action_name = args.next().ok_or("Incomplete --action")?;
            action = Some(get_actions(company_id, action_name.clone(), &mut args)?);
        }
    }
    Ok(Cli {
        server: server.ok_or("Missing --hub-server")?.to_string(),
        company_id,
        action: action.ok_or("Missing --action")?,
    })
}
