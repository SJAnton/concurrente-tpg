//! # Dispatch module
//! This module's functions contains the logic responsible for
//! processing `Action` and `Message` messages.

use std::fmt::Debug;

use crate::services::{
    common::{
        logger::Logger,
        messages::{Id, Message},
    },
    company::argparse::Action,
    hub::{
        entity::Hub,
        process::{
            get_card_balance, get_cards, get_total_balance, register, request_new_card,
            set_account_limit, set_card_limit,
        },
    },
};
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// Sends a response message over a TCP stream.
pub async fn send_response(writer: &mut (impl AsyncWrite + Unpin + Debug), message: &Message) {
    if let Ok(message_string) = serde_json::to_string(&message) {
        Logger::debug(format!("About to send {}", message_string).as_str());
        match writer
            .write(format!("{}\n", message_string).as_bytes())
            .await
        {
            Ok(n) => Logger::debug(format!("message sent {} {:?}", n, writer).as_str()),
            Err(e) => Logger::error(format!("Could not send message: {:?}", e).as_str()),
        }
    } else {
        Logger::error(format!("Could not serialize response {:?}", message).as_str());
    }
}

/// Processes an incoming message and returns an optional response message.
pub fn process_message(hub: &mut Hub, message: &Message) -> Option<Message> {
    Logger::info(format!("processing message {:?}", message).as_str());

    match message {
        Message::FillProcessed {
            card_id,
            total,
            is_async,
            ..
        } => {
            Logger::info(format!("It's a fill process {:?}", message).as_str());

            Some(process_fill_processed(hub, *card_id, *total, *is_async))
        }
        Message::CompanyRequest { action, .. } => Some(process_company_action(hub, action)),
        _ => {
            Logger::warn("Unhandled message");
            None
        }
    }
}

/// Processes a FillProcessed message and returns the appropriate response message.
fn process_fill_processed(
    hub: &mut Hub,
    card_id: Id,
    total: Option<f32>,
    is_async: bool,
) -> Message {
    if let Some(total) = total {
        // If it's async, the service station already processed the fill request
        // without checking limits.
        // This is an edge case when service station can't communicate with the
        // hub but still needs to work.
        // The company should know that there could eventually be limit issues.
        let check_limit = !is_async;
        match hub.data.process_fill(card_id, total, check_limit) {
            Ok(_) => Message::FillResponseSuccess,
            Err(reason) => Message::FillResponseError { reason },
        }
    } else {
        Message::FillResponseError {
            reason: "Missing total field".to_string(),
        }
    }
}

/// Processes a company action and returns the corresponding response message.
fn process_company_action(hub: &mut Hub, action: &Action) -> Message {
    let message = match action {
        Action::Register(name) => register(&mut hub.data, name),
        Action::RequestNewCard {
            company_id,
            driver_id,
        } => request_new_card(&mut hub.data, *company_id, *driver_id),
        Action::GetCardBalance {
            company_id,
            card_id,
        } => get_card_balance(&mut hub.data, *company_id, *card_id),
        Action::SetAccountLimit { company_id, limit } => {
            set_account_limit(&mut hub.data, *company_id, *limit)
        }
        Action::GetCards { company_id } => get_cards(&mut hub.data, *company_id),
        Action::GetTotalBalance { company_id } => get_total_balance(&mut hub.data, *company_id),
        Action::SetCardLimit {
            company_id,
            card_id,
            limit,
        } => set_card_limit(&mut hub.data, *company_id, *card_id, *limit),
    };

    match message {
        Ok(msg) => msg,
        Err(reason) => Message::CompanyResponseError { reason },
    }
}

#[cfg(test)]
mod tests {

    use crate::services::hub::entity::Hub;

    use super::*;

    fn setup_test_environment() -> Hub {
        Hub::default()
    }

    #[test]
    fn test_process_action_register() {
        let mut hub = setup_test_environment();

        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(&mut hub, &action);

        let company_data = hub.data.companies.clone();
        assert!(company_data.contains_key(&1));
        assert_eq!(company_data.get(&1).unwrap().name, "NewCompany");
    }

    #[test]
    fn test_process_action_request_new_card() {
        let mut hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(&mut hub, &action);

        // Then request card
        let action = Action::RequestNewCard {
            company_id: 1,
            driver_id: 123,
        };
        let _ = process_company_action(&mut hub, &action);

        let company_data = hub.data.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 1);
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.driver_id, 123);
    }

    #[test]
    fn test_process_action_get_card_balance() {
        let mut hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(&mut hub, &action);

        let action = Action::RequestNewCard {
            company_id: 1,
            driver_id: 123,
        };
        let _ = process_company_action(&mut hub, &action);

        // Get card balance
        let card_id = {
            let company_data = hub.data.companies.clone();
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let action = Action::GetCardBalance {
            company_id: 1,
            card_id,
        };
        let _ = process_company_action(&mut hub, &action);

        // Verify card exists
        let company_data = hub.data.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert!(company.cards.contains_key(&card_id));
    }

    #[test]
    fn test_process_action_set_account_limit() {
        let mut hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(&mut hub, &action);

        let action = Action::SetAccountLimit {
            company_id: 1,
            limit: 5000.0,
        };
        let _ = process_company_action(&mut hub, &action);

        let company_data = hub.data.companies.clone();
        assert_eq!(company_data.get(&1).unwrap().limit, Some(5000.0));
    }

    #[test]
    fn test_process_action_get_total_balance() {
        let mut hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(&mut hub, &action);

        let action = Action::RequestNewCard {
            company_id: 1,
            driver_id: 123,
        };
        let _ = process_company_action(&mut hub, &action);

        let action = Action::GetTotalBalance { company_id: 1 };
        let _ = process_company_action(&mut hub, &action);

        // Verify the card exists and balance is 0
        let company_data = hub.data.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }
}
