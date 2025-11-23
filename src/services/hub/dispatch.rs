use crate::services::{
    common::{logger::Logger, messages::Message},
    company::argparse::Action,
    hub::{
        entities::SharedHub,
        process::{
            get_card_balance, get_cards, get_total_balance, register, request_new_card,
            set_account_limit, set_card_limit,
        },
    },
};
use tokio::{io::AsyncWriteExt, net::tcp::WriteHalf};

pub async fn process_message(message: &Message, writer: &mut WriteHalf<'_>, hub: SharedHub) {
    Logger::info(format!("processing Message {:?}", message).as_str());
    match message {
        Message::FillProcessed { card_id, total, .. } => {
            if let Some(total) = total {
                let response_msg = match hub.lock().await.process_fill(*card_id, *total) {
                    Ok(_) => {
                        Logger::debug("Ok processing");
                        Message::FillResponseSuccess
                    }
                    Err(reason) => {
                        Logger::error(format!("processing {}", reason).as_str());
                        Message::FillResponseError { reason }
                    }
                };
                if let Ok(message_string) = serde_json::to_string(&response_msg) {
                    Logger::debug(format!("About to send {}", message_string).as_str());
                    let _ = writer
                        .write(format!("{}\n", message_string).as_bytes())
                        .await;
                }
            } else {
                Logger::error(format!("missing total {:?}", message).as_str());
            }
        }
        Message::CompanyRequest { action, .. } => {
            let response_msg = process_company_action(hub.clone(), action).await;
            // TODO: Send with frame
            match serde_json::to_string(&response_msg) {
                Ok(message_string) => {
                    let _ = writer
                        .write(format!("{}\n", message_string).as_bytes())
                        .await;
                }
                Err(e) => Logger::error(format!("Could not serialize response {}", e).as_str()),
            }
        }
        _ => Logger::warn("Unhandled message"),
    }
}

pub async fn process_company_action(hub: SharedHub, action: &Action) -> Message {
    let message = match action {
        Action::Register(name) => register(hub, name).await,
        Action::RequestNewCard {
            company_id,
            driver_id,
        } => request_new_card(hub, *company_id, *driver_id).await,
        Action::GetCardBalance {
            company_id,
            card_id,
        } => get_card_balance(hub, *company_id, *card_id).await,
        Action::SetAccountLimit { company_id, limit } => {
            set_account_limit(hub, *company_id, *limit).await
        }
        Action::GetCards { company_id } => get_cards(hub, *company_id).await,
        Action::GetTotalBalance { company_id } => get_total_balance(hub, *company_id).await,
        Action::SetCardLimit {
            company_id,
            card_id,
            limit,
        } => set_card_limit(hub, *company_id, *card_id, *limit).await,
    };

    match message {
        Ok(msg) => msg,
        Err(reason) => Message::CompanyResponseError { reason },
    }
}

#[cfg(test)]
mod tests {

    use crate::services::hub::entities::Hub;

    use super::*;
    use std::sync::Arc;
    use tokio::sync::Mutex;

    fn setup_test_environment() -> SharedHub {
        Arc::new(Mutex::new(Hub::default()))
    }

    #[tokio::test]
    async fn test_process_action_register() {
        let hub = setup_test_environment();

        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(hub.clone(), &action).await;

        let company_data = hub.lock().await.companies.clone();
        assert!(company_data.contains_key(&1));
        assert_eq!(company_data.get(&1).unwrap().name, "NewCompany");
    }

    #[tokio::test]
    async fn test_process_action_request_new_card() {
        let hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(hub.clone(), &action).await;

        // Then request card
        let action = Action::RequestNewCard {
            company_id: 1,
            driver_id: 123,
        };
        let _ = process_company_action(hub.clone(), &action).await;

        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 1);
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.driver_id, 123);
    }

    #[tokio::test]
    async fn test_process_action_get_card_balance() {
        let hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(hub.clone(), &action).await;

        let action = Action::RequestNewCard {
            company_id: 1,
            driver_id: 123,
        };
        let _ = process_company_action(hub.clone(), &action).await;

        // Get card balance
        let card_id = {
            let company_data = hub.lock().await.companies.clone();
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let action = Action::GetCardBalance {
            company_id: 1,
            card_id,
        };
        let _ = process_company_action(hub.clone(), &action).await;

        // Verify card exists
        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert!(company.cards.contains_key(&card_id));
    }

    #[tokio::test]
    async fn test_process_action_set_account_limit() {
        let hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(hub.clone(), &action).await;

        let action = Action::SetAccountLimit {
            company_id: 1,
            limit: 5000.0,
        };
        let _ = process_company_action(hub.clone(), &action).await;

        let company_data = hub.lock().await.companies.clone();
        assert_eq!(company_data.get(&1).unwrap().limit, Some(5000.0));
    }

    #[tokio::test]
    async fn test_process_action_get_total_balance() {
        let hub = setup_test_environment();

        // Register first
        let action = Action::Register("NewCompany".to_string());
        let _ = process_company_action(hub.clone(), &action).await;

        let action = Action::RequestNewCard {
            company_id: 1,
            driver_id: 123,
        };
        let _ = process_company_action(hub.clone(), &action).await;

        let action = Action::GetTotalBalance { company_id: 1 };
        let _ = process_company_action(hub.clone(), &action).await;

        // Verify the card exists and balance is 0
        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }
}
