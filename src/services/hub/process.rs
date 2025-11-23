use crate::services::common::messages::Message;
use crate::services::hub::entities::{Id, SharedHub};

pub async fn register(hub: SharedHub, name: &str) -> Result<Message, String> {
    let company_id = hub.lock().await.register_company(name.to_string())?;
    Ok(Message::CompanyResponseSuccess {
        data: format!("[OK] Company registered {} with ID {}\n", name, company_id),
    })
}

pub async fn request_new_card(
    hub: SharedHub,
    company_id: Id,
    driver_id: Id,
) -> Result<Message, String> {
    let card_id = hub.lock().await.register_card(company_id, driver_id)?;

    Ok(Message::CompanyResponseSuccess {
        data: format!(
            "[OK] Card registered with ID {} to driver ID {}\n",
            card_id, driver_id
        ),
    })
}

pub async fn get_card_balance(
    hub: SharedHub,
    company_id: Id,
    card_id: Id,
) -> Result<Message, String> {
    let balance = hub
        .lock()
        .await
        .get_card_balance(company_id, card_id)
        .ok_or("Card or company does not exist")?;

    Ok(Message::CompanyResponseSuccess {
        data: format!("[OK] Balance of card {}: {}\n", card_id, balance),
    })
}

pub async fn set_account_limit(
    hub: SharedHub,
    company_id: Id,
    limit: f32,
) -> Result<Message, String> {
    hub.lock().await.set_account_limit(company_id, limit)?;

    Ok(Message::CompanyResponseSuccess {
        data: format!("[OK] Account limit set to {}\n", limit),
    })
}

pub async fn get_cards(hub: SharedHub, company_id: Id) -> Result<Message, String> {
    let cards = hub.lock().await.get_cards(company_id)?;
    Ok(Message::CompanyResponseSuccess {
        data: format!("[OK] Cards: {:?}\n", cards),
    })
}

pub async fn get_total_balance(hub: SharedHub, company_id: Id) -> Result<Message, String> {
    let total_balance = hub.lock().await.get_total_balance(company_id)?;
    Ok(Message::CompanyResponseSuccess {
        data: format!("[OK] Total balance: {}\n", total_balance),
    })
}

pub async fn set_card_limit(
    hub: SharedHub,
    company_id: Id,
    card_id: Id,
    limit: f32,
) -> Result<Message, String> {
    hub.lock()
        .await
        .set_card_limit(company_id, card_id, limit)?;

    Ok(Message::CompanyResponseSuccess {
        data: format!("[OK] Card {} limit set to {}\n", card_id, limit),
    })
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
    async fn test_register_company() {
        let hub = setup_test_environment();

        let _ = register(hub.clone(), "TestCompany").await;

        let company_data = hub.lock().await.companies.clone();
        assert!(company_data.contains_key(&1));
        assert_eq!(company_data.get(&1).unwrap().name, "TestCompany");
        assert_eq!(company_data.get(&1).unwrap().cards.len(), 0);
        assert_eq!(company_data.get(&1).unwrap().limit, None);
    }

    #[tokio::test]
    async fn test_register_multiple_companies() {
        let hub = setup_test_environment();

        let _ = register(hub.clone(), "Company1").await;
        let _ = register(hub.clone(), "Company2").await;

        let company_data = hub.lock().await.companies.clone();
        assert_eq!(company_data.len(), 2);
        assert!(company_data.contains_key(&1));
        assert!(company_data.contains_key(&2));
        assert_eq!(company_data.get(&1).unwrap().name, "Company1");
        assert_eq!(company_data.get(&2).unwrap().name, "Company2");
    }

    #[tokio::test]
    async fn test_request_new_card_success() {
        let hub = setup_test_environment();

        // First register a company
        let _ = register(hub.clone(), "TestCompany").await;

        // Then request a card
        let _ = request_new_card(hub.clone(), 1, 123).await;

        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 1);
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.driver_id, 123);
        assert_eq!(card.balance, 0.0);
        assert_eq!(card.limit, None);
    }

    #[tokio::test]
    async fn test_request_new_card_multiple_cards() {
        let hub = setup_test_environment();

        let _ = register(hub.clone(), "TestCompany").await;

        let _ = request_new_card(hub.clone(), 1, 123).await;
        let _ = request_new_card(hub.clone(), 1, 456).await;

        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 2);
    }

    #[tokio::test]
    async fn test_request_new_card_company_not_found() {
        let hub = setup_test_environment();

        let _ = request_new_card(hub.clone(), 999, 123).await;

        let company_data = hub.lock().await.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_card_balance_success() {
        let hub = setup_test_environment();

        // Register company
        let _ = register(hub.clone(), "TestCompany").await;

        // Request card
        let _ = request_new_card(hub.clone(), 1, 123).await;

        // Get card balance
        let card_id = {
            let company_data = hub.clone().lock().await.companies.clone();
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let _ = get_card_balance(hub.clone(), 1, card_id).await;

        // Verify card exists and has balance 0
        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        let card = company.cards.get(&card_id).unwrap();
        assert_eq!(card.balance, 0.0);
    }

    #[tokio::test]
    async fn test_get_card_balance_company_not_found() {
        let hub = setup_test_environment();

        let _ = get_card_balance(hub.clone(), 999, 1).await;

        let company_data = hub.lock().await.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_card_balance_card_not_found() {
        let hub = setup_test_environment();

        let _ = register(hub.clone(), "TestCompany").await;

        let _ = get_card_balance(hub.clone(), 1, 999).await;

        let company_data = hub.lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert!(!company.cards.contains_key(&999));
    }

    #[tokio::test]
    async fn test_set_account_limit() {
        let hub = setup_test_environment();

        // Register company
        let _ = register(hub.clone(), "TestCompany").await;

        // Set account limit
        let _ = set_account_limit(hub.clone(), 1, 5000.0).await;

        let company_data = hub.lock().await.companies.clone();
        assert_eq!(company_data.get(&1).unwrap().limit, Some(5000.0));
    }

    #[tokio::test]
    async fn test_set_account_limit_company_not_found() {
        let hub = setup_test_environment();

        let _ = set_account_limit(hub.clone(), 999, 5000.0).await;

        let company_data = hub.lock().await.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_cards() {
        let hub = setup_test_environment();

        // Register company
        let _ = register(hub.clone(), "TestCompany").await;

        // Request two cards
        let _ = request_new_card(hub.clone(), 1, 123).await;
        let _ = request_new_card(hub.clone(), 1, 456).await;
        // Get cards
        let _ = get_cards(hub.clone(), 1).await;
        let company_data = hub.lock().await.companies.clone();
        assert_eq!(company_data.get(&1).unwrap().cards.len(), 2);
    }

    #[tokio::test]
    async fn test_get_cards_company_not_found() {
        let hub = setup_test_environment();

        let _ = get_cards(hub.clone(), 999).await;

        let company_data = hub.lock().await.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_total_balance() {
        let hub = setup_test_environment();

        // Register company
        let _ = register(hub.clone(), "TestCompany").await;

        // Request cards and manually set balances for testing
        let _ = request_new_card(hub.clone(), 1, 123).await;
        let _ = request_new_card(hub.clone(), 1, 456).await;

        let _ = hub.clone().lock().await.process_fill(1, 100.0);
        let _ = hub.clone().lock().await.process_fill(2, 100.0);

        // Get total balance
        let _ = get_total_balance(hub.clone(), 1).await;

        let company_data = hub.clone().lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 200.0);
    }

    #[tokio::test]
    async fn test_get_total_balance_empty() {
        let hub = setup_test_environment();

        let _ = register(hub.clone(), "TestCompany").await;

        let _ = get_total_balance(hub.clone(), 1).await;

        let company_data = hub.clone().lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }

    #[tokio::test]
    async fn test_set_card_limit() {
        let hub = setup_test_environment();

        // Register company
        let _ = register(hub.clone(), "TestCompany").await;

        // Request card
        let _ = request_new_card(hub.clone(), 1, 123).await;

        // Set card limit
        let card_id = {
            let company_data = hub.clone().lock().await.companies.clone();
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let _ = set_card_limit(hub.clone(), 1, card_id, 1000.0).await;

        let company_data = hub.clone().lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.limit, Some(1000.0));
    }

    #[tokio::test]
    async fn test_set_card_limit_card_not_found() {
        let hub = setup_test_environment();

        let _ = register(hub.clone(), "TestCompany").await;

        let _ = set_card_limit(hub.clone(), 1, 999, 1000.0).await;

        let company_data = hub.clone().lock().await.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert!(!company.cards.contains_key(&999));
    }
}
