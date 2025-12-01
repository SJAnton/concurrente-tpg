//! # Processing module
//! This module's functions act as a wrapper by calling the underlying functions
//! and return whether the operation was a success or not, as well as containing
//! the test functions related to said operations.
//!
//! All of the wrapper functions return a `Result<Message, String>` indicating
//! whether the operation was successful or not.

use crate::services::{
    common::messages::{Id, Message},
    hub::models::hub::HubData,
};

/// Registers a new company by calling the hub's company registering function.
pub fn register(hub: &mut HubData, name: &str) -> Result<Message, String> {
    let company_id = hub.register_company(name.to_string())?;
    Ok(Message::CompanyResponseSuccess {
        data: format!("Company registered {} with ID {}\n", name, company_id),
    })
}

/// Registers a new card by calling the hub's card registering function.
pub fn request_new_card(
    hub: &mut HubData,
    company_id: Id,
    driver_id: Id,
) -> Result<Message, String> {
    let card_id = hub.register_card(company_id, driver_id)?;

    Ok(Message::CompanyResponseSuccess {
        data: format!(
            "Card registered with ID {} to driver ID {}\n",
            card_id, driver_id
        ),
    })
}

/// Gets the hub's current balance by calling its function.
pub fn get_card_balance(hub: &mut HubData, company_id: Id, card_id: Id) -> Result<Message, String> {
    let balance = hub
        .get_card_balance(company_id, card_id)
        .ok_or("Card or company does not exist")?;

    Ok(Message::CompanyResponseSuccess {
        data: format!("Balance of card {}: {}\n", card_id, balance),
    })
}

/// Sets an account's limit by calling its hub function.
pub fn set_account_limit(hub: &mut HubData, company_id: Id, limit: f32) -> Result<Message, String> {
    hub.set_account_limit(company_id, limit)?;

    Ok(Message::CompanyResponseSuccess {
        data: format!("Account limit set to {}\n", limit),
    })
}

/// Gets the hub's cards by calling its hub function.
pub fn get_cards(hub: &mut HubData, company_id: Id) -> Result<Message, String> {
    let cards = hub.get_cards(company_id)?;
    Ok(Message::CompanyResponseSuccess {
        data: format!("Cards: {:?}\n", cards),
    })
}

/// Gets the hub's total balance by calling its hub function.
pub fn get_total_balance(hub: &mut HubData, company_id: Id) -> Result<Message, String> {
    let total_balance = hub.get_total_balance(company_id)?;
    Ok(Message::CompanyResponseSuccess {
        data: format!("Total balance: {}\n", total_balance),
    })
}

/// Sets a card's limit by calling its hub function.
pub fn set_card_limit(
    hub: &mut HubData,
    company_id: Id,
    card_id: Id,
    limit: f32,
) -> Result<Message, String> {
    hub.set_card_limit(company_id, card_id, limit)?;

    Ok(Message::CompanyResponseSuccess {
        data: format!("Card {} limit set to {}\n", card_id, limit),
    })
}

#[cfg(test)]
mod tests {

    use super::*;

    fn setup_test_environment() -> HubData {
        HubData::new()
    }

    #[test]
    fn test_register_company() {
        let mut hub = setup_test_environment();

        let _ = register(&mut hub, "TestCompany");

        let company_data = hub.companies.clone();
        assert!(company_data.contains_key(&1));
        assert_eq!(company_data.get(&1).unwrap().name, "TestCompany");
        assert_eq!(company_data.get(&1).unwrap().cards.len(), 0);
        assert_eq!(company_data.get(&1).unwrap().limit, None);
    }

    #[test]
    fn test_register_multiple_companies() {
        let mut hub = setup_test_environment();

        let _ = register(&mut hub, "Company1");
        let _ = register(&mut hub, "Company2");

        let company_data = hub.companies.clone();
        assert_eq!(company_data.len(), 2);
        assert!(company_data.contains_key(&1));
        assert!(company_data.contains_key(&2));
        assert_eq!(company_data.get(&1).unwrap().name, "Company1");
        assert_eq!(company_data.get(&2).unwrap().name, "Company2");
    }

    #[test]
    fn test_request_new_card_success() {
        let mut hub = setup_test_environment();

        // First register a company
        let _ = register(&mut hub, "TestCompany");

        // Then request a card
        let _ = request_new_card(&mut hub, 1, 123);

        let company_data = hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 1);
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.driver_id, 123);
        assert_eq!(card.balance, 0.0);
        assert_eq!(card.limit, None);
    }

    #[test]
    fn test_request_new_card_multiple_cards() {
        let mut hub = setup_test_environment();

        let _ = register(&mut hub, "TestCompany");

        let _ = request_new_card(&mut hub, 1, 123);
        let _ = request_new_card(&mut hub, 1, 456);

        let company_data = hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 2);
    }

    #[test]
    fn test_request_new_card_company_not_found() {
        let mut hub = setup_test_environment();

        let _ = request_new_card(&mut hub, 999, 123);

        let company_data = hub.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[test]
    fn test_get_card_balance_success() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Request card
        let _ = request_new_card(&mut hub, 1, 123);

        // Get card balance
        let card_id = {
            let company_data = &mut hub.companies.clone();
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let _ = get_card_balance(&mut hub, 1, card_id);

        // Verify card exists and has balance 0
        let company_data = hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        let card = company.cards.get(&card_id).unwrap();
        assert_eq!(card.balance, 0.0);
    }

    #[test]
    fn test_get_card_balance_company_not_found() {
        let mut hub = setup_test_environment();

        let _ = get_card_balance(&mut hub, 999, 1);

        let company_data = hub.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[test]
    fn test_get_card_balance_card_not_found() {
        let mut hub = setup_test_environment();

        let _ = register(&mut hub, "TestCompany");

        let _ = get_card_balance(&mut hub, 1, 999);

        let company_data = hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert!(!company.cards.contains_key(&999));
    }

    #[test]
    fn test_set_account_limit() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Set account limit
        let _ = set_account_limit(&mut hub, 1, 5000.0);

        let company_data = hub.companies.clone();
        assert_eq!(company_data.get(&1).unwrap().limit, Some(5000.0));
    }

    #[test]
    fn test_set_account_limit_company_not_found() {
        let mut hub = setup_test_environment();

        let _ = set_account_limit(&mut hub, 999, 5000.0);

        let company_data = hub.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[test]
    fn test_get_cards() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Request two cards
        let _ = request_new_card(&mut hub, 1, 123);
        let _ = request_new_card(&mut hub, 1, 456);
        // Get cards
        let _ = get_cards(&mut hub, 1);
        let company_data = hub.companies.clone();
        assert_eq!(company_data.get(&1).unwrap().cards.len(), 2);
    }

    #[test]
    fn test_get_cards_company_not_found() {
        let mut hub = setup_test_environment();

        let _ = get_cards(&mut hub, 999);

        let company_data = hub.companies.clone();
        assert!(!company_data.contains_key(&999));
    }

    #[test]
    fn test_get_total_balance() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Request cards and manually set balances for testing
        let _ = request_new_card(&mut hub, 1, 123);
        let _ = request_new_card(&mut hub, 1, 456);

        let _ = &mut hub.process_fill(1, 100.0, true);
        let _ = &mut hub.process_fill(2, 100.0, true);

        // Get total balance
        let _ = get_total_balance(&mut hub, 1);

        let company_data = &mut hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 200.0);
    }

    #[test]
    fn test_when_limit_is_exceded_the_balance_is_unchanged() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Request cards and manually set balances for testing
        let _ = request_new_card(&mut hub, 1, 123);
        let _ = set_account_limit(&mut hub, 1, 30.0);
        let _ = &mut hub.process_fill(1, 100.0, true);

        // Get total balance
        let _ = get_total_balance(&mut hub, 1);

        let company_data = &mut hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }

    #[test]
    fn test_when_limit_is_exceded_but_not_checking_the_limit_the_balance_is_changed() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Request cards and manually set balances for testing
        let _ = request_new_card(&mut hub, 1, 123);
        let _ = set_account_limit(&mut hub, 1, 30.0);
        let _ = &mut hub.process_fill(1, 100.0, false);

        // Get total balance
        let _ = get_total_balance(&mut hub, 1);

        let company_data = &mut hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 100.0);
    }

    #[test]
    fn test_get_total_balance_empty() {
        let mut hub = setup_test_environment();

        let _ = register(&mut hub, "TestCompany");

        let _ = get_total_balance(&mut hub, 1);

        let company_data = &mut hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }

    #[test]
    fn test_set_card_limit() {
        let mut hub = setup_test_environment();

        // Register company
        let _ = register(&mut hub, "TestCompany");

        // Request card
        let _ = request_new_card(&mut hub, 1, 123);

        // Set card limit
        let card_id = {
            let company_data = &mut hub.companies.clone();
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let _ = set_card_limit(&mut hub, 1, card_id, 1000.0);

        let company_data = &mut hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.limit, Some(1000.0));
    }

    #[test]
    fn test_set_card_limit_card_not_found() {
        let mut hub = setup_test_environment();

        let _ = register(&mut hub, "TestCompany");

        let _ = set_card_limit(&mut hub, 1, 999, 1000.0);

        let company_data = &mut hub.companies.clone();
        let company = company_data.get(&1).unwrap();
        assert!(!company.cards.contains_key(&999));
    }
}
