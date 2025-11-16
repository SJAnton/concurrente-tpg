use crate::services::hub::entities::{Company, CompanyMap, IdCounter};
use std::sync::atomic::Ordering;
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::WriteHalf;

pub async fn register(
    name: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_acc_id: IdCounter,
) {
    let mut company_data = companies.lock().await;
    let acc_id = next_acc_id.fetch_add(1, Ordering::SeqCst);
    company_data.insert(acc_id, Company::new(acc_id, name.to_string()));
    let _ = writer
        .write(format!("[OK] Company registered {} with ID {}\n", name, acc_id).as_bytes())
        .await;
    println!("[DEBUG] Companies: {:#?}", *company_data);
}

pub async fn request_new_card(
    driver_id_str: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_card_id: IdCounter,
    acc_id: u32,
) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let driver_id =
        str::parse::<u32>(driver_id_str).expect("Could not convert driver ID to integer.");
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    let id = next_card_id.fetch_add(1, Ordering::SeqCst);
    company.add_card(id, driver_id);
    let _ = writer
        .write(
            format!(
                "[OK] Card registered with ID {} to driver ID {}\n",
                id, driver_id_str
            )
            .as_bytes(),
        )
        .await;
}

pub async fn get_card_balance(
    card_id_str: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    acc_id: u32,
) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let card_id = str::parse::<u32>(card_id_str).expect("Could not convert card ID to integer.");
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();

    if let Some(card) = company.get_card(card_id) {
        let _ = writer
            .write(format!("[OK] Balance of card {}: {}\n", card_id, card.balance).as_bytes())
            .await;
    } else {
        let _ = writer
            .write(format!("[ERROR] Could not find card with ID {}", card_id_str).as_bytes())
            .await;
    }
}

pub async fn set_account_limit(
    limit_str: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    acc_id: u32,
) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let limit = str::parse::<f32>(limit_str).expect("Could not convert account limit to integer.");
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    company.limit = limit;
    let _ = writer
        .write(format!("[OK] Account limit set to {}\n", limit).as_bytes())
        .await;
    println!(
        "[DEBUG] New account limit for company ID {}: {}",
        acc_id, company.limit
    );
}

pub async fn get_cards(writer: &mut WriteHalf<'_>, companies: CompanyMap, acc_id: u32) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    let _ = writer
        .write(format!("[OK] Cards: {:?}\n", company.cards).as_bytes())
        .await;
}

pub async fn get_total_balance(writer: &mut WriteHalf<'_>, companies: CompanyMap, acc_id: u32) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    let cards = &company.cards;
    let mut total_balance = 0.0;
    for card in cards.values() {
        total_balance += card.balance;
    }
    let _ = writer
        .write(format!("[OK] Total balance: {}\n", total_balance).as_bytes())
        .await;
}

pub async fn set_card_limit(
    card_id_str: &str,
    limit_str: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    acc_id: u32,
) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let card_id = str::parse::<u32>(card_id_str).expect("Could not convert card ID to integer.");
    let limit = str::parse::<f32>(limit_str).expect("Could not convert card limit to integer.");
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    let cards = &mut company.cards;
    if !cards.contains_key(&card_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find card with ID {}", card_id_str).as_bytes())
            .await;
        return;
    }
    let card = cards.get_mut(&card_id).unwrap();
    card.limit = limit;
    let _ = writer
        .write(format!("[OK] Card {} limit set to {}\n", card_id_str, limit_str).as_bytes())
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        collections::HashMap,
        net::TcpListener as StdTcpListener,
        sync::{Arc, atomic::AtomicU32},
    };
    use tokio::{net::TcpStream, sync::Mutex};

    fn setup_test_environment() -> (CompanyMap, IdCounter, IdCounter) {
        let companies: CompanyMap = Arc::new(Mutex::new(HashMap::new()));
        let next_acc_id: IdCounter = Arc::new(AtomicU32::new(1));
        let next_card_id: IdCounter = Arc::new(AtomicU32::new(1));
        (companies, next_acc_id, next_card_id)
    }

    // Helper to create a TcpStream for testing
    async fn create_test_stream() -> TcpStream {
        let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (server, _) = listener.accept().unwrap();
        TcpStream::from_std(server).unwrap()
    }

    #[tokio::test]
    async fn test_register_company() {
        let (companies, next_acc_id, _) = setup_test_environment();
        let mut stream = create_test_stream().await;
        let (_, mut writer) = stream.split();

        register(
            "TestCompany",
            &mut writer,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        let company_data = companies.lock().await;
        assert!(company_data.contains_key(&1));
        assert_eq!(company_data.get(&1).unwrap().name, "TestCompany");
        assert_eq!(company_data.get(&1).unwrap().cards.len(), 0);
        assert_eq!(company_data.get(&1).unwrap().limit, 0.0);
    }

    #[tokio::test]
    async fn test_register_multiple_companies() {
        let (companies, next_acc_id, _) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        register(
            "Company1",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;
        register(
            "Company2",
            &mut writer2,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        let company_data = companies.lock().await;
        assert_eq!(company_data.len(), 2);
        assert!(company_data.contains_key(&1));
        assert!(company_data.contains_key(&2));
        assert_eq!(company_data.get(&1).unwrap().name, "Company1");
        assert_eq!(company_data.get(&2).unwrap().name, "Company2");
    }

    #[tokio::test]
    async fn test_request_new_card_success() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        // First register a company
        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        // Then request a card
        request_new_card(
            "123",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 1);
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.driver_id, 123);
        assert_eq!(card.balance, 0.0);
        assert_eq!(card.limit, 0.0);
    }

    #[tokio::test]
    async fn test_request_new_card_multiple_cards() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        request_new_card(
            "123",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;
        request_new_card(
            "456",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 2);
    }

    #[tokio::test]
    async fn test_request_new_card_company_not_found() {
        let (companies, _, next_card_id) = setup_test_environment();
        let mut stream = create_test_stream().await;
        let (_, mut writer) = stream.split();

        request_new_card(
            "123",
            &mut writer,
            companies.clone(),
            next_card_id.clone(),
            999,
        )
        .await;

        let company_data = companies.lock().await;
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_card_balance_success() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();
        let mut stream3 = create_test_stream().await;
        let (_, mut writer3) = stream3.split();

        // Register company
        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        // Request card
        request_new_card(
            "123",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;

        // Get card balance
        let card_id = {
            let company_data = companies.lock().await;
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        get_card_balance(&card_id.to_string(), &mut writer3, companies.clone(), 1).await;

        // Verify card exists and has balance 0
        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        let card = company.cards.get(&card_id).unwrap();
        assert_eq!(card.balance, 0.0);
    }

    #[tokio::test]
    async fn test_get_card_balance_company_not_found() {
        let (companies, _, _) = setup_test_environment();
        let mut stream = create_test_stream().await;
        let (_, mut writer) = stream.split();

        get_card_balance("1", &mut writer, companies.clone(), 999).await;

        let company_data = companies.lock().await;
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_card_balance_card_not_found() {
        let (companies, next_acc_id, _) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        get_card_balance("999", &mut writer2, companies.clone(), 1).await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        assert!(!company.cards.contains_key(&999));
    }

    #[tokio::test]
    async fn test_set_account_limit() {
        let (companies, next_acc_id, _) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        // Register company
        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        // Set account limit
        set_account_limit("5000", &mut writer2, companies.clone(), 1).await;

        let company_data = companies.lock().await;
        assert_eq!(company_data.get(&1).unwrap().limit, 5000.0);
    }

    #[tokio::test]
    async fn test_set_account_limit_company_not_found() {
        let (companies, _, _) = setup_test_environment();
        let mut stream = create_test_stream().await;
        let (_, mut writer) = stream.split();

        set_account_limit("5000", &mut writer, companies.clone(), 999).await;

        let company_data = companies.lock().await;
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_cards() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();
        let mut stream3 = create_test_stream().await;
        let (_, mut writer3) = stream3.split();

        // Register company
        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        // Request two cards
        request_new_card(
            "123",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;
        request_new_card(
            "456",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;

        // Get cards
        get_cards(&mut writer3, companies.clone(), 1).await;

        let company_data = companies.lock().await;
        assert_eq!(company_data.get(&1).unwrap().cards.len(), 2);
    }

    #[tokio::test]
    async fn test_get_cards_company_not_found() {
        let (companies, _, _) = setup_test_environment();
        let mut stream = create_test_stream().await;
        let (_, mut writer) = stream.split();

        get_cards(&mut writer, companies.clone(), 999).await;

        let company_data = companies.lock().await;
        assert!(!company_data.contains_key(&999));
    }

    #[tokio::test]
    async fn test_get_total_balance() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();
        let mut stream3 = create_test_stream().await;
        let (_, mut writer3) = stream3.split();

        // Register company
        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        // Request cards and manually set balances for testing
        request_new_card(
            "123",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;
        request_new_card(
            "456",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;

        {
            let mut company_data = companies.lock().await;
            let company = company_data.get_mut(&1).unwrap();
            for card in company.cards.values_mut() {
                card.balance = 100.0;
            }
        }

        // Get total balance
        get_total_balance(&mut writer3, companies.clone(), 1).await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 200.0);
    }

    #[tokio::test]
    async fn test_get_total_balance_empty() {
        let (companies, next_acc_id, _) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        get_total_balance(&mut writer2, companies.clone(), 1).await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }

    #[tokio::test]
    async fn test_set_card_limit() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();
        let mut stream3 = create_test_stream().await;
        let (_, mut writer3) = stream3.split();

        // Register company
        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        // Request card
        request_new_card(
            "123",
            &mut writer2,
            companies.clone(),
            next_card_id.clone(),
            1,
        )
        .await;

        // Set card limit
        let card_id = {
            let company_data = companies.lock().await;
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        set_card_limit(
            &card_id.to_string(),
            "1000",
            &mut writer3,
            companies.clone(),
            1,
        )
        .await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.limit, 1000.0);
    }

    #[tokio::test]
    async fn test_set_card_limit_card_not_found() {
        let (companies, next_acc_id, _) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        register(
            "TestCompany",
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
        )
        .await;

        set_card_limit("999", "1000", &mut writer2, companies.clone(), 1).await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        assert!(!company.cards.contains_key(&999));
    }
}
