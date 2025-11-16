use std::sync::Arc;

use crate::services::{
    common::messages::Message,
    hub::{
        entities::{CompanyMap, Hub, IdCounter},
        process::{
            get_card_balance, get_cards, get_total_balance, register, request_new_card,
            set_account_limit, set_card_limit,
        },
    },
};
use tokio::{io::AsyncWriteExt, net::tcp::WriteHalf, sync::Mutex};

pub async fn process_message(message: &Message, writer: &mut WriteHalf<'_>, hub: Arc<Mutex<Hub>>) {
    println!("INFO: processing Message {:?}", message);
    match message {
        Message::FillProcessed { card_id, total, .. } => {
            if let Some(total) = total {
                let response_msg = match hub.lock().await.process_fill(*card_id, *total) {
                    Ok(_) => {
                        println!("DEBUG: Ok processing");
                        Message::FillSuccess
                    }
                    Err(reason) => {
                        println!("ERROR: processing {}", reason);
                        Message::FillError { reason }
                    }
                };
                if let Ok(message_string) = serde_json::to_string(&response_msg) {
                    println!("About to send {}", message_string);
                    let _ = writer
                        .write(format!("{}\n", message_string).as_bytes())
                        .await;
                }
            } else {
                println!("ERROR: missing total {:?}", message);
            }
        }
        _ => {
            println!("WARN: Unhandled message")
        }
    }
}
pub async fn process_company_action(
    actions: &[&str],
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_acc_id: IdCounter,
    next_card_id: IdCounter,
) {
    let action = actions[2];
    let acc_id = str::parse::<u32>(actions[1]).expect("Could not convert ID to integer.");

    match action {
        "Register" => register(actions[3], writer, companies, next_acc_id).await,
        "RequestNewCard" => {
            request_new_card(actions[3], writer, companies, next_card_id, acc_id).await
        }
        "GetCardBalance" => get_card_balance(actions[3], writer, companies, acc_id).await,
        "SetAccountLimit" => set_account_limit(actions[3], writer, companies, acc_id).await,
        "GetCards" => get_cards(writer, companies, acc_id).await,
        "GetTotalBalance" => get_total_balance(writer, companies, acc_id).await,
        "SetCardLimit" => set_card_limit(actions[3], actions[4], writer, companies, acc_id).await,
        _ => eprintln!("[ERROR] Unknown action: {}", action),
    }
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
    async fn test_process_action_register() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream = create_test_stream().await;
        let (_, mut writer) = stream.split();

        let actions = vec!["Company", "0", "Register", "NewCompany"];
        process_company_action(
            &actions,
            &mut writer,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let company_data = companies.lock().await;
        assert!(company_data.contains_key(&1));
        assert_eq!(company_data.get(&1).unwrap().name, "NewCompany");
    }

    #[tokio::test]
    async fn test_process_action_request_new_card() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        // Register first
        let actions1 = vec!["Company", "0", "Register", "NewCompany"];
        process_company_action(
            &actions1,
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        // Then request card
        let actions2 = vec!["Company", "1", "RequestNewCard", "123"];
        process_company_action(
            &actions2,
            &mut writer2,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        assert_eq!(company.cards.len(), 1);
        let card = company.cards.values().next().unwrap();
        assert_eq!(card.driver_id, 123);
    }

    #[tokio::test]
    async fn test_process_action_get_card_balance() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();
        let mut stream3 = create_test_stream().await;
        let (_, mut writer3) = stream3.split();

        // Register and create card
        let actions1 = vec!["Company", "0", "Register", "NewCompany"];
        process_company_action(
            &actions1,
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let actions2 = vec!["Company", "1", "RequestNewCard", "123"];
        process_company_action(
            &actions2,
            &mut writer2,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        // Get card balance
        let card_id = {
            let company_data = companies.lock().await;
            let company = company_data.get(&1).unwrap();
            *company.cards.keys().next().unwrap()
        };

        let card_id_str = card_id.to_string();
        let actions3 = vec!["Company", "1", "GetCardBalance", &card_id_str];
        process_company_action(
            &actions3,
            &mut writer3,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        // Verify card exists
        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        assert!(company.cards.contains_key(&card_id));
    }

    #[tokio::test]
    async fn test_process_action_set_account_limit() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();

        let actions1 = vec!["Company", "0", "Register", "NewCompany"];
        process_company_action(
            &actions1,
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let actions2 = vec!["Company", "1", "SetAccountLimit", "5000"];
        process_company_action(
            &actions2,
            &mut writer2,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let company_data = companies.lock().await;
        assert_eq!(company_data.get(&1).unwrap().limit, 5000.0);
    }

    #[tokio::test]
    async fn test_process_action_get_total_balance() {
        let (companies, next_acc_id, next_card_id) = setup_test_environment();
        let mut stream1 = create_test_stream().await;
        let mut stream2 = create_test_stream().await;
        let (_, mut writer1) = stream1.split();
        let (_, mut writer2) = stream2.split();
        let mut stream3 = create_test_stream().await;
        let (_, mut writer3) = stream3.split();

        let actions1 = vec!["Company", "0", "Register", "NewCompany"];
        process_company_action(
            &actions1,
            &mut writer1,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let actions2 = vec!["Company", "1", "RequestNewCard", "123"];
        process_company_action(
            &actions2,
            &mut writer2,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        let actions3 = vec!["Company", "1", "GetTotalBalance"];
        process_company_action(
            &actions3,
            &mut writer3,
            companies.clone(),
            next_acc_id.clone(),
            next_card_id.clone(),
        )
        .await;

        // Verify the card exists and balance is 0
        let company_data = companies.lock().await;
        let company = company_data.get(&1).unwrap();
        let total: f32 = company.cards.values().map(|c| c.balance).sum();
        assert_eq!(total, 0.0);
    }
}
