use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicU32, Ordering},
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, tcp::WriteHalf};
use tokio::sync::Mutex;

const IP: &str = "127.0.0.1";

// TODO: mover a un archivo aparte.
type IdCounter = Arc<AtomicU32>;
type CompanyMap = Arc<Mutex<HashMap<u32, Company>>>;

#[derive(Debug)]
struct Card {
    #[allow(dead_code)]
    card_id: u32,
    #[allow(dead_code)]
    driver_id: u32,
    balance: u32,
    limit: u32,
}

#[derive(Debug)]
struct Company {
    #[allow(dead_code)]
    name: String,
    cards: HashMap<u32, Card>,
    account_limit: u32,
}

async fn register(
    name: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_acc_id: IdCounter,
) {
    let mut company_data = companies.lock().await;
    let acc_id = next_acc_id.fetch_add(1, Ordering::SeqCst);
    company_data.insert(
        acc_id,
        Company {
            name: name.to_string(),
            cards: HashMap::new(),
            account_limit: 0,
        },
    );
    let _ = writer
        .write(format!("[OK] Company registered {} with ID {}\n", name, acc_id).as_bytes())
        .await;
    println!("[DEBUG] Companies: {:#?}", *company_data);
}

async fn request_new_card(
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
    company.cards.insert(
        id,
        Card {
            card_id: id,
            driver_id,
            balance: 0,
            limit: 0,
        },
    );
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

async fn get_card_balance(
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
    let cards = &company.cards;
    if !cards.contains_key(&card_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find card with ID {}", card_id_str).as_bytes())
            .await;
        return;
    }
    let card = cards.get(&card_id).unwrap();
    let _ = writer
        .write(format!("[OK] Balance of card {}: {}\n", card_id, card.balance).as_bytes())
        .await;
}

async fn set_account_limit(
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
    let limit = str::parse::<u32>(limit_str).expect("Could not convert account limit to integer.");
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    company.account_limit = limit;
    let _ = writer
        .write(format!("[OK] Account limit set to {}\n", limit).as_bytes())
        .await;
    println!(
        "[DEBUG] New account limit for company ID {}: {}",
        acc_id, company.account_limit
    );
}

async fn get_cards(writer: &mut WriteHalf<'_>, companies: CompanyMap, acc_id: u32) {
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

async fn get_total_balance(writer: &mut WriteHalf<'_>, companies: CompanyMap, acc_id: u32) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&acc_id) {
        let _ = writer
            .write(format!("[ERROR] Could not find company with ID {}", acc_id).as_bytes())
            .await;
        return;
    }
    let company: &mut Company = company_data.get_mut(&acc_id).unwrap();
    let cards = &company.cards;
    let mut total_balance = 0;
    for card in cards.values() {
        total_balance += card.balance;
    }
    let _ = writer
        .write(format!("[OK] Total balance: {}\n", total_balance).as_bytes())
        .await;
}

async fn set_card_limit(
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
    let limit = str::parse::<u32>(limit_str).expect("Could not convert card limit to integer.");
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

async fn process_action(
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

async fn handle_connection(
    mut socket: TcpStream,
    peer_addr: SocketAddr,
    companies: CompanyMap,
    next_acc_id: IdCounter,
    next_card_id: IdCounter,
) {
    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => {
                println!("{} has disconnected.", peer_addr);
                return;
            }
            Ok(_) => {
                let splitline: Vec<&str> = line.split_whitespace().collect();
                //println!("[DEBUG] Splitline: {:#?}", splitline);
                if splitline[0] == "Company" {
                    process_action(
                        &splitline,
                        &mut writer,
                        companies,
                        next_acc_id,
                        next_card_id,
                    )
                    .await;
                    break;
                } else {
                    println!("[{}] {}", peer_addr, line.trim());
                }
            }
            Err(e) => {
                eprintln!("[ERROR] Failed to read from socket: {}", e);
                return;
            }
        };
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 3 {
        eprintln!("[ERROR] Invalid number of arguments: {}", args.len());
        std::process::exit(1);
    } else if args[1] != "--port" {
        eprintln!("[ERROR] Unexpected argument: {}", args[1]);
        std::process::exit(1);
    }

    let port: u16 = match args[2].parse() {
        Ok(num) => num,
        Err(_) => {
            eprintln!("[ERROR] Port is invalid: {}", args[2]);
            std::process::exit(1);
        }
    };
    println!("Starting service...");
    let listener = TcpListener::bind(format!("{}:{}", IP, port))
        .await
        .expect("[ERROR] Failed to bind port.");
    println!("Server running on port {}", port);

    let companies: CompanyMap = Arc::new(Mutex::new(HashMap::new()));
    let next_acc_id: IdCounter = Arc::new(AtomicU32::new(1));
    let next_card_id: IdCounter = Arc::new(AtomicU32::new(1));
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                println!("[OK] Connection received from {}", peer_addr);
                tokio::spawn(handle_connection(
                    socket,
                    peer_addr,
                    companies.clone(),
                    next_acc_id.clone(),
                    next_card_id.clone(),
                ));
            }
            Err(e) => {
                eprintln!("[ERROR] Connection failed: {}", e);
                continue;
            }
        };
    }
}
