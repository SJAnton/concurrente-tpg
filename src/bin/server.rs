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
type CompanyId = Arc<AtomicU32>;
type CompanyMap = Arc<Mutex<HashMap<u32, Company>>>;

#[derive(Debug)]
struct Card {
    card_id: u32,
    company_id: u32,
    driver_id: u32,
    balance: u32,
    limit: u32,
}

#[derive(Debug)]
struct Company {
    name: String,
    cards: Vec<Card>,
    account_limit: u32,
}

async fn register(
    name: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_id: CompanyId,
) {
    let mut company_data = companies.lock().await;
    let id = next_id.fetch_add(1, Ordering::SeqCst);
    company_data.insert(
        id,
        Company {
            name: name.to_string(),
            cards: Vec::new(),
            account_limit: 0,
        },
    );
    let _ = writer
        .write(format!("[OK] Company registered {} with ID {}\n", name, id).as_bytes())
        .await;
    println!("[DEBUG] Companies: {:#?}", *company_data);
}

async fn set_account_limit(
    id: u32,
    limit_str: &str,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
) {
    let mut company_data = companies.lock().await;
    if !company_data.contains_key(&id) {
        eprintln!("[ERROR] Could not find company with ID {}", id);
        return;
    }
    let limit = str::parse::<u32>(limit_str).expect("Could not convert account limit to integer.");
    let company: &mut Company = company_data.get_mut(&id).unwrap();
    company.account_limit = limit;
    let _ = writer
        .write(format!("[OK] Account limit set to {}\n", limit).as_bytes())
        .await;
    println!(
        "[DEBUG] New account limit for company ID {}: {}",
        id, company.account_limit
    );
}

async fn process_action(
    actions: &Vec<&str>,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_id: CompanyId,
) {
    let action = actions[2];
    let id = str::parse::<u32>(actions[1]).expect("Could not convert ID to integer.");
    match action {
        "Register" => register(actions[3], writer, companies, next_id).await,
        "RequestNewCard" => {}
        "GetCardBalance" => {}
        "SetAccountLimit" => set_account_limit(id, actions[3], writer, companies).await,
        "GetCards" => {}
        "GetTotalBalance" => {}
        "SetCardLimit" => {}
        _ => eprintln!("[ERROR] Unknown action: {}", action),
    }
}

async fn handle_connection(
    mut socket: TcpStream,
    peer_addr: SocketAddr,
    companies: CompanyMap,
    next_id: CompanyId,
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
                let splitline: Vec<&str> = line.trim().split_whitespace().collect();
                println!("[DEBUG] Splitline: {:#?}", splitline);
                if splitline[0] == "Company" {
                    process_action(&splitline, &mut writer, companies, next_id).await;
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
    let next_id: CompanyId = Arc::new(AtomicU32::new(1));
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                println!("[OK] Connection received from {}", peer_addr);
                tokio::spawn(handle_connection(
                    socket,
                    peer_addr,
                    companies.clone(),
                    next_id.clone(),
                ));
            }
            Err(e) => {
                eprintln!("[ERROR] Connection failed: {}", e);
                continue;
            }
        };
    }
}
