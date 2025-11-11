use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{
    Arc,
    atomic::{AtomicU16, Ordering},
};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, tcp::WriteHalf};
use tokio::sync::Mutex;

const IP: &str = "127.0.0.1";

type CompanyId = Arc<AtomicU16>;
type CompanyMap = Arc<Mutex<HashMap<u16, String>>>;

async fn process_action(
    actions: &Vec<&str>,
    writer: &mut WriteHalf<'_>,
    companies: CompanyMap,
    next_id: CompanyId,
) {
    let action = actions[2];
    match action {
        "Register" => {
            let company_name = actions[3];
            let mut company_data = companies.lock().await;
            let id = next_id.fetch_add(1, Ordering::SeqCst);
            company_data.insert(id, company_name.to_string());
            let _ = writer
                .write(
                    format!("[OK] Company registered {} with ID {}\n", company_name, id).as_bytes(),
                )
                .await;
            println!("[DEBUG] Companies: {:#?}", *company_data);
        }
        "RequestNewCard" => {}
        "GetCardBalance" => {}
        "SetAccountLimit" => {}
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
                //println!("[DEBUG] Splitline: {:#?}", splitline);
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
    let next_id: CompanyId = Arc::new(AtomicU16::new(1));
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
