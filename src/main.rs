use std::net::SocketAddr;
use tokio::net::{TcpListener, TcpStream};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const IP: &str = "127.0.0.1";

async fn handle_connection(mut socket: TcpStream, peer_addr: SocketAddr) {
    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => {
                println!("Hub {} disconnected.", peer_addr);
                return;
            }
            Ok(_) => {
                println!("[{}] {}", peer_addr, line.trim());
            },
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
    let listener = TcpListener::bind(format!("{}:{}", IP, port)).await.expect("[ERROR] Failed to bind port.");
    println!("Server running on port {}", port);
    loop {
        match listener.accept().await {
            Ok((socket, peer_addr)) => {
                println!("[OK] Connection received from {}", peer_addr);
                tokio::spawn(handle_connection(socket, peer_addr));
            }
            Err(e) => {
                eprintln!("[ERROR] Connection failed: {}", e);
                continue;
            }
        };
    }
}
