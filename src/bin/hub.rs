use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const IP: &str = "127.0.0.1";

async fn handle_connection(mut socket: TcpStream, peer_addr: SocketAddr) {
    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => {
                println!("Service station {} disconnected.", peer_addr);
                return;
            }
            Ok(_) => {
                println!("[{}] {}", peer_addr, line.trim());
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
    if args.len() != 7 {
        eprintln!("[ERROR] Invalid number of arguments: {}", args.len());
        std::process::exit(1);
    }
    let mut name: Option<String> = None;
    let mut port: Option<u16> = None;
    let mut root_server: Option<String> = None;

    for i in 1..args.len() {
        if args[i] == "--name" {
            name = Some(args[i + 1].clone());
        } else if args[i] == "--root-server" {
            root_server = Some(args[i + 1].clone());
        } else if args[i] == "--port" {
            port = match args[i + 1].parse() {
                Ok(num) => Some(num),
                Err(_) => {
                    eprintln!("[ERROR] Port is invalid: {}", args[2]);
                    std::process::exit(1);
                }
            }
        }
    }
    let name = name.expect("[ERROR] Missing argument --name");
    let port = port.expect("[ERROR] Missing argument --port");
    let root_server = root_server.expect("[ERROR] Missing argument --root-server");

    println!("Testing root server connection ({})", root_server);
    let mut sv_stream = match TcpStream::connect(&root_server).await {
        Ok(mut sv_stream) => {
            println!("[OK] Connection with root server {}", root_server);
            sv_stream.write("Hello world!\n".as_bytes()).await;
            sv_stream
        }
        Err(e) => {
            eprintln!(
                "[ERROR] Could not connect to root server {}: {}",
                root_server, e
            );
            std::process::exit(1);
        }
    };
    println!("Starting server as {}...", name);
    let listener = TcpListener::bind(format!("{}:{}", IP, port))
        .await
        .expect("[ERROR] Failed to bind port.");
    println!("Hub running on port {}", port);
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
