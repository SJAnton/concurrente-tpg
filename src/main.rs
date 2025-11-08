use std::net::{TcpListener, TcpStream};
//use tokio::net::{TcpListener, TcpStream};
//use tokio::io::{AsyncRead, AsyncWrite};

/*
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
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await;
    //let mut tasks = vec![];
    println!("Server running on port {}", port);
}*/

fn main() {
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
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).unwrap();
    println!("Server running on port {}", port);
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(stream) => {
                println!("[OK] Connection received from {}", stream.peer_addr().unwrap());
                stream
            },
            Err(e) => {
                eprintln!("[ERROR] Connection failed: {}", e);
                continue;
            }
        };
    }
}
