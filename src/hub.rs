use std::io::Write;
use std::net::{TcpListener, TcpStream};

/// Actor: Hub regional
/// Finalidad: coordinar estaciones de la región, realizar commits y elección de líder.
/*
struct HubActor {
    state: HubState,
}

impl Actor for HubActor {
    fn start(&mut self) {
        // loop principal:
        // - recibe StationBatch
        // - agrega a buffer regional
        // - envía CommitRequest al Central
        // - participa en elección de líder si es necesario
    }
    fn handle_message(&mut self, msg: Message) {
        match msg {
            Message::StationBatch(batch) => {
                // agregar a buffer
            }
            _ => {}
        }
    }
}
*/

fn main() {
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
            name = Some(args[i+1].clone());
        } else if args[i] == "--root-server" {
            root_server = Some(args[i+1].clone());
        }
        else if args[i] == "--port" {
            port = match args[i+1].parse() {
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

    println!("Starting server as {}...", name);
    println!("Testing root server connection ({})", root_server);
    let mut sv_stream = match TcpStream::connect(&root_server) {
        Ok(mut sv_stream) => {
            println!("[OK] Connection with root server {}", root_server);
            sv_stream
        },
        Err(e) => {
            eprintln!("[ERROR] Could not connect to root server {}: {}", root_server, e);
            std::process::exit(1);
        }
    };
    let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).unwrap();
    println!("Hub running on port {}", port);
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
