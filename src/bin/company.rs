use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

fn get_actions(args: &Vec<String>, i: usize) -> Vec<String> {
    let action = &args[i];
    let mut actions: Vec<String> = Vec::with_capacity(3);
    actions.push(args[i].clone());
    match action.as_str() {
        "Register" | "RequestNewCard" | "GetCardBalance" | "SetAccountLimit" => {
            actions.push(args[i + 1].clone())
        }
        "GetCards" | "GetTotalBalance" => {}
        "SetCardLimit" => {
            actions.push(args[i + 1].clone());
            actions.push(args[i + 2].clone());
        }
        _ => eprintln!("[ERROR] Unknown action: {}", action),
    }
    actions
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 6 || args.len() > 9 {
        eprintln!("[ERROR] Invalid number of arguments: {}", args.len());
        std::process::exit(1);
    }
    let mut actions: Option<Vec<String>> = None;
    let mut company_id: Option<String> = None;
    let mut root_server: Option<String> = None;

    for i in 1..args.len() {
        if args[i] == "--action" {
            actions = Some(get_actions(&args, i + 1));
        } else if args[i] == "--root-server" {
            root_server = Some(args[i + 1].clone());
        } else if args[i] == "--company-id" {
            company_id = Some(args[i + 1].clone());
        }
    }
    let actions = actions.expect("[ERROR] Missing argument --action");
    let company_id = company_id.unwrap_or("0".to_string());
    let root_server = root_server.expect("[ERROR] Missing argument --root-server");

    println!("[DEBUG] Actions: {:#?}", actions);

    match TcpStream::connect(&root_server) {
        Ok(mut sv_stream) => {
            let mut msg = String::from("Company ");
            if company_id == "0" {
                msg.push_str("0 ");
            } else {
                msg.push_str(&format!("{} ", company_id));
            }
            for action in actions {
                msg.push_str(&format!("{} ", action));
            }
            let _ = sv_stream.write(format!("{}\n", msg).as_bytes());
            let mut reader = BufReader::new(sv_stream);
            let mut response = String::new();
            reader.read_line(&mut response).unwrap();
            println!("{}", response.trim());
        }
        Err(e) => {
            eprintln!(
                "[ERROR] Could not connect to root server {}: {}",
                root_server, e
            );
            std::process::exit(1);
        }
    };
}
