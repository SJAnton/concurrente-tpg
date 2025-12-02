//! # Argument parsing module
//! This module contains the argument parsing function
//! and the struct `Cli`, composed of the values it returns.

use crate::services::common::{logger::Logger, messages::Id};

/// Command-line interface configuration for the `Hub` service.
/// - id: the hub's identification number.
/// - port: the port number that is going to be used by the hub.
/// - name: the hub's name.
/// - hubs: the IP and ports belonging to the other hubs that are members of the same ring.
pub struct Cli {
    pub id: Id,
    pub port: u16,
    pub name: String,
    pub hubs: Vec<String>,
}

/// Parses command-line arguments and returns a `Cli` struct.
pub fn parse_args() -> Result<Cli, Box<dyn std::error::Error>> {
    let mut id = None;
    let mut port = None;
    let mut name = None;
    let mut hubs: Vec<String> = vec![];
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--id" => {
                if let Some(val) = args.next() {
                    id = Some(val.parse()?);
                }
            }
            "--port" => {
                if let Some(val) = args.next() {
                    port = Some(val.parse()?);
                }
            }
            "--name" => {
                if let Some(val) = args.next() {
                    name = Some(val);
                }
            }

            "--hubs" => {
                if let Some(val) = args.next() {
                    hubs = val.split(",").map(|s| s.trim().to_string()).collect();
                }
            }
            _ => {}
        }
    }
    let id = id.ok_or("Missing --id argument")?;
    let port = port.ok_or("Missing --port argument")?;
    let name = name.ok_or("Missing --station-server argument")?;
    if hubs.is_empty() {
        Logger::warn("Working on single node hub");
    }
    Ok(Cli {
        id,
        port,
        name,
        hubs,
    })
}
