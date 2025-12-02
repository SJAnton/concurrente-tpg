/// Command line arguments structure for the dispenser.
pub struct Cli {
    pub id: u64,
    pub port: u16,
    pub station_server: String,
}

/// Parses command line arguments for the dispenser.
pub fn parse_args() -> Result<Cli, Box<dyn std::error::Error>> {
    let mut id = None;
    let mut port = None;
    let mut station_server = None;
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
            "--station-server" => {
                if let Some(val) = args.next() {
                    station_server = Some(val);
                }
            }
            _ => {}
        }
    }
    let id = id.ok_or("Missing --id argument")?;
    let port = port.ok_or("Missing --port argument")?;
    let station_server = station_server.ok_or("Missing --station-server argument")?;
    Ok(Cli {
        id,
        port,
        station_server,
    })
}
