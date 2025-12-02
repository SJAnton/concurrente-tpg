/// Command line arguments structure for the service station.
pub struct Cli {
    pub port: u16,
    pub name: String,
    pub hubs: String,
}

/// Parses command line arguments for the service station.
pub fn parse_args() -> Result<Cli, Box<dyn std::error::Error>> {
    let mut port = None;
    let mut name = None;
    let mut hubs = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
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
                    hubs = Some(val);
                }
            }
            _ => {}
        }
    }
    let port = port.ok_or("Missing --port argument")?;
    let name = name.ok_or("Missing --name argument")?;
    let hubs = hubs.ok_or("Missing --hubs argument")?;
    Ok(Cli { port, name, hubs })
}
