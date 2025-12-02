use tp2::services::{common::logger::Logger, driver::process::process_fillup};

use std::error::Error;
use tp2::services::driver::argparse::parse_args;

/// Entry point for the driver service
#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let cli = parse_args(&args)?;
    match cli.action.as_str() {
        "FillUp" => {
            process_fillup(&cli).await?;
        }
        _ => Logger::error(format!("Unsupported action: {}", cli.action).as_str()),
    }
    Ok(())
}
