use std::error::Error;

use tp2::services::common::logger::Logger;
use tp2::services::company::argparse::parse_args;
use tp2::services::company::process::process;

/// Entry point for the company service
#[actix_rt::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = parse_args()?;
    Logger::debug(format!("Actions: {:#?}", cli.action).as_str());
    process(&cli).await?;
    Ok(())
}
