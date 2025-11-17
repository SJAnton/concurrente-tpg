use std::error::Error;

use tp2::services::company::argparse::parse_args;
use tp2::services::company::process::process;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = parse_args()?;
    println!("[DEBUG] Actions: {:#?}", cli.action);
    process(&cli).await?;
    Ok(())
}
