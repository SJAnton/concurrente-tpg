use TP2::services::driver::process::process_fillup;

use TP2::services::driver::argparse::parse_args;
use std::error::Error;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let cli = parse_args(&args)?;
    match cli.action.as_str() {
        "FillUp" => {
            process_fillup(&cli).await?;
        }
        _ => eprintln!("Unsupported action: {}", cli.action),
    }
    Ok(())
}
