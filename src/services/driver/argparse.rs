use std::error::Error;

/// Command line arguments structure for the driver.
#[derive(Debug)]
pub struct Cli {
    pub dispenser_server: String,
    pub card_id: u32,
    pub action: String,
    pub amount: f32,
}

/// Parses command line arguments for the driver.
pub fn parse_args(args: &[String]) -> Result<Cli, Box<dyn Error>> {
    let mut dispenser_server = None;
    let mut card_id = None;
    let mut action = None;
    let mut amount = None;
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--dispenser-server" => {
                dispenser_server = iter.next();
            }
            "--card-id" => {
                card_id = iter.next().and_then(|s| s.parse::<u32>().ok());
            }
            "--action" => {
                action = iter.next();
            }
            "--amount" => {
                amount = iter.next().and_then(|s| s.parse::<f32>().ok());
            }
            _ => {}
        }
    }
    Ok(Cli {
        dispenser_server: dispenser_server
            .ok_or("Missing --dispenser-server")?
            .to_string(),
        card_id: card_id.ok_or("Missing or invalid --card-id")?,
        action: action.ok_or("Missing --action")?.to_string(),
        amount: amount.ok_or("Missing or invalid --amount")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_valid_args() {
        let args: Vec<String> = vec![
            "--dispenser-server",
            "127.0.0.1:1234",
            "--card-id",
            "42",
            "--action",
            "FillUp",
            "--amount",
            "10.5",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let cli = parse_args(&args).unwrap();
        assert_eq!(cli.dispenser_server, "127.0.0.1:1234");
        assert_eq!(cli.card_id, 42);
        assert_eq!(cli.action, "FillUp");
        assert_eq!(cli.amount, 10.5);
    }

    #[test]
    fn missing_dispenser_server() {
        let args: Vec<String> = vec!["--card-id", "42", "--action", "FillUp", "--amount", "10.5"]
            .into_iter()
            .map(String::from)
            .collect();
        let err = parse_args(&args).unwrap_err();
        assert!(err.to_string().contains("Missing --dispenser-server"));
    }

    #[test]
    fn missing_card_id() {
        let args: Vec<String> = vec![
            "--dispenser-server",
            "127.0.0.1:1234",
            "--action",
            "FillUp",
            "--amount",
            "10.5",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let err = parse_args(&args).unwrap_err();
        assert!(err.to_string().contains("Missing or invalid --card-id"));
    }

    #[test]
    fn missing_action() {
        let args: Vec<String> = vec![
            "--dispenser-server",
            "127.0.0.1:1234",
            "--card-id",
            "42",
            "--amount",
            "10.5",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let err = parse_args(&args).unwrap_err();
        assert!(err.to_string().contains("Missing --action"));
    }

    #[test]
    fn missing_amount() {
        let args: Vec<String> = vec![
            "--dispenser-server",
            "host:1",
            "--card-id",
            "1",
            "--action",
            "FillUp",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let err = parse_args(&args).unwrap_err();
        assert!(err.to_string().contains("Missing or invalid --amount"));
    }
}
