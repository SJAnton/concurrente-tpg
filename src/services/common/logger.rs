pub struct Logger;

const RESET: &str = "\x1b[0m";
const BOLD: &str = "\x1b[1m";
const RED: &str = "\x1b[31m";
const GREEN: &str = "\x1b[32m";
const YELLOW: &str = "\x1b[33m";
const CYAN: &str = "\x1b[36m";

/// Simple logger implementation.
impl Logger {
    pub fn info(msg: &str) {
        println!("{}[{}INFO{}]: {}", BOLD, GREEN, RESET, msg);
    }

    pub fn warn(msg: &str) {
        println!("{}[{}WARN{}]: {}", BOLD, YELLOW, RESET, msg);
    }

    pub fn error(msg: &str) {
        eprintln!("{}[{}ERROR{}]: {}", BOLD, RED, RESET, msg);
    }

    pub fn debug(msg: &str) {
        println!("{}[{}DEBUG{}]: {}", BOLD, CYAN, RESET, msg);
    }
}
