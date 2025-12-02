use tokio::fs;
use tokio::sync::Mutex;

use crate::services::common::logger::Logger;
use crate::services::common::messages::Message;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;

pub type SharedWal = Arc<Mutex<Wal>>;
const STATE_DIRECTORY: &str = "./state";

/// A Write-Ahead Log (WAL) struct for persisting messages to disk.
///
/// The WAL stores messages as JSON lines, allowing recovery of messages after
/// system restarts.
#[derive(Clone)]
pub struct Wal {
    path: PathBuf,
    pending_messages: Vec<Message>,
}

impl Wal {
    pub fn new<P: Into<PathBuf>>(path: P) -> Self {
        Self {
            path: (PathBuf::from(STATE_DIRECTORY).join(path.into())),
            pending_messages: Vec::new(),
        }
    }

    /// Appends a message to the WAL file.
    pub async fn append(&self, msg: &Message) -> Result<(), String> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .await
            .map_err(|e| format!("Could not open WAL file {}", e))?;
        let s = serde_json::to_string(msg).map_err(|e| format!("Could not parse message {}", e))?
            + "\n";
        file.write_all(s.as_bytes())
            .await
            .map_err(|e| format!("Could not write to WAL file {}", e))?;
        file.flush()
            .await
            .map_err(|e| format!("Could not flush WAL file {}", e))?;
        Ok(())
    }

    /// Loads all messages from the WAL file.
    /// Returns an empty vector if the file doesn't exist.
    pub async fn load(&self) -> Result<Vec<Message>, Box<dyn Error>> {
        match fs::read_to_string(&self.path).await {
            Ok(s) => {
                let mut out = Vec::new();
                for line in s.lines() {
                    if line.trim().is_empty() {
                        continue;
                    }
                    match serde_json::from_str::<Message>(line) {
                        Ok(m) => out.push(m),
                        Err(e) => Logger::warn(format!("bad wal line: {} -> {}", line, e).as_str()),
                    }
                }
                Ok(out)
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(Box::new(e)),
        }
    }

    /// Rewrites the WAL file with the remaining messages.
    pub async fn rewrite(&self, remaining: &[Message]) -> Result<(), Box<dyn Error>> {
        let tmp = format!("{}.tmp", self.path.display());
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)
            .await?;
        for msg in remaining {
            let s = serde_json::to_string(msg)? + "\n";
            file.write_all(s.as_bytes()).await?;
        }
        file.flush().await?;
        drop(file);
        fs::rename(tmp, &self.path).await?;
        Ok(())
    }

    /// Prepares a message to be committed to the WAL.
    pub fn prepare(&mut self, msg: &Message) {
        self.pending_messages.push(msg.clone());
    }

    /// Clears pending messages.
    pub fn clear(&mut self) {
        self.pending_messages.clear();
    }

    pub fn get_pending_transactions(&self) -> &Vec<Message> {
        &self.pending_messages
    }

    /// Commits the pending messages to the WAL file.
    pub async fn commit(&mut self) -> Result<(), Box<dyn Error>> {
        for msg in &self.pending_messages {
            self.append(msg).await?;
        }
        self.clear();
        Ok(())
    }

    /// Aborts the current transaction, clearing pending messages.
    pub fn abort(&mut self) {
        self.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::fs;

    #[tokio::test]
    async fn wal_append_and_load() -> Result<(), Box<dyn Error>> {
        let path = format!(
            "{}-common-wal-test.jsonl",
            std::env::temp_dir().join("wal_tests").display()
        );
        let _ = fs::remove_file(&path).await;
        let wal = Wal::new(&path);
        let msg = Message::FillRequest {
            card_id: 1,
            amount: 2.5,
        };
        wal.append(&msg).await?;
        let loaded = wal.load().await?;
        assert_eq!(loaded.len(), 1);
        let _ = fs::remove_file(&path).await;
        Ok(())
    }
}
