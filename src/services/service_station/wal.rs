use tokio::fs;

use crate::services::common::tcpstream_pool::TcpStreamPool;
use crate::services::common::messages::Message;
use crate::services::service_station::forwarder::retry_loop;
use std::error::Error;
use std::sync::Arc;
use tokio::fs::OpenOptions;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex as AsyncMutex;

pub const WAL_PATH: &str = "service_station_wal.jsonl";

pub async fn append_wal(path: &str, msg: &Message) -> Result<(), Box<dyn Error>> {
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .await?;
    let s = serde_json::to_string(msg)? + "\n";
    file.write_all(s.as_bytes()).await?;
    file.flush().await?;
    Ok(())
}

pub async fn load_wal(path: &str) -> Result<Vec<Message>, Box<dyn Error>> {
    match fs::read_to_string(path).await {
        Ok(s) => {
            let mut out = Vec::new();
            for line in s.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                match serde_json::from_str::<Message>(line) {
                    Ok(m) => out.push(m),
                    Err(e) => println!("WARN: bad wal line: {} -> {}", line, e),
                }
            }
            Ok(out)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(Box::new(e)),
    }
}

pub async fn rewrite_wal(path: &str, remaining: &[Message]) -> Result<(), Box<dyn Error>> {
    let tmp = format!("{}.tmp", path);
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
    fs::rename(tmp, path).await?;
    Ok(())
}

pub async fn start_wal_loader(
    pool: TcpStreamPool,
) -> Result<Arc<AsyncMutex<Vec<Message>>>, Box<dyn Error>> {
    let queue: Arc<AsyncMutex<Vec<Message>>> = Arc::new(AsyncMutex::new(load_wal(WAL_PATH).await?));
    let q = queue.clone();
    let arc_pool = Arc::new(AsyncMutex::new(pool));
    tokio::spawn(async { retry_loop(q, arc_pool).await });
    Ok(queue)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::fs;

    #[tokio::test]
    async fn wal_append_and_load() -> Result<(), Box<dyn Error>> {
        let path = format!(
            "{}-test-wal.jsonl",
            std::env::temp_dir().join("service_station").display()
        );
        let _ = fs::remove_file(&path).await;
        let msg = Message::Fill {
            card_id: 1,
            liters: 2.5,
        };
        append_wal(&path, &msg).await?;
        let loaded = load_wal(&path).await?;
        assert_eq!(loaded.len(), 1);
        let _ = fs::remove_file(&path).await;
        Ok(())
    }
}
