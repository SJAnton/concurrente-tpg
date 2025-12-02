use crate::services::common::messages::Message;
use crate::services::common::tcpstream_pool::TcpStreamPool;
use crate::services::common::wal::Wal;
use crate::services::service_station::forwarder::retry_loop;
use std::error::Error;
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

pub const WAL_PATH: &str = "service_station_wal.jsonl";

pub type SharedMessageQueue = Arc<AsyncMutex<Vec<Message>>>;

/// Starts the WAL loader which loads messages from the WAL and starts the retry loop
pub async fn start_wal_loader(
    wal: &Wal,
    pool: TcpStreamPool,
) -> Result<SharedMessageQueue, Box<dyn Error>> {
    let queue: SharedMessageQueue = Arc::new(AsyncMutex::new(wal.load().await?));
    let q = queue.clone();
    let arc_wal = Arc::new(wal.clone());
    let arc_pool = Arc::new(AsyncMutex::new(pool));
    tokio::spawn(async move { retry_loop(arc_wal, q, arc_pool).await });
    Ok(queue)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::fs;

    #[tokio::test]
    async fn wal_append_and_load() -> Result<(), Box<dyn Error>> {
        let path = format!(
            "{}-service-station-wal-test.jsonl",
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
