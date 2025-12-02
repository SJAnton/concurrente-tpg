use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

use crate::services::{
    common::{logger::Logger, messages::Message, tcpstream_pool::TcpStreamPool, wal::Wal},
    service_station::wal::SharedMessageQueue,
};

/// Retry loop that attempts to resend messages in the queue to the hub
pub async fn retry_loop(
    wal: Arc<Wal>,
    q: SharedMessageQueue,
    pool: Arc<AsyncMutex<TcpStreamPool>>,
) {
    loop {
        {
            let mut guard = q.lock().await;
            let mut i = 0;
            while i < guard.len() {
                if let Some(msg) = guard.get(i)
                    && pool.lock().await.send_message(msg).await.is_ok()
                    && let Ok(msg) = pool.lock().await.receive_message().await
                    && !matches!(msg, Message::Unprocessed { .. })
                {
                    Logger::info(format!("Message sent {:?}", msg).as_str());
                    guard.remove(i);
                } else {
                    Logger::warn("Could not send message");
                    i += 1;
                }
            }
            if let Err(e) = wal.rewrite(&guard).await {
                Logger::error(format!("failed to rewrite wal: {}", e).as_str());
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}
