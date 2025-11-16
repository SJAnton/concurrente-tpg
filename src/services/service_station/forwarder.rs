use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

use crate::services::common::{messages::Message, tcpstream_pool::TcpStreamPool, wal::Wal};

pub async fn retry_loop(
    wal: Arc<Wal>,
    q: Arc<AsyncMutex<Vec<Message>>>,
    pool: Arc<AsyncMutex<TcpStreamPool>>,
) {
    loop {
        {
            let mut guard = q.lock().await;
            let mut i = 0;
            while i < guard.len() {
                if let Some(msg) = guard.get(i)
                    && pool.lock().await.send_message(msg).await.is_ok()
                {
                    println!("INFO: Message sent {:?}", msg);
                    guard.remove(i);
                } else {
                    println!("ERROR: Could not send message");
                    i += 1;
                }
            }
            if let Err(e) = wal.rewrite(&guard).await {
                println!("ERROR: failed to rewrite wal: {}", e);
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

pub async fn forward_to_hub(pool: &mut TcpStreamPool, msg: &Message) -> bool {
    pool.send_message(msg).await.is_ok()
}
