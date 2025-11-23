use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

use crate::services::{
    common::{logger::Logger, messages::Message, tcpstream_pool::TcpStreamPool, wal::Wal},
    service_station::forwarder::forward_to_hub,
};

pub async fn process_fill(
    wal: &Wal,
    msg: Message,
    q: Arc<AsyncMutex<Vec<Message>>>,
    pool: &mut TcpStreamPool,
) -> bool {
    if let Err(e) = wal.append(&msg).await {
        Logger::error(format!("failed to append wal: {}", e).as_str());
        return false;
    }

    {
        let mut guard = q.lock().await;
        guard.push(msg.clone());
        if let Err(e) = wal.rewrite(&guard).await {
            Logger::error(format!("failed to rewrite wal after push: {}", e).as_str());
        }
    }

    if forward_to_hub(pool, &msg).await {
        let mut guard = q.lock().await;
        if let Some(pos) = guard.iter().position(|m| m == &msg) {
            guard.remove(pos);
            if let Err(e) = wal.rewrite(&guard).await {
                Logger::error(format!("failed to rewrite wal after remove: {}", e).as_str());
            }
        }
        return true;
    }
    false
}
