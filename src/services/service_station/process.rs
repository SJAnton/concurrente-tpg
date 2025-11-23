use crate::services::{
    common::{logger::Logger, messages::Message, tcpstream_pool::TcpStreamPool, wal::Wal},
    service_station::wal::SharedMessageQueue,
};

/// Returns true if the message was successfully forwarded to the hub
pub async fn forward_to_hub(
    wal: &Wal,
    msg: Message,
    q: SharedMessageQueue,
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

    if pool.send_message(&msg).await.is_ok() {
        Logger::debug("Forwarded to hub");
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
