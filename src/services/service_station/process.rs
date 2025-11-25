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
) -> Result<Message, String> {
    wal.append(&msg).await?;

    {
        let mut guard = q.lock().await;
        guard.push(msg.clone());
        if let Err(e) = wal.rewrite(&guard).await {
            Logger::error(format!("failed to rewrite wal after push: {}", e).as_str());
        }
    }

    pool.send_message(&msg).await?;
    let message = pool.receive_message().await?;
    Logger::debug(format!("Response from hub: {:?}", message).as_str());
    if let Message::Unprocessed { reason } = message {
        Logger::warn(format!("Hub could not process message: {}", reason).as_str());
        return Err("Unprocessed message".to_string());
    }
    Logger::debug("Forwarded to hub");
    {
        let mut guard = q.lock().await;
        if let Some(pos) = guard.iter().position(|m| m == &msg) {
            guard.remove(pos);
            if let Err(e) = wal.rewrite(&guard).await {
                Logger::error(format!("failed to rewrite wal after remove: {}", e).as_str());
            }
        }
    }
    Ok(message)
}
