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

    let mut queue = q.lock().await;
    let message = msg.clone();
    let queued_message = match message {
        Message::FillProcessed {
            is_async: _,
            card_id,
            price,
            amount,
            total,
            currency,
        } => Message::FillProcessed {
            is_async: true,
            card_id,
            price,
            amount,
            total,
            currency,
        },
        _ => message,
    };
    queue.push(queued_message.clone());
    if let Err(e) = wal.rewrite(&queue).await {
        Logger::error(format!("failed to rewrite wal after push: {}", e).as_str());
    }

    pool.send_message(&msg).await?;
    let response_message = pool.receive_message().await?;
    Logger::debug(format!("Response from hub: {:?}", response_message).as_str());
    if let Message::Unprocessed { reason } = response_message {
        Logger::warn(format!("Hub could not process message: {}", reason).as_str());
        return Err("Unprocessed message".to_string());
    }
    Logger::debug("Forwarded to hub");
    if let Some(pos) = queue.iter().position(|m| m == &queued_message) {
        queue.remove(pos);
        if let Err(e) = wal.rewrite(&queue).await {
            Logger::error(format!("failed to rewrite wal after remove: {}", e).as_str());
        }
    }
    Ok(response_message)
}
