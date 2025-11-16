use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;

use crate::services::{
    common::{message_frame::MessageFramed, tcpstream_pool::TcpStreamPool, messages::Message},
    service_station::{
        forwarder::forward_to_hub,
        wal::{append_wal, rewrite_wal},
    },
};

const WAL_PATH: &str = "service_station_wal.jsonl";

pub async fn send_health_ack(message_framed: &mut MessageFramed) {
    if let Err(e) = message_framed.send(&Message::HealthAck).await {
        println!("ERROR: failed to send health ack: {}", e);
    }
}

pub async fn process_fill(
    msg: Message,
    q: Arc<AsyncMutex<Vec<Message>>>,
    pool: &mut TcpStreamPool,
) {
    if let Err(e) = append_wal(WAL_PATH, &msg).await {
        println!("ERROR: failed to append wal: {}", e);
        return;
    }

    {
        let mut guard = q.lock().await;
        guard.push(msg.clone());
        if let Err(e) = rewrite_wal(WAL_PATH, &guard).await {
            println!("ERROR: failed to rewrite wal after push: {}", e);
        }
    }

    if forward_to_hub(pool, &msg).await {
        let mut guard = q.lock().await;
        if let Some(pos) = guard.iter().position(|m| m == &msg) {
            guard.remove(pos);
            if let Err(e) = rewrite_wal(WAL_PATH, &guard).await {
                println!("ERROR: failed to rewrite wal after remove: {}", e);
            }
        }
    }
}
