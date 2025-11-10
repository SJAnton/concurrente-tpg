use futures::SinkExt;
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::{
    common::Message,
    services::service_station::{
        forwarder::forward_to_hub,
        wal::{append_wal, rewrite_wal},
    },
};

const WAL_PATH: &str = "service_station_wal.jsonl";

pub async fn send_health_ack(framed: &mut Framed<tokio::net::TcpStream, LengthDelimitedCodec>) {
    match serde_json::to_vec(&Message::HealthAck) {
        Ok(payload) => {
            let _ = framed.send(payload.into()).await;
        }
        Err(e) => println!("ERROR: failed to serialize healthack: {}", e),
    }
}

pub async fn process_fill(
    msg: Message,
    q: Arc<AsyncMutex<Vec<Message>>>,
    main_hub: Option<String>,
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

    if let Some(hub) = main_hub.as_ref()
        && forward_to_hub(hub, &msg).await
    {
        let mut guard = q.lock().await;
        if let Some(pos) = guard.iter().position(|m| m == &msg) {
            guard.remove(pos);
            if let Err(e) = rewrite_wal(WAL_PATH, &guard).await {
                println!("ERROR: failed to rewrite wal after remove: {}", e);
            }
        }
    }
}
