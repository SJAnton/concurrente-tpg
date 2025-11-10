use futures::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::{
    common::Message,
    services::service_station::wal::{WAL_PATH, rewrite_wal},
};

pub async fn retry_loop(q: Arc<AsyncMutex<Vec<Message>>>, hubs_list: Arc<Vec<String>>) {
    let mut hubs = hubs_list.iter().cycle();
    loop {
        {
            let mut guard = q.lock().await;
            let mut i = 0;
            if let Some(hub) = hubs.next() {
                while i < guard.len() {
                    let msg = guard[i].clone();
                    if forward_to_hub(hub.as_str(), &msg).await {
                        guard.remove(i);
                    } else {
                        i += 1;
                    }
                }
                if let Err(e) = rewrite_wal(WAL_PATH, &guard).await {
                    println!("ERROR: failed to rewrite wal: {}", e);
                }
            } else {
                println!("No hubs available for retry.");
                break;
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}

pub async fn forward_to_hub(hub: &str, msg: &Message) -> bool {
    match tokio::net::TcpStream::connect(hub).await {
        Ok(stream) => {
            let mut framed = Framed::new(stream, LengthDelimitedCodec::new());
            let payload = match serde_json::to_vec(msg) {
                Ok(p) => p,
                Err(e) => {
                    println!("ERROR: failed to serialize message for hub {}: {}", hub, e);
                    return false;
                }
            };
            if framed.send(payload.into()).await.is_err() {
                return false;
            }
            if let Some(Ok(resp)) = framed.next().await
                && let Ok(_m) = serde_json::from_slice::<Message>(&resp)
            {
                return true;
            }
            false
        }
        Err(_) => false,
    }
}
