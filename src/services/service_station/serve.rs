use futures::StreamExt;
use tokio::{net::TcpStream, sync::Mutex as AsyncMutex};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::{
    common::Message,
    services::service_station::process::{process_fill, send_health_ack},
};
use std::sync::Arc;

pub async fn serve_client(
    socket: TcpStream,
    q: Arc<AsyncMutex<Vec<Message>>>,
    main_hub: Option<String>,
) {
    let mut framed = Framed::new(socket, LengthDelimitedCodec::new());
    while let Some(frame_res) = framed.next().await {
        match frame_res {
            Ok(bytes) => match serde_json::from_slice::<Message>(&bytes) {
                Ok(msg) => match &msg {
                    Message::Health => {
                        send_health_ack(&mut framed).await;
                    }
                    Message::Fill { .. } => {
                        process_fill(msg.clone(), q.clone(), main_hub.clone()).await;
                    }
                    _ => {}
                },
                Err(e) => println!("ERROR: failed to deserialize incoming message: {}", e),
            },
            Err(e) => {
                println!("ERROR: error reading frame: {}", e);
                break;
            }
        }
    }
}
