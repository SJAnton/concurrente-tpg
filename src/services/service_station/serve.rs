use tokio::{net::TcpStream, sync::Mutex as AsyncMutex};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::{
    services::common::{listener_pool::TcpStreamPool, messages::Message},
    services::service_station::process::{process_fill, send_health_ack},
};
use std::sync::Arc;

pub async fn serve_client(
    client: TcpStream,
    q: Arc<AsyncMutex<Vec<Message>>>,
    pool: &mut TcpStreamPool,
) {
    let mut framed = Framed::new(client, LengthDelimitedCodec::new());
    while let Ok(msg) = (*pool).receive_message().await {
        match &msg {
            Message::Health => {
                send_health_ack(&mut framed).await;
            }
            Message::Fill { .. } => {
                process_fill(msg.clone(), q.clone(), pool).await;
            }
            _ => {}
        }
    }
}
