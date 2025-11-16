use futures::{SinkExt, StreamExt};

use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::services::common::messages::Message;

pub struct MessageFramed {
    framed: Framed<TcpStream, LengthDelimitedCodec>,
}

impl MessageFramed {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            framed: Framed::new(stream, LengthDelimitedCodec::new()),
        }
    }

    pub async fn send(&mut self, msg: &Message) -> Result<(), String> {
        let payload = serde_json::to_vec(msg)
            .map_err(|e| format!("ERROR: failed to serialize message: {}", e))?;

        self.framed
            .send(payload.into())
            .await
            .map_err(|e| format!("ERROR: failed to write to connection: {}", e))
    }

    pub async fn receive(&mut self) -> Result<Message, String> {
        match self.framed.next().await {
            Some(Ok(bytes)) => serde_json::from_slice::<Message>(&bytes)
                .map_err(|e| format!("ERROR: failed to deserialize message: {}", e)),
            Some(Err(e)) => Err(format!("ERROR: failed to read from connection: {}", e)),
            None => Err("ERROR: connection closed by peer".to_string()),
        }
    }
}
