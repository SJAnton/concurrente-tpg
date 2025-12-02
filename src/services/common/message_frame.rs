use futures::{SinkExt, StreamExt};

use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LinesCodec};

use crate::services::common::messages::Message;

/// Struct to send and receive serialized Messages.
pub struct MessageFramed {
    pub framed: Framed<TcpStream, LinesCodec>,
}

impl MessageFramed {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            framed: Framed::new(stream, LinesCodec::new()),
        }
    }

    /// Sends a Message over the framed connection.
    pub async fn send(&mut self, msg: &Message) -> Result<(), String> {
        let payload = serde_json::to_string(msg)
            .map_err(|e| format!("ERROR: failed to serialize message: {}", e))?;

        self.framed
            .send(payload)
            .await
            .map_err(|e| format!("ERROR: failed to write to connection: {}", e))
    }

    /// Receives a Message from the framed connection.
    pub async fn receive(&mut self) -> Result<Message, String> {
        match self.framed.next().await {
            Some(Ok(bytes)) => serde_json::from_str::<Message>(&bytes)
                .map_err(|e| format!("ERROR: failed to deserialize message: {}", e)),
            Some(Err(e)) => Err(format!("ERROR: failed to read from connection: {}", e)),
            None => Err("ERROR: connection closed by peer".to_string()),
        }
    }
}
