use tokio::net::TcpStream;

use crate::services::common::{logger::Logger, message_frame::MessageFramed, messages::Message};

/// A pool of TCP streams to multiple servers, allowing sending and receiving messages.
pub struct TcpStreamPool {
    servers: Vec<String>,
    message_framed: Option<MessageFramed>,
}

impl TcpStreamPool {
    pub fn new(servers: Vec<String>) -> Self {
        if servers.is_empty() {
            Logger::warn("TcpStreamPool created with empty servers list");
        }
        TcpStreamPool {
            message_framed: None,
            servers,
        }
    }

    fn reset(&mut self) {
        self.message_framed = None;
    }

    /// Ensures there is an active connection to one of the servers in the pool.
    async fn ensure_connection(&mut self) -> Result<(), String> {
        if self.message_framed.is_some() {
            return Ok(());
        }

        for server in &self.servers {
            match TcpStream::connect(server).await {
                Ok(stream) => {
                    self.message_framed = Some(MessageFramed::new(stream));
                    return Ok(());
                }
                Err(e) => {
                    Logger::error(
                        format!("failed to connect to server {}: {}", server, e).as_str(),
                    );
                }
            }
        }

        Err("ERROR: no available connections".to_string())
    }

    /// Sends a Message to one of the servers in the pool.
    pub async fn send_message(&mut self, msg: &Message) -> Result<(), String> {
        self.ensure_connection().await?;

        let message_framed = self.message_framed.as_mut().ok_or("ERROR: Message frame")?;

        match message_framed.send(msg).await {
            Ok(()) => Ok(()),
            Err(e) => {
                self.reset();
                Err(e)
            }
        }
    }

    /// Receives a Message from one of the servers in the pool.
    pub async fn receive_message(&mut self) -> Result<Message, String> {
        self.ensure_connection().await?;

        let message_framed = self.message_framed.as_mut().ok_or("ERROR: Message frame")?;

        match message_framed.receive().await {
            Ok(msg) => Ok(msg),
            Err(e) => {
                self.reset();
                Err(e)
            }
        }
    }
}
