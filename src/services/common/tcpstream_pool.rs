
use tokio::net::TcpStream;

use crate::services::common::{message_frame::MessageFramed, messages::Message};

pub struct TcpStreamPool {
    servers: Vec<String>,
    message_framed: Option<MessageFramed>,
}

impl TcpStreamPool {
    pub fn new(servers: Vec<String>) -> Self {
        if servers.is_empty() {
            eprintln!("WARN: TcpStreamPool created with empty servers list");
        }
        TcpStreamPool {
            message_framed: None,
            servers,
        }
    }

    fn reset(&mut self) {
        self.message_framed = None;
    }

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
                    println!("ERROR: failed to connect to server {}: {}", server, e);
                }
            }
        }

        Err("ERROR: no available connections".to_string())
    }

    pub async fn send_message(&mut self, msg: &Message) -> Result<(), String> {
        self.ensure_connection().await?;

        let message_framed = self.message_framed.as_mut()
            .ok_or( "ERROR: Message frame")?;
        
        match message_framed.send(msg).await {
            
            Ok(()) => Ok(()),
            Err(e) => {
                self.reset();
                Err(e)
            }
        }
    }

    pub async fn receive_message(&mut self) -> Result<Message, String> {
        self.ensure_connection().await?;

        let message_framed = self.message_framed.as_mut()
        .ok_or( "ERROR: Message frame")?;
        
        match message_framed.receive().await {
            Ok(msg) => Ok(msg),
            Err(e) => {
                self.reset();
                Err(e)
            }
        }
    }
}
