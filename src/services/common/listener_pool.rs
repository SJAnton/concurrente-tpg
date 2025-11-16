use futures::{SinkExt, StreamExt};

use tokio::net::TcpStream;
use tokio_util::codec::{Framed, LengthDelimitedCodec};

use crate::services::common::messages::Message;

pub struct TcpStreamPool {
    servers: Vec<String>,
    current: Option<TcpStream>,
}

impl TcpStreamPool {
    pub fn new(servers: Vec<String>) -> Self {
        TcpStreamPool {
            current: None,
            servers,
        }
    }

    fn reset(&mut self) {
        self.current = None;
    }

    async fn get_connection(&mut self) -> Option<&mut TcpStream> {
        if self.current.is_some() {
            return self.current.as_mut();
        }

        for server in &self.servers {
            match TcpStream::connect(server).await {
                Ok(stream) => {
                    self.current = Some(stream);
                    return self.current.as_mut();
                }
                Err(e) => {
                    println!("ERROR: failed to connect to server {}: {}", server, e);
                }
            }
        }

        None
    }

    pub async fn send_message(&mut self, msg: &Message) -> Result<(), String> {
        if let Some(conn) = self.get_connection().await {
            match conn.writable().await {
                Ok(_) => {
                    let mut framed = Framed::new(conn, LengthDelimitedCodec::new());
                    let payload = serde_json::to_vec(msg)
                        .map_err(|e| format!("ERROR: failed to serialize message: {}", e))?;
                    match framed.send(payload.into()).await {
                        Ok(_) => Ok(()),
                        Err(e) => {
                            self.reset();
                            Err(format!("ERROR: failed to write to connection: {}", e))
                        }
                    }
                }
                Err(e) => {
                    self.reset();
                    Err(format!("ERROR: connection not writable: {}", e))
                }
            }
        } else {
            Err("ERROR: no available connections".to_string())
        }
    }

    pub async fn receive_message(&mut self) -> Result<Message, String> {
        if let Some(conn) = self.get_connection().await {
            match conn.readable().await {
                Ok(_) => {
                    let mut framed = Framed::new(conn, LengthDelimitedCodec::new());
                    match framed.next().await {
                        Some(resp) => match resp {
                            Ok(bytes) => serde_json::from_slice::<Message>(&bytes).map_err(|e| {
                                format!("ERROR: failed to deserialize message: {}", e)
                            }),
                            Err(e) => Err(format!("ERROR: failed to read from connection: {}", e)),
                        },
                        None => {
                            self.reset();
                            print!("No new data!");
                            Err("No new data".to_string())
                        }
                    }
                }
                Err(e) => {
                    self.reset();
                    Err(format!("ERROR: connection not readable: {}", e))
                }
            }
        } else {
            Err("ERROR: no available connections".to_string())
        }
    }
}
