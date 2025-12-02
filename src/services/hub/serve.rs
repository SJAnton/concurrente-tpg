//! # Serve module
//! This module is in charge of the communication between the hub and
//! other hubs, companies and service stations.

use std::error::Error;
use std::fmt::Debug;
use std::net::SocketAddr;
use tokio::io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

use crate::services::common::logger::Logger;
use crate::services::common::messages::{Message, RingMessage, Transaction};
use crate::services::common::wal::SharedWal;
use crate::services::hub::concensus::SharedConsensus;
use crate::services::hub::dispatch::{process_message, send_response};
use crate::services::hub::entity::SharedHub;
use crate::services::hub::models::hub::SharedHubData;
use crate::services::hub::persistence::does_message_need_commit;

/// Main loop for the TCP connection.
///
/// Receives messages by reading from the TcpStream and calls the
/// processing function `handle_message`. Closes the connection if the
/// peer disconnects or a read error occurs.
pub async fn handle_connection(
    mut socket: TcpStream,
    peer_addr: SocketAddr,
    hub: SharedHub,
    data: SharedHubData,
    consensus: SharedConsensus,
    wal: SharedWal,
) {
    let (reader, mut writer) = socket.split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => {
                Logger::info(format!("{} has disconnected.", peer_addr).as_str());
                return;
            }
            Ok(_) => {
                if handle_message(
                    hub.clone(),
                    data.clone(),
                    consensus.clone(),
                    wal.clone(),
                    line.as_str(),
                    &mut writer,
                    peer_addr,
                )
                .await
                .is_err()
                {
                    Logger::error(format!("Failed to process message from {}", peer_addr).as_str());
                }
            }
            Err(e) => {
                Logger::error(format!("Failed to read from socket: {}", e).as_str());
                return;
            }
        };
    }
}

/// Forwards a `Message` to the leader of the ring. If the forwarding fails,
/// the leader stream is reset and a `Message::Unprocessed` is returned.
async fn forward_message_to_leader(
    hub: SharedHub,
    writer: &mut (impl AsyncWrite + Unpin),
    msg: &Message,
) -> Result<(), String> {
    Logger::debug("Forwarding message to leader");
    {
        hub.lock().await.forward_message_to_leader(msg).await?;
    }

    let mut local_hub = hub.lock().await;
    let response_msg = match local_hub.wait_leader_response().await {
        Ok(response_msg) => response_msg,
        Err(e) => {
            local_hub.reset_leader_stream();
            Logger::error(format!("Could not forward message to leader: {}", e).as_str());
            Message::Unprocessed {
                reason: "Could not forward message to leader".to_string(),
            }
        }
    };
    let response_string = serde_json::to_string(&response_msg)
        .map_err(|e| format!("Error parsing response {:?}", e))?;

    writer
        .write_all(format!("{}\n", response_string).as_bytes())
        .await
        .map_err(|e| format!("Error sending response {:?}", e))?;
    Ok(())
}

/// Processes the `Message` as the leader, using the two-phase
/// commit algorithm (2PC) if it requires WAL persistence.
async fn process_message_as_leader(
    data: SharedHubData,
    consensus: SharedConsensus,
    wal: SharedWal,
    writer: &mut (impl AsyncWrite + Unpin + Debug),
    msg: &Message,
) {
    Logger::debug(format!("Leader processing message: {:?}", msg).as_str());
    let mut local_data = data.lock().await;
    let prev_state = local_data.clone();
    let response = process_message(&mut local_data, msg);
    match response {
        Some(e @ Message::FillResponseError { .. })
        | Some(e @ Message::CompanyResponseError { .. }) => {
            Logger::debug(format!("Sending client error message {:?}", e).as_str());
            send_response(writer, &e).await;
        }
        Some(resp_msg) => {
            if !does_message_need_commit(msg) {
                send_response(writer, &resp_msg).await;
                return;
            }
            Logger::debug(format!("Leader about to commit message: {:?}", msg).as_str());
            match consensus
                .lock()
                .await
                .commit_message(wal.clone(), msg)
                .await
            {
                Ok(_) => {
                    Logger::info(format!("Message was persisted: {:?}", msg).as_str());
                    send_response(writer, &resp_msg).await;
                }
                Err(e) => {
                    *local_data = prev_state;
                    Logger::error(format!("Could not commit message: {}", e).as_str());
                    send_response(
                        writer,
                        &Message::Unprocessed {
                            reason: "Could not commit message".to_string(),
                        },
                    )
                    .await;
                }
            }
        }
        None => {
            Logger::warn(format!("No response for message: {:?}", msg).as_str());
        }
    }
}

/// Manages the unavailability of the hub in election mode by
/// writing to the log that the message could not be processed.
async fn process_message_during_election(
    writer: &mut (impl AsyncWrite + Unpin + Debug),
    msg: &Message,
) -> Result<(), Box<dyn Error>> {
    Logger::warn(format!("Hub is in election mode, cannot process message: {:?}", msg).as_str());
    writer
        .write_all(
            format!(
                "{}\n",
                serde_json::to_string(&Message::Unprocessed {
                    reason: "Hub is unavailable".to_string()
                })?
            )
            .as_bytes(),
        )
        .await?;
    Ok(())
}

/// Handles a `Message` by calling its processing function,
/// as well as pinging the leader to check if it's active.
async fn handle_request_message(
    hub: SharedHub,
    data: SharedHubData,
    consensus: SharedConsensus,
    wal: SharedWal,
    writer: &mut (impl AsyncWrite + Unpin + Debug),
    msg: &Message,
) -> Result<(), Box<dyn Error>> {
    let in_election;
    let is_leader;
    {
        let mut local_hub = hub.lock().await;
        local_hub.ping_leader().await?;
        in_election = local_hub.is_in_election();
        is_leader = local_hub.is_leader();
    }
    if in_election {
        process_message_during_election(writer, msg).await?;
    } else if is_leader {
        process_message_as_leader(data, consensus, wal, writer, msg).await;
    } else {
        forward_message_to_leader(hub, writer, &msg.clone()).await?;
    }
    Ok(())
}

/// Handles a `RingMessage::Election` message by calling its processing function.
/// If it receives a `RingMessage::Ping` message, it responds with a `RingMessage::Pong`.
async fn handle_election_message(
    hub: SharedHub,
    ring_msg: RingMessage,
    writer: &mut (impl AsyncWrite + Unpin + Debug),
) -> Result<(), Box<dyn Error>> {
    if matches!(ring_msg, RingMessage::Ping) {
        // Logger::debug(format!("Received ping from {:?}", writer).as_str());
        writer
            .write_all(format!("{}\n", serde_json::to_string(&RingMessage::Pong)?).as_bytes())
            .await?;
        return Ok(());
    }
    let hub = hub.clone();
    tokio::spawn(async move {
        let mut hub = hub.lock().await;
        hub.handle_leader_election(ring_msg).await;
    });
    Ok(())
}

/// Handles a `Transaction` message by checking its kind
/// and calling the corresponding processing function.
async fn handle_transaction_message(
    data: SharedHubData,
    wal: SharedWal,
    writer: &mut (impl AsyncWrite + Unpin + Debug),
    transaction: Transaction,
) -> Result<(), Box<dyn Error>> {
    Logger::debug(format!("Processing transaction message {:?}", transaction).as_str());
    match transaction {
        Transaction::Prepare { message } => {
            let mut wal = wal.lock().await;
            wal.clear();
            wal.prepare(&message);
            let ack_string = serde_json::to_string(&Transaction::PrepareAck)?;
            Logger::debug(format!("Processing ack {:?}", ack_string).as_str());
            writer
                .write_all(format!("{}\n", ack_string).as_bytes())
                .await?;
            Logger::debug("Ack sent");
        }
        Transaction::Commit => {
            let mut wal = wal.lock().await;
            let messages = wal.get_pending_transactions();
            let mut local_hub = data.lock().await;
            for message in messages.iter() {
                process_message(&mut local_hub, message);
            }
            wal.commit().await?;
            Logger::debug("Commit processed");
        }
        Transaction::Abort => {
            wal.lock().await.abort();
            Logger::debug("Abort processed");
        }
        _ => {
            Logger::warn("Non-leader received unexpected transaction type");
        }
    }
    Ok(())
}

/// Checks whether the message received is a `Message`, `RingMessage`
/// or `Transaction`, and calls the corresponding handling function.
async fn handle_message(
    hub: SharedHub,
    data: SharedHubData,
    consensus: SharedConsensus,
    wal: SharedWal,
    line: &str,
    writer: &mut (impl AsyncWrite + Unpin + Debug),
    peer_addr: SocketAddr,
) -> Result<(), Box<dyn Error>> {
    if let Ok(msg) = serde_json::from_str::<Message>(line) {
        handle_request_message(hub, data, consensus, wal.clone(), writer, &msg).await?;
    } else if let Ok(ring_msg) = serde_json::from_str::<RingMessage>(line) {
        handle_election_message(hub, ring_msg, writer).await?;
    } else if let Ok(transaction) = serde_json::from_str::<Transaction>(line) {
        handle_transaction_message(data, wal, writer, transaction).await?;
    } else {
        Logger::warn(format!("Unknown message from {} {}", peer_addr, line.trim()).as_str());
    }
    Ok(())
}
