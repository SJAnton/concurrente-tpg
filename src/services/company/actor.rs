//! # Company actor module
//! This module contains the actor used for communication between the company and the hub.

use actix::prelude::*;
use actix_async_handler::async_handler;

use crate::services::common::logger::Logger;
use crate::services::common::message_frame::MessageFramed;
use crate::services::common::messages::Message;

/// Used to send a message to the hub using its handler.
#[derive(Message)]
#[rtype(result = "()")]
pub struct SentMessage {
    pub message: Message,
}

/// Used to receive a message from the hub using its handler.
#[derive(Message)]
#[rtype(result = "()")]
pub struct ReceivedMessage;

/// Responsible for the communication between the company and the hub.
/// Uses a `MessageFramed` instance to send and receive messages.
pub struct CompanyActor {
    mframed: Option<MessageFramed>,
}

impl CompanyActor {
    pub fn new(mframed: Option<MessageFramed>) -> Self {
        Self { mframed }
    }
}

impl Actor for CompanyActor {
    type Context = Context<Self>;
}

#[async_handler]
impl Handler<SentMessage> for CompanyActor {
    type Result = ();

    async fn handle(&mut self, msg: SentMessage, _ctx: &mut Context<Self>) -> Self::Result {
        let mut mframed = self
            .mframed
            .take()
            .expect("ERROR: CompanyActor has no MessageFramed instance");
        let ret_mframed = async move {
            let _ = mframed.send(&msg.message).await;
            mframed
        }
        .await;
        self.mframed = Some(ret_mframed);
    }
}

#[async_handler]
impl Handler<ReceivedMessage> for CompanyActor {
    type Result = ();

    async fn handle(&mut self, _msg: ReceivedMessage, _ctx: &mut Context<Self>) -> Self::Result {
        let mut mframed = self
            .mframed
            .take()
            .expect("ERROR: CompanyActor has no MessageFramed instance");

        let ret_mframed = async move {
            match mframed.receive().await {
                Ok(msg) => match msg {
                    Message::CompanyResponseSuccess { data } => {
                        Logger::info(data.as_str());
                    }
                    Message::CompanyResponseError { reason } => {
                        Logger::error(format!("Operation failed! {}", reason).as_str());
                    }
                    m => {
                        Logger::warn(format!("unhandled message {:?}", m).as_str());
                    }
                },
                Err(e) => {
                    Logger::error(&format!("Failed to receive message: {}", e));
                }
            }
            mframed
        }
        .await;
        self.mframed = Some(ret_mframed);
    }
}
