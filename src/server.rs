use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream, tcp::OwnedWriteHalf},
    sync::{Mutex, mpsc::UnboundedSender},
};
use tracing::{error, info, warn};

use crate::topic_holder::{InMemoryTopicHandler, Topic, TopicHandler};

#[derive(Serialize, Deserialize, Debug)]
pub enum Response {
    TopicCreated { topic_id: u64, topic_name: String },
    Message { topic_id: u64, data: String },
}

#[derive(Serialize, Deserialize, Debug)]
pub enum Data {
    SubcribeReq { topic_id: u64 },
    DesubReq { topic_id: u64 },
    Message { topic_id: u64, data: String },
    CreateRequest { topic_name: String },
}

pub struct Server<TTopicHandler = InMemoryTopicHandler<String>>
where
    TTopicHandler: TopicHandler,
{
    topic_manager: Arc<Mutex<TTopicHandler>>,
}

impl<T> Server<T>
where
    T: TopicHandler<TopicId = u64, Data = String> + Send + 'static,
    T::TopicType: Topic<TopicName = String>,
    T::GroupNotFoundError: std::fmt::Debug + Send + 'static,
    T::CreateGroupError: std::fmt::Debug + Send + 'static,
{
    pub fn new(topic_manager: T) -> Self {
        Self {
            topic_manager: Arc::new(Mutex::new(topic_manager)),
        }
    }

    pub async fn start(self) -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:8080").await?;
        info!("Server listening on 127.0.0.1:8080");

        loop {
            let (socket, addr) = listener.accept().await?;
            info!("Accepted connection from: {:?}", addr);
            let topic_manager = Arc::clone(&self.topic_manager);

            tokio::spawn(async move {
                if let Err(err) = Self::handle_connection(socket, topic_manager).await {
                    error!("Connection handler failed: {err}");
                }
            });
        }
    }

    async fn handle_connection(
        socket: TcpStream,
        topic_manager: Arc<Mutex<T>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let (mut reader, mut writer) = socket.into_split();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Response>();

        tokio::spawn(async move {
            while let Some(response) = rx.recv().await {
                if let Err(e) = Self::send_response(&mut writer, &response).await {
                    error!("Failed to send response: {}", e);
                    break;
                }
            }
        });

        loop {
            let mut len = [0_u8; 4];
            let num_bytes = match reader.read_exact(&mut len).await {
                Ok(_) => u32::from_be_bytes(len) as usize,
                Err(_) => return Ok(()), // disconnected
            };

            let mut buffer = vec![0_u8; num_bytes];
            if reader.read_exact(&mut buffer).await.is_err() {
                error!("Failed to read exact number of bytes");
                continue;
            }

            let data = match serde_json::from_slice::<Data>(&buffer) {
                Ok(data) => data,
                Err(e) => {
                    error!("Failed to parse data: {}", e);
                    continue;
                }
            };

            info!("Received command: {:?}", data);

            match data {
                Data::SubcribeReq { topic_id } => {
                    Self::handle_sub(topic_manager.clone(), topic_id, tx.clone()).await;
                }
                Data::DesubReq { topic_id } => {
                    Self::handle_desub(topic_manager.clone(), topic_id).await;
                }
                Data::Message { topic_id, data } => {
                    Self::handle_message(topic_manager.clone(), topic_id, &data).await;
                }
                Data::CreateRequest { topic_name } => {
                    if let Err(e) =
                        Self::handle_create(topic_manager.clone(), topic_name, tx.clone()).await
                    {
                        error!("Error handling create request: {}", e);
                    }
                }
            }
        }
    }

    async fn send_response(
        socket: &mut OwnedWriteHalf,
        response: &Response,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let json = serde_json::to_string(response)?;
        let payload = json.as_bytes();
        let len = payload.len() as u32;
        socket.write_all(&len.to_be_bytes()).await?;
        socket.write_all(payload).await?;
        info!("Sent response: {:?}", response);
        Ok(())
    }

    async fn handle_sub(
        topic_manager: Arc<Mutex<T>>,
        topic_id: u64,
        response_sender: UnboundedSender<Response>,
    ) {
        let mut manager = topic_manager.lock().await;
        match manager.sub_to_topic(topic_id).await {
            Ok(mut receiver) => {
                info!("Successfully subscribed to topic {}", topic_id);
                tokio::spawn(async move {
                    while let Some(msg) = receiver.recv().await {
                        let response = Response::Message {
                            topic_id,
                            data: msg,
                        };
                        if response_sender.send(response).is_err() {
                            break;
                        }
                    }
                });
            }
            Err(err) => {
                warn!("Subscribe failed for topic {topic_id}: {err:?}");
            }
        }
    }

    async fn handle_desub(_topic_manager: Arc<Mutex<T>>, topic_id: u64) {
        info!("Received desubscribe request for topic {}", topic_id);
        // todo: implement actual desubscription logic
    }

    async fn handle_message(topic_manager: Arc<Mutex<T>>, topic_id: u64, data: &str) {
        let mut manager = topic_manager.lock().await;
        if let Err(err) = manager.publish_to_topic(topic_id, &data.to_string()).await {
            warn!("Publish failed for topic {topic_id}: {err:?}");
        } else {
            info!("Published message to topic {}", topic_id);
        }
    }

    async fn handle_create(
        topic_manager: Arc<Mutex<T>>,
        topic_name: String,
        response_sender: UnboundedSender<Response>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut manager = topic_manager.lock().await;
        match manager.create_and_sub_to_topic(topic_name.clone()).await {
            Ok((id, mut receiver)) => {
                info!("Created topic '{}' with ID: {}", topic_name, id);
                let response = Response::TopicCreated {
                    topic_id: id,
                    topic_name,
                };
                response_sender.send(response)?;

                tokio::spawn(async move {
                    while let Some(msg) = receiver.recv().await {
                        let response = Response::Message {
                            topic_id: id,
                            data: msg,
                        };
                        if response_sender.send(response).is_err() {
                            break;
                        }
                    }
                });
            }
            Err(err) => {
                error!("Create topic failed: {err:?}");
            }
        }
        Ok(())
    }
}
