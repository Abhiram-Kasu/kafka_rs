use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::Mutex,
};

use crate::topic_holder::{InMemoryTopicHandler, Topic, TopicHandler};

#[derive(Serialize, Deserialize)]
pub enum Data {
    SubcribeReq { topic_id: u64 },
    DesubReq { topic_id: u64 },
    Message { topic_id: u64, data: String },
    CreateRequest { topic_name: String },
}

pub struct Server<TTopicHandler = InMemoryTopicHandler<String>>
where
    TTopicHandler: TopicHandler + Default,
{
    topic_manager: Arc<Mutex<TTopicHandler>>,
}

impl<T> Server<T>
where
    T: TopicHandler<TopicId = u64, Data = String> + Default + Send + 'static,
    T::TopicType: Topic<TopicName = String>,
    T::GroupNotFoundError: std::fmt::Debug + Send + 'static,
    T::CreateGroupError: std::fmt::Debug + Send + 'static,
{
    pub fn new() -> Self {
        Self {
            topic_manager: Arc::new(Mutex::new(T::default())),
        }
    }

    pub async fn start(self) -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:8080").await?;

        loop {
            let (socket, _) = listener.accept().await?;
            let topic_manager = Arc::clone(&self.topic_manager);

            tokio::spawn(async move {
                if let Err(err) = Self::handle_connection(socket, topic_manager).await {
                    eprintln!("connection handler failed: {err}");
                }
            });
        }
    }

    async fn handle_connection(
        mut socket: TcpStream,
        topic_manager: Arc<Mutex<T>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        loop {
            let mut len = [0_u8; 4];
            let num_bytes = match socket.read_exact(&mut len).await {
                Ok(_) => u32::from_be_bytes(len) as usize,
                Err(_) => return Ok(()), // disconnected
            };

            let mut buffer = vec![0_u8; num_bytes];
            if socket.read_exact(&mut buffer).await.is_err() {
                eprintln!("Failed to read exact number of bytes");
                continue;
            }

            let data = match serde_json::from_slice::<Data>(&buffer) {
                Ok(data) => data,
                Err(_) => {
                    eprintln!("Failed to parse data");
                    continue;
                }
            };

            match data {
                Data::SubcribeReq { topic_id } => {
                    Self::handle_sub(topic_manager.clone(), topic_id).await;
                }
                Data::DesubReq { topic_id } => {
                    Self::handle_desub(topic_manager.clone(), topic_id).await;
                }
                Data::Message { topic_id, data } => {
                    Self::handle_message(topic_manager.clone(), topic_id, &data).await;
                }
                Data::CreateRequest { topic_name } => {
                    Self::handle_create(topic_manager.clone(), topic_name).await;
                }
            }
        }
    }

    async fn handle_sub(topic_manager: Arc<Mutex<T>>, topic_id: u64) {
        let mut manager = topic_manager.lock().await;
        if let Err(err) = manager.sub_to_topic(topic_id).await {
            eprintln!("subscribe failed for topic {topic_id}: {err:?}");
        }
    }

    async fn handle_desub(_topic_manager: Arc<Mutex<T>>, _topic_id: u64) {
        todo!()
    }

    async fn handle_message(topic_manager: Arc<Mutex<T>>, topic_id: u64, data: &str) {
        let mut manager = topic_manager.lock().await;
        if let Err(err) = manager.publish_to_topic(topic_id, &data.to_string()).await {
            eprintln!("publish failed for topic {topic_id}: {err:?}");
        }
    }

    async fn handle_create(topic_manager: Arc<Mutex<T>>, topic_name: String) {
        let mut manager = topic_manager.lock().await;
        if let Err(err) = manager.create_and_sub_to_topic(topic_name).await {
            eprintln!("create topic failed: {err:?}");
        }
    }
}
