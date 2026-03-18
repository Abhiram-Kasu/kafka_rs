use async_trait::async_trait;
use std::collections::BTreeMap;
use tokio::sync::{
    Mutex,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};

pub trait Topic {
    type TopicName;
}

#[async_trait]
pub trait TopicHandler: Send {
    type Data: Send + Sync + Clone + 'static;
    type TopicId: Ord + Copy + Send + 'static;
    type TopicType: Topic + Send + 'static;
    type GroupNotFoundError: Send;
    type CreateGroupError: Send;

    async fn publish_to_topic(
        &mut self,
        topic_id: Self::TopicId,
        message: &Self::Data,
    ) -> Result<(), Self::GroupNotFoundError>;

    async fn sub_to_topic(
        &mut self,
        topic_id: Self::TopicId,
    ) -> Result<UnboundedReceiver<Self::Data>, Self::GroupNotFoundError>;

    async fn create_and_sub_to_topic(
        &mut self,
        topic_name: <Self::TopicType as Topic>::TopicName,
    ) -> Result<UnboundedReceiver<Self::Data>, Self::CreateGroupError>;
}

type SafeSenders<T> = Mutex<Vec<UnboundedSender<T>>>;

pub struct InMemoryTopic<T> {
    listeners: SafeSenders<T>,
    name: String,
    id: u64,
}

impl<T: Send + Sync> Topic for InMemoryTopic<T> {
    type TopicName = String;
}
#[derive(Default)]
pub struct InMemoryTopicHandler<T> {
    topics: Mutex<BTreeMap<u64, InMemoryTopic<T>>>,
}
#[derive(Debug)]
pub struct GroupNotFoundError;
#[derive(Debug)]

pub enum CreateGroupError {}

#[async_trait]
impl<T: Send + Sync + Clone + 'static> TopicHandler for InMemoryTopicHandler<T> {
    type Data = T;
    type TopicId = u64;
    type TopicType = InMemoryTopic<T>;
    type GroupNotFoundError = GroupNotFoundError;
    type CreateGroupError = CreateGroupError;

    async fn sub_to_topic(
        &mut self,
        topic_id: Self::TopicId,
    ) -> Result<UnboundedReceiver<Self::Data>, Self::GroupNotFoundError> {
        let topics = self.topics.lock().await;
        match topics.get(&topic_id) {
            Some(topic) => {
                let (sender, receiver) = unbounded_channel::<Self::Data>();
                let mut listeners = topic.listeners.lock().await;
                listeners.push(sender);
                Ok(receiver)
            }
            None => Err(GroupNotFoundError),
        }
    }

    async fn create_and_sub_to_topic(
        &mut self,
        topic_name: <Self::TopicType as Topic>::TopicName,
    ) -> Result<UnboundedReceiver<Self::Data>, Self::CreateGroupError> {
        let mut topics = self.topics.lock().await;
        let (sender, receiver) = unbounded_channel::<Self::Data>();
        let id = topics.len() as u64;

        topics.insert(
            id,
            InMemoryTopic {
                listeners: vec![sender].into(),
                name: topic_name,
                id,
            },
        );

        Ok(receiver)
    }

    async fn publish_to_topic(
        &mut self,
        topic_id: Self::TopicId,
        message: &Self::Data,
    ) -> Result<(), Self::GroupNotFoundError> {
        let mut topics = self.topics.lock().await;
        if let Some(topic) = topics.get_mut(&topic_id) {
            let mut listeners = topic.listeners.lock().await;

            let mut closed = Vec::new();
            for (i, listener) in listeners.iter_mut().enumerate() {
                if listener.is_closed() {
                    closed.push(i);
                } else if let Err(err) = listener.send(message.clone()) {
                    eprintln!("Failed to send message to topic {topic_id}: {err}");
                }
            }

            // remove from highest index to lowest
            for i in closed.into_iter().rev() {
                listeners.swap_remove(i);
            }

            Ok(())
        } else {
            Err(GroupNotFoundError)
        }
    }
}
