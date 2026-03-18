use crate::{server::Server, topic_holder::InMemoryTopicHandler};

mod server;
mod topic_holder;

#[tokio::main]
async fn main() {
    let server = Server::new(InMemoryTopicHandler::default());
    server.start().await.expect("Failed to start")
}
