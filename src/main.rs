use crate::{server::Server, topic_holder::InMemoryTopicHandler};
use tracing::info;

mod server;
mod topic_holder;

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    info!("Starting server on 127.0.0.1:8080");
    let server = Server::new(InMemoryTopicHandler::default());
    server.start().await.expect("Failed to start")
}
