mod handler;
mod message;
mod state;

use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::handler::handle_connection;
use crate::state::ServerState;

const ADDR: &str = "127.0.0.1:8080";

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into()),
        )
        .init();

    let listener = TcpListener::bind(ADDR).await.expect("bind 실패");
    tracing::info!("Chat server 시작: ws://{}", ADDR);

    let state = Arc::new(Mutex::new(ServerState::default()));

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                tracing::debug!("TCP 연결: {}", addr);
                let state = Arc::clone(&state);
                tokio::spawn(handle_connection(stream, state));
            }
            Err(e) => {
                tracing::error!("accept 오류: {}", e);
            }
        }
    }
}
