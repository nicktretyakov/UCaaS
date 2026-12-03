use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        Query, State,
    },
    response::IntoResponse,
    routing::get,
    Router,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use shared::SignalMessage;
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{info, warn};
use uuid::Uuid;

struct AppState {
    nats: async_nats::Client,
}

#[derive(Deserialize)]
struct WsParams {
    peer_id: Option<Uuid>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let nats = async_nats::connect("nats://127.0.0.1:4222").await?;
    let state = Arc::new(AppState { nats });

    let app = Router::new()
        .route("/health", get(|| async { "OK" }))
        .route("/ws", get(ws_handler))
        .with_state(state);

    let listener = TcpListener::bind("0.0.0.0:3000").await?;
    info!("Signaling server running on 0.0.0.0:3000");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    Query(params): Query<WsParams>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let peer_id = params.peer_id.unwrap_or_else(Uuid::new_v4);
    ws.on_upgrade(move |socket| handle_socket(socket, state, peer_id))
}

async fn handle_socket(socket: WebSocket, state: Arc<AppState>, peer_id: Uuid) {
    info!("Client connected with peer_id={}", peer_id);
    let (mut sender, mut receiver) = socket.split();

    let mut sub_client = match state.nats.subscribe(format!("client.{}", peer_id)).await {
        Ok(s) => s,
        Err(e) => {
            warn!("NATS subscribe client error: {}", e);
            return;
        }
    };

    let mut sub_ai = match state.nats.subscribe("ai.results").await {
        Ok(s) => s,
        Err(e) => {
            warn!("NATS subscribe ai.results error: {}", e);
            return;
        }
    };

    let mut send_task = tokio::spawn(async move {
        loop {
            tokio::select! {
                Some(msg) = sub_client.next() => {
                    if let Ok(text) = String::from_utf8(msg.payload.to_vec()) {
                        if sender.send(Message::Text(text)).await.is_err() {
                            break;
                        }
                    }
                }
                Some(msg) = sub_ai.next() => {
                    if let Ok(text) = String::from_utf8(msg.payload.to_vec()) {
                        if sender.send(Message::Text(text)).await.is_err() {
                            break;
                        }
                    }
                }
                else => break,
            }
        }
    });

    let nats_clone = state.nats.clone();
    let mut recv_task = tokio::spawn(async move {
        while let Some(Ok(Message::Text(text))) = receiver.next().await {
            if let Ok(signal) = serde_json::from_str::<SignalMessage>(&text) {
                if let Ok(payload) = serde_json::to_vec(&signal) {
                    let _ = nats_clone.publish("sfu.signaling", payload.into()).await;
                }
            }
        }
    });

    tokio::select! {
        _ = (&mut send_task) => recv_task.abort(),
        _ = (&mut recv_task) => send_task.abort(),
    };
}
