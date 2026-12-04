//! agent-room: the room. Serves the web client, accepts node connections and
//! routes the owner's messages. It never runs agents or code itself.

mod route;
mod state;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use protocol::{ClientToHub, EventInfo, HubToClient, HubToNode, NodeToHub, PROTOCOL_VERSION};
use tokio::sync::{broadcast, mpsc};
use tracing::{info, warn};

use state::Hub;

const INDEX_HTML: &str = include_str!("../web/index.html");
const AUTH_TIMEOUT: Duration = Duration::from_secs(10);

struct Args {
    listen: SocketAddr,
    data: PathBuf,
    key: Option<String>,
}

fn parse_args() -> anyhow::Result<Args> {
    let mut listen: SocketAddr = std::env::var("AGENT_ROOM_LISTEN")
        .unwrap_or_else(|_| "0.0.0.0:8080".into())
        .parse()?;
    let mut data = PathBuf::from(std::env::var("AGENT_ROOM_DATA").unwrap_or_else(|_| "data".into()));
    let mut key = std::env::var("AGENT_ROOM_KEY")
        .ok()
        .filter(|k| !k.is_empty());
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--listen" => {
                listen = it
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--listen needs a value"))?
                    .parse()?
            }
            "--data" => {
                data = it
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--data needs a value"))?
                    .into()
            }
            "--key" => key = it.next(),
            "-h" | "--help" => {
                println!(
                    "agent-room [--listen 0.0.0.0:8080] [--data ./data] [--key KEY]\n\
                     Env: AGENT_ROOM_LISTEN, AGENT_ROOM_DATA, AGENT_ROOM_KEY.\n\
                     Without a key, one is generated and kept in <data>/key.txt."
                );
                std::process::exit(0);
            }
            other => anyhow::bail!("unknown argument: {other}"),
        }
    }
    Ok(Args { listen, data, key })
}

fn load_or_create_key(data: &std::path::Path) -> anyhow::Result<String> {
    let path = data.join("key.txt");
    if let Ok(k) = std::fs::read_to_string(&path) {
        let k = k.trim().to_string();
        if !k.is_empty() {
            return Ok(k);
        }
    }
    let mut buf = [0u8; 16];
    getrandom::fill(&mut buf).map_err(|e| anyhow::anyhow!("random: {e}"))?;
    let key: String = buf.iter().map(|b| format!("{b:02x}")).collect();
    std::fs::create_dir_all(data)?;
    std::fs::write(&path, &key)?;
    Ok(key)
}

/// Compare secrets without leaking where they differ.
fn key_ok(given: &str, expected: &str) -> bool {
    let (a, b) = (given.as_bytes(), expected.as_bytes());
    let mut diff = (a.len() != b.len()) as u8;
    for i in 0..a.len().max(b.len()) {
        diff |= a.get(i).copied().unwrap_or(0) ^ b.get(i).copied().unwrap_or(0);
    }
    diff == 0
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let args = parse_args()?;
    let key = match args.key {
        Some(k) => k,
        None => load_or_create_key(&args.data)?,
    };
    let hub = Arc::new(Hub::open(&args.data, key)?);

    {
        let hub = hub.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            loop {
                tick.tick().await;
                hub.expire_queued().await;
            }
        });
    }

    let app = Router::new()
        .route("/", get(|| async { Html(INDEX_HTML) }))
        .route("/ws/client", get(ws_client))
        .route("/ws/node", get(ws_node))
        .route("/api/events", post(post_event))
        .with_state(hub.clone());

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    info!("agent-room listening on http://{}", args.listen);
    info!("data directory: {}", args.data.display());
    info!("access key (web login and node config): {}", hub.key);
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Web client
// ---------------------------------------------------------------------------

async fn ws_client(ws: WebSocketUpgrade, State(hub): State<Arc<Hub>>) -> Response {
    ws.on_upgrade(move |socket| client_session(hub, socket))
}

fn text(v: &impl serde::Serialize) -> Message {
    Message::Text(serde_json::to_string(v).expect("serializable").into())
}

async fn client_session(hub: Arc<Hub>, socket: WebSocket) {
    let (mut tx, mut rx) = socket.split();

    // First frame must be a valid Auth.
    let first = tokio::time::timeout(AUTH_TIMEOUT, rx.next()).await;
    let authed = match first {
        Ok(Some(Ok(Message::Text(t)))) => {
            matches!(serde_json::from_str::<ClientToHub>(t.as_str()), Ok(ClientToHub::Auth { key }) if key_ok(&key, &hub.key))
        }
        _ => false,
    };
    if !authed {
        let _ = tx.send(text(&HubToClient::AuthFailed)).await;
        return;
    }

    let mut events = hub.clients.subscribe();
    if tx.send(text(&hub.snapshot().await)).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            ev = events.recv() => match ev {
                Ok(s) => if tx.send(Message::Text(s.into())).await.is_err() { break },
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if tx.send(text(&hub.snapshot().await)).await.is_err() { break }
                }
                Err(broadcast::error::RecvError::Closed) => break,
            },
            msg = rx.next() => {
                let Some(Ok(msg)) = msg else { break };
                let Message::Text(t) = msg else { continue };
                let reply = match serde_json::from_str::<ClientToHub>(t.as_str()) {
                    Ok(ClientToHub::Preview { text: s, sticky }) => Some(hub.preview(&s, &sticky).await),
                    Ok(ClientToHub::Send { text: s, sticky, context, event_id }) => Some(hub.owner_send(&s, &sticky, context, event_id).await),
                    Ok(ClientToHub::Cancel { task_id }) => { hub.cancel(&task_id).await; None }
                    Ok(ClientToHub::Auth { .. }) => None,
                    Err(e) => Some(HubToClient::Notice { text: format!("无法识别的请求：{e}") }),
                };
                if let Some(r) = reply
                    && tx.send(text(&r)).await.is_err()
                {
                    break;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

async fn ws_node(ws: WebSocketUpgrade, State(hub): State<Arc<Hub>>) -> Response {
    ws.on_upgrade(move |socket| node_session(hub, socket))
}

async fn node_session(hub: Arc<Hub>, socket: WebSocket) {
    let (mut tx, mut rx) = socket.split();

    let hello = match tokio::time::timeout(AUTH_TIMEOUT, rx.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => serde_json::from_str::<NodeToHub>(t.as_str()).ok(),
        _ => None,
    };
    let Some(NodeToHub::Hello {
        key,
        node,
        version,
        agents,
    }) = hello
    else {
        let _ = tx
            .send(text(&HubToNode::Rejected {
                reason: "expected hello".into(),
            }))
            .await;
        return;
    };
    if !key_ok(&key, &hub.key) {
        warn!(node = %node, "node rejected: wrong key");
        let _ = tx
            .send(text(&HubToNode::Rejected {
                reason: "wrong key".into(),
            }))
            .await;
        return;
    }
    if version != PROTOCOL_VERSION {
        let _ = tx
            .send(text(&HubToNode::Rejected {
                reason: format!("protocol {version} != {PROTOCOL_VERSION}"),
            }))
            .await;
        return;
    }
    if tx.send(text(&HubToNode::Welcome)).await.is_err() {
        return;
    }

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<HubToNode>();
    let node_id = hub.node_joined(node, agents, out_tx).await;
    loop {
        tokio::select! {
            out = out_rx.recv() => {
                let Some(out) = out else { break };
                if tx.send(text(&out)).await.is_err() { break }
            }
            msg = tokio::time::timeout(Duration::from_secs(60), rx.next()) => {
                // Nodes ping every 20 s; a minute of silence means the link is dead.
                let Ok(Some(Ok(msg))) = msg else { break };
                let Message::Text(t) = msg else { continue };
                match serde_json::from_str::<NodeToHub>(t.as_str()) {
                    Ok(NodeToHub::Task { task_id, event }) => hub.task_event(node_id, &task_id, event).await,
                    Ok(NodeToHub::Ping | NodeToHub::Hello { .. }) => {}
                    Err(e) => warn!("bad frame from node: {e}"),
                }
            }
        }
    }
    hub.node_left(node_id).await;
}

// ---------------------------------------------------------------------------
// Events (e.g. "new mail") pushed by scripts or webhooks
// ---------------------------------------------------------------------------

async fn post_event(
    State(hub): State<Arc<Hub>>,
    headers: HeaderMap,
    Json(ev): Json<EventInfo>,
) -> impl IntoResponse {
    let given = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if !key_ok(given, &hub.key) {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "unauthorized" })),
        );
    }
    // Events only appear as cards; they never wake an agent by themselves.
    let id = hub.add_event(ev).await;
    (StatusCode::OK, Json(serde_json::json!({ "id": id })))
}

#[cfg(test)]
mod tests {
    use super::key_ok;

    #[test]
    fn key_compare() {
        assert!(key_ok("abc", "abc"));
        assert!(!key_ok("abd", "abc"));
        assert!(!key_ok("ab", "abc"));
        assert!(!key_ok("", "abc"));
    }
}
