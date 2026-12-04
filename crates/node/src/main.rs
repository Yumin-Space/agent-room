//! agent-room-node: one per machine. Keeps an outbound connection to the hub
//! and, only when the owner names one of its agents, starts that agent's
//! official CLI once. While waiting it runs no model and spends no quota.

mod adapter;
mod config;

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use protocol::{AgentInfo, HubToNode, NodeToHub, Outcome, PROTOCOL_VERSION, TaskEvent};
use tokio::sync::{Mutex, mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tracing::{error, info, warn};

use adapter::{Job, run};
use config::Config;

struct Shared {
    cfg: Config,
    /// One lock per agent: tasks for the same agent run one after another.
    /// The value is the conversation to resume next time.
    agents: HashMap<String, Arc<Mutex<Option<String>>>>,
    cancels: StdMutex<HashMap<String, watch::Sender<bool>>>,
    out: mpsc::UnboundedSender<NodeToHub>,
}

enum End {
    /// Connection lost: try again.
    Retry { connected: bool },
    /// The hub refused us: retrying would not help.
    Fatal(String),
}

fn config_path() -> PathBuf {
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        match a.as_str() {
            "--config" | "-c" => {
                if let Some(p) = it.next() {
                    return p.into();
                }
            }
            "-h" | "--help" => {
                println!(
                    "agent-room-node [--config node.toml]\nSee node.example.toml for the format."
                );
                std::process::exit(0);
            }
            _ => {}
        }
    }
    std::env::var("AGENT_ROOM_NODE_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| "node.toml".into())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    let cfg = Config::load(&config_path())?;
    let (out_tx, mut out_rx) = mpsc::unbounded_channel();
    let shared = Arc::new(Shared {
        agents: cfg
            .agents
            .iter()
            .map(|a| (a.name.clone(), Arc::new(Mutex::new(None))))
            .collect(),
        cfg,
        cancels: StdMutex::new(HashMap::new()),
        out: out_tx,
    });

    let mut backoff = Duration::from_secs(1);
    loop {
        match session(&shared, &mut out_rx).await {
            End::Fatal(reason) => {
                error!("hub refused this node: {reason}");
                std::process::exit(2);
            }
            End::Retry { connected } => {
                // A session that was accepted resets the delay.
                if connected {
                    backoff = Duration::from_secs(1);
                }
                warn!("disconnected; retrying in {}s", backoff.as_secs());
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(Duration::from_secs(30));
            }
        }
    }
}

async fn session(shared: &Arc<Shared>, out_rx: &mut mpsc::UnboundedReceiver<NodeToHub>) -> End {
    let cfg = &shared.cfg;
    let ws = match tokio_tungstenite::connect_async(cfg.hub.as_str()).await {
        Ok((ws, _)) => ws,
        Err(e) => {
            warn!("cannot reach hub {}: {e}", cfg.hub);
            return End::Retry { connected: false };
        }
    };
    let (mut tx, mut rx) = ws.split();

    let hello = NodeToHub::Hello {
        key: cfg.key.clone(),
        node: cfg.node.clone(),
        version: PROTOCOL_VERSION,
        agents: cfg
            .agents
            .iter()
            .map(|a| AgentInfo {
                name: a.name.clone(),
                aliases: a.aliases.clone(),
                kind: a.kind.clone(),
            })
            .collect(),
    };
    if tx
        .send(Message::text(serde_json::to_string(&hello).expect("json")))
        .await
        .is_err()
    {
        return End::Retry { connected: false };
    }
    match tokio::time::timeout(Duration::from_secs(10), rx.next()).await {
        Ok(Some(Ok(Message::Text(t)))) => match serde_json::from_str::<HubToNode>(t.as_str()) {
            Ok(HubToNode::Welcome) => {}
            Ok(HubToNode::Rejected { reason }) => return End::Fatal(reason),
            _ => return End::Retry { connected: false },
        },
        _ => return End::Retry { connected: false },
    }
    info!(
        "connected to {} as {} ({} agents)",
        cfg.hub,
        cfg.node,
        cfg.agents.len()
    );

    let mut ping = tokio::time::interval(Duration::from_secs(20));
    loop {
        tokio::select! {
            _ = ping.tick() => {
                if tx.send(Message::text(r#"{"type":"ping"}"#)).await.is_err() { return End::Retry { connected: true } }
            }
            out = out_rx.recv() => {
                let Some(out) = out else { return End::Retry { connected: true } };
                if tx.send(Message::text(serde_json::to_string(&out).expect("json"))).await.is_err() { return End::Retry { connected: true } }
            }
            msg = rx.next() => {
                let Some(Ok(msg)) = msg else { return End::Retry { connected: true } };
                let Message::Text(t) = msg else { continue };
                match serde_json::from_str::<HubToNode>(t.as_str()) {
                    Ok(HubToNode::Run { task_id, agent, prompt, fresh }) => start_task(shared.clone(), task_id, agent, prompt, fresh),
                    Ok(HubToNode::Cancel { task_id }) => {
                        if let Some(c) = shared.cancels.lock().expect("lock").get(&task_id) {
                            let _ = c.send(true);
                        }
                    }
                    Ok(_) => {}
                    Err(e) => warn!("bad frame from hub: {e}"),
                }
            }
        }
    }
}

fn start_task(shared: Arc<Shared>, task_id: String, agent: String, prompt: String, fresh: bool) {
    tokio::spawn(async move {
        let out = shared.out.clone();
        let tid = task_id.clone();
        let emit = move |event: TaskEvent| {
            let _ = out.send(NodeToHub::Task {
                task_id: tid.clone(),
                event,
            });
        };
        let (Some(cfg), Some(lock)) = (
            shared.cfg.agents.iter().find(|a| a.name == agent),
            shared.agents.get(&agent),
        ) else {
            emit(TaskEvent::Finished {
                outcome: Outcome::Failed,
                text: None,
                usage: None,
                note: Some("这台设备上没有这个成员".into()),
            });
            return;
        };
        let (cancel_tx, cancel_rx) = watch::channel(false);
        shared
            .cancels
            .lock()
            .expect("lock")
            .insert(task_id.clone(), cancel_tx);

        let mut session = lock.lock().await;
        if *cancel_rx.borrow() {
            emit(TaskEvent::Finished {
                outcome: Outcome::Cancelled,
                text: None,
                usage: None,
                note: None,
            });
        } else {
            let resume = if fresh || !cfg.resume {
                None
            } else {
                session.clone()
            };
            let used_resume = resume.is_some();
            info!(task = %task_id, agent = %agent, resume = used_resume, "running");
            let result = run(Job {
                cfg,
                prompt,
                resume,
                emit: Box::new(emit),
                cancel: cancel_rx,
            })
            .await;
            *session = match (result.ok, result.session) {
                (true, s) if cfg.resume => s,
                // A failed resume (e.g. the conversation was deleted) starts fresh next time.
                (false, _) if used_resume => None,
                (_, s) if cfg.resume => s.or(session.clone()),
                _ => None,
            };
        }
        drop(session);
        shared.cancels.lock().expect("lock").remove(&task_id);
    });
}
