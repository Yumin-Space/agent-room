//! Wire types shared by the hub, the node and the web client.
//!
//! Every frame is one JSON object with a `type` field, sent as a WebSocket
//! text message. Field names are snake_case on the wire.

use serde::{Deserialize, Serialize};

/// Protocol version; a node with a different major version is refused.
pub const PROTOCOL_VERSION: u32 = 1;

// ---------------------------------------------------------------------------
// Node <-> Hub
// ---------------------------------------------------------------------------

/// One agent a node offers to the room.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AgentInfo {
    /// Display name, unique in the room (e.g. a short nickname).
    pub name: String,
    /// Extra names the owner may say, including common speech-to-text mishearings.
    #[serde(default)]
    pub aliases: Vec<String>,
    /// Adapter kind: "claude", "codex" or "echo".
    pub kind: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NodeToHub {
    Hello {
        key: String,
        node: String,
        version: u32,
        agents: Vec<AgentInfo>,
    },
    Task {
        task_id: String,
        #[serde(flatten)]
        event: TaskEvent,
    },
    Ping,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum TaskEvent {
    /// The agent process has started.
    Started,
    /// Streamed reply text.
    Delta { text: String },
    /// The agent is using a tool (shown as a progress hint).
    Tool { name: String },
    /// Terminal event. `text` is the full final reply when the adapter has one.
    Finished {
        outcome: Outcome,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        usage: Option<Usage>,
        #[serde(default)]
        note: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Done,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Usage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HubToNode {
    Welcome,
    Rejected {
        reason: String,
    },
    /// Run one turn. The node starts the agent once and reports back.
    Run {
        task_id: String,
        agent: String,
        prompt: String,
        /// Start a new conversation instead of resuming the previous one.
        #[serde(default)]
        fresh: bool,
    },
    Cancel {
        task_id: String,
    },
}

// ---------------------------------------------------------------------------
// Web client <-> Hub
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Member {
    pub name: String,
    pub aliases: Vec<String>,
    pub kind: String,
    pub node: String,
    pub online: bool,
    pub busy: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Queued,
    Running,
    Done,
    Failed,
    Cancelled,
    Expired,
}

impl TaskStatus {
    pub fn is_terminal(self) -> bool {
        !matches!(self, TaskStatus::Queued | TaskStatus::Running)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct EventInfo {
    pub source: String,
    #[serde(default)]
    pub from: String,
    #[serde(default)]
    pub subject: String,
    #[serde(default)]
    pub body: String,
}

/// One entry in the room. `role` decides which optional fields are set.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChatMsg {
    pub id: u64,
    pub ts: u64,
    /// "owner", "agent", "system" or "event".
    pub role: String,
    #[serde(default)]
    pub text: String,
    // owner
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub targets: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    // agent
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<TaskStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub meta: Option<String>,
    /// Another member the reply mentions: shown as a "suggest next round" button.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suggest: Option<String>,
    // event
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event: Option<EventInfo>,
}

impl ChatMsg {
    pub fn new(id: u64, ts: u64, role: &str, text: impl Into<String>) -> Self {
        ChatMsg {
            id,
            ts,
            role: role.to_string(),
            text: text.into(),
            targets: Vec::new(),
            note: None,
            agent: None,
            node: None,
            kind: None,
            task_id: None,
            status: None,
            meta: None,
            suggest: None,
            event: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientToHub {
    Auth {
        key: String,
    },
    /// Ask who a draft would go to; the hub answers with `Preview`.
    Preview {
        text: String,
        #[serde(default)]
        sticky: Vec<String>,
    },
    Send {
        text: String,
        /// Current conversation partners, used when the text names nobody.
        #[serde(default)]
        sticky: Vec<String>,
        /// Attach the last N room messages as reference data.
        #[serde(default)]
        context: u32,
        /// Attach an event card's content as untrusted data.
        #[serde(default)]
        event_id: Option<u64>,
    },
    Cancel {
        task_id: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HubToClient {
    AuthFailed,
    Snapshot {
        members: Vec<Member>,
        messages: Vec<ChatMsg>,
        round: u64,
    },
    Members {
        members: Vec<Member>,
    },
    Message {
        msg: ChatMsg,
        round: u64,
    },
    /// Live update of an agent message; `delta` is appended, other fields replace.
    Update {
        id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        delta: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        msg: Option<ChatMsg>,
    },
    Preview {
        targets: Vec<String>,
        explicit: bool,
        switch: bool,
    },
    /// Reply to the sender of `Send`: the new conversation partners.
    Sent {
        targets: Vec<String>,
    },
    Notice {
        text: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_task_frame_is_flat() {
        let f = NodeToHub::Task {
            task_id: "t1".into(),
            event: TaskEvent::Delta { text: "hi".into() },
        };
        let s = serde_json::to_string(&f).unwrap();
        assert_eq!(
            s,
            r#"{"type":"task","task_id":"t1","event":"delta","text":"hi"}"#
        );
        let back: NodeToHub = serde_json::from_str(&s).unwrap();
        assert!(matches!(
            back,
            NodeToHub::Task {
                event: TaskEvent::Delta { .. },
                ..
            }
        ));
    }

    #[test]
    fn finished_round_trips() {
        let f = NodeToHub::Task {
            task_id: "t2".into(),
            event: TaskEvent::Finished {
                outcome: Outcome::Done,
                text: Some("ok".into()),
                usage: Some(Usage {
                    input_tokens: 1,
                    output_tokens: 2,
                    duration_ms: 3,
                }),
                note: None,
            },
        };
        let s = serde_json::to_string(&f).unwrap();
        let back: NodeToHub = serde_json::from_str(&s).unwrap();
        match back {
            NodeToHub::Task {
                event: TaskEvent::Finished { outcome, usage, .. },
                ..
            } => {
                assert_eq!(outcome, Outcome::Done);
                assert_eq!(usage.unwrap().output_tokens, 2);
            }
            _ => panic!("wrong variant"),
        }
    }
}
