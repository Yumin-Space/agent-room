//! Local configuration. Limits set here (which agents, which folder, which
//! permission mode) cannot be widened by the hub.

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// e.g. ws://192.168.1.10:8080/ws/node
    pub hub: String,
    pub key: String,
    /// This machine's display name in the room.
    pub node: String,
    #[serde(rename = "agent")]
    pub agents: Vec<AgentCfg>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentCfg {
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    /// "claude", "codex" or "echo" (a simulated agent for trying things out).
    pub kind: String,
    /// Path to the CLI; defaults to "claude" / "codex" on PATH.
    #[serde(default)]
    pub command: Option<String>,
    /// Folder the agent works in.
    #[serde(default)]
    pub workdir: Option<PathBuf>,
    /// claude only: passed as --permission-mode (default, acceptEdits, plan, ...).
    #[serde(default)]
    pub permission_mode: Option<String>,
    /// Extra arguments appended as-is.
    #[serde(default)]
    pub extra_args: Vec<String>,
    #[serde(default = "default_timeout")]
    pub timeout_secs: u64,
    /// claude only: continue the previous conversation on the next task.
    #[serde(default = "default_true")]
    pub resume: bool,
}

fn default_timeout() -> u64 {
    900
}
fn default_true() -> bool {
    true
}

impl Config {
    pub fn load(path: &Path) -> anyhow::Result<Config> {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read {}", path.display()))?;
        let cfg: Config =
            toml::from_str(&raw).with_context(|| format!("invalid {}", path.display()))?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn validate(&self) -> anyhow::Result<()> {
        if !(self.hub.starts_with("ws://") || self.hub.starts_with("wss://")) {
            bail!("hub must start with ws:// or wss://");
        }
        if self.agents.is_empty() {
            bail!("configure at least one [[agent]]");
        }
        for a in &self.agents {
            if !matches!(a.kind.as_str(), "claude" | "codex" | "echo") {
                bail!("agent {}: kind must be claude, codex or echo", a.name);
            }
            if let Some(d) = &a.workdir
                && !d.is_dir()
            {
                bail!("agent {}: workdir {} does not exist", a.name, d.display());
            }
            if a.permission_mode.as_deref() == Some("bypassPermissions") {
                bail!("agent {}: bypassPermissions is not allowed", a.name);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_config_parses() {
        let raw = include_str!("../../../node.example.toml");
        let cfg: Config = toml::from_str(raw).unwrap();
        assert!(cfg.agents.iter().any(|a| a.kind == "echo"));
    }

    #[test]
    fn rejects_bypass() {
        let cfg: Config = toml::from_str(
            r#"hub = "ws://h/ws/node"
               key = "k"
               node = "n"
               [[agent]]
               name = "a"
               kind = "claude"
               permission_mode = "bypassPermissions""#,
        )
        .unwrap();
        assert!(cfg.validate().is_err());
    }
}
