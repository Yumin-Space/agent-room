//! Adapters: start the official CLI once for one task and translate its output
//! into task events. The node never reads, copies or forwards any credential:
//! the CLI uses whatever login the user completed on this machine.

use std::path::Path;
use std::process::{ExitStatus, Stdio};
use std::time::{Duration, Instant};

use protocol::{Outcome, TaskEvent, Usage};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::watch;

use crate::config::AgentCfg;

pub type Emit = Box<dyn Fn(TaskEvent) + Send + Sync>;

pub struct Job<'a> {
    pub cfg: &'a AgentCfg,
    pub prompt: String,
    /// Conversation to continue (claude), if any.
    pub resume: Option<String>,
    pub emit: Emit,
    pub cancel: watch::Receiver<bool>,
}

pub struct JobResult {
    pub session: Option<String>,
    pub ok: bool,
}

pub async fn run(job: Job<'_>) -> JobResult {
    match job.cfg.kind.as_str() {
        "echo" => run_echo(job).await,
        kind => run_cli(job, kind).await,
    }
}

// ---------------------------------------------------------------------------
// Simulated agent: lets you try the whole flow without spending any quota.
// ---------------------------------------------------------------------------

async fn run_echo(mut job: Job<'_>) -> JobResult {
    let t0 = Instant::now();
    (job.emit)(TaskEvent::Started);
    let task = job
        .prompt
        .rsplit("任务：")
        .next()
        .unwrap_or(&job.prompt)
        .trim()
        .to_string();
    let reply = format!(
        "（模拟智能体「{}」：没有调用任何模型）\n收到任务：{}\n\n接上真实的 claude 或 codex 后，这里会显示它的回复。",
        job.cfg.name, task
    );
    let chars: Vec<char> = reply.chars().collect();
    for chunk in chars.chunks(3) {
        if *job.cancel.borrow() {
            (job.emit)(finished(Outcome::Cancelled, None, None, None));
            return JobResult {
                session: None,
                ok: false,
            };
        }
        (job.emit)(TaskEvent::Delta {
            text: chunk.iter().collect(),
        });
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(40)) => {}
            _ = job.cancel.changed() => {}
        }
    }
    let usage = Usage {
        input_tokens: 0,
        output_tokens: 0,
        duration_ms: t0.elapsed().as_millis() as u64,
    };
    (job.emit)(finished(Outcome::Done, None, Some(usage), None));
    JobResult {
        session: None,
        ok: true,
    }
}

fn finished(
    outcome: Outcome,
    text: Option<String>,
    usage: Option<Usage>,
    note: Option<String>,
) -> TaskEvent {
    TaskEvent::Finished {
        outcome,
        text,
        usage,
        note,
    }
}

// ---------------------------------------------------------------------------
// Official CLIs
// ---------------------------------------------------------------------------

fn build_args(cfg: &AgentCfg, kind: &str, resume: Option<&str>) -> Vec<String> {
    let mut args: Vec<String> = Vec::new();
    match kind {
        "claude" => {
            // Headless mode of the unmodified CLI; prompt comes from stdin.
            args.extend(
                [
                    "-p",
                    "--output-format",
                    "stream-json",
                    "--verbose",
                    "--include-partial-messages",
                ]
                .map(String::from),
            );
            if let Some(mode) = &cfg.permission_mode {
                args.extend(["--permission-mode".to_string(), mode.clone()]);
            }
            if let Some(id) = resume {
                args.extend(["--resume".to_string(), id.to_string()]);
            }
            args.extend(cfg.extra_args.iter().cloned());
        }
        "codex" => {
            args.extend(["exec", "--json"].map(String::from));
            args.extend(cfg.extra_args.iter().cloned());
            // "-" = read the prompt from stdin.
            args.push("-".into());
        }
        _ => {}
    }
    args
}

fn base_command(program: &str, args: &[String], workdir: Option<&Path>) -> Command {
    let mut c = Command::new(program);
    c.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    if let Some(d) = workdir {
        c.current_dir(d);
    }
    #[cfg(windows)]
    c.creation_flags(0x0800_0000); // CREATE_NO_WINDOW
    c
}

fn spawn(program: &str, args: &[String], workdir: Option<&Path>) -> std::io::Result<Child> {
    match base_command(program, args, workdir).spawn() {
        // npm installs a .cmd shim on Windows, which CreateProcess does not find by name.
        Err(e)
            if cfg!(windows)
                && e.kind() == std::io::ErrorKind::NotFound
                && Path::new(program).extension().is_none() =>
        {
            let mut shim = vec!["/C".to_string(), format!("{program}.cmd")];
            shim.extend(args.iter().cloned());
            base_command("cmd", &shim, workdir).spawn()
        }
        other => other,
    }
}

async fn run_cli(mut job: Job<'_>, kind: &str) -> JobResult {
    let t0 = Instant::now();
    let program = job.cfg.command.clone().unwrap_or_else(|| kind.to_string());
    let args = build_args(job.cfg, kind, job.resume.as_deref());
    let mut child = match spawn(&program, &args, job.cfg.workdir.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            (job.emit)(finished(
                Outcome::Failed,
                None,
                None,
                Some(format!("无法启动 {program}：{e}")),
            ));
            return JobResult {
                session: None,
                ok: false,
            };
        }
    };
    (job.emit)(TaskEvent::Started);

    if let Some(mut stdin) = child.stdin.take() {
        let prompt = job.prompt.clone();
        tokio::spawn(async move {
            let _ = stdin.write_all(prompt.as_bytes()).await;
            let _ = stdin.shutdown().await;
        });
    }
    let stderr_task = child.stderr.take().map(|mut err| {
        tokio::spawn(async move {
            let mut buf = Vec::new();
            let _ = err.read_to_end(&mut buf).await;
            let s = String::from_utf8_lossy(&buf).to_string();
            let tail: String = s
                .chars()
                .rev()
                .take(2000)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect();
            tail
        })
    });
    let stdout = child.stdout.take().expect("piped");
    let mut lines = BufReader::new(stdout).lines();
    let mut parser = Parser::new(kind);
    let deadline = tokio::time::sleep(Duration::from_secs(job.cfg.timeout_secs));
    tokio::pin!(deadline);
    let mut cancel_open = true;

    loop {
        tokio::select! {
            changed = job.cancel.changed(), if cancel_open => {
                if changed.is_err() { cancel_open = false; continue; }
                if *job.cancel.borrow() {
                    let _ = child.kill().await;
                    (job.emit)(finished(Outcome::Cancelled, None, None, None));
                    return JobResult { session: parser.session, ok: false };
                }
            }
            _ = &mut deadline => {
                let _ = child.kill().await;
                (job.emit)(finished(Outcome::Failed, None, None, Some(format!("超时（{} 秒）", job.cfg.timeout_secs))));
                return JobResult { session: parser.session, ok: false };
            }
            line = lines.next_line() => match line {
                Ok(Some(l)) => parser.feed(&l, &job.emit),
                _ => break,
            }
        }
    }

    let status = child.wait().await.ok();
    let stderr = match stderr_task {
        Some(t) => t.await.unwrap_or_default(),
        None => String::new(),
    };
    let (event, ok) = parser.finish(status, &stderr, t0);
    (job.emit)(event);
    JobResult {
        session: parser.session,
        ok,
    }
}

/// Turns one CLI's JSON lines into task events.
struct Parser {
    kind: String,
    session: Option<String>,
    saw_delta: bool,
    has_text: bool,
    pending_break: bool,
    result_text: Option<String>,
    is_error: bool,
    usage: Option<Usage>,
    notes: Vec<String>,
    raw: String,
}

fn s(v: &Value) -> Option<String> {
    v.as_str().map(str::to_string)
}

fn shorten(text: &str, max: usize) -> String {
    let one_line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if one_line.chars().count() <= max {
        one_line
    } else {
        format!("{}…", one_line.chars().take(max).collect::<String>())
    }
}

impl Parser {
    fn new(kind: &str) -> Self {
        Parser {
            kind: kind.to_string(),
            session: None,
            saw_delta: false,
            has_text: false,
            pending_break: false,
            result_text: None,
            is_error: false,
            usage: None,
            notes: Vec::new(),
            raw: String::new(),
        }
    }

    fn text(&mut self, emit: &Emit, t: &str) {
        if t.is_empty() {
            return;
        }
        let mut out = String::new();
        if self.pending_break && self.has_text {
            out.push_str("\n\n");
        }
        self.pending_break = false;
        out.push_str(t);
        self.has_text = true;
        emit(TaskEvent::Delta { text: out });
    }

    fn feed(&mut self, line: &str, emit: &Emit) {
        let Ok(v) = serde_json::from_str::<Value>(line) else {
            if self.raw.len() < 8000 {
                self.raw.push_str(line);
                self.raw.push('\n');
            }
            return;
        };
        if self.kind == "claude" {
            self.feed_claude(&v, emit)
        } else {
            self.feed_codex(&v, emit)
        }
    }

    fn feed_claude(&mut self, v: &Value, emit: &Emit) {
        match v["type"].as_str() {
            Some("system") if v["subtype"] == "init" => self.session = s(&v["session_id"]),
            Some("stream_event") => {
                let ev = &v["event"];
                match ev["type"].as_str() {
                    Some("content_block_start") => {
                        let cb = &ev["content_block"];
                        match cb["type"].as_str() {
                            Some("tool_use") => emit(TaskEvent::Tool {
                                name: s(&cb["name"]).unwrap_or_default(),
                            }),
                            Some("text") => self.pending_break = true,
                            _ => {}
                        }
                    }
                    Some("content_block_delta") if ev["delta"]["type"] == "text_delta" => {
                        self.saw_delta = true;
                        let t = s(&ev["delta"]["text"]).unwrap_or_default();
                        self.text(emit, &t);
                    }
                    _ => {}
                }
            }
            // Older CLIs without partial messages: use whole assistant messages.
            Some("assistant") if !self.saw_delta => {
                if let Some(blocks) = v["message"]["content"].as_array() {
                    for b in blocks {
                        match b["type"].as_str() {
                            Some("text") => {
                                self.pending_break = true;
                                let t = s(&b["text"]).unwrap_or_default();
                                self.text(emit, &t);
                            }
                            Some("tool_use") => emit(TaskEvent::Tool {
                                name: s(&b["name"]).unwrap_or_default(),
                            }),
                            _ => {}
                        }
                    }
                }
            }
            Some("result") => {
                if let Some(id) = s(&v["session_id"]) {
                    self.session = Some(id);
                }
                self.is_error = v["is_error"].as_bool().unwrap_or(false);
                self.result_text = s(&v["result"]);
                let u = &v["usage"];
                let input = [
                    "input_tokens",
                    "cache_creation_input_tokens",
                    "cache_read_input_tokens",
                ]
                .iter()
                .map(|k| u[*k].as_u64().unwrap_or(0))
                .sum();
                self.usage = Some(Usage {
                    input_tokens: input,
                    output_tokens: u["output_tokens"].as_u64().unwrap_or(0),
                    duration_ms: v["duration_ms"].as_u64().unwrap_or(0),
                });
                if let Some(d) = v["permission_denials"].as_array()
                    && !d.is_empty()
                {
                    self.notes
                        .push(format!("{} 个操作被本机权限设置拒绝", d.len()));
                }
            }
            _ => {}
        }
    }

    fn feed_codex(&mut self, v: &Value, emit: &Emit) {
        let item = &v["item"];
        match v["type"].as_str() {
            Some("thread.started") => self.session = s(&v["thread_id"]),
            Some("item.started") => match item["type"].as_str() {
                Some("command_execution") => emit(TaskEvent::Tool {
                    name: format!(
                        "命令 {}",
                        shorten(item["command"].as_str().unwrap_or(""), 60)
                    ),
                }),
                Some("file_change") => emit(TaskEvent::Tool {
                    name: "修改文件".into(),
                }),
                Some("mcp_tool_call") => emit(TaskEvent::Tool {
                    name: s(&item["tool"]).unwrap_or_else(|| "MCP 工具".into()),
                }),
                Some("web_search") => emit(TaskEvent::Tool {
                    name: "网页搜索".into(),
                }),
                _ => {}
            },
            Some("item.completed") if item["type"] == "agent_message" => {
                self.pending_break = true;
                let t = s(&item["text"]).unwrap_or_default();
                self.text(emit, &t);
            }
            Some("turn.completed") => {
                let u = &v["usage"];
                self.usage = Some(Usage {
                    input_tokens: u["input_tokens"].as_u64().unwrap_or(0),
                    output_tokens: u["output_tokens"].as_u64().unwrap_or(0),
                    duration_ms: 0,
                });
            }
            Some("turn.failed") => {
                self.is_error = true;
                if let Some(m) = s(&v["error"]["message"]) {
                    self.notes.push(shorten(&m, 200));
                }
            }
            Some("error") => {
                if let Some(m) = s(&v["message"]) {
                    self.notes.push(shorten(&m, 200));
                }
            }
            _ => {}
        }
    }

    fn finish(
        &mut self,
        status: Option<ExitStatus>,
        stderr: &str,
        t0: Instant,
    ) -> (TaskEvent, bool) {
        let exited_ok = status.is_some_and(|s| s.success());
        let ok = exited_ok && !self.is_error;
        let mut usage = self.usage.clone().unwrap_or_default();
        if usage.duration_ms == 0 {
            usage.duration_ms = t0.elapsed().as_millis() as u64;
        }
        let mut text = self.result_text.clone();
        if text.is_none() && !self.has_text && !self.raw.trim().is_empty() {
            text = Some(self.raw.trim().to_string());
        }
        let mut notes = self.notes.clone();
        if !ok {
            if !exited_ok && let Some(code) = status.and_then(|s| s.code()) {
                notes.push(format!("退出码 {code}"));
            }
            if let Some(last) = stderr.lines().rev().find(|l| !l.trim().is_empty()) {
                notes.push(shorten(last, 200));
            }
        }
        let note = (!notes.is_empty()).then(|| notes.join("；"));
        let outcome = if ok { Outcome::Done } else { Outcome::Failed };
        (finished(outcome, text, Some(usage), note), ok)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    fn collect() -> (Emit, Arc<Mutex<Vec<TaskEvent>>>) {
        let out = Arc::new(Mutex::new(Vec::new()));
        let o = out.clone();
        (Box::new(move |e| o.lock().unwrap().push(e)), out)
    }

    fn deltas(events: &[TaskEvent]) -> String {
        events
            .iter()
            .filter_map(|e| match e {
                TaskEvent::Delta { text } => Some(text.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn claude_stream_json_with_partial_messages() {
        let (emit, out) = collect();
        let mut p = Parser::new("claude");
        for l in [
            r#"{"type":"system","subtype":"init","session_id":"s1"}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"text"}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"我看一下"}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"tool_use","name":"Bash"}}}"#,
            r#"{"type":"assistant","message":{"content":[{"type":"text","text":"我看一下"}]}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_start","content_block":{"type":"text"}}}"#,
            r#"{"type":"stream_event","event":{"type":"content_block_delta","delta":{"type":"text_delta","text":"磁盘已用 41%"}}}"#,
            r#"{"type":"result","is_error":false,"result":"磁盘已用 41%","session_id":"s1","duration_ms":5000,"usage":{"input_tokens":10,"cache_read_input_tokens":90,"output_tokens":20}}"#,
        ] {
            p.feed(l, &emit);
        }
        let events = out.lock().unwrap().clone();
        assert_eq!(deltas(&events), "我看一下\n\n磁盘已用 41%");
        assert!(
            events
                .iter()
                .any(|e| matches!(e, TaskEvent::Tool { name } if name == "Bash"))
        );
        assert_eq!(p.session.as_deref(), Some("s1"));
        let (fin, ok) = p.finish(None, "", Instant::now());
        // No exit status (not spawned in this test) counts as failure.
        assert!(!ok);
        let TaskEvent::Finished { usage, .. } = fin else {
            panic!()
        };
        assert_eq!(usage.unwrap().input_tokens, 100);
    }

    #[test]
    fn claude_error_result_is_reported() {
        let (emit, out) = collect();
        let mut p = Parser::new("claude");
        p.feed(r#"{"type":"assistant","message":{"content":[{"type":"text","text":"Not logged in · Please run /login"}]}}"#, &emit);
        p.feed(r#"{"type":"result","is_error":true,"result":"Not logged in · Please run /login","session_id":"x","usage":{}}"#, &emit);
        assert_eq!(
            deltas(&out.lock().unwrap()),
            "Not logged in · Please run /login"
        );
        assert!(p.is_error);
    }

    #[test]
    fn codex_json_events() {
        let (emit, out) = collect();
        let mut p = Parser::new("codex");
        for l in [
            r#"{"type":"thread.started","thread_id":"th1"}"#,
            r#"{"type":"item.started","item":{"id":"i0","type":"command_execution","command":"ls -la"}}"#,
            r#"{"type":"item.completed","item":{"id":"i1","type":"agent_message","text":"一共 3 个文件"}}"#,
            r#"{"type":"turn.completed","usage":{"input_tokens":50,"cached_input_tokens":0,"output_tokens":7}}"#,
        ] {
            p.feed(l, &emit);
        }
        let events = out.lock().unwrap().clone();
        assert_eq!(deltas(&events), "一共 3 个文件");
        assert!(
            events
                .iter()
                .any(|e| matches!(e, TaskEvent::Tool { name } if name.contains("ls -la")))
        );
        assert_eq!(p.session.as_deref(), Some("th1"));
        assert_eq!(p.usage.as_ref().unwrap().output_tokens, 7);
    }

    #[test]
    fn claude_args_never_skip_permissions() {
        let cfg = AgentCfg {
            name: "a".into(),
            aliases: vec![],
            kind: "claude".into(),
            command: None,
            workdir: None,
            permission_mode: Some("acceptEdits".into()),
            extra_args: vec![],
            timeout_secs: 10,
            resume: true,
        };
        let args = build_args(&cfg, "claude", Some("s1"));
        assert!(args.contains(&"--resume".to_string()));
        assert!(
            !args
                .iter()
                .any(|a| a.contains("dangerously") || a == "--bare")
        );
    }
}
