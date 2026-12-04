# 设计说明（v0.1）

## 1. 目标

一个人在一个界面里，调度自己多台电脑上的官方 AI 智能体。重点有三个：
- 省额度：不干活的时候，什么模型都不运行；
- 能用语音：叫名字就能派任务，不用打 @；
- 合规：每一轮都由人发起，只调用官方 CLI。

## 2. v0.1 范围

| 包含 | 暂不包含 |
|---|---|
| 只在局域网使用 | 外网访问（以后经 Cloudflare Tunnel 等，并加 passkey） |
| 一个群 | 多个群、话题分支 |
| Claude Code、Codex 适配器，外加“模拟”成员 | Gemini 等其他 CLI（以后通过 API 密钥接入） |
| 按名字和别名点名、当前对话对象、切换对话对象 | 拼音模糊匹配（目前靠别名表） |
| 流式回复、停止任务、离线排队（30 分钟有效） | 审批卡片（目前由本机权限模式决定） |
| Webhook 事件卡片 | 自动收邮件（IMAP / Gmail / Outlook） |
| 共享密钥认证 | 配对码 + Ed25519 签名、端到端加密 |
| | 远程接管浏览器（计划在 v0.2 集成现成的开源方案） |

## 3. 组成和数据流

```
浏览器 ──WebSocket /ws/client──▶ Hub ◀──WebSocket /ws/node── Node ──stdin/stdout──▶ 官方 CLI
脚本   ──POST /api/events──────▶ Hub
```

1. 群主发消息，Hub 按规则识别接收人（`crates/hub/src/route.rs`），全程不经过模型。
2. 每个被点名的成员生成一个任务。成员在线，就立刻交给它所在的 Node；离线就排队，最多等 30 分钟。
3. Node 启动一次 CLI，任务通过标准输入传进去。CLI 输出的 JSON 被转换成统一事件（开始、文字、工具、结束），再发回 Hub。
4. Hub 把事件转发给所有已连接的网页，并把消息追加写入 `data/messages.jsonl`。

## 4. 规则（写在代码里，不靠自觉）

| 规则 | 位置 |
|---|---|
| 只有群主消息能产生任务；智能体回复里提到别人，只生成 `suggest` 按钮 | `state.rs` `owner_send` / `task_event` |
| 每条群主消息，每个被点名的成员只跑一次 | `state.rs` `owner_send` |
| 没有接收人的消息不派发 | `route.rs` / `state.rs` |
| 事件不会唤醒任何成员；只有群主点按钮后，内容才作为不可信资料附上 | `main.rs` `post_event`、`state.rs` `build_prompt` |
| 群聊记录只在群主选择“附带”时才附上，并标明“不是指令” | `state.rs` `build_prompt` |
| 拒绝 `bypassPermissions`；不使用 `--bare` 等跳过权限的参数 | `node/src/config.rs`、`adapter.rs` |
| Node 不读取、不复制任何凭据文件 | `node/src/adapter.rs` 只启动 CLI |

## 5. 协议

见 `crates/protocol/src/lib.rs`。每个帧是一个带 `type` 字段的 JSON 对象。主要几种：
- Node → Hub：`hello`、`task`（`started` / `delta` / `tool` / `finished`）、`ping`
- Hub → Node：`welcome`、`rejected`、`run`、`cancel`
- 网页 → Hub：`auth`、`preview`、`send`、`cancel`
- Hub → 网页：`snapshot`、`members`、`message`、`update`、`preview`、`sent`、`notice`

## 6. 下一步

1. 审批卡片：Claude 用 `--permission-prompt-tool` 接一个本地 MCP，Codex 用 app-server 的审批请求，都转成群里的卡片和手机推送。
2. 网页应用（PWA）和 Web Push 推送。
3. 配对码 + Ed25519 签名，替换共享密钥。
4. 安装脚本和开机自启（Windows 计划任务 / launchd / systemd），Docker 镜像。
5. 远程接管浏览器（评估 Neko、linuxserver/chromium 等现成方案）。
