# agent-room

自托管的“群聊”：你当群主，在一个网页里用名字点名，指挥自己各台电脑上的 AI 编程智能体干活。

- **一个群**：手机或电脑打开网页就能用，支持语音输入。
- **点名才干活**：说“小克，看一下磁盘”，只有小克那台电脑会启动一次智能体；其他成员不运行、不消耗额度。
- **每一轮由你发起**：智能体回复一次就停下。它在回复里提到别人，只会出现“建议下一轮”按钮，由你决定点不点。
- **事件卡片**：新邮件等事件以卡片出现在群里，不会自动唤醒任何智能体。
- **只用官方命令行**：每台电脑上调用的是你自己安装、自己登录的官方 CLI（目前支持 Claude Code 和 Codex）。本项目不读取、不复制、不转发任何登录凭据。

> 状态：v0.1 开发中，目前只适合在家里的局域网里自用。

## 组成

```
手机 / 电脑浏览器 ──局域网──▶ agent-room（群聊中心，不执行任何代码）
                                ▲  小程序主动连上来，不开端口
                 ┌──────────────┼──────────────┐
         agent-room-node  agent-room-node  agent-room-node
            （Windows）       （Mac）       （Linux 服务器）
                 │              │              │
          本机官方 CLI（claude / codex），用你自己的账号登录
```

| 部分 | 说明 |
|---|---|
| `crates/hub` | 群聊中心：网页、消息记录、按名字派发、事件接口 |
| `crates/node` | 每台电脑一个：等待点名，启动一次本机 CLI，把回复实时传回群里 |
| `crates/protocol` | 两者之间的消息格式 |

## 快速试用（不花额度）

需要 Rust 1.85 以上。

```powershell
cargo build --release
```

**1. 启动 Hub**（在家用服务器或任意一台电脑上）：

```powershell
./target/release/agent-room --listen 0.0.0.0:8080 --data ./data
```

启动日志里会显示访问密钥，也保存在 `data/key.txt`。

**2. 启动小程序**：把 `node.example.toml` 复制成 `node.toml`，填上 Hub 地址和密钥。示例配置里有一个“模拟”成员，不调用任何模型。

```powershell
./target/release/agent-room-node --config node.toml
```

**3. 打开网页**：浏览器访问 `http://Hub的IP:8080`，输入密钥，然后发一句“模拟，你好”。

## 接入真实智能体

先在那台电脑上用官方方式安装并登录（运行一次 `claude` 或 `codex`），再在 `node.toml` 里加一个成员：

```toml
[[agent]]
name = "小克"
aliases = ["小可", "小课"]   # 语音识别常见的同音错字
kind = "claude"
workdir = "D:/projects"
permission_mode = "default"  # 不允许 bypassPermissions
```

- 被点名时，小程序以非交互模式运行一次 `claude -p`（或 `codex exec`），任务内容通过标准输入传入。
- 同一个成员默认接着上次的对话；说“新话题，……”就从头开始。
- 允许做什么由这台电脑上的配置决定，Hub 无法远程放宽。

## 用法

| 说法 | 效果 |
|---|---|
| `小克，看一下磁盘` | 只派给小克 |
| `小克和小科，各出一个方案` | 两个人各跑一次 |
| `大家，报一下状态` | 所有在线成员各跑一次 |
| `再检查一遍`（不带名字） | 发给当前对话对象；没有对话对象就只留在群里，不派发 |
| `换小科` | 只切换对话对象，不派发 |
| `新话题，……` | 不接上次的对话，从头开始 |

输入框右上角可以选择“附带最近 N 条”群聊记录。默认不附带，最省额度。

## 推送事件

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8080/api/events `
  -Headers @{ Authorization = "Bearer <访问密钥>" } -ContentType "application/json" `
  -Body '{"source":"mail","from":"alice@example.com","subject":"下周会议","body":"..."}'
```

事件只显示成卡片。你点“让某某起草回复”，事件内容才会作为**不可信资料**交给那个成员。

## 合规原则

- 只调用用户本机上未修改的官方 CLI，使用用户自己完成的登录；不提供任何“用某某账号登录”的功能。
- 只有群主的消息能开启一轮，智能体之间不会自动对话。
- 需要无人值守的自动化时，请改用各家的 API 密钥。
- 不收集对话用于任何模型训练。
- 只面向单用户自托管，不做托管服务，不共享订阅。

## 开发

```powershell
cargo test
```

```powershell
cargo clippy --all-targets
```

设计说明见 [docs/design.md](docs/design.md)。

## 许可证

[Apache-2.0](LICENSE)
