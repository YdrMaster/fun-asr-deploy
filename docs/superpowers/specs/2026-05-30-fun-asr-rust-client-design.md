# Fun-ASR-Nano Rust 客户端设计文档

## 背景

`serve_realtime_ws.py` 提供了基于 vLLM 的实时语音识别 WebSocket 服务。现有 Python 客户端 (`client_python.py`) 支持麦克风实时录制和音频文件流式发送。本项目将其客户端部分重构为 Rust，以获得更好的性能、部署便利性和终端体验。

## 约束与决策

- **只支持麦克风模式**：文件模式不在本阶段范围内。
- **2 阶段开发**：先完成 `fun-asr-client` lib crate + 日志打印 bin；lib 调试锁定后再开发 ratatui bin。
- **统一 Event 总线**：lib 对外暴露单个 `broadcast::Receiver<Event>`，所有状态变化、识别结果、原始音频都通过该 channel 推送。
- **音频采集与 WS 完全解耦**：服务端不存在时也能启动麦克风，WS 连接/断开不影响录音。
- **原始音频广播可开关**：通过 `ServiceController` 控制，关闭后 event channel 不再收到 `AudioFrame`，零拷贝开销。
- **Event 暂不含统计信息**：不包含音量等派生统计。
- **WS 收发独立**：全双工协议，send 和 recv 为独立异步任务。
- **内部自动重连**：外部只需设置/移除服务端地址，内部控制连接与定时重试。
- **ServiceController 全 sync API**：方便外部调用。

---

## 第 1 节：整体架构与模块划分

`fun-asr-client` lib crate 内部划分为 4 个模块：

| 模块 | 职责 |
|------|------|
| `audio` | cpal 音频采集。启动后独立运行，不依赖任何网络状态。 |
| `websocket` | WebSocket 底层 I/O。提供全双工的 send/recv 能力，本身不管理重连策略。 |
| `session` | 协议状态机 + 连接管理。包含 `connection_manager` task：根据外部设置的端点 URL，自动执行“连接 → 失败重试 → 断开 → 再重试”的循环。同时管理 `START`/`STOP`/`HOTWORDS` 命令和 JSON 解析。 |
| `controller` | 公共 API。`ServiceController` 聚合以上模块，对外暴露统一的 `broadcast::Receiver<Event>` 和配置方法。 |

**关键原则：** `audio::AudioCapture` 在 `ServiceController::new()` 时就启动，无论 WS 是否连接。

```mermaid
flowchart LR
    subgraph Audio["audio 模块"]
        cpal["cpal callback"] --> audio_tx["audio_tx (mpsc)"]
    end

    subgraph Controller["controller 模块"]
        sc["ServiceController"]
        event_tx["event_tx (broadcast)"]
        sc -->|set_server / set_hotwords / set_audio_broadcast| session_ctrl["session 控制 channel"]
    end

    subgraph Session["session 模块"]
        cm["connection_manager task"]
        ws_send["ws_send task"]
        ws_recv["ws_recv task"]
        proto["协议状态机"]
    end

    subgraph WS["websocket 模块"]
        ws_conn["WsConnection"]
    end

    subgraph Bin["bin crate"]
        event_rx["event_rx"]
        log["日志打印 / TUI"]
    end

    audio_tx --> ws_send
    ws_send --> ws_conn
    ws_conn --> ws_recv
    ws_recv --> proto
    proto -->|Event::Result / Event::Connected / Event::Disconnected| event_tx
    cm -->|启动/停止| ws_conn
    session_ctrl --> cm

    audio_tx -->|开关控制| event_tx
    event_tx --> event_rx
    event_rx --> log
```

---

## 第 2 节：公共 API 与 Event 类型

### Config

启动时一次性预置所有配置：

```rust
pub struct Config {
    pub audio: AudioConfig,
    pub server_url: Option<String>,
    pub hotwords: Vec<String>,
    pub audio_broadcast: bool,
}

pub struct AudioConfig {
    pub sample_rate: u32,       // 默认 16000
    pub channels: u16,          // 默认 1
    pub chunk_duration_ms: u64, // 默认 100
}
```

### Event

统一事件总线，对外暴露的唯一直出接口：

```rust
pub enum Event {
    Connected,
    Disconnected,
    Result(AsrResult),
    AudioFrame(AudioFrame),
    Error(Error),
}
```

### AsrResult

映射服务端 JSON：

```rust
pub struct AsrResult {
    pub sentences: Vec<Sentence>,
    pub partial: String,
    pub partial_start_ms: u64,
    pub duration_ms: u64,
    pub is_final: bool,
}

pub struct Sentence {
    pub start_ms: u64,
    pub end_ms: u64,
    pub speaker: Option<u32>,
    pub text: String,
}
```

### AudioFrame

```rust
pub struct AudioFrame {
    pub sample_rate: u32,
    pub data: Arc<[i16]>,
}
```

使用 `Arc<[i16]>` 而非 `Vec<i16>`，因为 `broadcast::Receiver` 要求 `Event: Clone`，`Arc` 的 `Clone` 只递增引用计数，避免每次广播都给所有消费者做音频数据的 deep copy。

### Error

```rust
#[derive(Debug, Clone)]
pub enum Error {
    WebSocket(String),
    Audio(String),
    Protocol(String),
    Config(String),
}
```

### ServiceController

全部为 sync 方法：

```rust
pub struct ServiceController { /* ... */ }

impl ServiceController {
    /// 启动音频采集，按 config 预置状态运行
    pub fn new(config: Config) -> Result<(Self, broadcast::Receiver<Event>), Error>;

    /// 设置/移除服务端地址。Some(url) 启动自动连接+失败重试；None 断开并停止重试。
    pub fn set_server(&self, url: Option<String>);

    /// 设置热词。连接前会在握手后自动发送；连接中立即发送。
    pub fn set_hotwords(&self, hotwords: Vec<String>);

    /// 开关原始音频广播。false 时 event_rx 不再收到 AudioFrame。
    pub fn set_audio_broadcast(&self, enabled: bool);

    /// 发送关闭信号，消耗 self。后台 task 通过内部 channel 感知后自行结束。
    pub fn shutdown(self);
}
```

**为什么 `shutdown` 也是 sync：** 内部持有一个 `mpsc::Sender<CtrlCmd>`，`shutdown` 发送 `CtrlCmd::Shutdown` 后 `self` 被 drop。各后台 task 的 `tokio::select!` 中监听对应的 `ctrl_rx`，收到后 break。无需外部 await。

```mermaid
sequenceDiagram
    participant Bin as bin crate
    participant SC as ServiceController
    participant EventRx as broadcast::Receiver<Event>

    Note over Bin: Config { audio, server_url: Some(url), hotwords, audio_broadcast: true }
    Bin->>SC: new(config)
    SC-->>Bin: (controller, event_rx)
    Note over SC: 音频采集立即启动<br/>WS 自动连接+重试

    EventRx-->>Bin: Event::Connected
    EventRx-->>Bin: Event::AudioFrame
    EventRx-->>Bin: Event::Result

    Bin->>SC: set_server(None)
    EventRx-->>Bin: Event::Disconnected

    Bin->>SC: shutdown()
    Note over SC: 发送关闭信号，所有 task 结束
```

---

## 第 3 节：内部 Task 与数据流

### Task 列表（5 个）

| # | Task | 生命周期 | 职责 |
|---|------|----------|------|
| 1 | `audio_capture_task` | 与 ServiceController 同生共死 | cpal callback → `AudioFrame` → `internal_audio_tx`（broadcast） |
| 2 | `event_audio_bridge` | 与 ServiceController 同生共死 | 订阅 `internal_audio_rx` → 检查开关 → `Event::AudioFrame` → `event_tx` |
| 3 | `connection_manager` | 与 ServiceController 同生共死 | 根据 `server_url` 自动连接/断开/重试 |
| 4 | `ws_send_task` | 仅在 WS 连接期间存活 | 订阅 `internal_audio_rx` + 接收 `WsSendCmd` → WS sink |
| 5 | `ws_recv_task` | 仅在 WS 连接期间存活 | WS stream → 解析 JSON → `event_tx` |

### 数据流

```mermaid
flowchart LR
    subgraph AudioModule["audio 模块"]
        cpal["cpal callback<br/>(sync)"]
        raw_tx["raw_audio_tx<br/>(mpsc bounded)"]
        raw_rx["raw_audio_rx"]
        audio_task["audio_capture_task"]
        int_audio_tx["internal_audio_tx<br/>(broadcast)"]
    end

    subgraph Controller["controller 模块"]
        sc["ServiceController"]
        ctrl_tx["ctrl_tx (mpsc)"]
        ctrl_rx["ctrl_rx"]
        url_tx["url_tx (watch)"]
        url_rx["url_rx"]
        switch["audio_broadcast<br/>AtomicBool"]
        event_tx["event_tx (broadcast)"]
    end

    subgraph Session["session 模块"]
        cm["connection_manager<br/>task"]
        ws_send["ws_send_task"]
        ws_recv["ws_recv_task"]
        bridge["event_audio_bridge<br/>task"]
    end

    subgraph WS["websocket"]
        sink["WS Sink"]
        stream["WS Stream"]
        server["FunASR Server"]
    end

    subgraph Bin["bin crate"]
        event_rx["event_rx"]
    end

    cpal -->|try_send| raw_tx
    raw_tx --> raw_rx
    raw_rx --> audio_task
    audio_task -->|"AudioFrame<br/>Arc of i16"| int_audio_tx
    int_audio_tx -->|subscribe| ws_send
    int_audio_tx -->|subscribe| bridge

    sc --> ctrl_tx
    sc --> url_tx
    ctrl_tx --> ctrl_rx
    url_tx --> url_rx

    bridge -->|if switch=true| event_tx
    event_tx --> event_rx

    url_rx --> cm
    ctrl_rx --> cm
    cm -->|WsSendCmd| ws_send
    cm -->|"spawn +<br/>cancel token"| ws_send
    cm -->|"spawn +<br/>cancel token"| ws_recv

    ws_send -->|Message::Binary| sink
    ws_send -->|Message::Text<br/>START/STOP/HOTWORDS| sink
    sink --> server
    server --> stream
    stream --> ws_recv
    ws_recv -->|Event::Result<br/>Event::Error| event_tx
    cm -->|Event::Connected<br/>Event::Disconnected| event_tx
```

#### 图例说明

**模块**

| 标识符 | 说明 |
|--------|------|
| `AudioModule` | audio 模块：麦克风采集，运行在非网络依赖的独立线程+task。 |
| `Controller` | controller 模块：公共 API 层，`ServiceController` 及控制原语管理。 |
| `Session` | session 模块：协议状态机 + 连接管理。 |
| `WS` | WebSocket I/O 层，含与服务端的实际网络连接。 |
| `Bin` | 使用 lib 的外部程序（日志 bin / ratatui bin）。 |

**节点**

| 标识符 | 所属模块 | 说明 |
|--------|----------|------|
| `cpal` | audio | 系统音频回调（sync 线程），由 OS 定期触发带回 PCM 数据。 |
| `raw_tx` / `raw_rx` | audio | `mpsc::bounded_channel` 两端，桥接 cpal callback 与 tokio task。 |
| `audio_task` | audio | tokio task，从 `raw_rx` 读取并打包为 `AudioFrame` 广播。 |
| `int_audio_tx` | audio | `broadcast::Sender<AudioFrame>`，lib 内部音频总线根节点。 |
| `sc` | controller | `ServiceController`，对外暴露的公共 API。 |
| `ctrl_tx` / `ctrl_rx` | controller | `mpsc` 控制 channel，传递 `set_server`/`shutdown` 等命令。 |
| `url_tx` / `url_rx` | controller | `watch` channel，通知服务端地址变化。 |
| `switch` | controller | `AtomicBool`，`set_audio_broadcast` 设置的开关量。 |
| `event_tx` / `event_rx` | controller / Bin | `broadcast::Sender/Receiver<Event>`，统一事件总线。 |
| `cm` | session | `connection_manager`，自动管理连接生命周期。 |
| `ws_send` | session | WS 连接期间的 send task，从 audio 广播订阅并写 WS sink。 |
| `ws_recv` | session | WS 连接期间的 recv task，读 WS stream 并解析 JSON。 |
| `bridge` | session | `event_audio_bridge`，根据 `switch` 把音频帧转发到 `event_tx`。 |
| `sink` / `stream` | WS | WS 连接的写入端/读取端（`tokio-tungstenite` split 产出）。 |
| `server` | WS | FunASR 服务端（`serve_realtime_ws.py`）。 |

**边**

| 起点 → 终点 | 标签 | 说明 |
|-------------|------|------|
| `cpal → raw_tx` | `try_send` | cpal callback 尝试投递，channel 满则丢帧。 |
| `audio_task → int_audio_tx` | `AudioFrame` | 打包后的音频进入内部广播总线。 |
| `int_audio_tx → ws_send` / `bridge` | `subscribe` | 两个 task 独立订阅音频广播。 |
| `sc → ctrl_tx` / `url_tx` | — | ServiceController 持有控制/URL channel 发送端。 |
| `bridge → event_tx` | `if switch=true` | 仅开关打开时外发 `Event::AudioFrame`。 |
| `cm → ws_send` | `WsSendCmd` | connection_manager 向 send task 发命令（START/STOP/HOTWORDS）。 |
| `cm → ws_send` / `ws_recv` | `spawn + cancel token` | 连接时 spawn，断开时 cancel 通知停止。 |
| `ws_send → sink` | `Message::Binary/Text` | 音频 binary + 协议命令 text 发送。 |
| `ws_recv → event_tx` | `Event::Result/Error` | 解析后的结果/错误推入统一总线。 |
| `cm → event_tx` | `Event::Connected/Disconnected` | 连接状态变化事件。 |

**关键设计**

- **cpal → tokio 桥接**：cpal callback 运行在系统音频线程，通过 `mpsc::bounded_channel` 的 `try_send` 投递；channel 满则丢帧，通过 `Event::Error` 上报一次避免刷屏。
- **为何用 broadcast**：`AudioFrame.data` 是 `Arc<[i16]>`，broadcast 的 clone 只改引用计数，ws_send_task 和 event_audio_bridge 独立消费互不阻塞。

### connection_manager 连接/断开时序

```mermaid
sequenceDiagram
    participant CM as connection_manager
    participant WS as WS Server
    participant WSS as ws_send_task
    participant WSR as ws_recv_task
    participant EVT as event_tx

    Note over CM: server_url = Some(url)
    CM->>WS: connect().await
    WS-->>CM: Ok(ws)
    CM->>EVT: Event::Connected

    CM->>WSS: spawn(ws_sink, audio_rx, cmd_rx, cancel)
    CM->>WSR: spawn(ws_stream, event_tx, cancel)
    CM->>WSS: WsSendCmd::Text("START")
    WSS->>WS: Message::Text("START")

    loop Audio Streaming
        WSS->>WS: Message::Binary(AudioFrame)
        WS-->>WSR: Message::Text(JSON)
        WSR->>EVT: Event::Result
    end

    Note over CM: url 被设为 None / 连接断开
    CM->>WSS: WsSendCmd::Text("STOP")
    WSS->>WS: Message::Text("STOP")

    WS-->>WSR: Message::Text({"event":"stopped", ...})
    WSR->>EVT: Event::Result(is_final=true)
    WSR->>WSR: break

    CM->>CM: cancel.cancel()
    CM->>WSS: await (timeout 2s)
    CM->>WSR: await (timeout 2s)
    CM->>EVT: Event::Disconnected

    alt url 仍为 Some
        Note over CM: sleep(RETRY_INTERVAL)
        CM->>CM: 再次尝试连接
    end
```

### ws_recv_task 结束条件

- 收到 `{"event": "stopped"}` 或 `is_final: true` 的 Result → 自然结束
- WS stream 返回 `Close` 或 `Err` → 结束
- `cancel.cancelled()` → 结束


## 第 4 节：错误处理与生命周期

### 错误传播策略

| 来源 | 行为 | 上报方式 |
|------|------|----------|
| cpal 启动失败（设备不可用、格式不支持） | `ServiceController::new()` 直接返回 `Err(Error::Config/Audio)` | 启动时失败，不上 event 总线 |
| cpal 运行中回调异常 | 尝试恢复，若持续失败则 audio task 结束 | `Event::Error(Audio(...))` |
| WS 连接失败 / IO 错误 | 自动断开，等待重试 | `Event::Error(WebSocket(...))` |
| JSON 解析失败 | 丢弃该消息，不中断连接 | `Event::Error(Protocol(...))` |

**原则**：lib 内部永不 panic，所有运行时异常通过 `Event::Error` 上报，由 bin 决定如何展示。

### 生命周期管理

**全局关闭信号**：使用层次化 `CancellationToken`：

```mermaid
flowchart TD
    root["root token<br/>(ServiceController)"]
    audio_t["audio_capture_task"]
    bridge_t["event_audio_bridge"]
    cm_t["connection_manager"]
    ws_send_t["ws_send_task"]
    ws_recv_t["ws_recv_task"]

    root -->|child_token| audio_t
    root -->|child_token| bridge_t
    root -->|child_token| cm_t
    cm_t -->|child_token| ws_send_t
    cm_t -->|child_token| ws_recv_t
```

**`shutdown()` 流程**：

```mermaid
sequenceDiagram
    participant Bin as bin crate
    participant SC as ServiceController
    participant Root as root token
    participant AT as audio_capture_task
    participant BT as event_audio_bridge
    participant CM as connection_manager

    Bin->>SC: shutdown()
    SC->>Root: cancel()
    Root-->>AT: cancelled()
    Root-->>BT: cancelled()
    Root-->>CM: cancelled()

    AT->>AT: break loop, drop cpal Stream
    BT->>BT: break loop
    CM->>CM: send STOP, cancel child tokens
    CM->>CM: await ws_send/ws_recv (timeout 2s)
    CM->>CM: break loop

    Note over AT,CM: 所有 task 结束后<br/>ServiceController 被 drop
```

**各 task 的循环范式**：

```rust
loop {
    tokio::select! {
        _ = cancel_token.cancelled() => break,
        // 业务分支
    }
}
```

### 重连策略

- **多级退避**：`1s → 5s → 10s → 30s → 60s`，此后固定在 60s
- **首次连接失败也重试**：`new()` 时如果 `server_url` 为 `Some`，connection_manager 立即尝试连接
- **重置时机**：连接成功后退避计数器重置为 0
- **停止条件**：用户调用 `set_server(None)` 后，不再重试
- **断开后行为**：WS 意外断开 → `Event::Disconnected` → 按当前退避级别 sleep → 若 url 仍为 `Some` 再次尝试

### 音频采集独立性

`audio_capture_task` 的循环**不持有任何 WS 状态**，只依赖：
1. cpal Stream（系统音频线程持续回调）
2. `raw_audio_rx`（mpsc）
3. `cancel_token`（全局关闭）

即使 `connection_manager` 连续重连失败 100 次，麦克风采集始终运行。`audio_capture_task` 与 `event_audio_bridge` 之间通过 `broadcast` 解耦，即使 bridge 因消费慢而 lag，audio task 也不会阻塞（broadcast 满时旧消息被丢弃）。


## 第 5 节：第一阶段开发范围

**目标**：lib crate 功能完整 + 日志打印 bin 可运行调通，然后锁定 lib 接口。

### lib crate 交付范围

| 模块 | 交付内容 |
|------|----------|
| `audio` | cpal 设备枚举、Stream 构建、`AudioFrame` 生产、`Arc<[i16]>` 广播 |
| `websocket` | `tokio-tungstenite` 连接封装（connect / split sink+stream） |
| `session` | `connection_manager`（多级退避重连）、`ws_send_task`、`ws_recv_task`、JSON 解析为 `AsrResult`、协议命令（`START`/`STOP`/`HOTWORDS`） |
| `controller` | `ServiceController`（全 sync API）、`Config`、`Event` 类型定义 |

### 技术依赖

```toml
[dependencies]
tokio = { version = "1", features = ["rt-multi-thread", "sync", "time", "signal"] }
tokio-tungstenite = "0.24"
cpal = "0.15"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
log = "0.4"
tokio-util = "0.7"  # CancellationToken
```

### bin crate（第一阶段）行为

- 无命令行参数，配置（server url、hotwords、audio_broadcast）直接硬编码在 `main()` 中
- `#[tokio::main]` 异步入口，构建 `Config` 后调用 `ServiceController::new()`
- `tokio::spawn` 一个 task 循环 `event_rx.recv().await`，用 `log::info!` / `log::debug!` 打印每种事件
- 主线程 `tokio::signal::ctrl_c().await` 后调用 `controller.shutdown()`
- 使用 `env_logger` 做日志门面后端

### 验收标准

| # | 场景 | 预期行为 |
|---|------|----------|
| 1 | 不启动服务端，直接运行 bin | 麦克风采集启动，无 panic，可选收到 `Event::Error(WebSocket(...))` + 退避重试日志 |
| 2 | 启动服务端后运行 bin | 自动连接 → `Event::Connected` → 音频流入 → 收到 `Event::Result` |
| 3 | 运行中停止服务端 | `Event::Disconnected` → 按退避策略重试 → 恢复服务端后自动连上 |
| 4 | 调用 `set_server(None)` | 停止重连，麦克风继续运行 |
| 5 | Ctrl+C / `shutdown()` | 发送 STOP → 等待最终结果 → 所有 task 干净结束，无残留线程 |
| 6 | `audio_broadcast = true` | `Event::AudioFrame` 出现；关闭后不再出现 |

**锁定条件**：以上 6 项全部通过后，lib 的公共 API（`Config`、`Event`、`ServiceController`）冻结，不再修改。然后进入第二阶段 ratatui bin。
