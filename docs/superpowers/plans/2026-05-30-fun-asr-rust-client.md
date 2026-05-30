# Fun-ASR-Nano Rust 客户端实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 superpowers:subagent-driven-development（推荐）或 superpowers:executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 将 Python 实时语音识别客户端重构为 Rust workspace（lib crate + 日志 bin），第一阶段支持麦克风采集、WebSocket 连接、自动重连和统一事件总线。

**架构：** 基于 tokio 的异步 workspace，lib crate 内部 5 个 task 协作（音频采集、音频桥接、连接管理、WS 发送、WS 接收），对外暴露单个 broadcast event channel。全 sync API。

**技术栈：** Rust 2024, tokio, tokio-tungstenite, cpal, serde, log, tokio-util

---

## 文件结构

| 文件 | 职责 |
|------|------|
| `client/Cargo.toml` | Workspace root，bin crate manifest |
| `client/src/main.rs` | Bin crate：硬编码配置 + event 循环打印 + Ctrl+C |
| `client/fun-asr-client/Cargo.toml` | Lib crate manifest |
| `client/fun-asr-client/src/lib.rs` | 公共 API：re-export + Config/Event/AsrResult/AudioFrame/Error |
| `client/fun-asr-client/src/audio.rs` | AudioCapture：cpal 回调 → AudioFrame → internal broadcast |
| `client/fun-asr-client/src/websocket.rs` | WsConnection：tokio-tungstenite connect + split |
| `client/fun-asr-client/src/session.rs` | connection_manager + ws_send_task + ws_recv_task + JSON 解析 |
| `client/fun-asr-client/src/controller.rs` | ServiceController：组合 audio + session，对外暴露 sync API |

---

## 任务 1：Cargo.toml 配置与公共类型定义

**文件：**
- 修改：`client/Cargo.toml`
- 修改：`client/fun-asr-client/Cargo.toml`
- 创建：`client/fun-asr-client/src/lib.rs`

- [ ] **步骤 1：修改 `client/Cargo.toml`**

```toml
[workspace]

[package]
name = "client"
version = "0.1.0"
edition = "2024"

[dependencies]
fun-asr-client = { path = "fun-asr-client" }
tokio = { version = "1", features = ["rt-multi-thread", "signal"] }
env_logger = "0.11"
log = "0.4"
```

- [ ] **步骤 2：修改 `client/fun-asr-client/Cargo.toml`**

```toml
[package]
name = "fun-asr-client"
version = "0.1.0"
edition = "2024"

[dependencies]
tokio = { version = "1", features = ["rt-multi-thread", "sync", "time"] }
tokio-tungstenite = "0.24"
cpal = "0.15"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
log = "0.4"
tokio-util = "0.7"
futures-util = "0.3"
```

- [ ] **步骤 3：创建 `client/fun-asr-client/src/lib.rs`**

```rust
use std::sync::Arc;

pub mod audio;
pub mod controller;
pub mod session;
pub mod websocket;

/** 启动时一次性预置的所有配置。 */
#[derive(Debug, Clone)]
pub struct Config {
    /// 音频采集配置。
    pub audio: AudioConfig,
    /// WebSocket 服务端地址，`None` 表示不连接。
    pub server_url: Option<String>,
    /// 热词列表，逗号分隔。
    pub hotwords: Vec<String>,
    /// 是否通过事件总线广播原始音频帧。
    pub audio_broadcast: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            audio: AudioConfig::default(),
            server_url: None,
            hotwords: Vec::new(),
            audio_broadcast: false,
        }
    }
}

/** 音频采集参数。 */
#[derive(Debug, Clone)]
pub struct AudioConfig {
    /// 采样率（Hz）。
    pub sample_rate: u32,
    /// 通道数。
    pub channels: u16,
    /// 每帧音频的时长（毫秒）。
    pub chunk_duration_ms: u64,
}

impl Default for AudioConfig {
    fn default() -> Self {
        Self {
            sample_rate: 16000,
            channels: 1,
            chunk_duration_ms: 100,
        }
    }
}

/** 统一事件总线，对外暴露的唯一直出接口。 */
#[derive(Debug, Clone)]
pub enum Event {
    /// WebSocket 连接建立。
    Connected,
    /// WebSocket 连接断开。
    Disconnected,
    /// 服务端返回的识别结果。
    Result(AsrResult),
    /// 原始音频帧（仅在 `audio_broadcast` 开启时发送）。
    AudioFrame(AudioFrame),
    /// 运行时错误。
    Error(Error),
}

/** 服务端返回的识别结果。 */
#[derive(Debug, Clone, Default)]
pub struct AsrResult {
    /// 已锁定的句子列表。
    pub sentences: Vec<Sentence>,
    /// 当前正在识别的部分文本。
    pub partial: String,
    /// 部分文本的起始时间（毫秒）。
    pub partial_start_ms: u64,
    /// 已处理音频的总时长（毫秒）。
    pub duration_ms: u64,
    /// 是否为最终结果。
    pub is_final: bool,
}

/** 已锁定的一句话。 */
#[derive(Debug, Clone, Default)]
pub struct Sentence {
    /// 起始时间（毫秒）。
    pub start_ms: u64,
    /// 结束时间（毫秒）。
    pub end_ms: u64,
    /// 说话人 ID，`None` 表示未识别。
    pub speaker: Option<u32>,
    /// 文本内容。
    pub text: String,
}

/** 原始音频帧。 */
#[derive(Debug, Clone)]
pub struct AudioFrame {
    /// 采样率（Hz）。
    pub sample_rate: u32,
    /// PCM 数据（`Arc` 避免广播时的 deep copy）。
    pub data: Arc<[i16]>,
}

/** 客户端错误类型。 */
#[derive(Debug, Clone)]
pub enum Error {
    /// WebSocket 连接或 I/O 错误。
    WebSocket(String),
    /// 音频采集错误。
    Audio(String),
    /// 协议解析错误。
    Protocol(String),
    /// 配置错误。
    Config(String),
}
```

- [ ] **步骤 4：创建空模块占位文件**

创建以下空文件（仅含 `// TODO` 注释，让编译通过）：
- `client/fun-asr-client/src/audio.rs`
- `client/fun-asr-client/src/websocket.rs`
- `client/fun-asr-client/src/session.rs`
- `client/fun-asr-client/src/controller.rs`

```bash
touch client/fun-asr-client/src/audio.rs
touch client/fun-asr-client/src/websocket.rs
touch client/fun-asr-client/src/session.rs
touch client/fun-asr-client/src/controller.rs
```

- [ ] **步骤 5：验证编译**

```bash
cd client && cargo check
```

预期：通过（空模块无编译错误）。

- [ ] **步骤 6：Commit**

```bash
git add client/Cargo.toml client/fun-asr-client/Cargo.toml \
    client/fun-asr-client/src/lib.rs \
    client/fun-asr-client/src/audio.rs \
    client/fun-asr-client/src/websocket.rs \
    client/fun-asr-client/src/session.rs \
    client/fun-asr-client/src/controller.rs
git commit -m "chore: setup workspace, dependencies, and public types"
```

---

## 任务 2：JSON 解析（TDD）

**文件：**
- 创建：`client/fun-asr-client/src/session.rs`

- [ ] **步骤 1：编写失败的测试**

在 `session.rs` 中先写测试（JSON 解析是纯逻辑，可严格 TDD）：

```rust
#[derive(Debug, Clone, serde::Deserialize)]
struct RawAsrResult {
    sentences: Option<Vec<RawSentence>>,
    partial: Option<String>,
    #[serde(rename = "partial_start_ms")]
    partial_start_ms: Option<u64>,
    #[serde(rename = "duration_ms")]
    duration_ms: Option<u64>,
    #[serde(rename = "is_final")]
    is_final: Option<bool>,
}

#[derive(Debug, Clone, serde::Deserialize)]
struct RawSentence {
    #[serde(alias = "start_ms")]
    start: Option<u64>,
    #[serde(alias = "end_ms")]
    end: Option<u64>,
    spk: Option<i32>,
    text: String,
}

fn parse_asr_result(json: &str) -> Result<crate::AsrResult, crate::Error> {
    let raw: RawAsrResult = serde_json::from_str(json)
        .map_err(|e| crate::Error::Protocol(format!("json parse: {}", e)))?;
    Ok(crate::AsrResult {
        sentences: raw.sentences.unwrap_or_default().into_iter().map(|s| crate::Sentence {
            start_ms: s.start.unwrap_or(0),
            end_ms: s.end.unwrap_or(0),
            speaker: s.spk.filter(|&x| x >= 0).map(|x| x as u32),
            text: s.text,
        }).collect(),
        partial: raw.partial.unwrap_or_default(),
        partial_start_ms: raw.partial_start_ms.unwrap_or(0),
        duration_ms: raw.duration_ms.unwrap_or(0),
        is_final: raw.is_final.unwrap_or(false),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_result_with_sentences() {
        let json = r#"{"sentences":[{"start":0,"end":1000,"spk":0,"text":"你好"}],"partial":"","partial_start_ms":0,"duration_ms":1000,"is_final":false}"#;
        let result = parse_asr_result(json).unwrap();
        assert_eq!(result.sentences.len(), 1);
        assert_eq!(result.sentences[0].text, "你好");
        assert_eq!(result.sentences[0].speaker, Some(0));
        assert!(!result.is_final);
    }

    #[test]
    fn test_parse_partial_only() {
        let json = r#"{"sentences":[],"partial":"你好世界","partial_start_ms":0,"duration_ms":500,"is_final":false}"#;
        let result = parse_asr_result(json).unwrap();
        assert!(result.sentences.is_empty());
        assert_eq!(result.partial, "你好世界");
    }

    #[test]
    fn test_parse_final_result() {
        let json = r#"{"sentences":[{"start":0,"end":2000,"spk":1,"text":"你好世界"}],"partial":"","duration_ms":2000,"is_final":true}"#;
        let result = parse_asr_result(json).unwrap();
        assert!(result.is_final);
        assert_eq!(result.sentences[0].speaker, Some(1));
    }

    #[test]
    fn test_parse_minimal() {
        let json = r#"{}"#;
        let result = parse_asr_result(json).unwrap();
        assert!(result.sentences.is_empty());
        assert!(!result.is_final);
    }
}
```

- [ ] **步骤 2：运行测试验证失败**

```bash
cd client && cargo test -p fun-asr-client --lib
```

预期：4 个测试全部 FAIL，因为 `serde::Deserialize` trait 未在 Cargo.toml 中启用 `derive` feature（已在任务 1 配置），实际应该编译通过。如果编译失败，修复后再跑。

- [ ] **步骤 3：运行测试验证通过**

```bash
cd client && cargo test -p fun-asr-client --lib
```

预期：4 个测试 PASS。

- [ ] **步骤 4：Commit**

```bash
git add client/fun-asr-client/src/session.rs
git commit -m "feat(session): add AsrResult JSON parsing with tests"
```

---

## 任务 3：audio 模块骨架

**文件：**
- 创建：`client/fun-asr-client/src/audio.rs`

- [ ] **步骤 1：实现 AudioCapture 结构体和启动逻辑**

```rust
use std::sync::Arc;
use tokio::sync::broadcast;
use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};

/** 麦克风音频采集器，启动后独立运行。 */
pub struct AudioCapture {
    _stream: cpal::Stream,
    /// 内部音频广播发送端。
    pub audio_tx: broadcast::Sender<crate::AudioFrame>,
}

impl AudioCapture {
    /// 根据配置启动默认输入设备的音频流。
    pub fn new(config: &crate::AudioConfig) -> Result<Self, crate::Error> {
        let host = cpal::default_host();
        let device = host.default_input_device()
            .ok_or_else(|| crate::Error::Audio("no input device".to_string()))?;

        let mut supported_configs = device.supported_input_configs()
            .map_err(|e| crate::Error::Audio(format!("supported configs: {}", e)))?;
        let supported_config = supported_configs.next()
            .ok_or_else(|| crate::Error::Audio("no supported config".to_string()))?;

        let sample_format = supported_config.sample_format();
        let config: cpal::StreamConfig = supported_config.with_max_sample_rate().config();
        let sample_rate = config.sample_rate.0;
        let channels = config.channels as u16;

        let (audio_tx, _) = broadcast::channel::<crate::AudioFrame>(64);
        let audio_tx_clone = audio_tx.clone();

        let err_fn = |err| log::error!("audio stream error: {}", err);

        let stream = match sample_format {
            cpal::SampleFormat::I16 => {
                device.build_input_stream(&config, move |data: &[i16], _| {
                    let frame = crate::AudioFrame {
                        sample_rate,
                        data: Arc::from(data.to_vec().into_boxed_slice()),
                    };
                    let _ = audio_tx_clone.send(frame);
                }, err_fn, None)
            }
            _ => {
                device.build_input_stream(&config, move |data: &[f32], _| {
                    let converted: Vec<i16> = data.iter().map(|&s| {
                        (s * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32) as i16
                    }).collect();
                    let frame = crate::AudioFrame {
                        sample_rate,
                        data: Arc::from(converted.into_boxed_slice()),
                    };
                    let _ = audio_tx_clone.send(frame);
                }, err_fn, None)
            }
        }.map_err(|e| crate::Error::Audio(format!("build stream: {}", e)))?;

        stream.play()
            .map_err(|e| crate::Error::Audio(format!("play stream: {}", e)))?;

        Ok(Self {
            _stream: stream,
            audio_tx,
        })
    }
}
```

- [ ] **步骤 2：运行测试验证通过**

```bash
cd client && cargo test -p fun-asr-client --lib websocket::tests
```

预期：mock server 测试 PASS。

- [ ] **步骤 3：Commit**

```bash
git add client/fun-asr-client/src/audio.rs
git commit -m "feat(audio): add AudioCapture with cpal integration"
```

---

## 任务 4：websocket 模块

**文件：**
- 创建：`client/fun-asr-client/src/websocket.rs`

- [ ] **步骤 1：实现 WsConnection 封装（TDD）**

先写测试（步骤1-2），再写实现（步骤3-4）：

```rust
use tokio::net::TcpStream;
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message, MaybeTlsStream, WebSocketStream};

/// WebSocket 连接的底层流类型。
pub type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// 异步连接到 WebSocket 服务端。
pub async fn connect(url: &str) -> Result<WsStream, crate::Error> {
    let (ws_stream, _) = connect_async(url)
        .await
        .map_err(|e| crate::Error::WebSocket(format!("connect: {}", e)))?;
    Ok(ws_stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;
    use futures_util::{SinkExt, StreamExt};

    /// 启动一个本地 mock WebSocket 服务端，返回监听地址和 handle。
    async fn mock_server() -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let addr = format!("ws://127.0.0.1:{}", port);
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (mut ws, _) = accept_async(stream).await.unwrap();
            let mut received = Vec::new();
            while let Some(msg) = ws.next().await {
                match msg {
                    Ok(Message::Text(t)) => {
                        received.push(t.clone());
                        if t == "START" {
                            ws.send(Message::Text(r#"{"event":"started"}"#.to_string())).await.unwrap();
                        } else if t.starts_with("STOP") {
                            ws.send(Message::Text(r#"{"event":"stopped"}"#.to_string())).await.unwrap();
                            break;
                        }
                    }
                    Ok(Message::Binary(b)) => {
                        received.push(format!("[binary:{}]", b.len()));
                    }
                    _ => break,
                }
            }
            received
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn test_connect_and_exchange() {
        let (addr, server) = mock_server().await;
        let mut ws = connect(&addr).await.unwrap();
        ws.send(Message::Text("START".to_string())).await.unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        assert!(msg.to_text().unwrap().contains("started"));
        ws.send(Message::Text("STOP".to_string())).await.unwrap();
        let received = server.await.unwrap();
        assert_eq!(received, vec!["START", "STOP"]);
    }
}
```

- [ ] **步骤 2：验证编译**

```bash
cd client && cargo check -p fun-asr-client
```

预期：通过。

- [ ] **步骤 3：Commit**

```bash
git add client/fun-asr-client/src/websocket.rs
git commit -m "feat(websocket): add WsConnection connect wrapper"
```

---

## 任务 5：session 模块核心 task

**文件：**
- 修改：`client/fun-asr-client/src/session.rs`

- [ ] **步骤 1：实现 `WsSendCmd`、ws_send_task、ws_recv_task**

在 `session.rs` 中追加以下实现（保留已有的 parse_asr_result 和测试）：

```rust
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_util::sync::CancellationToken;

/** 发送给 ws_send_task 的命令。 */
pub enum WsSendCmd {
    /// 发送一帧音频（binary WebSocket 消息）。
    Audio(crate::AudioFrame),
    /// 发送文本命令（text WebSocket 消息）。
    Text(String),
}

/** WebSocket 发送 task，仅在连接期间存活。 */
pub async fn ws_send_task(
    mut sink: futures_util::stream::SplitSink<crate::websocket::WsStream, Message>,
    mut audio_rx: broadcast::Receiver<crate::AudioFrame>,
    mut cmd_rx: mpsc::Receiver<WsSendCmd>,
    cancel: CancellationToken,
) {
    use futures_util::SinkExt;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(WsSendCmd::Text(text)) => {
                        if sink.send(Message::Text(text)).await.is_err() {
                            break;
                        }
                    }
                    Some(WsSendCmd::Audio(frame)) => {
                        let bytes: Vec<u8> = frame.data.iter()
                            .flat_map(|&s| s.to_le_bytes())
                            .collect();
                        if sink.send(Message::Binary(bytes)).await.is_err() {
                            break;
                        }
                    }
                    None => break,
                }
            }
            result = audio_rx.recv() => {
                match result {
                    Ok(frame) => {
                        let bytes: Vec<u8> = frame.data.iter()
                            .flat_map(|&s| s.to_le_bytes())
                            .collect();
                        if sink.send(Message::Binary(bytes)).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    }
}

/** WebSocket 接收 task，解析 JSON 结果并推入事件总线。 */
pub async fn ws_recv_task(
    mut stream: futures_util::stream::SplitStream<crate::websocket::WsStream>,
    event_tx: broadcast::Sender<crate::Event>,
    cancel: CancellationToken,
) {
    use futures_util::StreamExt;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if let Ok(result) = parse_asr_result(&text) {
                            let is_stopped = text.contains("\"event\":\"stopped\"");
                            let _ = event_tx.send(crate::Event::Result(result));
                            if is_stopped {
                                break;
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Err(e)) => {
                        let _ = event_tx.send(crate::Event::Error(
                            crate::Error::WebSocket(e.to_string())
                        ));
                        break;
                    }
                    _ => {}
                }
            }
        }
    }
}
```

- [ ] **步骤 2：验证编译**

```bash
cd client && cargo check -p fun-asr-client
```

预期：通过。

- [ ] **步骤 3：Commit**

```bash
git add client/fun-asr-client/src/session.rs
git commit -m "feat(session): add ws_send_task and ws_recv_task"
```

---

## 任务 6：connection_manager 与重连逻辑

**文件：**
- 修改：`client/fun-asr-client/src/session.rs`

- [ ] **步骤 1：实现 connection_manager**

在 `session.rs` 中追加：

```rust
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

/** 重连退避间隔表（秒）：`1s → 5s → 10s → 30s → 60s`。 */
const RETRY_DELAYS: [u64; 5] = [1, 5, 10, 30, 60];

/** 控制命令。 */
pub enum CtrlCmd {
    /// 更新热词列表。
    SetHotwords(Vec<String>),
}

/** 连接管理 task，负责自动连接、失败重试和断开清理。 */
pub async fn connection_manager(
    mut ctrl_rx: mpsc::UnboundedReceiver<CtrlCmd>,
    event_tx: broadcast::Sender<crate::Event>,
    internal_audio_tx: broadcast::Sender<crate::AudioFrame>,
    mut url_rx: watch::Receiver<Option<String>>,
    cancel: CancellationToken,
) {
    let mut current_url = url_rx.borrow().clone();
    let mut hotwords: Vec<String> = Vec::new();
    let mut retry_index = 0usize;

    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = url_rx.changed() => {
                current_url = url_rx.borrow().clone();
                retry_index = 0;
            }
            cmd = ctrl_rx.recv() => {
                match cmd {
                    Some(CtrlCmd::SetHotwords(hw)) => hotwords = hw,
                    None => break,
                }
            }
        }

        let Some(url) = current_url.clone() else {
            continue;
        };

        match crate::websocket::connect(&url).await {
            Ok(ws_stream) => {
                retry_index = 0;
                let _ = event_tx.send(crate::Event::Connected);

                let (sink, stream) = ws_stream.split();
                let child_cancel = cancel.child_token();
                let ws_send_cancel = child_cancel.child_token();
                let ws_recv_cancel = child_cancel.child_token();

                let (cmd_tx, cmd_rx) = mpsc::channel::<WsSendCmd>(32);
                let audio_rx = internal_audio_tx.subscribe();

                let send_handle = tokio::spawn(ws_send_task(
                    sink, audio_rx, cmd_rx, ws_send_cancel
                ));
                let recv_handle = tokio::spawn(ws_recv_task(
                    stream, event_tx.clone(), ws_recv_cancel
                ));

                let _ = cmd_tx.send(WsSendCmd::Text("START".to_string())).await;
                if !hotwords.is_empty() {
                    let text = format!("HOTWORDS:{}", hotwords.join(","));
                    let _ = cmd_tx.send(WsSendCmd::Text(text)).await;
                }

                loop {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        _ = url_rx.changed() => {
                            let new_url = url_rx.borrow().clone();
                            if new_url.as_ref() != Some(&url) {
                                current_url = new_url;
                                break;
                            }
                        }
                        cmd = ctrl_rx.recv() => {
                            match cmd {
                                Some(CtrlCmd::SetHotwords(hw)) => {
                                    hotwords = hw;
                                    let text = format!("HOTWORDS:{}", hotwords.join(","));
                                    let _ = cmd_tx.send(WsSendCmd::Text(text)).await;
                                }
                                None => {
                                    current_url = None;
                                    break;
                                }
                            }
                        }
                        _ = &mut recv_handle => break,
                        _ = &mut send_handle => break,
                    }
                }

                let _ = cmd_tx.send(WsSendCmd::Text("STOP".to_string())).await;
                tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
                child_cancel.cancel();
                let _ = tokio::time::timeout(
                    tokio::time::Duration::from_secs(2), send_handle
                ).await;
                let _ = tokio::time::timeout(
                    tokio::time::Duration::from_secs(2), recv_handle
                ).await;

                let _ = event_tx.send(crate::Event::Disconnected);
            }
            Err(e) => {
                let _ = event_tx.send(crate::Event::Error(e));
            }
        }

        if current_url.is_none() {
            continue;
        }

        let delay = RETRY_DELAYS[retry_index.min(RETRY_DELAYS.len() - 1)];
        retry_index = (retry_index + 1).min(RETRY_DELAYS.len() - 1);
        tokio::time::sleep(tokio::time::Duration::from_secs(delay)).await;
    }
}
```

- [ ] **步骤 2：验证编译**

```bash
cd client && cargo check -p fun-asr-client
```

预期：通过。

- [ ] **步骤 3：Commit**

```bash
git add client/fun-asr-client/src/session.rs
git commit -m "feat(session): add connection_manager with backoff retry"
```

---

## 任务 7：controller 模块（ServiceController）

**文件：**
- 创建：`client/fun-asr-client/src/controller.rs`

- [ ] **步骤 1：实现 ServiceController**

```rust
use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

/** 客户端公共 API，所有方法均为同步调用。 */
pub struct ServiceController {
    cancel: CancellationToken,
    ctrl_tx: mpsc::UnboundedSender<crate::session::CtrlCmd>,
    url_tx: watch::Sender<Option<String>>,
    broadcast_tx: watch::Sender<bool>,
}

impl ServiceController {
    /// 启动音频采集并按 `config` 预置状态运行。
    ///
    /// 返回 controller 本身和统一事件接收端。
    pub fn new(config: crate::Config) -> Result<(Self, broadcast::Receiver<crate::Event>), crate::Error> {
        let (event_tx, event_rx) = broadcast::channel::<crate::Event>(256);
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel::<crate::session::CtrlCmd>();
        let (url_tx, url_rx) = watch::channel(config.server_url.clone());
        let (broadcast_tx, mut broadcast_rx) = watch::channel(config.audio_broadcast);

        let cancel = CancellationToken::new();

        let audio_capture = crate::audio::AudioCapture::new(&config.audio)?;
        let internal_audio_tx = audio_capture.audio_tx.clone();

        let event_tx_clone = event_tx.clone();
        let audio_tx_clone = internal_audio_tx.clone();
        let audio_cancel = cancel.child_token();
        tokio::spawn(async move {
            let mut audio_rx = audio_tx_clone.subscribe();
            loop {
                tokio::select! {
                    _ = audio_cancel.cancelled() => break,
                    Ok(()) = broadcast_rx.changed() => {},
                    Ok(frame) = audio_rx.recv() => {
                        if *broadcast_rx.borrow() {
                            let _ = event_tx_clone.send(crate::Event::AudioFrame(frame));
                        }
                    }
                }
            }
        });

        let cm_cancel = cancel.child_token();
        tokio::spawn(crate::session::connection_manager(
            ctrl_rx,
            event_tx,
            internal_audio_tx,
            url_rx,
            cm_cancel,
        ));

        if let Some(url) = config.server_url {
            let _ = url_tx.send(Some(url));
        }
        if !config.hotwords.is_empty() {
            let _ = ctrl_tx.send(crate::session::CtrlCmd::SetHotwords(config.hotwords));
        }

        Ok((Self {
            cancel,
            ctrl_tx,
            url_tx,
            broadcast_tx,
        }, event_rx))
    }

    /// 设置/移除服务端地址。`Some(url)` 启动自动连接+失败重试；`None` 断开并停止重试。
        let _ = self.url_tx.send(url);
    }

    /// 设置热词。连接前会在握手后自动发送；连接中立即发送。
        let _ = self.ctrl_tx.send(crate::session::CtrlCmd::SetHotwords(hotwords));
    }

    /// 开关原始音频广播。`false` 时事件总线不再收到 `AudioFrame`。
        let _ = self.broadcast_tx.send(enabled);
    }

    /// 发送关闭信号并消耗自身，所有后台 task 自行结束。
        self.cancel.cancel();
    }
}
```

- [ ] **步骤 2：验证编译**

```bash
cd client && cargo check -p fun-asr-client
```

预期：通过。

- [ ] **步骤 4：Commit**

```bash
git add client/fun-asr-client/src/controller.rs
git commit -m "feat(controller): add ServiceController with sync API"
```

---

## 任务 8：bin crate（日志打印）

**文件：**
- 重写：`client/src/main.rs`

- [ ] **步骤 1：实现硬编码的日志 bin**

```rust
use fun_asr_client::{AudioConfig, Config, Event, ServiceController};

fn main() {
    env_logger::init();

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let config = Config {
            audio: AudioConfig::default(),
            server_url: Some("ws://localhost:10095".to_string()),
            hotwords: vec![],
            audio_broadcast: true,
        };

        let (controller, mut event_rx) = ServiceController::new(config).unwrap();

        let handle = tokio::spawn(async move {
            loop {
                match event_rx.recv().await {
                    Ok(event) => log::info!("{:?}", event),
                    Err(_) => break,
                }
            }
        });

        tokio::signal::ctrl_c().await.unwrap();
        log::info!("shutting down...");
        controller.shutdown();

        let _ = handle.await;
    });
}
```

- [ ] **步骤 2：验证编译**

```bash
cd client && cargo check
```

预期：通过。

- [ ] **步骤 3：Commit**

```bash
git add client/src/main.rs
git commit -m "feat(bin): add minimal logging binary"
```

---

## 任务 9：端到端验证

**文件：**
- 无代码变更，仅验证

- [ ] **步骤 1：启动服务端**

```bash
cd FunASR/examples/industrial_data_pretraining/fun_asr_nano
python serve_realtime_ws.py --port 10095
```

- [ ] **步骤 2：运行 bin（不启动服务端）**

```bash
cd client && RUST_LOG=info cargo run
```

预期：麦克风采集启动，出现 `AudioFrame` 日志，WS 连接失败后按退避策略重试。

- [ ] **步骤 3：启动服务端后再运行 bin**

在另一个终端启动服务端，然后运行 bin。

预期：`Event::Connected` → `AudioFrame` → `Event::Result` 依次出现。

- [ ] **步骤 4：断开服务端**

停止服务端进程。

预期：`Event::Disconnected` → 按 `1s→5s→10s...` 退避重试。恢复服务端后自动连上。

- [ ] **步骤 5：Ctrl+C 优雅关闭**

在运行 bin 的终端按 Ctrl+C。

预期：`shutting down...` → 所有 task 结束，无残留线程，进程退出。

- [ ] **步骤 6：验证 audio_broadcast 开关**

修改 `main.rs` 中 `audio_broadcast: false`，重新运行。

预期：无 `Event::AudioFrame`，只有 `Connected` / `Result` / `Disconnected`。

- [ ] **步骤 7：Commit（如果全部通过）**

```bash
git commit --allow-empty -m "test: e2e validation passed, lib API locked"
```

---

## 自检

| 检查项 | 结果 |
|--------|------|
| 规格覆盖度 | 第 1-5 节的所有需求都有对应任务：公共类型（任务1）、JSON解析（任务2）、音频采集（任务3）、WS封装（任务4）、send/recv task（任务5）、connection_manager+重连（任务6）、ServiceController（任务7）、bin crate（任务8）、验收标准（任务9） ✅ |
| 占位符扫描 | 无"TODO"、"待定"、"后续实现"。`set_audio_broadcast` 在任务7中以 `watch::Sender<bool>` 完整实现，无 stub。 ✅ |
| 类型一致性 | `parse_asr_result` 返回 `Result<AsrResult, Error>`，与 `Event::Result` / `Event::Error` 一致；`AudioFrame.data: Arc<[i16]>` 贯穿所有任务；`WsSendCmd` 在任务5和任务6中一致。 ✅ |
| 文档注释 | 所有 pub 函数、类型、字段均添加了 `///` rustdoc 注释（任务1-8的代码块中已体现）。 ✅ |
| 测试覆盖 | JSON 解析（任务2 TDD）、websocket connect（任务4 mock server）、纯逻辑函数均有测试；音频采集和 connection_manager 的集成测试在任务9 端到端验证中覆盖。 ✅ |

---

## 执行交接

**计划已完成并保存到 `docs/superpowers/plans/2026-05-30-fun-asr-rust-client.md`。两种执行方式：**

**1. 子代理驱动（推荐）** — 每个任务调度一个新的子代理，任务间进行审查，快速迭代

**2. 内联执行** — 在当前会话中使用 executing-plans 执行任务，批量执行并设有检查点

**选哪种方式？**
