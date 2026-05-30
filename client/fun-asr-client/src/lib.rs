use std::sync::Arc;

pub mod audio;
pub mod controller;
pub mod session;
pub mod websocket;

pub use controller::ServiceController;

/// 启动时一次性预置的所有配置。
#[derive(Debug, Clone)]
pub struct Config {
    /// 音频采集配置。
    pub audio: AudioConfig,
    /// WebSocket 服务端地址，`None` 表示不连接。
    pub server_url: Option<String>,
    /// 热词列表。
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

/// 音频采集参数。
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

/// 统一事件总线，对外暴露的唯一直出接口。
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

/// 服务端返回的识别结果。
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

/// 已锁定的一句话。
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

/// 原始音频帧。
#[derive(Debug, Clone)]
pub struct AudioFrame {
    /// 采样率（Hz）。
    pub sample_rate: u32,
    /// PCM 数据（`Arc` 避免广播时的 deep copy）。
    pub data: Arc<[i16]>,
}

/// 客户端错误类型。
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
