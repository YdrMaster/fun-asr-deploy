//! session 模块：协议解析、连接管理、WebSocket 收发 task。

use serde::Deserialize;
use tokio::sync::{broadcast, mpsc};
use tokio_tungstenite::tungstenite::protocol::Message;
use tokio_util::sync::CancellationToken;
use futures_util::{SinkExt, StreamExt};

/// 服务端返回的原始 JSON 结构（字段可能缺失）。
#[derive(Debug, Clone, Deserialize)]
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

/// 服务端返回的原始句子结构。
#[derive(Debug, Clone, Deserialize)]
struct RawSentence {
    #[serde(alias = "start_ms")]
    start: Option<u64>,
    #[serde(alias = "end_ms")]
    end: Option<u64>,
    spk: Option<i32>,
    text: String,
}

/// 将服务端 JSON 文本解析为 `AsrResult`。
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

/// 发送给 ws_send_task 的命令。
pub enum WsSendCmd {
    /// 发送一帧音频（binary WebSocket 消息）。
    Audio(crate::AudioFrame),
    /// 发送文本命令（text WebSocket 消息）。
    Text(String),
}

/// WebSocket 发送 task，仅在连接期间存活。
pub async fn ws_send_task(
    mut sink: futures_util::stream::SplitSink<crate::websocket::WsStream, Message>,
    mut audio_rx: broadcast::Receiver<crate::AudioFrame>,
    mut cmd_rx: mpsc::Receiver<WsSendCmd>,
    cancel: CancellationToken,
) {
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

/// WebSocket 接收 task，解析 JSON 结果并推入事件总线。
pub async fn ws_recv_task(
    mut stream: futures_util::stream::SplitStream<crate::websocket::WsStream>,
    event_tx: broadcast::Sender<crate::Event>,
    cancel: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            msg = stream.next() => {
                match msg {
                    Some(Ok(Message::Text(text))) => {
                        if text.contains(r#""event":"stopped""#) {
                            let _ = event_tx.send(crate::Event::Result(crate::AsrResult::default()));
                            break;
                        }
                        if text.contains(r#""event":"started""#)
                            || text.contains(r#""event":"hotwords_set""#)
                        {
                            continue;
                        }
                        if let Ok(result) = parse_asr_result(&text) {
                            let _ = event_tx.send(crate::Event::Result(result));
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
        assert_eq!(result.sentences[0].start_ms, 0);
        assert_eq!(result.sentences[0].end_ms, 1000);
        assert!(!result.is_final);
    }

    #[test]
    fn test_parse_partial_only() {
        let json = r#"{"sentences":[],"partial":"你好世界","partial_start_ms":0,"duration_ms":500,"is_final":false}"#;
        let result = parse_asr_result(json).unwrap();
        assert!(result.sentences.is_empty());
        assert_eq!(result.partial, "你好世界");
        assert_eq!(result.duration_ms, 500);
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

    #[test]
    fn test_parse_event_started() {
        let json = r#"{"event":"started"}"#;
        let result = parse_asr_result(json).unwrap();
        assert!(result.sentences.is_empty());
    }
}
