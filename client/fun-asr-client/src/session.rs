//! session 模块：协议解析、连接管理、WebSocket 收发 task。

use serde::Deserialize;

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
