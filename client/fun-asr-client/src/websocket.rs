//! websocket 模块：WebSocket 连接的底层封装。

use tokio::net::TcpStream;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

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
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{accept_async, tungstenite::protocol::Message};

    /// 启动一个本地 mock WebSocket 服务端，返回监听地址和 handle。
    async fn mock_server() -> (String, tokio::task::JoinHandle<Vec<String>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let addr = format!("ws://127.0.0.1:{}", port);
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(stream).await.unwrap();
            let mut received: Vec<String> = Vec::new();
            while let Some(msg) = ws.next().await {
                match msg {
                    Ok(Message::Text(t)) => {
                        received.push(t.to_string());
                        if t == "START" {
                            let _ = ws
                                .send(Message::Text(r#"{"event":"started"}"#.into()))
                                .await;
                        } else if t.starts_with("STOP") {
                            let _ = ws
                                .send(Message::Text(r#"{"event":"stopped"}"#.into()))
                                .await;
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
        ws.send(Message::Text("START".into())).await.unwrap();
        let msg = ws.next().await.unwrap().unwrap();
        assert!(msg.to_text().unwrap().contains("started"));
        ws.send(Message::Text("STOP".into())).await.unwrap();
        let received = server.await.unwrap();
        assert_eq!(received, vec!["START", "STOP"]);
    }

    /// 验证 ServiceController 能连接到 mock server，并在 shutdown 后正确断开。
    #[tokio::test]
    async fn test_connect_shutdown_cycle() {
        let (addr, server) = mock_server().await;

        let config = crate::Config {
            audio: crate::AudioConfig::default(),
            server_url: Some(addr),
            hotwords: vec![],
            audio_broadcast: false,
        };

        let (controller, mut event_rx) = match crate::ServiceController::new(config) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("Skipping test: no audio device: {:?}", e);
                return;
            }
        };

        // 等待 Connected
        let event = event_rx.recv().await.unwrap();
        assert!(
            matches!(event, crate::Event::Connected),
            "expected Connected, got {:?}",
            event
        );

        // shutdown
        controller.shutdown();

        // 等待 Disconnected
        let event = event_rx.recv().await.unwrap();
        assert!(
            matches!(event, crate::Event::Disconnected),
            "expected Disconnected, got {:?}",
            event
        );

        let received = server.await.unwrap();
        assert!(
            received.contains(&"START".to_string()),
            "expected START in received: {:?}",
            received
        );
        assert!(
            received.contains(&"STOP".to_string()),
            "expected STOP in received: {:?}",
            received
        );
    }
}
