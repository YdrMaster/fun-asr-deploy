//! 端到端集成测试：mock WebSocket server + ServiceController。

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
        let mut received = Vec::new();
        while let Some(msg) = ws.next().await {
            match msg {
                Ok(Message::Text(t)) => {
                    received.push(t.clone());
                    if t == "START" {
                        let _ = ws
                            .send(Message::Text(r#"{"event":"started"}"#.to_string()))
                            .await;
                    } else if t.starts_with("STOP") {
                        let _ = ws
                            .send(Message::Text(r#"{"event":"stopped"}"#.to_string()))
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

/// 验证 ServiceController 能连接到 mock server，并在 shutdown 后正确断开。
#[tokio::test]
async fn test_connect_shutdown_cycle() {
    let (addr, server) = mock_server().await;

    let config = fun_asr_client::Config {
        audio: fun_asr_client::AudioConfig::default(),
        server_url: Some(addr),
        hotwords: vec![],
        audio_broadcast: false,
    };

    let (controller, mut event_rx) = match fun_asr_client::ServiceController::new(config) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("Skipping test: no audio device: {:?}", e);
            return;
        }
    };

    // 等待 Connected
    let event = event_rx.recv().await.unwrap();
    assert!(
        matches!(event, fun_asr_client::Event::Connected),
        "expected Connected, got {:?}",
        event
    );

    // shutdown
    controller.shutdown();

    // 等待 Disconnected
    let event = event_rx.recv().await.unwrap();
    assert!(
        matches!(event, fun_asr_client::Event::Disconnected),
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
