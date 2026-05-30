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
            let mut received = Vec::new();
            while let Some(msg) = ws.next().await {
                match msg {
                    Ok(Message::Text(t)) => {
                        received.push(t.clone());
                        if t == "START" {
                            ws.send(Message::Text(r#"{"event":"started"}"#.to_string()))
                                .await
                                .unwrap();
                        } else if t.starts_with("STOP") {
                            ws.send(Message::Text(r#"{"event":"stopped"}"#.to_string()))
                                .await
                                .unwrap();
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

    #[test]
    fn test_connect_and_exchange() {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let (addr, server) = mock_server().await;
            let mut ws = connect(&addr).await.unwrap();
            ws.send(Message::Text("START".to_string())).await.unwrap();
            let msg = ws.next().await.unwrap().unwrap();
            assert!(msg.to_text().unwrap().contains("started"));
            ws.send(Message::Text("STOP".to_string())).await.unwrap();
            let received = server.await.unwrap();
            assert_eq!(received, vec!["START", "STOP"]);
        });
    }
}
