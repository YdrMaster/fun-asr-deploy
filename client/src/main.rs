//! Fun-ASR-Nano 客户端日志打印 bin。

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
