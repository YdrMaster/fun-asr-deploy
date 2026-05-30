//! Fun-ASR-Nano 客户端日志打印 bin。

use fun_asr_client::{AudioConfig, Config, ServiceController};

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
            while let Ok(event) = event_rx.recv().await {
                match event {
                    fun_asr_client::Event::AudioFrame(_) => {
                        // AudioFrame 过于频繁，不在 info 级别打印
                    }
                    _ => {
                        log::info!("{:?}", event);
                    }
                }
            }
        });

        tokio::signal::ctrl_c().await.unwrap();
        log::info!("shutting down...");
        controller.shutdown();

        let _ = handle.await;
    });
}
