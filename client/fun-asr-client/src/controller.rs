//! controller 模块：对外暴露的公共 API。

use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

/// 客户端公共 API，所有方法均为同步调用。
pub struct ServiceController {
    cancel: CancellationToken,
    ctrl_tx: mpsc::UnboundedSender<crate::session::CtrlCmd>,
    url_tx: watch::Sender<Option<String>>,
    broadcast_tx: watch::Sender<bool>,
    /// 持有 AudioCapture 防止 Stream 被提前 drop。
    _audio: crate::audio::AudioCapture,
}

impl ServiceController {
    /// 启动音频采集并按 `config` 预置状态运行。
    ///
    /// 返回 controller 本身和统一事件接收端。
    pub fn new(
        config: crate::Config,
    ) -> Result<(Self, broadcast::Receiver<crate::Event>), crate::Error> {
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

        Ok((
            Self {
                cancel,
                ctrl_tx,
                url_tx,
                broadcast_tx,
                _audio: audio_capture,
            },
            event_rx,
        ))
    }

    /// 设置/移除服务端地址。`Some(url)` 启动自动连接+失败重试；`None` 断开并停止重试。
    pub fn set_server(&self, url: Option<String>) {
        let _ = self.url_tx.send(url);
    }

    /// 设置热词。连接前会在握手后自动发送；连接中立即发送。
    pub fn set_hotwords(&self, hotwords: Vec<String>) {
        let _ = self
            .ctrl_tx
            .send(crate::session::CtrlCmd::SetHotwords(hotwords));
    }

    /// 开关原始音频广播。`false` 时事件总线不再收到 `AudioFrame`。
    pub fn set_audio_broadcast(&self, enabled: bool) {
        let _ = self.broadcast_tx.send(enabled);
    }

    /// 停止麦克风采集，释放底层音频流。
    pub fn stop_audio(&self) -> Result<(), crate::Error> {
        self._audio.stop()
    }

    /// 重新绑定麦克风设备（使用初始化时的 AudioConfig）。
    pub fn rebind_audio(&self) -> Result<(), crate::Error> {
        self._audio.rebind()
    }

    /// 暂停 ASR：保持麦克风采集，但不再把音频流发送到服务端。
    pub fn pause_asr(&self) {
        self._audio.pause();
    }

    /// 恢复 ASR：恢复音频流发送。
    pub fn resume_asr(&self) {
        self._audio.resume();
    }

    /// 发送关闭信号并消耗自身，所有后台 task 自行结束。
    pub fn shutdown(self) {
        self.cancel.cancel();
    }
}
