//! audio 模块：麦克风采集与内部音频广播。

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use std::sync::Arc;
use tokio::sync::broadcast;

/// 麦克风音频采集器，启动后独立运行。
pub struct AudioCapture {
    _stream: cpal::Stream,
    /// 内部音频广播发送端。
    pub audio_tx: broadcast::Sender<crate::AudioFrame>,
}

impl AudioCapture {
    /// 根据配置启动默认输入设备的音频流。
    pub fn new(_config: &crate::AudioConfig) -> Result<Self, crate::Error> {
        let host = cpal::default_host();
        let device = host
            .default_input_device()
            .ok_or_else(|| crate::Error::Audio("no input device".to_string()))?;

        let device_name = device.name().unwrap_or_else(|_| "unknown".to_string());
        log::info!("Audio input device: {}", device_name);

        let mut supported_configs = device
            .supported_input_configs()
            .map_err(|e| crate::Error::Audio(format!("supported configs: {}", e)))?;
        let supported_config = supported_configs
            .next()
            .ok_or_else(|| crate::Error::Audio("no supported config".to_string()))?;

        let sample_format = supported_config.sample_format();
        let config: cpal::StreamConfig = supported_config.with_max_sample_rate().config();
        let sample_rate = config.sample_rate.0;
        let channels = config.channels;

        log::info!(
            "Audio config: sample_rate={} Hz, channels={}, format={:?}, buffer_size={:?}",
            sample_rate,
            channels,
            sample_format,
            config.buffer_size
        );

        let (audio_tx, _) = broadcast::channel::<crate::AudioFrame>(64);
        let audio_tx_clone = audio_tx.clone();

        let err_fn = |err| log::error!("audio stream error: {}", err);

        let stream = match sample_format {
            cpal::SampleFormat::I16 => device.build_input_stream(
                &config,
                move |data: &[i16], _| {
                    log::debug!("cpal callback: {} samples", data.len());
                    let frame = crate::AudioFrame {
                        sample_rate,
                        data: Arc::from(data.to_vec().into_boxed_slice()),
                    };
                    let _ = audio_tx_clone.send(frame);
                },
                err_fn,
                None,
            ),
            _ => device.build_input_stream(
                &config,
                move |data: &[f32], _| {
                    log::debug!("cpal callback: {} samples", data.len());
                    let converted: Vec<i16> = data
                        .iter()
                        .map(|&s| {
                            (s * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32) as i16
                        })
                        .collect();
                    let frame = crate::AudioFrame {
                        sample_rate,
                        data: Arc::from(converted.into_boxed_slice()),
                    };
                    let _ = audio_tx_clone.send(frame);
                },
                err_fn,
                None,
            ),
        }
        .map_err(|e| crate::Error::Audio(format!("build stream: {}", e)))?;

        stream
            .play()
            .map_err(|e| crate::Error::Audio(format!("play stream: {}", e)))?;

        log::info!("Audio stream started on '{}'", device_name);

        Ok(Self {
            _stream: stream,
            audio_tx,
        })
    }
}
