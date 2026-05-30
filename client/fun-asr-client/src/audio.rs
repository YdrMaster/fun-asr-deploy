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
    ///
    /// 优先尝试使用目标采样率（默认 16 kHz）。如果设备不支持，则使用设备支持的最高采样率，
    /// 并在回调中做简单降采样（块平均）。
    pub fn new(config: &crate::AudioConfig) -> Result<Self, crate::Error> {
        let host = cpal::default_host();
        let device = host
            .default_input_device()
            .ok_or_else(|| crate::Error::Audio("no input device".to_string()))?;

        let device_name = device.name().unwrap_or_else(|_| "unknown".to_string());
        log::info!("Audio input device: {}", device_name);

        let supported_configs: Vec<_> = device
            .supported_input_configs()
            .map_err(|e| crate::Error::Audio(format!("supported configs: {}", e)))?
            .collect();

        if supported_configs.is_empty() {
            return Err(crate::Error::Audio("no supported config".to_string()));
        }

        for cfg in &supported_configs {
            log::info!(
                "  supported: {}-{} Hz, {} ch, format={:?}, buffer={:?}",
                cfg.min_sample_rate().0,
                cfg.max_sample_rate().0,
                cfg.channels(),
                cfg.sample_format(),
                cfg.buffer_size()
            );
        }

        let target_rate = cpal::SampleRate(config.sample_rate);

        let chosen = supported_configs
            .iter()
            .find(|cfg| {
                cfg.min_sample_rate() <= target_rate
                    && cfg.max_sample_rate() >= target_rate
                    && matches!(
                        cfg.sample_format(),
                        cpal::SampleFormat::I16 | cpal::SampleFormat::F32 | cpal::SampleFormat::U8
                    )
            })
            .or(supported_configs.first())
            .ok_or_else(|| crate::Error::Audio("no supported config".to_string()))?;

        let sample_format = chosen.sample_format();

        let actual_rate =
            if chosen.min_sample_rate() <= target_rate && chosen.max_sample_rate() >= target_rate {
                target_rate
            } else {
                chosen.max_sample_rate()
            };

        let needs_resample = actual_rate.0 != config.sample_rate;
        let decimation = if needs_resample {
            actual_rate.0 / config.sample_rate
        } else {
            1
        };

        let stream_config = cpal::StreamConfig {
            channels: chosen.channels(),
            sample_rate: actual_rate,
            buffer_size: cpal::BufferSize::Default,
        };

        log::info!(
            "Audio config: rate={} Hz (target={} Hz), channels={}, format={:?}, decimation={}",
            actual_rate.0,
            config.sample_rate,
            stream_config.channels,
            sample_format,
            decimation,
        );

        let (audio_tx, _) = broadcast::channel::<crate::AudioFrame>(64);
        let audio_tx_clone = audio_tx.clone();

        let err_fn = |err| log::error!("audio stream error: {}", err);
        let target_rate_out = config.sample_rate;

        let stream = match sample_format {
            cpal::SampleFormat::I16 => {
                if decimation > 1 {
                    device.build_input_stream(
                        &stream_config,
                        move |data: &[i16], _| {
                            log::debug!(
                                "cpal callback: {} samples @ {}Hz",
                                data.len(),
                                actual_rate.0
                            );
                            let downsampled: Vec<i16> = data
                                .chunks(decimation as usize)
                                .map(|chunk| {
                                    let sum: i32 = chunk.iter().map(|&s| s as i32).sum();
                                    (sum / chunk.len() as i32) as i16
                                })
                                .collect();
                            let frame = crate::AudioFrame {
                                sample_rate: target_rate_out,
                                data: Arc::from(downsampled.into_boxed_slice()),
                            };
                            let _ = audio_tx_clone.send(frame);
                        },
                        err_fn,
                        None,
                    )
                } else {
                    device.build_input_stream(
                        &stream_config,
                        move |data: &[i16], _| {
                            log::debug!(
                                "cpal callback: {} samples @ {}Hz",
                                data.len(),
                                actual_rate.0
                            );
                            let frame = crate::AudioFrame {
                                sample_rate: target_rate_out,
                                data: Arc::from(data.to_vec().into_boxed_slice()),
                            };
                            let _ = audio_tx_clone.send(frame);
                        },
                        err_fn,
                        None,
                    )
                }
            }
            cpal::SampleFormat::F32 => {
                if decimation > 1 {
                    device.build_input_stream(
                        &stream_config,
                        move |data: &[f32], _| {
                            log::debug!(
                                "cpal callback: {} samples @ {}Hz",
                                data.len(),
                                actual_rate.0
                            );
                            let downsampled: Vec<i16> = data
                                .chunks(decimation as usize)
                                .map(|chunk| {
                                    let avg: f32 = chunk.iter().sum::<f32>() / chunk.len() as f32;
                                    (avg * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32)
                                        as i16
                                })
                                .collect();
                            let frame = crate::AudioFrame {
                                sample_rate: target_rate_out,
                                data: Arc::from(downsampled.into_boxed_slice()),
                            };
                            let _ = audio_tx_clone.send(frame);
                        },
                        err_fn,
                        None,
                    )
                } else {
                    device.build_input_stream(
                        &stream_config,
                        move |data: &[f32], _| {
                            log::debug!(
                                "cpal callback: {} samples @ {}Hz",
                                data.len(),
                                actual_rate.0
                            );
                            let converted: Vec<i16> = data
                                .iter()
                                .map(|&s| {
                                    (s * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32)
                                        as i16
                                })
                                .collect();
                            let frame = crate::AudioFrame {
                                sample_rate: target_rate_out,
                                data: Arc::from(converted.into_boxed_slice()),
                            };
                            let _ = audio_tx_clone.send(frame);
                        },
                        err_fn,
                        None,
                    )
                }
            }
            cpal::SampleFormat::U8 => device.build_input_stream(
                &stream_config,
                move |data: &[u8], _| {
                    log::debug!(
                        "cpal callback: {} samples @ {}Hz",
                        data.len(),
                        actual_rate.0
                    );
                    let downsampled: Vec<i16> = data
                        .chunks(decimation as usize)
                        .map(|chunk| {
                            let avg: f32 =
                                chunk.iter().map(|&s| (s as i16 - 128) as f32).sum::<f32>()
                                    / chunk.len() as f32;
                            (avg / 127.0 * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32)
                                as i16
                        })
                        .collect();
                    let frame = crate::AudioFrame {
                        sample_rate: target_rate_out,
                        data: Arc::from(downsampled.into_boxed_slice()),
                    };
                    let _ = audio_tx_clone.send(frame);
                },
                err_fn,
                None,
            ),
            other => {
                return Err(crate::Error::Audio(format!(
                    "unsupported sample format: {:?}",
                    other
                )));
            }
        }
        .map_err(|e| crate::Error::Audio(format!("build stream: {}", e)))?;

        stream
            .play()
            .map_err(|e| crate::Error::Audio(format!("play stream: {}", e)))?;

        log::info!(
            "Audio stream started on '{}' at {} Hz (output {} Hz)",
            device_name,
            actual_rate.0,
            target_rate_out
        );

        Ok(Self {
            _stream: stream,
            audio_tx,
        })
    }
}
