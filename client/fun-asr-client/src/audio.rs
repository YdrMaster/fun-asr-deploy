//! audio 模块：麦克风采集与内部音频广播。

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::broadcast;

/// 麦克风音频采集器，启动后独立运行。
pub struct AudioCapture {
    stream: Mutex<Option<cpal::Stream>>,
    /// 内部音频广播发送端。
    pub audio_tx: broadcast::Sender<crate::AudioFrame>,
    config: crate::AudioConfig,
    paused: Arc<AtomicBool>,
}

impl AudioCapture {
    /// 根据配置启动默认输入设备的音频流。
    ///
    /// 优先尝试使用目标采样率（默认 16 kHz）。如果设备不支持，则使用设备支持的最高采样率，
    /// 并在回调中做简单降采样（块平均）。
    pub fn new(config: &crate::AudioConfig) -> Result<Self, crate::Error> {
        let (audio_tx, _) = broadcast::channel::<crate::AudioFrame>(64);
        let this = Self {
            stream: Mutex::new(None),
            audio_tx,
            config: config.clone(),
            paused: Arc::new(AtomicBool::new(false)),
        };
        this.start()?;
        Ok(this)
    }

    fn start(&self) -> Result<(), crate::Error> {
        // 先检查是否已有 stream（短暂持锁）
        {
            let stream_guard = self.stream.lock().map_err(|_| {
                crate::Error::Audio("stream lock poisoned".to_string())
            })?;
            if stream_guard.is_some() {
                return Ok(());
            }
        } // 锁在这里释放

        // --- 以下所有耗时操作都在无锁状态下进行 ---
        let host = cpal::default_host();
        let device = host
            .default_input_device()
            .ok_or_else(|| crate::Error::Audio("no input device".to_string()))?;
        let device_name = device
            .description()
            .map(|d| d.name().to_string())
            .unwrap_or_else(|_| "unknown".to_string());
        log::info!("Audio input device: {}", device_name);

        let supported_configs: Vec<_> = device
            .supported_input_configs()
            .map_err(|e| crate::Error::Audio(format!("supported configs: {}", e)))?
            .collect();
        if supported_configs.is_empty() {
            return Err(crate::Error::Audio("no supported config".to_string()));
        }

        let target_rate = self.config.sample_rate;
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
        let actual_rate = if chosen.min_sample_rate() <= target_rate && chosen.max_sample_rate() >= target_rate {
            target_rate
        } else {
            chosen.max_sample_rate()
        };
        if actual_rate < self.config.sample_rate {
            return Err(crate::Error::Audio(format!(
                "device max sample rate {} Hz below target {} Hz",
                actual_rate, self.config.sample_rate
            )));
        }
        let needs_resample = actual_rate != self.config.sample_rate;
        let decimation = if needs_resample { actual_rate / self.config.sample_rate } else { 1 };
        let stream_config = cpal::StreamConfig {
            channels: chosen.channels(),
            sample_rate: actual_rate,
            buffer_size: cpal::BufferSize::Default,
        };

        log::info!(
            "Audio config: rate={} Hz (target={} Hz), channels={}, format={:?}, decimation={}",
            actual_rate, self.config.sample_rate, stream_config.channels, sample_format, decimation,
        );

        let paused = self.paused.clone();
        let audio_tx = self.audio_tx.clone();
        let new_stream = match sample_format {
            cpal::SampleFormat::I16 => build_i16_stream(
                &device, &stream_config, decimation, actual_rate, self.config.sample_rate,
                audio_tx, paused,
            ),
            cpal::SampleFormat::F32 => build_f32_stream(
                &device, &stream_config, decimation, actual_rate, self.config.sample_rate,
                audio_tx, paused,
            ),
            cpal::SampleFormat::U8 => build_u8_stream(
                &device, &stream_config, decimation, actual_rate, self.config.sample_rate,
                audio_tx, paused,
            ),
            other => {
                return Err(crate::Error::Audio(format!(
                    "unsupported sample format: {:?}", other
                )));
            }
        }
        .map_err(|e| crate::Error::Audio(format!("build stream: {}", e)))?;

        new_stream.play().map_err(|e| crate::Error::Audio(format!("play stream: {}", e)))?;
        log::info!(
            "Audio stream started on '{}' at {} Hz (output {} Hz)",
            device_name, actual_rate, self.config.sample_rate
        );

        // --- 快速持锁赋值 ---
        let mut stream_guard = self.stream.lock().map_err(|_| {
            crate::Error::Audio("stream lock poisoned".to_string())
        })?;
        if stream_guard.is_some() {
            // 已经有其他线程创建了 stream，丢弃我们创建的
            drop(new_stream);
            return Ok(());
        }
        *stream_guard = Some(new_stream);
        Ok(())
    }

    /// 停止麦克风采集，释放底层 `cpal::Stream`。
    pub fn stop(&self) -> Result<(), crate::Error> {
        let mut stream = self.stream.lock().map_err(|_| {
            crate::Error::Audio("stream lock poisoned".to_string())
        })?;
        let _old = stream.take();
        drop(stream); // 显式释放锁
        drop(_old);   // 在锁外 drop Stream
        log::info!("Audio stream stopped");
        Ok(())
    }

    /// 重新启动麦克风采集（使用初始化时的配置）。
    pub fn rebind(&self) -> Result<(), crate::Error> {
        self.stop()?;
        self.start()
    }

    /// 暂停向后端发送音频。麦克风继续采集，数据在回调里直接丢弃。
    pub fn pause(&self) {
        self.paused.store(true, Ordering::Release);
        log::info!("Audio transmission paused");
    }

    /// 恢复向后端发送音频。
    pub fn resume(&self) {
        self.paused.store(false, Ordering::Release);
        log::info!("Audio transmission resumed");
    }

    /// 当前是否有活跃的麦克风 stream。
    pub fn is_running(&self) -> bool {
        self.stream.lock().ok().map(|g| g.is_some()).unwrap_or(false)
    }

    /// 当前是否处于暂停状态。
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }
}

fn build_i16_stream(
    device: &cpal::Device,
    stream_config: &cpal::StreamConfig,
    decimation: u32,
    actual_rate: u32,
    target_rate_out: u32,
    audio_tx: broadcast::Sender<crate::AudioFrame>,
    paused: Arc<AtomicBool>,
) -> Result<cpal::Stream, cpal::BuildStreamError> {
    let err_fn = |err| log::error!("audio stream error: {}", err);
    if decimation > 1 {
        device.build_input_stream(
            stream_config,
            move |data: &[i16], _| {
                if paused.load(Ordering::Acquire) {
                    return;
                }
                log::debug!("cpal callback: {} samples @ {}Hz", data.len(), actual_rate);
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
                let _ = audio_tx.send(frame);
            },
            err_fn,
            None,
        )
    } else {
        device.build_input_stream(
            stream_config,
            move |data: &[i16], _| {
                if paused.load(Ordering::Acquire) {
                    return;
                }
                log::debug!("cpal callback: {} samples @ {}Hz", data.len(), actual_rate);
                let frame = crate::AudioFrame {
                    sample_rate: target_rate_out,
                    data: Arc::from(data.to_vec().into_boxed_slice()),
                };
                let _ = audio_tx.send(frame);
            },
            err_fn,
            None,
        )
    }
}

fn build_f32_stream(
    device: &cpal::Device,
    stream_config: &cpal::StreamConfig,
    decimation: u32,
    actual_rate: u32,
    target_rate_out: u32,
    audio_tx: broadcast::Sender<crate::AudioFrame>,
    paused: Arc<AtomicBool>,
) -> Result<cpal::Stream, cpal::BuildStreamError> {
    let err_fn = |err| log::error!("audio stream error: {}", err);
    if decimation > 1 {
        device.build_input_stream(
            stream_config,
            move |data: &[f32], _| {
                if paused.load(Ordering::Acquire) {
                    return;
                }
                log::debug!("cpal callback: {} samples @ {}Hz", data.len(), actual_rate);
                let downsampled: Vec<i16> = data
                    .chunks(decimation as usize)
                    .map(|chunk| {
                        let avg: f32 = chunk.iter().sum::<f32>() / chunk.len() as f32;
                        (avg * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32) as i16
                    })
                    .collect();
                let frame = crate::AudioFrame {
                    sample_rate: target_rate_out,
                    data: Arc::from(downsampled.into_boxed_slice()),
                };
                let _ = audio_tx.send(frame);
            },
            err_fn,
            None,
        )
    } else {
        device.build_input_stream(
            stream_config,
            move |data: &[f32], _| {
                if paused.load(Ordering::Acquire) {
                    return;
                }
                log::debug!("cpal callback: {} samples @ {}Hz", data.len(), actual_rate);
                let converted: Vec<i16> = data
                    .iter()
                    .map(|&s| (s * i16::MAX as f32).clamp(i16::MIN as f32, i16::MAX as f32) as i16)
                    .collect();
                let frame = crate::AudioFrame {
                    sample_rate: target_rate_out,
                    data: Arc::from(converted.into_boxed_slice()),
                };
                let _ = audio_tx.send(frame);
            },
            err_fn,
            None,
        )
    }
}

fn build_u8_stream(
    device: &cpal::Device,
    stream_config: &cpal::StreamConfig,
    decimation: u32,
    actual_rate: u32,
    target_rate_out: u32,
    audio_tx: broadcast::Sender<crate::AudioFrame>,
    paused: Arc<AtomicBool>,
) -> Result<cpal::Stream, cpal::BuildStreamError> {
    let err_fn = |err| log::error!("audio stream error: {}", err);
    if decimation > 1 {
        device.build_input_stream(
            stream_config,
            move |data: &[u8], _| {
                if paused.load(Ordering::Acquire) {
                    return;
                }
                log::debug!("cpal callback: {} samples @ {}Hz", data.len(), actual_rate);
                let downsampled: Vec<i16> = data
                    .chunks(decimation as usize)
                    .map(|chunk| {
                        let avg: f32 = chunk.iter().map(|&s| (s as i16 - 128) as f32).sum::<f32>()
                            / chunk.len() as f32;
                        ((avg / 128.0) * i16::MAX as f32)
                            .clamp(i16::MIN as f32, i16::MAX as f32) as i16
                    })
                    .collect();
                let frame = crate::AudioFrame {
                    sample_rate: target_rate_out,
                    data: Arc::from(downsampled.into_boxed_slice()),
                };
                let _ = audio_tx.send(frame);
            },
            err_fn,
            None,
        )
    } else {
        device.build_input_stream(
            stream_config,
            move |data: &[u8], _| {
                if paused.load(Ordering::Acquire) {
                    return;
                }
                log::debug!("cpal callback: {} samples @ {}Hz", data.len(), actual_rate);
                let converted: Vec<i16> = data
                    .iter()
                    .map(|&s| {
                        ((s as i16 - 128) as f32 / 128.0 * i16::MAX as f32)
                            .clamp(i16::MIN as f32, i16::MAX as f32) as i16
                    })
                    .collect();
                let frame = crate::AudioFrame {
                    sample_rate: target_rate_out,
                    data: Arc::from(converted.into_boxed_slice()),
                };
                let _ = audio_tx.send(frame);
            },
            err_fn,
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn skip_if_no_device() -> Option<AudioCapture> {
        let host = cpal::default_host();
        if host.default_input_device().is_none() {
            eprintln!("skipping audio test: no input device");
            return None;
        }
        let config = crate::AudioConfig::default();
        match AudioCapture::new(&config) {
            Ok(c) => Some(c),
            Err(e) => {
                eprintln!("skipping audio test: {:?}", e);
                None
            }
        }
    }

    #[test]
    fn test_pause_resume() {
        let Some(capture) = skip_if_no_device() else { return };
        assert!(!capture.is_paused());
        capture.pause();
        assert!(capture.is_paused());
        capture.resume();
        assert!(!capture.is_paused());
    }

    #[test]
    fn test_stop_and_rebind() {
        let Some(capture) = skip_if_no_device() else { return };
        assert!(capture.is_running());
        capture.stop().unwrap();
        assert!(!capture.is_running());
        capture.rebind().unwrap();
        assert!(capture.is_running());
    }
}
