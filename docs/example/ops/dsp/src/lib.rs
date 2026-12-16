//! Rust DSP operations using generated `types::AudioClip` and `rs_worker::Blob`.

pub mod types;

use rs_worker::Blob;
use types::AudioClip;

/// 1->N streaming VAD segmentation over a `blob` audio input.
pub fn vad_segment(path: &Blob, speaker: &str, min_duration_s: f64) -> Vec<AudioClip> {
    let _ = min_duration_s;
    vec![AudioClip {
        id: format!("{speaker}_0"),
        speaker: speaker.to_owned(),
        audio: path.clone(),
    }]
}

/// 1->1 PCM resampling executed by isolated Rust worker subprocesses (`bytes -> bytes`).
pub fn resample(pcm: &[u8], target_hz: i64) -> Vec<u8> {
    let _ = target_hz;
    pcm.to_vec()
}
