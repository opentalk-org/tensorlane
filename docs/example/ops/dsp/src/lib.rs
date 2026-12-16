//! Rust DSP operations using generated `types::AudioClip` and `rs_worker::Blob`.

pub mod types;

use rs_worker::Blob;
use types::{AudioClip, WordCount, WordEvent, WordRow as Word};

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

/// Return two columns, preserving empty prompts as a missing first word.
pub fn word_stats(text: &str) -> (i64, Option<String>) {
    let mut words = text.split_whitespace();
    let first = words.next().map(str::to_owned);
    (words.count() as i64 + i64::from(first.is_some()), first)
}

/// Stream distinct words in sorted order and send the count to a second output port.
pub fn inventory(rows: impl IntoIterator<Item = Word>) -> impl Iterator<Item = WordEvent> {
    let words: std::collections::BTreeSet<_> = rows.into_iter().map(|row| row.word).collect();
    let count = WordCount { total_words: words.len() as i64 };
    words
        .into_iter()
        .map(|word| WordEvent::WordRow(Word { word }))
        .chain(std::iter::once(WordEvent::WordCount(count)))
}
