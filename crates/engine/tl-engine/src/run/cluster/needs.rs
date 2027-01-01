//! What the `tune` of an operation asks of the peers that run it.
use std::str::FromStr;

use tl_core::{Result, invalid};
use tl_graph::TuneHints;
use tl_mesh::StageNeeds;

fn hint<T: FromStr>(hints: &TuneHints, name: &str) -> Result<Option<T>> {
    let parse = |value: &String| value.parse().map_err(|_| invalid(format!("invalid tune {name} = {value}")));
    hints.get(name).map(parse).transpose()
}

fn millis(hints: &TuneHints, name: &str) -> Result<u32> {
    // The compiler checked the range.
    Ok(hint::<f64>(hints, name)?.map_or(0, |share| (share * 1000.0).round() as u32))
}

/// What the operation names for each of its processes, and the profile that it would like. It cannot ask for labels.
pub(super) fn needs(hints: &TuneHints) -> Result<StageNeeds> {
    Ok(StageNeeds {
        cpu_millis: millis(hints, "cpu")?,
        ram_bytes: hint(hints, "ram")?.unwrap_or(0),
        gpu_millis: millis(hints, "gpus")?,
        vram_bytes: hint(hints, "vram")?.unwrap_or(0),
        disk_bytes: hint(hints, "disk")?.unwrap_or(0),
        labels: Vec::new(),
        profile: hints.get("profile").cloned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stage_needs_what_the_operation_names_and_nothing_else() {
        assert_eq!(needs(&TuneHints::new()).unwrap(), StageNeeds::default());
        let hint = |(name, value): (&str, &str)| (name.to_owned(), value.to_owned());
        let named = [
            ("cpu", "0.25"),
            ("gpus", "1.5"),
            ("ram", "7"),
            ("vram", "9"),
            ("disk", "8"),
            ("profile", "fast"),
        ];
        let expected = StageNeeds {
            cpu_millis: 250,
            ram_bytes: 7,
            gpu_millis: 1500,
            vram_bytes: 9,
            disk_bytes: 8,
            labels: Vec::new(),
            profile: Some("fast".into()),
        };
        assert_eq!(needs(&named.map(hint).into()).unwrap(), expected);
        assert!(needs(&[hint(("disk", "much"))].into()).is_err());
    }
}
