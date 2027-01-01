//! What a stage asks of the peers that run its units.
use std::fmt::{self, Display, Formatter};

use tl_types::PeerInfo;

/// What each peer that runs units of a stage must have, and which peers suit it best. The default asks for nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StageNeeds {
    pub cpu_millis: u32,
    pub ram_bytes: u64,
    pub gpu_millis: u32,
    pub vram_bytes: u64,
    pub disk_bytes: u64,
    /// A peer must have all of them.
    pub labels: Vec<String>,
    /// Peers with this label come first. Others still get units.
    pub profile: Option<String>,
}

impl StageNeeds {
    /// Whether `peer` has now what its units must have. One without a processor takes no work, for example because it
    /// is about to leave.
    pub fn fits(&self, peer: &PeerInfo) -> bool {
        peer.cpu_millis > 0
            && self.cpu_millis <= peer.cpu_millis
            && self.ram_bytes <= peer.ram_bytes
            && self.gpu_millis <= peer.gpu_millis
            && self.vram_bytes <= peer.vram_bytes.unwrap_or(0)
            && self.disk_bytes <= peer.free_disk_bytes
            && self.labels.iter().all(|label| peer.labels.contains(label))
    }

    /// Whether `peer` is of the wanted profile, if there is one.
    pub(super) fn suits(&self, peer: &PeerInfo) -> bool {
        self.profile.as_ref().is_none_or(|profile| peer.labels.contains(profile))
    }

    pub(super) fn wants_gpu(&self) -> bool {
        self.gpu_millis > 0 || self.vram_bytes > 0
    }
}

/// What a peer must have, in the words of `tune`. Empty if that is nothing.
impl Display for StageNeeds {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let share =
            |name, millis: u32| (millis > 0).then(|| format!("{name} = {}", f64::from(millis) / 1000.0));
        let bytes = |name, bytes: u64| (bytes > 0).then(|| format!("{name} = {bytes} bytes"));
        let amounts = [
            share("cpu", self.cpu_millis),
            bytes("ram", self.ram_bytes),
            share("gpus", self.gpu_millis),
            bytes("vram", self.vram_bytes),
            bytes("disk", self.disk_bytes),
        ];
        let labels = self.labels.iter().map(|label| format!("label {label:?}"));
        f.write_str(&amounts.into_iter().flatten().chain(labels).collect::<Vec<_>>().join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_peer_fits_only_with_everything_that_is_needed() {
        let needs = StageNeeds {
            cpu_millis: 500,
            ram_bytes: 2,
            gpu_millis: 1000,
            vram_bytes: 3,
            disk_bytes: 4,
            labels: vec!["eu".into()],
            profile: Some("fast".into()),
        };
        let peer = PeerInfo {
            cpu_millis: 500,
            ram_bytes: 2,
            gpu_millis: 1000,
            vram_bytes: Some(3),
            free_disk_bytes: 4,
            labels: vec!["eu".into(), "gpu".into()],
            ..PeerInfo::default()
        };
        assert!(needs.fits(&peer) && !needs.suits(&peer), "a profile is only a wish");
        for less in [
            PeerInfo { cpu_millis: 499, ..peer.clone() },
            PeerInfo { ram_bytes: 1, ..peer.clone() },
            PeerInfo { gpu_millis: 999, ..peer.clone() },
            PeerInfo { vram_bytes: None, ..peer.clone() },
            PeerInfo { free_disk_bytes: 3, ..peer.clone() },
            PeerInfo { labels: vec!["gpu".into()], ..peer.clone() },
        ] {
            assert!(!needs.fits(&less), "{less:?}");
        }
        assert!(!StageNeeds::default().fits(&PeerInfo::default()), "it is about to leave");
        let text = "cpu = 0.5, ram = 2 bytes, gpus = 1, vram = 3 bytes, disk = 4 bytes, label \"eu\"";
        assert_eq!(needs.to_string(), text);
    }
}
