use super::*;

#[test]
fn backoff_schedule() {
    let b = Backoff::default();
    let waits = [0, 1, 2, 7, 60].map(|n| b.wait(n, Duration::ZERO).unwrap());
    let cap = b.cap.as_millis();
    assert_eq!(waits.map(|w| w.as_millis()), [100, 200, 400, cap, cap]);
    let left = Duration::from_millis(3);
    assert_eq!(b.wait(9, b.deadline - left), Some(left), "attempts count");
    assert_eq!(b.wait(0, b.deadline), None);
}

/// Lines of `testdata/env.txt`: mode, variable, value (`-`: unset), the field read or `error`.
#[test]
fn config_from_env() {
    for line in include_str!("testdata/env.txt").lines() {
        let f: Vec<&str> = line.split(' ').collect();
        let mode = [Mode::Normal, Mode::Test][usize::from(f[0] == "test")];
        let var = |k: &str| (k == f[1] && f[2] != "-").then(|| f[2].to_owned());
        let got = match Config::from_env(mode, var) {
            Ok(c) if f[1] == "FG_RETENTION" => c.retention.as_secs(),
            Ok(c) if f[1] == "FG_DISK_CACHE" => c.disk_cache,
            Ok(c) if f[1] == "FG_LEASE_DEADLINE" => c.lease_deadline.as_secs(),
            Ok(c) => c.commit_interval.as_millis() as u64,
            Err(e) if e.to_string().contains(f[1]) => u64::MAX,
            Err(e) => panic!("{e}"),
        };
        assert_eq!(got, f[3].parse().unwrap_or(u64::MAX), "{line}");
    }
}
