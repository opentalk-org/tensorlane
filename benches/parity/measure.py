"""Memory and CPU of one contender during one trial.

cgroup v2 `memory.peak` needs a delegated cgroup, which this host does not grant (the service
cgroup is root-owned); the report records that. Instead a sampler thread reads PSS from
`/proc/<pid>/smaps_rollup` (so shared memfd/shm pages are not double counted) and CPU ticks from
`/proc/<pid>/stat` for every process of the contender every 20 ms. A contender is the set of
processes whose command line matches its markers (the `tl` launcher, host and workers, or the
Python runner), so a detached host that is not our child is still measured."""

import os
from pathlib import Path
import threading
import time

TICK = os.sysconf("SC_CLK_TCK")
PAGE_KB = os.sysconf("SC_PAGE_SIZE") // 1024


def _read(path: str) -> str | None:
    try:
        with open(path) as f:
            return f.read()
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return None


def pss_kb(pid: int) -> int:
    text = _read(f"/proc/{pid}/smaps_rollup")
    if text is None:
        return 0
    for line in text.splitlines():
        if line.startswith("Pss:"):
            return int(line.split()[1])
    return 0


def cpu_ticks(pid: int) -> int:
    text = _read(f"/proc/{pid}/stat")
    if text is None:
        return 0
    fields = text.rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])  # utime + stime


def matching(markers: tuple[str, ...]) -> list[int]:
    me = os.getpid()
    out = []
    for name in os.listdir("/proc"):
        if not name.isdigit() or int(name) == me:
            continue
        cmd = _read(f"/proc/{name}/cmdline")
        if cmd and any(m in cmd for m in markers):
            out.append(int(name))
    return out


class Sampler:
    """Samples the processes matching `markers` until `stop()`; then exposes peak PSS (sum over
    processes at each sample), idle PSS (first sample) and CPU seconds used during the trial."""

    def __init__(self, markers: tuple[str, ...], period: float = 0.02):
        self.markers, self.period = markers, period
        self.first: dict[int, int] = {}
        self.last: dict[int, int] = {}
        self.peak_kb = 0
        self.idle_kb = None
        self.samples = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def __enter__(self):
        self._sample()
        self._thread.start()
        return self

    def __exit__(self, *exc):
        self._stop.set()
        self._thread.join()
        self._sample()

    def _sample(self) -> None:
        total = 0
        for pid in matching(self.markers):
            total += pss_kb(pid)
            ticks = cpu_ticks(pid)
            # A process first seen mid-trial started during it, so all its time counts.
            self.first.setdefault(pid, ticks if self.samples == 0 else 0)
            self.last[pid] = ticks
        if self.idle_kb is None:
            self.idle_kb = total
        self.peak_kb = max(self.peak_kb, total)
        self.samples += 1

    def _loop(self) -> None:
        while not self._stop.wait(self.period):
            self._sample()

    def result(self) -> dict:
        cpu = sum(max(0, self.last[p] - self.first.get(p, 0)) for p in self.last) / TICK
        return {"peak_mb": self.peak_kb / 1024, "idle_mb": (self.idle_kb or 0) / 1024,
                "cpu_s": cpu, "samples": self.samples}


def loopback_bytes() -> int:
    """Bytes received on `lo` in this network namespace. Every loopback packet is received once,
    so this totals all local traffic: object store, peers, relay and client-host links."""
    for line in (_read("/proc/net/dev") or "").splitlines():
        name, _, fields = line.partition(":")
        if name.strip() == "lo":
            return int(fields.split()[0])
    raise RuntimeError("no lo interface in /proc/net/dev")


def du(path: Path) -> int:
    """Bytes allocated under `path` (0 when absent)."""
    total = 0
    for dirpath, _, files in os.walk(path):
        for name in files:
            try:
                total += os.lstat(os.path.join(dirpath, name)).st_blocks * 512
            except FileNotFoundError:
                continue
    return total


def host_info() -> dict:
    """CPU frequency, thermal zones and steal time, recorded with each calibration point."""
    stat = (_read("/proc/stat") or "").splitlines()[0].split()
    freqs = []
    for cpu in range(os.cpu_count() or 1):
        f = _read(f"/sys/devices/system/cpu/cpu{cpu}/cpufreq/scaling_cur_freq")
        if f:
            freqs.append(int(f) // 1000)
    temps = []
    for zone in range(16):
        t = _read(f"/sys/class/thermal/thermal_zone{zone}/temp")
        if t:
            temps.append(int(t) / 1000)
    return {"time": time.time(), "steal_ticks": int(stat[8]) if len(stat) > 8 else None,
            "mhz": freqs, "temps_c": temps, "load": os.getloadavg()}
