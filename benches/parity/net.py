"""Benchmark network: one user + network namespace whose loopback carries every TCP link.

`enter()` re-executes the current command under `unshare -rn` (no root needed). Inside, the
loopback MTU is 1500 and TCP buffers are raised so one stream can fill a 200 ms link. `shape()`
puts netem on loopback egress with a prio qdisc: packets *to* a shaped port go through band 1
(the upload direction), packets *from* it through band 2 (download), and each band has its own
delay (RTT/2) and optional rate, so each direction is an independent shared bottleneck. All
other traffic (band 3) is unshaped.

Shaped ports are the storage endpoint and, in the hosted deployment, the server. Links that are
Unix sockets or shared memory (local client <-> host, host <-> workers) cannot be shaped; they
are on one machine in a real local deployment as well. The proxy-free design keeps real TCP slow
start, windows and per-connection limits, which a userspace delay proxy would hide."""

import json
import os
import subprocess
import sys
from dataclasses import dataclass

MARK = "TL_PARITY_LAB"


@dataclass(frozen=True)
class Profile:
    name: str
    rtt_ms: float
    mbit: float | None = None  # per-direction cap
    loss_pct: float = 0.0

    @property
    def shaped(self) -> bool:
        return self.rtt_ms > 0 or self.mbit is not None or self.loss_pct > 0


PROFILES = {
    p.name: p
    for p in (
        Profile("0ms", 0),
        Profile("150ms", 150),
        Profile("200ms", 200),
        Profile("200ms-100mbit", 200, 100),
        Profile("0ms-100mbit", 0, 100),
    )
}


def inside() -> bool:
    return os.environ.get(MARK) == "1"


def enter(argv: list[str]) -> None:
    """Replaces this process with `argv` inside a fresh user + network namespace."""
    if inside():
        return
    env = dict(os.environ, **{MARK: "1"})
    os.execvpe("unshare", ["unshare", "-rn", "--", sys.executable, *argv], env)


def sh(*args: str, check: bool = True) -> str:
    proc = subprocess.run(args, capture_output=True, text=True)
    if check and proc.returncode:
        raise RuntimeError(f"{' '.join(args)}: {proc.stderr.strip()}")
    return proc.stdout


def sysctl(name: str, value: str | None = None) -> str:
    path = "/proc/sys/" + name.replace(".", "/")
    if value is not None:
        with open(path, "w") as f:
            f.write(value)
    with open(path) as f:
        return f.read().strip()


TCP_BUFFERS = "4096 131072 67108864"  # max 64 MiB >= 2 x BDP at 200 ms x 1 Gbit/s


def setup() -> dict:
    """Configures loopback once per lab and returns the recorded TCP settings."""
    assert inside(), "net.setup() must run inside the lab namespace"
    sh("ip", "link", "set", "lo", "up")
    sh("ip", "link", "set", "lo", "mtu", "1500")
    sysctl("net.ipv4.tcp_wmem", TCP_BUFFERS)
    sysctl("net.ipv4.tcp_rmem", TCP_BUFFERS)
    sysctl("net.ipv4.tcp_slow_start_after_idle", "0")
    return settings()


def settings() -> dict:
    return {
        "congestion_control": sysctl("net.ipv4.tcp_congestion_control"),
        "tcp_wmem": sysctl("net.ipv4.tcp_wmem"),
        "tcp_rmem": sysctl("net.ipv4.tcp_rmem"),
        "slow_start_after_idle": sysctl("net.ipv4.tcp_slow_start_after_idle"),
        # /sys shows the mounting namespace's devices, so ask the kernel through ip(8).
        "mtu": json.loads(sh("ip", "-j", "link", "show", "lo"))[0]["mtu"],
        "qdisc": sh("tc", "qdisc", "show", "dev", "lo").strip(),
    }


def clear() -> None:
    sh("tc", "qdisc", "del", "dev", "lo", "root", check=False)


def shape(profile: Profile, ports: list[int] | None) -> dict:
    """Applies `profile` to traffic to and from `ports`, or to all loopback TCP when `ports` is
    None (peer links listen on ports the nodes choose); returns the recorded settings."""
    clear()
    if profile.shaped:
        sh("tc", "qdisc", "add", "dev", "lo", "root", "handle", "1:", "prio", "bands", "3",
           "priomap", *["2"] * 16)
        for band in ("1", "2"):
            netem = ["delay", f"{profile.rtt_ms / 2}ms", "limit", "200000"]
            if profile.mbit:
                netem += ["rate", f"{profile.mbit}mbit"]
            if profile.loss_pct:
                netem += ["loss", f"{profile.loss_pct}%"]
            sh("tc", "qdisc", "add", "dev", "lo", "parent", f"1:{band}", "handle", f"{band}0:", "netem", *netem)
        if ports is None:
            # Every TCP packet crosses lo once per direction: RTT/2 each way gives one RTT.
            sh("tc", "filter", "add", "dev", "lo", "parent", "1:", "protocol", "ip", "prio", "1",
               "u32", "match", "ip", "protocol", "6", "0xff", "flowid", "1:1")
        for port in ports or []:
            for field, band in (("dport", "1"), ("sport", "2")):
                sh("tc", "filter", "add", "dev", "lo", "parent", "1:", "protocol", "ip", "prio", "1",
                   "u32", "match", "ip", field, str(port), "0xffff", "flowid", f"1:{band}")
    return dict(settings(), profile=profile.name, ports=ports)


def verify(profile: Profile, port: int) -> float:
    """Measured TCP connect time to `port` in ms (one RTT), after a warm-up connect."""
    import socket
    import time

    best = float("inf")
    for _ in range(3):
        start = time.perf_counter()
        with socket.create_connection(("127.0.0.1", port)):
            best = min(best, (time.perf_counter() - start) * 1000)
    if profile.rtt_ms and not (profile.rtt_ms * 0.95 <= best <= profile.rtt_ms * 1.1 + 5):
        raise RuntimeError(f"profile {profile.name}: measured RTT {best:.1f} ms")
    return best
