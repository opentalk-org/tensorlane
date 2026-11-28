//! Dead peers on TCP (design §6: a dropped connection is a dead peer). A machine that loses
//! power or drops off the network sends no FIN or RST, so without these options its
//! connections hang for minutes: about 2 minutes of SYN retries for a dial, about 15 of
//! data retransmissions for a request. Keepalive probes find a dead peer of an idle
//! connection, `TCP_USER_TIMEOUT` one with data in flight; either drops the connection
//! after `DEAD_PEER`. A stopped (SIGSTOP) process still has its kernel answer for it, so
//! its connections stay up.

use std::os::fd::AsRawFd;
use std::time::Duration;

use tokio::net::TcpStream;

pub(crate) const DEAD_PEER: Duration = Duration::from_secs(10);
/// Remote (non-loopback) TCP liveness timeout: tolerates transient WAN congestion / packet-loss
/// bursts without kernel `ETIMEDOUT` drops while still failing dead remote hosts in 30 s.
const REMOTE_DEAD_PEER: Duration = Duration::from_secs(30);

/// `(TCP_KEEPIDLE, TCP_KEEPINTVL, TCP_KEEPCNT, TCP_USER_TIMEOUT_MS)` for a socket.
fn tcp_liveness(is_loopback: bool) -> (libc::c_int, libc::c_int, libc::c_int, libc::c_int) {
    if is_loopback {
        let secs = DEAD_PEER.as_secs() as libc::c_int;
        (
            secs / 5,
            secs / 5,
            4,
            DEAD_PEER.as_millis() as libc::c_int,
        )
    } else {
        (
            10,
            5,
            4,
            REMOTE_DEAD_PEER.as_millis() as libc::c_int,
        )
    }
}

pub(crate) fn watch(s: &TcpStream) -> std::io::Result<()> {
    let fd = s.as_raw_fd();
    let is_loopback = s.peer_addr().is_ok_and(|a| a.ip().is_loopback());
    let (idle, intvl, cnt, user_ms) = tcp_liveness(is_loopback);
    set(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, idle)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, intvl)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, cnt)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT, user_ms)
}

fn set(
    fd: libc::c_int,
    level: libc::c_int,
    name: libc::c_int,
    value: libc::c_int,
) -> std::io::Result<()> {
    // SAFETY: `fd` is a socket the caller's `TcpStream` keeps open for this call, and
    // setsockopt reads exactly `size_of::<c_int>()` bytes from `value`, which outlives it.
    let r = unsafe {
        libc::setsockopt(
            fd,
            level,
            name,
            (&value as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if r == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tcp_liveness_keeps_fast_loopback_and_widens_wan_timeout() {
        assert_eq!(tcp_liveness(true), (2, 2, 4, 10_000));
        assert_eq!(tcp_liveness(false), (10, 5, 4, 30_000));
    }
}
