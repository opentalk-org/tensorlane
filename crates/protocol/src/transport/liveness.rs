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

pub(crate) fn watch(s: &TcpStream) -> std::io::Result<()> {
    let fd = s.as_raw_fd();
    let secs = DEAD_PEER.as_secs() as libc::c_int;
    set(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, 1)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, secs / 5)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, secs / 5)?;
    set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, 4)?;
    set(
        fd,
        libc::IPPROTO_TCP,
        libc::TCP_USER_TIMEOUT,
        DEAD_PEER.as_millis() as libc::c_int,
    )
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

    #[tokio::test]
    async fn tcp_connections_carry_the_dead_peer_options() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let s = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        watch(&s).unwrap();
        let sock = sockopt(&s, libc::IPPROTO_TCP, libc::TCP_USER_TIMEOUT);
        assert_eq!(sock, DEAD_PEER.as_millis() as libc::c_int);
        assert_eq!(sockopt(&s, libc::SOL_SOCKET, libc::SO_KEEPALIVE), 1);
    }

    fn sockopt(s: &TcpStream, level: libc::c_int, name: libc::c_int) -> libc::c_int {
        let mut v: libc::c_int = 0;
        let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: `s` keeps the socket open; `v` and `len` are valid for writes of their size.
        let r = unsafe {
            libc::getsockopt(
                s.as_raw_fd(),
                level,
                name,
                (&mut v as *mut libc::c_int).cast(),
                &mut len,
            )
        };
        assert_eq!(r, 0);
        v
    }
}
