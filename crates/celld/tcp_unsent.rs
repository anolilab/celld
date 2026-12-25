//! A short send queue for the connection of a WebSocket.
//!
//! Tokio writes to a socket only after the kernel reports it writable. For a TCP
//! socket on Linux that is when about a third of the send buffer is free, and the
//! buffer grows to megabytes, so a peer that keeps reading at 100 KiB/s lets no
//! write through for tens of seconds. A limit that counts the time without an
//! accepted write then cannot tell that peer from one that reads nothing.
//! `TCP_NOTSENT_LOWAT` makes the kernel accept a write whenever fewer than this
//! many bytes wait unsent, so every byte the peer's window lets through lets the
//! next write through, and a connection that moves at any rate shows it.

use std::os::fd::{AsRawFd, BorrowedFd};

/// The most unsent bytes the kernel holds on a connection. The bytes already in
/// flight, up to the peer's window, do not count against it.
pub const UNSENT_LIMIT: u32 = 128 * 1024;

/// Limit the unsent bytes on a TCP connection to [`UNSENT_LIMIT`], whatever the
/// default of the host is. Best effort: a socket that refuses the option keeps
/// the default, and the limits on a socket then rest on the kernel's own wake-ups.
pub fn limit_unsent_bytes(socket: BorrowedFd<'_>) {
    let value = UNSENT_LIMIT as libc::c_int;
    // SAFETY: the descriptor is a live socket for the whole call, `BorrowedFd`
    // guarantees that, and the option takes one `c_int` of the size passed.
    let _ = unsafe {
        libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_NOTSENT_LOWAT,
            (&raw const value).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsFd;

    fn lowat(socket: &std::net::TcpStream) -> libc::c_int {
        let mut value: libc::c_int = 0;
        let mut size = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
        // SAFETY: the descriptor is open, and `value` has the size passed.
        let result = unsafe {
            libc::getsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_NOTSENT_LOWAT,
                (&raw mut value).cast(),
                &raw mut size,
            )
        };
        assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
        value
    }

    fn set_lowat(socket: &std::net::TcpStream, value: libc::c_int) {
        // SAFETY: the descriptor is open, and `value` has the size passed.
        let result = unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_NOTSENT_LOWAT,
                (&raw const value).cast(),
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        assert_eq!(result, 0, "{}", std::io::Error::last_os_error());
    }

    /// The limit holds whatever the default of the host is: the socket starts
    /// from a value that is not the limit, as on a host whose default is none.
    #[test]
    fn the_limit_replaces_the_default_of_the_host() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        set_lowat(&socket, 1 << 20);
        assert_eq!(lowat(&socket), 1 << 20);
        limit_unsent_bytes(socket.as_fd());
        assert_eq!(lowat(&socket), UNSENT_LIMIT as libc::c_int);
    }
}
