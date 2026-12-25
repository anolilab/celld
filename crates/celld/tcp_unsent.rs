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

use std::os::fd::AsFd;

/// The most unsent bytes the kernel holds on a connection. The bytes already in
/// flight, up to the peer's window, do not count against it.
pub const UNSENT_LIMIT: u32 = 128 * 1024;

/// Limit the unsent bytes on a TCP connection to [`UNSENT_LIMIT`], whatever the
/// default of the host is. A socket that refuses the option keeps the default,
/// which is logged once: the limits on that socket then rest on the kernel's own
/// wake-ups.
pub fn limit_unsent_bytes(socket: &impl AsFd) {
    static REFUSED: std::sync::Once = std::sync::Once::new();
    if let Err(error) = socket2::SockRef::from(socket).set_tcp_notsent_lowat(UNSENT_LIMIT) {
        REFUSED.call_once(|| {
            tracing::warn!(
                %error,
                "could not limit the unsent bytes of a WebSocket connection; its limits \
                 follow the kernel's wake-ups"
            );
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The limit holds whatever the default of the host is: the socket starts
    /// from a value that is not the limit, as on a host whose default is none.
    #[test]
    fn the_limit_replaces_the_default_of_the_host() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let socket = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let socket_ref = socket2::SockRef::from(&socket);
        socket_ref.set_tcp_notsent_lowat(1 << 20).unwrap();
        assert_eq!(socket_ref.tcp_notsent_lowat().unwrap(), 1 << 20);
        limit_unsent_bytes(&socket);
        assert_eq!(socket_ref.tcp_notsent_lowat().unwrap(), UNSENT_LIMIT);
    }
}
