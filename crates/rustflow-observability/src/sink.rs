//! A UDP log sink for the processes' own log lines (RF-106, ADR-025).
//!
//! `serve` and `worker` print one line per event. With `RUSTFLOW_LOG_SINK`
//! set, every such line is also sent as one syslog (RFC 5424) datagram to a
//! collector. Sending is best effort: a full socket or a sink that is down
//! drops the datagram and never delays or fails the command.
//!
//! See `specs/RF-106-log-sink.md` and `docs/adr/ADR-025-log-sink.md`.

use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};

/// Application name in the syslog header.
pub const APP_NAME: &str = "rustflow";

/// Largest UDP payload over IPv4, in octets. A longer message is not sent.
pub const MAX_DATAGRAM_BYTES: usize = 65_507;

/// Syslog facility 1 (user-level messages).
const FACILITY: u8 = 1;

/// Syslog severity of a `warn` line.
pub const SEVERITY_WARNING: u8 = 4;

/// Syslog severity of any other line.
pub const SEVERITY_INFO: u8 = 6;

/// Formats one RFC 5424 syslog message:
/// `<PRI>1 TIMESTAMP HOSTNAME APP-NAME PROCID MSGID STRUCTURED-DATA MSG`.
/// HOSTNAME, MSGID and STRUCTURED-DATA are the NILVALUE `-`, APP-NAME is
/// [`APP_NAME`], and PRI is [`FACILITY`] times 8 plus `severity`.
pub fn syslog_message(severity: u8, ts: &str, pid: u32, msg: &str) -> String {
    let pri = u32::from(FACILITY) * 8 + u32::from(severity.min(7));
    format!("<{pri}>1 {ts} - {APP_NAME} {pid} - - {msg}")
}

/// A connected UDP socket that carries the process's log lines to a
/// collector as syslog messages.
#[derive(Debug)]
pub struct LogSink {
    socket: UdpSocket,
    target: SocketAddr,
}

impl LogSink {
    /// Opens a sink for `spec`, which must be `udp://HOST:PORT`. HOST is a
    /// name or an address, resolved once, now; the first address is used.
    /// An error is the text of a usage error: a wrong scheme, a target
    /// that does not resolve, or a socket that cannot be opened.
    pub fn open(spec: &str) -> Result<LogSink, String> {
        let rest = spec.strip_prefix("udp://").ok_or_else(|| {
            format!(
                "RUSTFLOW_LOG_SINK must be `udp://HOST:PORT`, not `{}`",
                spec.escape_default()
            )
        })?;
        if rest.is_empty() || rest.contains('/') {
            return Err(format!(
                "RUSTFLOW_LOG_SINK must be `udp://HOST:PORT`, not `{}`",
                spec.escape_default()
            ));
        }
        let mut addrs = rest
            .to_socket_addrs()
            .map_err(|e| format!("RUSTFLOW_LOG_SINK: cannot resolve `{rest}`: {e}"))?;
        let target = addrs
            .next()
            .ok_or_else(|| format!("RUSTFLOW_LOG_SINK: `{rest}` resolved to no address"))?;
        let bind = if target.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        let socket = UdpSocket::bind(bind)
            .map_err(|e| format!("RUSTFLOW_LOG_SINK: cannot open a UDP socket: {e}"))?;
        socket
            .connect(target)
            .map_err(|e| format!("RUSTFLOW_LOG_SINK: cannot use {target}: {e}"))?;
        socket
            .set_nonblocking(true)
            .map_err(|e| format!("RUSTFLOW_LOG_SINK: cannot make the socket non-blocking: {e}"))?;
        Ok(LogSink { socket, target })
    }

    /// The address the sink sends to.
    pub fn target(&self) -> SocketAddr {
        self.target
    }

    /// Sends one line as a syslog message: `warn` selects
    /// [`SEVERITY_WARNING`], anything else [`SEVERITY_INFO`]. Returns `true`
    /// when the socket accepted the datagram; a message longer than
    /// [`MAX_DATAGRAM_BYTES`] is dropped and returns `false`. A send error
    /// (a full socket, a sink that is down) is ignored here, not reported.
    pub fn line(&self, warn: bool, ts: &str, pid: u32, text: &str) -> bool {
        let severity = if warn {
            SEVERITY_WARNING
        } else {
            SEVERITY_INFO
        };
        let message = syslog_message(severity, ts, pid, text);
        if message.len() > MAX_DATAGRAM_BYTES {
            return false;
        }
        self.socket.send(message.as_bytes()).is_ok()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn syslog_messages_carry_facility_and_severity() {
        assert_eq!(
            syslog_message(
                SEVERITY_INFO,
                "2026-12-22T18:00:00.000Z",
                42,
                "{\"msg\":\"hi\"}"
            ),
            "<14>1 2026-12-22T18:00:00.000Z - rustflow 42 - - {\"msg\":\"hi\"}"
        );
        assert_eq!(
            syslog_message(
                SEVERITY_WARNING,
                "2026-12-22T18:00:00.000Z",
                7,
                "step failed"
            ),
            "<12>1 2026-12-22T18:00:00.000Z - rustflow 7 - - step failed"
        );
    }

    #[test]
    fn a_sink_must_be_udp_host_and_port() {
        for bad in [
            "http://127.0.0.1:5140",
            "127.0.0.1:5140",
            "udp://",
            "udp:///5140",
        ] {
            let e = LogSink::open(bad).err().unwrap();
            assert!(
                e.contains("RUSTFLOW_LOG_SINK must be `udp://HOST:PORT`"),
                "{bad}: {e}"
            );
        }
        let e = LogSink::open("udp://127.0.0.1").err().unwrap();
        assert!(e.contains("RUSTFLOW_LOG_SINK: cannot resolve"), "{e}");
    }
}
