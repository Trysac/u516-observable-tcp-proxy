//! A minimal HTTP/1.1 responder that serves `GET /metrics`.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crate::error::{ProxyError, io_err};
use crate::metrics::MetricsSource;

const MAX_IN_FLIGHT: usize = 64;
const MAX_REQUEST: usize = 8192;
const IO_TIMEOUT: Duration = Duration::from_secs(2);
const POLL: Duration = Duration::from_millis(5);
const METRICS_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Serves the Prometheus text of a [`MetricsSource`] on `GET /metrics`.
pub struct MetricsServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl MetricsServer {
    /// Binds `addr` and starts serving. At most 64 requests are handled at once.
    ///
    /// # Errors
    ///
    /// Returns [`ProxyError::Bind`] when the address cannot be bound and [`ProxyError::Io`]
    /// for other socket failures.
    pub fn bind(addr: SocketAddr, source: MetricsSource) -> Result<Self, ProxyError> {
        let listener = TcpListener::bind(addr).map_err(|e| ProxyError::Bind(e.to_string()))?;
        listener.set_nonblocking(true).map_err(|e| io_err(&e))?;
        let local = listener.local_addr().map_err(|e| io_err(&e))?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let handle = thread::Builder::new()
            .name("otp-metrics".into())
            .spawn(move || accept_loop(&listener, &source, &flag))
            .map_err(|e| io_err(&e))?;
        Ok(Self {
            addr: local,
            stop,
            handle: Some(handle),
        })
    }

    /// The real address being served.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops the server and waits for its accept thread.
    pub fn stop(mut self) {
        self.halt();
    }

    fn halt(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

impl Drop for MetricsServer {
    fn drop(&mut self) {
        self.halt();
    }
}

fn accept_loop(listener: &TcpListener, source: &MetricsSource, stop: &AtomicBool) {
    let in_flight = Arc::new(AtomicUsize::new(0));
    while !stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                if in_flight.load(Ordering::SeqCst) >= MAX_IN_FLIGHT {
                    continue;
                }
                in_flight.fetch_add(1, Ordering::SeqCst);
                let src = source.clone();
                let counter = Arc::clone(&in_flight);
                let spawned = thread::Builder::new()
                    .name("otp-http".into())
                    .spawn(move || {
                        let _ = handle(stream, &src);
                        counter.fetch_sub(1, Ordering::SeqCst);
                    });
                if spawned.is_err() {
                    in_flight.fetch_sub(1, Ordering::SeqCst);
                }
            }
            Err(_) => thread::sleep(POLL),
        }
    }
}

fn handle(mut stream: TcpStream, source: &MetricsSource) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 1024];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        if buf.len() > MAX_REQUEST {
            stream.write_all(&build(400, "Bad Request", "", "request too large\n"))?;
            return stream.shutdown(Shutdown::Write);
        }
        let n = stream.read(&mut chunk)?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    let response = respond(&buf, || source.snapshot().to_prometheus());
    stream.write_all(&response)?;
    stream.shutdown(Shutdown::Write)
}

fn build(status: u16, reason: &str, extra: &str, body: &str) -> Vec<u8> {
    let ctype = if status == 200 {
        METRICS_TYPE
    } else {
        "text/plain; charset=utf-8"
    };
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\n{extra}Connection: close\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn respond(request: &[u8], body: impl Fn() -> String) -> Vec<u8> {
    let text = String::from_utf8_lossy(request);
    let line = text.lines().next().unwrap_or("");
    let mut parts = line.split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return build(400, "Bad Request", "", "bad request\n");
    };
    if !version.starts_with("HTTP/1.") {
        return build(400, "Bad Request", "", "bad request\n");
    }
    if method != "GET" {
        return build(
            405,
            "Method Not Allowed",
            "Allow: GET\r\n",
            "method not allowed\n",
        );
    }
    let path = target.split('?').next().unwrap_or("");
    if path == "/metrics" {
        build(200, "OK", "", &body())
    } else {
        build(404, "Not Found", "", "not found\n")
    }
}
