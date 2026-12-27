//! The TCP proxy: accept loop, per-connection relay threads and shutdown.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::error::{ProxyError, io_err};
use crate::metrics::{Metrics, MetricsSource, Stats};

const POLL: Duration = Duration::from_millis(5);
const READ_POLL: Duration = Duration::from_millis(25);
const ABORT_WAIT: Duration = Duration::from_secs(2);
const BUF: usize = 32 * 1024;

/// Configuration of a [`Proxy`].
#[derive(Debug, Clone)]
pub struct ProxyConfig {
    /// Address to listen on; port 0 picks a free port.
    pub listen: SocketAddr,
    /// Address every connection is forwarded to.
    pub upstream: SocketAddr,
    /// Maximum simultaneous connections (two threads each); more are refused.
    pub max_connections: usize,
    /// Time allowed to connect to the upstream (default 5 s).
    pub connect_timeout: Duration,
    /// A connection without bytes in either direction this long is closed.
    pub idle_timeout: Duration,
}

impl Default for ProxyConfig {
    fn default() -> Self {
        let any = SocketAddr::from(([127, 0, 0, 1], 0));
        Self {
            listen: any,
            upstream: any,
            max_connections: 1024,
            connect_timeout: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(300),
        }
    }
}

impl ProxyConfig {
    fn validate(&self) -> Result<(), ProxyError> {
        if self.max_connections == 0 {
            return Err(ProxyError::InvalidConfig(
                "max_connections must be at least 1".into(),
            ));
        }
        if self.connect_timeout.is_zero() {
            return Err(ProxyError::InvalidConfig(
                "connect_timeout must be positive".into(),
            ));
        }
        if self.idle_timeout.is_zero() {
            return Err(ProxyError::InvalidConfig(
                "idle_timeout must be positive".into(),
            ));
        }
        Ok(())
    }
}

/// Outcome of [`Proxy::shutdown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShutdownReport {
    /// Connections that finished by themselves within the grace period.
    pub drained: usize,
    /// Connections that were still open and were closed forcibly.
    pub aborted: usize,
}

struct Shared {
    stats: Arc<Stats>,
    stop: AtomicBool,
    abort: AtomicBool,
    next_id: AtomicU64,
    conns: Mutex<HashMap<u64, TcpStream>>,
    cfg: ProxyConfig,
}

impl Shared {
    fn conns(&self) -> MutexGuard<'_, HashMap<u64, TcpStream>> {
        self.conns.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kill_all(&self) {
        for s in self.conns().values() {
            let _ = s.shutdown(Shutdown::Both);
        }
    }
}

/// A running TCP proxy. Dropping it stops it and closes every connection.
pub struct Proxy {
    addr: SocketAddr,
    shared: Arc<Shared>,
    accept: Option<JoinHandle<()>>,
}

impl Proxy {
    /// Binds the listening socket and starts accepting connections.
    ///
    /// # Errors
    ///
    /// Returns [`ProxyError::InvalidConfig`] for unusable limits, [`ProxyError::Bind`] when the
    /// address cannot be bound and [`ProxyError::Io`] for other socket failures.
    pub fn bind(config: ProxyConfig) -> Result<Self, ProxyError> {
        config.validate()?;
        let listener =
            TcpListener::bind(config.listen).map_err(|e| ProxyError::Bind(e.to_string()))?;
        listener.set_nonblocking(true).map_err(|e| io_err(&e))?;
        let addr = listener.local_addr().map_err(|e| io_err(&e))?;
        let shared = Arc::new(Shared {
            stats: Arc::new(Stats::default()),
            stop: AtomicBool::new(false),
            abort: AtomicBool::new(false),
            next_id: AtomicU64::new(0),
            conns: Mutex::new(HashMap::new()),
            cfg: config,
        });
        let worker = Arc::clone(&shared);
        let accept = thread::Builder::new()
            .name("otp-accept".into())
            .spawn(move || accept_loop(&listener, &worker))
            .map_err(|e| io_err(&e))?;
        Ok(Self {
            addr,
            shared,
            accept: Some(accept),
        })
    }

    /// The real address the proxy listens on.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// A snapshot of the current metrics.
    #[must_use]
    pub fn metrics(&self) -> Metrics {
        self.shared.stats.snapshot()
    }

    /// A clonable handle for reading metrics from other threads (for example a server).
    #[must_use]
    pub fn metrics_source(&self) -> MetricsSource {
        MetricsSource::new(Arc::clone(&self.shared.stats))
    }

    fn stop_accepting(&mut self) {
        self.shared.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept.take() {
            let _ = handle.join();
        }
    }

    /// Stops accepting, waits up to `grace` for active connections, then closes the rest.
    #[must_use]
    pub fn shutdown(mut self, grace: Duration) -> ShutdownReport {
        self.stop_accepting();
        let stats = &self.shared.stats;
        let initial = stats.active.load(Ordering::SeqCst);
        wait_idle(stats, grace);
        let remaining = stats.active.load(Ordering::SeqCst);
        if remaining > 0 {
            self.shared.abort.store(true, Ordering::SeqCst);
            self.shared.kill_all();
            wait_idle(stats, ABORT_WAIT);
        }
        ShutdownReport {
            drained: to_usize(initial.saturating_sub(remaining)),
            aborted: to_usize(remaining),
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        if self.accept.is_some() {
            self.stop_accepting();
            self.shared.abort.store(true, Ordering::SeqCst);
            self.shared.kill_all();
        }
    }
}

fn to_usize(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn wait_idle(stats: &Stats, limit: Duration) {
    let deadline = Instant::now() + limit;
    while stats.active.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
        thread::sleep(POLL);
    }
}

fn accept_loop(listener: &TcpListener, shared: &Arc<Shared>) {
    while !shared.stop.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => admit(stream, shared),
            Err(_) => thread::sleep(POLL),
        }
    }
}

fn admit(client: TcpStream, shared: &Arc<Shared>) {
    let stats = &shared.stats;
    let limit = u64::try_from(shared.cfg.max_connections).unwrap_or(u64::MAX);
    if stats.active.load(Ordering::SeqCst) >= limit {
        stats.rejected.fetch_add(1, Ordering::SeqCst);
        return;
    }
    if client.set_nonblocking(false).is_err() {
        return;
    }
    let Ok(handle) = client.try_clone() else {
        return;
    };
    let id = shared.next_id.fetch_add(1, Ordering::SeqCst);
    shared.conns().insert(id, handle);
    stats.total.fetch_add(1, Ordering::SeqCst);
    stats.active.fetch_add(1, Ordering::SeqCst);
    let worker = Arc::clone(shared);
    let spawned = thread::Builder::new()
        .name("otp-conn".into())
        .spawn(move || {
            serve(&worker, client);
            worker.conns().remove(&id);
            worker.stats.active.fetch_sub(1, Ordering::SeqCst);
        });
    if spawned.is_err() {
        shared.conns().remove(&id);
        stats.active.fetch_sub(1, Ordering::SeqCst);
    }
}

fn serve(shared: &Arc<Shared>, client: TcpStream) {
    let started = Instant::now();
    let result = TcpStream::connect_timeout(&shared.cfg.upstream, shared.cfg.connect_timeout);
    shared.stats.observe(started.elapsed().as_secs_f64());
    let Ok(upstream) = result else {
        shared.stats.connect_errors.fetch_add(1, Ordering::SeqCst);
        let _ = client.shutdown(Shutdown::Both);
        return;
    };
    if shared.abort.load(Ordering::SeqCst) {
        return;
    }
    let _ = relay(shared, client, upstream);
}

#[derive(Clone, Copy)]
enum Direction {
    Up,
    Down,
}

struct Conn {
    shared: Arc<Shared>,
    start: Instant,
    last_ms: AtomicU64,
    idle_fired: AtomicBool,
    kill: [TcpStream; 2],
}

impl Conn {
    fn kill(&self) {
        for s in &self.kill {
            let _ = s.shutdown(Shutdown::Both);
        }
    }

    fn touch(&self) {
        self.last_ms
            .store(millis(self.start.elapsed()), Ordering::SeqCst);
    }

    fn idle_expired(&self) -> bool {
        let now = millis(self.start.elapsed());
        let last = self.last_ms.load(Ordering::SeqCst);
        if now.saturating_sub(last) < millis(self.shared.cfg.idle_timeout) {
            return false;
        }
        if !self.idle_fired.swap(true, Ordering::SeqCst) {
            self.shared.stats.idle_closed.fetch_add(1, Ordering::SeqCst);
        }
        true
    }
}

fn relay(shared: &Arc<Shared>, client: TcpStream, upstream: TcpStream) -> io::Result<()> {
    client.set_nodelay(true)?;
    upstream.set_nodelay(true)?;
    let c_read = client.try_clone()?;
    let u_read = upstream.try_clone()?;
    c_read.set_read_timeout(Some(READ_POLL))?;
    u_read.set_read_timeout(Some(READ_POLL))?;
    let conn = Arc::new(Conn {
        shared: Arc::clone(shared),
        start: Instant::now(),
        last_ms: AtomicU64::new(0),
        idle_fired: AtomicBool::new(false),
        kill: [client.try_clone()?, upstream.try_clone()?],
    });
    let down_conn = Arc::clone(&conn);
    let down = thread::Builder::new()
        .name("otp-down".into())
        .spawn(move || pump(&down_conn, u_read, client, Direction::Down))?;
    pump(&conn, c_read, upstream, Direction::Up);
    let _ = down.join();
    Ok(())
}

fn pump(conn: &Conn, mut from: TcpStream, mut to: TcpStream, dir: Direction) {
    let stats = &conn.shared.stats;
    let counter = match dir {
        Direction::Up => &stats.up,
        Direction::Down => &stats.down,
    };
    let mut buf = vec![0u8; BUF];
    loop {
        if conn.shared.abort.load(Ordering::SeqCst) {
            conn.kill();
            return;
        }
        match from.read(&mut buf) {
            Ok(0) => {
                let _ = to.shutdown(Shutdown::Write);
                return;
            }
            Ok(n) => {
                if to.write_all(&buf[..n]).is_err() {
                    conn.kill();
                    return;
                }
                counter.fetch_add(u64::try_from(n).unwrap_or(0), Ordering::SeqCst);
                conn.touch();
            }
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                if conn.idle_expired() {
                    conn.kill();
                    return;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => {
                conn.kill();
                return;
            }
        }
    }
}
