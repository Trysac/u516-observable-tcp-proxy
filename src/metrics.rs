//! Counters, the connect-latency histogram and the Prometheus text rendering.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

const PREFIX: &str = "observable_tcp_proxy_";

/// Upper bounds, in seconds, of the connect-latency buckets.
pub(crate) const BOUNDS: [f64; 8] = [0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0];

/// A snapshot of a histogram with cumulative buckets.
#[derive(Debug, Clone, PartialEq)]
pub struct Histogram {
    /// Upper bound of each bucket, ascending.
    pub bounds: Vec<f64>,
    /// Cumulative count of observations `<=` the matching bound.
    pub cumulative: Vec<u64>,
    /// Total number of observations (the `+Inf` bucket).
    pub count: u64,
    /// Sum of all observed values.
    pub sum: f64,
}

/// A snapshot of every metric of a proxy.
#[derive(Debug, Clone, PartialEq)]
pub struct Metrics {
    /// Connections accepted and admitted since start.
    pub connections_total: u64,
    /// Connections open right now.
    pub connections_active: u64,
    /// Bytes forwarded from clients to the upstream.
    pub bytes_upstream: u64,
    /// Bytes forwarded from the upstream to clients.
    pub bytes_downstream: u64,
    /// Upstream connection attempts that failed or timed out.
    pub connect_errors: u64,
    /// Clients refused because `max_connections` was reached.
    pub rejected_total: u64,
    /// Connections closed because they were idle for `idle_timeout`.
    pub idle_closed_total: u64,
    /// Latency of upstream connection attempts, in seconds.
    pub connect_seconds: Histogram,
}

fn scalar(out: &mut String, name: &str, help: &str, kind: &str, value: u64) {
    let _ = writeln!(
        out,
        "# HELP {PREFIX}{name} {help}\n# TYPE {PREFIX}{name} {kind}\n{PREFIX}{name} {value}"
    );
}

impl Metrics {
    /// Renders the Prometheus text exposition format (version 0.0.4).
    #[must_use]
    pub fn to_prometheus(&self) -> String {
        let mut out = String::new();
        scalar(
            &mut out,
            "connections_total",
            "Connections admitted.",
            "counter",
            self.connections_total,
        );
        scalar(
            &mut out,
            "connections_active",
            "Connections open now.",
            "gauge",
            self.connections_active,
        );
        scalar(
            &mut out,
            "bytes_upstream_total",
            "Bytes sent to the upstream.",
            "counter",
            self.bytes_upstream,
        );
        scalar(
            &mut out,
            "bytes_downstream_total",
            "Bytes sent to clients.",
            "counter",
            self.bytes_downstream,
        );
        scalar(
            &mut out,
            "connect_errors_total",
            "Failed upstream connects.",
            "counter",
            self.connect_errors,
        );
        scalar(
            &mut out,
            "rejected_total",
            "Clients refused at the connection limit.",
            "counter",
            self.rejected_total,
        );
        scalar(
            &mut out,
            "idle_closed_total",
            "Connections closed for being idle.",
            "counter",
            self.idle_closed_total,
        );
        let h = &self.connect_seconds;
        let name = format!("{PREFIX}connect_seconds");
        let _ = writeln!(
            out,
            "# HELP {name} Upstream connect latency in seconds.\n# TYPE {name} histogram"
        );
        for (bound, cum) in h.bounds.iter().zip(&h.cumulative) {
            let _ = writeln!(out, "{name}_bucket{{le=\"{bound}\"}} {cum}");
        }
        let _ = writeln!(out, "{name}_bucket{{le=\"+Inf\"}} {}", h.count);
        let _ = writeln!(out, "{name}_sum {}", h.sum);
        let _ = writeln!(out, "{name}_count {}", h.count);
        out
    }
}

#[derive(Debug, Default)]
struct HistState {
    buckets: [u64; 9],
    count: u64,
    sum: f64,
}

/// Live counters shared by the proxy threads.
#[derive(Debug, Default)]
pub(crate) struct Stats {
    pub(crate) total: AtomicU64,
    pub(crate) active: AtomicU64,
    pub(crate) up: AtomicU64,
    pub(crate) down: AtomicU64,
    pub(crate) connect_errors: AtomicU64,
    pub(crate) rejected: AtomicU64,
    pub(crate) idle_closed: AtomicU64,
    hist: Mutex<HistState>,
}

impl Stats {
    pub(crate) fn observe(&self, secs: f64) {
        let idx = BOUNDS
            .iter()
            .position(|b| secs <= *b)
            .unwrap_or(BOUNDS.len());
        let mut h = self.hist.lock().unwrap_or_else(PoisonError::into_inner);
        h.buckets[idx] += 1;
        h.count += 1;
        h.sum += secs;
    }

    pub(crate) fn snapshot(&self) -> Metrics {
        let (cumulative, count, sum) = {
            let h = self.hist.lock().unwrap_or_else(PoisonError::into_inner);
            let mut running = 0;
            let cumulative: Vec<u64> = h.buckets[..BOUNDS.len()]
                .iter()
                .map(|b| {
                    running += *b;
                    running
                })
                .collect();
            (cumulative, h.count, h.sum)
        };
        Metrics {
            connections_total: self.total.load(Ordering::SeqCst),
            connections_active: self.active.load(Ordering::SeqCst),
            bytes_upstream: self.up.load(Ordering::SeqCst),
            bytes_downstream: self.down.load(Ordering::SeqCst),
            connect_errors: self.connect_errors.load(Ordering::SeqCst),
            rejected_total: self.rejected.load(Ordering::SeqCst),
            idle_closed_total: self.idle_closed.load(Ordering::SeqCst),
            connect_seconds: Histogram {
                bounds: BOUNDS.to_vec(),
                cumulative,
                count,
                sum,
            },
        }
    }
}

/// A cheap, clonable handle that reads the metrics of a running proxy.
#[derive(Debug, Clone)]
pub struct MetricsSource {
    stats: Arc<Stats>,
}

impl MetricsSource {
    pub(crate) fn new(stats: Arc<Stats>) -> Self {
        Self { stats }
    }

    /// Takes a snapshot of the current metrics.
    #[must_use]
    pub fn snapshot(&self) -> Metrics {
        self.stats.snapshot()
    }
}
