// The README is the crate documentation, so its usage example runs as a doc test.
#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod cli;
mod error;
mod http;
mod metrics;
mod proxy;

pub use error::ProxyError;
pub use http::MetricsServer;
pub use metrics::{Histogram, Metrics, MetricsSource};
pub use proxy::{Proxy, ProxyConfig, ShutdownReport};
