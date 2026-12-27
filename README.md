# observable-tcp-proxy

Forwards TCP connections and reports connection counts, bytes per direction and connect latency as Prometheus text. Crate: `trysac-observable-tcp-proxy`, library name `observable_tcp_proxy`.

It uses only `std::net` and two threads per connection, up to `max_connections`. Out of scope: TLS termination, load balancing, UDP and changing the data in transit.

## Install

The package is not published; install from the repository:

```sh
cargo install --git https://github.com/Trysac/u516-observable-tcp-proxy trysac-observable-tcp-proxy
```

## Usage

```rust
use observable_tcp_proxy::{Proxy, ProxyConfig};
use std::net::TcpListener;
use std::time::Duration;

let upstream = TcpListener::bind("127.0.0.1:0").unwrap();
let config = ProxyConfig { listen: "127.0.0.1:0".parse().unwrap(), upstream: upstream.local_addr().unwrap(), ..ProxyConfig::default() };
let proxy = Proxy::bind(config).unwrap();
println!("listening on {}", proxy.local_addr());
assert_eq!(proxy.metrics().connections_total, 0);
assert!(proxy.metrics().to_prometheus().contains("# TYPE"));
assert_eq!(proxy.shutdown(Duration::from_secs(1)).aborted, 0);
```

## Command line

```sh
observable-tcp-proxy --listen 127.0.0.1:0 --upstream 127.0.0.1:5432 --metrics 127.0.0.1:0
```

The first two output lines are the real listen and metrics addresses; `GET /metrics` returns the Prometheus text. With `--exit-on-stdin-eof` the program shuts down gracefully when stdin closes; otherwise it runs until killed.

## Metrics

`connections_total`, `connections_active`, `bytes_upstream`, `bytes_downstream`, `connect_errors`, `rejected_total`, `idle_closed_total` and the histogram `connect_seconds` (cumulative buckets, last bucket `+Inf` equal to the count).

## Limits

One accept thread, two threads per connection, at most `max_connections` (default 1024). The metrics responder is minimal HTTP/1.1: `GET /metrics` only, requests up to 8 KiB, 64 in flight.

## How to verify

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
cargo run --locked --manifest-path scripts/check/Cargo.toml
```

The usage example above runs as a doc test with `cargo test`. No conformance suite is used.

## License

MIT.
