//! Integration tests of the public API over real loopback sockets.

use std::io::{Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use observable_tcp_proxy::{
    Histogram, Metrics, MetricsServer, Proxy, ProxyConfig, ProxyError, ShutdownReport,
};

fn addr0() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

fn config(upstream: SocketAddr) -> ProxyConfig {
    ProxyConfig {
        listen: addr0(),
        upstream,
        ..ProxyConfig::default()
    }
}

fn wait_for(what: &str, cond: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !cond() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(5));
    }
}

fn echo_server() -> SocketAddr {
    let listener = TcpListener::bind(addr0()).unwrap();
    let addr = listener.local_addr().unwrap();
    thread::spawn(move || {
        for s in listener.incoming().flatten() {
            thread::spawn(move || {
                let mut r = s.try_clone().unwrap();
                let mut w = s;
                let _ = std::io::copy(&mut r, &mut w);
                let _ = w.shutdown(Shutdown::Write);
            });
        }
    });
    addr
}

fn pattern(seed: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * seed) % 251).unwrap())
        .collect()
}

fn connect(addr: SocketAddr) -> TcpStream {
    let s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    s
}

fn round_trip(s: &mut TcpStream, msg: &[u8]) {
    s.write_all(msg).unwrap();
    let mut got = vec![0u8; msg.len()];
    s.read_exact(&mut got).unwrap();
    assert_eq!(got, msg);
}

fn is_closed(s: &mut TcpStream) -> bool {
    let mut b = [0u8; 1];
    matches!(s.read(&mut b), Ok(0) | Err(_))
}

#[test]
fn bind_reports_the_real_port() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    assert_ne!(proxy.local_addr().port(), 0);
    let mut c = connect(proxy.local_addr());
    round_trip(&mut c, b"ping");
}

#[test]
fn forwards_bytes_and_counts_them() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    let mut c = connect(proxy.local_addr());
    round_trip(&mut c, b"ping");
    wait_for("downstream bytes", || proxy.metrics().bytes_downstream == 4);
    drop(c);
    wait_for("close", || proxy.metrics().connections_active == 0);
    let m = proxy.metrics();
    assert_eq!(m.connections_total, 1);
    assert_eq!(m.bytes_upstream, 4);
    assert_eq!(m.bytes_downstream, 4);
    assert_eq!(m.connect_errors, 0);
    assert_eq!(m.connect_seconds.count, 1);
    let text = m.to_prometheus();
    assert!(text.contains("# HELP observable_tcp_proxy_connections_total"));
    assert!(text.contains("# TYPE observable_tcp_proxy_connect_seconds histogram"));
    assert!(text.contains("observable_tcp_proxy_connect_seconds_bucket{le=\"+Inf\"} 1\n"));
}

#[test]
fn prometheus_text_has_cumulative_buckets() {
    let m = Metrics {
        connections_total: 3,
        connections_active: 1,
        bytes_upstream: 7,
        bytes_downstream: 9,
        connect_errors: 0,
        rejected_total: 2,
        idle_closed_total: 1,
        connect_seconds: Histogram {
            bounds: vec![0.1, 1.0],
            cumulative: vec![1, 2],
            count: 3,
            sum: 2.5,
        },
    };
    let text = m.to_prometheus();
    for want in [
        "observable_tcp_proxy_connect_seconds_bucket{le=\"0.1\"} 1\n",
        "observable_tcp_proxy_connect_seconds_bucket{le=\"1\"} 2\n",
        "observable_tcp_proxy_connect_seconds_bucket{le=\"+Inf\"} 3\n",
        "observable_tcp_proxy_connect_seconds_sum 2.5\n",
        "observable_tcp_proxy_connect_seconds_count 3\n",
        "observable_tcp_proxy_bytes_upstream_total 7\n",
        "# TYPE observable_tcp_proxy_connections_active gauge\n",
        "observable_tcp_proxy_rejected_total 2\n",
    ] {
        assert!(text.contains(want), "missing {want:?} in {text}");
    }
}

#[test]
fn half_close_is_passed_on() {
    let listener = TcpListener::bind(addr0()).unwrap();
    let upstream = listener.local_addr().unwrap();
    thread::spawn(move || {
        let (mut s, _) = listener.accept().unwrap();
        let mut got = Vec::new();
        s.read_to_end(&mut got).unwrap();
        let mut answer = b"answer:".to_vec();
        answer.extend(got);
        s.write_all(&answer).unwrap();
    });
    let proxy = Proxy::bind(config(upstream)).unwrap();
    let mut c = connect(proxy.local_addr());
    c.write_all(b"hello").unwrap();
    c.shutdown(Shutdown::Write).unwrap();
    let mut out = Vec::new();
    c.read_to_end(&mut out).unwrap();
    assert_eq!(out, b"answer:hello");
}

#[test]
fn eight_mib_each_way_at_the_same_time() {
    const N: usize = 8 * 1024 * 1024;
    let listener = TcpListener::bind(addr0()).unwrap();
    let upstream = listener.local_addr().unwrap();
    let server = thread::spawn(move || {
        let (s, _) = listener.accept().unwrap();
        let mut w = s.try_clone().unwrap();
        let sender = thread::spawn(move || {
            w.write_all(&pattern(5, N)).unwrap();
            w.shutdown(Shutdown::Write).unwrap();
        });
        let mut r = s;
        let mut got = Vec::new();
        r.read_to_end(&mut got).unwrap();
        sender.join().unwrap();
        got
    });
    let proxy = Proxy::bind(config(upstream)).unwrap();
    let mut c = connect(proxy.local_addr());
    let mut w = c.try_clone().unwrap();
    let sender = thread::spawn(move || {
        w.write_all(&pattern(3, N)).unwrap();
        w.shutdown(Shutdown::Write).unwrap();
    });
    let mut got = Vec::new();
    c.read_to_end(&mut got).unwrap();
    sender.join().unwrap();
    assert!(got == pattern(5, N));
    assert!(server.join().unwrap() == pattern(3, N));
    let n = u64::try_from(N).unwrap();
    wait_for("byte counters", || {
        let m = proxy.metrics();
        m.bytes_upstream == n && m.bytes_downstream == n
    });
}

#[test]
fn max_connections_rejects_extra_clients() {
    let proxy = Proxy::bind(ProxyConfig {
        max_connections: 1,
        ..config(echo_server())
    })
    .unwrap();
    let mut first = connect(proxy.local_addr());
    round_trip(&mut first, b"one");
    let mut second = connect(proxy.local_addr());
    assert!(is_closed(&mut second));
    wait_for("rejection", || proxy.metrics().rejected_total == 1);
    assert_eq!(proxy.metrics().connections_total, 1);
    round_trip(&mut first, b"again");
}

#[test]
fn unreachable_upstream_counts_a_connect_error() {
    let dead = TcpListener::bind(addr0()).unwrap().local_addr().unwrap();
    let proxy = Proxy::bind(config(dead)).unwrap();
    let mut c = connect(proxy.local_addr());
    assert!(is_closed(&mut c));
    wait_for("connect error", || proxy.metrics().connect_errors == 1);
    assert_eq!(proxy.metrics().connect_seconds.count, 1);
}

#[test]
fn unanswered_upstream_times_out_as_connect_error() {
    let silent: SocketAddr = "10.255.255.1:9".parse().unwrap();
    let cfg = ProxyConfig {
        connect_timeout: Duration::from_millis(300),
        ..config(silent)
    };
    let proxy = Proxy::bind(cfg).unwrap();
    let start = Instant::now();
    let mut c = connect(proxy.local_addr());
    assert!(is_closed(&mut c));
    assert!(start.elapsed() < Duration::from_secs(5));
    wait_for("connect error", || proxy.metrics().connect_errors == 1);
}

#[test]
fn idle_connections_are_closed() {
    let cfg = ProxyConfig {
        idle_timeout: Duration::from_millis(150),
        ..config(echo_server())
    };
    let proxy = Proxy::bind(cfg).unwrap();
    let mut c = connect(proxy.local_addr());
    assert!(is_closed(&mut c));
    wait_for("idle close", || proxy.metrics().idle_closed_total == 1);
    wait_for("release", || proxy.metrics().connections_active == 0);
}

#[test]
fn shutdown_aborts_connections_that_outlive_the_grace() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    let addr = proxy.local_addr();
    let mut c = connect(addr);
    round_trip(&mut c, b"hi");
    wait_for("active", || proxy.metrics().connections_active == 1);
    let report = proxy.shutdown(Duration::from_millis(100));
    assert_eq!(
        report,
        ShutdownReport {
            drained: 0,
            aborted: 1
        }
    );
    assert!(is_closed(&mut c));
    assert!(TcpStream::connect(addr).is_err());
}

#[test]
fn shutdown_drains_connections_that_finish_in_time() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    let mut c = connect(proxy.local_addr());
    round_trip(&mut c, b"hi");
    wait_for("active", || proxy.metrics().connections_active == 1);
    let closer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(100));
        drop(c);
    });
    let report = proxy.shutdown(Duration::from_secs(10));
    closer.join().unwrap();
    assert_eq!(
        report,
        ShutdownReport {
            drained: 1,
            aborted: 0
        }
    );
}

#[test]
fn shutdown_of_an_idle_proxy_reports_nothing() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    let report = proxy.shutdown(Duration::from_secs(1));
    assert_eq!(
        report,
        ShutdownReport {
            drained: 0,
            aborted: 0
        }
    );
}

#[test]
fn dropping_a_proxy_closes_its_connections() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    let mut c = connect(proxy.local_addr());
    round_trip(&mut c, b"hi");
    drop(proxy);
    assert!(is_closed(&mut c));
}

#[test]
fn invalid_configuration_is_rejected() {
    let base = config(addr0());
    let bad = [
        ProxyConfig {
            max_connections: 0,
            ..base.clone()
        },
        ProxyConfig {
            connect_timeout: Duration::ZERO,
            ..base.clone()
        },
        ProxyConfig {
            idle_timeout: Duration::ZERO,
            ..base
        },
    ];
    for cfg in bad {
        assert_eq!(Proxy::bind(cfg).err().unwrap().code(), "invalid_config");
    }
}

#[test]
fn binding_an_occupied_port_fails() {
    let taken = TcpListener::bind(addr0()).unwrap();
    let cfg = ProxyConfig {
        listen: taken.local_addr().unwrap(),
        ..config(addr0())
    };
    let err = Proxy::bind(cfg).err().unwrap();
    assert_eq!(err.code(), "bind_failed");
    assert!(
        MetricsServer::bind(taken.local_addr().unwrap(), {
            Proxy::bind(config(addr0())).unwrap().metrics_source()
        })
        .is_err()
    );
}

#[test]
fn error_messages_are_capped_and_coded() {
    let long = ProxyError::Bind("x".repeat(500));
    assert!(long.to_string().chars().count() <= 200);
    assert!(long.to_string().starts_with("bind_failed: "));
    assert_eq!(ProxyError::Io("e".into()).code(), "io_error");
    let boxed: Box<dyn std::error::Error> = Box::new(ProxyError::InvalidConfig("v".into()));
    assert_eq!(boxed.to_string(), "invalid_config: v");
}

fn http(addr: SocketAddr, request: &str) -> String {
    let mut s = connect(addr);
    s.write_all(request.as_bytes()).unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}

#[test]
fn metrics_server_answers_get_metrics() {
    let proxy = Proxy::bind(config(echo_server())).unwrap();
    let server = MetricsServer::bind(addr0(), proxy.metrics_source()).unwrap();
    let a = server.local_addr();
    drop(TcpStream::connect(a).unwrap());
    let ok = http(a, "GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
    assert!(ok.starts_with("HTTP/1.1 200 OK"));
    assert!(ok.contains("Content-Type: text/plain; version=0.0.4"));
    assert!(ok.contains("# TYPE observable_tcp_proxy_connections_total counter"));
    assert!(http(a, "GET /metrics?x=1 HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 200"));
    assert!(http(a, "GET /nope HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 404"));
    let post = http(a, "POST /metrics HTTP/1.1\r\n\r\n");
    assert!(post.starts_with("HTTP/1.1 405") && post.contains("Allow: GET"));
    assert!(http(a, "BAD\r\n\r\n").starts_with("HTTP/1.1 400"));
    assert!(http(a, "GET /metrics HTTP/2\r\n\r\n").starts_with("HTTP/1.1 400"));
    server.stop();
}
