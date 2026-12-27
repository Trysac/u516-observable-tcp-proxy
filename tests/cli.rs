//! Tests of the command line, in process and as a separate process.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use observable_tcp_proxy::cli;

fn run_cli(a: &[&str]) -> (i32, String, String) {
    let args: Vec<String> = a.iter().map(|s| (*s).to_string()).collect();
    let mut out = Vec::new();
    let mut err = Vec::new();
    let code = cli::run(&args, &mut std::io::empty(), &mut out, &mut err);
    (
        code,
        String::from_utf8(out).unwrap(),
        String::from_utf8(err).unwrap(),
    )
}

fn listener() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let a = l.local_addr().unwrap().to_string();
    (l, a)
}

fn echo_server() -> String {
    let (l, a) = listener();
    thread::spawn(move || {
        for s in l.incoming().flatten() {
            thread::spawn(move || {
                let mut r = s.try_clone().unwrap();
                let mut w = s;
                let _ = std::io::copy(&mut r, &mut w);
                let _ = w.shutdown(Shutdown::Write);
            });
        }
    });
    a
}

/// Spec: `observable-tcp-proxy --listen 127.0.0.1:0 --upstream <addr> --metrics 127.0.0.1:0`
/// prints both addresses; the report is `ShutdownReport { drained, aborted }`.
#[test]
fn documented_command_line_prints_two_addresses() {
    let up = echo_server();
    let (code, out, _) = run_cli(&[
        "--listen",
        "127.0.0.1:0",
        "--upstream",
        &up,
        "--metrics",
        "127.0.0.1:0",
        "--exit-on-stdin-eof",
    ]);
    assert_eq!(code, 0);
    assert!(out.lines().nth(1).unwrap().parse::<SocketAddr>().is_ok());
    assert!(out.contains("drained 0 aborted 0"));
}

#[test]
fn help_prints_usage() {
    let (code, out, _) = run_cli(&["--help"]);
    assert_eq!(code, 0);
    assert!(out.contains("--listen"));
}

#[test]
fn usage_errors_exit_with_2() {
    let long = "a".repeat(300);
    let cases: Vec<Vec<&str>> = vec![
        vec![],
        vec!["--bogus"],
        vec!["--listen"],
        vec!["--listen", "nonsense", "--upstream", "127.0.0.1:1"],
        vec!["--upstream", "127.0.0.1:1", "--max-connections", "abc"],
        vec!["--upstream", "not an address"],
        vec!["--upstream", &long],
    ];
    for case in cases {
        let (code, _, err) = run_cli(&case);
        assert_eq!(code, 2, "case {case:?}");
        assert!(err.starts_with("error: "), "case {case:?}");
    }
    let (_, _, err) = run_cli(&[]);
    assert!(err.contains("--upstream"));
}

#[test]
fn prints_both_addresses_then_shuts_down() {
    let up = echo_server();
    let (code, out, _) = run_cli(&[
        "--listen",
        "127.0.0.1:0",
        "--upstream",
        &up,
        "--metrics",
        "127.0.0.1:0",
        "--exit-on-stdin-eof",
        "--max-connections",
        "5",
        "--connect-timeout-secs",
        "1",
        "--idle-timeout-secs",
        "2",
        "--grace-secs",
        "1",
    ]);
    assert_eq!(code, 0);
    let lines: Vec<&str> = out.lines().collect();
    assert!(lines[0].parse::<SocketAddr>().unwrap().port() != 0);
    assert!(lines[1].parse::<SocketAddr>().unwrap().port() != 0);
    assert_eq!(lines[2], "drained 0 aborted 0");
}

#[test]
fn metrics_address_is_optional() {
    let up = echo_server();
    let (code, out, _) = run_cli(&["--upstream", &up, "--exit-on-stdin-eof"]);
    assert_eq!(code, 0);
    assert_eq!(out.lines().count(), 2);
}

#[test]
fn bind_failures_exit_with_1() {
    let up = echo_server();
    let (_held, taken) = listener();
    let (code, _, err) = run_cli(&["--listen", &taken, "--upstream", &up, "--exit-on-stdin-eof"]);
    assert_eq!(code, 1);
    assert!(err.contains("bind_failed"));
    let (code, _, err) = run_cli(&[
        "--upstream",
        &up,
        "--metrics",
        &taken,
        "--exit-on-stdin-eof",
    ]);
    assert_eq!(code, 1);
    assert!(err.contains("bind_failed"));
}

#[test]
fn built_executable_serves_traffic_and_metrics() {
    let up = echo_server();
    let mut child = Command::new(env!("CARGO_BIN_EXE_observable-tcp-proxy"))
        .args([
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            &up,
            "--metrics",
            "127.0.0.1:0",
            "--exit-on-stdin-eof",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let mut out = BufReader::new(child.stdout.take().unwrap());
    let mut first = String::new();
    let mut second = String::new();
    out.read_line(&mut first).unwrap();
    out.read_line(&mut second).unwrap();
    let proxy_addr: SocketAddr = first.trim().parse().unwrap();
    let metrics_addr: SocketAddr = second.trim().parse().unwrap();

    let mut client = TcpStream::connect(proxy_addr).unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    client.write_all(b"ping").unwrap();
    let mut got = [0u8; 4];
    client.read_exact(&mut got).unwrap();
    assert_eq!(&got, b"ping");

    let mut m = TcpStream::connect(metrics_addr).unwrap();
    m.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    m.write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let mut body = String::new();
    m.read_to_string(&mut body).unwrap();
    assert!(body.starts_with("HTTP/1.1 200 OK"));
    assert!(body.contains("observable_tcp_proxy_connections_total 1"));

    drop(client);
    drop(child.stdin.take());
    let status = child.wait().unwrap();
    assert!(status.success());
    let mut rest = String::new();
    out.read_to_string(&mut rest).unwrap();
    assert!(rest.contains("drained"));
}

#[test]
fn readme_install_command_names_the_package() {
    // The repository holds two binary packages; `cargo install --git` needs the package name.
    let readme = include_str!("../README.md");
    let line = readme
        .lines()
        .find(|l| l.starts_with("cargo install --git "))
        .expect("README documents cargo install --git");
    assert!(line.ends_with(" trysac-observable-tcp-proxy"), "{line}");
}
