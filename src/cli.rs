//! The command-line front end, kept free of process globals so it can be tested.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::str::FromStr;
use std::thread;
use std::time::Duration;

use crate::http::MetricsServer;
use crate::proxy::{Proxy, ProxyConfig};

const MAX_ARG_LEN: usize = 255;
const USAGE: &str = "usage: observable-tcp-proxy --upstream <addr> [options]

  --upstream <addr>           address to forward to (required)
  --listen <addr>             address to listen on (default 127.0.0.1:0)
  --metrics <addr>            serve GET /metrics here (optional)
  --max-connections <n>       simultaneous connections (default 1024)
  --connect-timeout-secs <n>  upstream connect timeout (default 5)
  --idle-timeout-secs <n>     idle connection timeout (default 300)
  --grace-secs <n>            shutdown grace period (default 5)
  --exit-on-stdin-eof         shut down gracefully when stdin closes
  --help                      show this text

The real listen address is printed on the first line, the metrics address on the second.
";

struct Options {
    listen: SocketAddr,
    upstream: Option<SocketAddr>,
    metrics: Option<SocketAddr>,
    max_connections: usize,
    connect_timeout: Duration,
    idle_timeout: Duration,
    grace: Duration,
    exit_on_eof: bool,
}

enum Parsed {
    Help,
    Run(Options),
}

fn short(s: &str) -> String {
    s.chars().take(50).collect()
}

type Args<'a> = std::slice::Iter<'a, String>;

fn value<'a>(it: &mut Args<'a>, name: &str) -> Result<&'a str, String> {
    let v = it.next().ok_or_else(|| format!("{name} needs a value"))?;
    if v.len() > MAX_ARG_LEN {
        return Err(format!("{name}: value is too long"));
    }
    Ok(v.as_str())
}

fn addr(it: &mut Args<'_>, name: &str) -> Result<SocketAddr, String> {
    let v = value(it, name)?;
    v.parse()
        .map_err(|_| format!("{name}: invalid address `{}`", short(v)))
}

fn number<T: FromStr>(it: &mut Args<'_>, name: &str) -> Result<T, String> {
    let v = value(it, name)?;
    v.parse()
        .map_err(|_| format!("{name}: invalid number `{}`", short(v)))
}

fn secs(it: &mut Args<'_>, name: &str) -> Result<Duration, String> {
    Ok(Duration::from_secs(number(it, name)?))
}

fn resolve(it: &mut Args<'_>, name: &str) -> Result<SocketAddr, String> {
    let v = value(it, name)?;
    v.to_socket_addrs()
        .ok()
        .and_then(|mut a| a.next())
        .ok_or_else(|| format!("{name}: cannot resolve `{}`", short(v)))
}

fn parse_args(args: &[String]) -> Result<Parsed, String> {
    let defaults = ProxyConfig::default();
    let mut o = Options {
        listen: defaults.listen,
        upstream: None,
        metrics: None,
        max_connections: defaults.max_connections,
        connect_timeout: defaults.connect_timeout,
        idle_timeout: defaults.idle_timeout,
        grace: Duration::from_secs(5),
        exit_on_eof: false,
    };
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--help" | "-h" => return Ok(Parsed::Help),
            "--exit-on-stdin-eof" => o.exit_on_eof = true,
            "--listen" => o.listen = addr(&mut it, "--listen")?,
            "--upstream" => o.upstream = Some(resolve(&mut it, "--upstream")?),
            "--metrics" => o.metrics = Some(addr(&mut it, "--metrics")?),
            "--max-connections" => o.max_connections = number(&mut it, "--max-connections")?,
            "--connect-timeout-secs" => {
                o.connect_timeout = secs(&mut it, "--connect-timeout-secs")?;
            }
            "--idle-timeout-secs" => o.idle_timeout = secs(&mut it, "--idle-timeout-secs")?,
            "--grace-secs" => o.grace = secs(&mut it, "--grace-secs")?,
            other => return Err(format!("unknown argument `{}`", short(other))),
        }
    }
    if o.upstream.is_none() {
        return Err("--upstream is required".into());
    }
    Ok(Parsed::Run(o))
}

fn announce(out: &mut dyn Write, addr: SocketAddr) -> io::Result<()> {
    writeln!(out, "{addr}")?;
    out.flush()
}

/// Runs the command line and returns the process exit code.
///
/// `args` excludes the program name. Exit code 0 is success, 2 a usage error and 1 a runtime
/// failure. The real listen address is printed on the first line of `stdout` and, when
/// `--metrics` is given, the real metrics address on the second. Without
/// `--exit-on-stdin-eof` the function serves until the process is killed.
pub fn run(
    args: &[String],
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    match parse_args(args) {
        Ok(Parsed::Help) => {
            let _ = stdout.write_all(USAGE.as_bytes());
            0
        }
        Ok(Parsed::Run(opts)) => serve(&opts, stdin, stdout, stderr),
        Err(msg) => {
            let _ = writeln!(stderr, "error: {msg}\nrun with --help for usage");
            2
        }
    }
}

fn serve(
    opts: &Options,
    stdin: &mut dyn Read,
    stdout: &mut dyn Write,
    stderr: &mut dyn Write,
) -> i32 {
    let Some(upstream) = opts.upstream else {
        return 2;
    };
    let config = ProxyConfig {
        listen: opts.listen,
        upstream,
        max_connections: opts.max_connections,
        connect_timeout: opts.connect_timeout,
        idle_timeout: opts.idle_timeout,
    };
    let proxy = match Proxy::bind(config) {
        Ok(p) => p,
        Err(e) => {
            let _ = writeln!(stderr, "error: {e}");
            return 1;
        }
    };
    let mut server = None;
    if let Some(maddr) = opts.metrics {
        match MetricsServer::bind(maddr, proxy.metrics_source()) {
            Ok(s) => server = Some(s),
            Err(e) => {
                let _ = writeln!(stderr, "error: {e}");
                return 1;
            }
        }
    }
    let mut shown = announce(stdout, proxy.local_addr());
    if let (Ok(()), Some(s)) = (&shown, &server) {
        shown = announce(stdout, s.local_addr());
    }
    if shown.is_err() {
        return 1;
    }
    if !opts.exit_on_eof {
        loop {
            thread::park();
        }
    }
    let _ = io::copy(stdin, &mut io::sink());
    if let Some(s) = server {
        s.stop();
    }
    let report = proxy.shutdown(opts.grace);
    let _ = writeln!(
        stdout,
        "drained {} aborted {}",
        report.drained, report.aborted
    );
    0
}
