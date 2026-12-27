# Architecture

`observable-tcp-proxy` is a std-only TCP forwarder.

- `proxy.rs`: `Proxy::bind` starts one accept thread (non-blocking listener polled every 5 ms so shutdown needs no wake-up connection). Each admitted connection gets a worker thread that connects to the upstream with `connect_timeout`, then runs two pumps: client to upstream on the worker, upstream to client on a second thread.
- Half close: a pump that reads end-of-file calls `shutdown(Write)` on its destination, so the other direction keeps flowing.
- Idle detection: pumps read with a 25 ms timeout; a shared last-activity stamp is compared with `idle_timeout` on each timeout, and the first pump to notice closes both sockets and counts `idle_closed_total` once.
- Limits: `max_connections` (checked only on the accept thread, so no race), a registry of client sockets bounded by that limit, 32 KiB copy buffers.
- Shutdown: stop accepting, wait for active connections up to the grace, then close the rest; the report counts drained and aborted connections.
- `metrics.rs`: atomic counters plus a mutex-guarded histogram; snapshots render the Prometheus text format.
- `http.rs`: a minimal HTTP/1.1 responder for `GET /metrics` (8 KiB request cap, 64 requests in flight, 2 s I/O timeouts).
- `cli.rs`: `run(args, stdin, stdout, stderr) -> i32`, used by the thin `src/bin/observable-tcp-proxy.rs`.
- Errors: one `ProxyError` with stable `code()` values `invalid_config`, `bind_failed`, `io_error`; messages are capped at 200 characters.
