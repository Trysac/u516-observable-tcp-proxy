# Blocking std::net with two threads per connection

Status: accepted (generated, pending human review)

## Context

The proxy must forward bytes unchanged in both directions, pass half closes on, enforce connection and idle limits and report metrics, with no third-party runtime dependency.

## Decision

Use blocking std::net sockets. One accept thread polls a non-blocking listener; each connection uses a worker thread plus one more thread, one per direction. Pumps read with a short timeout so idle and abort checks run without extra machinery, and the number of connections is capped by max_connections. The metrics endpoint is a small hand-written HTTP/1.1 responder.

## Consequences

The design is simple, dependency-free and easy to test, but it scales to thousands of connections, not hundreds of thousands, and uses a thread stack per direction. Idle and abort detection have a granularity of about 25 ms. An async runtime could replace it later without changing the public API.
