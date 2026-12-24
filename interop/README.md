# `zincio-http` interop testing setup

This test setup tests various HTTP clients against a `zincio-http` server to catch interop issues, primarly for HTTP/2 and HTTP/3 implementations.

## Why this exists

Several bugs in `zincio-http`'s changelog were found by running a real-world HTTP client against the server, such as:

| Version | Bug | Found by |
| --- | --- | --- |
| 0.4.2 | max-frame-size `SETTINGS` asymmetry -> frame-size mismatch | libnghttp2 |
| 0.4.2 | `curl: (18) stream 0 reset` on HTTP/3 | curl |
| 0.4.8 | flow-control reset on large response bodies | hyper |
| 0.4.11 | 100 Continue response-related deadlocks | OkHttp |
| 0.4.12 | HTTP response body unnecessarily send for `HEAD` requests | curl |
| 0.4.18 | connection closed due to rejection of overlong but valid varint encodings | lsquic |

## Design notes

**The matrix is authoritative.** Each scenario declares the expected status, body
length, and body digest. A client driver only reports what it
observed, so the test matrix decides whether that is correct. Otherwise every new
client would re-encode the same expectations and drift.

**Bodies are a repeating `ABCD` pattern.** A repeating 4-byte sequence rather
than a single byte means a SHA-256 over the body detects truncation,
duplication, and reordering, while remaining cheap to generate for a 64 MiB
response.

**The two header scenarios share one limit.** `many_headers` must be accepted
and `big_header_rejected` must be refused by the same
`max_header_list_size`. A unit test asserts both directions, so moving the
limit fails a test instead of quietly changing what either scenario means.

**HTTP/2 is served as h2c, not TLS.** QUIC mandates TLS so HTTP/3 needs a
certificate, but serving HTTP/2 in cleartext keeps container drivers down to a
couple of flags with no need to configure TLS certificates.

**Capability negotiation, not hard-coded skips.** Scenarios declare the
[`Capability`](src/scenario.rs) they need, while drivers declare what they implement.

## Coverage

Registered clients, and what each can actually observe:

| Client | Protocols | Scenarios |
| --- | --- | --- |
| `curl` (nghttp2) | HTTP/1.1, HTTP/2 | 18 scenario runs |
| `curl` (ngtcp2, from source) | HTTP/3 | 9 scenario runs |
| `aioquic` (Python QPACK) | HTTP/3 | 41 scenario runs, incl. 32-way concurrency |
| `Go` (x/net HPACK) | HTTP/1.1, HTTP/2 | 78 scenario runs, incl. 32-way concurrency |
| `OkHttp` (JVM HPACK) | HTTP/1.1, HTTP/2 | 80 scenario runs, incl. 32-way concurrency |
| `Python hyper-h2` | HTTP/2 | 44 scenario runs, incl. H2 103 observation |
| `quic-go` | HTTP/3 | 44 scenario runs, full H3 matrix |
| `quiche` (Cloudflare QUIC) | HTTP/3 | 44 scenario runs, full H3 matrix |
| `lsquic` (LiteSpeed QUIC) | HTTP/3 | 44 scenario runs, full H3 matrix |
| `neqo` (Firefox QUIC) | HTTP/3 | 43 scenario runs, full H3 matrix except trailers |
| `Node` (stdlib http2) | HTTP/2 | 41 scenario runs, incl. 32-way concurrency |

Not covered here:

- **Concurrent streams over HTTP/1.1.** Pipelining aside, HTTP/1.1 has no
  multiplexing, so the concurrency scenario only runs over HTTP/2 and HTTP/3.
- **103 Early Hints and 100 Continue as observed by a containerised client.**
  Over HTTP/3 they are covered by quic-go, quiche, lsquic, and neqo (aioquic tears
  down the connection on any 1xx-then-final exchange, so its HEADERS state
  machine has no informational state, and curl cannot surface 1xx at all).
  Over HTTP/2 and HTTP/1.1 the only 103 observer is Go, so those two scenarios
  additionally run in `tests/h2_smoke.rs` and the in-repo fixture tests.
- **Trailers as observed by a containerised client.** Over HTTP/3 they are
  covered by aioquic, quic-go, quiche, and lsquic (curl-http3 cannot surface them, and
  neqo's client ignores response trailers by design). Over HTTP/1.1 and
  HTTP/2 no client both sends request trailers and observes response trailers
  yet, so the scenario runs only in `tests/h2_smoke.rs` and the in-repo
  fixture tests.

## Running

Server plus an in-process consistency check:

```sh
cargo test
```

Drive the server manually (useful for poking at a client interactively):

```sh
cargo run --bin interop-server -- --h1-port 18080 --h2-port 18081 --h3-port 18443
# prints: h1=18080 h2=18081 h3=18443
#         READY

curl -s http://127.0.0.1:18080/small
curl -s --http2-prior-knowledge http://127.0.0.1:18081/large
curl -sk --http3-only https://localhost:18443/large
```

## Why no web browsers

Every major web browser ships a custom HTTP stack that cannot be used in a scripted client:

| Browser | HTTP/2 | HTTP/3 / QUIC | TLS |
| --- | --- | --- | --- |
| Chrome / Edge | Custom (`Http2Session`, BoringSSL) | Custom (Cronet QUIC) | BoringSSL |
| Firefox | Custom (`nsHttp`, Necko) | neqo (Rust, though this alone is tested in HTTP/3 setup) | NSS |
| Safari | Custom (CFNetwork) | Custom (Network.framework) | SecureTransport |

Additionally, a browser cannot do what this matrix needs:

- **No raw frame control.** A driver must send a specific oversized header
  block, reset a stream mid-response, or observe a 103 separately from the
  final response. Browsers expose navigation-level APIs (fetch, XHR), not
  frames. Headless Chrome via CDP can capture what happened
  (`Network.responseReceivedExtraInfo` shows 103s), but it cannot cause a
  mid-stream reset on demand.
- **No trust-anchor flexibility in automation.** The scenario server uses a
  fresh self-signed certificate per run. Browsers can be told to ignore it
  (`--ignore-certificate-errors`), but that flag also disables the very TLS
  alert paths conformance cares about.
- **Shared fate with the OS resolver and proxy.** Containers give each client
  a reproducible network namespace. Browsers in the other hand inherit the host's.

What might cover the browser-shaped traffic instead:
- curl (the same nghttp2 that ships in lots of software)
- OkHttp (used on Android)
- the `h2spec` strict suite, which checks for the RFC requirements browsers depend on.

## CI

The test matrix is run on every commit and pull request using a `.github/workflows/interop.yml` workflow on GitHub Actions.
