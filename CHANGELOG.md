# `zincio-http` change log

## `zincio-http` UNRELEASED

**Not yet released**

- Fixed connections unexpectedly closed due to overly strict encoded integer varint validation (for example when using debug builds of LSQUIC).
- Fixed HTTP/1.x request bodies being unexpectedly cleanly ended while connection is aborted.
- Fixed HTTP/1.x server possibly deadlocking when a 100 Continue would be sent but there was 4xx or 5xx error response.
- Fixed HTTP/1.x server splitting requests that contain trailers because trailers presence wasn't declared in a request header.
- Fixed HTTP/2 client being able to break max frame size setting on the server by setting in on the client side on SETTINGS frame.
- Fixed HTTP/2 custom initial connection window size setting being applied incorrectly.
- Fixed HTTP/2 idle timeout being applied incorrectly (timeout for any HTTP/2 server activity instead of intended HTTP/2 peer activity)
- Fixed HTTP/3 server deadlocking on stream header read timeout ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/67))
- Fixed occasional HTTP/3 server stream resets with `H3_INTERNAL_ERROR` when sending a `100 Continue` interim response before the client's SETTINGS were received.
- Fixed HTTP/3 upgraded streams' send task looping after finishing the stream, holding the worker thread.
- Fixed possible HPACK dynamic table desynchronization caused by stream reset while decoding a HEADERS frame.
- Fixed possible use of freed memory when an HTTP/1.x or HTTP/2 request body, or an upgraded stream, was moved while waiting on its channel. ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/79))
- Fixed some HTTP/2 connections unexpectedly closing due to stream resets
- Fixed "upgraded" (using extended CONNECT) HTTP/2 and HTTP/3 streams stalling when the server sends data without reading anything from the client (for example when using server-initiated push notifications).
- Hardened HTTP/2 and HTTP/3 header compression table size setting handling
- Improved 100 Continue response handling for HTTP/1.x
- The library now needs a `unstable-internals` Cargo feature (disabled by default) to expose unstable HTTP/1.x and HTTP/2 protocol internals (**breaking change**).
- The library now accepts `http::StatusCode` instead of a boolean in the error handler function (**breaking change**).
- The HTTP/1.x server now allows responses to intentionally set `Connection: close` to close HTTP/1.x connections.
- The HTTP/1.x server now checks the sent response body size against declared `Content-Length` value.
- The HTTP/1.x server now limits the chunk size read to 4096 bytes (similar to `net/http` in Go), with larger chunks being read every 4096 bytes (not rejected).
- The HTTP/1.x server now rejects chunks that are not terminated by a CRLF (except for the terminating chunk).
- The HTTP/1.x server now returns 431 error by default when requests sent too large header block instead of 400.
- The HTTP/1.x server now strictly rejects requests that are ambiguous about content representation (`Content-Length` and `Transfer-Encoding` headers).
- The HTTP/2 server now immediately marks streams exceeding the concurrent stream limit as closed.
- The HTTP/2 server now properly advertises maximum header list size setting.
- The HTTP/3 server now checks the request body size against declared `Content-Length` value (similarly to the HTTP/2 server).

## `zincio-http` 0.4.17

**Released in November 11, 2026**

- Fixed QPACK decoder errors caused by wrong interpretation of QPACK decoder instructions.

## `zincio-http` 0.4.16

**Released in November 11, 2026**

- Added proper support for extended CONNECT for HTTP/2 ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/53))
- Added proper support for extended CONNECT for HTTP/3.
- Added support for HTTP/2 stream header read timeout (default is 30 seconds, same as HTTP/1.x).
- Added support for HTTP/3 stream header read timeout (default is 30 seconds, same as HTTP/1.x).
- Added `zincio::ext::Protocol` type for representing the negotiated protocol in HTTP/2 and HTTP/3. ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/54))
- Added `zincio::Upgraded::downcast` function for giving back connection's own I/O type after an HTTP upgrade ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/54))
- Improved HTTP/2 client-initiated GOAWAY correctness ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/59))
- Improved HTTP/2 correctness related to WINDOW_UPDATE ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/58))
- Improved HTTP/3 correctness related to QPACK decoder stream leftover bytes ([GitHub issue](https://github.com/ferronweb/ferron/issues/997))
- Improved HTTP/3 correctness related to QPACK encoder stream handling for streams that would block ([GitHub issue](https://github.com/ferronweb/ferron/issues/997))
- Improved HTTP/3 performance and correctness related to encoder-stream writes ([GitHub issue](https://github.com/ferronweb/ferron/issues/997))
- The HTTP/2 server now errors out the stream while DATA received is past the content length ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/57))
- The HTTP/2 server now resets the stream while its corresponding request handler errors out ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/56))

## `zincio-http` 0.4.15

**Released in November 7, 2026**

- Added `install_zerocopy_fd` and various HTTP/1.x zerocopy-related traits ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/50))
- Fixed busy-looping while gracefully shutting down an HTTP/3 connection ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/39))
- Fixed HTTP/3 response being truncated when an internal handler error occured ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/48))
- Fixed occasional HTTP/3 `QPACK_DECODER_STREAM_ERROR` connection failures when a QPACK decoder stream chunk carried many instructions. ([GitHub issue](https://github.com/ferronweb/ferron/issues/997))
- Fixed QPACK decoder stream parsing for HTTP/3 reading wrong counts ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/47))
- Fixed regular HTTP/3 requests erroring out with excessive load error due to pending-accept reset ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/45))
- Fixed stalls for in-flight requests when gracefully shutting down an HTTP/2 connection.
- Improved overall HTTP/3 specification compliance ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/46))
- The accept timeout no longer causes in-flight HTTP/3 requests/streams to be closed ([thank you, @Iaotle](https://github.com/ferronweb/zincio-http/pull/41))

## `zincio-http` 0.4.14

**Released in October 22, 2026**

- Further improved response handling for HTTP `HEAD` requests (content length + HTTP/1.x transfer encoding)
- Hardened the HTTP/3 implementation against potential QPACK deocding vulnerabilities

## `zincio-http` 0.4.13

**Released in October 16, 2026**

- Improved response handling for HTTP `HEAD` requests (content length + HTTP/1.x transfer encoding)

## `zincio-http` 0.4.12

**Released in October 16, 2026**

- When sending a response for an HTTP `HEAD` request, the response body is now discarded instead of being sent to the client, improving HTTP spec compliance (the previous behavior would error out when using with curl clients).

## `zincio-http` 0.4.11

**Released in October 6, 2026**

- The HTTP/1.x server now sends 100 Continue interim responses instead of deadlocking (when using with OkHttp clients).

## `zincio-http` 0.4.10

**Released in September 16, 2026**

- Further hardened the HTTP/2 implementation against rapid-reset attacks.
- Hardened HTTP/3 SETTINGS frame parsing.

## `zincio-http` 0.4.9

**Released in September 16, 2026**

- Added `stream_error_callback` to `Http2` and `Http3`: a callback invoked with a `std::io::Error` whenever a stream fails (for example a malformed request, a flow-control violation, or a reset).
- HTTP/2 and HTTP/3 connection-level protocol violations are now returned as `Err` with a descriptive message instead of closing silently (HTTP/1.x already returned clear connection errors).

## `zincio-http` 0.4.8

**Released in September 16, 2026**

- Changed the default connection window size to 64KiB.
- Fixed flow-control bug that caused stream resets when downloading large response bodies with `hyper`.

## `zincio-http` 0.4.7

**Released in September 11, 2026**

- Performed several optimizations for lower HTTP/2 memory usage and improved performance.

## `zincio-http` 0.4.6

**Released in September 7, 2026**

- Fixed HTTP/1.x requests being rejected with `400 Bad Request` after multiple requests in one connection.

## `zincio-http` 0.4.5

**Released in September 4, 2026**

- Fixed HTTP/2 errors while responses with empty body are sent.

## `zincio-http` 0.4.4

**Released in September 3, 2026**

- Fixed HTTP/1.1 buffering instead of streaming response bodies ([GitHub issue](https://github.com/ferronweb/ferron/issues/899))
- Fixed HTTP/2 buffering instead of streaming response bodies ([GitHub issue](https://github.com/ferronweb/ferron/issues/899))

## `zincio-http` 0.4.3

**Released in August 26, 2026**

- Disabled default `quinn` Cargo features when using HTTP/3.

## `zincio-http` 0.4.2

**Released in August 23, 2026**

- Fixed custom server max frame size setting incorrectly applied into peer defaults (causing frame size mismatch errors for HTTP/2 clients using libnghttp2).
- Fixed `curl: (18) HTTP/3 stream 0 reset by server (error 0x0 unknown)` on `curl` for HTTP/3. ([GitHub issue](https://github.com/ferronweb/ferron/issues/887))
- Optimized HPACK (HTTP/2) and QPACK (HTTP/3) implementations for large dynamic tables (for example for variable headers).
- Optimized Huffman decoding logic (using 8-bit lookup table instead of 4-bit, reducing memory lookups from 2 per byte to just 1 per byte).
- Per-stream client's `WINDOW_UPDATE` frame now drains pending data for one stream instead of all streams.
- Performed several HTTP/3 server logic performance optimizations
- Reduced memory allocations across HTTP/2 and HTTP/3.
- Renamed the project from `vibeio-http` to `zincio-http`.
- Improved HTTP/2 flow-control fairness: added deficit round-robin (DRR) for connection-level `WINDOW_UPDATE` to prevent a single large response from hogging the connection window; changed `complete_blocks` from a simple `Vec` to `VecDeque` for FIFO processing of pipelined `HEADERS` frames.

## `vibeio-http` 0.4.1

**Released in August 16, 2026**

- Improved handling of empty body frame edge cases.
- Mitigated CONTINUATION flood vulnerability in HTTP/2.
- Mitigated Rapid Reset and MadeYouReset vulnerabilities in HTTP/2 and HTTP/3.

## `vibeio-http` 0.4.0

**Released in August 15, 2026**

- Replaced the HTTP/2 protocol implementation (that used `h2` crate) with an in-house one.
- Replaced the experimental HTTP/3 protcol implementation (that used `h3` crate) with an in-house one.

## `vibeio-http` 0.3.5

**Released in August 6, 2026**

- Added support for zerocopy file serving on FreeBSD.
- Reduced spurious errors when HTTP/1.x and HTTP/2 are abruptly closed while idle (accepting or upgraded)

## `vibeio-http` 0.3.4

**Released in June 26, 2026**

- Reduced spurious timeouts when kept-alive HTTP/1.x connection is idle

## `vibeio-http` 0.3.3

**Released in June 14, 2026**

- Improved `Expect: 100-continue` handling

## `vibeio-http` 0.3.2

**Released in June 6, 2026**

- Fixed chunk length parsing range in HTTP/1.x decoder
- Fixed DoS vulnerability in HTTP/1.x chunked encoding parser (triggered by maliciously crafted chunk lengths)
- Fixed off-by-one error in HTTP/1.x trailer header check
- The HTTP/1.x server logic now properly handles write-zero error when writing to the socket instead of infinitely looping

## `vibeio-http` 0.3.1

**Released in April 22, 2026**

- Improved graceful shutdown for HTTP/1.x

## `vibeio-http` 0.3.0

**Released in March 26, 2026**

- Performed some performance optimizations for HTTP/2

## `vibeio-http` 0.2.1

**Released in March 21, 2026**

- Improve HTTP/2 upgrade correctness

## `vibeio-http` 0.2.0

**Released in March 21, 2026**

- Added support for extended CONNECT for HTTP/2 and HTTP/3
- Performed some performance optimizations for HTTP/2

## `vibeio-http` 0.1.2

**Released in March 20, 2026**

- Added an option to disable sending `Date` header for HTTP/2 and HTTP/3
- The default maximum concurrent streams limit for HTTP/2 is now 200
- Fixed TE header being always removed for HTTP/2 and HTTP/3

## `vibeio-http` 0.1.1

**Released in March 19, 2026**

- Performed some performance optimizations for HTTP/1.x and HTTP/2

## `vibeio-http` 0.1.0

**Released in March 19, 2026**

- First release
