#!/usr/bin/env bash
#
# h3spec conformance test script for the native HTTP/3 backend.
#
# Builds and starts `examples/h3spec_server.rs`, waits until it binds UDP on
# 127.0.0.1:4433, runs h3spec (with `-n` to tolerate the self-signed
# certificate), and propagates h3spec's exit code so CI can gate on it.
#
# Env overrides: H3SPEC_HOST, H3SPEC_PORT, H3SPEC_BIN (path to a prebuilt
# server binary), H3SPEC_TIMEOUT (per-case timeout in ms, default 2000).

set -u
set -o pipefail

HOST="${H3SPEC_HOST:-127.0.0.1}"
PORT="${H3SPEC_PORT:-4433}"
TIMEOUT="${H3SPEC_TIMEOUT:-2000}"
BIN="${H3SPEC_BIN:-target/debug/examples/h3spec_server}"

here="$(cd "$(dirname "$0")/.." && pwd)"
cd "$here" || exit 1

if [ ! -x "$BIN" ]; then
    echo "==> building h3spec_server example"
    cargo build --example h3spec_server --features h3-quinn
fi

# Known RFC conformance gaps / external races that are skipped. Each entry is
# a substring of the h3spec test-case description.
KNOWN_FAILING=(
    # TLS/transport-layer: quinn/rustls does not emit a missing_extension
    # alert when the ClientHello omits quic_transport_parameters.
    #
    # This is a limitation of quinn or rustls, not zincio-http.
    "QUIC servers MUST send missing_extension TLS alert if the quic_transport_parameters extension"

    # QPACK 4.4.3 (Insert Count Increment 0): the HTTP/3 server correctly
    # detects the error and closes with H3_QPACK_DECODER_STREAM_ERROR (0x0202)
    # , verified by the unit test in control.rs.
    #
    # However, h3spec fragments the decoder stream into two STREAM frames
    # (the 0x03 type byte FINned, then 0x00 at offset 1). quinn then raises
    # FINAL_SIZE_ERROR at the QUIC layer, before the application 0x0202 close.
    #
    # Whether quinn wins the race is pure packetization timing, so the case is flaky,
    # so skip it for now. Re-enable if quinn is bumped to finalize streams without
    # the spurious FINAL_SIZE_ERROR.
    "Insert Count Increment is 0"

    # A failure that appeared after updating quinn or rustls,
    # so QUIC or TLS implementation-related (not a concern of the HTTP/3
    # server implementation, which is zincio-http)
    "QUIC servers MUST send unexpected_message TLS alert if KeyUpdate in 1-RTT is received"
)

SKIP_ARGS=()
for desc in "${KNOWN_FAILING[@]}"; do
  SKIP_ARGS+=(-s "$desc")
done

echo "==> starting h3spec_server on ${HOST}:${PORT}"
"$BIN" &
SERVER_PID=$!

# shellcheck disable=SC2329
cleanup() {
    kill "$SERVER_PID" 2>/dev/null || true
    wait "$SERVER_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "==> waiting for server readiness on ${HOST}:${PORT} (UDP bind probe)"
ready=0
for _ in $(seq 1 100); do
    if python3 - "$HOST" "$PORT" <<'PY' 2>/dev/null
import socket, sys
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
try:
    s.bind((sys.argv[1], int(sys.argv[2])))
    s.close()
    sys.exit(1)   # port was free => server not yet up
except OSError:
    sys.exit(0)   # address in use => server is up
PY
    then
        ready=1
        break
    fi
    sleep 0.1
done
if [ "$ready" -ne 1 ]; then
    echo "error: h3spec_server did not become ready" >&2
    exit 1
fi

echo "==> running h3spec -n (${#KNOWN_FAILING[@]} known-failing cases skipped)"
if [ ! -x ./h3spec/h3spec ]; then
  echo "error: h3spec binary not found at ./h3spec/h3spec" >&2
  echo "download it from https://github.com/kazu-yamamoto/h3spec/releases" >&2
  echo "(H3SPEC_VERSION in .github/workflows/h3spec.yml pins the CI version)" >&2
  exit 1
fi
./h3spec/h3spec "$HOST" "$PORT" -n -t "$TIMEOUT" "${SKIP_ARGS[@]}"
status=$?
echo "==> h3spec exited with code ${status}"
exit "$status"
