//! The registry of third-party clients in the matrix.
//!
//! The client has its capabilities declared conservatively, so a scenario
//! unsupported by the client is skipped instead of failing.

use crate::client::{ClientSpec, Entrypoint, ImageSpec, Protocol};
use crate::scenario::Capability;

/// Capabilities curl can genuinely observe.
///
/// Notably absent: response trailers and 1xx informational responses, which
/// curl cannot surface, and concurrency, since it makes one request per
/// invocation. Claiming any of these would turn a curl limitation into a
/// phantom server bug.
const CURL_CAPABILITIES: &[Capability] = &[
    Capability::Upload,
    Capability::Abort,
    Capability::BigHeader,
    Capability::LongUri,
    Capability::ManyHeaders,
    // Note: curl opens a connection per invocation, so what this actually check
    // is that the server stays usable after a previous connection has idled out.
    Capability::IdleReuse,
    // curl cannot surface response trailers nor 1xx informational responses,
    // and concurrency is not covered since it makes one request per invocation.
];

pub static CURL: ClientSpec = ClientSpec {
    id: "curl",
    name: "curl (HTTP/1.1 + HTTP/2)",
    protocols: &[Protocol::Http1, Protocol::Http2],
    capabilities: CURL_CAPABILITIES,
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-curl",
        context: "curl",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/curl"),
};

pub static AIOQUIC: ClientSpec = ClientSpec {
    id: "aioquic",
    name: "aioquic (HTTP/3)",
    protocols: &[Protocol::Http3],
    capabilities: &[
        Capability::Upload,
        Capability::ResponseTrailers,
        Capability::RequestTrailers,
        Capability::Concurrency,
        Capability::Abort,
        // No ExpectContinue, nor EarlyHints: aioquic's HTTP/3 state machine
        // limitation, and the scenarios are covered by in-repo fixture-client
        // tests anyway...
        Capability::BigHeader,
        // No LongUri: aioquic encodes headers through pylsqpack, whose C
        // encoder rejects an 8 KiB header value outright. The scenario stays
        // covered by clients whose HPACK encoder accepts it.
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-aioquic",
        context: "aioquic",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/aioquic"),
};

/// curl over HTTP/3, built from source against ngtcp2.
///
/// A separate client rather than extra protocols on [`CURL`] because the image
/// is expensive: keeping it distinct lets the cheap curl image stay in the
/// per-pull-request path while this one is built and cached separately. Shares
/// curl's conservative capability set: it cannot observe trailers or 1xx.
pub static CURL_HTTP3: ClientSpec = ClientSpec {
    id: "curl-http3",
    name: "curl (HTTP/3, ngtcp2)",
    protocols: &[Protocol::Http3],
    capabilities: CURL_CAPABILITIES,
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-curl-http3",
        context: "curl",
        target: "http3",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/curl"),
};

pub static GO: ClientSpec = ClientSpec {
    id: "go",
    name: "Go net/http",
    protocols: &[Protocol::Http1, Protocol::Http2],
    capabilities: &[
        Capability::Upload,
        Capability::Concurrency,
        // 103 is observed through httptrace.Got1xxResponse, which fires on
        // both HTTP/1.1 and HTTP/2.
        Capability::EarlyHints,
        // The Expect header is sent explicitly; the final Echo verifies the
        // exchange completed.
        Capability::ExpectContinue,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-go",
        context: "go",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/go"),
};

/// hyper-h2 over HTTP/2: the popular Python HTTP/2 stack with raw frame control.
///
/// Unlike curl this client can observe 103 Early Hints and response trailers,
/// which is what closes the container-coverage gap curl leaves on those two
/// scenarios. Its HPACK encoder is the fourth independent one in the matrix.
pub static PYTHON_H2: ClientSpec = ClientSpec {
    id: "python-h2",
    name: "Python hyper-h2",
    protocols: &[Protocol::Http2],
    capabilities: &[
        Capability::Upload,
        // Response trailers arrive via the 'trailers' event and are verified
        // working. Request trailers are absent on purpose: Node's
        // ClientHttp2Stream has no addTrailers (server-side only), so they
        // cannot be sent at all.
        Capability::ResponseTrailers,
        Capability::Concurrency,
        Capability::Abort,
        // No EarlyHints: Node swallows 103, emitting only the final response.
        // No ExpectContinue: the driver does not perform the 100-continue
        // dance, so claiming it would exercise nothing.
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-python-h2",
        context: "python-h2",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/python-h2"),
};

pub static QUIC_GO: ClientSpec = ClientSpec {
    id: "quic-go",
    name: "quic-go (HTTP/3)",
    protocols: &[Protocol::Http3],
    capabilities: &[
        Capability::Upload,
        Capability::ResponseTrailers,
        Capability::RequestTrailers,
        Capability::Concurrency,
        Capability::Abort,
        Capability::ExpectContinue,
        Capability::EarlyHints,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-quic-go",
        context: "quic-go",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/quic-go"),
};

pub static OKHTTP: ClientSpec = ClientSpec {
    id: "okhttp",
    name: "OkHttp (JVM)",
    protocols: &[Protocol::Http1, Protocol::Http2],
    capabilities: &[
        Capability::Upload,
        Capability::ResponseTrailers,
        Capability::Concurrency,
        Capability::ExpectContinue,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        // 103 Early Hints are swallowed internally and therefore not claimed.
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-okhttp",
        context: "okhttp",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "java",
        args: &[
            "-cp",
            "/app:/app/okhttp.jar:/app/okio.jar:/app/kotlin-stdlib.jar:/app/annotations.jar",
            "OkHttpDriver",
        ],
    }),
    build_context: Some("clients/okhttp"),
};

pub static NODE: ClientSpec = ClientSpec {
    id: "node",
    name: "Node http2",
    protocols: &[Protocol::Http2],
    capabilities: &[
        Capability::Upload,
        // Response trailers arrive via the 'trailers' event and are verified
        // working. Node's ClientHttp2Stream has no addTrailers (server-side only),
        // so they cannot be sent at all.
        Capability::ResponseTrailers,
        Capability::Concurrency,
        Capability::Abort,
        // No EarlyHints: Node swallows 103, emitting only the final response.
        // No ExpectContinue: the driver does not perform the 100-continue
        // dance, so claiming it would exercise nothing.
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-node",
        context: "node",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "node",
        args: &["/usr/local/bin/interop-driver"],
    }),
    build_context: Some("clients/node"),
};

pub static QUICHE: ClientSpec = ClientSpec {
    id: "quiche",
    name: "quiche (HTTP/3)",
    protocols: &[Protocol::Http3],
    capabilities: &[
        Capability::Upload,
        Capability::ResponseTrailers,
        Capability::RequestTrailers,
        Capability::Concurrency,
        Capability::Abort,
        Capability::ExpectContinue,
        Capability::EarlyHints,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-quiche",
        context: "quiche",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/quiche"),
};

pub static LSQUIC: ClientSpec = ClientSpec {
    id: "lsquic",
    name: "lsquic (HTTP/3)",
    protocols: &[Protocol::Http3],
    capabilities: &[
        // Unlike other C clients tested here, lsquic exposes the HTTP/3 stream state
        // directly, so it can be used to check both direction of trailer propagation
        // and both interim-response kinds.
        Capability::Upload,
        Capability::ResponseTrailers,
        Capability::RequestTrailers,
        Capability::Concurrency,
        Capability::Abort,
        Capability::ExpectContinue,
        Capability::EarlyHints,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-lsquic",
        context: "lsquic",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/lsquic"),
};

pub static NEQO: ClientSpec = ClientSpec {
    id: "neqo",
    name: "neqo (HTTP/3)",
    protocols: &[Protocol::Http3],
    capabilities: &[
        Capability::Upload,
        Capability::Concurrency,
        Capability::Abort,
        Capability::ExpectContinue,
        Capability::EarlyHints,
        Capability::BigHeader,
        Capability::LongUri,
        Capability::ManyHeaders,
        Capability::IdleReuse,
        // No trailers, since neqo source is explicit that received response
        // trailers are ignored (`TODO implement trailers, for now just ignore them`
        // in `recv_message.rs`)
    ],
    image: Some(ImageSpec::Build {
        tag: "zincio-http-interop-neqo",
        context: "neqo",
        target: "driver",
    }),
    entrypoint: Some(Entrypoint {
        program: "/usr/local/bin/interop-driver",
        args: &[],
    }),
    build_context: Some("clients/neqo"),
};

/// Every client currently in the matrix.
pub static ALL_CLIENTS: &[&ClientSpec] = &[
    &CURL,
    &AIOQUIC,
    &CURL_HTTP3,
    &GO,
    &PYTHON_H2,
    &QUIC_GO,
    &OKHTTP,
    &NODE,
    &QUICHE,
    &LSQUIC,
    &NEQO,
];

/// The clients to run, honouring `ZINCIO_INTEROP_CLIENTS`.
pub fn selected() -> Vec<&'static ClientSpec> {
    let Ok(filter) = std::env::var("ZINCIO_INTEROP_CLIENTS") else {
        return ALL_CLIENTS.to_vec();
    };
    let wanted: Vec<&str> = filter
        .split(',')
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .collect();

    let selected: Vec<&'static ClientSpec> = ALL_CLIENTS
        .iter()
        .copied()
        .filter(|client| wanted.contains(&client.id))
        .collect();

    assert!(
        !selected.is_empty(),
        "ZINCIO_INTEROP_CLIENTS={filter:?} matched no known client; known ids: {:?}",
        ALL_CLIENTS.iter().map(|c| c.id).collect::<Vec<_>>()
    );
    selected
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scenario;

    #[test]
    fn client_ids_are_unique() {
        let mut ids: Vec<&str> = ALL_CLIENTS.iter().map(|c| c.id).collect();
        ids.sort_unstable();
        let count = ids.len();
        ids.dedup();
        assert_eq!(ids.len(), count, "duplicate client id");
    }

    #[test]
    fn every_client_has_a_runnable_configuration() {
        for client in ALL_CLIENTS {
            assert!(
                client.entrypoint.is_some(),
                "{} has no driver entrypoint",
                client.id
            );
            assert!(
                client.image.is_some(),
                "{} is registered but has no image, so it cannot be started",
                client.id
            );
            assert!(
                !client.protocols.is_empty(),
                "{} speaks no protocols",
                client.id
            );
        }
    }

    #[test]
    fn every_client_image_has_a_dockerfile() {
        let docker_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("clients");
        for client in ALL_CLIENTS {
            let Some(crate::client::ImageSpec::Build { context, .. }) = client.image else {
                continue;
            };
            assert!(
                docker_dir.join(context).join("Dockerfile").exists(),
                "{}: missing clients/{context}/Dockerfile",
                client.id
            );
        }
    }

    #[test]
    fn every_protocol_is_covered() {
        // A client set that quietly stops covering a protocol would let a whole
        // protocol rot without any test noticing.
        for protocol in Protocol::all() {
            let covered = ALL_CLIENTS.iter().any(|c| c.protocols.contains(&protocol));
            assert!(covered, "no client speaks {}", protocol.name());
        }
    }

    #[test]
    fn at_least_one_scenario_is_runnable_by_every_client() {
        // Guards against a client declaring so few capabilities that the
        // matrix silently becomes empty for it.
        for client in ALL_CLIENTS {
            for protocol in client.protocols {
                let runnable = scenario::SCENARIOS
                    .iter()
                    .filter(|s| client.can_run(s, *protocol).is_none())
                    .count();
                assert!(
                    runnable > 0,
                    "{} can run no scenario over {}",
                    client.id,
                    protocol.name()
                );
            }
        }
    }
}
