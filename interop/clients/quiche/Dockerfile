# quiche driver image: Cloudflare's QUIC + HTTP/3 stack.
#
# quiche is Cloudflare's QUIC + HTTP/3 implementation, used by many
# websites (through Cloudflare). Its QPACK encoder and loss recovery differ
# meaningfully from quic-go, aioquic, and quinn.

FROM rust:1.100-bookworm AS build
# Install dependencies for build stage of quiche and BoringSSL
RUN apt-get update && apt-get install -y --no-install-recommends \
        cmake g++ make perl golang pkg-config libclang-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --locked --release \
    && mkdir -p /out \
    && cp target/release/interop-driver /out/interop-driver

FROM debian:bookworm-slim AS driver
COPY --from=build /out/interop-driver /usr/local/bin/interop-driver
ENTRYPOINT ["/usr/local/bin/interop-driver"]
