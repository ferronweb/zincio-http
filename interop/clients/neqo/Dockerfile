# neqo driver image: Mozilla's QUIC + HTTP/3 stack used in Firefox.
#
# neqo's client is stable and production-hardened (the server side exists only
# to test the client). It speaks only HTTP/3.

FROM rust:1.100-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential clang cmake pkg-config python3 perl gyp ninja-build \
        libnss3-dev libnspr4-dev zlib1g-dev libclang-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
# Bookworm's NSS (3.87) predates nss-rs's minimum (3.126), so build Mozilla's
# pinned NSS release from source instead of using the system one.
ENV NSS_NO_PKG_CONFIG=1
RUN cargo build --locked --release \
    && mkdir -p /out/nsslib \
    && cp target/release/interop-driver /out/interop-driver \
    && NSSLIB="$(dirname "$(find target/release/build -name libnss3.so | head -1)")" \
    && echo "bundling self-built NSS from $NSSLIB" \
    && cp "$NSSLIB"/lib*.so* /out/nsslib/

FROM debian:bookworm-slim AS driver
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates libnspr4 libnss3 libsqlite3-0 zlib1g \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /out/nsslib /usr/local/lib/interop-nss
COPY --from=build /out/interop-driver /usr/local/bin/interop-driver
ENV LD_LIBRARY_PATH=/usr/local/lib/interop-nss
ENTRYPOINT ["/usr/local/bin/interop-driver"]
