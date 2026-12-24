# curl driver images.
#
# Build target `driver` speaks HTTP/1.1 and HTTP/2 via nghttp2. Builds in
# seconds, so it runs on every pull request.
#
# Build target `http3` speaks all three via a from-source curl against ngtcp2.
# Slow, so CI builds and caches it separately.

ARG CURL_IMAGE=curlimages/curl:8.23.0

# `curlimages/curl` runs as a non-root user, so `apk add` cannot run in this stage.
# Everything the driver needs (curl, sha256sum, awk, printf) is already present,
# and sha256sum and awk come from busybox.
FROM ${CURL_IMAGE} AS driver
COPY --chmod=0755 curl-driver.sh /usr/local/bin/interop-driver
ENTRYPOINT ["/usr/local/bin/interop-driver"]

FROM alpine:edge AS ngtcp2-build
RUN apk add --no-cache \
	autoconf automake build-base cmake git libtool openssl-dev pkgconf samurai
WORKDIR /src/ngtcp2
ARG NGTCP2_VERSION=v1.25.0
RUN git clone --depth 1 --branch ${NGTCP2_VERSION} https://github.com/ngtcp2/ngtcp2.git .
RUN cmake -B build -G Ninja \
	-DCMAKE_BUILD_TYPE=Release \
	-DBUILD_TESTING=OFF \
	-DENABLE_OPENSSL=ON
RUN cmake --build build --parallel "$(nproc)"
RUN cmake --install build

FROM alpine:edge AS http3-build
RUN apk add --no-cache \
	autoconf automake brotli-dev build-base c-ares-dev cmake git libidn2-dev \
	libpsl-dev libtool linux-headers nghttp2-dev nghttp3-dev openssl-dev perl \
	pkgconf samurai zlib-dev zstd-dev
COPY --from=ngtcp2-build /usr/local/lib/libngtcp2* /usr/local/lib/
COPY --from=ngtcp2-build /usr/local/lib/pkgconfig/libngtcp2* /usr/local/lib/pkgconfig/
COPY --from=ngtcp2-build /usr/local/include/ngtcp2 /usr/local/include/ngtcp2
WORKDIR /src/curl
ARG CURL_VERSION=curl-8_19_0
RUN git clone --depth 1 --branch ${CURL_VERSION} https://github.com/curl/curl.git .
RUN cmake -B build -G Ninja \
	-DBUILD_SHARED_LIBS=OFF \
	-DBUILD_TESTING=OFF \
	-DBUILD_CURL_EXE=ON \
	-DCURL_USE_OPENSSL=ON \
	-DUSE_NGTCP2=ON \
	-DUSE_NGTCP2_TLS=ON \
	-DUSE_NGHTTP3=ON \
	-DENABLE_DEBUG=OFF \
	-DCMAKE_BUILD_TYPE=Release
RUN cmake --build build --parallel "$(nproc)"

FROM alpine:edge AS http3
RUN apk add --no-cache \
	brotli c-ares ca-certificates libidn2 libpsl nghttp2 nghttp3 openssl zlib zstd
COPY --from=ngtcp2-build /usr/local/lib/libngtcp2.so* /usr/local/lib/
COPY --from=ngtcp2-build /usr/local/lib/libngtcp2_crypto_ossl.so* /usr/local/lib/
COPY --from=http3-build /src/curl/build/src/curl /usr/local/bin/curl
COPY --chmod=0755 curl-driver.sh /usr/local/bin/interop-driver
ENTRYPOINT ["/usr/local/bin/interop-driver"]
