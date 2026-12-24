# Node driver image: stdlib http2 with h2c prior knowledge.
#
# Node's http2 client supports h2c natively for http: URLs, so no TLS setup is
# needed.

FROM node:26-slim AS driver
COPY --chmod=0755 node-driver.mjs /usr/local/bin/interop-driver
ENTRYPOINT ["node", "/usr/local/bin/interop-driver"]
