# aioquic driver image: an independent Python HTTP/3 + QPACK implementation.
#
# aioquic is the cheapest independent HTTP/3 client implementation available:
# it can be installed via pip, needs no C toolchain, and, unlike curl, can observe
# response trailers and 103 Early Hints, which is why it carries those
# scenarios.

FROM python:3.15-slim AS driver
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt && rm /requirements.txt
COPY --chmod=0755 aioquic-driver.py /usr/local/bin/interop-driver
ENTRYPOINT ["/usr/local/bin/interop-driver"]
