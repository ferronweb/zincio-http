# hyper-h2 driver image: the popular Python HTTP/2 stack with raw frame control.
#
# Unlike curl, this client can observe 103 Early Hints and response trailers
# over HTTP/2.

FROM python:3.15-slim AS driver
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt && rm /requirements.txt
COPY --chmod=0755 h2-driver.py /usr/local/bin/interop-driver
ENTRYPOINT ["/usr/local/bin/interop-driver"]
