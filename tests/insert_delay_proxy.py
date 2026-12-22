#!/usr/bin/env python3
"""insert_delay_proxy.py PORT UPSTREAM(host:port) FLAG: an HTTP proxy for insert_faults.py (zombie-late).
While the file FLAG holds a number of milliseconds, each INSERT into the flow table waits that long before it is sent
on; every other request passes at once. Decided per request, not per connection: lookups and INSERTs share
connections. A held request is sent even if its sender has given up, as bytes delayed by a network would be."""
import http.client
import http.server
import re
import sys
import time
import urllib.parse

INSERT = re.compile(r"\s*INSERT\s+INTO\s+`?sanzu`?\.`?flows`?[\s(]", re.I)
HOP = ("host", "connection", "keep-alive", "content-length", "transfer-encoding", "server", "date")


def held_ms(flag):
    try:
        with open(flag) as f:
            return int(f.read().strip() or 0)
    except (OSError, ValueError):
        return 0


def server(port, upstream, flag):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def body(self):
            if "chunked" not in (self.headers.get("Transfer-Encoding") or ""):
                return self.rfile.read(int(self.headers.get("Content-Length") or 0))
            out = b""
            while True:
                n = int(self.rfile.readline().split(b";")[0], 16)
                out += self.rfile.read(n)
                self.rfile.readline()
                if not n:
                    return out

        def forward(self):
            body = self.body()
            params = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
            ms = held_ms(flag)
            if ms and INSERT.match(params.get("query", [""])[0]):
                print("held %s %d ms" % (params.get("query_id", ["-"])[0], ms), flush=True)
                time.sleep(ms / 1000.0)
            up = http.client.HTTPConnection(upstream, timeout=120)
            try:
                headers = {k: v for k, v in self.headers.items() if k.lower() not in HOP}
                up.request(self.command, self.path, body=body, headers=headers)
                reply = up.getresponse()
                data = reply.read()
                self.send_response(reply.status, reply.reason)
                for k, v in reply.getheaders():
                    if k.lower() not in HOP:
                        self.send_header(k, v)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except (OSError, http.client.HTTPException) as e:  # either side gone: the sender sees a transport error
                print("failed: %s" % e, flush=True)
                self.close_connection = True
            finally:
                up.close()

        do_GET = do_POST = forward

    return http.server.ThreadingHTTPServer(("0.0.0.0", port), Handler)


if __name__ == "__main__":
    s = server(int(sys.argv[1]), sys.argv[2], sys.argv[3])
    print("listening", flush=True)
    s.serve_forever()
