"""Owned static production server with isolation headers and sent-body hash receipts."""
import functools
import hashlib
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sys
import threading
import time

root, port, receipt = sys.argv[1:]
lock = threading.Lock()
log = Path(receipt).open("x")

class Handler(SimpleHTTPRequestHandler):
    def end_headers(self):
        self.send_header("Cross-Origin-Opener-Policy", "same-origin")
        self.send_header("Cross-Origin-Embedder-Policy", "require-corp")
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def copyfile(self, source, outputfile):
        digest = hashlib.sha256()
        sent = 0
        complete = False
        try:
            while chunk := source.read(65536):
                outputfile.write(chunk)
                digest.update(chunk)
                sent += len(chunk)
            complete = True
        finally:
            with lock:
                log.write(json.dumps(dict(time_ns=time.time_ns(), path=self.path, user_agent=self.headers.get("User-Agent"), destination=self.headers.get("Sec-Fetch-Dest"), bytes=sent, sha256=digest.hexdigest(), complete=complete)) + "\n")
                log.flush()

server = ThreadingHTTPServer(("127.0.0.1", int(port)), functools.partial(Handler, directory=root))
try:
    server.serve_forever()
finally:
    server.server_close()
    log.close()
