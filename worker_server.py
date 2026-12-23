"""HTTP Map worker used by the multi-container Docker Compose setup."""
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import re

WORD_RE = re.compile(r"[\w']+", re.UNICODE)


class WorkerHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/count":
            self.send_error(404)
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            request = json.loads(self.rfile.read(length))
            counts = Counter(word.casefold() for word in WORD_RE.findall(request["text"]))
            body = json.dumps(counts).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception as error:
            body = json.dumps({"error": str(error)}).encode("utf-8")
            self.send_response(400)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8001"))
    ThreadingHTTPServer(("0.0.0.0", port), WorkerHandler).serve_forever()
