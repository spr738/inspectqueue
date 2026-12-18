"""Local HTTP API and dashboard."""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Event, Thread
from urllib.parse import urlsplit
from .store import Queue, Conflict
from .worker import serve, validate

PAGE = Path(__file__).with_name("index.html")


def handler_for(queue):
    class Handler(BaseHTTPRequestHandler):
        def send(self, status, data, mime="application/json"):
            self.send_response(status)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def json(self, status, value):
            self.send(status, json.dumps(value).encode())

        def do_GET(self):
            path = urlsplit(self.path).path
            try:
                if path == "/":
                    self.send(200, PAGE.read_bytes(), "text/html; charset=utf-8")
                elif path == "/api/health":
                    self.json(200, {"status": "ok"})
                elif path == "/api/jobs":
                    self.json(200, queue.list())
                elif path.startswith("/api/jobs/") and len(path.split("/")) == 4:
                    self.json(200, queue.get(path.split("/")[3]))
                else:
                    self.json(404, {"error": "Not found"})
            except KeyError:
                self.json(404, {"error": "Job not found"})

        def do_POST(self):
            if urlsplit(self.path).path != "/api/jobs":
                self.json(404, {"error": "Not found"})
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 256000:
                    self.json(413, {"error": "Invalid request size"})
                    return
                body = json.loads(self.rfile.read(size))
                if not isinstance(body, dict):
                    raise ValueError("Expected a JSON object")
                payload = validate(body.get("payload"))
                self.json(200, queue.submit(body.get("key"), payload))
            except Conflict as exc:
                self.json(409, {"error": str(exc)})
            except (ValueError, UnicodeError) as exc:
                self.json(400, {"error": str(exc)})
    return Handler


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", default="data/queue.sqlite3")
    parser.add_argument("--no-worker", action="store_true")
    args = parser.parse_args()
    queue, stop = Queue(args.db), Event()
    server = ThreadingHTTPServer(("127.0.0.1", args.port), handler_for(queue))
    worker = None
    if not args.no_worker:
        worker = Thread(target=serve, args=(queue, stop), daemon=True)
        worker.start()
    print(f"InspectQueue at http://127.0.0.1:{args.port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
        if worker:
            worker.join()


if __name__ == "__main__":
    main()

