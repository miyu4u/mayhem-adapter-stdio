"""Hold a real Core response in transit to exercise two overlapping STDIO calls."""

import http.client
import json
import select
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Empty, Queue
from urllib.parse import urlsplit

from verify import TIMEOUT, Proxy, next_line, require, stop


def run(endpoint, token_file, proxy_binary, expected_tools, request=None):
    request = request or ("tools/list", {})
    upstream = urlsplit(endpoint)
    require(upstream.scheme == "http" and upstream.hostname == "127.0.0.1", "requires isolated Core")
    held = threading.Event()
    release = threading.Event()
    target_finished = threading.Event()
    cancellations = Queue()
    forwarded_actions = Queue()
    target_id, other_id, follow_up_id = 7101, 7102, 7103

    class Forward(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass  # In particular, do not log request URLs, headers or tool arguments.

        def handle_request(self):
            size = int(self.headers.get("Content-Length", "0"))
            data = self.rfile.read(size)
            frame = json.loads(data) if data else {}
            headers = {k: v for k, v in self.headers.items()
                       if k.lower() not in {"host", "content-length", "connection", "transfer-encoding"}}
            conn = http.client.HTTPConnection(upstream.hostname, upstream.port, timeout=TIMEOUT)
            try:
                conn.request(self.command, self.path, body=data or None, headers=headers)
                response = conn.getresponse()
                body = response.read()
                action = frame.get("params", {}).get("arguments", {}).get("action")
                if action is not None:
                    forwarded_actions.put(action)
                if frame.get("method") == "notifications/cancelled":
                    cancellations.put(("notification", frame["params"].get("requestId")))
                if frame.get("id") == target_id:
                    require(response.status == 200, "held request did not reach Core")
                    held.set()
                    while not release.wait(0.025):
                        # Modern MCP may cancel the HTTP request by disconnecting
                        # rather than posting a JSON-RPC cancellation notification.
                        readable, _, _ = select.select([self.connection], [], [], 0)
                        if not readable:
                            continue
                        try:
                            disconnected = self.connection.recv(1, socket.MSG_PEEK) == b""
                        except ConnectionResetError:
                            disconnected = True
                        if disconnected:
                            cancellations.put(("disconnect", target_id))
                            return
                self.send_response(response.status)
                for key, value in response.getheaders():
                    if key.lower() not in {"connection", "content-length", "transfer-encoding", "server", "date"}:
                        self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass
            finally:
                conn.close()
                if frame.get("id") == target_id:
                    target_finished.set()

        do_POST = do_GET = do_DELETE = handle_request

    def check_tools(proxy, ident):
        proxy.send({"jsonrpc": "2.0", "id": ident, "method": "tools/list", "params": {}})
        message = json.loads(next_line(proxy.lines, "tools/list response"))
        require(message == {"jsonrpc": "2.0", "id": ident, "result": expected_tools},
                "wrong tools/list response or unexpected stdout frame")

    with ThreadingHTTPServer(("127.0.0.1", 0), Forward) as observer:
        worker = threading.Thread(target=observer.serve_forever, daemon=True)
        worker.start()
        proxy = None
        try:
            proxy = Proxy(proxy_binary, f"http://127.0.0.1:{observer.server_port}/mcp", token_file)
            proxy.initialize()
            proxy.send({"jsonrpc": "2.0", "id": target_id, "method": request[0], "params": request[1]})
            require(held.wait(TIMEOUT), "no real Core response reached the hold point")
            check_tools(proxy, other_id)
            require(cancellations.empty() and not target_finished.is_set(), "target ended before cancellation")

            proxy.send({"jsonrpc": "2.0", "method": "notifications/cancelled", "params": {"requestId": target_id}})
            try:
                mode, cancelled_id = cancellations.get(timeout=TIMEOUT)
            except Empty:
                raise RuntimeError("target HTTP request was not cancelled") from None
            require(cancelled_id == target_id, "unrelated ID cancelled")
            release.set()
            require(target_finished.wait(TIMEOUT), "target HTTP exchange did not finish")
            check_tools(proxy, follow_up_id)
            proxy.eof()

            while not cancellations.empty():
                require(cancellations.get_nowait()[1] == target_id, "unrelated ID cancelled")
            while not forwarded_actions.empty():
                require(forwarded_actions.get_nowait() != "rpc.cancel", "domain cancellation forwarded")
            return {"cancelled_transport_id": cancelled_id, "completed_transport_id": other_id,
                    "cancellation_mode": mode, "follow_up_transport_id": follow_up_id}
        finally:
            release.set()
            if proxy:
                stop(proxy.child)
            observer.shutdown()
            worker.join()
