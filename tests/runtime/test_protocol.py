"""Exercise the real STDIO process against a controllable Streamable HTTP peer."""

import json
import os
import queue
import subprocess
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from verify import INIT, TIMEOUT, VERSION, drain, environment, next_line, stop


def request(ident, method="tools/list", params=None):
    return {"jsonrpc": "2.0", "id": ident, "method": method, "params": params or {}}


def encode(message):
    return json.dumps(message, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def tools_result(name, description="Fixture tool"):
    return {"tools": [{"name": name, "description": description, "inputSchema": {"type": "object"}}]}


def adapter_binary():
    default = Path(__file__).resolve().parents[2] / "target/debug/mayhem-adapter-stdio"
    return Path(os.environ.get("MAYHEM_STDIO_TEST_BINARY", default)).resolve()


class CredentialFileTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.token = self.root / "token"
        self.token.write_text("fixture-token\n", encoding="utf-8")
        self.token.chmod(0o600)

    def assert_rejected(self, path, reason):
        result = subprocess.run(
            [adapter_binary()], cwd=self.root, input=encode(request("init", "initialize", INIT)) + b"\n",
            capture_output=True, timeout=TIMEOUT, env=environment(
                MAYHEM_MCP_URL="http://127.0.0.1:1/mcp", MAYHEM_BEARER_TOKEN_FILE=str(path),
            ),
        )
        self.assertEqual(result.returncode, 1)
        self.assertEqual(result.stdout, b"")
        self.assertIn(reason, result.stderr)
        self.assertNotIn(b"fixture-token", result.stderr)

    def test_rejects_relative_symlink_and_nonregular_paths(self):
        alias = self.root / "alias"
        alias.symlink_to(self.token)
        fifo = self.root / "pipe"
        os.mkfifo(fifo, 0o600)
        for path, reason in [
            ("token", b"must be absolute"),
            (alias, b"cannot open bearer token file"),
            (self.root, b"must be a user-owned regular file"),
            (fifo, b"must be a user-owned regular file"),
        ]:
            with self.subTest(path=path):
                self.assert_rejected(path, reason)

    def test_rejects_nonprivate_permissions(self):
        for mode in (0o640, 0o604, 0o400, 0o1600):
            with self.subTest(mode=oct(mode)):
                self.token.chmod(mode)
                self.assert_rejected(self.token, b"with mode 0600")

    @unittest.skipUnless(os.getuid() == 0, "changing the fixture owner requires root")
    def test_rejects_private_file_owned_by_another_user(self):
        os.chown(self.token, 65534, -1)
        self.assert_rejected(self.token, b"must be a user-owned regular file")


class ProtocolTest(unittest.TestCase):
    def setUp(self):
        self.posts = queue.Queue()
        posts = self.posts

        class McpPeer(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                length = int(self.headers["Content-Length"])
                message = json.loads(self.rfile.read(length))
                reply = queue.Queue()
                posts.put((self.path, message, reply))
                try:
                    result = reply.get(timeout=TIMEOUT)
                except queue.Empty:
                    return
                if result is None:
                    self.send_response(202)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                payload = encode({"jsonrpc": "2.0", "id": message["id"], "result": result})
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        server = self.enterContext(ThreadingHTTPServer(("127.0.0.1", 0), McpPeer))
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(worker.join, TIMEOUT)
        self.addCleanup(server.shutdown)

        token = Path(self.enterContext(tempfile.TemporaryDirectory())) / "token"
        token.write_text("fixture-token\n", encoding="utf-8")
        token.chmod(0o600)
        self.child = subprocess.Popen(
            [adapter_binary()],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=environment(
                MAYHEM_MCP_URL=f"http://127.0.0.1:{server.server_port}/mcp",
                MAYHEM_BEARER_TOKEN_FILE=str(token),
            ),
        )
        stdin, stdout, stderr = self.child.stdin, self.child.stdout, self.child.stderr
        assert stdin is not None and stdout is not None and stderr is not None
        self.stdin = stdin
        self.stderr = stderr
        self.stdout = queue.Queue()
        reader = threading.Thread(target=drain, args=(stdout, self.stdout), daemon=True)
        reader.start()
        self.addCleanup(reader.join, TIMEOUT)
        self.addCleanup(stop, self.child)

    def write(self, data):
        self.stdin.write(data)
        self.stdin.flush()

    def send(self, message):
        self.write(encode(message) + b"\n")

    def receive(self):
        return json.loads(next_line(self.stdout, "adapter stdout"))

    def expect_post(self, message):
        try:
            path, actual, reply = self.posts.get(timeout=TIMEOUT)
        except queue.Empty:
            self.fail(f"HTTP peer did not receive {message!r}")
        self.assertEqual((path, actual), ("/mcp", message))
        return reply

    def expect_result(self, ident, result):
        self.assertEqual(self.receive(), {"jsonrpc": "2.0", "id": ident, "result": result})

    def expect_error(self, ident, code):
        message = self.receive()
        self.assertEqual(message["jsonrpc"], "2.0")
        self.assertEqual(message.get("id"), ident)
        self.assertEqual(message["error"]["code"], code)
        self.assertNotIn("result", message)

    def initialize(self):
        initialize = request("init", "initialize", INIT)
        self.send(initialize)
        result = {"protocolVersion": VERSION, "capabilities": {"tools": {}},
                  "serverInfo": {"name": "fixture", "version": "1"}}
        self.expect_post(initialize).put(result)
        self.expect_result("init", result)

    def notify_initialized(self):
        notification = {"jsonrpc": "2.0", "method": "notifications/initialized"}
        self.send(notification)
        self.expect_post(notification).put(None)

    def finish(self):
        self.stdin.close()
        self.expect_exit(0)

    def expect_exit(self, code):
        self.assertEqual(self.child.wait(timeout=TIMEOUT), code)
        self.assertIsNone(self.stdout.get(timeout=TIMEOUT), "unexpected trailing stdout frame")
        self.assertTrue(self.posts.empty(), "unexpected upstream POST")

    def test_invalid_frames_report_distinct_errors_and_recover(self):
        self.write(b' \t\r\n{"jsonrpc":\n')
        self.expect_error(None, -32700)
        self.send({"jsonrpc": "2.0", "id": "invalid", "method": 17})
        self.expect_error("invalid", -32600)

        self.initialize()
        self.notify_initialized()
        call = request(7)
        self.send(call)
        result = tools_result("example", "한글\nsecond line")
        self.expect_post(call).put(result)
        self.expect_result(7, result)
        self.finish()

    def test_requests_resume_after_initialized_notification(self):
        self.initialize()
        call = request("list")
        self.send(call)
        self.expect_error("list", -32600)

        self.notify_initialized()
        self.send(call)
        result = tools_result("ready")
        self.expect_post(call).put(result)
        self.expect_result("list", result)
        self.finish()

    def test_duplicate_id_preserves_original_with_other_requests_in_flight(self):
        self.initialize()
        self.notify_initialized()
        original = request("shared")
        self.send(original)
        held = self.expect_post(original)

        self.send(request("shared", params={"cursor": "duplicate"}))
        self.expect_error("shared", -32600)

        other = request("other")
        self.send(other)
        other_result = tools_result("other_tool")
        self.expect_post(other).put(other_result)
        self.expect_result("other", other_result)
        original_result = tools_result("original_tool")
        held.put(original_result)
        self.expect_result("shared", original_result)

        reused = request("shared", params={"cursor": "next"})
        self.send(reused)
        next_result = tools_result("next_tool")
        self.expect_post(reused).put(next_result)
        self.expect_result("shared", next_result)
        self.finish()

    def test_stdin_line_limit_includes_newline(self):
        self.initialize()
        self.notify_initialized()
        limit = 1_048_576
        call = request("at-limit")
        self.write(encode(call).ljust(limit - 1, b" ") + b"\n")
        result = tools_result("boundary_tool")
        self.expect_post(call).put(result)
        self.expect_result("at-limit", result)

        over = request("above-limit")
        self.write(encode(over).ljust(limit, b" ") + b"\n")
        # Keep stdin open: exceeding the limit must terminate a live connection.
        self.expect_exit(1)
        self.assertIn(b"STDIO message too large", self.stderr.read())


if __name__ == "__main__":
    unittest.main()
