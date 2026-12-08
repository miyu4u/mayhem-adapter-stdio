#!/usr/bin/env python3
"""Real-process acceptance harness, Python 3 stdlib only.

From the task46 checkout:
  python3 packages/mayhem-adapter-stdio/tests/runtime/verify.py --core /path/to/mayhem-core \
      --migration /path/to/mayhem-migrations --proxy /path/to/mayhem-adapter-stdio
Add --full with task39-compatible Core/migration binaries for business acceptance.
No existing database, credential, profile, or server is used. The migration binary
must accept `up` and DATABASE_URL; Core must announce MAYHEM_LISTENING on stderr;
the proxy must accept MAYHEM_MCP_URL and MAYHEM_BEARER_TOKEN_FILE. Full mode
requires task39's sessions.register, ask, reply, and status routes and schema.
The harness owns all processes it starts. EOF is tested without an in-flight call;
transport-pending cancellation is a separate fixture.
"""
import argparse
import ipaddress
import json
import os
import queue
import secrets
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from http.client import HTTPConnection

TIMEOUT = 15
VERSION = "2025-11-25"
SCOPE = {"workspace": "team", "profile": "test"}
INIT = {"protocolVersion": VERSION, "capabilities": {}, "clientInfo": {"name": "runtime-fixture", "version": "1"}}


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def environment(**values):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MAYHEM_") and k != "DATABASE_URL"}
    env.update(values)
    return env


def private_file(path, data):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as stream:
        stream.write(data)


def drain(stream, output):
    try:
        for line in iter(stream.readline, b""):
            output.put(line)
    finally:
        output.put(None)


def next_line(output, label):
    try:
        line = output.get(timeout=TIMEOUT)
    except queue.Empty:
        raise RuntimeError(label + " timed out") from None
    require(line is not None, label + " reached EOF")
    return line


def stop(child):
    if child is None:
        return
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            child.kill()
    child.wait(timeout=TIMEOUT)
    for stream in (child.stdin, child.stdout, child.stderr):
        if stream and not stream.closed:
            stream.close()


class Proxy:
    def __init__(self, binary, endpoint, token_file):
        self.child = subprocess.Popen([binary], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                      stderr=subprocess.DEVNULL, env=environment(
                                          MAYHEM_MCP_URL=endpoint, MAYHEM_BEARER_TOKEN_FILE=token_file))
        stdin, stdout = self.child.stdin, self.child.stdout
        assert stdin is not None and stdout is not None
        self.stdin = stdin
        self.lines = queue.Queue()
        threading.Thread(target=drain, args=(stdout, self.lines), daemon=True).start()
        self.ident = 0

    def send(self, message):
        self.stdin.write(json.dumps(message, separators=(",", ":")).encode() + b"\n")
        self.stdin.flush()

    def rpc(self, method, params):
        self.ident += 1
        ident = self.ident
        self.send({"jsonrpc": "2.0", "id": ident, "method": method, "params": params})
        while True:
            line = next_line(self.lines, "proxy response")
            try:
                value = json.loads(line)
            except (ValueError, UnicodeDecodeError):
                raise RuntimeError("proxy stdout contained non-JSON") from None
            require(isinstance(value, dict) and value.get("jsonrpc") == "2.0", "invalid JSON-RPC stdout")
            if value.get("id") == ident:
                require("result" in value and "error" not in value, "proxy RPC failed: " + method)
                return value["result"]
            require("id" not in value and "method" in value, "unexpected proxy response id")

    def initialize(self):
        result = self.rpc("initialize", INIT)
        require(result.get("protocolVersion") == VERSION, "protocol negotiation failed")
        self.send({"jsonrpc": "2.0", "method": "notifications/initialized"})

    def eof(self):
        self.stdin.close()
        try:
            code = self.child.wait(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            raise RuntimeError("proxy did not exit on EOF") from None
        require(code == 0, "proxy EOF exit failed")
        require(next_line_or_eof(self.lines) is None, "unexpected stdout after final response")


def next_line_or_eof(lines):
    try:
        return lines.get(timeout=TIMEOUT)
    except queue.Empty:
        raise RuntimeError("stdout drain timed out") from None


def http(address, token, method, params, ident=1):
    conn = HTTPConnection(address[0], address[1], timeout=TIMEOUT)
    body = json.dumps({"jsonrpc": "2.0", "id": ident, "method": method, "params": params})
    try:
        conn.request("POST", "/mcp", body, {"Authorization": "Bearer " + token,
                     "Content-Type": "application/json", "Accept": "application/json, text/event-stream",
                     "MCP-Protocol-Version": VERSION})
        response = conn.getresponse()
        raw = response.read()
        status = response.status
        content_type = response.getheader("Content-Type", "")
    finally:
        conn.close()
    if status != 200:
        return status, None
    if "text/event-stream" in content_type:
        raw = b"\n".join(line[5:].lstrip() for line in raw.splitlines() if line.startswith(b"data:"))
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        raise RuntimeError("invalid HTTP JSON-RPC response") from None
    require(value.get("id") == ident and "result" in value and "error" not in value, "HTTP RPC failed: " + method)
    return status, value["result"]


def health(address, path="/health"):
    conn = HTTPConnection(address[0], address[1], timeout=TIMEOUT)
    try:
        conn.request("GET", path)
        response = conn.getresponse()
        return response.status, json.loads(response.read())
    finally:
        conn.close()


def call_http(address, token, name, action, args, context):
    status, result = http(address, token, "tools/call", {"name": name, "arguments": {
        "action": action, "args": args, "context": context}})
    require(status == 200, "HTTP tool call rejected")
    return result


def call_proxy(proxy, name, action, args, context):
    return proxy.rpc("tools/call", {"name": name, "arguments": {
        "action": action, "args": args, "context": context}})


def content(result):
    require(result.get("isError") is not True and isinstance(result.get("structuredContent"), dict), "tool returned an error")
    return result["structuredContent"]


def full_gate(address, sender_token, target_token, proxy, cancellation_probe):
    def register(token):
        result = content(call_http(address, token, "mayhem_ops", "sessions.register",
                         {"host_kind": "omp", "capabilities": ["conversation.ask"], "introduction": "fixture"}, {"scope": SCOPE}))
        require(isinstance(result.get("session_id"), str) and isinstance(result.get("incarnation"), int), "registration missing identity")
        return {"scope": SCOPE, "session_id": result["session_id"], "incarnation": result["incarnation"]}
    sender = register(sender_token)
    target = content(call_proxy(proxy, "mayhem_ops", "sessions.register",
                     {"host_kind": "omp", "capabilities": ["conversation.ask"], "introduction": "fixture"}, {"scope": SCOPE}))
    target = {"scope": SCOPE, "session_id": target["session_id"], "incarnation": target["incarnation"]}
    require(sender["session_id"] != target["session_id"], "registration identities not distinct")
    asked = content(call_http(address, sender_token, "mayhem", "ask", {"recipient_session_id": target["session_id"], "text": "fixture question"},
                              dict(sender, idempotency_key="fixture-ask")))
    request_id = asked.get("request_id")
    require(isinstance(request_id, str) and asked.get("status") == "accepted", "ask not accepted")
    cancellation_evidence = None
    if cancellation_probe:
        status_args = {"request_id": request_id}
        pending = content(call_http(address, sender_token, "mayhem", "status", status_args, sender))
        params = {"name": "mayhem", "arguments": {"action": "status", "args": status_args, "context": target}}
        cancellation_evidence = cancellation_probe(("tools/call", params))
        after = content(call_http(address, sender_token, "mayhem", "status", status_args, sender))
        require(after == pending, "business status changed after transport cancellation")
    content(call_proxy(proxy, "mayhem", "reply", {"request_id": request_id, "text": "fixture answer"}, target))
    for result in (call_http(address, sender_token, "mayhem", "status", {"request_id": request_id}, sender),
                   call_proxy(proxy, "mayhem", "status", {"request_id": request_id}, target)):
        status = content(result)
        require(status.get("request_id") == request_id and str(status.get("status", "")).lower() == "succeeded" and status.get("result") == "fixture answer", "status did not preserve reply")
    denied_context = dict(target, scope={"workspace": "denied", "profile": "test"})
    args = {"request_id": request_id}
    direct = call_http(address, target_token, "mayhem", "status", args, denied_context)
    via_proxy = call_proxy(proxy, "mayhem", "status", args, denied_context)
    require(isinstance(direct, dict) and direct.get("isError") is True
            and direct.get("structuredContent", {}).get("code") == "forbidden", "direct denied-scope error missing")
    require(via_proxy == direct, "proxy did not preserve structured denied-scope error")
    return {"sender_session_id": sender["session_id"], "target_session_id": target["session_id"],
            "request_id": request_id, "answer": "fixture answer"}, cancellation_evidence, sender


def run(options):
    sender_token, target_token, invalid_token = [secrets.token_hex(32) for _ in range(3)]
    grants = [
        {"tool": "mayhem_ops", "action": "sessions.register"},
        *[{"tool": "mayhem", "action": action, "resource": {"kind": kind, "relation": relation}}
          for action, kind, relation in [("ask", "session", "scope_recipient"), ("reply", "request", "rpc_party"), ("status", "request", "rpc_party")]],
    ]
    credentials = {"credentials": [{"token": token, "principal": principal, "grants": [{"scope": SCOPE,
                    "discover": ["mayhem", "mayhem_ops"], "invoke": grants}]}
                   for token, principal in [(sender_token, "sender"), (target_token, "target")]]}
    core = proxy = bad = missing = None
    with tempfile.TemporaryDirectory(prefix="mayhem-runtime-") as directory:
        db = os.path.join(directory, "broker.sqlite")
        credentials_path = os.path.join(directory, "credentials.json")
        target_path = os.path.join(directory, "target.token")
        invalid_path = os.path.join(directory, "invalid.token")
        private_file(db, "")
        private_file(credentials_path, json.dumps(credentials))
        private_file(target_path, target_token)
        private_file(invalid_path, invalid_token)
        url = "sqlite://" + db
        try:
            migration = subprocess.run([options.migration, "up"], env=environment(DATABASE_URL=url),
                                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=TIMEOUT, check=False)
            require(migration.returncode == 0, "migration failed")
            if options.full:
                with sqlite3.connect(db) as conn:
                    conn.execute("INSERT INTO workspace (_created_at, _updated_at, workspace_key) VALUES (1, 1, 'team')")
            core = subprocess.Popen([options.core], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                    env=environment(DATABASE_URL=url, MAYHEM_CREDENTIALS_FILE=credentials_path, MAYHEM_BIND="127.0.0.1:0"))
            lines = queue.Queue()
            threading.Thread(target=drain, args=(core.stderr, lines), daemon=True).start()
            while True:
                line = next_line(lines, "core startup")
                if line.startswith(b"MAYHEM_LISTENING "):
                    host, port = line.decode("ascii").strip().split(" ", 1)[1].rsplit(":", 1)
                    host = host.strip("[]")
                    require(ipaddress.ip_address(host).is_loopback and 0 < int(port) < 65536, "invalid core bind")
                    address = (host, int(port))
                    break
            endpoint = f"http://127.0.0.1:{address[1]}/mcp"
            deadline = time.monotonic() + TIMEOUT
            while health(address, "/ready") != (200, {"status": "ready"}):
                require(time.monotonic() < deadline, "core readiness timed out")
                time.sleep(0.05)
            before = health(address)
            require(before == (200, {"status": "ok"}), "core health failed")
            code, _ = http(address, invalid_token, "tools/list", {})
            require(code == 401, "invalid HTTP token was not rejected")
            status, direct = http(address, target_token, "tools/list", {})
            if status != 200 or not isinstance(direct, dict) or not direct.get("tools"):
                raise RuntimeError("Core tool discovery failed")
            proxy = Proxy(options.proxy, endpoint, target_path)
            proxy.initialize()
            listed = proxy.rpc("tools/list", {})
            require(listed == direct, "HTTP and stdio discovery differ")
            cancellation_probe = None
            cancellation_evidence = None
            if options.cancellation:
                import cancellation

                def run_cancellation_probe(request=None):
                    return cancellation.run(endpoint, target_path, options.proxy, direct, request)

                cancellation_probe = run_cancellation_probe

            sender = None
            if options.full:
                require({t["name"] for t in listed.get("tools", [])} == {"mayhem", "mayhem_ops"}, "task39 business tools unavailable")
                ids, cancellation_evidence, sender = full_gate(address, sender_token, target_token, proxy, cancellation_probe)
            else:
                ids = {}
            proxy.eof()
            require(core.poll() is None and health(address) == before, "core changed after proxy EOF")
            _, after = http(address, target_token, "tools/list", {})
            require(after == direct, "HTTP discovery changed after EOF")
            if sender is not None:
                status = content(call_http(address, sender_token, "mayhem", "status",
                                           {"request_id": ids["request_id"]}, sender))
                require(status.get("request_id") == ids["request_id"]
                        and str(status.get("status", "")).lower() == "succeeded"
                        and status.get("result") == ids["answer"], "business status changed after EOF")
            bad = Proxy(options.proxy, endpoint, invalid_path)
            bad.send({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": INIT})
            try:
                failure = json.loads(next_line(bad.lines, "proxy authentication failure"))
            except (ValueError, UnicodeDecodeError):
                raise RuntimeError("invalid authentication failure JSON") from None
            require(failure.get("jsonrpc") == "2.0" and failure.get("id") == 1
                    and failure.get("error", {}).get("code") == -32001,
                    "proxy authentication failure missing")
            try:
                bad.child.wait(timeout=TIMEOUT)
            except subprocess.TimeoutExpired:
                raise RuntimeError("proxy did not reject invalid credentials") from None
            require(bad.child.returncode != 0, "proxy accepted invalid credentials")
            require(next_line_or_eof(bad.lines) is None, "unexpected invalid-auth stdout")
            missing = subprocess.Popen([options.proxy], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=subprocess.DEVNULL, env=environment(MAYHEM_MCP_URL=endpoint))
            try:
                output, _ = missing.communicate(timeout=TIMEOUT)
            except subprocess.TimeoutExpired:
                raise RuntimeError("missing-token proxy did not exit") from None
            require(missing.returncode != 0 and output == b"", "missing-token proxy was not rejected cleanly")
            require(core.poll() is None and health(address) == before, "core changed after auth failure")
            if cancellation_probe:
                if not options.full:
                    cancellation_evidence = cancellation_probe()
                require(core.poll() is None and health(address) == before, "core changed after cancellation")
            return {"mode": "full" if options.full else "transport", "discovery_tool_count": len(direct.get("tools", [])),
                    "auth_rejected": True, "pure_json_stdout": True, "core_unchanged_after_eof": True,
                    "protocol_version": VERSION, "cancellation_checked": options.cancellation,
                    "cancellation": cancellation_evidence, **ids}
        finally:
            stop(missing)
            stop(bad.child if bad else None)
            stop(proxy.child if proxy else None)
            stop(core)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for name in ("core", "migration", "proxy"):
        parser.add_argument("--" + name, required=True, help="path to the real " + name + " executable")
    parser.add_argument("--full", action="store_true", help="also run task39 business roundtrip")
    parser.add_argument("--cancellation", action="store_true", help="run the independent cancellation fixture")
    options = parser.parse_args()
    try:
        print(json.dumps(run(options), sort_keys=True))
    except (RuntimeError, OSError, ValueError, KeyError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        # Do not expose command environment, raw child output, paths or secrets.
        print(json.dumps({"status": "failed", "reason": str(error) if isinstance(error, RuntimeError) else type(error).__name__}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
