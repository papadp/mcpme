#!/usr/bin/env python3
"""
MCP stdio → Streamable HTTP-style bridge (single JSON response + notifications).

Config shape:

{
  "port": 8080,               # optional, default 8080
  "mcpServers": {
    "fetch": {
      "command": "uvx",
      "args": ["mcp-server-fetch"],
      "description": "HTTP/HTTPS content fetcher"
    },
    "chrome-devtools-headful": {
      "command": "npx",
      "args": [
        "chrome-devtools-mcp@latest",
        "--headless=false",
        "--isolated=false",
        "--browserUrl=http://127.0.0.1:9222",
        "--logFile=/home/user/mcp-debug.log",
        "--viewport=1280x800"
      ]
    },
    "playwright-headful": {
      "command": "npx",
      "args": [
        "@playwright/mcp@latest",
        "--browser=chrome",
        "--no-sandbox",
        "--viewport-size=1280x800",
        "--cdp-endpoint=http://127.0.0.1:9222/"
      ],
      "env": {
        "DISPLAY": ":99"
      }
    }
  }
}

HTTP interface:

  GET  /servers
    -> { "servers": { "<name>": { "description": str | null } } }

  POST /mcp/<serverName>
    Body: JSON-RPC *request* (has "id")
      -> JSON-RPC response (single JSON object)

    Body: JSON-RPC *notification* (no "id")
      -> 204 No Content (forwarded to stdio, no wait)
"""

import json
import os
import sys
import threading
import queue
import subprocess
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, unquote
from typing import Dict, Any, Optional

CONFIG_DEFAULT_NAME = "mcp_servers.config.json"

JsonValue = Any


class PendingRequest:
    def __init__(self) -> None:
        self.queue: "queue.Queue[JsonValue]" = queue.Queue(maxsize=1)


class McpStdioServer:
    """
    Wraps a single MCP stdio server subprocess.

    Protocol assumptions:
    - Each MCP message is a single line of JSON on stdout (no embedded newlines).
    - Requests/notifications sent to stdin as JSON line + "\\n".
    - Responses contain an "id" matching the request.
    """

    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        self.name = name
        self.command: str = config["command"]
        self.args = config.get("args", [])
        self.cwd = config.get("cwd", None)
        self.env = config.get("env", {})
        self.description: Optional[str] = config.get("description")

        self._proc: Optional[subprocess.Popen[str]] = None
        self._stdout_thread: Optional[threading.Thread] = None
        self._stderr_thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._pending: Dict[str, PendingRequest] = {}
        self._stopping = False

    # ---------- process management ----------

    def _ensure_started(self) -> None:
        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                return

            cwd = os.path.abspath(self.cwd) if self.cwd else None
            env = os.environ.copy()
            env.update(self.env)

            cmd = [self.command] + self.args
            print(f"[{self.name}] Spawning MCP stdio server: {' '.join(cmd)} (cwd={cwd})")

            self._proc = subprocess.Popen(
                cmd,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=cwd,
                env=env,
                text=True,
                bufsize=1,  # line-buffered
            )
            self._stopping = False

            # Start reader threads
            self._stdout_thread = threading.Thread(
                target=self._stdout_loop, name=f"{self.name}-stdout", daemon=True
            )
            self._stderr_thread = threading.Thread(
                target=self._stderr_loop, name=f"{self.name}-stderr", daemon=True
            )
            self._stdout_thread.start()
            self._stderr_thread.start()

            # Start watcher thread to handle unexpected exit
            threading.Thread(
                target=self._watch_process_exit,
                name=f"{self.name}-watch",
                daemon=True,
            ).start()

    def _watch_process_exit(self) -> None:
        if self._proc is None:
            return
        self._proc.wait()
        code = self._proc.returncode
        print(f"[{self.name}] MCP server exited with code {code}")
        # Fail all pending requests
        if not self._stopping:
            err = RuntimeError(
                f'MCP server "{self.name}" exited unexpectedly with code {code}'
            )
            with self._lock:
                for req_id, pending in list(self._pending.items()):
                    pending.queue.put({"_bridge_error": str(err)})
                    del self._pending[req_id]

    def _stdout_loop(self) -> None:
        assert self._proc is not None and self._proc.stdout is not None
        for line in self._proc.stdout:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception as e:
                print(
                    f"[{self.name}] Failed to parse JSON from stdout: {line!r}: {e}",
                    file=sys.stderr,
                )
                continue
            self._handle_message_from_server(msg)

    def _stderr_loop(self) -> None:
        assert self._proc is not None and self._proc.stderr is not None
        for line in self._proc.stderr:
            sys.stderr.write(f"[{self.name} stderr] {line}")

    def _handle_message_from_server(self, msg: JsonValue) -> None:
        """
        Route responses back to the waiting HTTP requests by id.
        Any message with an "id" matching a pending request is returned to that caller.
        Other unsolicited messages are just logged.
        """
        msg_id = msg.get("id") if isinstance(msg, dict) else None
        if msg_id is None:
            print(f"[{self.name}] Unsolicited MCP message: {msg}")
            return

        req_id = str(msg_id)
        with self._lock:
            pending = self._pending.get(req_id)

        if pending is not None:
            pending.queue.put(msg)
        else:
            print(f"[{self.name}] Received response for unknown id {req_id}: {msg}")

    # ---------- public API ----------

    def _write_line(self, message: JsonValue) -> None:
        """
        Low-level: write a single JSON line to the server's stdin.
        """
        self._ensure_started()
        with self._lock:
            if self._proc is None or self._proc.stdin is None or self._proc.poll() is not None:
                raise RuntimeError(f'MCP server "{self.name}" is not running')
            payload = json.dumps(message)
            self._proc.stdin.write(payload + "\n")
            self._proc.stdin.flush()

    def send_notification(self, message: JsonValue) -> None:
        """
        Send a JSON-RPC notification (no 'id', no response awaited).
        """
        if not isinstance(message, dict):
            raise ValueError("Notification must be a JSON object")
        if "id" in message:
            # sanity check: this is meant for no-id messages
            raise ValueError("Notification must NOT contain an 'id' field")
        self._write_line(message)

    def send_request(self, request: JsonValue, timeout: float = 60.0) -> JsonValue:
        """
        Send a JSON-RPC request (with 'id') to the MCP server and wait for the response.
        """
        if not isinstance(request, dict) or "id" not in request:
            raise ValueError("JSON-RPC request must be an object with an 'id' field")

        req_id = str(request["id"])
        self._ensure_started()

        with self._lock:
            if self._proc is None or self._proc.stdin is None or self._proc.poll() is not None:
                raise RuntimeError(f'MCP server "{self.name}" is not running')
            if req_id in self._pending:
                raise RuntimeError(
                    f"Request id {req_id} is already pending for server {self.name}"
                )
            pending = PendingRequest()
            self._pending[req_id] = pending
            payload = json.dumps(request)
            self._proc.stdin.write(payload + "\n")
            self._proc.stdin.flush()

        # Wait for response on queue
        try:
            msg = pending.queue.get(timeout=timeout)
        except queue.Empty:
            with self._lock:
                self._pending.pop(req_id, None)
            raise TimeoutError(f"Timeout waiting for response from server {self.name}")

        with self._lock:
            self._pending.pop(req_id, None)

        if isinstance(msg, dict) and "_bridge_error" in msg:
            raise RuntimeError(msg["_bridge_error"])

        return msg

    def shutdown(self) -> None:
        """
        Stop the underlying process and fail any pending requests.
        """
        self._stopping = True
        with self._lock:
            proc = self._proc

        if proc is not None and proc.poll() is None:
            print(f"[{self.name}] Shutting down MCP server...")
            try:
                proc.terminate()
                try:
                    proc.wait(timeout=5.0)
                except subprocess.TimeoutExpired:
                    print(f"[{self.name}] MCP server did not exit, killing...")
                    proc.kill()
            except Exception as e:
                print(f"[{self.name}] Error while terminating process: {e}", file=sys.stderr)

        with self._lock:
            self._proc = None
            for req_id, pending in self._pending.items():
                pending.queue.put({"_bridge_error": "Bridge shutting down"})
            self._pending.clear()


class McpBridge:
    """
    Manages multiple McpStdioServer instances, loaded from a JSON config file.
    """

    def __init__(self, config_path: str) -> None:
        self.config_path = os.path.abspath(config_path)
        if not os.path.exists(self.config_path):
            raise FileNotFoundError(f"Config file not found: {self.config_path}")

        with open(self.config_path, "r", encoding="utf-8") as f:
            cfg = json.load(f)

        if not isinstance(cfg, dict):
            raise ValueError("Invalid config: top-level JSON must be an object")

        self.port: int = int(cfg.get("port", 8080))

        # Prefer "mcpServers", but also support legacy "servers"
        servers_cfg = cfg.get("mcpServers") or cfg.get("servers")
        if not isinstance(servers_cfg, dict):
            raise ValueError(
                "Invalid config: 'mcpServers' (or legacy 'servers') object is required"
            )

        self._servers: Dict[str, McpStdioServer] = {}
        for name, server_cfg in servers_cfg.items():
            if not isinstance(server_cfg, dict):
                raise ValueError(f"Invalid server config for '{name}' (must be object)")
            if "command" not in server_cfg:
                raise ValueError(f"Server '{name}' is missing required 'command'")
            self._servers[name] = McpStdioServer(name, server_cfg)

        print(
            f"Loaded {len(self._servers)} MCP stdio server configurations from {self.config_path}"
        )

    def list_server_info(self) -> Dict[str, Dict[str, Optional[str]]]:
        """
        Return mapping:
            { name: { "description": str | None } }
        """
        return {
            name: {"description": srv.description}
            for name, srv in self._servers.items()
        }

    def get_server(self, name: str) -> Optional[McpStdioServer]:
        return self._servers.get(name)

    def shutdown_all(self) -> None:
        for server in self._servers.values():
            server.shutdown()


# Global bridge instance (set in main())
BRIDGE: Optional[McpBridge] = None


class McpHttpHandler(BaseHTTPRequestHandler):
    server_version = "McpHttpBridge/1.0"

    # ---- helpers ----

    def _set_cors_headers(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header(
            "Access-Control-Allow-Methods",
            "OPTIONS, GET, POST, HEAD",
        )
        self.send_header(
            "Access-Control-Allow-Headers",
            "Content-Type, Authorization, Accept",
        )

    def _read_body(self) -> str:
        length_str = self.headers.get("Content-Length")
        if not length_str:
            return ""
        try:
            length = int(length_str)
        except ValueError:
            return ""
        body_bytes = self.rfile.read(length)
        return body_bytes.decode("utf-8")

    def _send_json(self, status: int, payload: JsonValue) -> None:
        body = json.dumps(payload)
        self.send_response(status)
        self._set_cors_headers()
        self.send_header("Content-Type", "application/json")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body.encode("utf-8"))))
        self.end_headers()
        self.wfile.write(body.encode("utf-8"))

    # ---- HTTP methods ----

    def do_OPTIONS(self) -> None:  # noqa: N802
        self.send_response(204)
        self._set_cors_headers()
        self.end_headers()

    def do_GET(self) -> None:  # noqa: N802
        global BRIDGE
        if BRIDGE is None:
            self._send_json(500, {"error": "Bridge not initialized"})
            return

        parsed = urlparse(self.path)
        path = parsed.path or "/"

        if path == "/servers":
            servers = BRIDGE.list_server_info()
            self._send_json(200, {"servers": servers})
            return

        self._send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:  # noqa: N802
        global BRIDGE
        if BRIDGE is None:
            self._send_json(500, {"error": "Bridge not initialized"})
            return

        parsed = urlparse(self.path)
        path = parsed.path or "/"

        # Route: /mcp/<serverName>
        if path.startswith("/mcp/"):
            server_name = unquote(path[len("/mcp/") :])
            if not server_name:
                self._send_json(400, {"error": "Missing server name in path"})
                return

            server = BRIDGE.get_server(server_name)
            if server is None:
                self._send_json(404, {"error": f"Unknown MCP server: {server_name}"})
                return

            raw_body = self._read_body()
            if not raw_body:
                self._send_json(400, {"error": "Empty request body"})
                return

            try:
                req_json = json.loads(raw_body)
            except json.JSONDecodeError:
                self._send_json(400, {"error": "Invalid JSON in request body"})
                return

            # If there's no "id", treat it as a JSON-RPC notification:
            # forward to stdio, don't wait, and return 204.
            if isinstance(req_json, dict) and "id" not in req_json:
                try:
                    server.send_notification(req_json)
                except Exception as e:
                    print(
                        f"[bridge] Error sending notification to MCP server {server_name}: {e}",
                        file=sys.stderr,
                    )
                    self._send_json(
                        502,
                        {
                            "error": f"Failed to send notification to MCP server '{server_name}'",
                            "details": str(e),
                        },
                    )
                    return

                # No body, just acknowledge
                self.send_response(204)
                self._set_cors_headers()
                self.end_headers()
                return

            # Otherwise, expect a proper JSON-RPC request with 'id'
            try:
                response = server.send_request(req_json)
                self._send_json(200, response)
            except TimeoutError as e:
                self._send_json(
                    504,
                    {"error": "Timeout talking to MCP server", "details": str(e)},
                )
            except Exception as e:
                print(
                    f"[bridge] Error forwarding to MCP server {server_name}: {e}",
                    file=sys.stderr,
                )
                self._send_json(
                    502,
                    {
                        "error": f"Failed to talk to MCP server '{server_name}'",
                        "details": str(e),
                    },
                )
            return

        self._send_json(404, {"error": "Not found"})


def main() -> None:
    global BRIDGE

    if len(sys.argv) > 1:
        config_path = sys.argv[1]
    else:
        config_path = os.path.join(os.getcwd(), CONFIG_DEFAULT_NAME)

    try:
        BRIDGE = McpBridge(config_path)
    except Exception as e:
        print(f"Failed to load config: {e}", file=sys.stderr)
        sys.exit(1)

    port = BRIDGE.port
    server_address = ("0.0.0.0", port)
    httpd = ThreadingHTTPServer(server_address, McpHttpHandler)

    print(f"MCP stdio→HTTP bridge listening on http://{server_address[0]}:{server_address[1]}")
    print("Configured MCP stdio servers:")
    for name, info in BRIDGE.list_server_info().items():
        desc = info["description"] or ""
        print(f"  - {name}{'  # ' + desc if desc else ''}")
    print("Endpoints:")
    print("  GET  /servers          – list server names & descriptions")
    print("  POST /mcp/<serverName> – JSON-RPC request/notification → stdio server")

    def shutdown() -> None:
        print("\nShutting down HTTP bridge...")
        httpd.shutdown()
        BRIDGE.shutdown_all()
        print("Bye.")

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        shutdown()


if __name__ == "__main__":
    main()
