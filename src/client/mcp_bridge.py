#!/usr/bin/env python3
"""
Fully async MCP stdio → Streamable HTTP-style bridge.
- Uses aiohttp
- Fully asyncio-based subprocess management
- Supports notifications (no "id") → 204
- Supports requests (with "id") → JSON response
- Reads your `mcpServers` config structure
"""

import asyncio
import json
import os
import sys
from typing import Any, Dict, Optional

from aiohttp import web


CONFIG_DEFAULT_NAME = "mcp_servers.config.json"
JsonValue = Any


# ============================================================
# MCP Server (async subprocess wrapper)
# ============================================================

class AsyncMcpStdioServer:
    def __init__(self, name: str, config: Dict[str, Any]) -> None:
        self.name = name
        self.command: str = config["command"]
        self.args = config.get("args", [])
        self.cwd = config.get("cwd")
        self.env = config.get("env", {})
        self.description: Optional[str] = config.get("description")

        self._proc: Optional[asyncio.subprocess.Process] = None
        self._stdout_task: Optional[asyncio.Task] = None
        self._stderr_task: Optional[asyncio.Task] = None
        self._watch_task: Optional[asyncio.Task] = None

        self._pending: Dict[str, asyncio.Future] = {}
        self._lock = asyncio.Lock()
        self._stopping = False

    # --------------------------------------------------------

    async def _ensure_started(self) -> None:
        async with self._lock:
            if self._proc and self._proc.returncode is None:
                return

            cwd = os.path.abspath(self.cwd) if self.cwd else None
            env = os.environ.copy()
            env.update(self.env)

            cmd = [self.command] + self.args
            print(f"[{self.name}] Starting MCP server: {' '.join(cmd)}")

            self._proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=cwd,
                env=env,
            )
            self._stopping = False

            loop = asyncio.get_running_loop()
            self._stdout_task = loop.create_task(self._stdout_loop())
            self._stderr_task = loop.create_task(self._stderr_loop())
            self._watch_task = loop.create_task(self._watch_process_exit())

    # --------------------------------------------------------

    async def _watch_process_exit(self):
        await self._proc.wait()
        code = self._proc.returncode
        print(f"[{self.name}] MCP server exited with code {code}")

        if not self._stopping:
            err = RuntimeError(f"MCP server '{self.name}' exited unexpectedly: {code}")
            async with self._lock:
                for rid, fut in list(self._pending.items()):
                    if not fut.done():
                        fut.set_exception(err)
                self._pending.clear()

    # --------------------------------------------------------

    async def _stdout_loop(self):
        assert self._proc and self._proc.stdout
        while True:
            line = await self._proc.stdout.readline()
            if not line:
                break

            text = line.decode().strip()
            if not text:
                continue

            try:
                msg = json.loads(text)
            except Exception as e:
                print(f"[{self.name}] Bad JSON: {text} ({e})")
                continue

            await self._handle_message_from_server(msg)

    async def _stderr_loop(self):
        assert self._proc and self._proc.stderr
        while True:
            line = await self._proc.stderr.readline()
            if not line:
                break
            sys.stderr.write(f"[{self.name} stderr] {line.decode(errors='replace')}")

    # --------------------------------------------------------

    async def _handle_message_from_server(self, msg: JsonValue):
        msg_id = msg.get("id") if isinstance(msg, dict) else None

        if msg_id is None:
            print(f"[{self.name}] Unsolicited message: {msg}")
            return

        rid = str(msg_id)
        async with self._lock:
            fut = self._pending.get(rid)

        if fut and not fut.done():
            fut.set_result(msg)
        else:
            print(f"[{self.name}] Unknown id {rid}: {msg}")

    # --------------------------------------------------------
    # Public API
    # --------------------------------------------------------

    async def _write_line(self, message: JsonValue):
        await self._ensure_started()
        assert self._proc and self._proc.stdin
        self._proc.stdin.write((json.dumps(message) + "\n").encode())
        await self._proc.stdin.drain()

    async def send_notification(self, message: JsonValue):
        if "id" in message:
            raise ValueError("Notification must NOT contain 'id'.")
        await self._write_line(message)

    async def send_request(self, request: JsonValue, timeout: float = 60.0):
        if "id" not in request:
            raise ValueError("Request MUST contain 'id'.")

        rid = str(request["id"])
        await self._ensure_started()

        fut = asyncio.get_running_loop().create_future()
        async with self._lock:
            self._pending[rid] = fut

        await self._write_line(request)

        try:
            return await asyncio.wait_for(fut, timeout=timeout)
        finally:
            async with self._lock:
                self._pending.pop(rid, None)

    async def shutdown(self):
        self._stopping = True

        async with self._lock:
            proc = self._proc

        if proc and proc.returncode is None:
            print(f"[{self.name}] Shutting down...")
            proc.terminate()
            try:
                await asyncio.wait_for(proc.wait(), 5.0)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()

        # Fail pending
        async with self._lock:
            for rid, fut in self._pending.items():
                if not fut.done():
                    fut.set_exception(RuntimeError("Bridge shutting down"))
            self._pending.clear()


# ============================================================
# Bridge
# ============================================================

class AsyncMcpBridge:
    def __init__(self, config_path: str):
        path = os.path.abspath(config_path)
        if not os.path.exists(path):
            raise FileNotFoundError(path)

        with open(path) as f:
            cfg = json.load(f)

        self.port = int(cfg.get("port", 8080))
        servers_cfg = cfg.get("mcpServers") or cfg.get("servers")

        if not isinstance(servers_cfg, dict):
            raise ValueError("Config must contain 'mcpServers' object")

        self._servers: Dict[str, AsyncMcpStdioServer] = {
            name: AsyncMcpStdioServer(name, scfg)
            for name, scfg in servers_cfg.items()
        }

    def list_server_info(self):
        return {name: {"description": srv.description} for name, srv in self._servers.items()}

    def get_server(self, name: str):
        return self._servers.get(name)

    async def shutdown_all(self):
        await asyncio.gather(*(srv.shutdown() for srv in self._servers.values()))


# ============================================================
# HTTP layer
# ============================================================

@web.middleware
async def cors_middleware(request, handler):
    if request.method == "OPTIONS":
        resp = web.Response(status=204)
    else:
        resp = await handler(request)

    resp.headers.update({
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "OPTIONS, GET, POST, HEAD",
        "Access-Control-Allow-Headers": "Content-Type, Authorization, Accept",
        "Cache-Control": "no-store",
    })
    return resp


async def handle_get_servers(request: web.Request):
    bridge: AsyncMcpBridge = request.app["bridge"]
    return web.json_response({"servers": bridge.list_server_info()})


async def handle_post_mcp(request: web.Request):
    bridge: AsyncMcpBridge = request.app["bridge"]
    server_name = request.match_info["server_name"]
    server = bridge.get_server(server_name)

    if not server:
        return web.json_response({"error": f"Unknown MCP server: {server_name}"}, status=404)

    try:
        req_json = await request.json()
    except:
        return web.json_response({"error": "Invalid JSON"}, status=400)

    if not isinstance(req_json, dict):
        return web.json_response({"error": "Body must be a JSON object"}, status=400)

    # --------------------
    # Notification
    # --------------------
    if "id" not in req_json:
        try:
            await server.send_notification(req_json)
            return web.Response(status=204)
        except Exception as e:
            return web.json_response(
                {"error": "Failed to send notification", "details": str(e)},
                status=502,
            )

    # --------------------
    # Request
    # --------------------
    try:
        reply = await server.send_request(req_json)
        return web.json_response(reply)
    except asyncio.TimeoutError:
        return web.json_response({"error": "Timeout"}, status=504)
    except Exception as e:
        return web.json_response(
            {"error": "Failed communicating with MCP server", "details": str(e)},
            status=502,
        )


# ============================================================
# Async MAIN
# ============================================================

async def run_mcp_bridge():
    # Determine config path
    config_path = sys.argv[1] if len(sys.argv) > 1 else CONFIG_DEFAULT_NAME

    bridge = AsyncMcpBridge(config_path)

    app = web.Application(middlewares=[cors_middleware])
    app["bridge"] = bridge

    app.router.add_get("/servers", handle_get_servers)
    app.router.add_post("/mcp/{server_name}", handle_post_mcp)
    app.router.add_options("/{tail:.*}", lambda r: web.Response(status=204))

    runner = web.AppRunner(app)
    await runner.setup()

    site = web.TCPSite(runner, host="127.0.0.1", port=bridge.port)
    print(f"Listening on http://127.0.0.1:{bridge.port}")
    print("Configured MCP servers:")
    for name, info in bridge.list_server_info().items():
        print(f"  - {name}  # {info['description'] or ''}")

    await site.start()

    # prevent exit
    try:
        await asyncio.Event().wait()
    except KeyboardInterrupt:
        pass
    finally:
        print("Shutting down bridge...")
        await bridge.shutdown_all()
        await runner.cleanup()
