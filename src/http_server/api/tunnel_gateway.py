from client.async_ws_client import AsyncWebsocketClient
from client_test_config import TestConfig
from db_data_providers.clients.client_object import Client
from db_data_providers.clients.clients_data_provider import ClientsDataProvider
from http_server.json_request_handler import JsonRequestHandler

import asyncio
import base64
import gzip
import logging
from tornado.iostream import StreamClosedError
import uuid

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade"
}

class IncrementalHTTPResponseParser:
    """Parse only HTTP/1.x status line + headers; pass body bytes through raw."""
    def __init__(self):
        self.buf = bytearray()
        self.headers_parsed = False
        self.status_code = 502
        self.reason = "Bad Gateway"
        self.version = "HTTP/1.1"
        self.headers_multi = {}  # lower-name -> [values]

    @staticmethod
    def _parse_headers_block(block: bytes):
        text = block.decode("latin-1")
        lines = text.split("\r\n")
        status_line = lines[0]
        hdrs = []
        for line in lines[1:]:
            if not line:
                continue
            if ":" not in line:
                continue
            name, value = line.split(":", 1)
            hdrs.append((name.strip(), value.lstrip()))
        return status_line, hdrs

    def _commit_headers(self, status_line, hdrs):
        parts = status_line.split(" ", 2)  # "HTTP/1.1 200 OK"
        if parts and parts[0].startswith("HTTP/"):
            self.version = parts[0]
        if len(parts) >= 2:
            try:
                self.status_code = int(parts[1])
            except ValueError:
                self.status_code = 502
        if len(parts) == 3:
            self.reason = parts[2]

        for name, value in hdrs:
            lname = name.lower()
            self.headers_multi.setdefault(lname, []).append(value)

    def feed(self, data: bytes):
        """
        Feed new bytes. Returns (headers_ready_now, body_chunks, done_always_false).
        - headers_ready_now: True once, when headers become available
        - body_chunks: list[bytes] to forward *as-is*
        - done: always False; caller decides end via end_stream.
        """
        self.buf.extend(data)
        headers_ready_now = False
        out_chunks = []

        if not self.headers_parsed:
            idx = self.buf.find(b"\r\n\r\n")
            if idx == -1:
                # need more data
                return (False, [], False)

            header_block = bytes(self.buf[:idx])     # up to but not including CRLFCRLF
            del self.buf[:idx + 4]                   # drop headers + delimiter

            status_line, hdrs = self._parse_headers_block(header_block)
            self._commit_headers(status_line, hdrs)
            self.headers_parsed = True
            headers_ready_now = True

        # Everything left in buffer is raw body bytes (including chunk markers etc.)
        if self.buf:
            out_chunks.append(bytes(self.buf))
            self.buf.clear()

        return (headers_ready_now, out_chunks, False)



class TunnelGateway(JsonRequestHandler):

    async def _get(self, path):
        await self.passthrough(path)

    async def _post(self, path):

        await self.passthrough(path)

    def _apply_upstream_headers_once(self, parser, sent_flag_name="__headers_sent"):
        if getattr(self, sent_flag_name, False):
            return
        # Clear any default content-type from base handler
        try:
            self.clear_header("Content-Type")
        except Exception:
            pass

        self.set_status(parser.status_code, parser.reason)

        ctype = None
        for lname, values in parser.headers_multi.items():
            if lname in HOP_BY_HOP or lname == "content-length":
                continue
            header_name = "-".join(p.capitalize() for p in lname.split("-"))
            v0 = values[0].rstrip("\r")
            self.set_header(header_name, v0)
            for v in values[1:]:
                self.add_header(header_name, v.rstrip("\r"))

            if lname == "content-type":
                ctype = values[0]

        if ctype and ctype.startswith("text/event-stream"):
            self.set_header("X-Accel-Buffering", "no")

        setattr(self, sent_flag_name, True)

    async def passthrough(self, path):
        UPSTREAM_HOST = "mcpme_test"
        UPSTREAM_PORT = 3000
        request_id = str(uuid.uuid4())

        # Authorization check (expects: Authorization: Bearer papad_test_mcp_temp)
        auth_header = self.request.headers.get("Authorization", "")
        expected = "Bearer papad_test_mcp_temp"
        if auth_header != expected:
            logging.warning("Unauthorized request: invalid Authorization header: %s", auth_header)
            self.set_status(401)
            self.write("Unauthorized")
            return

        # Path format: /client_id/key_id/server
        # Example: /papad/af689239-33d8-4c39-9074-291c0b7737aa/fetch
        segments = [seg for seg in path.split("/") if seg]
        if len(segments) < 3:
            logging.warning("Invalid path format: %s", path)
            self.set_status(400)
            self.write("Invalid url")
            return

        client_id = segments[0]
        key_id = segments[1]
        # Support optional extra segments after "server"
        server_path = "/".join(segments[2:])

        client: Client = await ClientsDataProvider.get_client_by_id(client_id)

        if client is None:
            logging.warning("Invalid client_id: %s", client_id)
            self.set_status(400)
            self.write("Invalid url")
            return

        if key_id not in TestConfig.TEST_KEYS:
            logging.warning("Invalid key_id: %s", key_id)
            self.set_status(400)
            self.write("Invalid url")
            return

        logging.error("client_id %s key_id %s server_path %s", client_id, key_id, server_path)

        rel_path = server_path.lstrip("/")
        if self.request.query:
            rel_path = f"{rel_path}?{self.request.query}"
        request_line = f"{self.request.method} /mcp/{rel_path} HTTP/1.1"

        out_hdrs = []
        for name, value in self.request.headers.get_all():
            lname = name.lower()
            if lname in HOP_BY_HOP or lname in ("host", "accept-encoding"):
                continue
            out_hdrs.append(f"{name}: {value}")

        out_hdrs.append(f"Host: {UPSTREAM_HOST}:{UPSTREAM_PORT}")
        out_hdrs.append("Connection: close")
        out_hdrs.append("Accept-Encoding: identity")

        raw_http = (
                (request_line + "\r\n").encode("latin-1") +
                ("\r\n".join(out_hdrs) + "\r\n\r\n").encode("latin-1") +
                self.request.body
        )
        encoded = base64.b64encode(gzip.compress(raw_http)).decode()

        parser = IncrementalHTTPResponseParser()
        saw_any_bytes = False

        async with AsyncWebsocketClient(address="ws://tunnel_server:3000", headers={
            "X-Mcplink-Gateway-Client-Id": client_id,
            "X-Mcplink-Gateway-Key-Id": key_id
        }) as client:
            loop = asyncio.get_running_loop()
            done_fut = loop.create_future()

            parser = IncrementalHTTPResponseParser()

            async def handle_incoming_response(_client, message):
                if message["request_id"] != request_id:
                    return

                try:
                    data = gzip.decompress(base64.b64decode(message["data"]["request_data"]))
                except Exception:
                    logging.exception("decode error")
                    if not done_fut.done():
                        done_fut.set_result(False)
                    return

                headers_ready_now, body_chunks, _resp_done = parser.feed(data)

                if headers_ready_now:
                    self._apply_upstream_headers_once(parser)

                if body_chunks:
                    for chunk in body_chunks:
                        try:
                            # IMPORTANT: this includes upstream chunk-size lines, 0-chunk, etc.
                            self.write(chunk)
                            await self.flush()
                        except StreamClosedError:
                            if not done_fut.done():
                                done_fut.set_result(False)
                            return

            async def handle_end_stream(_client, _message):
                if _message["request_id"] != request_id:
                    return

                # One last feed in case there's leftover bytes in parser.buf
                _hdr_now, body_chunks, _ = parser.feed(b"")
                if body_chunks:
                    for chunk in body_chunks:
                        try:
                            self.write(chunk)
                            await self.flush()
                        except StreamClosedError:
                            pass

                if parser.headers_parsed:
                    self._apply_upstream_headers_once(parser)
                else:
                    logging.error("end_stream with no upstream headers parsed")
                    if not getattr(self, "__headers_sent", False):
                        self.set_status(502, "Bad Gateway")

                if not done_fut.done():
                    done_fut.set_result(True)

            client.add_msg_handler("incoming_response", handle_incoming_response)
            client.add_msg_handler("end_stream", handle_end_stream)

            # Send the request through the tunnel
            await client.send_message({
                "msg": "forward_request",
                "request_id": request_id,
                "data": {
                    "request_data": encoded
                },
            })

            try:
                await done_fut
            finally:
                # Finish the Tornado response
                if not self._finished:
                    self.finish()
