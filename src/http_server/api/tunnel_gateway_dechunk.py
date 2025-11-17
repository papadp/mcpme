import asyncio
import base64
import gzip
import logging

from client.async_ws_client import AsyncWebsocketClient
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
    """Incrementally parse an HTTP/1.x response and yield body bytes."""
    def __init__(self):
        self.buf = bytearray()
        self.headers_parsed = False
        self.status_code = 502
        self.reason = "Bad Gateway"
        self.version = "HTTP/1.1"
        self.headers_multi = {}  # lower-name -> [values]
        self.mode = None         # "chunked" | "clen" | "eof"
        self._remaining = None   # for Content-Length
        # chunked parsing state
        self._chunk_left = 0
        self._reading_size = True
        self._done = False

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
        # Parse status line: "HTTP/1.1 200 OK"
        parts = status_line.split(" ", 2)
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

        # Decide body mode
        transfer = ",".join(self.headers_multi.get("transfer-encoding", [])).lower()
        clen = self.headers_multi.get("content-length", [None])[0]
        if "chunked" in transfer:
            self.mode = "chunked"
            self._reading_size = True
            self._chunk_left = 0
        elif clen is not None:
            try:
                self._remaining = int(clen)
            except ValueError:
                self._remaining = None
                self.mode = "eof"
            else:
                self.mode = "clen"
        else:
            self.mode = "eof"

    def feed(self, data: bytes):
        """
        Feed new bytes. Returns (headers_ready_now, body_chunks, done).
        - headers_ready_now: True once, when headers become available
        - body_chunks: list[bytes] to forward
        - done: True when full response body finished
        """
        if self._done:
            return (False, [], True)

        self.buf.extend(data)
        headers_ready_now = False
        out_chunks = []

        # 1) Parse headers if needed
        if not self.headers_parsed:
            idx = self.buf.find(b"\r\n\r\n")
            used = 4
            lf_only = False
            if idx == -1:
                idx = self.buf.find(b"\n\n")
                if idx != -1:
                    used = 2
                    lf_only = True

            if idx == -1:
                return (False, [], False)

            header_block = bytes(self.buf[:idx + used])  # include delimiter we matched
            del self.buf[:idx + used]

            if lf_only:
                # We matched LF-only. Rebuild a clean CRLF-normalized header block.
                # Split on LF-only, then join with CRLF so _parse_headers_block (which splits on CRLF) works.
                lines = header_block[:-2].split(b"\n")  # drop the final "\n\n"
                block_norm = b"\r\n".join(lines) + b"\r\n\r\n"
            else:
                # Already CRLF; don't touch it (avoid creating \r\r\n).
                block_norm = header_block

            # Drop the CRLFCRLF before parsing (the helper expects just lines)
            status_line, hdrs = self._parse_headers_block(block_norm[:-4])
            self._commit_headers(status_line, hdrs)
            self.headers_parsed = True
            headers_ready_now = True

        # 2) Parse body as far as possible
        if self.mode == "clen":
            while self._remaining and self.buf:
                take = min(len(self.buf), self._remaining)
                out_chunks.append(bytes(self.buf[:take]))
                del self.buf[:take]
                self._remaining -= take
            if self._remaining == 0:
                self._done = True

        elif self.mode == "eof":
            if self.buf:
                out_chunks.append(bytes(self.buf))
                self.buf.clear()
            # not done until upstream closes / end_stream indicates end

        elif self.mode == "chunked":
            # de-chunk incrementally
            while True:
                if self._reading_size:
                    # need a complete size line
                    nl = self.buf.find(b"\r\n")
                    if nl == -1:
                        break
                    size_line = bytes(self.buf[:nl])
                    del self.buf[:nl+2]
                    # chunk size may have extensions: "<hex>;<ext>"
                    size_str = size_line.split(b";", 1)[0].strip()
                    try:
                        size = int(size_str, 16)
                    except ValueError:
                        # malformed; bail
                        self._done = True
                        break
                    self._chunk_left = size
                    self._reading_size = False
                    if size == 0:
                        # swallow trailer headers (if any) until blank line, then mark done
                        while True:
                            nl = self.buf.find(b"\r\n")
                            if nl == -1:
                                break  # wait for more bytes
                            line = bytes(self.buf[:nl])
                            del self.buf[:nl + 2]
                            if line == b"":  # blank line terminates trailers
                                self._done = True
                                break
                        break

                if not self._reading_size:
                    if len(self.buf) < self._chunk_left + 2:
                        # wait for the rest of this chunk + CRLF
                        break
                    if self._chunk_left:
                        out_chunks.append(bytes(self.buf[:self._chunk_left]))
                        del self.buf[:self._chunk_left]
                    # consume trailing CRLF
                    if self.buf[:2] == b"\r\n":
                        del self.buf[:2]
                    self._reading_size = True
                    self._chunk_left = 0

        return (headers_ready_now, out_chunks, self._done)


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

        rel_path = path.lstrip("/")
        if self.request.query:
            rel_path = f"{rel_path}?{self.request.query}"
        request_line = f"{self.request.method} /{rel_path} HTTP/1.1"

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

        async with AsyncWebsocketClient(address="ws://tunnel_server:3000") as client:
            loop = asyncio.get_running_loop()
            done_fut = loop.create_future()

            async def handle_incoming_response(_client, message):
                nonlocal saw_any_bytes
                logging.error("handle_incoming_response")
                if message["request_id"] != request_id:
                    return

                try:
                    data = gzip.decompress(base64.b64decode(message["data"]["request_data"]))
                    saw_any_bytes = True
                    logging.error(f"http data {data}")

                except Exception:
                    logging.exception("decode error")
                    if not done_fut.done():
                        done_fut.set_result(False)
                    return

                headers_ready_now, body_chunks, resp_done = parser.feed(data)

                if headers_ready_now:
                    self._apply_upstream_headers_once(parser)

                if body_chunks:
                    for chunk in body_chunks:
                        try:
                            self.write(chunk)
                            await self.flush()
                        except StreamClosedError:
                            if not done_fut.done():
                                done_fut.set_result(False)
                            return

                if resp_done and not done_fut.done():
                    done_fut.set_result(True)

            async def handle_end_stream(_client, message):
                if message["request_id"] != request_id:
                    return

                # Final attempt to parse with whatever is buffered
                _hdr_now, _chunks, _resp_done = parser.feed(b"")

                if parser.headers_parsed:
                    self._apply_upstream_headers_once(parser)
                else:
                    # If we saw bytes but couldn't parse headers, try an LF-only shim:
                    if saw_any_bytes and not parser.headers_parsed:
                        # Inject a delimiter if buffer likely contains only headers without terminator.
                        # Conservative: only do this if buffer has no binary-looking bytes.
                        try:
                            buf_sample = bytes(parser.buf)
                            if b"\r\n" not in buf_sample and b"\n" in buf_sample:
                                # Try splitting on LF-only
                                parts = buf_sample.split(b"\n\n", 1)
                                if len(parts) == 2:
                                    # Re-feed as if headers were properly delimited.
                                    parser.buf.clear()
                                    # Recompose as CRLFCRLF
                                    refeed = parts[0].replace(b"\n", b"\r\n") + b"\r\n\r\n" + parts[1]
                                    _hdr_now, _chunks, _resp_done = parser.feed(refeed)
                                    if parser.headers_parsed:
                                        self._apply_upstream_headers_once(parser)
                        except Exception:
                            logging.exception("LF-only header recovery failed")

                    if not parser.headers_parsed:
                        # We truly never got usable headers: return 502
                        logging.error("end_stream with no upstream headers parsed (bytes_seen=%s)", saw_any_bytes)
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
