import asyncio
import base64
import gzip
import logging

from tornado.iostream import StreamClosedError

from client.async_ws_client import AsyncWebsocketClient
from http_server.json_request_handler import JsonRequestHandler

HOP_BY_HOP = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade"
}


class ForwardDirect(JsonRequestHandler):

    async def _get(self, path):
        await self.passthrough(path)

    async def _post(self, path):
        await self.passthrough(path)

    async def passthrough(self, path: str):
        # --- Build the raw upstream request from the incoming Tornado request ---
        # Use the same method, path, version; copy headers (but set/override Host).
        # IMPORTANT: prefer "Connection: close" so EOF marks end-of-response (simpler).
        lines = [
            f"{self.request.method} /{path} HTTP/{self.request.version}"
        ]
        # Clone incoming headers except hop-by-hop & with Connection: close
        for name, value in self.request.headers.get_all():
            lname = name.lower()
            if lname in HOP_BY_HOP:
                continue
            # Upstream Host must be the upstream host:port; set it explicitly below
            if lname == "host":
                continue
            lines.append(f"{name}: {value}")

        raw_headers = "".join(
            f"{k}: {v}\r\n" for k, v in self.request.headers.get_all()
        )
        raw_http = (
                       f"{self.request.method} /{path} {self.request.version}\r\n"
                       f"{raw_headers}\r\n"
                   ).encode("utf-8") + self.request.body

        logging.error(raw_http)

        reader, writer = await asyncio.open_connection("mcpme_test", 3000)

        writer.write(raw_http)
        await writer.drain()

        logging.error("iterating")

        try:
            # --- Read & parse the upstream status line + headers ---
            # Read until the blank line that ends headers
            raw_header_block = await reader.readuntil(b"\r\n\r\n")
            header_text = raw_header_block.decode("latin-1")
            header_lines = header_text.split("\r\n")
            status_line = header_lines[0]  # e.g. "HTTP/1.1 200 OK"

            # Parse status line
            try:
                _http, status_code_str, reason = status_line.split(" ", 2)
                status_code = int(status_code_str)
            except ValueError:
                # Some servers omit reason; be forgiving
                parts = status_line.split(" ", 2)
                status_code = int(parts[1]) if len(parts) > 1 else 502
                reason = parts[2] if len(parts) > 2 else "Upstream Error"
                logging.exception("Error parsing upstream status line")

            logging.error(f"status_code {status_code} reason {reason}")

            # Parse headers (support duplicates)
            headers_multi = {}  # name(lower)->list of values
            for line in header_lines[1:]:
                if not line:
                    continue
                if ":" not in line:
                    # skip malformed continuation lines
                    continue
                name, value = line.split(":", 1)
                lname = name.strip().lower()
                if lname in HOP_BY_HOP:
                    continue
                headers_multi.setdefault(lname, []).append(value.lstrip())

            # --- Set downstream status and headers in Tornado ---
            self.set_status(status_code, reason)
            for lname, values in headers_multi.items():
                # Use original casing for cosmetic? Tornado normalizes anyway
                # Prefer add_header for multi-valued headers
                header_name = "-".join([p.capitalize() for p in lname.split("-")])
                first, *rest = values
                self.set_header(header_name, first)
                for v in rest:
                    self.add_header(header_name, v)

            # If upstream used chunked TE, we will de-chunk and stream the body.
            # Don't set Content-Length here; Tornado will chunk to client as needed.

            # --- Stream the body according to headers ---
            transfer_encoding = ",".join(headers_multi.get("transfer-encoding", [])).lower()
            content_length = headers_multi.get("content-length", [None])[0]
            is_chunked = "chunked" in transfer_encoding

            if is_chunked:
                # De-chunk upstream and stream raw body bytes to client
                while True:
                    size_line = await reader.readline()
                    if not size_line:
                        break  # unexpected EOF
                    # chunk-size may have extensions: "<hex>;<ext...>"
                    size_str = size_line.split(b";", 1)[0].strip()
                    try:
                        size = int(size_str, 16)
                    except ValueError:
                        logging.exception("Error parsing chunk size")
                        break
                    if size == 0:
                        # Consume the trailing CRLF after zero chunk
                        await reader.readexactly(2)  # \r\n
                        # Optionally: read trailer headers until blank line, then stop
                        # Trailers end with an empty line \r\n
                        # We'll consume them and ignore (they're hop-by-hop anyway)
                        trailers = b""
                        # Peek/read until \r\n\r\n or no more data quickly
                        # Try non-blocking best-effort:
                        try:
                            # readuntil will block; instead we read lines until blank
                            while True:
                                line = await reader.readline()
                                if line in (b"", b"\r\n"):
                                    break
                                trailers += line
                        except Exception:
                            logging.exception("Error reading trailers")
                            pass
                        break

                    data = await reader.readexactly(size)
                    await reader.readexactly(2)  # CRLF after chunk
                    # Write to Tornado client
                    self.write(data)
                    try:
                        await self.flush()
                    except StreamClosedError:
                        logging.exception("Error writing chunk to client")
                        break

            elif content_length is not None:
                remaining = int(content_length)
                while remaining > 0:
                    chunk = await reader.read(min(64 * 1024, remaining))
                    if not chunk:
                        break
                    remaining -= len(chunk)
                    self.write(chunk)
                    try:
                        await self.flush()
                    except StreamClosedError:
                        logging.exception("Error writing chunk to client")
                        break
            else:
                # Unknown length: stream until EOF
                while True:
                    chunk = await reader.read(64 * 1024)
                    if not chunk:
                        break
                    self.write(chunk)
                    try:
                        await self.flush()
                    except StreamClosedError:
                        logging.exception("Error writing chunk to client")
                        break

        except:
            logging.exception("Error in upstream response")

        finally:
            # Close upstream socket
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                logging.exception("Error closing upstream socket")
                pass

        # Finish the Tornado response (sends final chunk if needed)
        if not self._finished:
            self.finish()
