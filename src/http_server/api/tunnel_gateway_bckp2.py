import asyncio
import base64
import gzip
import logging

from client.async_ws_client import AsyncWebsocketClient
from http_server.json_request_handler import JsonRequestHandler


class TunnelGateway(JsonRequestHandler):

    async def _get(self, path):
        await self.passthrough(path)

    async def _post(self, path):
        await self.passthrough(path)

    async def passthrough(self, path):
        logging.error("GIVEN JSON %s", self.json_data)
        logging.error(path)

        logging.error(self.request.body)

        raw_headers = "".join(
            f"{k}: {v}\r\n" for k, v in self.request.headers.get_all()
        )
        raw_http = (
                       f"{self.request.method} /{path} {self.request.version}\r\n"
                       f"{raw_headers}\r\n"
                   ).encode("utf-8") + self.request.body

        logging.error(raw_http)
        encoded = base64.b64encode(gzip.compress(raw_http)).decode()

        async with AsyncWebsocketClient(address="ws://tunnel_server:3000") as client:
            loop = asyncio.get_running_loop()
            got_end_fut = loop.create_future()

            self.set_header("Content-Type", "text/plain; charset=utf-8")

            # Don't set Content-Length → allows streaming/chunked

            async def handle_incoming_response(client: AsyncWebsocketClient, message):
                compressed_response_data = message["data"]["request_data"]
                response_data = gzip.decompress(base64.b64decode(compressed_response_data))

                logging.error(f"http response data chunk {response_data}")
                # response_data should be bytes; Tornado is fine with that.
                self.write(response_data)
                await self.flush()  # push this chunk to the HTTP client

            async def handle_end_stream(client: AsyncWebsocketClient, message):
                logging.error("CLOSING STREAM/API -> handle_end_stream")
                if not got_end_fut.done():
                    got_end_fut.set_result(True)  # signal that we're done

            client.add_cmd_handler("incoming_response", handle_incoming_response)
            client.add_cmd_handler("end_stream", handle_end_stream)

            await client.send_message(
                {
                    "cmd": "forward_request",
                    "data": {
                        "request_data": encoded,
                    },
                }
            )

            try:
                await got_end_fut
            except asyncio.CancelledError:
                # Client disconnected mid-stream, or handler cancelled
                logging.warning("HTTP client disconnected during stream")
            finally:
                logging.error("CLOSING STREAM/API - DONE")
                # No explicit self.finish() needed; Tornado will finish when handler exits.

        # self.set_status(200)
        # self.write(
        #     {
        #         "OK": "OK",
        #     }
        # )