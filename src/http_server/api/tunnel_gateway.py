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
            await client.send_message(
                {
                    "cmd": "forward_request",
                    "data": {
                        "request_data": encoded
                    }
                }
            )

            got_response_fut = asyncio.Future()

            async def handle_incoming_response(client: AsyncWebsocketClient, message):
                got_response_fut.done()

                logging.error(f"Received message handle_incoming_request(): {message}")
                compressed_response_data = message['data']['request_data']
                response_data = gzip.decompress(base64.b64decode(compressed_response_data))
                logging.error(f"http data {response_data}")

                stream = self.request.connection.stream
                response = response_data
                await stream.write(response)
                stream.close()

            client.add_cmd_handler("incoming_response", handle_incoming_response)

            logging.error("DONE")
            await got_response_fut

        # self.set_status(200)
        # self.write(
        #     {
        #         "OK": "OK",
        #     }
        # )