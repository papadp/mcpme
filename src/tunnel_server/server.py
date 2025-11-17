import gzip
import logging

import ujson
import asyncio

from websockets import serve
from websockets.server import ServerConnection

from db_data_providers.api_keys.api_key_object import ApiKey
from tunnel_server.tunnel_client import TunnelClient


class TunnelServer:
    def __init__(self):
        self.active_tunnel_client = None
        self.active_tunnel_client_id = None

        self.forwarded_client = None

    async def run(self):
        loop = asyncio.get_event_loop()
        server_shutdown_future = loop.create_future()

        logging.error("STARTING SERVER")

        async with serve(
                self.handle_client,
                "0.0.0.0", 3000):
            await server_shutdown_future
            logging.error("SHUTDOWN RECEIVED!")

    async def handle_client(self, websocket: ServerConnection):
        try:
            headers = websocket.request.headers

            if 'X-Mcplink-Gateway-Client-Id' in headers and \
                'X-Mcplink-Gateway-Key-Id' in headers:
                client = TunnelClient(websocket)
                client.set_client_id_and_api_key(headers['X-Mcplink-Gateway-Client-Id'], headers['X-Mcplink-Gateway-Key-Id'])

            elif 'Mcplink-Tunnel-Client-Apikey' in headers:
                client = TunnelClient(websocket)

            else:
                logging.error("INVALID HEADERS %s", headers)
                await websocket.close()
                return

            async for message in client.websocket:
                await self.prepare_message_data_and_handle(client, message)

        finally:
            if websocket.id == self.active_tunnel_client:
                self.active_tunnel_client = None
                self.active_tunnel_client_id = None

    async def prepare_message_data_and_handle(self, client: TunnelClient, message_data: bytes):
        message_json = ujson.loads(gzip.decompress(message_data))
        await self.handle_message(client, message_json)

    async def handle_message(self, client: TunnelClient, message_json):

        msg = message_json["msg"].strip()

        logging.error("MESSAGE %s", message_json)

        if msg == "open_tunnel":
            try:
                key: ApiKey = await client.auth_with_api_key(client.websocket.request.headers['Mcplink-Tunnel-Client-Apikey'])

            except Exception as e:
                logging.exception("Error during auth with api key")
                client.put_message(
                                  {
                                      "msg": "open_tunnel_response",
                                      "data": {
                                          "success": False,
                                          "message": "Invalid API key"
                                      }
                                  }
                              )
                return

            self.active_tunnel_client = client
            self.active_tunnel_client_id = client.websocket.id
            self.active_tunnel_client.put_message({
                "msg": "open_tunnel_response",
                "data": {
                    "success": True,
                    "url": f"https://mcplink.io/api/v1/tunnel_gateway/{key.client_id}/{key.key}"
                }
            })
            logging.error("OPEN TUNNEL %s", client.websocket.id)

        if msg == "forward_request" and self.active_tunnel_client is not None:
            self.forwarded_client = client
            self.active_tunnel_client.put_message(
                {
                    "msg": "incoming_request",
                    "request_id": message_json["request_id"],
                    "data": {
                        "request_data": message_json["data"]["request_data"]
                    }
                }
            )

        if msg == "forward_response":
            self.forwarded_client.put_message(
            {
                "msg": "incoming_response",
                "request_id": message_json["request_id"],
                "response_id": message_json["response_id"],
                "data": {
                    "request_data": message_json["data"]["request_data"]
                }
            }
        )

        if msg == "end_stream":
            self.forwarded_client.put_message(
            {
                "msg": "end_stream",
                "request_id": message_json["request_id"],
            }
        )

