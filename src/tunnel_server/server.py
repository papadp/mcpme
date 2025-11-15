import gzip
import logging

import ujson
import asyncio

from websockets import serve
from websockets.legacy.server import WebSocketServerProtocol

from managed_task_registry import ManagedTaskRegistry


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

    async def handle_client(self, websocket: WebSocketServerProtocol):
        try:
            async for message in websocket:
                await self.prepare_message_data_and_handle(websocket, message)

        finally:
            if websocket.id == self.active_tunnel_client:
                self.active_tunnel_client = None
                self.active_tunnel_client_id = None

    async def prepare_message_data_and_handle(self, ws: WebSocketServerProtocol, message_data: bytes):
        message_json = ujson.loads(gzip.decompress(message_data))
        await self.handle_message(ws, message_json)

    async def send_message(self, ws: WebSocketServerProtocol, msg_data: dict):
        data_to_send = gzip.compress(ujson.dumps(msg_data).encode("latin-1"))
        await ws.send(data_to_send)

    async def handle_message(self, ws: WebSocketServerProtocol, message_json):

        cmd = message_json["cmd"].strip()

        logging.error("MESSAGE %s", message_json)

        if cmd == "open_tunnel":
            self.active_tunnel_client = ws
            self.active_tunnel_client_id = ws.id
            logging.error("OPEN TUNNEL %s", ws.id)

        if cmd == "forward_request" and self.active_tunnel_client is not None:
            self.forwarded_client = ws
            ManagedTaskRegistry.create_managed_task(
                self.send_message, self.active_tunnel_client,
                {
                    "cmd": "incoming_request",
                    "request_id": message_json["request_id"],
                    "data": {
                        "request_data": message_json["data"]["request_data"]
                    }
                }
            )
            # await self.send_message(self.active_tunnel_client, {
            #     "cmd": "incoming_request",
            #     "request_id": message_json["request_id"],
            #     "data": {
            #         "request_data": message_json["data"]["request_data"]
            #     }
            # })

        if cmd == "forward_response":
            ManagedTaskRegistry.create_managed_task(
                self.send_message, self.forwarded_client,
                {
                    "cmd": "incoming_response",
                    "request_id": message_json["request_id"],
                    "response_id": message_json["response_id"],
                    "data": {
                        "request_data": message_json["data"]["request_data"]
                    }
                }
            )
            # await self.send_message(self.forwarded_client, {
            #     "cmd": "incoming_response",
            #     "request_id": message_json["request_id"],
            #     "response_id": message_json["response_id"],
            #     "data": {
            #         "request_data": message_json["data"]["request_data"]
            #     }
            # })

        if cmd == "end_stream":
            ManagedTaskRegistry.create_managed_task(
                self.send_message, self.forwarded_client,
                {
                    "cmd": "end_stream",
                    "request_id": message_json["request_id"],
                }
            )
            # await self.send_message(self.forwarded_client, {
            #     "cmd": "end_stream",
            #     "request_id": message_json["request_id"],
            # })

