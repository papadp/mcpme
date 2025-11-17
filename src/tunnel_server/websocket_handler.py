import asyncio
import gzip
import logging
from asyncio import Event

import ujson
from websockets.exceptions import ConnectionClosedOK
from websockets.legacy.server import WebSocketServerProtocol

from managed_task_registry import ManagedTaskRegistry


class WebsocketClientConnection:

    def __init__(self, websocket):
        self.websocket: WebSocketServerProtocol = websocket
        self.disconnect_event = Event()
        self.message_queue = asyncio.Queue()
        self.relay_task = ManagedTaskRegistry.create_managed_task(self.message_relay_task)
        self.wait_closed_task = ManagedTaskRegistry.create_managed_task(self.wait_closed)

    async def wait_closed(self):
        await self.websocket.wait_closed()
        self.disconnect()

    def put_message(self, message):
        self.message_queue.put_nowait(message)

    async def send_message(self, message):
        try:
            logging.error("DATA TO SEND %s", message)
            data_to_send = gzip.compress(ujson.dumps(message).encode("utf-8"))
            await self.websocket.send(data_to_send)

            return True

        except ConnectionClosedOK as e:
            logging.warning("Cant update client, error %s, closing connection and removing from active clients", str(e))
            self.disconnect()
            return False

        except Exception as e:
            logging.exception("Cant update client, error %s, closing connection and removing from active clients", str(e))
            self.disconnect()
            return False

    async def message_relay_task(self):
        try:
            while True:
                message = await self.message_queue.get()

                if not await self.send_message(message):
                    break

        except asyncio.CancelledError as e:
            logging.info("Cancelled message relay task")

        except Exception as e:
            logging.exception("Error in message relay task")

    def disconnect(self):
        self.close()
        self.disconnect_event.set()
        self.disconnected = True

    def close(self):
        self.relay_task.cancel()