import asyncio
import gzip
import logging
import os.path
import sys
from asyncio import Event
from typing import List

import ujson
from websockets.client import connect
from websockets.exceptions import ConnectionClosedOK

from managed_task_registry import ManagedTaskRegistry

UTILS_DIR = os.path.dirname(os.path.realpath(__file__))
SRC_DIR = os.path.dirname(UTILS_DIR)
REPO_BASE = os.path.dirname(SRC_DIR)

sys.path.append(SRC_DIR)

class AsyncWebsocketConnectionError(Exception):
    pass

class AsyncWebsocketClient(object):

    def __init__(self, address=None, headers=None, silent_fail=False):

        self.additional_headers = {}

        if headers is not None:
            self.additional_headers = headers

        self.silent_fail = silent_fail

        self.message_handler_task = None
        self.connected_event: Event = Event()
        self.exception_on_connection: Event = Event()
        self.stop_handling_messages: Event = Event()
        self.msg_handlers: dict = dict()
        self.recv_list = []

        if address is None:
            self.address = self.get_env_address()

        else:
            self.address = address

        logging.debug("Connecting to %s", address)

    async def connect(self):
        self.message_handler_task = ManagedTaskRegistry.create_managed_task(self.message_handler)
        await self.wait_for_connection()

    async def __aenter__(self):
        await self.connect()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    async def message_handler(self):

        try:
            async with connect(self.address, extra_headers=self.additional_headers) as ws:
                self.ws = ws
                self.connected_event.set()

                while True and not self.stop_handling_messages.is_set():
                    try:
                        data = await ws.recv()

                        logging.error(f"RECEIVED DATA {data}")

                        await self.process_message(data)

                    except ConnectionClosedOK:
                        logging.debug(f"Connection with {self.address} closed")
                        break

                    except asyncio.exceptions.CancelledError:
                        logging.debug(f"Closing connection with {self.address}")
                        break

        except Exception as e:
            if not self.silent_fail:
                logging.exception("Exception on connect")

            self.exception_on_connection.set()

    async def process_message(self, data):
        data_dict = ujson.loads(gzip.decompress(data).decode("utf-8"))

        received_msg = data_dict["msg"]
        logging.debug(f"RECEIVED msg {received_msg}")

        if received_msg == "msg_batch":
            logging.error(f"RECEIVED msg {received_msg}, data: {data_dict}")
            for msg_in_list in data_dict["msg_list"]:
                cmd_in_list_command = msg_in_list["msg"]
                self.recv_list.append(msg_in_list)
                # await self.on_cmd(received_cmd, data_dict)


        else:
            self.recv_list.append(data_dict)
            try:
                await self.on_msg(received_msg, data_dict)
            except Exception as e:
                logging.exception(f"Exception during cmd handling {received_msg}")

    async def on_msg(self, msg_type, data):
        msg_handler = self.msg_handlers.get(msg_type, None)
        if msg_handler is not None:
            await msg_handler(self, data)

    def add_msg_handler(self, msg_type: str, handler):
        self.msg_handlers[msg_type] = handler

    async def send_message(self, message_json):
        message = ujson.dumps(
            message_json)
        await self.ws.send(gzip.compress(message.encode("utf-8")))

    def recv(self, filter_for_cmd: str = None) -> List[dict]:
        received_messages = self.recv_list
        self.recv_list = []

        if filter_for_cmd is not None:
            return list(filter(lambda x: x["cmd"] == filter_for_cmd, received_messages))

        return received_messages
    async def send(self, data):
        await self.ws.send(data)

    async def wait_for_connection(self, timeout: float=30):
        loop = asyncio.get_running_loop()

        connected_task = loop.create_task(self.connected_event.wait())
        exception_task = loop.create_task(self.exception_on_connection.wait())

        tasks = {connected_task: "connected", exception_task: "exception"}

        try:
            done, pending = await asyncio.wait(
                tasks.keys(),
                timeout=timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if not done:
                # nothing finished -> timeout
                raise TimeoutError("Timed out waiting for connection")

            # Cancel the one that didn't win
            for t in pending:
                t.cancel()

            winner = tasks[done.pop()]

            if winner == "exception":
                # assume you store the real exception somewhere like:
                # self.connection_exception
                exc = getattr(self, "connection_exception", None)
                if exc:
                    raise exc
                raise RuntimeError("Connection failed (exception event set).")

            return
        finally:
            for t in (connected_task, exception_task):
                if not t.done():
                    t.cancel()

    def get_env_address(self):
        return "ws://127.0.0.1:443"

    async def close(self):
        self.stop_handling_messages.set()
        self.message_handler_task.cancel()
        await self.ws.close()
