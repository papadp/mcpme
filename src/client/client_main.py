import asyncio
import base64
import gzip
import logging
import uuid

import aiohttp_raw

from client.async_ws_client import AsyncWebsocketClient


async def handle_hi(client: AsyncWebsocketClient, message):
    logging.error(f"Received message: {message}")

async def handle_incoming_request(client: AsyncWebsocketClient, message):
    logging.error(f"Received message handle_incoming_request(): {message}")
    compressed_request_data = message['data']['request_data']
    request_id = message['request_id']
    request_data = gzip.decompress(base64.b64decode(compressed_request_data))
    logging.error(f"http data {request_data}")

    # ssl_ctx = ssl.create_default_context()
    reader, writer = await asyncio.open_connection("mcpme_test2", 8080)

    writer.write(request_data)
    await writer.drain()

    logging.error("iterating")
    # Iterate over the *raw* stream line-by-line or chunk-by-chunk
    while True:
        logging.error("awaiting read")
        chunk = await reader.read(1024)
        logging.error("after read")
        if not chunk or chunk == b"":
            logging.error("DONE iterating")
            break

        logging.error("ON chunk data")
        # logging.error("chunk data %s", chunk)

        response_id = uuid.uuid4()
        logging.error(f"Sending chunk(): {chunk}, id: {response_id}")
        await client.send_message(
            {
                "cmd": "forward_response",
                "response_id": str(response_id),
                "request_id": request_id,
                "data": {
                    "request_data": base64.b64encode(gzip.compress(chunk)).decode()
                }
            }
        )

    await client.send_message(
        {
            "cmd": "end_stream",
            "request_id": request_id,
        }
    )

    writer.close()
    await writer.wait_closed()


async def main():

    loop = asyncio.get_running_loop()
    got_end_fut = loop.create_future()

    async with AsyncWebsocketClient(address="ws://tunnel_server:3000") as client:
        client.add_cmd_handler("hi", handle_hi)
        client.add_cmd_handler("incoming_request", handle_incoming_request)

        await client.send_message({"cmd": "open_tunnel"})

        await got_end_fut

if __name__ == "__main__":
    logging.error("STARTING CLIENT")
    asyncio.run(main())
