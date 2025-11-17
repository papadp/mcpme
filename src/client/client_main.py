import asyncio
import base64
import gzip
import logging
import sys
import uuid

import aiohttp_raw

from client.async_ws_client import AsyncWebsocketClient
from client.mcp_bridge import run_mcp_bridge
from managed_task_registry import ManagedTaskRegistry


async def handle_incoming_request(client: AsyncWebsocketClient, message):
    logging.error(f"Received message handle_incoming_request(): {message}")
    compressed_request_data = message['data']['request_data']
    request_id = message['request_id']
    request_data = gzip.decompress(base64.b64decode(compressed_request_data))
    logging.error(f"http data {request_data}")

    reader, writer = await asyncio.open_connection("127.0.0.1", 8080)

    writer.write(request_data)
    await writer.drain()

    # Iterate over the *raw* stream line-by-line or chunk-by-chunk
    while True:
        chunk = await reader.read(1024)
        if not chunk or chunk == b"":
            break

        response_id = uuid.uuid4()
        logging.error(f"Sending chunk(): {chunk}, id: {response_id}")
        await client.send_message(
            {
                "msg": "forward_response",
                "response_id": str(response_id),
                "request_id": request_id,
                "data": {
                    "request_data": base64.b64encode(gzip.compress(chunk)).decode()
                }
            }
        )

    await client.send_message(
        {
            "msg": "end_stream",
            "request_id": request_id,
        }
    )

    writer.close()
    await writer.wait_closed()


async def handle_open_tunnel_response(client: AsyncWebsocketClient, message):
    logging.info(f"Received message handle_open_tunnel_response(): {message}")

    if not message["data"]["success"]:
        logging.error(f"Failed to open tunnel, reason: {message['data']['message']}, shutting down.")
        sys.exit(1)

    print(f"Tunnel opened successfully, url: {message['data']['url']}")

async def main():

    try:
        api_key = sys.argv[2]
    except:
        logging.error("Missing API key")
        sys.exit(1)

    loop = asyncio.get_running_loop()
    got_end_fut = loop.create_future()

    mcp_bridge_task = ManagedTaskRegistry.create_managed_task(run_mcp_bridge)

    async with AsyncWebsocketClient(address="ws://tunnel_server:3000", headers={
        'Mcplink-Tunnel-Client-Apikey': api_key
    }) as client:
        client.add_msg_handler("incoming_request", handle_incoming_request)
        client.add_msg_handler("open_tunnel_response", handle_open_tunnel_response)

        await client.send_message(
            {
                "msg": "open_tunnel"
            })

        await got_end_fut

if __name__ == "__main__":
    logging.error("STARTING CLIENT")
    asyncio.run(main())
