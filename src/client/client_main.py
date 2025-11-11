import asyncio
import base64
import gzip
import logging
import aiohttp_raw

from client.async_ws_client import AsyncWebsocketClient


async def handle_hi(client: AsyncWebsocketClient, message):
    logging.error(f"Received message: {message}")

async def handle_incoming_request(client: AsyncWebsocketClient, message):
    logging.error(f"Received message handle_incoming_request(): {message}")
    compressed_request_data = message['data']['request_data']
    request_data = gzip.decompress(base64.b64decode(compressed_request_data))
    logging.error(f"http data {request_data}")

    req = b"GET /get HTTP/1.1\r\nHost: httpbin.org\r\n\r\n"
    async with aiohttp_raw.ClientSession() as session:
        async with session.raw("http://mcpme_test:3000", data=request_data) as response:
            body = await response.read()

            # Build status line
            version = f"{response.version.major}.{response.version.minor}"
            status_line = f"HTTP/{version} {response.status} {response.reason}\r\n"

            # Use raw_headers to avoid header casing/format changes
            headers_bytes = b"".join(
                name + b": " + value + b"\r\n"
                for name, value in response.raw_headers
            )

            raw_http_response = (
                    status_line.encode("utf-8") +
                    headers_bytes +
                    b"\r\n" +
                    body
            )

    await client.send_message(
        {
            "cmd": "forward_response",
            "data": {
                "request_data": base64.b64encode(gzip.compress(raw_http_response)).decode()
            }
        }
    )

async def main():

    shutdown = asyncio.Event()

    async with AsyncWebsocketClient(address="ws://tunnel_server:3000") as client:
        client.add_cmd_handler("hi", handle_hi)
        client.add_cmd_handler("incoming_request", handle_incoming_request)

        await client.send_message({"cmd": "open_tunnel"})

        await shutdown.wait()

if __name__ == "__main__":
    logging.error("STARTING CLIENT")
    asyncio.run(main())
