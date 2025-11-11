import asyncio
import logging

import tornado

from http_server.app import make_app


async def main():

    port = 5000
    logging.error("Http server at port %s", port)

    application = make_app()

    http_server = tornado.httpserver.HTTPServer(application)
    http_server.listen(port)

    await asyncio.Event().wait()

if __name__ == "__main__":
    logging.error("STARTING")
    asyncio.run(main())
