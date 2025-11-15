import logging
import tornado

from http_server.api.forward_direct import ForwardDirect
from http_server.api.tunnel_gateway import TunnelGateway

logging.basicConfig(
    format='%(asctime)s %(levelname)-8s %(message)s',
    level=logging.INFO,
    datefmt='%Y-%m-%d %H:%M:%S')


class MyFileHandler(tornado.web.StaticFileHandler):

    URL_PATHS = {
        "create_server",
        "connect",
        "done",
        "deeplink"
    }

    ## HAck to serve react router pages through a single index.html
    def get_absolute_path(cls, root: str, path: str) -> str:

        logging.error("PATH %s", path)
        if path in cls.URL_PATHS:
            a = super().get_absolute_path(root, "index.html")
        else:
            a = super().get_absolute_path(root, path)
        print(a)
        return a

def make_app():
    application = tornado.web.Application([
        (r'^(?!/api|/external/api|/\.well-known)/(.*)', MyFileHandler, {'path': "/var/www/html", "default_filename": "index.html"}),
        (r"/api/v1/tunnel_gateway/(.*)", TunnelGateway),
        (r"/api/v1/forward_direct/(.*)", ForwardDirect),
    ])
    return application
