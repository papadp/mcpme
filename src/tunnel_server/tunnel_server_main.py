import uvloop

from tunnel_server.server import TunnelServer

if __name__ == "__main__":
    uvloop.run(TunnelServer().run())