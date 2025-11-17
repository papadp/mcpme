# from typing import Optional
#
# from tunnel_server.websocket_handler import WebsocketClientConnection
#
#
# class GatewayClient(WebsocketClientConnection):
#
#     def __init__(self, websocket):
#         super().__init__(websocket)
#
#         self.client_id: Optional[str] = None
#         self.api_key_id: Optional[str] = None
#
#     async def set_client_id_and_api_key(self, client_id: str, api_key_id: str):
#         self.client_id = client_id
#         self.api_key_id = api_key_id
#
#     def get_client_id(self):
#         return self.client_id
#
#     def get_api_key_id(self):
#         return self.api_key_id
#
#
