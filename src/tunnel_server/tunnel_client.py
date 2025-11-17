from typing import Optional

from db_data_providers.api_keys.api_key_object import ApiKey
from db_data_providers.api_keys.api_keys_data_provider import ApiKeysDataProvider
from tunnel_server.websocket_handler import WebsocketClientConnection

class InvalidApiKeyError(Exception):
    pass

class TunnelClient(WebsocketClientConnection):

    def __init__(self, websocket):
        super().__init__(websocket)
        self.key: Optional[ApiKey] = None
        self.api_key_id: Optional[str] = None
        self.client_id: Optional[str] = None

    async def auth_with_api_key(self, api_key) -> ApiKey:
        self.key = await ApiKeysDataProvider.get_key_by_api_key(api_key)

        if self.key is None:
            raise InvalidApiKeyError()

        self.set_client_id_and_api_key(str(self.key.client_id), str(self.key.id))
        return self.key

    def get_client_id(self):
        return self.client_id

    def get_api_key_id(self):
        return self.api_key_id

    def set_client_id_and_api_key(self, client_id: str, api_key_id: str):
        self.client_id = client_id
        self.api_key_id = api_key_id

