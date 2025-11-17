from typing import List

from db_data_providers.api_keys.api_key_object import ApiKey
from task_context import TaskContext


class ApiKeysDataProvider:

    @classmethod
    async def get_key_by_id(self, client_id) -> List[ApiKey]:
        async with await TaskContext.get_db_connection() as conn:
            rows = await conn.fetch('''SELECT * FROM api_keys 
                WHERE client_id = $1''',
                client_id)

        keys = []

        for row in rows:
            keys.append(ApiKey.from_row(row))

        return keys

    @classmethod
    async def get_key_by_api_key(self, api_key) -> ApiKey:
        async with await TaskContext.get_db_connection() as conn:
            row = await conn.fetchrow('''SELECT * FROM api_keys 
                WHERE key = $1''',
                api_key)

        if api_key is None:
            return row

        return ApiKey.from_row(row)

