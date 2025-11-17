from typing import Optional

from db_data_providers.clients.client_object import Client
from task_context import TaskContext


class ClientsDataProvider:

    @classmethod
    async def get_client_by_id(self, client_id) -> Optional[Client]:
        async with await TaskContext.get_db_connection() as conn:
            row = await conn.fetchrow('''SELECT * FROM clients 
                WHERE id = $1 LIMIT 1''',
                client_id)

        if row is None:
            return row

        return Client.from_row(row)