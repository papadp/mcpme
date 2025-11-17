import asyncio
import asyncpg


async def main():
    conn = await asyncpg.connect('postgres://root@db/root', password="mcpme_db_P@SSW0RDYO--")

    await conn.execute('''
        CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
    ''')

    await conn.execute('''
        CREATE TABLE IF NOT EXISTS clients (
            id         uuid PRIMARY KEY DEFAULT uuid_generate_v4(),
            created_at timestamptz NOT NULL DEFAULT now()
        );
    ''')

    await conn.execute('''
        CREATE TABLE IF NOT EXISTS api_keys (
            id              uuid PRIMARY KEY DEFAULT uuid_generate_v4(),
            key             text NOT NULL,
            auth_key        text NOT NULL,
            client_id       uuid REFERENCES clients(id) ON DELETE CASCADE,
            created_at      timestamptz NOT NULL DEFAULT now()
        );
    ''')


    # Close the connection.
    await conn.close()


asyncio.get_event_loop().run_until_complete(main())

