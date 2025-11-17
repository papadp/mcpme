import asyncio
import logging
import uuid
import asyncpg


async def main():
    conn = await asyncpg.connect('postgres://root@db/root', password="mcpme_db_P@SSW0RDYO--")

    # Create one test client
    client_id = "409d1ee9-e5b1-4228-bc1b-244014852f6b"
    await conn.execute('''
        INSERT INTO clients (id)
        VALUES ($1)
    ''', client_id)

    # Create one test API key for that client
    api_key_id = "401c831b-d0fa-4b4c-ab67-0c59c483f729"
    await conn.execute('''
        INSERT INTO api_keys (id, key, auth_key, client_id)
        VALUES ($1, $2, $3, $4)
    ''', api_key_id, 'test_api_key_1', 'papad_test_mcp_temp', client_id)

    logging.error(f"Inserted test data for client {client_id} and API key {api_key_id}")

    # Close the connection.
    await conn.close()


asyncio.get_event_loop().run_until_complete(main())

