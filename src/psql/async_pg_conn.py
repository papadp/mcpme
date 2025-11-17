import asyncio
import logging
import os
from typing import Optional, Tuple
import asyncpg
from asyncpg.pool import PoolAcquireContext

from managed_task_registry import ManagedTaskRegistry


class PsqlConnection(object):

    _connection_pool: Optional[asyncpg.Pool] = None
    LOCAL_CONN_STR = 'postgres://root@db/root'

    @classmethod
    def _get_psql_connection_string(cls):
        system_env = os.getenv("ENV", default="local").lower()

        if system_env == "prod":
            return cls.LOCAL_CONN_STR

        if system_env == "staging":
            return cls.LOCAL_CONN_STR

        return cls.LOCAL_CONN_STR

    @classmethod
    def _get_psql_pool_size(cls) -> Tuple[int, int]:
        system_env = os.getenv("ENV", default="local").lower()

        if system_env == "prod":
            return (10, 20)

        if system_env == "staging":
            return (10, 20)

        return (2, 20)

    @classmethod
    def _get_psql_password(cls):
        return "mcpme_db_P@SSW0RDYO--"

    @classmethod
    async def _keep_n_idle_connections(cls, n):
        while True:
            await asyncio.sleep(30)
            idle_size = cls._connection_pool.get_idle_size()

            new_conns_needed = max(n - idle_size, 0)

            logging.warning(f"Current idle size {idle_size}, needed conns {new_conns_needed}")

            if new_conns_needed <= 1:
                continue

            conns = [await cls._connection_pool.acquire() for _ in range(new_conns_needed)]
            for conn in conns:
                logging.warning("Creating new idle conn")
                await cls._connection_pool.release(conn)

    @classmethod
    async def _create_connection_pool(cls, connection_str=None, min_conns=None, max_conns=None):
        if connection_str is None:
            connection_str = cls._get_psql_connection_string()

        if min_conns is None or max_conns is None:
            pool_size = cls._get_psql_pool_size()

        else:
            pool_size = (min_conns, max_conns)
        cls._connection_pool = await asyncpg.create_pool(connection_str, password=cls._get_psql_password(), min_size=pool_size[0],
                                                         max_size=pool_size[1])

        ManagedTaskRegistry.create_managed_task(cls._keep_n_idle_connections, 3)

    @classmethod
    async def preheat(cls, connection_str=None, min_conns=None, max_conns=None):
        await cls._create_connection_pool(connection_str, min_conns=min_conns, max_conns=max_conns)

    @classmethod
    async def get_pool_acquire_context(cls, connection_str=None) -> PoolAcquireContext:
        if cls._connection_pool is not None:
            return cls._connection_pool.acquire()

        await cls._create_connection_pool(connection_str=connection_str)

        return cls._connection_pool.acquire()

    @classmethod
    async def cleanup(cls):
        if cls._connection_pool is None:
            return

        pool_obj = cls._connection_pool
        await pool_obj.close()
        cls._connection_pool = None
