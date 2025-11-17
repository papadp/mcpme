import contextvars

from psql.async_pg_conn import PsqlConnection
from psql.single_executing_db_connection import SingleQueryExecutingConnection


class TaskContext(object):
    db_connection = contextvars.ContextVar("db_connection")

    @classmethod
    def set_db_connection(cls, conn: SingleQueryExecutingConnection):
        cls.db_connection.set(conn)

    @classmethod
    def unset_db_connection(cls):
        cls.db_connection.set(None)

    @classmethod
    async def acquire_new_connection(cls):
        return SingleQueryExecutingConnection(await PsqlConnection.get_pool_acquire_context())

    @classmethod
    async def get_db_connection(cls):
        try:
            context_db_connection = cls.db_connection.get()

            if context_db_connection is None:
                new_conn = await cls.acquire_new_connection()
                cls.set_db_connection(new_conn)
                return new_conn

        except LookupError:
            new_conn = await cls.acquire_new_connection()
            cls.set_db_connection(new_conn)
            return new_conn

        return context_db_connection
