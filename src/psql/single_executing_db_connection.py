from asyncio import Lock, Event

from psql.async_pg_conn import PsqlConnection


class SingleQueryExecutingTransaction(object):

    def __init__(self, conn, query_lock: Lock):
        self.conn = conn
        self.query_lock = query_lock
        self.lock_acquired_event = Event()

    async def wait_for_lock(self):
        await self.lock_acquired_event.wait()

    async def __aenter__(self):
        await self.query_lock.acquire()
        self.lock_acquired_event.set()
        return self

    async def __aexit__(self, *exc):
        self.query_lock.release()
        pass

    def __await__(self):
        pass

class SingleQueryExecutingConnection(object):

    def __init__(self, conn):
        self.pool_acquire_context = conn
        self.query_lock = Lock()
        self.open_close_lock = Lock()
        self.conn = None
        self.reference_count = 0

    async def __aenter__(self):
        async with self.open_close_lock:
            self.reference_count += 1

            if self.conn is not None:
                return self

            self.conn = await self.pool_acquire_context
            return self

    async def __aexit__(self, *exc):
        async with self.open_close_lock:
            self.reference_count -= 1

            if self.reference_count == 0:
                await self.close()
                self.conn = None

    async def close(self):
        await PsqlConnection._connection_pool.release(self.conn)
        # await self.conn.close()

    async def executemany(self, *args, transaction: SingleQueryExecutingTransaction=None, **kwargs):

        if transaction is not None:
            await transaction.wait_for_lock()
            return await self.conn.executemany(*args, **kwargs)

        async with self.query_lock:
            return await self.conn.executemany(*args, **kwargs)

    async def fetchrow(self, *args, transaction: SingleQueryExecutingTransaction=None, **kwargs):

        if transaction is not None:
            await transaction.wait_for_lock()
            return await self.conn.fetchrow(*args, **kwargs)

        async with self.query_lock:
            return await self.conn.fetchrow(*args, **kwargs)

    async def fetch(self, *args, transaction: SingleQueryExecutingTransaction=None, **kwargs):

        if transaction is not None:
            await transaction.wait_for_lock()
            return await self.conn.fetch(*args, **kwargs)

        async with self.query_lock:
            return await self.conn.fetch(*args, **kwargs)

    async def execute(self, *args, transaction: SingleQueryExecutingTransaction=None, **kwargs):

        if transaction is not None:
            await transaction.wait_for_lock()
            return await self.conn.execute(*args, **kwargs)

        async with self.query_lock:
            return await self.conn.execute(*args, **kwargs)

    async def transaction(self):
        return SingleQueryExecutingTransaction(self.conn, self.query_lock)

class DbConnectionDummyContext:

    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        pass

    def __await__(self):
        pass
