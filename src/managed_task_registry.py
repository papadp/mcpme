import asyncio
import logging
from asyncio import Task


class ManagedTaskRegistry(object):

    TASKS = set()
    TASK_START_CALLBACK = None

    @classmethod
    async def start_task_wrapper(cls, fn, *args, **kwargs):
        try:
            await fn(*args, **kwargs)

        except Exception as e:
            logging.exception(e)

    @classmethod
    def create_managed_task(cls, fn, *args, **kwargs) -> Task:
        task = asyncio.create_task(cls.start_task_wrapper(fn, *args, **kwargs))
        cls.TASKS.add(task)
        task.add_done_callback(cls.TASKS.discard)
        return task
