import asyncio
import threading
from collections import defaultdict
from typing import Any, Optional, Callable, TypeVar, Awaitable
from contextlib import asynccontextmanager
from functools import wraps
import logging

T = TypeVar('T')
logger = logging.getLogger(__name__)


class AsyncRWLock:
    def __init__(self):
        self._reader_count = 0
        self._writer_waiting = False
        self._write_locked = False
        
        self._global_lock = asyncio.Lock()
        self._readers_cond = asyncio.Condition(self._global_lock)
        self._writers_cond = asyncio.Condition(self._global_lock)

    async def acquire_read(self):
        async with self._global_lock:
            while self._writer_waiting or self._write_locked:
                await self._readers_cond.wait()
            self._reader_count += 1

    async def release_read(self):
        async with self._global_lock:
            self._reader_count -= 1
            if self._reader_count == 0 and self._writer_waiting:
                self._writers_cond.notify_all()

    async def acquire_write(self):
        async with self._global_lock:
            self._writer_waiting = True
            while self._reader_count > 0 or self._write_locked:
                await self._writers_cond.wait()
            self._writer_waiting = False
            self._write_locked = True

    async def release_write(self):
        async with self._global_lock:
            self._write_locked = False
            if self._writer_waiting:
                self._writers_cond.notify_all()
            self._readers_cond.notify_all()

    @asynccontextmanager
    async def read_lock(self):
        await self.acquire_read()
        try:
            yield
        finally:
            await self.release_read()

    @asynccontextmanager
    async def write_lock(self):
        await self.acquire_write()
        try:
            yield
        finally:
            await self.release_write()


class AsyncKeyedRWLock:
    def __init__(self):
        self._locks_creation_lock = asyncio.Lock()
        self._locks: dict = {}

    async def _get_or_create_lock(self, key: Any) -> AsyncRWLock:
        async with self._locks_creation_lock:
            if key not in self._locks:
                self._locks[key] = AsyncRWLock()
            return self._locks[key]

    @asynccontextmanager
    async def read_lock(self, key: Any):
        lock = await self._get_or_create_lock(key)
        async with lock.read_lock():
            yield

    @asynccontextmanager
    async def write_lock(self, key: Any):
        lock = await self._get_or_create_lock(key)
        async with lock.write_lock():
            yield

    async def cleanup(self):
        async with self._locks_creation_lock:
            self._locks.clear()


class AsyncSimpleLock:
    def __init__(self):
        self._locks_creation_lock = asyncio.Lock()
        self._locks: dict = {}

    async def _get_or_create_lock(self, key: Any) -> asyncio.Lock:
        async with self._locks_creation_lock:
            if key not in self._locks:
                self._locks[key] = asyncio.Lock()
            return self._locks[key]

    @asynccontextmanager
    async def lock(self, key: Any):
        lock = await self._get_or_create_lock(key)
        async with lock:
            yield


class AsyncCompareAndSwap:
    def __init__(self):
        self._values: dict = {}
        self._lock = asyncio.Lock()

    async def get(self, key: Any) -> Any:
        async with self._lock:
            return self._values.get(key)

    async def compare_and_swap(self, key: Any, expected: Any, new_value: Any) -> bool:
        async with self._lock:
            current = self._values.get(key)
            if current == expected:
                self._values[key] = new_value
                return True
            return False

    async def set(self, key: Any, value: Any):
        async with self._lock:
            self._values[key] = value

    async def increment(self, key: Any, amount: int = 1) -> int:
        async with self._lock:
            current = self._values.get(key, 0)
            new_value = current + amount
            self._values[key] = new_value
            return new_value

    async def decrement(self, key: Any, amount: int = 1) -> int:
        async with self._lock:
            current = self._values.get(key, 0)
            new_value = current - amount
            self._values[key] = new_value
            return new_value

    async def atomic_update(self, key: Any, update_func: Callable[[Any], Any]) -> Any:
        async with self._lock:
            current = self._values.get(key)
            new_value = update_func(current)
            self._values[key] = new_value
            return new_value


class AsyncTransactionCoordinator:
    def __init__(self):
        self._rw_lock = AsyncKeyedRWLock()
        self._simple_lock = AsyncSimpleLock()
        self._active_transactions: set = set()
        self._tx_lock = asyncio.Lock()

    async def execute_atomic(
        self, 
        key: Any, 
        operation: Callable[..., Awaitable[T]], 
        *args, **kwargs
    ) -> T:
        async with self._rw_lock.write_lock(key):
            async with self._tx_lock:
                tx_id = f"tx_{key}_{id(operation)}"
                if tx_id in self._active_transactions:
                    raise RuntimeError(f"Transaction {tx_id} already active")
                self._active_transactions.add(tx_id)
            
            try:
                if asyncio.iscoroutinefunction(operation):
                    result = await operation(*args, **kwargs)
                else:
                    result = await asyncio.to_thread(operation, *args, **kwargs)
                return result
            finally:
                async with self._tx_lock:
                    self._active_transactions.discard(tx_id)

    def with_atomic(self, key_extractor: Callable[..., Any]):
        def decorator(func: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
            @wraps(func)
            async def wrapper(*args, **kwargs) -> T:
                key = key_extractor(*args, **kwargs)
                return await self.execute_atomic(key, func, *args, **kwargs)
            return wrapper
        return decorator


class SyncThreadSafeCache:
    def __init__(self):
        self._cache: dict = {}
        self._lock = threading.Lock()

    def get(self, key: Any, default=None):
        with self._lock:
            return self._cache.get(key, default)

    def set(self, key: Any, value: Any):
        with self._lock:
            self._cache[key] = value

    def pop(self, key: Any, default=None):
        with self._lock:
            return self._cache.pop(key, default)

    def clear(self):
        with self._lock:
            self._cache.clear()


global_async_rw_lock = AsyncKeyedRWLock()
global_async_simple_lock = AsyncSimpleLock()
global_async_cas = AsyncCompareAndSwap()
global_async_tx_coordinator = AsyncTransactionCoordinator()

global_sync_cache = SyncThreadSafeCache()
