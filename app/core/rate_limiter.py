import time
import asyncio
from typing import Dict, Optional, Tuple, List
from dataclasses import dataclass
from datetime import datetime
import logging

from app.core.concurrency import (
    AsyncSimpleLock, 
    AsyncCompareAndSwap,
    global_async_rw_lock,
    global_async_simple_lock,
    global_async_cas
)
from config import UserTierConfig

logger = logging.getLogger(__name__)


@dataclass
class TokenBucketState:
    tokens: float
    last_update: float
    max_tokens: float
    refill_rate_per_ms: float


class AsyncTokenBucketRateLimiter:
    def __init__(self):
        self._buckets: Dict[str, TokenBucketState] = {}
        self._global_lock = asyncio.Lock()
        self._cleanup_interval = 300
        self._last_cleanup = time.time()

    async def _get_or_create_bucket(
        self, 
        key: str, 
        rate_per_second: float, 
        burst_capacity: float
    ) -> TokenBucketState:
        async with self._global_lock:
            if key in self._buckets:
                return self._buckets[key]
            
            refill_rate_per_ms = rate_per_second / 1000.0
            
            bucket = TokenBucketState(
                tokens=burst_capacity,
                last_update=time.time() * 1000,
                max_tokens=burst_capacity,
                refill_rate_per_ms=refill_rate_per_ms
            )
            self._buckets[key] = bucket
            return bucket

    def _refill_tokens(self, bucket: TokenBucketState, current_time_ms: float):
        time_since_last_update = current_time_ms - bucket.last_update
        if time_since_last_update > 0:
            new_tokens = time_since_last_update * bucket.refill_rate_per_ms
            bucket.tokens = min(bucket.max_tokens, bucket.tokens + new_tokens)
            bucket.last_update = current_time_ms

    async def acquire(
        self, 
        key: str, 
        rate_per_second: float, 
        burst_capacity: float, 
        tokens_needed: float = 1.0
    ) -> Tuple[bool, float]:
        async with global_async_rw_lock.write_lock(key):
            bucket = await self._get_or_create_bucket(key, rate_per_second, burst_capacity)
            current_time_ms = time.time() * 1000
            
            self._refill_tokens(bucket, current_time_ms)
            
            if bucket.tokens >= tokens_needed:
                bucket.tokens -= tokens_needed
                return True, bucket.tokens
            else:
                return False, bucket.tokens

    async def try_acquire_with_wait(
        self, 
        key: str, 
        rate_per_second: float, 
        burst_capacity: float, 
        tokens_needed: float = 1.0,
        max_wait_ms: float = 1000.0
    ) -> Tuple[bool, float]:
        start_time = time.time() * 1000
        
        while True:
            success, remaining = await self.acquire(key, rate_per_second, burst_capacity, tokens_needed)
            if success:
                return True, remaining
            
            elapsed = time.time() * 1000 - start_time
            if elapsed >= max_wait_ms:
                return False, remaining
            
            async with global_async_rw_lock.read_lock(key):
                bucket = self._buckets.get(key)
                if bucket:
                    tokens_deficit = tokens_needed - bucket.tokens
                    wait_time_ms = tokens_deficit / bucket.refill_rate_per_ms
                    wait_time_ms = min(wait_time_ms, max_wait_ms - elapsed)
                    
                    if wait_time_ms > 0:
                        await asyncio.sleep(wait_time_ms / 1000.0)
                else:
                    await asyncio.sleep(0.001)

    async def get_remaining_tokens(self, key: str) -> Optional[float]:
        async with global_async_rw_lock.read_lock(key):
            bucket = self._buckets.get(key)
            if bucket:
                current_time_ms = time.time() * 1000
                self._refill_tokens(bucket, current_time_ms)
                return bucket.tokens
        return None

    async def reset_bucket(self, key: str, rate_per_second: float, burst_capacity: float):
        async with global_async_rw_lock.write_lock(key):
            refill_rate_per_ms = rate_per_second / 1000.0
            self._buckets[key] = TokenBucketState(
                tokens=burst_capacity,
                last_update=time.time() * 1000,
                max_tokens=burst_capacity,
                refill_rate_per_ms=refill_rate_per_ms
            )

    async def remove_bucket(self, key: str):
        async with self._global_lock:
            self._buckets.pop(key, None)

    async def get_snapshot(self, key: str) -> Optional[dict]:
        async with global_async_rw_lock.read_lock(key):
            bucket = self._buckets.get(key)
            if bucket:
                return {
                    "tokens": bucket.tokens,
                    "last_update": bucket.last_update,
                    "max_tokens": bucket.max_tokens,
                    "refill_rate_per_ms": bucket.refill_rate_per_ms
                }
        return None

    async def restore_from_snapshot(self, key: str, snapshot: dict):
        async with global_async_rw_lock.write_lock(key):
            self._buckets[key] = TokenBucketState(
                tokens=snapshot["tokens"],
                last_update=snapshot["last_update"],
                max_tokens=snapshot["max_tokens"],
                refill_rate_per_ms=snapshot["refill_rate_per_ms"]
            )

    async def cleanup_idle_buckets(self, idle_threshold_ms: float = 3600000.0):
        current_time_ms = time.time() * 1000
        async with self._global_lock:
            keys_to_remove = []
            for key, bucket in self._buckets.items():
                if current_time_ms - bucket.last_update > idle_threshold_ms:
                    keys_to_remove.append(key)
            
            for key in keys_to_remove:
                del self._buckets[key]
            
            if keys_to_remove:
                logger.info(f"Cleaned up {len(keys_to_remove)} idle rate limit buckets")

    async def get_stats(self) -> dict:
        async with self._global_lock:
            total_buckets = len(self._buckets)
            
        return {
            "total_buckets": total_buckets,
        }


class AsyncUserRateLimiter:
    def __init__(self):
        self._limiter = AsyncTokenBucketRateLimiter()
        self._user_configs: Dict[str, dict] = {}
        self._config_lock = asyncio.Lock()

    def _get_user_key(self, user_id: int) -> str:
        return f"user:{user_id}"

    async def configure_user(self, user_id: int, tier: str):
        key = self._get_user_key(user_id)
        config = UserTierConfig.get_config(tier)
        
        async with self._config_lock:
            self._user_configs[key] = config
        
        await self._limiter.reset_bucket(
            key,
            rate_per_second=config["rate_limit_per_second"],
            burst_capacity=config["burst_capacity"]
        )

    async def check_rate_limit(self, user_id: int) -> Tuple[bool, dict]:
        key = self._get_user_key(user_id)
        
        async with self._config_lock:
            config = self._user_configs.get(key)
        
        if not config:
            logger.warning(f"User {user_id} not configured, using free tier")
            config = UserTierConfig.get_config("free")
            await self.configure_user(user_id, "free")
        
        success, remaining = await self._limiter.acquire(
            key,
            rate_per_second=config["rate_limit_per_second"],
            burst_capacity=config["burst_capacity"]
        )
        
        return success, {
            "user_id": user_id,
            "tier": config["name"],
            "rate_limit_per_second": config["rate_limit_per_second"],
            "burst_capacity": config["burst_capacity"],
            "remaining_tokens": remaining,
            "allowed": success
        }

    async def get_user_stats(self, user_id: int) -> Optional[dict]:
        key = self._get_user_key(user_id)
        snapshot = await self._limiter.get_snapshot(key)
        
        async with self._config_lock:
            config = self._user_configs.get(key)
        
        if snapshot and config:
            return {
                **snapshot,
                **config,
                "user_id": user_id
            }
        return None

    async def remove_user(self, user_id: int):
        key = self._get_user_key(user_id)
        await self._limiter.remove_bucket(key)
        async with self._config_lock:
            self._user_configs.pop(key, None)

    async def get_snapshot_for_persistence(self, user_id: int) -> Optional[dict]:
        key = self._get_user_key(user_id)
        snapshot = await self._limiter.get_snapshot(key)
        
        async with self._config_lock:
            config = self._user_configs.get(key)
        
        if snapshot and config:
            return {
                "user_id": user_id,
                "tier": config["name"],
                "tokens": snapshot["tokens"],
                "last_update": snapshot["last_update"],
                "max_tokens": snapshot["max_tokens"],
                "refill_rate_per_ms": snapshot["refill_rate_per_ms"]
            }
        return None

    async def restore_from_persistence(self, snapshot: dict):
        user_id = snapshot["user_id"]
        tier = snapshot["tier"]
        await self.configure_user(user_id, tier)
        
        key = self._get_user_key(user_id)
        await self._limiter.restore_from_snapshot(key, {
            "tokens": snapshot["tokens"],
            "last_update": snapshot["last_update"],
            "max_tokens": snapshot["max_tokens"],
            "refill_rate_per_ms": snapshot["refill_rate_per_ms"]
        })

    async def cleanup(self):
        await self._limiter.cleanup_idle_buckets()


global_async_rate_limiter = AsyncTokenBucketRateLimiter()
global_async_user_rate_limiter = AsyncUserRateLimiter()
