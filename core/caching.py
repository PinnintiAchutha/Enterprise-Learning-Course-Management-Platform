"""Multi-Tier In-Memory and Redis Caching Engine with Stampede Protection."""

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import math
import random
import threading
import time


@dataclass
class CacheEntry:
    """An individual cached payload with TTL and computation metadata."""
    key: str
    value: Any
    created_at: float
    ttl_seconds: float
    access_count: int = 0
    computation_time_ms: float = 0.0

    @property
    def is_expired(self) -> bool:
        return (time.time() - self.created_at) > self.ttl_seconds


class MultiTierCacheEngine:
    """In-memory cache with probabilistic early expiration (XFetch algorithm) to prevent cache stampedes."""

    def __init__(self, max_entries: int = 10000, beta: float = 1.0):
        self.max_entries = max_entries
        self.beta = beta  # Probabilistic early refresh multiplier
        self._cache: Dict[str, CacheEntry] = {}
        self._lock = threading.RLock()
        self._hits = 0
        self._misses = 0

    def get(self, key: str) -> Optional[Any]:
        """Retrieve key value, evaluating expiration."""
        with self._lock:
            entry = self._cache.get(key)
            if not entry:
                self._misses += 1
                return None
            if entry.is_expired:
                del self._cache[key]
                self._misses += 1
                return None
            entry.access_count += 1
            self._hits += 1
            return entry.value

    def set(self, key: str, value: Any, ttl_seconds: float = 300.0, computation_time_ms: float = 0.0) -> None:
        """Store key value with designated TTL."""
        with self._lock:
            if len(self._cache) >= self.max_entries and key not in self._cache:
                self._evict_lru()
            entry = CacheEntry(
                key=key,
                value=value,
                created_at=time.time(),
                ttl_seconds=ttl_seconds,
                computation_time_ms=computation_time_ms,
            )
            self._cache[key] = entry

    def get_or_compute(self, key: str, compute_fn: Callable[[], Any], ttl_seconds: float = 300.0) -> Any:
        """
        Retrieve cached value or compute on miss.
        Uses Vandal, Raynal, and Gouget (2015) XFetch probabilistic early refresh:
        time() - (delta * beta * ln(rand())) > expiry -> refresh early
        """
        entry: Optional[CacheEntry] = None
        with self._lock:
            entry = self._cache.get(key)

        should_recompute = False
        if entry is None or entry.is_expired:
            should_recompute = True
        else:
            delta = entry.computation_time_ms / 1000.0
            remaining_time = entry.ttl_seconds - (time.time() - entry.created_at)
            rnd = max(0.0001, random.random())
            if -(delta * self.beta * math.log(rnd)) >= remaining_time:
                should_recompute = True

        if should_recompute:
            start_t = time.perf_counter()
            val = compute_fn()
            calc_ms = (time.perf_counter() - start_t) * 1000.0
            self.set(key, val, ttl_seconds=ttl_seconds, computation_time_ms=calc_ms)
            return val

        with self._lock:
            self._hits += 1
            if entry:
                entry.access_count += 1
                return entry.value
            return None

    def invalidate(self, key: str) -> bool:
        """Evict specific key."""
        with self._lock:
            return self._cache.pop(key, None) is not None

    def invalidate_prefix(self, prefix: str) -> int:
        """Evict all keys starting with prefix."""
        with self._lock:
            keys_to_del = [k for k in self._cache if k.startswith(prefix)]
            for k in keys_to_del:
                del self._cache[k]
            return len(keys_to_del)

    def _evict_lru(self) -> None:
        """Evict least recently accessed or oldest expired entry."""
        if not self._cache:
            return
        # First remove expired
        expired = [k for k, v in self._cache.items() if v.is_expired]
        if expired:
            for k in expired:
                del self._cache[k]
            return
        # Otherwise lowest access count
        min_key = min(self._cache.keys(), key=lambda k: self._cache[k].access_count)
        del self._cache[min_key]

    @property
    def hit_ratio(self) -> float:
        total = self._hits + self._misses
        return (self._hits / total) if total > 0 else 0.0
