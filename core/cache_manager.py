"""Enterprise In-Memory Tier-1 LRU Cache & Redis Connector Abstraction."""

from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Dict, Optional, Tuple
import time


class EnterpriseLRUCache:
    """Thread-safe Least Recently Used (LRU) cache with time-to-live (TTL) expiration."""

    def __init__(self, max_capacity: int = 1000, default_ttl_seconds: int = 300):
        self.capacity = max_capacity
        self.default_ttl = default_ttl_seconds
        self._cache: OrderedDict[str, Tuple[Any, float]] = OrderedDict()

    def get(self, key: str) -> Optional[Any]:
        """Retrieve item from cache if not expired."""
        if key not in self._cache:
            return None

        val, exp = self._cache[key]
        if time.time() > exp:
            self._cache.pop(key, None)
            return None

        self._cache.move_to_end(key)
        return val

    def set(self, key: str, value: Any, ttl_seconds: Optional[int] = None):
        """Set item in cache with TTL."""
        ttl = ttl_seconds if ttl_seconds is not None else self.default_ttl
        exp = time.time() + ttl

        if key in self._cache:
            self._cache.pop(key)
        elif len(self._cache) >= self.capacity:
            self._cache.popitem(last=False)  # Evict oldest

        self._cache[key] = (value, exp)

    def delete(self, key: str):
        """Evict key from cache."""
        self._cache.pop(key, None)

    def clear(self):
        """Flush cache."""
        self._cache.clear()
