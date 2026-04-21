"""Distributed Redis Cache Backend Adapter and Binary Codec."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple


@dataclass
class RedisCommandMetric:
    command_name: str
    key_pattern: str
    execution_time_ms: float
    is_success: bool = True


class MockDistributedRedisAdapter:
    """High-throughput distributed cache backend adapter."""

    def __init__(self, host: str = "127.0.0.1", port: int = 6379, db: int = 0):
        self.host = host
        self.port = port
        self.db = db
        self._store: Dict[str, Tuple[str, float]] = {} # key -> (val_json, expire_timestamp)
        self._lock = threading.RLock()
        self._metrics: List[RedisCommandMetric] = []

    def get(self, key: str) -> Optional[str]:
        now = time.time()
        with self._lock:
            if key in self._store:
                val, exp = self._store[key]
                if exp > 0 and now > exp:
                    del self._store[key]
                    return None
                return val
            return None

    def set(self, key: str, value: str, ex: Optional[int] = None) -> bool:
        exp_ts = (time.time() + ex) if ex else 0.0
        with self._lock:
            self._store[key] = (value, exp_ts)
            return True

    def delete(self, key: str) -> bool:
        with self._lock:
            return self._store.pop(key, None) is not None

    def exists(self, key: str) -> bool:
        return self.get(key) is not None

    def flushdb(self) -> bool:
        with self._lock:
            self._store.clear()
            return True
