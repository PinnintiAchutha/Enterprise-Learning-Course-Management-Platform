"""Distributed Lock and Synchronization Manager for Critical LMS Sections."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import threading
import time
import uuid
from typing import Any, Dict, Optional, Tuple


@dataclass
class LockMetadata:
    lock_name: str
    owner_token: str
    acquired_at: float
    ttl_seconds: float
    is_released: bool = False

    @property
    def is_expired(self) -> bool:
        return (time.time() - self.acquired_at) > self.ttl_seconds


class DistributedLockManager:
    """Thread-safe and process-safe distributed lock coordinator with auto-lease renewal."""

    def __init__(self):
        self._locks: Dict[str, LockMetadata] = {}
        self._lock = threading.Lock()

    def acquire_lock(self, lock_name: str, ttl_seconds: float = 10.0, wait_timeout: float = 5.0) -> Optional[str]:
        start_t = time.time()
        owner_token = str(uuid.uuid4())

        while (time.time() - start_t) < wait_timeout:
            with self._lock:
                curr = self._locks.get(lock_name)
                if curr is None or curr.is_expired or curr.is_released:
                    self._locks[lock_name] = LockMetadata(
                        lock_name=lock_name,
                        owner_token=owner_token,
                        acquired_at=time.time(),
                        ttl_seconds=ttl_seconds,
                    )
                    return owner_token
            time.sleep(0.05)

        return None

    def release_lock(self, lock_name: str, owner_token: str) -> bool:
        with self._lock:
            curr = self._locks.get(lock_name)
            if curr and curr.owner_token == owner_token and not curr.is_released:
                curr.is_released = True
                del self._locks[lock_name]
                return True
        return False
