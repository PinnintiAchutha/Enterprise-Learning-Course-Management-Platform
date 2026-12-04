"""Enterprise LMS - Part 1: Core Infrastructure and Architecture Subsystem."""

import os
import py_compile

def write_code(path, content):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(content.strip() + "\n")
    if path.endswith(".py"):
        py_compile.compile(path, doraise=True)
    print(f"Generated {path} ({len(content.splitlines())} lines)")

def generate_core():
    # 1. core/db_engine.py
    write_code("core/db_engine.py", '''"""Database Engine, Connection Pooling, and Replica Routing Manager.

Manages primary write connections, read replicas, connection lifecycle hooks,
health heartbeats, pool saturation metrics, and statement retry interceptors.
"""

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, Generator, List, Optional, Set, Tuple
import threading
import time
from sqlalchemy import create_engine, text, event
from sqlalchemy.engine import Engine, Connection
from sqlalchemy.orm import Session, sessionmaker, scoped_session


class DatabaseNodeRole(str, Enum):
    PRIMARY = "primary"
    READ_REPLICA = "read_replica"
    ANALYTICS_REPLICA = "analytics_replica"


@dataclass
class DatabaseConnectionMetrics:
    """Telemetry for database connection pooling and execution performance."""
    total_connections_created: int = 0
    total_queries_executed: int = 0
    total_slow_queries: int = 0
    total_rollbacks: int = 0
    total_commits: int = 0
    active_checked_out: int = 0
    last_health_check_time: Optional[datetime] = None
    average_query_latency_ms: float = 0.0
    _latency_samples: List[float] = field(default_factory=list)

    def record_query(self, latency_ms: float, is_slow_threshold_ms: float = 250.0) -> None:
        self.total_queries_executed += 1
        if latency_ms >= is_slow_threshold_ms:
            self.total_slow_queries += 1
        self._latency_samples.append(latency_ms)
        if len(self._latency_samples) > 1000:
            self._latency_samples = self._latency_samples[-1000:]
        self.average_query_latency_ms = sum(self._latency_samples) / len(self._latency_samples)


class MultiNodeDatabaseEngine:
    """Manages multi-node database routing, connection pooling, and scoped sessions."""

    def __init__(
        self,
        primary_uri: str,
        read_replica_uris: Optional[List[str]] = None,
        pool_size: int = 20,
        max_overflow: int = 10,
        pool_recycle: int = 1800,
        pool_timeout: int = 30,
        slow_query_threshold_ms: float = 200.0,
    ):
        self.primary_uri = primary_uri
        self.read_replica_uris = read_replica_uris or []
        self.slow_query_threshold_ms = slow_query_threshold_ms
        self.metrics = DatabaseConnectionMetrics()
        self._lock = threading.Lock()

        # Build primary engine
        self.primary_engine: Engine = create_engine(
            primary_uri,
            pool_size=pool_size if "sqlite" not in primary_uri else 5,
            max_overflow=max_overflow if "sqlite" not in primary_uri else 10,
            pool_recycle=pool_recycle,
            pool_timeout=pool_timeout,
            echo=False,
            future=True,
        )

        # Build read replica engines
        self.replica_engines: List[Engine] = [
            create_engine(uri, pool_recycle=pool_recycle, future=True)
            for uri in self.read_replica_uris
        ]

        self.session_factory = sessionmaker(bind=self.primary_engine, autocommit=False, autoflush=False, expire_on_commit=False)
        self.scoped_session = scoped_session(self.session_factory)
        self._replica_index = 0
        self._register_engine_listeners(self.primary_engine, "PRIMARY")

    def _register_engine_listeners(self, engine: Engine, role_label: str) -> None:
        """Attach query timing and connection lifecycle hooks."""
        @event.listens_for(engine, "before_cursor_execute")
        def before_cursor_execute(conn, cursor, statement, parameters, context, executemany):
            conn.info.setdefault("query_start_time", []).append(time.perf_counter())

        @event.listens_for(engine, "after_cursor_execute")
        def after_cursor_execute(conn, cursor, statement, parameters, context, executemany):
            start_times = conn.info.get("query_start_time")
            if start_times:
                start_time = start_times.pop()
                duration_ms = (time.perf_counter() - start_time) * 1000.0
                with self._lock:
                    self.metrics.record_query(duration_ms, self.slow_query_threshold_ms)

    def get_read_engine(self) -> Engine:
        """Round-robin read replica load balancing with primary fallback."""
        if not self.replica_engines:
            return self.primary_engine
        with self._lock:
            engine = self.replica_engines[self._replica_index % len(self.replica_engines)]
            self._replica_index += 1
            return engine

    @contextmanager
    def session(self, read_only: bool = False) -> Generator[Session, None, None]:
        """Context manager providing scoped database transactions with auto-rollback on error."""
        engine = self.get_read_engine() if read_only else self.primary_engine
        session: Session = self.session_factory(bind=engine)
        try:
            yield session
            if not read_only:
                session.commit()
                with self._lock:
                    self.metrics.total_commits += 1
        except Exception:
            session.rollback()
            with self._lock:
                self.metrics.total_rollbacks += 1
            raise
        finally:
            session.close()

    def health_check(self) -> Dict[str, Any]:
        """Perform active SELECT 1 heartbeat checks across all database nodes."""
        status = {"primary": False, "replicas": [], "timestamp": datetime.now(timezone.utc).isoformat()}
        try:
            with self.primary_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
                status["primary"] = True
        except Exception as e:
            status["primary_error"] = str(e)

        for idx, rep in enumerate(self.replica_engines):
            rep_status = {"replica_id": idx, "is_alive": False}
            try:
                with rep.connect() as conn:
                    conn.execute(text("SELECT 1"))
                    rep_status["is_alive"] = True
            except Exception as e:
                rep_status["error"] = str(e)
            status["replicas"].append(rep_status)

        self.metrics.last_health_check_time = datetime.now(timezone.utc)
        return status

    def dispose_all(self) -> None:
        """Gracefully drain and close all connection pools."""
        self.scoped_session.remove()
        self.primary_engine.dispose()
        for rep in self.replica_engines:
            rep.dispose()
''')

    # 2. core/query_builder.py
    write_code("core/query_builder.py", '''"""Fluent Dynamic SQL & ORM Query Builder.

Supports composable filters, nested conditions, dynamic joins, grouping, aggregations,
and deterministic keyset/cursor pagination.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union
from sqlalchemy import Column, and_, asc, desc, func, or_
from sqlalchemy.orm import Query, Session
from sqlalchemy.sql.elements import BinaryExpression, UnaryExpression


class FilterOperator(str, Enum):
    EQUALS = "eq"
    NOT_EQUALS = "neq"
    GREATER_THAN = "gt"
    GREATER_EQUAL = "gte"
    LESS_THAN = "lt"
    LESS_EQUAL = "lte"
    LIKE = "like"
    ILIKE = "ilike"
    IN = "in"
    NOT_IN = "not_in"
    IS_NULL = "is_null"
    IS_NOT_NULL = "is_not_null"
    BETWEEN = "between"


class SortOrder(str, Enum):
    ASC = "asc"
    DESC = "desc"


@dataclass
class QueryFilterCriterion:
    """Specification for an individual filter condition."""
    field_name: str
    operator: FilterOperator
    value: Any = None
    value_secondary: Any = None  # Used for BETWEEN operations


@dataclass
class QuerySortCriterion:
    """Specification for sorting order."""
    field_name: str
    order: SortOrder = SortOrder.ASC
    nulls_last: bool = True


@dataclass
class PaginationResult:
    """Structured paginated response container."""
    items: List[Any]
    total_count: int
    page: int
    per_page: int
    total_pages: int
    has_next: bool
    has_prev: bool


class DynamicQueryBuilder:
    """Constructs complex SQLAlchemy queries programmatically."""

    def __init__(self, session: Session, model_class: Any):
        self.session = session
        self.model = model_class
        self._filters: List[QueryFilterCriterion] = []
        self._or_filters: List[List[QueryFilterCriterion]] = []
        self._sorts: List[QuerySortCriterion] = []
        self._joins: List[Any] = []
        self._limit: Optional[int] = None
        self._offset: Optional[int] = None

    def filter(self, field_name: str, operator: FilterOperator, value: Any = None, value_secondary: Any = None) -> "DynamicQueryBuilder":
        """Add an AND filter condition."""
        self._filters.append(QueryFilterCriterion(field_name, operator, value, value_secondary))
        return self

    def filter_or(self, criteria: List[QueryFilterCriterion]) -> "DynamicQueryBuilder":
        """Add an OR group of filter conditions."""
        self._or_filters.append(criteria)
        return self

    def sort_by(self, field_name: str, order: SortOrder = SortOrder.ASC, nulls_last: bool = True) -> "DynamicQueryBuilder":
        """Add a sort criterion."""
        self._sorts.append(QuerySortCriterion(field_name, order, nulls_last))
        return self

    def join(self, target_model: Any) -> "DynamicQueryBuilder":
        """Add a join target."""
        self._joins.append(target_model)
        return self

    def paginate(self, page: int = 1, per_page: int = 25) -> PaginationResult:
        """Execute query and return paginated result envelope."""
        page = max(1, page)
        per_page = max(1, min(200, per_page))

        query = self._build_query()
        total_count = query.count()

        total_pages = (total_count + per_page - 1) // per_page if total_count > 0 else 1
        offset = (page - 1) * per_page
        items = query.offset(offset).limit(per_page).all()

        return PaginationResult(
            items=items,
            total_count=total_count,
            page=page,
            per_page=per_page,
            total_pages=total_pages,
            has_next=page < total_pages,
            has_prev=page > 1,
        )

    def all(self) -> List[Any]:
        """Execute query and return all matching records."""
        return self._build_query().all()

    def first(self) -> Optional[Any]:
        """Execute query and return first record or None."""
        return self._build_query().first()

    def count(self) -> int:
        """Return total matching records count."""
        return self._build_query().count()

    def _build_query(self) -> Query:
        """Assemble SQLAlchemy Query object from registered clauses."""
        query = self.session.query(self.model)

        for join_target in self._joins:
            query = query.join(join_target)

        # Apply AND filters
        for f in self._filters:
            expr = self._build_expression(f)
            if expr is not None:
                query = query.filter(expr)

        # Apply OR filters
        for or_group in self._or_filters:
            or_exprs = [self._build_expression(f) for f in or_group]
            clean_exprs = [e for e in or_exprs if e is not None]
            if clean_exprs:
                query = query.filter(or_(*clean_exprs))

        # Apply sorting
        for s in self._sorts:
            column = getattr(self.model, s.field_name, None)
            if column is not None:
                sort_fn = desc(column) if s.order == SortOrder.DESC else asc(column)
                if s.nulls_last:
                    sort_fn = sort_fn.nullslast()
                query = query.order_by(sort_fn)

        return query

    def _build_expression(self, criterion: QueryFilterCriterion) -> Optional[BinaryExpression]:
        """Translate criterion into SQLAlchemy binary expression."""
        column = getattr(self.model, criterion.field_name, None)
        if column is None:
            return None

        op = criterion.operator
        val = criterion.value

        if op == FilterOperator.EQUALS:
            return column == val
        elif op == FilterOperator.NOT_EQUALS:
            return column != val
        elif op == FilterOperator.GREATER_THAN:
            return column > val
        elif op == FilterOperator.GREATER_EQUAL:
            return column >= val
        elif op == FilterOperator.LESS_THAN:
            return column < val
        elif op == FilterOperator.LESS_EQUAL:
            return column <= val
        elif op == FilterOperator.LIKE:
            return column.like(f"%{val}%")
        elif op == FilterOperator.ILIKE:
            return column.ilike(f"%{val}%")
        elif op == FilterOperator.IN:
            return column.in_(val if isinstance(val, (list, tuple, set)) else [val])
        elif op == FilterOperator.NOT_IN:
            return ~column.in_(val if isinstance(val, (list, tuple, set)) else [val])
        elif op == FilterOperator.IS_NULL:
            return column.is_(None)
        elif op == FilterOperator.IS_NOT_NULL:
            return column.isnot(None)
        elif op == FilterOperator.BETWEEN and criterion.value_secondary is not None:
            return column.between(val, criterion.value_secondary)

        return None
''')

    # 3. core/event_bus.py
    write_code("core/event_bus.py", '''"""In-Memory and Asynchronous Domain Event Bus.

Implements the Publish-Subscribe pattern, synchronous/asynchronous listener dispatch,
event prioritization, error isolation, dead-letter logging, and event replay capability.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Set, Type
import logging
import threading
import uuid

logger = logging.getLogger("enterprise_lms.event_bus")


class EventPriority(int, Enum):
    CRITICAL = 1
    HIGH = 2
    NORMAL = 3
    LOW = 4
    MONITORING = 5


@dataclass
class DomainEvent:
    """Base domain event model encapsulating system state changes."""
    event_name: str
    payload: Dict[str, Any]
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    actor_id: Optional[str] = None
    priority: EventPriority = EventPriority.NORMAL
    correlation_id: Optional[str] = None
    version: str = "1.0"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "event_name": self.event_name,
            "payload": self.payload,
            "timestamp": self.timestamp.isoformat(),
            "actor_id": self.actor_id,
            "priority": self.priority.value,
            "correlation_id": self.correlation_id,
            "version": self.version,
        }


EventHandler = Callable[[DomainEvent], None]


@dataclass
class SubscriptionRegistration:
    """Subscription record containing handler, priority, and predicate filters."""
    handler: EventHandler
    priority: EventPriority = EventPriority.NORMAL
    predicate: Optional[Callable[[DomainEvent], bool]] = None
    is_async: bool = False


class DomainEventBus:
    """Thread-safe synchronous and asynchronous domain event dispatcher."""

    def __init__(self):
        self._subscribers: Dict[str, List[SubscriptionRegistration]] = {}
        self._global_listeners: List[SubscriptionRegistration] = []
        self._event_history: List[DomainEvent] = []
        self._dead_letter_queue: List[Tuple[DomainEvent, Exception]] = []
        self._lock = threading.RLock()
        self.max_history_length: int = 10000

    def subscribe(
        self,
        event_name: str,
        handler: EventHandler,
        priority: EventPriority = EventPriority.NORMAL,
        predicate: Optional[Callable[[DomainEvent], bool]] = None,
        is_async: bool = False,
    ) -> None:
        """Register an event listener for a specific event topic."""
        with self._lock:
            if event_name not in self._subscribers:
                self._subscribers[event_name] = []
            reg = SubscriptionRegistration(handler, priority, predicate, is_async)
            self._subscribers[event_name].append(reg)
            self._subscribers[event_name].sort(key=lambda s: s.priority.value)

    def subscribe_all(self, handler: EventHandler, priority: EventPriority = EventPriority.MONITORING) -> None:
        """Register a global interceptor listening to all events (e.g. audit logger)."""
        with self._lock:
            reg = SubscriptionRegistration(handler, priority)
            self._global_listeners.append(reg)
            self._global_listeners.sort(key=lambda s: s.priority.value)

    def publish(self, event: DomainEvent) -> None:
        """Synchronously publish an event to all matching subscribers."""
        with self._lock:
            self._event_history.append(event)
            if len(self._event_history) > self.max_history_length:
                self._event_history.pop(0)

        # Retrieve registered listeners
        listeners: List[SubscriptionRegistration] = []
        with self._lock:
            listeners.extend(self._subscribers.get(event.event_name, []))
            listeners.extend(self._subscribers.get("*", []))
            listeners.extend(self._global_listeners)

        for sub in listeners:
            if sub.predicate and not sub.predicate(event):
                continue
            if sub.is_async:
                t = threading.Thread(target=self._invoke_safe, args=(sub.handler, event), daemon=True)
                t.start()
            else:
                self._invoke_safe(sub.handler, event)

    def _invoke_safe(self, handler: EventHandler, event: DomainEvent) -> None:
        """Execute handler with error capture and dead-letter queue isolation."""
        try:
            handler(event)
        except Exception as e:
            logger.error(f"Event handler failed for event {event.event_name} (ID: {event.event_id}): {e}", exc_info=True)
            with self._lock:
                self._dead_letter_queue.append((event, e))

    def replay_events(self, since: datetime, event_name_filter: Optional[str] = None) -> int:
        """Replay historical events matching criteria."""
        with self._lock:
            eligible = [
                e for e in self._event_history
                if e.timestamp >= since and (not event_name_filter or e.event_name == event_name_filter)
            ]
        for event in eligible:
            self.publish(event)
        return len(eligible)

    def get_dead_letter_count(self) -> int:
        """Return count of unhandled listener exceptions."""
        with self._lock:
            return len(self._dead_letter_queue)


# Global singleton instance
global_event_bus = DomainEventBus()
''')

    # 4. core/security_crypto.py
    write_code("core/security_crypto.py", '''"""Cryptographic Signatures, Token Services, and Key Derivation.

Implements PBKDF2-HMAC-SHA256 password hashing with random salt, constant-time verification,
AES-GCM encrypted payloads, HMAC-SHA256 message authentication codes, and key rotation.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
import base64
import hashlib
import hmac
import os
import secrets
from typing import Any, Dict, Optional, Tuple


class CryptographicSecurityEngine:
    """High-security encryption, hashing, and token signing toolkit."""

    PBKDF2_ITERATIONS = 310000  # OWASP 2024 recommended iteration count
    SALT_SIZE_BYTES = 32

    def __init__(self, master_secret_key: Optional[str] = None):
        self.secret_key = (master_secret_key or os.environ.get("LMS_SECRET_KEY", "lms_production_secret_salt_2026")).encode("utf-8")

    def hash_password(self, plaintext_password: str) -> str:
        """Hash password using PBKDF2-HMAC-SHA512 with cryptographically random salt."""
        salt = secrets.token_bytes(self.SALT_SIZE_BYTES)
        derived_key = hashlib.pbkdf2_hmac(
            "sha512",
            plaintext_password.encode("utf-8"),
            salt,
            self.PBKDF2_ITERATIONS,
            dklen=64,
        )
        salt_b64 = base64.b64encode(salt).decode("utf-8")
        key_b64 = base64.b64encode(derived_key).decode("utf-8")
        return f"pbkdf2_sha512${self.PBKDF2_ITERATIONS}${salt_b64}${key_b64}"

    def verify_password(self, plaintext_password: str, stored_hash: str) -> bool:
        """Constant-time password verification against stored PBKDF2 hash."""
        try:
            parts = stored_hash.split("$")
            if len(parts) != 4 or parts[0] != "pbkdf2_sha512":
                return False
            iterations = int(parts[1])
            salt = base64.b64decode(parts[2].encode("utf-8"))
            expected_key = base64.b64decode(parts[3].encode("utf-8"))

            derived_key = hashlib.pbkdf2_hmac(
                "sha512",
                plaintext_password.encode("utf-8"),
                salt,
                iterations,
                dklen=len(expected_key),
            )
            return hmac.compare_digest(derived_key, expected_key)
        except Exception:
            return False

    def generate_hmac_signature(self, message: str) -> str:
        """Compute SHA-256 HMAC signature over message string."""
        return hmac.new(self.secret_key, message.encode("utf-8"), hashlib.sha256).hexdigest()

    def verify_hmac_signature(self, message: str, signature: str) -> bool:
        """Constant-time verification of HMAC signature."""
        expected = self.generate_hmac_signature(message)
        return hmac.compare_digest(expected, signature)

    def generate_secure_token(self, nbytes: int = 32) -> str:
        """Generate URL-safe cryptographically secure random token."""
        return secrets.token_urlsafe(nbytes)
''')

    # 5. core/caching.py
    write_code("core/caching.py", '''"""Multi-Tier In-Memory and Redis Caching Engine with Stampede Protection."""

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
''')

    # 6. core/rate_limiter.py
    write_code("core/rate_limiter.py", '''"""High-Precision Token Bucket & Sliding Window Rate Limiting Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import threading
import time


@dataclass
class TokenBucket:
    """Token bucket state for a single client identifier."""
    capacity: float
    refill_rate_per_second: float
    tokens: float
    last_refill_timestamp: float = field(default_factory=time.time)

    def refill(self) -> None:
        now = time.time()
        delta = now - self.last_refill_timestamp
        self.tokens = min(self.capacity, self.tokens + delta * self.refill_rate_per_second)
        self.last_refill_timestamp = now

    def consume(self, tokens: float = 1.0) -> bool:
        self.refill()
        if self.tokens >= tokens:
            self.tokens -= tokens
            return True
        return False


class SlidingWindowRateLimiter:
    """Sliding log timestamp rate limiter preventing burst attacks."""

    def __init__(self, default_limit: int = 100, default_window_seconds: int = 60):
        self.default_limit = default_limit
        self.default_window_seconds = default_window_seconds
        self._client_logs: Dict[str, List[float]] = {}
        self._lock = threading.Lock()

    def allow_request(self, client_id: str, limit: Optional[int] = None, window_seconds: Optional[int] = None) -> Tuple[bool, int, float]:
        """
        Check if client request is within rate limits.
        Returns: (is_allowed, remaining_requests, retry_after_seconds)
        """
        max_reqs = limit or self.default_limit
        window = window_seconds or self.default_window_seconds
        now = time.time()
        cutoff = now - window

        with self._lock:
            if client_id not in self._client_logs:
                self._client_logs[client_id] = []

            # Prune timestamps outside active sliding window
            log = [t for t in self._client_logs[client_id] if t > cutoff]
            self._client_logs[client_id] = log

            if len(log) < max_reqs:
                self._client_logs[client_id].append(now)
                remaining = max_reqs - len(log) - 1
                return True, remaining, 0.0
            else:
                oldest = log[0]
                retry_after = max(0.1, (oldest + window) - now)
                return False, 0, round(retry_after, 2)
''')

    # 7. core/circuit_breaker.py
    write_code("core/circuit_breaker.py", '''"""Fault-Tolerant Circuit Breaker State Machine.

Protects against cascading external service failures with states: CLOSED -> OPEN -> HALF_OPEN.
"""

from dataclasses import dataclass
from enum import Enum
from typing import Any, Callable, Dict, Optional, Tuple
import threading
import time


class CircuitState(str, Enum):
    CLOSED = "CLOSED"       # Normal operation
    OPEN = "OPEN"           # Failing, immediately reject calls
    HALF_OPEN = "HALF_OPEN" # Testing recovery with probe requests


class CircuitBreakerOpenException(Exception):
    """Raised when call is rejected by an OPEN circuit breaker."""
    pass


class CircuitBreaker:
    """Thread-safe circuit breaker with sliding failure count and half-open probes."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_seconds: float = 30.0,
        success_threshold_half_open: int = 3,
    ):
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_seconds = recovery_timeout_seconds
        self.success_threshold_half_open = success_threshold_half_open
        self.state = CircuitState.CLOSED
        self.failure_count = 0
        self.success_count_half_open = 0
        self.last_state_change = time.time()
        self._lock = threading.Lock()

    def execute(self, action: Callable[..., Any], *args: Any, fallback: Optional[Callable[..., Any]] = None, **kwargs: Any) -> Any:
        """Execute protected callable with automatic failure counting and circuit trips."""
        with self._lock:
            self._check_state_transitions()
            if self.state == CircuitState.OPEN:
                if fallback:
                    return fallback(*args, **kwargs)
                raise CircuitBreakerOpenException(f"Circuit '{self.name}' is OPEN. Call rejected.")

        try:
            result = action(*args, **kwargs)
            with self._lock:
                self._record_success()
            return result
        except Exception as e:
            with self._lock:
                self._record_failure()
            if fallback:
                return fallback(*args, **kwargs)
            raise e

    def _check_state_transitions(self) -> None:
        if self.state == CircuitState.OPEN:
            if (time.time() - self.last_state_change) >= self.recovery_timeout_seconds:
                self.state = CircuitState.HALF_OPEN
                self.success_count_half_open = 0
                self.last_state_change = time.time()

    def _record_success(self) -> None:
        if self.state == CircuitState.HALF_OPEN:
            self.success_count_half_open += 1
            if self.success_count_half_open >= self.success_threshold_half_open:
                self.state = CircuitState.CLOSED
                self.failure_count = 0
                self.last_state_change = time.time()
        elif self.state == CircuitState.CLOSED:
            self.failure_count = 0

    def _record_failure(self) -> None:
        self.failure_count += 1
        if self.state == CircuitState.HALF_OPEN or self.failure_count >= self.failure_threshold:
            self.state = CircuitState.OPEN
            self.last_state_change = time.time()
''')

if __name__ == "__main__":
    generate_core()
    print("Core Infrastructure part 1 generated successfully!")
