"""Database Engine, Connection Pooling, and Replica Routing Manager.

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
