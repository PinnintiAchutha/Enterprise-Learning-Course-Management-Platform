"""OpenTelemetry-Compatible Request Tracing & Performance Telemetry."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import time
import uuid


@dataclass
class TraceSpan:
    """Individual span in a distributed execution trace."""
    span_id: str
    trace_id: str
    operation_name: str
    start_time: float
    end_time: Optional[float] = None
    duration_ms: Optional[float] = None
    attributes: Dict[str, Any] = field(default_factory=dict)
    parent_span_id: Optional[str] = None


class TraceManager:
    """Tracks latency across database queries, service calls, and template rendering."""

    def __init__(self):
        self._spans: List[TraceSpan] = []

    def start_span(self, operation: str, trace_id: Optional[str] = None, parent_id: Optional[str] = None) -> TraceSpan:
        """Begin new telemetry span."""
        t_id = trace_id or str(uuid.uuid4())
        s_id = str(uuid.uuid4())[:16]
        span = TraceSpan(
            span_id=s_id,
            trace_id=t_id,
            operation_name=operation,
            start_time=time.time(),
            parent_span_id=parent_id
        )
        self._spans.append(span)
        return span

    def finish_span(self, span: TraceSpan, attributes: Optional[Dict[str, Any]] = None):
        """Complete span and calculate elapsed latency in milliseconds."""
        span.end_time = time.time()
        span.duration_ms = round((span.end_time - span.start_time) * 1000.0, 2)
        if attributes:
            span.attributes.update(attributes)

    def get_recent_traces(self, limit: int = 100) -> List[TraceSpan]:
        """Retrieve recent request spans."""
        return self._spans[-limit:]
