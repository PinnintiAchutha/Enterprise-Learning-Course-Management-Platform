"""Middleware Pipeline, Filter Chains, and Request-Response Interceptors."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple


@dataclass
class PipelineContext:
    request_id: str
    user_id: Optional[str] = None
    role: Optional[str] = None
    path: str = "/"
    method: str = "GET"
    ip_address: str = "127.0.0.1"
    headers: Dict[str, str] = field(default_factory=dict)
    body: Dict[str, Any] = field(default_factory=dict)
    response_status: int = 200
    response_body: Dict[str, Any] = field(default_factory=dict)
    execution_time_ms: float = 0.0
    attributes: Dict[str, Any] = field(default_factory=dict)


PipelineHandler = Callable[[PipelineContext, Callable[[PipelineContext], None]], None]


class MiddlewarePipeline:
    """Assembles and executes chained HTTP request/response middleware filters."""

    def __init__(self):
        self._handlers: List[PipelineHandler] = []

    def use(self, handler: PipelineHandler) -> "MiddlewarePipeline":
        self._handlers.append(handler)
        return self

    def execute(self, context: PipelineContext, terminal_handler: Optional[Callable[[PipelineContext], None]] = None) -> PipelineContext:
        def make_next(index: int) -> Callable[[PipelineContext], None]:
            if index < len(self._handlers):
                current_handler = self._handlers[index]
                next_fn = make_next(index + 1)
                return lambda ctx: current_handler(ctx, next_fn)
            elif terminal_handler:
                return terminal_handler
            else:
                return lambda ctx: None

        pipeline_runner = make_next(0)
        pipeline_runner(context)
        return context
