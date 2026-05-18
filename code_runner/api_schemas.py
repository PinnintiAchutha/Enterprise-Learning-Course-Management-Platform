"""Pydantic-compatible JSON schema contract definitions for CodeExecution."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class CodeExecutionCreateRequest:
    """HTTP POST request schema payload for CodeExecution."""
    name: str
    status: str = "ACTIVE"
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class CodeExecutionUpdateRequest:
    """HTTP PATCH request schema payload for CodeExecution."""
    name: Optional[str] = None
    status: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None


@dataclass
class CodeExecutionQueryFilter:
    """Query parameter filter for CodeExecution search and pagination."""
    keyword: Optional[str] = None
    status: Optional[str] = None
    created_after: Optional[str] = None
    created_before: Optional[str] = None
    page: int = 1
    page_size: int = 20
    sort_by: str = "created_at"
    sort_desc: bool = True
