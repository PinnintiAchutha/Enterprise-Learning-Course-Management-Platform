"""Pydantic-compatible JSON schema contract definitions for LessonMaterial."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class LessonMaterialCreateRequest:
    """HTTP POST request schema payload for LessonMaterial."""
    name: str
    status: str = "ACTIVE"
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class LessonMaterialUpdateRequest:
    """HTTP PATCH request schema payload for LessonMaterial."""
    name: Optional[str] = None
    status: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None


@dataclass
class LessonMaterialQueryFilter:
    """Query parameter filter for LessonMaterial search and pagination."""
    keyword: Optional[str] = None
    status: Optional[str] = None
    created_after: Optional[str] = None
    created_before: Optional[str] = None
    page: int = 1
    page_size: int = 20
    sort_by: str = "created_at"
    sort_desc: bool = True
