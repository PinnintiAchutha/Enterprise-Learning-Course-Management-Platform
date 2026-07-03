"""Pydantic-compatible JSON schema contract definitions for Plagiarism."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class PlagiarismCreateRequest:
    """HTTP POST request schema payload for Plagiarism."""
    name: str
    status: str = "ACTIVE"
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class PlagiarismUpdateRequest:
    """HTTP PATCH request schema payload for Plagiarism."""
    name: Optional[str] = None
    status: Optional[str] = None
    metadata: Optional[Dict[str, Any]] = None


@dataclass
class PlagiarismQueryFilter:
    """Query parameter filter for Plagiarism search and pagination."""
    keyword: Optional[str] = None
    status: Optional[str] = None
    created_after: Optional[str] = None
    created_before: Optional[str] = None
    page: int = 1
    page_size: int = 20
    sort_by: str = "created_at"
    sort_desc: bool = True
