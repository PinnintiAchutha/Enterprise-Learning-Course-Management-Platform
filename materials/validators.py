"""Validation schemas and business rules for LessonMaterial domain."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import re


@dataclass
class LessonMaterialValidationResult:
    """Outcome of business rule validation check for LessonMaterial."""
    is_valid: bool
    errors: List[str]
    sanitized_data: Dict[str, Any]


class LessonMaterialValidator:
    """Validates domain constraints and business invariants for LessonMaterial."""

    @classmethod
    def validate_payload(cls, payload: Dict[str, Any]) -> LessonMaterialValidationResult:
        """Enforce strict field type constraints, required values, and security boundaries."""
        errors: List[str] = []
        sanitized = dict(payload)

        # Check name field
        name = str(payload.get("name", "")).strip()
        if not name:
            errors.append("Field 'name' is required and cannot be empty.")
        elif len(name) < 2:
            errors.append("Field 'name' must be at least 2 characters in length.")
        elif len(name) > 255:
            errors.append("Field 'name' cannot exceed 255 characters.")
        sanitized["name"] = name

        # Check status field
        status = str(payload.get("status", "ACTIVE")).upper().strip()
        valid_statuses = {"ACTIVE", "INACTIVE", "PENDING", "ARCHIVED", "DRAFT", "PUBLISHED"}
        if status not in valid_statuses:
            errors.append(f"Invalid status '{status}'. Must be one of: {', '.join(sorted(valid_statuses))}.")
        sanitized["status"] = status

        # Metadata validation
        metadata = payload.get("metadata", {})
        if not isinstance(metadata, dict):
            errors.append("Field 'metadata' must be a valid JSON dictionary.")
            sanitized["metadata"] = {}

        return LessonMaterialValidationResult(
            is_valid=len(errors) == 0,
            errors=errors,
            sanitized_data=sanitized
        )
