"""Course Snapshotting and Semantic Versioning Engine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import json

@dataclass
class CourseVersionSnapshot:
    """An immutable versioned snapshot of course structure and materials."""
    course_id: str
    major_version: int
    minor_version: int
    patch_version: int
    snapshot_data: Dict[str, Any]
    created_by: str
    change_summary: str
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def version_tag(self) -> str:
        return f"v{self.major_version}.{self.minor_version}.{self.patch_version}"

class CourseVersioningManager:
    """Manages course change history, semantic releases, and differential rollbacks."""

    def __init__(self):
        self._snapshots: Dict[str, List[CourseVersionSnapshot]] = {}

    def create_snapshot(
        self,
        course_id: str,
        course_payload: Dict[str, Any],
        change_type: str, # "major", "minor", "patch"
        created_by: str,
        change_summary: str,
    ) -> CourseVersionSnapshot:
        """Create and register new version snapshot."""
        history = self._snapshots.setdefault(course_id, [])
        if not history:
            major, minor, patch = 1, 0, 0
        else:
            last = history[-1]
            if change_type == "major":
                major, minor, patch = last.major_version + 1, 0, 0
            elif change_type == "minor":
                major, minor, patch = last.major_version, last.minor_version + 1, 0
            else:
                major, minor, patch = last.major_version, last.minor_version, last.patch_version + 1

        snapshot = CourseVersionSnapshot(
            course_id=course_id,
            major_version=major,
            minor_version=minor,
            patch_version=patch,
            snapshot_data=dict(course_payload),
            created_by=created_by,
            change_summary=change_summary,
        )
        history.append(snapshot)
        return snapshot

    def get_version_history(self, course_id: str) -> List[CourseVersionSnapshot]:
        return self._snapshots.get(course_id, [])
