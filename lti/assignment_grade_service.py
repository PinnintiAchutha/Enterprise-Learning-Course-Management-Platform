"""LTI Advantage Assignment and Grade Services (AGS) 2.0 Provider."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import uuid


@dataclass
class LineItemRecord:
    """LTI Gradebook Column (LineItem)."""
    id: str
    course_id: int
    label: str
    score_maximum: float
    resource_id: Optional[str] = None
    tag: Optional[str] = None
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


@dataclass
class ScoreRecord:
    """LTI published score record."""
    user_id: str
    score_given: float
    score_maximum: float
    comment: Optional[str] = None
    activity_progress: str = "Completed"  # Initialized, Started, InProgress, Submitted, Completed
    grading_progress: str = "FullyGraded"  # FullyGraded, Pending, Failed


class LTIAssignmentGradeService:
    """Manages line items and grade passback from external LTI 1.3 tools."""

    def __init__(self):
        self._line_items: Dict[str, LineItemRecord] = {}
        self._scores: Dict[str, List[ScoreRecord]] = {}

    def create_line_item(
        self, course_id: int, label: str, score_max: float = 100.0, tag: Optional[str] = None
    ) -> LineItemRecord:
        """Create new gradebook column for external tool."""
        line_id = str(uuid.uuid4())
        item = LineItemRecord(id=line_id, course_id=course_id, label=label, score_maximum=score_max, tag=tag)
        self._line_items[line_id] = item
        self._scores[line_id] = []
        return item

    def post_score(
        self, line_id: str, user_id: str, score: float, score_max: float = 100.0, comment: Optional[str] = None
    ) -> bool:
        """Record published grade from LTI tool."""
        if line_id not in self._line_items:
            return False
        rec = ScoreRecord(user_id=user_id, score_given=score, score_maximum=score_max, comment=comment)
        self._scores[line_id].append(rec)
        return True

    def get_scores_for_line_item(self, line_id: str) -> List[ScoreRecord]:
        """Retrieve all recorded scores for a line item."""
        return self._scores.get(line_id, [])
