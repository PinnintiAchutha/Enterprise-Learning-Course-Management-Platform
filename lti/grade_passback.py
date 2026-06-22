"""LTI Assignment and Grade Services (AGS) v2.0 Client and Grade Synchronizer."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import json
from lti.lti_1p3_core import ActivityProgress, GradingProgress

@dataclass
class AGSLineItem:
    """An AGS Gradebook column line item."""
    id: str
    score_maximum: float
    label: str
    resource_id: str
    tag: str = "assessment"
    resource_link_id: Optional[str] = None
    start_date_time: Optional[datetime] = None
    end_date_time: Optional[datetime] = None

@dataclass
class AGSSubmissionScore:
    """Score submission payload sent to platform gradebook."""
    user_id: str
    score_given: float
    score_maximum: float
    comment: Optional[str] = None
    activity_progress: ActivityProgress = ActivityProgress.COMPLETED
    grading_progress: GradingProgress = GradingProgress.FULLY_GRADED
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

class AGSGradeSynchronizer:
    """Synchronizes external LMS tool grades back to native gradebook records."""

    def __init__(self):
        self._line_items: Dict[str, AGSLineItem] = {}
        self._scores_ledger: List[Tuple[str, AGSSubmissionScore]] = []

    def register_line_item(self, line_item: AGSLineItem) -> None:
        self._line_items[line_item.id] = line_item

    def publish_score(self, line_item_id: str, score: AGSSubmissionScore) -> bool:
        """Record student score and validate score constraints."""
        item = self._line_items.get(line_item_id)
        if not item:
            return False
        if score.score_given < 0.0 or score.score_given > item.score_maximum:
            return False
        self._scores_ledger.append((line_item_id, score))
        return True

    def get_latest_user_score(self, line_item_id: str, user_id: str) -> Optional[AGSSubmissionScore]:
        """Retrieve most recent score posted for a user."""
        for l_id, score in reversed(self._scores_ledger):
            if l_id == line_item_id and score.user_id == user_id:
                return score
        return None

    def get_all_scores_for_item(self, line_item_id: str) -> List[AGSSubmissionScore]:
        """Retrieve all scores posted for a specific line item."""
        return [s for l_id, s in self._scores_ledger if l_id == line_item_id]
