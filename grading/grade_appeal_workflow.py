"""Student Grade Dispute & Administrative Review State Machine."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


@dataclass
class GradeAppealRecord:
    """Student grade appeal submission."""
    appeal_id: int
    student_id: int
    course_id: int
    assessment_id: int
    original_score: float
    dispute_reason: str
    status: str = "SUBMITTED"  # SUBMITTED, UNDER_REVIEW, APPROVED, REJECTED
    reviewed_by_instructor_id: Optional[int] = None
    adjusted_score: Optional[float] = None
    instructor_rationale: Optional[str] = None
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


class GradeAppealWorkflowManager:
    """Processes student grade appeals and tracks administrative audit trails."""

    def __init__(self):
        self._appeals: Dict[int, GradeAppealRecord] = {}
        self._next_id = 1

    def submit_appeal(
        self, student_id: int, course_id: int, assessment_id: int, original_score: float, reason: str
    ) -> GradeAppealRecord:
        """Register new student grade dispute."""
        rec = GradeAppealRecord(
            appeal_id=self._next_id,
            student_id=student_id,
            course_id=course_id,
            assessment_id=assessment_id,
            original_score=original_score,
            dispute_reason=reason
        )
        self._appeals[self._next_id] = rec
        self._next_id += 1
        return rec

    def resolve_appeal(
        self, appeal_id: int, instructor_id: int, approved: bool, new_score: Optional[float], comments: str
    ) -> Optional[GradeAppealRecord]:
        """Instructor determination of grade dispute."""
        appeal = self._appeals.get(appeal_id)
        if not appeal:
            return None

        appeal.reviewed_by_instructor_id = instructor_id
        appeal.status = "APPROVED" if approved else "REJECTED"
        if approved and new_score is not None:
            appeal.adjusted_score = new_score
        appeal.instructor_rationale = comments
        return appeal
