"""SCORM Attempt Tracking, Progress Persistence, and Score Aggregation Service.

Manages learner attempts, suspend data compression, interaction audits, and LMS gradebook sync.
"""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import json
from scorm.cmi_data_model import CMIDataModelTree, SCORMVersion, LessonStatus, SuccessStatus


@dataclass
class SCORMAttemptSummary:
    """Summary of learner attempt outcomes."""
    attempt_id: str
    user_id: str
    course_id: str
    sco_id: str
    lesson_status: str
    success_status: str
    score_scaled: float
    score_raw: float
    total_time_seconds: float
    interactions_count: int
    completed_at: Optional[datetime] = None


class SCORMTrackingService:
    """Service handling SCORM session lifecycle and persistence."""

    def __init__(self):
        self._active_sessions: Dict[str, CMIDataModelTree] = {}
        self._attempt_history: List[SCORMAttemptSummary] = []

    def start_session(
        self,
        session_id: str,
        user_id: str,
        user_name: str,
        course_id: str,
        sco_id: str,
        version: SCORMVersion = SCORMVersion.SCORM_2004_4TH,
        saved_state: Optional[Dict[str, Any]] = None,
    ) -> CMIDataModelTree:
        """Initialize or resume a SCORM RTE communication tree."""
        tree = CMIDataModelTree(version=version)
        if version == SCORMVersion.SCORM_12:
            tree.set_value("cmi.core.student_id", user_id)
            tree.set_value("cmi.core.student_name", user_name)
        else:
            tree.set_value("cmi.learner_id", user_id)
            tree.set_value("cmi.learner_name", user_name)

        if saved_state:
            tree.restore_snapshot(saved_state)

        tree.initialize()
        self._active_sessions[session_id] = tree
        return tree

    def get_session(self, session_id: str) -> Optional[CMIDataModelTree]:
        """Retrieve active runtime session."""
        return self._active_sessions.get(session_id)

    def close_session(self, session_id: str) -> Optional[SCORMAttemptSummary]:
        """Terminate session, serialize attempt state, and record summary."""
        tree = self._active_sessions.pop(session_id, None)
        if not tree:
            return None

        tree.terminate()
        snapshot = tree.snapshot()

        if tree.version == SCORMVersion.SCORM_12:
            status = tree.get_value("cmi.core.lesson_status")
            success = status
            raw_score = float(tree.get_value("cmi.core.score.raw") or 0.0)
            scaled = raw_score / 100.0
        else:
            status = tree.get_value("cmi.completion_status")
            success = tree.get_value("cmi.success_status")
            scaled = float(tree.get_value("cmi.score.scaled") or 0.0)
            raw_score = float(tree.get_value("cmi.score.raw") or 0.0)

        summary = SCORMAttemptSummary(
            attempt_id=session_id,
            user_id=tree.get_value("cmi.learner_id") or tree.get_value("cmi.core.student_id") or "user",
            course_id="course_default",
            sco_id="sco_default",
            lesson_status=status,
            success_status=success,
            score_scaled=scaled,
            score_raw=raw_score,
            total_time_seconds=snapshot.get("session_time_seconds", 0.0),
            interactions_count=len(snapshot.get("interactions", [])),
            completed_at=datetime.now(timezone.utc),
        )
        self._attempt_history.append(summary)
        return summary
