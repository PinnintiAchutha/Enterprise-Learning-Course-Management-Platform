"""Academic Advising and Graduation Tracking Service."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class AdvisingAppointment:
    appointment_id: str
    student_id: str
    advisor_id: str
    scheduled_time: datetime
    topic: str
    advisor_notes: Optional[str] = None
    action_items: List[str] = field(default_factory=list)
    is_completed: bool = False


class StudentAdvisingService:
    """Manages academic advising appointments and student milestones."""

    def __init__(self):
        self._appointments: Dict[str, AdvisingAppointment] = {}

    def schedule_appointment(
        self,
        app_id: str,
        student_id: str,
        advisor_id: str,
        dt: datetime,
        topic: str,
    ) -> AdvisingAppointment:
        app = AdvisingAppointment(app_id, student_id, advisor_id, dt, topic)
        self._appointments[app_id] = app
        return app

    def complete_appointment(self, app_id: str, notes: str, actions: List[str]) -> Optional[AdvisingAppointment]:
        app = self._appointments.get(app_id)
        if not app:
            return None
        app.advisor_notes = notes
        app.action_items = list(actions)
        app.is_completed = True
        return app

    def get_student_history(self, student_id: str) -> List[AdvisingAppointment]:
        return [a for a in self._appointments.values() if a.student_id == student_id]
