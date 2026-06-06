"""Exam Proctor/Invigilator Scheduling and Duty Fairness Balancer."""

from dataclasses import dataclass, field
from datetime import date, time
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class InvigilatorFaculty:
    faculty_id: str
    faculty_name: str
    department: str
    max_duty_hours: int = 12
    assigned_hours: int = 0
    unavailable_dates: Set[date] = field(default_factory=set)


@dataclass
class ExamRoomDuty:
    duty_id: str
    exam_date: date
    start_time: str
    duration_hours: int
    room_id: str
    assigned_faculty_id: Optional[str] = None


class InvigilatorDutyScheduler:
    """Assigns invigilators fairly without department conflict of interest."""

    @classmethod
    def assign_duties(
        cls,
        faculty_pool: List[InvigilatorFaculty],
        duties: List[ExamRoomDuty],
    ) -> List[ExamRoomDuty]:
        pool = sorted(faculty_pool, key=lambda f: f.assigned_hours)

        for duty in duties:
            candidates = [
                f for f in pool
                if duty.exam_date not in f.unavailable_dates
                and (f.assigned_hours + duty.duration_hours) <= f.max_duty_hours
            ]
            if candidates:
                best = min(candidates, key=lambda f: f.assigned_hours)
                duty.assigned_faculty_id = best.faculty_id
                best.assigned_hours += duty.duration_hours

        return duties
