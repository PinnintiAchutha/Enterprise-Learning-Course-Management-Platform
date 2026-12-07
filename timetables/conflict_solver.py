"""Class Schedule Conflict and Classroom Allocation Solver."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class TimeSlot:
    """Class meeting time slot."""
    day_of_week: str  # MON, TUE, WED, THU, FRI
    start_hour: int
    end_hour: int


@dataclass
class ScheduledClass:
    """Course offering scheduled in a specific room and timeslot."""
    course_code: str
    instructor_id: int
    room_number: str
    slot: TimeSlot


class TimetableConflictSolver:
    """Detects room overlap and instructor double-booking in university timetables."""

    @staticmethod
    def _slots_overlap(a: TimeSlot, b: TimeSlot) -> bool:
        if a.day_of_week != b.day_of_week:
            return False
        return max(a.start_hour, b.start_hour) < min(a.end_hour, b.end_hour)

    @classmethod
    def find_conflicts(cls, schedule: List[ScheduledClass]) -> List[Dict[str, Any]]:
        """Identify all room conflicts and instructor scheduling clashes."""
        conflicts = []
        n = len(schedule)
        for i in range(n):
            for j in range(i + 1, n):
                s1 = schedule[i]
                s2 = schedule[j]

                if cls._slots_overlap(s1.slot, s2.slot):
                    # Check room conflict
                    if s1.room_number == s2.room_number:
                        conflicts.append({
                            "type": "ROOM_DOUBLE_BOOKING",
                            "room": s1.room_number,
                            "course_a": s1.course_code,
                            "course_b": s2.course_code,
                            "day": s1.slot.day_of_week
                        })
                    # Check instructor conflict
                    if s1.instructor_id == s2.instructor_id:
                        conflicts.append({
                            "type": "INSTRUCTOR_OVERLAP",
                            "instructor_id": s1.instructor_id,
                            "course_a": s1.course_code,
                            "course_b": s2.course_code,
                            "day": s1.slot.day_of_week
                        })
        return conflicts
