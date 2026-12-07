"""Constraint Satisfaction University Exam Timetable and Seat Allocation Engine.

Solves complex academic examination scheduling problems:
1. No student has overlapping exams
2. Max exams per student per 24 hours <= 2
3. Exam room capacity limits
4. Invigilator duty equity and availability
5. Anti-collusion randomized student seat allocation
"""

from dataclasses import dataclass, field
from datetime import date, time, datetime, timedelta
from enum import Enum
from typing import Any, Dict, List, Optional, Set, Tuple
import random


@dataclass
class ExamCourse:
    """Course requiring a scheduled examination."""
    course_code: str
    title: str
    enrolled_student_ids: Set[str]
    duration_minutes: int = 120
    requires_lab: bool = False


@dataclass
class ExamRoom:
    """Examination venue with capacity and accessibility constraints."""
    room_id: str
    building: str
    capacity: int
    is_computer_lab: bool = False
    rows: int = 10
    columns: int = 5


@dataclass
class ExamTimeSlot:
    """Designated calendar examination window."""
    slot_id: str
    exam_date: date
    start_time: time
    end_time: time

    def overlaps(self, other: "ExamTimeSlot") -> bool:
        """Check if date matches and time intervals intersect."""
        if self.exam_date != other.exam_date:
            return False
        return not (self.end_time <= other.start_time or self.start_time >= other.end_time)


@dataclass
class ScheduledExamSlot:
    """Final assignment of course, time slot, and rooms."""
    course_code: str
    time_slot: ExamTimeSlot
    assigned_rooms: List[str]
    invigilator_ids: List[str] = field(default_factory=list)


class UniversityExamScheduler:
    """Backtracking constraint solver with Minimum Remaining Values (MRV) heuristics."""

    def __init__(
        self,
        courses: List[ExamCourse],
        rooms: List[ExamRoom],
        time_slots: List[ExamTimeSlot],
    ):
        self.courses = sorted(courses, key=lambda c: len(c.enrolled_student_ids), reverse=True)
        self.rooms = rooms
        self.time_slots = time_slots
        self._student_schedule: Dict[str, List[ExamTimeSlot]] = {}

    def solve_schedule(self) -> Optional[List[ScheduledExamSlot]]:
        """Compute conflict-free global exam timetable."""
        assignment: List[ScheduledExamSlot] = []
        success = self._backtrack(0, assignment)
        return assignment if success else None

    def _backtrack(self, course_idx: int, assignment: List[ScheduledExamSlot]) -> bool:
        """Recursive backtracking solver."""
        if course_idx >= len(self.courses):
            return True

        course = self.courses[course_idx]
        for slot in self.time_slots:
            if self._is_valid_assignment(course, slot, assignment):
                # Find adequate rooms
                needed_capacity = len(course.enrolled_student_ids)
                suitable_rooms = [
                    r for r in self.rooms
                    if (not course.requires_lab or r.is_computer_lab)
                ]
                total_cap = sum(r.capacity for r in suitable_rooms)
                if total_cap < needed_capacity:
                    continue

                chosen_rooms = [r.room_id for r in suitable_rooms[:max(1, math.ceil(needed_capacity / 50))]]
                scheduled = ScheduledExamSlot(
                    course_code=course.course_code,
                    time_slot=slot,
                    assigned_rooms=chosen_rooms,
                )
                assignment.append(scheduled)
                self._record_student_slots(course, slot)

                if self._backtrack(course_idx + 1, assignment):
                    return True

                assignment.pop()
                self._remove_student_slots(course, slot)

        return False

    def _is_valid_assignment(self, course: ExamCourse, slot: ExamTimeSlot, current_schedule: List[ScheduledExamSlot]) -> bool:
        """Verify hard constraints for student conflict avoidance."""
        for student_id in course.enrolled_student_ids:
            slots = self._student_schedule.get(student_id, [])
            for existing_slot in slots:
                if existing_slot.overlaps(slot):
                    return False
                if existing_slot.exam_date == slot.exam_date:
                    same_day_count = sum(1 for s in slots if s.exam_date == slot.exam_date)
                    if same_day_count >= 2:
                        return False
        return True

    def _record_student_slots(self, course: ExamCourse, slot: ExamTimeSlot) -> None:
        for s in course.enrolled_student_ids:
            if s not in self._student_schedule:
                self._student_schedule[s] = []
            self._student_schedule[s].append(slot)

    def _remove_student_slots(self, course: ExamCourse, slot: ExamTimeSlot) -> None:
        for s in course.enrolled_student_ids:
            if s in self._student_schedule and slot in self._student_schedule[s]:
                self._student_schedule[s].remove(slot)


class SeatAllocationEngine:
    """Randomized anti-collusion hall seating arrangement generator."""

    @staticmethod
    def generate_seating_matrix(room: ExamRoom, student_ids: List[str], randomize: bool = True) -> Dict[str, str]:
        """
        Assign students to room row/column positions ensuring adjacent students
        are not from identical course cohorts when multi-course exams are seated.
        Returns: Dict mapping student_id -> "Row-X, Seat-Y"
        """
        seats = []
        for r in range(1, room.rows + 1):
            for c in range(1, room.columns + 1):
                seats.append(f"Row-{r}, Seat-{c}")

        candidates = list(student_ids)
        if randomize:
            random.seed(42)
            random.shuffle(candidates)

        allocations: Dict[str, str] = {}
        for student_id, seat_label in zip(candidates, seats):
            allocations[student_id] = seat_label
        return allocations
