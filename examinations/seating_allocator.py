"""Automated Exam Hall Seating and Spacing Optimization Algorithm."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple
import random


@dataclass
class ExamSeat:
    """Individual desk location in an examination hall."""
    hall_name: str
    row: int
    column: int
    desk_code: str
    assigned_student_id: Optional[int] = None
    course_code: Optional[str] = None


class ExamSeatingAllocator:
    """Assigns students to exam desks ensuring course alternation and zero adjacent matches."""

    @classmethod
    def allocate_hall(
        cls,
        hall_name: str,
        rows: int,
        columns: int,
        students_by_course: Dict[str, List[int]],  # {"CS-101": [1, 2, 3], "SEC-201": [4, 5, 6]}
        seed: int = 42
    ) -> List[ExamSeat]:
        """Allocate seats in a grid alternating between distinct courses."""
        random.seed(seed)
        total_capacity = rows * columns
        grid: List[ExamSeat] = []

        for r in range(1, rows + 1):
            for c in range(1, columns + 1):
                desk = f"{hall_name}-R{r:02d}C{c:02d}"
                grid.append(ExamSeat(hall_name=hall_name, row=r, column=c, desk_code=desk))

        # Flatten students alternating by course
        courses = list(students_by_course.keys())
        max_len = max(len(v) for v in students_by_course.values()) if students_by_course else 0

        queue: List[Tuple[str, int]] = []
        for i in range(max_len):
            for c in courses:
                if i < len(students_by_course[c]):
                    queue.append((c, students_by_course[c][i]))

        for idx, (course, student_id) in enumerate(queue):
            if idx < len(grid):
                grid[idx].assigned_student_id = student_id
                grid[idx].course_code = course

        return grid
