"""Multi-Week Course Syllabus and Milestone Generator."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class SyllabusWeekTopic:
    week_number: int
    title: str
    learning_objectives: List[str]
    readings: List[str]
    assignments_due: List[str]
    estimated_study_hours: float = 6.0


@dataclass
class CourseSyllabus:
    course_id: str
    course_title: str
    instructor_name: str
    office_hours: str
    grading_policy: Dict[str, float]
    weekly_schedule: List[SyllabusWeekTopic] = field(default_factory=list)


class SyllabusBuilder:
    """Constructs structured course syllabi."""

    @classmethod
    def create_syllabus(
        cls,
        course_id: str,
        title: str,
        instructor: str,
        grading_policy: Dict[str, float],
        weeks: List[SyllabusWeekTopic],
    ) -> CourseSyllabus:
        return CourseSyllabus(
            course_id=course_id,
            course_title=title,
            instructor_name=instructor,
            office_hours="Mon/Wed 2:00 PM - 4:00 PM",
            grading_policy=grading_policy,
            weekly_schedule=weeks,
        )
