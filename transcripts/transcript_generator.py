"""Cumulative University Academic Transcript Compiler."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class TranscriptCourseRecord:
    course_code: str
    title: str
    term_semester: str
    credit_hours: int
    final_grade: float
    letter_grade: str
    grade_points: float  # Grade points earned (e.g. 4.0 * credits)


@dataclass
class UniversityTranscript:
    student_id: str
    student_name: str
    degree_program: str
    cumulative_gpa: float
    total_credits_earned: int
    academic_standing: str  # "Good Standing", "Dean's List", "Probation"
    course_records: List[TranscriptCourseRecord] = field(default_factory=list)


class TranscriptCompilerService:
    """Compiles course records into official transcript data models."""

    GRADE_POINTS_MAP = {
        "A+": 4.0, "A": 4.0, "A-": 3.7,
        "B+": 3.3, "B": 3.0, "B-": 2.7,
        "C+": 2.3, "C": 2.0, "C-": 1.7,
        "D+": 1.3, "D": 1.0, "F": 0.0,
    }

    @classmethod
    def compile_transcript(
        cls,
        student_id: str,
        student_name: str,
        degree_program: str,
        records: List[TranscriptCourseRecord],
    ) -> UniversityTranscript:
        total_credits = sum(r.credit_hours for r in records if r.letter_grade != "F")
        total_attempted_credits = sum(r.credit_hours for r in records)
        total_points = sum(r.grade_points for r in records)

        cgpa = (total_points / total_attempted_credits) if total_attempted_credits > 0 else 0.0

        standing = "Good Standing"
        if cgpa >= 3.80:
            standing = "Dean's Honor List"
        elif cgpa < 2.00:
            standing = "Academic Probation"

        return UniversityTranscript(
            student_id=student_id,
            student_name=student_name,
            degree_program=degree_program,
            cumulative_gpa=round(cgpa, 2),
            total_credits_earned=total_credits,
            academic_standing=standing,
            course_records=records,
        )
