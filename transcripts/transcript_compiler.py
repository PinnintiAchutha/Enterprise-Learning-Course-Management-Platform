"""Official Academic Transcript Compiler and GPA Aggregator."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass
class TermRecord:
    """Academic term history."""
    term_name: str
    courses: List[Dict[str, Any]]
    term_gpa: float
    term_credits: float


@dataclass
class OfficialTranscript:
    """Complete institutional transcript metadata."""
    student_id: int
    student_name: str
    degree_program: str
    cumulative_gpa: float
    total_credits_earned: float
    academic_standing: str
    terms: List[TermRecord]
    verification_hash: str


class TranscriptCompiler:
    """Calculates cumulative GPA, term honors, and official transcript seals."""

    GRADE_POINTS = {
        "A": 4.0, "A-": 3.7, "B+": 3.3, "B": 3.0, "B-": 2.7,
        "C+": 2.3, "C": 2.0, "C-": 1.7, "D": 1.0, "F": 0.0
    }

    @classmethod
    def compile_transcript(
        cls,
        student_id: int,
        student_name: str,
        degree_program: str,
        course_history: List[Dict[str, Any]]
    ) -> OfficialTranscript:
        """Compile verified academic transcript."""
        total_pts = 0.0
        total_creds = 0.0
        terms_map: Dict[str, List[Dict[str, Any]]] = {}

        for c in course_history:
            term = c.get("term", "Default Term")
            if term not in terms_map:
                terms_map[term] = []
            terms_map[term].append(c)

            grade = c.get("letter_grade", "F")
            credits = float(c.get("credits", 3.0))
            pts = cls.GRADE_POINTS.get(grade, 0.0) * credits
            total_pts += pts
            total_creds += credits

        term_records = []
        for term_name, courses in terms_map.items():
            t_pts = sum(cls.GRADE_POINTS.get(x.get("letter_grade", "F"), 0.0) * float(x.get("credits", 3.0)) for x in courses)
            t_creds = sum(float(x.get("credits", 3.0)) for x in courses)
            t_gpa = round(t_pts / t_creds, 2) if t_creds > 0 else 0.0
            term_records.append(TermRecord(
                term_name=term_name,
                courses=courses,
                term_gpa=t_gpa,
                term_credits=t_creds
            ))

        cgpa = round(total_pts / total_creds, 2) if total_creds > 0 else 0.0
        standing = "Dean's List" if cgpa >= 3.8 else ("Good Standing" if cgpa >= 2.0 else "Academic Probation")

        import hashlib
        v_hash = hashlib.sha256(f"{student_id}:{cgpa}:{total_creds}".encode("utf-8")).hexdigest()[:16]

        return OfficialTranscript(
            student_id=student_id,
            student_name=student_name,
            degree_program=degree_program,
            cumulative_gpa=cgpa,
            total_credits_earned=total_creds,
            academic_standing=standing,
            terms=term_records,
            verification_hash=v_hash
        )
