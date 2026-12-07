"""Personalized Curriculum Track and Elective Balancing Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class DegreeTrackRequirement:
    track_id: str
    track_name: str
    required_core_credits: int
    required_elective_credits: int
    required_capstone_credits: int
    core_course_ids: Set[str]
    elective_course_ids: Set[str]
    capstone_course_ids: Set[str]


@dataclass
class DegreeAuditResult:
    is_qualified_for_graduation: bool
    core_credits_completed: int
    elective_credits_completed: int
    capstone_credits_completed: int
    total_credits_completed: int
    missing_core_courses: List[str]
    audit_notes: List[str] = field(default_factory=list)


class DegreeAuditEngine:
    """Evaluates student graduation qualification against degree track rules."""

    @classmethod
    def audit_student(
        cls,
        requirement: DegreeTrackRequirement,
        completed_course_grades: Dict[str, Tuple[int, str]], # course_id -> (credits, letter_grade)
    ) -> DegreeAuditResult:
        passing_grades = {"A+", "A", "A-", "B+", "B", "B-", "C+", "C"}
        completed_courses = {
            cid: cred for cid, (cred, gr) in completed_course_grades.items()
            if gr in passing_grades
        }

        core_done = sum(cred for cid, cred in completed_courses.items() if cid in requirement.core_course_ids)
        elec_done = sum(cred for cid, cred in completed_courses.items() if cid in requirement.elective_course_ids)
        caps_done = sum(cred for cid, cred in completed_courses.items() if cid in requirement.capstone_course_ids)

        missing_core = [cid for cid in requirement.core_course_ids if cid not in completed_courses]

        notes = []
        is_ready = True

        if missing_core:
            is_ready = False
            notes.append(f"Missing {len(missing_core)} required core courses.")

        if core_done < requirement.required_core_credits:
            is_ready = False
            notes.append(f"Insufficient core credits ({core_done}/{requirement.required_core_credits}).")

        if elec_done < requirement.required_elective_credits:
            is_ready = False
            notes.append(f"Insufficient elective credits ({elec_done}/{requirement.required_elective_credits}).")

        if caps_done < requirement.required_capstone_credits:
            is_ready = False
            notes.append(f"Capstone requirement not satisfied.")

        return DegreeAuditResult(
            is_qualified_for_graduation=is_ready,
            core_credits_completed=core_done,
            elective_credits_completed=elec_done,
            capstone_credits_completed=caps_done,
            total_credits_completed=core_done + elec_done + caps_done,
            missing_core_courses=missing_core,
            audit_notes=notes,
        )
