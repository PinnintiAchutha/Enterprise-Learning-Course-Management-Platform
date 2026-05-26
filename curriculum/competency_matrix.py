"""Curriculum Course-to-Competency Alignment Matrix and Bloom Taxonomy Weights."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class CourseCompetencyMapping:
    course_id: str
    competency_id: str
    target_bloom_level: int  # 1..6
    weight: float = 1.0
    is_primary_outcome: bool = True
    assessed_via_modules: List[str] = field(default_factory=list)


class CurriculumCompetencyMatrix:
    """Calculates curricular coverage of institutional learning outcomes."""

    def __init__(self):
        self._mappings: List[CourseCompetencyMapping] = []

    def register_mapping(self, mapping: CourseCompetencyMapping) -> None:
        self._mappings.append(mapping)

    def get_competencies_for_course(self, course_id: str) -> List[CourseCompetencyMapping]:
        return [m for m in self._mappings if m.course_id == course_id]

    def get_courses_for_competency(self, competency_id: str) -> List[CourseCompetencyMapping]:
        return [m for m in self._mappings if m.competency_id == competency_id]

    def compute_curriculum_coverage_score(self, all_competency_ids: Set[str]) -> Dict[str, Any]:
        covered = {m.competency_id for m in self._mappings}
        missing = all_competency_ids - covered
        pct = (len(covered & all_competency_ids) / len(all_competency_ids) * 100.0) if all_competency_ids else 100.0

        return {
            "total_competencies": len(all_competency_ids),
            "covered_competencies": len(covered & all_competency_ids),
            "coverage_percentage": round(pct, 2),
            "missing_competency_ids": list(missing),
        }
