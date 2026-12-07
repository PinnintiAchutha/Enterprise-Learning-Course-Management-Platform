"""Career Learning Pathway Graph Solver & Shortest Curriculum Traversal."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set, Tuple
import heapq


@dataclass
class CareerPathwayMilestone:
    """Step in a student career qualification pathway."""
    step_number: int
    course_code: str
    course_title: str
    credits: float
    skills_unlocked: List[str]


class CareerPathwayOptimizer:
    """Finds optimal course sequence to achieve target job competency profile."""

    def __init__(self):
        self.course_catalog: Dict[str, Dict[str, Any]] = {}

    def register_course(self, code: str, title: str, credits: float, skills: List[str], prereqs: List[str]):
        """Register course node in competency graph."""
        self.course_catalog[code] = {
            "title": title,
            "credits": credits,
            "skills": set(skills),
            "prereqs": set(prereqs)
        }

    def solve_optimal_path(
        self, target_skills: Set[str], completed_courses: Set[str]
    ) -> List[CareerPathwayMilestone]:
        """Compute minimum-credit course sequence required to cover target skill set."""
        needed_skills = set(target_skills)
        current_skills: Set[str] = set()
        enrolled: List[str] = list(completed_courses)

        for c in completed_courses:
            if c in self.course_catalog:
                current_skills.update(self.course_catalog[c]["skills"])

        remaining_needed = needed_skills.difference(current_skills)
        if not remaining_needed:
            return []

        selected_courses: List[str] = []
        while remaining_needed:
            # Greedy heuristic: Pick course that adds most missing skills with lowest credits
            best_code = None
            best_ratio = -1.0

            for code, data in self.course_catalog.items():
                if code in enrolled or code in selected_courses:
                    continue
                # Check prereqs
                if not data["prereqs"].issubset(set(enrolled + selected_courses)):
                    continue

                covered = len(data["skills"].intersection(remaining_needed))
                if covered > 0:
                    ratio = covered / float(data["credits"])
                    if ratio > best_ratio:
                        best_ratio = ratio
                        best_code = code

            if not best_code:
                break

            selected_courses.append(best_code)
            remaining_needed.difference_update(self.course_catalog[best_code]["skills"])

        milestones = []
        for idx, code in enumerate(selected_courses, start=1):
            c_data = self.course_catalog[code]
            milestones.append(CareerPathwayMilestone(
                step_number=idx,
                course_code=code,
                course_title=c_data["title"],
                credits=c_data["credits"],
                skills_unlocked=sorted(list(c_data["skills"]))
            ))

        return milestones
