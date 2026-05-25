"""Master Course Deep-Cloning & Term Semester Provisioning Engine."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional
import copy


class MasterCourseCloner:
    """Clones curriculum structure, lessons, study materials, and quizzes for new terms."""

    @classmethod
    def deep_clone_curriculum(
        cls,
        source_course_blueprint: Dict[str, Any],
        new_term_code: str,
        new_instructor_id: int
    ) -> Dict[str, Any]:
        """Duplicate course syllabus tree with updated term codes and fresh IDs."""
        cloned = copy.deepcopy(source_course_blueprint)
        cloned["term"] = new_term_code
        cloned["instructor_id"] = new_instructor_id
        cloned["is_published"] = False
        cloned["enrollment_count"] = 0

        # Update module and lesson timestamps
        for module in cloned.get("modules", []):
            module["id"] = None
            for lesson in module.get("lessons", []):
                lesson["id"] = None
                lesson["completed_by_count"] = 0

        return cloned
