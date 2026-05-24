"""Faceted Course Catalog Search and Recommendation Engine."""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple


@dataclass
class CourseCatalogItem:
    course_id: str
    title: str
    course_code: str
    department: str
    difficulty_level: str  # "Introductory", "Intermediate", "Advanced"
    credit_hours: int
    rating: float = 4.5
    enrollment_count: int = 0
    tags: List[str] = field(default_factory=list)
    prerequisites: List[str] = field(default_factory=list)


class CourseCatalogService:
    """Faceted search and filtering over active courses."""

    def __init__(self):
        self.catalog: Dict[str, CourseCatalogItem] = {}

    def register_course(self, item: CourseCatalogItem) -> None:
        self.catalog[item.course_id] = item

    def search(
        self,
        query: Optional[str] = None,
        department: Optional[str] = None,
        difficulty: Optional[str] = None,
        min_credits: Optional[int] = None,
        tag: Optional[str] = None,
    ) -> List[CourseCatalogItem]:
        results = list(self.catalog.values())

        if query:
            q_lower = query.lower()
            results = [c for c in results if q_lower in c.title.lower() or q_lower in c.course_code.lower()]

        if department:
            results = [c for c in results if c.department.lower() == department.lower()]

        if difficulty:
            results = [c for c in results if c.difficulty_level.lower() == difficulty.lower()]

        if min_credits is not None:
            results = [c for c in results if c.credit_hours >= min_credits]

        if tag:
            results = [c for c in results if tag.lower() in [t.lower() for t in c.tags]]

        return results
