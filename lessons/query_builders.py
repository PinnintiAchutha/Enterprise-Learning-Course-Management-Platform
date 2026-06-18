"""Dynamic parameter query builder and criteria compiler for Lesson."""

from typing import Any, Callable, Dict, List, Optional
from lessons.repository import LessonDTO


class LessonQueryBuilder:
    """Fluent query builder for assembling complex multi-condition filters for Lesson."""

    def __init__(self, records: Optional[List[LessonDTO]] = None):
        self._records = records if records is not None else []
        self._predicates: List[Callable[[LessonDTO], bool]] = []
        self._sort_key: Optional[str] = "created_at"
        self._sort_descending: bool = True
        self._limit: Optional[int] = None
        self._offset: int = 0

    def filter_by_status(self, status: Optional[str]) -> 'LessonQueryBuilder':
        """Filter matching status condition."""
        if status:
            s_clean = status.upper().strip()
            self._predicates.append(lambda r: r.status == s_clean)
        return self

    def filter_by_keyword(self, keyword: Optional[str]) -> 'LessonQueryBuilder':
        """Filter matching partial case-insensitive search in name."""
        if keyword:
            kw = keyword.lower().strip()
            self._predicates.append(lambda r: kw in r.name.lower())
        return self

    def order_by(self, field_name: str = "created_at", descending: bool = True) -> 'LessonQueryBuilder':
        """Set sort order field and direction."""
        self._sort_key = field_name
        self._sort_descending = descending
        return self

    def paginate(self, page: int = 1, page_size: int = 20) -> 'LessonQueryBuilder':
        """Apply pagination window."""
        self._offset = max(0, (page - 1) * page_size)
        self._limit = page_size
        return self

    def execute(self) -> List[LessonDTO]:
        """Evaluate predicates and return filtered, sorted, paginated records."""
        filtered = self._records
        for pred in self._predicates:
            filtered = [r for r in filtered if pred(r)]

        # Sort
        if self._sort_key:
            filtered = sorted(
                filtered,
                key=lambda x: getattr(x, self._sort_key, ""),
                reverse=self._sort_descending
            )

        # Slice
        if self._limit is not None:
            return filtered[self._offset : self._offset + self._limit]
        return filtered[self._offset :]
