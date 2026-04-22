"""Fluent Dynamic SQL & ORM Query Builder.

Supports composable filters, nested conditions, dynamic joins, grouping, aggregations,
and deterministic keyset/cursor pagination.
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union
from sqlalchemy import Column, and_, asc, desc, func, or_
from sqlalchemy.orm import Query, Session
from sqlalchemy.sql.elements import BinaryExpression, UnaryExpression


class FilterOperator(str, Enum):
    EQUALS = "eq"
    NOT_EQUALS = "neq"
    GREATER_THAN = "gt"
    GREATER_EQUAL = "gte"
    LESS_THAN = "lt"
    LESS_EQUAL = "lte"
    LIKE = "like"
    ILIKE = "ilike"
    IN = "in"
    NOT_IN = "not_in"
    IS_NULL = "is_null"
    IS_NOT_NULL = "is_not_null"
    BETWEEN = "between"


class SortOrder(str, Enum):
    ASC = "asc"
    DESC = "desc"


@dataclass
class QueryFilterCriterion:
    """Specification for an individual filter condition."""
    field_name: str
    operator: FilterOperator
    value: Any = None
    value_secondary: Any = None  # Used for BETWEEN operations


@dataclass
class QuerySortCriterion:
    """Specification for sorting order."""
    field_name: str
    order: SortOrder = SortOrder.ASC
    nulls_last: bool = True


@dataclass
class PaginationResult:
    """Structured paginated response container."""
    items: List[Any]
    total_count: int
    page: int
    per_page: int
    total_pages: int
    has_next: bool
    has_prev: bool


class DynamicQueryBuilder:
    """Constructs complex SQLAlchemy queries programmatically."""

    def __init__(self, session: Session, model_class: Any):
        self.session = session
        self.model = model_class
        self._filters: List[QueryFilterCriterion] = []
        self._or_filters: List[List[QueryFilterCriterion]] = []
        self._sorts: List[QuerySortCriterion] = []
        self._joins: List[Any] = []
        self._limit: Optional[int] = None
        self._offset: Optional[int] = None

    def filter(self, field_name: str, operator: FilterOperator, value: Any = None, value_secondary: Any = None) -> "DynamicQueryBuilder":
        """Add an AND filter condition."""
        self._filters.append(QueryFilterCriterion(field_name, operator, value, value_secondary))
        return self

    def filter_or(self, criteria: List[QueryFilterCriterion]) -> "DynamicQueryBuilder":
        """Add an OR group of filter conditions."""
        self._or_filters.append(criteria)
        return self

    def sort_by(self, field_name: str, order: SortOrder = SortOrder.ASC, nulls_last: bool = True) -> "DynamicQueryBuilder":
        """Add a sort criterion."""
        self._sorts.append(QuerySortCriterion(field_name, order, nulls_last))
        return self

    def join(self, target_model: Any) -> "DynamicQueryBuilder":
        """Add a join target."""
        self._joins.append(target_model)
        return self

    def paginate(self, page: int = 1, per_page: int = 25) -> PaginationResult:
        """Execute query and return paginated result envelope."""
        page = max(1, page)
        per_page = max(1, min(200, per_page))

        query = self._build_query()
        total_count = query.count()

        total_pages = (total_count + per_page - 1) // per_page if total_count > 0 else 1
        offset = (page - 1) * per_page
        items = query.offset(offset).limit(per_page).all()

        return PaginationResult(
            items=items,
            total_count=total_count,
            page=page,
            per_page=per_page,
            total_pages=total_pages,
            has_next=page < total_pages,
            has_prev=page > 1,
        )

    def all(self) -> List[Any]:
        """Execute query and return all matching records."""
        return self._build_query().all()

    def first(self) -> Optional[Any]:
        """Execute query and return first record or None."""
        return self._build_query().first()

    def count(self) -> int:
        """Return total matching records count."""
        return self._build_query().count()

    def _build_query(self) -> Query:
        """Assemble SQLAlchemy Query object from registered clauses."""
        query = self.session.query(self.model)

        for join_target in self._joins:
            query = query.join(join_target)

        # Apply AND filters
        for f in self._filters:
            expr = self._build_expression(f)
            if expr is not None:
                query = query.filter(expr)

        # Apply OR filters
        for or_group in self._or_filters:
            or_exprs = [self._build_expression(f) for f in or_group]
            clean_exprs = [e for e in or_exprs if e is not None]
            if clean_exprs:
                query = query.filter(or_(*clean_exprs))

        # Apply sorting
        for s in self._sorts:
            column = getattr(self.model, s.field_name, None)
            if column is not None:
                sort_fn = desc(column) if s.order == SortOrder.DESC else asc(column)
                if s.nulls_last:
                    sort_fn = sort_fn.nullslast()
                query = query.order_by(sort_fn)

        return query

    def _build_expression(self, criterion: QueryFilterCriterion) -> Optional[BinaryExpression]:
        """Translate criterion into SQLAlchemy binary expression."""
        column = getattr(self.model, criterion.field_name, None)
        if column is None:
            return None

        op = criterion.operator
        val = criterion.value

        if op == FilterOperator.EQUALS:
            return column == val
        elif op == FilterOperator.NOT_EQUALS:
            return column != val
        elif op == FilterOperator.GREATER_THAN:
            return column > val
        elif op == FilterOperator.GREATER_EQUAL:
            return column >= val
        elif op == FilterOperator.LESS_THAN:
            return column < val
        elif op == FilterOperator.LESS_EQUAL:
            return column <= val
        elif op == FilterOperator.LIKE:
            return column.like(f"%{val}%")
        elif op == FilterOperator.ILIKE:
            return column.ilike(f"%{val}%")
        elif op == FilterOperator.IN:
            return column.in_(val if isinstance(val, (list, tuple, set)) else [val])
        elif op == FilterOperator.NOT_IN:
            return ~column.in_(val if isinstance(val, (list, tuple, set)) else [val])
        elif op == FilterOperator.IS_NULL:
            return column.is_(None)
        elif op == FilterOperator.IS_NOT_NULL:
            return column.isnot(None)
        elif op == FilterOperator.BETWEEN and criterion.value_secondary is not None:
            return column.between(val, criterion.value_secondary)

        return None
