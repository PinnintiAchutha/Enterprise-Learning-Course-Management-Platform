"""Generic CRUD Repository Pattern and Specification Query Interface."""

from dataclasses import dataclass
from typing import Any, Callable, Dict, Generic, List, Optional, Type, TypeVar
from sqlalchemy.orm import Session

T = TypeVar("T")

class BaseRepository(Generic[T]):
    """Generic repository providing standard data access operations."""

    def __init__(self, session: Session, model_class: Type[T]):
        self.session = session
        self.model_class = model_class

    def get_by_id(self, entity_id: Any) -> Optional[T]:
        return self.session.query(self.model_class).get(entity_id)

    def get_all(self, limit: int = 100, offset: int = 0) -> List[T]:
        return self.session.query(self.model_class).offset(offset).limit(limit).all()

    def find_by(self, **kwargs: Any) -> List[T]:
        return self.session.query(self.model_class).filter_by(**kwargs).all()

    def find_one_by(self, **kwargs: Any) -> Optional[T]:
        return self.session.query(self.model_class).filter_by(**kwargs).first()

    def add(self, entity: T) -> T:
        self.session.add(entity)
        return entity

    def add_all(self, entities: List[T]) -> List[T]:
        self.session.add_all(entities)
        return entities

    def delete(self, entity: T) -> None:
        self.session.delete(entity)

    def delete_by_id(self, entity_id: Any) -> bool:
        obj = self.get_by_id(entity_id)
        if obj:
            self.session.delete(obj)
            return True
        return False

    def count(self) -> int:
        return self.session.query(self.model_class).count()
